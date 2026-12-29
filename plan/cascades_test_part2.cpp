/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <bit>
#include <string_view>
#include <unordered_set>

#include "common/random_string.hpp"
#include "common/statement_deadline.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/executor_base.hpp"
#include "expression/array_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/cascades_test.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/order_util.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"

namespace tinylamb::cascades {

TEST(CascadesTest, EliminateSortUnderAggregationKeepsGroupingSets) {
  // The lowered aggregation must carry the original payload: dropping
  // grouping_sets would turn a GROUP BY aggregate into a scalar one.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t"}, "sort_grouped");
  memo.AddExpression(sort_group,
                     LogicalExpression{.operation = LogicalOperator::kSort,
                                       .children = {scan},
                                       .target_list = {NamedExpression(
                                           "x", ColumnValueExp("t.x"))},
                                       .sort_ascending = {true}});

  const GroupId agg_group =
      memo.EnsureDerivedGroup({"t"}, "agg_grouped_over_sort");
  memo.AddExpression(
      agg_group, LogicalExpression{
                     .operation = LogicalOperator::kAggregation,
                     .children = {sort_group},
                     .target_list = {NamedExpression(
                         "sum_v", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("t.v"),
                                                         /*distinct=*/false))},
                     .grouping_sets = {ColumnValueExp("t.k")}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, agg_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));

  bool found_lowered_with_grouping = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kAggregation &&
        expr.children.size() == 1 && expr.children[0] == scan) {
      EXPECT_EQ(expr.grouping_sets.size(), 1U)
          << "lowered aggregation lost its GROUP BY payload";
      found_lowered_with_grouping = true;
    }
  }
  EXPECT_TRUE(found_lowered_with_grouping);
}

TEST(CascadesTest, EliminateSortSkipsOrderSensitiveAggregate) {
  // STRING_AGG without WITHIN GROUP observes the input order produced by
  // the Sort below; removing the Sort could reorder the concatenation.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t"}, "sort_string_agg");
  memo.AddExpression(sort_group,
                     LogicalExpression{.operation = LogicalOperator::kSort,
                                       .children = {scan},
                                       .target_list = {NamedExpression(
                                           "x", ColumnValueExp("t.x"))},
                                       .sort_ascending = {true}});

  const GroupId agg_group =
      memo.EnsureDerivedGroup({"t"}, "agg_string_agg_over_sort");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {sort_group},
          .target_list = {NamedExpression(
              "joined", AggregateExpressionExp(AggregationType::kStringAgg,
                                               ColumnValueExp("t.v"),
                                               /*distinct=*/false))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, agg_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));

  for (const auto& expr : memo.Get(norm.root).expressions) {
    ASSERT_FALSE(expr.operation == LogicalOperator::kAggregation &&
                 expr.children.size() == 1 && expr.children[0] == scan)
        << "order-sensitive aggregate lost its ordering input";
  }
}

TEST(CascadesTest, DistinctOverDistinctElimination) {
  using namespace dsl;
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId inner_distinct = memo.EnsureDerivedGroup({"t"}, "dist1");
  memo.AddExpression(inner_distinct,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {scan}});

  const GroupId outer_distinct = memo.EnsureDerivedGroup({"t"}, "dist2");
  memo.AddExpression(outer_distinct,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {inner_distinct}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_distinct);
  EXPECT_TRUE(RboPassFired(norm, "eliminate_redundant_distinct"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_direct = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kDistinct &&
        expr.children.size() == 1 && expr.children[0] == scan) {
      found_direct = true;
      break;
    }
  }
  EXPECT_TRUE(found_direct);
}

TEST(CascadesTest, CrossToInnerWithPredicate) {
  using namespace dsl;
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId cross = memo.EnsureDerivedGroup({"t1", "t2"}, "cross");
  memo.AddExpression(cross,
                     LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                       .children = {left, right}});

  const GroupId sel = memo.EnsureDerivedGroup({"t1", "t2"}, "sel");
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                          ColumnValueExp("t2.id"));
  memo.AddExpression(sel,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {cross},
                                       .predicate = pred});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel);
  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_inner = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kJoin && expr.children.size() == 2 &&
        expr.predicate.has_value()) {
      found_inner = true;
      break;
    }
  }
  EXPECT_TRUE(found_inner);
}

TEST(CascadesTest, JoinEmptySimplification) {
  using namespace dsl;
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId empty_group = memo.EnsureDerivedGroup({"t1"}, "empty");
  memo.AddExpression(empty_group,
                     LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = {left}});

  const GroupId join_group = memo.EnsureDerivedGroup({"t1", "t2"}, "join");
  memo.AddExpression(join_group,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {empty_group, right}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_empty = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kEmpty) {
      found_empty = true;
      break;
    }
  }
  EXPECT_TRUE(found_empty);
}

TEST(CascadesTest, IntersectToSemiJoinRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId intersect_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "intersect");
  memo.AddExpression(
      intersect_group,
      LogicalExpression{.operation = LogicalOperator::kIntersect,
                        .children = {left, right},
                        .output_schema = Schema(
                            "t1", {Column("id", ValueType::kInt64),
                                   Column("name", ValueType::kVarChar)})});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(intersect_group);

  // INTERSECT is DISTINCT: the semijoin must surface through a logical
  // Distinct wrapper so left-side multiplicity is collapsed.
  const auto& exprs = search.GetMemo().Get(intersect_group).expressions;
  bool found_distinct_semijoin = false;
  for (const auto& expr : exprs) {
    if (expr.operation != LogicalOperator::kDistinct ||
        expr.children.size() != 1) {
      continue;
    }
    const Group& join_holder = search.GetMemo().Get(expr.children[0]);
    for (const auto& join_expr : join_holder.expressions) {
      if (join_expr.operation == LogicalOperator::kSemiJoin &&
          join_expr.children.size() == 2 && join_expr.children[0] == left &&
          join_expr.children[1] == right && join_expr.predicate.has_value()) {
        found_distinct_semijoin = true;
        break;
      }
    }
    if (found_distinct_semijoin) {
      break;
    }
  }
  EXPECT_TRUE(found_distinct_semijoin);
}

TEST(CascadesTest, ExceptToAntiJoinRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId except_group = memo.EnsureDerivedGroup({"t1", "t2"}, "except");
  memo.AddExpression(
      except_group,
      LogicalExpression{.operation = LogicalOperator::kExcept,
                        .children = {left, right},
                        .output_schema = Schema(
                            "t1", {Column("id", ValueType::kInt64),
                                   Column("name", ValueType::kVarChar)})});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(except_group);

  // EXCEPT is DISTINCT: the antijoin must surface through a logical
  // Distinct wrapper.
  const auto& exprs = search.GetMemo().Get(except_group).expressions;
  bool found_distinct_antijoin = false;
  for (const auto& expr : exprs) {
    if (expr.operation != LogicalOperator::kDistinct ||
        expr.children.size() != 1) {
      continue;
    }
    const Group& join_holder = search.GetMemo().Get(expr.children[0]);
    for (const auto& join_expr : join_holder.expressions) {
      if (join_expr.operation == LogicalOperator::kAntiJoin &&
          join_expr.children.size() == 2 && join_expr.children[0] == left &&
          join_expr.children[1] == right && join_expr.predicate.has_value()) {
        found_distinct_antijoin = true;
        break;
      }
    }
    if (found_distinct_antijoin) {
      break;
    }
  }
  EXPECT_TRUE(found_distinct_antijoin);
}

TEST(CascadesTest, SetopEmptySimplificationRequiresEmptyLeftForExcept) {
  // A EXCEPT empty(B) is just A: an Empty alternative must NOT appear, or
  // costing (Empty costs 0) would collapse a non-empty result.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId except_group = memo.EnsureDerivedGroup({"t1", "t2"}, "except");
  const GroupId empty_right = memo.EnsureDerivedGroup({"t2"}, "empty_r");
  memo.AddExpression(empty_right,
                     LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = {right}});
  memo.AddExpression(
      except_group,
      LogicalExpression{
          .operation = LogicalOperator::kExcept,
          .children = {left, empty_right},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64)})});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, except_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_setops_unnest_cte"));

  for (const auto& expr : memo.Get(norm.root).expressions) {
    ASSERT_FALSE(expr.operation == LogicalOperator::kEmpty);
  }
}

TEST(CascadesTest, SetopEmptySimplificationCollapsesEmptyLeftExcept) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId except_group = memo.EnsureDerivedGroup({"t1", "t2"}, "except");
  const GroupId empty_left = memo.EnsureDerivedGroup({"t1"}, "empty_l");
  memo.AddExpression(empty_left,
                     LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = {left}});
  memo.AddExpression(
      except_group,
      LogicalExpression{
          .operation = LogicalOperator::kExcept,
          .children = {empty_left, right},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64)})});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, except_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));

  bool found_empty = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kEmpty) {
      found_empty = true;
      break;
    }
  }
  EXPECT_TRUE(found_empty);
}

namespace {

// Self-join memo as Stage 1b sees it: each scan names its relation alias and
// the per-relation schema carries the physical table name `t1`. The join
// carries its own target list (a fused projection).
GroupId BuildSelfJoinMemo(Memo* memo, const Schema& schema) {
  (void)memo->Build({"t1_1", "t1_2"});
  memo->SetTableSchemas({{"t1_1", schema}, {"t1_2", schema}});
  const GroupId left_group = memo->EnsureDerivedGroup({"t1_1"}, "left_scan");
  memo->AddExpression(
      left_group,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "t1_1"});
  const GroupId right_group = memo->EnsureDerivedGroup({"t1_2"}, "right_scan");
  memo->AddExpression(
      right_group,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "t1_2"});
  const GroupId join_group =
      memo->EnsureDerivedGroup({"t1_1", "t1_2"}, "self_join");
  memo->AddExpression(
      join_group,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {left_group, right_group},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("t1_1", "id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("t1_2", "id"))),
                        .target_list = {NamedExpression(
                            "id", ColumnValueExp(ColumnName("t1_2", "id")))}});
  return join_group;
}

// Every logical expression reachable from `root`.
std::vector<LogicalExpression> ReachableExpressions(const Memo& memo,
                                                    GroupId root) {
  std::vector<LogicalExpression> out;
  std::vector<GroupId> stack{root};
  std::unordered_set<GroupId> seen;
  while (!stack.empty()) {
    const GroupId g = stack.back();
    stack.pop_back();
    if (!seen.insert(g).second) {
      continue;
    }
    for (const LogicalExpression& e : memo.Get(g).expressions) {
      out.push_back(e);
      stack.insert(stack.end(), e.children.begin(), e.children.end());
    }
  }
  return out;
}

}  // namespace

TEST(CascadesTest, SelfJoinEliminationReplacesJoinWithSingleScan) {
  // Join elimination is only sound on a proven key: publish the table
  // schemas with a PRIMARY KEY id column.
  Memo memo;
  const Schema keyed("t1", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))});
  const GroupId join_group = BuildSelfJoinMemo(&memo, keyed);

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  const auto exprs = ReachableExpressions(memo, norm.root);
  EXPECT_TRUE(std::ranges::none_of(exprs, [](const auto& e) {
    return e.operation == LogicalOperator::kJoin;
  }));
  EXPECT_EQ(
      std::ranges::count_if(
          exprs,
          [](const auto& e) { return e.operation == LogicalOperator::kScan; }),
      1);
  // The join's own target list `t1_2.id` is re-emitted over the kept side.
  EXPECT_TRUE(std::ranges::any_of(exprs, [](const auto& e) {
    return e.target_list.size() == 1 && e.target_list[0].name == "id" &&
           e.target_list[0].expression->ToString() == "t1_1.id";
  }));
}

TEST(CascadesTest, SelfJoinEliminationRequiresProvenUniqueKey) {
  // Without a UNIQUE/PRIMARY KEY constraint the join can multiply rows;
  // eliminating it would change results, so the rule must refuse.
  Memo memo;
  const Schema unkeyed("t1", {Column("id", ValueType::kInt64)});
  const GroupId join_group = BuildSelfJoinMemo(&memo, unkeyed);

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);

  EXPECT_FALSE(RboPassFired(norm, "simplify_selections_and_joins"));
  const auto exprs = ReachableExpressions(memo, norm.root);
  EXPECT_TRUE(std::ranges::any_of(exprs, [](const auto& e) {
    return e.operation == LogicalOperator::kJoin;
  }));
}

TEST(CascadesTest, SelfJoinEliminationKeepsNullRejectionOnNullableUniqueKey) {
  // A nullable UNIQUE column admits duplicate NULLs and NULL-key rows never
  // match `a.k = b.k`: the join is eliminable only if the kept side drops
  // NULL keys exactly like the INNER join did.
  Memo memo;
  const Schema nullable_unique(
      "t1", {Column("id", ValueType::kInt64, Constraint(Constraint::kUnique))});
  const GroupId join_group = BuildSelfJoinMemo(&memo, nullable_unique);

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  const auto exprs = ReachableExpressions(memo, norm.root);
  EXPECT_TRUE(std::ranges::none_of(exprs, [](const auto& e) {
    return e.operation == LogicalOperator::kJoin;
  }));
  // The NULL rejection lands either in a selection or, once pushed, in the
  // kept scan group's filter.
  std::vector<std::string> preds;
  for (const auto& e : exprs) {
    if (e.predicate.has_value() && *e.predicate) {
      preds.push_back((*e.predicate)->ToString());
    }
    for (const GroupId c : e.children) {
      if (memo.Get(c).filter) {
        preds.push_back(memo.Get(c).filter->ToString());
      }
    }
  }
  if (memo.Get(norm.root).filter) {
    preds.push_back(memo.Get(norm.root).filter->ToString());
  }
  EXPECT_TRUE(std::ranges::any_of(preds, [](const std::string& p) {
    return p.find("IS NOT NULL") != std::string::npos &&
           p.find("t1_1.id") != std::string::npos;
  }));
}

TEST(CascadesTest, UniqueSemiToInnerRewrite) {
  {
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    memo.SetTableSchemas(
        {{"t1", Schema("t1", {Column("id", ValueType::kInt64),
                              Column("v", ValueType::kVarChar)})},
         {"t2", Schema("t2", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("extra", ValueType::kInt64)})}});
    const GroupId left = memo.EnsureGroup({"t1"});
    const GroupId right = memo.EnsureGroup({"t2"});
    const GroupId semi_group =
        memo.EnsureDerivedGroup({"t1", "t2"}, "semi_unique");
    memo.AddExpression(
        semi_group,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("t1", "id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("t2", "id")))});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi_group);

    const Memo& out = search.GetMemo();
    bool found_raw_inner = false;
    bool found_projected_inner = false;
    for (const auto& expr : out.Get(semi_group).expressions) {
      if (expr.operation == LogicalOperator::kJoin) {
        found_raw_inner = true;
      }
      if (expr.operation == LogicalOperator::kProjection &&
          expr.children.size() == 1 && expr.target_list.size() == 2 &&
          expr.output_schema.ColumnCount() == 2) {
        const auto& child_exprs = out.Get(expr.children[0]).expressions;
        for (const auto& ce : child_exprs) {
          if (ce.operation == LogicalOperator::kJoin &&
              ce.children.size() == 2 && ce.children[0] == left &&
              ce.children[1] == right) {
            found_projected_inner = true;
          }
        }
      }
    }
    EXPECT_FALSE(found_raw_inner);
    EXPECT_TRUE(found_projected_inner);
  }

  // Unknown left schema declines cleanly instead of emitting L+R columns.
  {
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    memo.SetTableSchemas(
        {{"t2", Schema("t2", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))})}});
    const GroupId left = memo.EnsureGroup({"t1"});
    const GroupId right = memo.EnsureGroup({"t2"});
    const GroupId semi_group =
        memo.EnsureDerivedGroup({"t1", "t2"}, "semi_unique_unknown_l");
    memo.AddExpression(
        semi_group,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("t1", "id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("t2", "id")))});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi_group);

    for (const auto& expr : search.GetMemo().Get(semi_group).expressions) {
      EXPECT_NE(expr.operation, LogicalOperator::kJoin);
      EXPECT_NE(expr.operation, LogicalOperator::kProjection);
    }
  }
}

TEST(CascadesTest, OuterToAntiJoinRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  // The rewrite is only sound when the null-tested column cannot be NULL in
  // a matched row: publish t2.id as a PRIMARY KEY (implies NOT NULL).
  memo.SetTableSchemas(
      {{"t2", Schema("t2", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId outer_join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "outer_join");
  memo.AddExpression(
      outer_join_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0});  // 0 = LeftOuter

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "null_filter");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {outer_join_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "id")),
                                       UnaryOperation::kIsNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_TRUE(RboPassFired(norm, "outer_to_anti"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_anti = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kAntiJoin &&
        expr.children.size() == 2 && expr.children[0] == left &&
        expr.children[1] == right) {
      found_anti = true;
      break;
    }
  }
  EXPECT_TRUE(found_anti);
}

TEST(CascadesTest, OuterToAntiJoinFiresOnNullableJoinKeyRejectedByOn) {
  // Lean proof (lean/TinylambOpt/Optimizer/OuterJoinToAntiJoin.lean): Even when
  // t2.id is nullable in the table schema, `ON t1.id = t2.id` is null-rejecting
  // on t2.id, so no matched row can carry t2.id = NULL; `WHERE t2.id IS NULL`
  // still selects strictly the unmatched rows and converts soundly to AntiJoin.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId outer_join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "outer_join");
  memo.AddExpression(
      outer_join_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "null_filter");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {outer_join_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "id")),
                                       UnaryOperation::kIsNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_TRUE(RboPassFired(norm, "outer_to_anti"));

  const auto& exprs = memo.Get(norm.root).expressions;
  const bool found_anti =
      std::ranges::any_of(exprs, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kAntiJoin;
      });
  EXPECT_TRUE(found_anti);
}

TEST(CascadesTest, OuterToAntiJoinRefusesNullableNonJoinColumn) {
  // A matched row whose non-join column t2.note is genuinely NULL satisfies
  // `t2.note IS NULL` (`ON t1.id = t2.id` does not reject NULLs on t2.note)
  // and would be dropped by AntiJoin; must refuse.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t2", Schema("t2", {Column("id", ValueType::kInt64),
                            Column("note", ValueType::kVarChar)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId outer_join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "outer_join");
  memo.AddExpression(
      outer_join_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "null_filter");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {outer_join_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "note")),
                                       UnaryOperation::kIsNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_FALSE(RboPassFired(norm, "outer_to_anti"));

  const auto& exprs = memo.Get(norm.root).expressions;
  const bool found_anti =
      std::ranges::any_of(exprs, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kAntiJoin;
      });
  EXPECT_FALSE(found_anti);
}

TEST(CascadesTest, OuterToAntiJoinRefusesNullSafeOnForNullableColumn) {
  // Null-safe `ON t1.id IS NOT DISTINCT FROM t2.id` can match NULL=NULL, so a
  // matched row can still have t2.id IS NULL; must refuse without NOT NULL.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId outer_join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "outer_join");
  memo.AddExpression(
      outer_join_group,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("t1", "id")),
                            BinaryOperation::kIsNotDistinctFrom,
                            ColumnValueExp(ColumnName("t2", "id"))),
                        .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "null_filter");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {outer_join_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "id")),
                                       UnaryOperation::kIsNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_FALSE(RboPassFired(norm, "outer_to_anti"));

  const auto& exprs = memo.Get(norm.root).expressions;
  const bool found_anti =
      std::ranges::any_of(exprs, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kAntiJoin;
      });
  EXPECT_FALSE(found_anti);
}

TEST(CascadesTest, OuterToAntiJoinPreservesLeftResidualConjunct) {
  // `WHERE t2.id IS NULL AND t1.x = 5`: bare kAntiJoin must NOT replace
  // sel_group directly (which would drop `t1.x = 5`), while Selection(t1.x = 5,
  // AntiJoin) IS generated so the left filter survives and pushes down.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64),
                            Column("x", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId outer_join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "outer_join");
  memo.AddExpression(
      outer_join_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0});

  Expression residual = BinaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp(ColumnName("t2", "id")),
                         UnaryOperation::kIsNull),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "x")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5}))));
  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "null_filter");
  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {outer_join_group},
                                       .predicate = residual});

  {
    Memo iso_memo = memo;
    normalize::RboOptions iso_opts;
    iso_opts.disabled_passes = {"push_filter_through_ops"};
    const normalize::NormalizedMemoRoot norm =
        RunRbo(iso_memo, sel_group, iso_opts);
    EXPECT_TRUE(RboPassFired(norm, "outer_to_anti"));

    const auto& exprs = iso_memo.Get(norm.root).expressions;
    const bool found_bare_anti =
        std::ranges::any_of(exprs, [](const LogicalExpression& expr) {
          return expr.operation == LogicalOperator::kAntiJoin;
        });
    EXPECT_FALSE(found_bare_anti);
    const bool found_filtered_anti =
        std::ranges::any_of(exprs, [&](const LogicalExpression& expr) {
          if (expr.operation != LogicalOperator::kSelection ||
              expr.children.size() != 1 || !expr.predicate ||
              !*expr.predicate) {
            return false;
          }
          return std::ranges::any_of(iso_memo.Get(expr.children[0]).expressions,
                                     [](const LogicalExpression& child_expr) {
                                       return child_expr.operation ==
                                              LogicalOperator::kAntiJoin;
                                     });
        });
    EXPECT_TRUE(found_filtered_anti);
  }

  // With push_filter_through_ops enabled, the left residual conjunct pushes
  // below AntiJoin onto the left child (`t1.x = 5`).
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_TRUE(RboPassFired(norm, "outer_to_anti"));
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
  const bool pushed_below_anti = std::ranges::any_of(
      memo.Get(norm.root).expressions, [&](const LogicalExpression& expr) {
        if (expr.operation != LogicalOperator::kAntiJoin ||
            expr.children.size() != 2) {
          return false;
        }
        const Group& lg = memo.Get(expr.children[0]);
        return (lg.filter &&
                lg.filter->ToString().find("t1.x") != std::string::npos) ||
               std::ranges::any_of(
                   lg.expressions, [](const LogicalExpression& le) {
                     return le.operation == LogicalOperator::kSelection &&
                            le.predicate && *le.predicate &&
                            (*le.predicate)->ToString().find("t1.x") !=
                                std::string::npos;
                   });
      });
  EXPECT_TRUE(pushed_below_anti);
}

TEST(CascadesTest, RightToLeftOuterJoinRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId right_outer_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "right_outer");
  memo.AddExpression(
      right_outer_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 1});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, right_outer_group);

  EXPECT_TRUE(RboPassFired(norm, "normalize_right_outer_join"));
  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_left_outer = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kOuterJoin && expr.join_type == 0 &&
        expr.children.size() == 2 && expr.children[0] == right &&
        expr.children[1] == left) {
      found_left_outer = true;
      break;
    }
  }
  EXPECT_TRUE(found_left_outer);
}

TEST(CascadesTest,
     PushFilterThroughCrossJoinPromotesInnerJoinsAndGuardsUnsafe) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  memo.SetTableSchemas({
      {"a", Schema("a", {Column("id", ValueType::kInt64),
                         Column("x", ValueType::kInt64)})},
      {"b", Schema("b", {Column("id", ValueType::kInt64)})},
      {"c", Schema("c", {Column("id", ValueType::kInt64)})},
  });
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId gc = memo.EnsureGroup({"c"});
  const GroupId xab = memo.EnsureDerivedGroup({"a", "b"}, "x_ab");
  ASSERT_TRUE(memo.AddExpression(
      xab, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                             .children = {ga, gb}}));
  const GroupId xabc = memo.EnsureDerivedGroup({"a", "b", "c"}, "x_abc");
  ASSERT_TRUE(memo.AddExpression(
      xabc, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                              .children = {xab, gc}}));
  const Expression safe_pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("a", "id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("b", "id"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("b", "id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "id")))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));
  const GroupId sel = memo.EnsureDerivedGroup({"a", "b", "c"}, "sel_xabc");
  ASSERT_TRUE(memo.AddExpression(
      sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {xabc},
                             .predicate = safe_pred}));
  const GroupId unsafe_sel =
      memo.EnsureDerivedGroup({"a", "b", "c"}, "sel_xabc_unsafe");
  ASSERT_TRUE(memo.AddExpression(
      unsafe_sel,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {xabc},
          .predicate = BinaryExpressionExp(
              BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                  BinaryOperation::kDivide,
                                  ColumnValueExp(ColumnName("a", "x"))),
              BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})))}));
  normalize::RboOptions opts;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "push_filter_through_ops") {
      opts.disabled_passes.insert(name);
    }
  }

  const normalize::NormalizedMemoRoot safe_norm = RunRbo(memo, sel, opts);
  const normalize::NormalizedMemoRoot unsafe_norm =
      RunRbo(memo, unsafe_sel, opts);

  EXPECT_TRUE(RboPassFired(safe_norm, "push_filter_through_ops"));
  const auto& root_exprs = memo.Get(safe_norm.root).expressions;
  ASSERT_EQ(root_exprs.size(), 1U);
  EXPECT_EQ(root_exprs[0].operation, LogicalOperator::kJoin);
  ASSERT_EQ(root_exprs[0].children.size(), 2U);
  EXPECT_EQ(memo.Get(root_exprs[0].children[0]).expressions[0].operation,
            LogicalOperator::kJoin);
  EXPECT_FALSE(RboPassFired(unsafe_norm, "push_filter_through_ops"));
  EXPECT_EQ(memo.Get(unsafe_norm.root).expressions[0].operation,
            LogicalOperator::kSelection);
}

TEST(CascadesTest, FullOuterJoinDecomposition) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId full_outer_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "full_outer");
  memo.AddExpression(
      full_outer_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 2});  // 2 = FullOuter

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(full_outer_group);

  const auto& exprs = search.GetMemo().Get(full_outer_group).expressions;
  bool found_union_all = false;
  bool found_padded_projection = false;
  for (const auto& expr : exprs) {
    if (expr.operation != LogicalOperator::kUnionAll ||
        expr.children.size() != 2) {
      continue;
    }
    found_union_all = true;
    const Group& padded = search.GetMemo().Get(expr.children[1]);
    for (const LogicalExpression& padded_expr : padded.expressions) {
      if (padded_expr.operation == LogicalOperator::kProjection &&
          padded_expr.output_schema.ColumnCount() == 2) {
        found_padded_projection = true;
      }
    }
  }
  EXPECT_TRUE(found_union_all);
  EXPECT_TRUE(found_padded_projection);
}

TEST(CascadesTest, PushDownLimitThroughJoin) {
  // D5 gate: push_down_limit_through_join is DISABLED because even when the
  // join key is unique on the right side (bounding matches at one), the
  // optimizer has no referential-integrity proof that every left row finds
  // >= 1 match; pushing LIMIT into the left side can therefore return fewer
  // rows.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "inner_join");
  memo.AddExpression(
      join_group,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id")))});

  const GroupId limit_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "limit_join");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {join_group},
                                       .limit_count = 10,
                                       .limit_offset = 5});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));

  // Without a proven 1:1 / FK containment certificate, no Limit may be pushed
  // into the inner join's children (either replacing or under the outer Limit).
  bool found_limit_pushed = false;
  for (size_t id = 0; id < memo.GroupCount(); ++id) {
    for (const auto& expr : memo.Get(GroupId(id)).expressions) {
      if (expr.operation != LogicalOperator::kJoin) {
        continue;
      }
      for (const GroupId child : expr.children) {
        for (const auto& child_expr : memo.Get(child).expressions) {
          if (child_expr.operation == LogicalOperator::kLimit) {
            found_limit_pushed = true;
            break;
          }
        }
      }
    }
  }
  EXPECT_FALSE(found_limit_pushed);
}

TEST(CascadesTest, NoOpWindowElimination) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "noop_window");
  memo.AddExpression(
      win_group,
      LogicalExpression{.operation = LogicalOperator::kWindow,
                        .children = {scan},
                        .target_list = {NamedExpression(
                            "c1", ColumnValueExp(ColumnName("t1", "id")))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, win_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_proj = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kProjection &&
        expr.children.size() == 1 && expr.children[0] == scan) {
      found_proj = true;
      break;
    }
  }
  EXPECT_TRUE(found_proj);
}

TEST(CascadesTest, LimitPrefixThroughUnorderedWindowFires) {
  Memo memo;
  // A values leaf stands in for the base relation: window-row estimates then
  // dominate the cost comparison without a catalog-backed scan. Build only
  // registers the relation in the join graph.
  (void)memo.Build({"t1"});
  std::vector<Row> wide_rows;
  wide_rows.reserve(1000);
  for (int64_t i = 1; i <= 1000; ++i) {
    wide_rows.push_back(Row({Value(i), Value(int64_t{i % 5})}));
  }
  const GroupId scan = memo.EnsureGroup({"t1"});
  memo.AddExpression(
      scan, LogicalExpression{.operation = LogicalOperator::kValues,
                              .values = std::move(wide_rows),
                              .output_schema = Schema(
                                  "t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)})});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression(
              "rn", Expression(PrefixWindowCall("ROW_NUMBER", {},
                                                {ColumnValueExp("t1.part")})))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)}),
          .partition_by = {ColumnValueExp("t1.part")}});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3,
                                       .limit_offset = 2});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));

  EXPECT_TRUE(GroupHasLimitWithDifferentChild(memo, norm.root, win_group));
  EXPECT_TRUE(AnyWindowHasLimitedChild(memo));
  // The inner cut under the window is a prefix: it must keep offset+count
  // rows from the start (OFFSET applied once, by the outer Limit). Skipping
  // the OFFSET twice would drop rows and renumber the survivors.
  bool saw_prefix_cut = false;
  for (size_t g = 0; g < memo.GroupCount(); ++g) {
    for (const LogicalExpression& expr : memo.Get(GroupId(g)).expressions) {
      if (expr.operation == LogicalOperator::kLimit && !expr.children.empty() &&
          expr.children[0] == scan) {
        EXPECT_EQ(expr.limit_count, 5U);
        EXPECT_EQ(expr.limit_offset, 0U);
        saw_prefix_cut = true;
      }
    }
  }
  EXPECT_TRUE(saw_prefix_cut);

  // Lowering the normalized root nests the window BETWEEN two limits so the
  // window only materializes the kept prefix.
  const RuleSet empty_rules;
  SearchEngine costing(std::move(memo), empty_rules);
  const std::optional<BestPlan> best = costing.Optimize(
      norm.root, PhysicalProperties{}, DefaultImplementationRules());
  ASSERT_TRUE(best.has_value());
  if (!best.has_value()) {
    return;
  }
  ASSERT_TRUE(best->plan);
  std::ostringstream rendered;
  rendered << best->plan;
  const std::string tree = rendered.str();
  const size_t window_at = tree.find("Window");
  ASSERT_NE(window_at, std::string::npos);
  EXPECT_NE(tree.find("Limit:", window_at + 1), std::string::npos);
}

TEST(CascadesTest, LimitPrefixThroughOrderedWindowFusesTopN) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t1"}, "sort_below");
  memo.AddExpression(
      sort_group,
      LogicalExpression{.operation = LogicalOperator::kSort,
                        .children = {scan},
                        .target_list = {NamedExpression(
                            "", ColumnValueExp(ColumnName("t1", "id")))},
                        .sort_ascending = {true}});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {sort_group},
          .target_list = {NamedExpression(
              "run", Expression(PrefixWindowCall(
                         "SUM", {ColumnValueExp("t1.val")}, {},
                         {{.expression = ColumnValueExp(ColumnName("t1", "id")),
                           .ascending = true}},
                         true)))},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)})});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));

  ASSERT_TRUE(AnyWindowHasLimitedChild(memo));
  // Sharpen it: some kWindow's child group holds the fused TopN with the
  // original limit count.
  bool found_fused_topn = false;
  for (size_t id = 0; id < memo.GroupCount(); ++id) {
    for (const LogicalExpression& window : memo.Get(GroupId(id)).expressions) {
      if (window.operation != LogicalOperator::kWindow ||
          window.children.size() != 1) {
        continue;
      }
      for (const LogicalExpression& limited :
           memo.Get(window.children[0]).expressions) {
        if (limited.operation == LogicalOperator::kTopN &&
            limited.limit_count == 3) {
          found_fused_topn = true;
        }
      }
    }
  }
  EXPECT_TRUE(found_fused_topn);
}

TEST(CascadesTest, DefaultFrameWindowKeepsLimitAbove) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression(
              "wide",
              Expression(PrefixWindowCall("SUM", {ColumnValueExp("t1.val")},
                                          {ColumnValueExp("t1.part")})))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)}),
          .partition_by = {ColumnValueExp("t1.part")}});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

  // The default frame spans the whole partition, so truncating the input
  // would change every value: the exception must not fire.
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, MixedFrameWindowKeepsLimitAbove) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  // Both calls are individually stable under truncation (backward-only ROWS
  // frames), so only the mixed-spec check can keep the limit above the window.
  // A signature that ignores the frame would treat them as one spec and mix
  // two semantically different windows in a single derived memo group.
  auto call_all = PrefixWindowCall("SUM", {ColumnValueExp("t1.val")},
                                   {ColumnValueExp("t1.part")},
                                   /*order_by=*/{}, /*has_frame=*/true);
  auto call_recent = PrefixWindowCall("SUM", {ColumnValueExp("t1.val")},
                                      {ColumnValueExp("t1.part")},
                                      /*order_by=*/{}, /*has_frame=*/true);
  call_recent->frame_start.type = WindowFrameBoundType::kOffsetPreceding;
  call_recent->frame_start.offset = ConstantValueExp(Value(int64_t{1}));
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression("all", Expression(call_all)),
                          NamedExpression("recent", Expression(call_recent))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)}),
          .partition_by = {ColumnValueExp("t1.part")}});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, CumeDistWindowKeepsLimitAbove) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t1"}, "sort_below");
  memo.AddExpression(
      sort_group,
      LogicalExpression{.operation = LogicalOperator::kSort,
                        .children = {scan},
                        .target_list = {NamedExpression(
                            "", ColumnValueExp(ColumnName("t1", "id")))},
                        .sort_ascending = {true}});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {sort_group},
          .target_list = {NamedExpression(
              "cd", Expression(PrefixWindowCall(
                        "CUME_DIST", {}, {},
                        {{.expression = ColumnValueExp(ColumnName("t1", "id")),
                          .ascending = true}})))},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64)})});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

  // CUME_DIST divides by the partition size, so truncating the input
  // changes the surviving values even though the sort delivers the spec.
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, AuditFrameIgnoringWindowsKeepLimitAbove) {
  for (const std::string function :
       {"CUME_DIST", "PERCENT_RANK", "NTILE", "LEAD", "PERCENTILE_CONT",
        "PERCENTILE_DISC"}) {
    SCOPED_TRACE(function);
    Memo memo;
    (void)memo.Build({"t1"});
    const GroupId scan = memo.EnsureGroup({"t1"});
    const GroupId sort_group = memo.EnsureDerivedGroup({"t1"}, "sort_below");
    memo.AddExpression(
        sort_group,
        LogicalExpression{.operation = LogicalOperator::kSort,
                          .children = {scan},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("t1", "id")))},
                          .sort_ascending = {true}});
    const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
    memo.AddExpression(
        win_group,
        LogicalExpression{
            .operation = LogicalOperator::kWindow,
            .children = {sort_group},
            .target_list = {NamedExpression(
                "cd",
                Expression(PrefixWindowCall(
                    function, {}, {},
                    {{.expression = ColumnValueExp(ColumnName("t1", "id")),
                      .ascending = true}},
                    true)))},
            .output_schema = Schema("t1", {Column("id", ValueType::kInt64)})});
    const GroupId limit_group =
        memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
    memo.AddExpression(limit_group,
                       LogicalExpression{.operation = LogicalOperator::kLimit,
                                         .children = {win_group},
                                         .limit_count = 3});

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
    EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

    // Each of these window functions depends on rows beyond a truncated prefix
    // or on the full partition size, so the limit must remain above the window.
    EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
  }
}

TEST(CascadesTest, OrderedWindowRejectsMismatchedSortKeys) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t1"}, "sort_other");
  memo.AddExpression(
      sort_group,
      LogicalExpression{.operation = LogicalOperator::kSort,
                        .children = {scan},
                        .target_list = {NamedExpression(
                            "", ColumnValueExp(ColumnName("t1", "val")))},
                        .sort_ascending = {true}});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {sort_group},
          .target_list = {NamedExpression(
              "rn", Expression(PrefixWindowCall(
                        "ROW_NUMBER", {}, {},
                        {{.expression = ColumnValueExp(ColumnName("t1", "id")),
                          .ascending = true}})))},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)})});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

  // The sort below the window does not deliver the window's order; the
  // truncated stream would not be a partition-order prefix.
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, NestedWindowLayerRefusesLimitPrefix) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId inner_group = memo.EnsureDerivedGroup({"t1"}, "win_inner");
  memo.AddExpression(
      inner_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression(
              "wide",
              Expression(PrefixWindowCall("SUM", {ColumnValueExp("t1.val")},
                                          {ColumnValueExp("t1.part")})))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)}),
          .partition_by = {ColumnValueExp("t1.part")}});
  const GroupId outer_group = memo.EnsureDerivedGroup({"t1"}, "win_outer");
  memo.AddExpression(
      outer_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {inner_group},
          .target_list = {NamedExpression(
              "rn", Expression(PrefixWindowCall("ROW_NUMBER", {})))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)})});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {outer_group},
                                       .limit_count = 3});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

  // The outer call is prefix-stable, but truncating between the layers
  // would also cut the inner whole-partition window; refusing is the safe
  // stance until the gate learns to check the layers recursively.
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, UnorderedRuleRefusesOrderedWindow) {
  // Rule A (the Sort-less route) only covers order-free windows: with order
  // keys, emit order disagrees with partition order and a limit under the
  // window would shift the surviving rows' ranks (M3 guard).
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression(
              "rn", Expression(PrefixWindowCall(
                        "ROW_NUMBER", {},
                        /*partition_by=*/{},
                        /*order_by=*/
                        {{.expression = ColumnValueExp(ColumnName("t1", "v")),
                          .ascending = true}})))},
          .output_schema = Schema("t1", {Column("v", ValueType::kInt64)})});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_over_win");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {win_group},
                                       .limit_count = 2});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));
  EXPECT_FALSE(AnyWindowHasLimitedChild(memo));
}

TEST(CascadesTest, ProjectionCseAndPruning) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId proj_group = memo.EnsureDerivedGroup({"t1"}, "dup_proj");
  memo.AddExpression(
      proj_group,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {scan},
          .target_list = {
              NamedExpression("c1", ColumnValueExp(ColumnName("t1", "id"))),
              NamedExpression("c1", ColumnValueExp(ColumnName("t1", "id"))),
              NamedExpression("c2",
                              ColumnValueExp(ColumnName("t1", "score")))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, proj_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_projections"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_reduced_arity = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kProjection &&
        expr.target_list.size() != 3) {
      found_reduced_arity = true;
      break;
    }
  }
  EXPECT_FALSE(found_reduced_arity);
}

TEST(CascadesTest, MergeProjectionsPropagatesConstants) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId inner_proj = memo.EnsureDerivedGroup({"t1"}, "const_proj");
  memo.AddExpression(
      inner_proj,
      LogicalExpression{.operation = LogicalOperator::kProjection,
                        .children = {scan},
                        .target_list = {NamedExpression(
                            "c_const", ConstantValueExp(Value(int64_t{42})))}});

  const GroupId outer_proj = memo.EnsureDerivedGroup({"t1"}, "outer_proj");
  memo.AddExpression(
      outer_proj, LogicalExpression{
                      .operation = LogicalOperator::kProjection,
                      .children = {inner_proj},
                      .target_list = {NamedExpression(
                          "out", BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("", "c_const")),
                                     BinaryOperation::kAdd,
                                     ConstantValueExp(Value(int64_t{1}))))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_proj);
  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_prop = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kProjection &&
        !expr.target_list.empty() &&
        expr.children == std::vector<GroupId>{scan}) {
      if (expr.target_list[0].expression &&
          expr.target_list[0].expression->Type() == TypeTag::kBinaryExp) {
        const auto& bin = expr.target_list[0].expression->AsBinaryExpression();
        if (bin.Left()->Type() == TypeTag::kConstantValue) {
          found_prop = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_prop);
}

TEST(CascadesTest, PushProjectionBelowJoinWidthControl) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId join_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "join_width");
  memo.AddExpression(
      join_group,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id")))});

  const GroupId proj_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "proj_over_join");
  memo.AddExpression(
      proj_group,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {join_group},
          .target_list = {
              NamedExpression("c1", ColumnValueExp(ColumnName("t1", "id"))),
              NamedExpression("c2", ColumnValueExp(ColumnName("t2", "id")))}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(proj_group);

  const auto& exprs = search.GetMemo().Get(proj_group).expressions;
  bool found_width_control = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kProjection &&
        expr.children.size() == 1) {
      const Group& join_child = search.GetMemo().Get(expr.children[0]);
      for (const auto& jexpr : join_child.expressions) {
        if (jexpr.operation == LogicalOperator::kJoin &&
            jexpr.children.size() == 2) {
          const Group& left_child = search.GetMemo().Get(jexpr.children[0]);
          for (const auto& child_expr : left_child.expressions) {
            if (child_expr.operation == LogicalOperator::kProjection) {
              found_width_control = true;
              break;
            }
          }
          if (found_width_control) {
            break;
          }
        }
      }
      if (found_width_control) {
        break;
      }
    }
  }
  EXPECT_TRUE(found_width_control);
}

TEST(CascadesTest, MergeProjectionsCompose) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId inner_proj = memo.EnsureDerivedGroup({"t1"}, "inner_p");
  memo.AddExpression(
      inner_proj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {scan},
          .target_list = {NamedExpression(
              "b", BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "a")),
                                       BinaryOperation::kAdd,
                                       ConstantValueExp(Value(int64_t{1}))))}});

  const GroupId outer_proj = memo.EnsureDerivedGroup({"t1"}, "outer_p");
  memo.AddExpression(
      outer_proj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {inner_proj},
          .target_list = {NamedExpression(
              "c", BinaryExpressionExp(ColumnValueExp(ColumnName("", "b")),
                                       BinaryOperation::kMultiply,
                                       ConstantValueExp(Value(int64_t{2}))))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_proj);
  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_composed = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kProjection &&
        expr.children.size() == 1 && expr.children[0] == scan) {
      found_composed = true;
      break;
    }
  }
  EXPECT_TRUE(found_composed);
}

TEST(CascadesTest, RemovedDeadAndDuplicateLogicalRulesAreAbsent) {
  const RuleSet& rules = RuleSet::Default();
  EXPECT_FALSE(rules.Contains("semi_reduction_pushdown_semi_join"));
  EXPECT_FALSE(rules.Contains("semi_reduction_pushdown_anti_join"));
  EXPECT_FALSE(rules.Contains("count_not_null_to_count_star"));
  EXPECT_FALSE(rules.Contains("filter_aggregate_pushdown"));
  EXPECT_FALSE(rules.Contains("push_semi_join_through_inner_join"));
  EXPECT_FALSE(rules.Contains("distinct_eager_over_join"));
  EXPECT_FALSE(rules.Contains("eager_distinct_fact_keys_before_join"));
  EXPECT_FALSE(rules.Contains("disjoint_union_group_by_bypass"));
  EXPECT_FALSE(rules.Contains("push_not_through_expression"));
  EXPECT_FALSE(rules.Contains("functional_dependency_filter_reduction"));
  EXPECT_FALSE(rules.Contains("not_null_is_not_null_elimination"));
  EXPECT_FALSE(rules.Contains("cast_pushdown_on_comparison"));
  EXPECT_FALSE(rules.Contains("extract_year_sargable"));
  EXPECT_FALSE(rules.Contains("comparison_self_predicates"));
  EXPECT_FALSE(rules.Contains("semi_join_inner_join_reorder"));
  EXPECT_TRUE(rules.Contains("eager_distinct_below_join"));
  EXPECT_TRUE(rules.Contains("aggregate_union_transpose"));
  EXPECT_TRUE(rules.Contains("cte_inline_consumer"));
  EXPECT_FALSE(rules.Contains("count_star_rewrite_on_not_null"));
  EXPECT_FALSE(rules.Contains("dynamic_filter_pushdown_join"));
  EXPECT_EQ(rules.Rules().size(), 19U);
}

TEST(CascadesTest, JoinPredicateTransitivity) {
  // Stage 1b does not synthesize a redundant 3rd `t1.a = t3.c` edge on the
  // same kJoin (Stage 1a handles edge synthesis); instead,
  // tree_equivalence_propagate transfers filters transitively across an
  // equality chain and fails closed when table schemas are missing.
  const Expression p1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("t2", "b")));
  const Expression p2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t2", "b")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("t3", "c")));
  const Expression joint_predicate =
      BinaryExpressionExp(p1, BinaryOperation::kAnd, p2);
  const Expression t1_filter = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{7})));

  {
    Memo no_schema_memo;
    (void)no_schema_memo.Build({"t1", "t2", "t3"});
    const GroupId g1 = no_schema_memo.EnsureGroup({"t1"});
    const GroupId g3 = no_schema_memo.EnsureGroup({"t3"});
    const GroupId join12 = no_schema_memo.EnsureGroup({"t1", "t2"});
    const GroupId root =
        no_schema_memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "root");
    no_schema_memo.MergeScanFilter(g1, t1_filter);
    no_schema_memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {join12, g3},
                                .predicate = joint_predicate});

    const normalize::NormalizedMemoRoot norm =
        RunRbo(no_schema_memo, root, {}, /*allow_strengthen_base_scans=*/true);
    EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
    EXPECT_FALSE(no_schema_memo.Get(g3).filter);
  }

  Memo memo;
  (void)memo.Build({"t1", "t2", "t3"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("a", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("b", ValueType::kInt64)})},
       {"t3", Schema("t3", {Column("c", ValueType::kInt64)})}});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId g3 = memo.EnsureGroup({"t3"});
  const GroupId join12 = memo.EnsureGroup({"t1", "t2"});
  const GroupId root = memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "root");
  memo.MergeScanFilter(g1, t1_filter);
  memo.AddExpression(root,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {join12, g3},
                                       .predicate = joint_predicate});

  const normalize::NormalizedMemoRoot norm =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));

  const Expression t2_filter = memo.Get(g2).filter;
  const Expression t3_filter = memo.Get(g3).filter;
  ASSERT_TRUE(t2_filter);
  ASSERT_TRUE(t3_filter);
  EXPECT_NE(t2_filter->ToString().find("t2.b = 7"), std::string::npos)
      << t2_filter->ToString();
  EXPECT_NE(t3_filter->ToString().find("t3.c = 7"), std::string::npos)
      << t3_filter->ToString();
}

TEST(CascadesTest, InferredInequalityPushdown) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("x", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("y", ValueType::kInt64)})}});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId join_group = memo.EnsureDerivedGroup({"t1", "t2"}, "root_join");

  // t1 has filter t1.x > 10
  memo.MergeScanFilter(
      g1, BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "x")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{10}))));

  // join condition t1.x = t2.y
  memo.AddExpression(
      join_group,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {g1, g2},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "x")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "y")))});

  const normalize::NormalizedMemoRoot norm =
      RunRbo(memo, join_group, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));

  const Expression t2_filter = memo.Get(g2).filter;
  ASSERT_TRUE(t2_filter);
  const std::string filter_str = t2_filter->ToString();
  EXPECT_NE(filter_str.find("t2.y > 10"), std::string::npos);
}

TEST(CascadesTest, RedundantJoinPredicateElimination) {
  Memo memo;
  (void)memo.Build({"t1", "t2", "t3"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("a", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("b", ValueType::kInt64)})},
       {"t3", Schema("t3", {Column("c", ValueType::kInt64)})}});
  const GroupId g12 = memo.EnsureGroup({"t1", "t2"});
  const GroupId g3 = memo.EnsureGroup({"t3"});
  const GroupId root = memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "root");

  const Expression p1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("t2", "b")));
  const Expression p2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t2", "b")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("t3", "c")));
  const Expression p3 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("t3", "c")));

  const Expression joint_predicate =
      BinaryExpressionExp(BinaryExpressionExp(p1, BinaryOperation::kAnd, p2),
                          BinaryOperation::kAnd, p3);

  memo.AddExpression(root,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {g12, g3},
                                       .predicate = joint_predicate});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);
  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_reduced = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kJoin && expr.predicate &&
        *expr.predicate) {
      const std::string pred_str = (*expr.predicate)->ToString();
      // Reduced expression will have only 2 equality terms (fewer than the
      // original 3 terms).
      size_t eq_count = 0;
      size_t pos = 0;
      while ((pos = pred_str.find('=', pos)) != std::string::npos) {
        ++eq_count;
        ++pos;
      }
      if (eq_count == 2) {
        found_reduced = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_reduced);
}

TEST(CascadesTest, IntersectExceptCostBasedLowering) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId intersect_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "intersect_root");
  const GroupId except_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "except_root");

  memo.AddExpression(
      intersect_group,
      LogicalExpression{.operation = LogicalOperator::kIntersect,
                        .children = {g1, g2},
                        .target_list = {NamedExpression(
                            "id", ColumnValueExp(ColumnName("t1", "id")))}});

  memo.AddExpression(
      except_group,
      LogicalExpression{.operation = LogicalOperator::kExcept,
                        .children = {g1, g2},
                        .target_list = {NamedExpression(
                            "id", ColumnValueExp(ColumnName("t1", "id")))}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(intersect_group);
  search.ExploreForTest(except_group);

  // Both lowerings publish the join through a Distinct wrapper (the set
  // operations are DISTINCT; the raw joins keep left-side multiplicity).
  auto contains_wrapped_join = [](const Memo& search_memo, const Group& group,
                                  LogicalOperator join_op) {
    for (const auto& expr : group.expressions) {
      if (expr.operation != LogicalOperator::kDistinct ||
          expr.children.size() != 1) {
        continue;
      }
      for (const auto& join_expr :
           search_memo.Get(expr.children[0]).expressions) {
        if (join_expr.operation == join_op) {
          return true;
        }
      }
    }
    return false;
  };
  EXPECT_TRUE(contains_wrapped_join(search.GetMemo(),
                                    search.GetMemo().Get(intersect_group),
                                    LogicalOperator::kSemiJoin));
  EXPECT_TRUE(contains_wrapped_join(search.GetMemo(),
                                    search.GetMemo().Get(except_group),
                                    LogicalOperator::kAntiJoin));
}

// Set-op row comparison treats NULLs as equal ("NULL is a duplicate of
// NULL"), so the lowering must join on IS NOT DISTINCT FROM. Plain `=`
// would drop null-bearing rows from INTERSECT and wrongly keep them in
// EXCEPT, and the Distinct wrapper cannot repair either.
TEST(CascadesTest, IntersectExceptLoweringUsesNullSafeRowEquality) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId intersect_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "intersect_null_root");
  const GroupId except_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "except_null_root");

  memo.AddExpression(
      intersect_group,
      LogicalExpression{.operation = LogicalOperator::kIntersect,
                        .children = {g1, g2},
                        .target_list = {NamedExpression(
                            "id", ColumnValueExp(ColumnName("t1", "id")))}});

  memo.AddExpression(
      except_group,
      LogicalExpression{.operation = LogicalOperator::kExcept,
                        .children = {g1, g2},
                        .target_list = {NamedExpression(
                            "id", ColumnValueExp(ColumnName("t1", "id")))}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(intersect_group);
  search.ExploreForTest(except_group);

  auto join_predicate_uses_null_safe =
      [](const Memo& search_memo, const Group& group, LogicalOperator join_op) {
        bool found_join = false;
        for (const auto& expr : group.expressions) {
          if (expr.operation != LogicalOperator::kDistinct ||
              expr.children.size() != 1) {
            continue;
          }
          for (const auto& join_expr :
               search_memo.Get(expr.children[0]).expressions) {
            if (join_expr.operation != join_op || !join_expr.predicate ||
                !*join_expr.predicate) {
              continue;
            }
            found_join = true;
            for (const Expression& conjunct :
                 SplitConjuncts(*join_expr.predicate)) {
              EXPECT_EQ(conjunct->Type(), TypeTag::kBinaryExp);
              EXPECT_EQ(conjunct->AsBinaryExpression().Op(),
                        BinaryOperation::kIsNotDistinctFrom);
            }
          }
        }
        return found_join;
      };
  EXPECT_TRUE(join_predicate_uses_null_safe(
      search.GetMemo(), search.GetMemo().Get(intersect_group),
      LogicalOperator::kSemiJoin));
  EXPECT_TRUE(join_predicate_uses_null_safe(search.GetMemo(),
                                            search.GetMemo().Get(except_group),
                                            LogicalOperator::kAntiJoin));
}

TEST(CascadesTest, UnnestFilterPushdown) {
  Memo memo;
  const GroupId scan = memo.Build({"t1"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})}});
  const GroupId unnest_group = memo.EnsureDerivedGroup({"t1"}, "unnest_grp");
  memo.AddExpression(unnest_group,
                     LogicalExpression{.operation = LogicalOperator::kUnnest,
                                       .children = {scan},
                                       .unnest_alias = "elem"});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1"}, "sel_unnest");
  Expression pred = BinaryExpressionExp(ColumnValueExp("t1.id"),
                                        BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(int64_t{10})));
  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {unnest_group},
                                       .predicate = pred});

  normalize::RboOptions opts;
  opts.disabled_passes.insert("push_filter_to_scan");
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group, opts);
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_pushed = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kUnnest &&
        expr.children.size() == 1 && expr.children[0] != unnest_group) {
      const auto& child_exprs = memo.Get(expr.children[0]).expressions;
      for (const auto& child_expr : child_exprs) {
        if (child_expr.operation == LogicalOperator::kSelection &&
            child_expr.children.size() == 1 && child_expr.children[0] == scan) {
          found_pushed = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_pushed);
}

TEST(CascadesTest, ConstantUnnestArrayFoldsToValues) {
  // A stand-alone UNNEST over the one-row dummy leaf with a constant array
  // argument IS the expanded element list: constant_unnest_to_values adds
  // the equivalent kValues node (with WITH OFFSET folded into the counter).
  Memo memo;
  const GroupId dummy = memo.EnsureDerivedGroup({}, "dummy_unnest");
  memo.AddExpression(
      dummy, LogicalExpression{.operation = LogicalOperator::kDummyScan});
  const GroupId unnest_group = memo.EnsureDerivedGroup({}, "unnest_grp");
  memo.AddExpression(
      unnest_group,
      LogicalExpression{
          .operation = LogicalOperator::kUnnest,
          .children = {dummy},
          .predicate = ConstantValueExp(Value::Array(
              {Value(int64_t{9}), Value(int64_t{4}), Value(int64_t{7})},
              "INT64")),
          .unnest_alias = "x",
          .offset_alias = "o"});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, unnest_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));

  const LogicalExpression* folded = nullptr;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation == LogicalOperator::kValues) {
      folded = &expression;
    }
  }
  ASSERT_TRUE(folded != nullptr);
  ASSERT_EQ(folded->values.size(), 3U);
  EXPECT_EQ(folded->values[0], Row({Value(9), Value(int64_t{0})}));
  EXPECT_EQ(folded->values[1], Row({Value(4), Value(int64_t{1})}));
  EXPECT_EQ(folded->values[2], Row({Value(7), Value(int64_t{2})}));
  ASSERT_EQ(folded->output_schema.ColumnCount(), 2U);
  auto lower = [](std::string_view text) {
    std::string out(text);
    std::ranges::transform(out, out.begin(), [](unsigned char c) {
      return static_cast<char>(std::tolower(c));
    });
    return out;
  };
  EXPECT_EQ(lower(folded->output_schema.GetColumn(0).Name().name), "x");
  EXPECT_EQ(lower(folded->output_schema.GetColumn(1).Name().name), "o");
  EXPECT_EQ(folded->output_schema.GetColumn(1).Type(), ValueType::kInt64);
}

TEST(CascadesTest, ConstantUnnestKeepsRuntimeWhenNotFoldable) {
  // Two refusals: a non-array constant keeps the runtime UNNEST (the
  // executor produces the UNNEST(scalar) error), and a driving input that is
  // more than the one-row dummy leaf cannot become a plain Values node.
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId dummy_two = memo.EnsureDerivedGroup({}, "dummy_two");
  memo.AddExpression(
      dummy_two, LogicalExpression{.operation = LogicalOperator::kDummyScan});
  const GroupId scalar_group = memo.EnsureDerivedGroup({}, "unnest_scalar");
  memo.AddExpression(
      scalar_group,
      LogicalExpression{.operation = LogicalOperator::kUnnest,
                        .children = {dummy_two},
                        .predicate = ConstantValueExp(Value(int64_t{5})),
                        .unnest_alias = "x"});
  const GroupId scan_group = memo.EnsureDerivedGroup({"t1"}, "unnest_scan");
  memo.AddExpression(
      scan_group,
      LogicalExpression{.operation = LogicalOperator::kUnnest,
                        .children = {scan},
                        .predicate = ConstantValueExp(Value::Array(
                            {Value(int64_t{9}), Value(int64_t{7})}, "INT64")),
                        .unnest_alias = "x"});

  const normalize::NormalizedMemoRoot scalar_norm = RunRbo(memo, scalar_group);
  const normalize::NormalizedMemoRoot scan_norm = RunRbo(memo, scan_group);
  EXPECT_FALSE(RboPassFired(scalar_norm, "simplify_setops_unnest_cte"));
  EXPECT_FALSE(RboPassFired(scan_norm, "simplify_setops_unnest_cte"));

  for (const GroupId group : {scalar_norm.root, scan_norm.root}) {
    for (const LogicalExpression& expression : memo.Get(group).expressions) {
      EXPECT_NE(expression.operation, LogicalOperator::kValues);
    }
  }
}

TEST(CascadesTest, RecursiveTerminationPredicatePushdown) {
  // Production shape: an opaque childless kRecursiveCte leaf with a depth
  // column; a depth-window Selection above it narrows the driver's depth
  // bounds (post-filter `depth <= N` equals stopping the fixpoint at N
  // because every row at depth <= N is produced by iteration N).
  Memo memo;
  (void)memo.Build({"rec_table"});
  const GroupId cte_group = memo.EnsureDerivedGroup({"rec_table"}, "cte_grp");
  LogicalExpression cte{.operation = LogicalOperator::kRecursiveCte,
                        .cte_name = "rec_table"};
  cte.depth_spec =
      RecursiveDepthSpec{.column = "n", .lower = 0, .upper = 1 << 20};
  memo.AddExpression(cte_group, cte);

  const GroupId sel_group = memo.EnsureDerivedGroup({"rec_table"}, "sel_cte");
  Expression term_pred = BinaryExpressionExp(
      ColumnValueExp("rec_table.n"), BinaryOperation::kLessThanEquals,
      ConstantValueExp(Value(int64_t{100})));
  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {cte_group},
                                       .predicate = term_pred});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_narrowed = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kRecursiveCte &&
        expr.children.empty() && expr.depth_spec.has_value() &&
        expr.depth_spec->upper == 100 && expr.depth_spec->lower == 0) {
      found_narrowed = true;
    }
  }
  EXPECT_TRUE(found_narrowed);
}

TEST(CascadesTest, TransitiveInferencePropagatesInIsNotNullAndLike) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)})}});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId root = memo.EnsureDerivedGroup({"t1", "t2"}, "join_root");
  memo.MergeScanFilter(
      g1, CombineConjuncts(
              {InExpressionExp(ColumnValueExp(ColumnName("t1", "id")),
                               {ConstantValueExp(Value(int64_t{1})),
                                ConstantValueExp(Value(int64_t{2}))}),
               UnaryExpressionExp(ColumnValueExp(ColumnName("t1", "id")),
                                  UnaryOperation::kIsNotNull),
               BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "name")),
                                   BinaryOperation::kLike,
                                   ConstantValueExp(Value("abc%")))}));
  memo.AddExpression(
      root,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {g1, g2},
          .predicate = CombineConjuncts(
              {BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "id")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("t2", "id"))),
               BinaryExpressionExp(
                   ColumnValueExp(ColumnName("t1", "name")),
                   BinaryOperation::kEquals,
                   ColumnValueExp(ColumnName("t2", "name")))})});

  const normalize::NormalizedMemoRoot norm =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));

  const Expression t2_filter = memo.Get(g2).filter;
  ASSERT_NE(t2_filter, nullptr);
  const std::string filter_text = t2_filter->ToString();
  EXPECT_NE(filter_text.find("t2.id IN"), std::string::npos) << filter_text;
  EXPECT_NE(filter_text.find("IS NOT NULL"), std::string::npos) << filter_text;
  EXPECT_NE(filter_text.find("t2.name LIKE"), std::string::npos) << filter_text;
}

TEST(CascadesTest, WindowExpressionIdentityIncludesInnerOrderBy) {
  auto make_window = [](const char* order_col, bool ascending) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = "ARRAY_AGG";
    w->args = {ColumnValueExp(ColumnName("t1", "x"))};
    w->inner_order_by = {WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("t1", order_col)),
        .ascending = ascending,
        .nulls_first = std::nullopt}};
    return w;
  };
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_inner_ord");
  const LogicalExpression w1{
      .operation = LogicalOperator::kWindow,
      .children = {scan},
      .target_list = {NamedExpression("$win0", make_window("y", true))}};
  const LogicalExpression w2{
      .operation = LogicalOperator::kWindow,
      .children = {scan},
      .target_list = {NamedExpression("$win0", make_window("z", true))}};
  const LogicalExpression w3{
      .operation = LogicalOperator::kWindow,
      .children = {scan},
      .target_list = {NamedExpression("$win0", make_window("y", false))}};

  const bool added1 = memo.AddExpression(win_group, w1);
  const bool added2 = memo.AddExpression(win_group, w2);
  const bool added3 = memo.AddExpression(win_group, w3);

  EXPECT_TRUE(added1);
  EXPECT_TRUE(added2);
  EXPECT_TRUE(added3);
  EXPECT_NE(w1.Fingerprint(), w2.Fingerprint());
  EXPECT_NE(w1.Fingerprint(), w3.Fingerprint());
  EXPECT_EQ(memo.Get(win_group).expressions.size(), 3U);
}

TEST(CascadesTest,
     NoOpWindowEliminationDeclinesWhenChildSchemaUnknownDropsCols) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group =
      memo.EnsureDerivedGroup({"t1"}, "noop_window_passthrough");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {
              NamedExpression("c1", ColumnValueExp(ColumnName("t1", "id")))},
          .output_schema = Schema("t1", {Column("id", ValueType::kInt64),
                                         Column("c1", ValueType::kInt64)})});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, win_group);
  EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));

  bool found_proj = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kProjection) {
      found_proj = true;
      break;
    }
  }
  EXPECT_FALSE(found_proj);
}

TEST(CascadesTest, MemoColumnRegistryRelBitSetLiftAndInMemoJe) {
  std::vector<std::string> rels;
  std::vector<ConjunctInfo> conjs;
  rels.reserve(100);
  for (size_t i = 0; i < 100; ++i) {
    rels.push_back("t" + std::to_string(i));
  }
  for (size_t i = 0; i + 1 < 100; ++i) {
    conjs.push_back(ConjunctInfo{
        .conjunct = BinaryExpressionExp(ColumnValueExp(rels[i] + ".k"),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp(rels[i + 1] + ".k")),
        .relations = {rels[i], rels[i + 1]}});
  }

  Memo memo;
  ASSERT_TRUE(memo.TryBuild(rels, conjs).HasValue());
  const GroupId root = memo.EnsureGroup(rels);

  ASSERT_NE(root, kInvalidGroup);
  EXPECT_EQ(memo.Get(root).rel_bits.PopCount(), 100U);
  EXPECT_TRUE(memo.Get(root).rel_bits.Test(99));
  EXPECT_TRUE(memo.InducedSubgraphConnected(memo.Get(root).rel_bits));
  EXPECT_TRUE(memo.HasBinarySpanningGraph());
  EXPECT_TRUE(memo.RegisterAuxRelation("$sub_extra_64"));
  EXPECT_TRUE(memo.RegisterAuxRelation("$sub_extra_65"));

  // ColumnRegistry handles self-join distinct aliases and dotted aliases.
  const plan_ir::TableOccId occ_a = memo.Columns().TableCount() > 0
                                        ? *memo.TableOccFor("t0")
                                        : plan_ir::TableOccId::Invalid();
  ASSERT_TRUE(occ_a.Valid());
  const plan_ir::TableOccId occ_b = *memo.TableOccFor("t99");
  EXPECT_NE(occ_a, occ_b);
  const plan_ir::TableOccId dot_occ =
      memo.MutableColumns().RegisterTable("tbl", "a.b");
  const plan_ir::TableOccId plain_occ =
      memo.MutableColumns().RegisterTable("tbl", "a");
  const plan_ir::ColumnId dot_c =
      memo.MutableColumns().RegisterColumn(dot_occ, "c");
  const plan_ir::ColumnId plain_bc =
      memo.MutableColumns().RegisterColumn(plain_occ, "b.c");
  EXPECT_NE(dot_c, plain_bc);
  EXPECT_EQ(memo.Columns().FindColumn("a.b", "c"), dot_c);
  EXPECT_EQ(memo.Columns().FindColumn("a", "b.c"), plain_bc);

  // In-Memo JE allows subset replacement when output schema matches, and
  // rejects alien relations, schema mismatches, and self-loops.
  Memo je_memo;
  const Schema sa("a", {Column("id", ValueType::kInt64,
                               Constraint(Constraint::kPrimaryKey))});
  const Schema sb("b", {Column("id", ValueType::kInt64,
                               Constraint(Constraint::kPrimaryKey))});
  je_memo.SetTableSchemas({{"a", sa}, {"b", sb}});
  const GroupId ga = je_memo.Build({"a", "b"});
  (void)ga;
  const GroupId g_a = je_memo.EnsureGroup({"a"});
  const GroupId g_c = je_memo.EnsureDerivedGroup({"c"}, "alien");
  const GroupId g_ab = je_memo.EnsureDerivedGroup({"a", "b"}, "je_target");
  ASSERT_TRUE(
      je_memo
          .TryAddExpression(
              g_ab,
              LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {g_a, je_memo.EnsureGroup({"b"})},
                                .output_schema = sa})
          .HasValue());

  EXPECT_TRUE(
      je_memo
          .TryAddExpression(
              g_ab, LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {g_a},
                                      .target_list = {NamedExpression(
                                          "id", ColumnValueExp("a.id"))},
                                      .output_schema = sa})
          .HasValue());
  EXPECT_FALSE(
      je_memo
          .TryAddExpression(
              g_ab, LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {g_a},
                                      .target_list = {NamedExpression(
                                          "id", ColumnValueExp("a.id"))},
                                      .output_schema = sa + sb})
          .HasValue());
  EXPECT_FALSE(
      je_memo
          .TryAddExpression(
              g_ab, LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {g_c},
                                      .target_list = {NamedExpression(
                                          "id", ColumnValueExp("c.id"))},
                                      .output_schema = sa})
          .HasValue());
  EXPECT_FALSE(
      je_memo
          .TryAddExpression(
              g_ab, LogicalExpression{.operation = LogicalOperator::kSelection,
                                      .children = {g_ab},
                                      .predicate = EqExp("a.id", Value(1))})
          .HasValue());
}

TEST(CascadesTest, LogicalPropertiesHardeningEcFdConstNullUniqueAndOps) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Column bin_col("s", ValueType::kVarChar);
  const Column u_col("u", ValueType::kInt64, Constraint(Constraint::kUnique));
  const Column pk_col("id", ValueType::kInt64,
                      Constraint(Constraint::kPrimaryKey));
  const Column i_col("k", ValueType::kInt64);
  const Column d_col("k", ValueType::kDouble);
  Column num_s2("n", ValueType::kNumeric);
  num_s2.SetNumericParameters(10, 2);
  Column num_s4("n", ValueType::kNumeric);
  num_s4.SetNumericParameters(10, 4);

  const Schema s_a("a", {pk_col, u_col, i_col, bin_col, num_s2});
  const Schema s_b("b", {pk_col, u_col, d_col, ci_col, num_s4});

  Memo memo;
  memo.SetTableSchemas({{"a", s_a}, {"b", s_b}});
  const GroupId ga = memo.Build({"a", "b"});
  (void)ga;
  const GroupId a_g = memo.EnsureGroup({"a"});
  const GroupId b_g = memo.EnsureGroup({"b"});

  // Nullable UNIQUE: false for DISTINCT, true for null-rejecting equi-join.
  EXPECT_FALSE(memo.Get(b_g).logical_properties.IsUniqueOn({"b.u"}));
  EXPECT_TRUE(memo.Get(b_g).logical_properties.IsUniqueOn({"b.u"}, true));

  // Cross-type, cross-collation, and cross-scale ECs are rejected fail-closed.
  const GroupId mixed_j = memo.EnsureDerivedGroup({"a", "b"}, "mixed_ec");
  const Expression bad_preds = CombineConjuncts(
      {BinaryExpressionExp(ColumnValueExp("a.k"), BinaryOperation::kEquals,
                           ColumnValueExp("b.k")),
       BinaryExpressionExp(ColumnValueExp("a.s"), BinaryOperation::kEquals,
                           ColumnValueExp("b.s")),
       BinaryExpressionExp(ColumnValueExp("a.n"), BinaryOperation::kEquals,
                           ColumnValueExp("b.n"))});
  ASSERT_TRUE(
      memo.TryAddExpression(
              mixed_j, LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {a_g, b_g},
                                         .predicate = bad_preds})
          .HasValue());
  const auto& mp = memo.Get(mixed_j).logical_properties;
  EXPECT_FALSE(mp.AreEqual("a.k", "b.k"));
  EXPECT_FALSE(mp.AreEqual("a.s", "b.s"));
  EXPECT_FALSE(mp.AreEqual("a.n", "b.n"));
  EXPECT_TRUE(mp.typed_equivalence_classes.empty());

  // Null-rejecting equi-join on nullable UNIQUE b.u preserves a's PK.
  const GroupId nrej_j = memo.EnsureDerivedGroup({"a", "b"}, "nrej_uniq");
  ASSERT_TRUE(memo.TryAddExpression(
                      nrej_j,
                      LogicalExpression{
                          .operation = LogicalOperator::kJoin,
                          .children = {a_g, b_g},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.u"), BinaryOperation::kEquals,
                              ColumnValueExp("b.u"))})
                  .HasValue());
  EXPECT_TRUE(memo.Get(nrej_j).logical_properties.IsUniqueOn({"a.id"}));

  // Constants (excluding -0.0/NaN) and outer-join null-supplying boundary.
  const GroupId sel_c = memo.EnsureDerivedGroup({"a"}, "const_sel");
  ASSERT_TRUE(
      memo.TryAddExpression(
              sel_c,
              LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {a_g},
                                .predicate = EqExp("a.k", Value(int64_t{42}))})
          .HasValue());
  EXPECT_TRUE(memo.Get(sel_c).logical_properties.IsConstant("a.k"));
  EXPECT_TRUE(memo.Get(sel_c).logical_properties.IsNotNull("a.k"));

  const GroupId sel_nz = memo.EnsureDerivedGroup({"b"}, "const_nz");
  ASSERT_TRUE(
      memo.TryAddExpression(
              sel_nz,
              LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {b_g},
                                .predicate = EqExp("b.k", Value(-0.0))})
          .HasValue());
  EXPECT_FALSE(memo.Get(sel_nz).logical_properties.IsConstant("b.k"));

  const GroupId loj = memo.EnsureDerivedGroup({"a", "b"}, "loj_const");
  ASSERT_TRUE(memo.TryAddExpression(
                      loj,
                      LogicalExpression{
                          .operation = LogicalOperator::kOuterJoin,
                          .children = {sel_c, sel_nz},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.id"), BinaryOperation::kEquals,
                              ColumnValueExp("b.id")),
                          .join_type = 0})
                  .HasValue());
  EXPECT_TRUE(memo.Get(loj).logical_properties.IsConstant("a.k"));
  EXPECT_FALSE(memo.Get(loj).logical_properties.IsConstant("b.k"));

  // kDummyScan, global kAggregation, kEmpty, kValues, kCrossJoin, SetOp,
  // kApply.
  const GroupId dummy = memo.EnsureDerivedGroup({"a"}, "dummy");
  ASSERT_TRUE(memo.TryAddExpression(
                      dummy, LogicalExpression{.operation =
                                                   LogicalOperator::kDummyScan})
                  .HasValue());
  EXPECT_TRUE(memo.Get(dummy).logical_properties.min_1_row);
  EXPECT_TRUE(memo.Get(dummy).logical_properties.max_1_row);
  EXPECT_FALSE(memo.Get(dummy).logical_properties.is_empty);

  const GroupId gagg = memo.EnsureDerivedGroup({"a"}, "global_agg");
  ASSERT_TRUE(
      memo.TryAddExpression(
              gagg,
              LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {a_g},
                  .target_list = {NamedExpression(
                      "cnt", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("a.id")))}})
          .HasValue());
  EXPECT_TRUE(memo.Get(gagg).logical_properties.min_1_row);
  EXPECT_TRUE(memo.Get(gagg).logical_properties.max_1_row);
  EXPECT_FALSE(memo.Get(gagg).logical_properties.is_empty);

  const GroupId grp_agg = memo.EnsureDerivedGroup({"a"}, "grouped_agg");
  ASSERT_TRUE(
      memo.TryAddExpression(
              grp_agg,
              LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {a_g},
                  .target_list = {
                      NamedExpression("k", ColumnValueExp("a.k")),
                      NamedExpression("cnt", AggregateExpressionExp(
                                                 AggregationType::kCount,
                                                 ColumnValueExp("a.id")))},
                  .grouping_sets = {ColumnValueExp("a.k")}})
          .HasValue());
  EXPECT_TRUE(
      memo.Get(grp_agg).logical_properties.Determines({"a.k"}, {"cnt"}));

  const GroupId emp = memo.EnsureDerivedGroup({"a"}, "empty_g");
  ASSERT_TRUE(
      memo.TryAddExpression(
              emp, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                     .children = {a_g}})
          .HasValue());
  EXPECT_TRUE(memo.Get(emp).logical_properties.is_empty);
  EXPECT_FALSE(memo.Get(emp).logical_properties.min_1_row);

  const GroupId xj = memo.EnsureDerivedGroup({"a", "b"}, "cross_empty");
  ASSERT_TRUE(
      memo.TryAddExpression(
              xj, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                    .children = {emp, b_g}})
          .HasValue());
  EXPECT_TRUE(memo.Get(xj).logical_properties.is_empty);

  const GroupId ua = memo.EnsureDerivedGroup({"a"}, "ua_min1");
  ASSERT_TRUE(
      memo.TryAddExpression(
              ua, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                    .children = {emp, dummy}})
          .HasValue());
  EXPECT_TRUE(memo.Get(ua).logical_properties.min_1_row);
  EXPECT_FALSE(memo.Get(ua).logical_properties.is_empty);

  const GroupId ap_semi = memo.EnsureDerivedGroup({"a", "b"}, "apply_semi");
  ASSERT_TRUE(memo.TryAddExpression(
                      ap_semi,
                      LogicalExpression{
                          .operation = LogicalOperator::kApply,
                          .children = {a_g, b_g},
                          .join_type = static_cast<uint8_t>(JoinKind::kSemi)})
                  .HasValue());
  EXPECT_TRUE(memo.Get(ap_semi).logical_properties.IsUniqueOn({"a.id"}));
  EXPECT_FALSE(memo.Get(ap_semi).logical_properties.min_1_row);

  const GroupId ap_inner = memo.EnsureDerivedGroup({"a", "b"}, "apply_inner");
  ASSERT_TRUE(memo.TryAddExpression(
                      ap_inner,
                      LogicalExpression{
                          .operation = LogicalOperator::kApply,
                          .children = {a_g, b_g},
                          .join_type = static_cast<uint8_t>(JoinKind::kInner)})
                  .HasValue());
  EXPECT_FALSE(memo.Get(ap_inner).logical_properties.IsUniqueOn({"a.id"}));

  const GroupId ap_left = memo.EnsureDerivedGroup({"a", "b"}, "apply_left");
  ASSERT_TRUE(
      memo.TryAddExpression(
              ap_left, LogicalExpression{.operation = LogicalOperator::kApply,
                                         .children = {a_g, b_g},
                                         .join_type = static_cast<uint8_t>(
                                             JoinKind::kLeftOuter)})
          .HasValue());
  EXPECT_FALSE(memo.Get(ap_left).logical_properties.IsUniqueOn({"a.id"}));
  EXPECT_TRUE(
      memo.Get(ap_left).logical_properties.not_null_columns.contains("a.id"));

  const GroupId ap_left_one =
      memo.EnsureDerivedGroup({"a", "b"}, "apply_left_one");
  ASSERT_TRUE(memo.TryAddExpression(
                      ap_left_one,
                      LogicalExpression{.operation = LogicalOperator::kApply,
                                        .children = {gagg, b_g},
                                        .join_type = static_cast<uint8_t>(
                                            JoinKind::kLeftOuter)})
                  .HasValue());
  EXPECT_FALSE(memo.Get(ap_left_one).logical_properties.max_1_row);
  EXPECT_TRUE(memo.Get(ap_left_one).logical_properties.min_1_row);

  const GroupId a_const = memo.EnsureDerivedGroup({"a"}, "a_const_apply");
  ASSERT_TRUE(
      memo.TryAddExpression(
              a_const,
              LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {a_g},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("a", "id")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{7})))})
          .HasValue());
  for (const JoinKind jk : {JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    const GroupId ap_rf = memo.EnsureDerivedGroup(
        {"a", "b"}, "apply_rf_" + std::to_string(static_cast<unsigned>(jk)));
    ASSERT_TRUE(
        memo.TryAddExpression(
                ap_rf, LogicalExpression{.operation = LogicalOperator::kApply,
                                         .children = {a_const, b_g},
                                         .join_type = static_cast<uint8_t>(jk)})
            .HasValue());
    const auto& rfp = memo.Get(ap_rf).logical_properties;
    EXPECT_FALSE(rfp.IsUniqueOn({"a.id"}));
    EXPECT_FALSE(rfp.not_null_columns.contains("a.id"));
    EXPECT_FALSE(rfp.constant_columns.contains("a.id"));
  }
  const GroupId ap_right_emp =
      memo.EnsureDerivedGroup({"a", "b"}, "apply_right_emp");
  ASSERT_TRUE(memo.TryAddExpression(
                      ap_right_emp,
                      LogicalExpression{.operation = LogicalOperator::kApply,
                                        .children = {emp, b_g},
                                        .join_type = static_cast<uint8_t>(
                                            JoinKind::kRightOuter)})
                  .HasValue());
  EXPECT_FALSE(memo.Get(ap_right_emp).logical_properties.is_empty);

  const GroupId ap_anti = memo.EnsureDerivedGroup({"a", "b"}, "apply_anti");
  ASSERT_TRUE(memo.TryAddExpression(
                      ap_anti,
                      LogicalExpression{
                          .operation = LogicalOperator::kApply,
                          .children = {a_g, b_g},
                          .join_type = static_cast<uint8_t>(JoinKind::kAnti)})
                  .HasValue());
  EXPECT_TRUE(memo.Get(ap_anti).logical_properties.IsUniqueOn({"a.id"}));
}

TEST(CascadesTest, MemoMergeGroupsRemovesSelfLoopsAndClosesCongruence) {
  Memo memo;
  const GroupId base = memo.Build({"a"});
  const GroupId g1 = memo.EnsureDerivedGroup({"a"}, "merge_dup");
  const GroupId g2 = memo.EnsureDerivedGroup({"a"}, "merge_dup2");
  const GroupId p1 = memo.EnsureDerivedGroup({"a"}, "parent_same");
  const GroupId p2 = memo.EnsureDerivedGroup({"a"}, "parent_same2");

  ASSERT_TRUE(
      memo.TryAddExpression(
              g1, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {base},
                                    .predicate = EqExp("a.x", Value(1))})
          .HasValue());
  // This expression inside g1 references g2; merging g2 into g1 turns it into
  // a self-loop that MergeGroups must eliminate.
  ASSERT_TRUE(
      memo.TryAddExpression(
              g1, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {g2},
                                    .predicate = EqExp("a.y", Value(2))})
          .HasValue());
  ASSERT_TRUE(
      memo.TryAddExpression(
              g2, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {base},
                                    .predicate = UnaryExpressionExp(
                                        ColumnValueExp("a.k"),
                                        UnaryOperation::kIsNotNull)})
          .HasValue());
  ASSERT_TRUE(
      memo.TryAddExpression(
              g2, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                    .children = {base}})
          .HasValue());
  ASSERT_TRUE(memo.Get(g2).logical_properties.max_1_row);
  ASSERT_TRUE(memo.Get(g2).logical_properties.IsNotNull("a.k"));
  // Same parent context/tag (`parent_same`) referencing g1 and g2: initially
  // distinct because g1 != g2, then merging g2 into g1 must trigger cascading
  // congruence closure and merge p1 and p2 automatically.
  memo.Get(p2).tag = "parent_same";
  ASSERT_TRUE(
      memo.TryAddExpression(
              p1, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {g1},
                                    .predicate = EqExp("a.w", Value(4))})
          .HasValue());
  ASSERT_TRUE(
      memo.TryAddExpression(
              p2, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {g2},
                                    .predicate = EqExp("a.w", Value(4))})
          .HasValue());
  ASSERT_NE(memo.FindGroup(p1), memo.FindGroup(p2));

  const GroupId merged = memo.MergeGroups(g1, g2);

  EXPECT_EQ(merged, memo.FindGroup(g1));
  EXPECT_EQ(memo.FindGroup(g2), merged);
  EXPECT_TRUE(memo.IsMergedAway(g2));
  EXPECT_EQ(memo.FindGroup(p1), memo.FindGroup(p2));
  EXPECT_TRUE(memo.Get(merged).logical_properties.max_1_row);
  EXPECT_TRUE(memo.Get(merged).logical_properties.IsNotNull("a.k"));
  for (const LogicalExpression& e : memo.Get(merged).expressions) {
    for (GroupId ch : e.children) {
      EXPECT_NE(memo.FindGroup(ch), merged)
          << "self-loop survived MergeGroups: " << e.Fingerprint();
    }
  }
  const auto inv = memo.DrainInvalidatedGroups();
  EXPECT_FALSE(inv.empty());

  // Rewritten parent expressions must reference the canonical root `merged`.
  for (GroupId pid : {p1, p2}) {
    const Group& pg = memo.Get(pid);
    ASSERT_FALSE(pg.expressions.empty());
    EXPECT_EQ(memo.FindGroup(pg.expressions[0].children[0]), merged);
  }
}

TEST(CascadesTest, LogicalExpressionFingerprintCompletenessAndMemoBounds) {
  LogicalExpression sort_nulls_first{
      .operation = LogicalOperator::kSort,
      .children = {0},
      .target_list = {NamedExpression("x", ColumnValueExp("t.x"))},
      .sort_ascending = {true},
      .sort_nulls_first = {true}};
  LogicalExpression sort_nulls_last = sort_nulls_first;
  sort_nulls_last.sort_nulls_first = {false};
  LogicalExpression sort_nulls_default = sort_nulls_first;
  sort_nulls_default.sort_nulls_first = {std::nullopt};
  EXPECT_NE(sort_nulls_first.Fingerprint(), sort_nulls_last.Fingerprint());
  EXPECT_NE(sort_nulls_first.Fingerprint(), sort_nulls_default.Fingerprint());

  LogicalExpression topn_plain{
      .operation = LogicalOperator::kTopN,
      .children = {0},
      .target_list = {NamedExpression("x", ColumnValueExp("t.x"))},
      .sort_ascending = {true},
      .limit_count = 5,
      .with_ties = false};
  LogicalExpression topn_ties = topn_plain;
  topn_ties.with_ties = true;
  EXPECT_NE(topn_plain.Fingerprint(), topn_ties.Fingerprint());

  Value u_val(int64_t{7});
  u_val.SetUnsigned();
  Value s_val(int64_t{7});
  LogicalExpression sel_u{.operation = LogicalOperator::kSelection,
                          .children = {0},
                          .predicate = EqExp("t.x", u_val)};
  LogicalExpression sel_s{.operation = LogicalOperator::kSelection,
                          .children = {0},
                          .predicate = EqExp("t.x", s_val)};
  EXPECT_NE(sel_u.Fingerprint(), sel_s.Fingerprint());

  Value bin_v("abc");
  Value ci_v("abc");
  ci_v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  LogicalExpression sel_bin{.operation = LogicalOperator::kSelection,
                            .children = {0},
                            .predicate = EqExp("t.s", bin_v)};
  LogicalExpression sel_ci{.operation = LogicalOperator::kSelection,
                           .children = {0},
                           .predicate = EqExp("t.s", ci_v)};
  EXPECT_NE(sel_bin.Fingerprint(), sel_ci.Fingerprint());

  auto agg_base = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("t.x"), /*distinct=*/false);
  auto agg_dist = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("t.x"), /*distinct=*/true);
  auto agg_filt = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("t.x"), /*distinct=*/false);
  agg_filt->SetWhereFilter(EqExp("t.y", Value(1)));
  auto agg_ord = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("t.x"), /*distinct=*/false);
  agg_ord->SetInnerOrderBy(
      {WindowOrderTerm{ColumnValueExp("t.z"), true, true}});
  auto agg_arr_t = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("t.x"), /*distinct=*/false);
  agg_arr_t->SetArrayElementSqlType("INT64");
  const auto fp_of = [](const Expression& ex) {
    return LogicalExpression{.operation = LogicalOperator::kAggregation,
                             .children = {0},
                             .target_list = {NamedExpression("a", ex)}}
        .Fingerprint();
  };
  EXPECT_NE(fp_of(agg_base), fp_of(agg_dist));
  EXPECT_NE(fp_of(agg_base), fp_of(agg_filt));
  EXPECT_NE(fp_of(agg_base), fp_of(agg_ord));
  EXPECT_NE(fp_of(agg_base), fp_of(agg_arr_t));

  LogicalExpression arr_i{.operation = LogicalOperator::kProjection,
                          .children = {0},
                          .target_list = {NamedExpression(
                              "a", std::make_shared<ArrayExpression>(
                                       std::vector<Expression>{}, "INT64"))}};
  LogicalExpression arr_s{.operation = LogicalOperator::kProjection,
                          .children = {0},
                          .target_list = {NamedExpression(
                              "a", std::make_shared<ArrayExpression>(
                                       std::vector<Expression>{}, "STRING"))}};
  EXPECT_NE(arr_i.Fingerprint(), arr_s.Fingerprint());

  // Memo group/expr caps and cooperative deadline mark SearchIncomplete().
  {
    Memo capped;
    capped.SetGroupCap(2);
    EXPECT_TRUE(capped.TryBuild({"a", "b", "c"}).GetStatus() !=
                Status::kSuccess);
    EXPECT_TRUE(capped.LimitReached());
    EXPECT_TRUE(capped.SearchIncomplete());
  }
  {
    Memo ecapped;
    ecapped.SetTotalExpressionCap(2);
    const GroupId g = ecapped.Build({"t"});
    EXPECT_TRUE(ecapped.AddExpression(
        g,
        LogicalExpression{.operation = LogicalOperator::kSelection,
                          .children = {ecapped.EnsureDerivedGroup({"t"}, "s1")},
                          .predicate = EqExp("t.k", Value(1))}));
    EXPECT_FALSE(ecapped.AddExpression(
        g,
        LogicalExpression{.operation = LogicalOperator::kSelection,
                          .children = {ecapped.EnsureDerivedGroup({"t"}, "s2")},
                          .predicate = EqExp("t.k", Value(2))}));
    EXPECT_TRUE(ecapped.LimitReached());
    EXPECT_TRUE(ecapped.SearchIncomplete());
  }
  {
    const ScopedStatementDeadline expired(/*deadline_ns=*/1);
    Memo dm;
    (void)dm.Build({"t"});
    // Trigger periodic cooperative deadline check (every 64 ops).
    for (int i = 0; i < 80; ++i) {
      if (dm.EnsureDerivedGroup({"t"}, "dl_" + std::to_string(i)) ==
          kInvalidGroup) {
        break;
      }
    }
    EXPECT_TRUE(dm.LimitReached());
    EXPECT_TRUE(dm.SearchIncomplete());
  }
}

TEST(CascadesTest, LargeJoinOrderGraphsUseAdaptiveSolverWithoutCrossProducts) {
  auto count_leaves_and_cross =
      [](const std::shared_ptr<join_order::RelDpJoinNode>& root,
         size_t* leaves_out, size_t* cross_out) {
        std::vector<std::shared_ptr<join_order::RelDpJoinNode>> stack;
        if (root) stack.push_back(root);
        while (!stack.empty()) {
          auto n = std::move(stack.back());
          stack.pop_back();
          if (n->rel_idx >= 0) {
            ++(*leaves_out);
            continue;
          }
          if (n->is_cross) {
            ++(*cross_out);
          }
          if (n->left) stack.push_back(n->left);
          if (n->right) stack.push_back(n->right);
        }
      };

  for (const size_t n : {size_t{20}, size_t{50}, size_t{100}}) {
    std::vector<std::string> rels;
    rels.reserve(n);
    std::unordered_map<std::string, double> row_map;
    for (size_t i = 0; i < n; ++i) {
      rels.push_back("r" + std::to_string(i));
      row_map.emplace(rels.back(), 100.0 + static_cast<double>(i * 50));
    }
    auto make_eq = [&](size_t a, size_t b) {
      return ConjunctInfo{
          .conjunct = BinaryExpressionExp(ColumnValueExp(rels[a] + ".k"),
                                          BinaryOperation::kEquals,
                                          ColumnValueExp(rels[b] + ".k")),
          .relations = {rels[a], rels[b]}};
    };

    // Chain, star, tree, cycle, disconnected (2 components).
    for (int topo = 0; topo < 5; ++topo) {
      std::vector<ConjunctInfo> conjs;
      if (topo == 0) {
        for (size_t i = 0; i + 1 < n; ++i) conjs.push_back(make_eq(i, i + 1));
      } else if (topo == 1) {
        for (size_t i = 1; i < n; ++i) conjs.push_back(make_eq(0, i));
      } else if (topo == 2) {
        for (size_t i = 1; i < n; ++i) conjs.push_back(make_eq((i - 1) / 2, i));
      } else if (topo == 3) {
        for (size_t i = 0; i + 1 < n; ++i) conjs.push_back(make_eq(i, i + 1));
        conjs.push_back(make_eq(n - 1, 0));
      } else {
        const size_t mid = n / 2;
        for (size_t i = 0; i + 1 < mid; ++i) conjs.push_back(make_eq(i, i + 1));
        for (size_t i = mid; i + 1 < n; ++i) conjs.push_back(make_eq(i, i + 1));
      }

      Memo memo;
      memo.SetRelationRows(row_map);
      size_t cb_calls = 0;
      memo.SetJoinCardinalityCallback(
          [&](const join_order::JoinCardinalityInput& in) {
            ++cb_calls;
            return std::max(
                1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
          });
      const auto root_or = memo.TryBuild(rels, conjs);
      ASSERT_TRUE(root_or.HasValue()) << "n=" << n << " topo=" << topo;

      const auto res = memo.SolveJoinOrder(rels);
      ASSERT_NE(res.root, nullptr) << "n=" << n << " topo=" << topo;
      EXPECT_EQ(res.root->rels.PopCount(), n) << "n=" << n << " topo=" << topo;
      size_t leaves = 0;
      size_t crosses = 0;
      count_leaves_and_cross(res.root, &leaves, &crosses);
      EXPECT_EQ(leaves, n);
      if (topo < 4) {
        EXPECT_EQ(crosses, 0U) << "n=" << n << " topo=" << topo;
      } else {
        EXPECT_EQ(crosses, 1U) << "n=" << n << " disconnected";
      }
      if (n <= 64 && topo == 0 && n == 20) {
        EXPECT_GT(cb_calls, 0U);
      }
      const auto hg = memo.BuildRelHyperGraph(rels);
      EXPECT_DOUBLE_EQ(hg.base_rows[1], 150.0);
    }

    // Mixed outer / semi / anti chain solved via CD-C GOO / adaptive solver.
    {
      Memo mm;
      mm.SetRelationRows(row_map);
      ASSERT_TRUE(mm.TryBuild(rels, {}).HasValue());
      std::vector<join_order::CdcEdge> mixed_edges;
      mixed_edges.reserve(n - 1);
      for (size_t i = 0; i + 1 < n; ++i) {
        JoinKind jk = JoinKind::kInner;
        if (i % 7 == 2) jk = JoinKind::kLeftOuter;
        if (i % 7 == 4) jk = JoinKind::kSemi;
        if (i % 7 == 6) jk = JoinKind::kAnti;
        join_order::CdcEdge ce;
        ce.pred_id = i;
        ce.kind = jk;
        ce.ses.Set(i);
        ce.ses.Set(i + 1);
        ce.tes = ce.ses;
        ce.left = plan_ir::RelBitSet::Single(i);
        ce.right = plan_ir::RelBitSet::Single(i + 1);
        ce.selectivity = 0.1;
        mixed_edges.push_back(std::move(ce));
      }
      const auto mres = mm.SolveJoinOrder(rels, 1000, &mixed_edges);
      ASSERT_NE(mres.root, nullptr) << "mixed n=" << n;
      EXPECT_EQ(mres.root->rels.PopCount(), n) << "mixed n=" << n;
      size_t leaves = 0;
      size_t crosses = 0;
      count_leaves_and_cross(mres.root, &leaves, &crosses);
      EXPECT_EQ(leaves, n);
      EXPECT_EQ(crosses, 0U) << "mixed n=" << n;
    }
  }
}

TEST(CascadesTest, MemoCdcEmitsNonTautologicalEdgeLocalConflictRules) {
  // R0 LEFT OUTER JOIN (R1 INNER JOIN R2): joining R0 with R1 before R2
  // violates CD-C associativity; edge (R0, R1) must carry a rule requiring R2
  // on the intermediate subset {R0, R1}.
  Memo memo;
  const std::vector<std::string> rels{"r0", "r1", "r2"};
  memo.SetRelationRows({{"r0", 500.0}, {"r1", 200.0}, {"r2", 300.0}});
  ASSERT_TRUE(memo.TryBuild(rels, {}).HasValue());
  const GroupId g0 = memo.EnsureGroup({"r0"});
  const GroupId g1 = memo.EnsureGroup({"r1"});
  const GroupId g2 = memo.EnsureGroup({"r2"});
  const GroupId g12 = memo.EnsureDerivedGroup({"r1", "r2"}, "inner_12");
  ASSERT_TRUE(memo.TryAddExpression(
                      g12,
                      LogicalExpression{
                          .operation = LogicalOperator::kJoin,
                          .children = {g1, g2},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("r1.k"), BinaryOperation::kEquals,
                              ColumnValueExp("r2.k"))})
                  .HasValue());
  const GroupId root = memo.EnsureDerivedGroup(rels, "outer_root");
  ASSERT_TRUE(memo.TryAddExpression(
                      root,
                      LogicalExpression{
                          .operation = LogicalOperator::kOuterJoin,
                          .children = {g0, g12},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("r0.id"), BinaryOperation::kEquals,
                              ColumnValueExp("r1.id")),
                          .join_type = 0})
                  .HasValue());

  const auto cdc = memo.GenerateCdcForRoot(root, rels);
  ASSERT_TRUE(cdc.has_value());
  ASSERT_EQ(cdc->size(), 2U);
  const auto it_outer =
      std::ranges::find_if(*cdc, [](const join_order::CdcEdge& e) {
        return e.kind == JoinKind::kLeftOuter;
      });
  ASSERT_NE(it_outer, cdc->end());
  plan_ir::RelBitSet partial_01;
  partial_01.Set(0);
  partial_01.Set(1);
  plan_ir::RelBitSet full_012;
  full_012.Set(0);
  full_012.Set(1);
  full_012.Set(2);
  // Non-tautological check: intermediate subset {r0, r1} must be rejected if
  // rules are present, OR TES must already include r2 (blocking {r0, r1}).
  const bool rejected_by_rule =
      !it_outer->rules.empty() &&
      !join_order::ConflictRulesSatisfied(partial_01, it_outer->rules);
  const bool rejected_by_tes = it_outer->tes.Test(2);
  EXPECT_TRUE(rejected_by_rule || rejected_by_tes);
  EXPECT_TRUE(join_order::ConflictRulesSatisfied(full_012, it_outer->rules));

  const auto res = memo.SolveJoinOrder(rels, 1000, &*cdc);
  ASSERT_NE(res.root, nullptr);
  EXPECT_EQ(res.root->kind, JoinKind::kLeftOuter);
  ASSERT_NE(res.root->left, nullptr);
  ASSERT_NE(res.root->right, nullptr);
  EXPECT_EQ(res.root->left->rel_idx, 0);
  EXPECT_TRUE(res.root->right->rels.Test(1));
  EXPECT_TRUE(res.root->right->rels.Test(2));
}

TEST(CascadesTest, MemoCdcSplitsSafeAndOnUpperInnerAboveLeftOuter) {
  // ((a LEFT JOIN b ON a.id = b.a_id) INNER JOIN d ON a.d_id = d.id)
  //   INNER JOIN c ON a.c_id = c.id AND d.c_id = c.id AND b.tag = c.tag
  Memo memo;
  const std::vector<std::string> rels{"a", "b", "c", "d"};
  memo.SetTableSchemas({
      {"a", Schema("a", {Column("id", ValueType::kInt64),
                         Column("d_id", ValueType::kInt64),
                         Column("c_id", ValueType::kInt64)})},
      {"b", Schema("b", {Column("a_id", ValueType::kInt64),
                         Column("tag", ValueType::kInt64)})},
      {"c", Schema("c", {Column("id", ValueType::kInt64),
                         Column("tag", ValueType::kInt64)})},
      {"d", Schema("d", {Column("id", ValueType::kInt64),
                         Column("c_id", ValueType::kInt64)})},
  });
  memo.SetRelationRows({{"a", 1000.0}, {"b", 200.0}, {"c", 50.0}, {"d", 80.0}});
  ASSERT_TRUE(memo.TryBuild(rels, {}).HasValue());
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId gc = memo.EnsureGroup({"c"});
  const GroupId gd = memo.EnsureGroup({"d"});
  auto eq = [](const char* l, const char* r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  const GroupId gab = memo.EnsureDerivedGroup({"a", "b"}, "lo_ab");
  ASSERT_TRUE(
      memo.TryAddExpression(
              gab, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                     .children = {ga, gb},
                                     .predicate = eq("a.id", "b.a_id"),
                                     .join_type = 0})
          .HasValue());
  const GroupId gabd = memo.EnsureDerivedGroup({"a", "b", "d"}, "in_abd");
  ASSERT_TRUE(
      memo.TryAddExpression(
              gabd, LogicalExpression{.operation = LogicalOperator::kJoin,
                                      .children = {gab, gd},
                                      .predicate = eq("a.d_id", "d.id")})
          .HasValue());
  const Expression top_pred = BinaryExpressionExp(
      BinaryExpressionExp(eq("a.c_id", "c.id"), BinaryOperation::kAnd,
                          eq("d.c_id", "c.id")),
      BinaryOperation::kAnd, eq("b.tag", "c.tag"));
  const GroupId root = memo.EnsureDerivedGroup(rels, "in_top");
  ASSERT_TRUE(
      memo.TryAddExpression(
              root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                      .children = {gabd, gc},
                                      .predicate = top_pred})
          .HasValue());

  std::vector<Expression> preds;
  const auto cdc = memo.GenerateCdcForRoot(root, rels, {}, &preds);

  ASSERT_TRUE(cdc.has_value());
  ASSERT_EQ(cdc->size(), 5U);
  bool saw_ac_binary = false;
  bool saw_dc_binary = false;
  bool saw_bc_anchored_a = false;
  for (const join_order::CdcEdge& ce : *cdc) {
    if (ce.kind != JoinKind::kInner) {
      continue;
    }
    if (ce.ses.PopCount() == 2 && ce.ses.Test(0) && ce.ses.Test(2)) {
      EXPECT_EQ(ce.tes.PopCount(), 2U);
      saw_ac_binary = true;
    } else if (ce.ses.PopCount() == 2 && ce.ses.Test(3) && ce.ses.Test(2)) {
      EXPECT_EQ(ce.tes.PopCount(), 2U);
      saw_dc_binary = true;
    } else if (ce.ses.PopCount() == 2 && ce.ses.Test(1) && ce.ses.Test(2)) {
      plan_ir::RelBitSet bc;
      bc.Set(1);
      bc.Set(2);
      const bool blocked =
          ce.tes.Test(0) || !join_order::ConflictRulesSatisfied(bc, ce.rules);
      EXPECT_TRUE(blocked);
      saw_bc_anchored_a = true;
    }
  }
  EXPECT_TRUE(saw_ac_binary);
  EXPECT_TRUE(saw_dc_binary);
  EXPECT_TRUE(saw_bc_anchored_a);
}

TEST(CascadesTest, WaveE1MemoReviewRegressionSuite) {
  // 1. Unbounded kLimit (limit_count=nullopt, limit_offset=0) is NOT empty,
  // whereas explicit LIMIT 0 (limit_count=0) IS empty and max_1_row.
  {
    Memo m;
    const Schema sa("a", {Column("x", ValueType::kInt64)});
    m.SetTableSchemas({{"a", sa}});
    const GroupId ga = m.Build({"a"});
    const GroupId gl = m.EnsureDerivedGroup({"a"}, "unbounded_limit");
    ASSERT_TRUE(m.TryAddExpression(
                     gl, LogicalExpression{.operation = LogicalOperator::kLimit,
                                           .children = {ga},
                                           .limit_count = std::nullopt,
                                           .limit_offset = 0})
                    .HasValue());
    EXPECT_FALSE(m.Get(gl).logical_properties.is_empty);
    EXPECT_FALSE(m.Get(gl).logical_properties.max_1_row);
    EXPECT_FALSE(m.Get(gl).logical_properties.IsUniqueOn({"a.x"}));
    const GroupId g0 = m.EnsureDerivedGroup({"a"}, "zero_limit");
    ASSERT_TRUE(m.TryAddExpression(
                     g0, LogicalExpression{.operation = LogicalOperator::kLimit,
                                           .children = {ga},
                                           .limit_count = size_t{0},
                                           .limit_offset = 0})
                    .HasValue());
    EXPECT_TRUE(m.Get(g0).logical_properties.is_empty);
    EXPECT_TRUE(m.Get(g0).logical_properties.max_1_row);
  }

  // 2. Two-group property cycle (A <-> B) does not stack-overflow, and
  // invalidation propagates through merged-away GroupIds.
  {
    Memo m;
    const GroupId ga = m.Build({"a"});
    const GroupId cyc_a = m.EnsureDerivedGroup({"a"}, "cyc_a");
    const GroupId cyc_b = m.EnsureDerivedGroup({"a"}, "cyc_b");
    ASSERT_TRUE(
        m.TryAddExpression(
             cyc_a,
             LogicalExpression{.operation = LogicalOperator::kRecursiveCte,
                               .children = {cyc_b}})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             cyc_b,
             LogicalExpression{.operation = LogicalOperator::kRecursiveCte,
                               .children = {cyc_a}})
            .HasValue());
    m.Get(cyc_a).logical_properties_stale = true;
    m.Get(cyc_b).logical_properties_stale = true;
    m.EnsureLogicalProperties(cyc_a);
    EXPECT_FALSE(m.Get(cyc_a).logical_properties_stale);

    const GroupId d1 = m.EnsureDerivedGroup({"a"}, "inv_d1");
    const GroupId d2 = m.EnsureDerivedGroup({"a"}, "inv_d2");
    const GroupId parent = m.EnsureDerivedGroup({"a"}, "inv_parent");
    ASSERT_TRUE(
        m.TryAddExpression(
             d1, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.x", Value(1))})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             d2, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.x", Value(2))})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             parent, LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {d2},
                                       .predicate = EqExp("a.y", Value(3))})
            .HasValue());
    m.EnsureLogicalProperties(parent);
    const GroupId merged = m.MergeGroups(d1, d2);
    EXPECT_EQ(merged, m.FindGroup(d2));
    EXPECT_TRUE(m.ClaimJoinEnumeration(d2));
    EXPECT_TRUE(m.JoinEnumerationClaimed(d1));
  }

  // 3. ConjunctsWithin(RelBitSet) works for relation indices >= 64.
  {
    std::vector<std::string> rels;
    rels.reserve(70);
    for (size_t i = 0; i < 70; ++i) {
      rels.push_back("h" + std::to_string(i));
    }
    const Expression eq68 =
        BinaryExpressionExp(ColumnValueExp("h68.k"), BinaryOperation::kEquals,
                            ColumnValueExp("h69.k"));
    Memo m;
    ASSERT_TRUE(m.TryBuild(rels, {{eq68, {"h68", "h69"}}}).HasValue());
    const plan_ir::RelBitSet b68_69 = m.RelBits({"h68", "h69"});
    EXPECT_EQ(m.ConjunctsWithin(b68_69).size(), 1U);
    EXPECT_TRUE(m.ConjunctsWithin(plan_ir::RelBitSet{}).empty());
  }

  // 4. ValidateSubsetSchemaCompatible fails closed on missing ref, empty
  // output_schema, NumericScale mismatch, and unregistered ColumnName mismatch.
  {
    Memo m;
    Column s2("n", ValueType::kNumeric);
    s2.SetNumericParameters(10, 2);
    Column s4("n", ValueType::kNumeric);
    s4.SetNumericParameters(10, 4);
    const Schema sa("a", {s2});
    const Schema sb("b", {s4});
    m.SetTableSchemas({{"a", sa}, {"b", sb}});
    (void)m.Build({"a", "b"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId no_ref = m.EnsureDerivedGroup({"a", "b"}, "no_ref");
    EXPECT_FALSE(
        m.TryAddExpression(
             no_ref,
             LogicalExpression{
                 .operation = LogicalOperator::kProjection,
                 .children = {ga},
                 .target_list = {NamedExpression("n", ColumnValueExp("a.n"))},
                 .output_schema = sa})
            .HasValue());
    const GroupId with_ref = m.EnsureDerivedGroup({"a", "b"}, "with_ref");
    ASSERT_TRUE(
        m.TryAddExpression(
             with_ref, LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {ga, gb},
                                         .output_schema = sa})
            .HasValue());
    EXPECT_FALSE(
        m.TryAddExpression(
             with_ref,
             LogicalExpression{
                 .operation = LogicalOperator::kProjection,
                 .children = {ga},
                 .target_list = {NamedExpression("n", ColumnValueExp("a.n"))}})
            .HasValue());
    EXPECT_FALSE(
        m.TryAddExpression(
             with_ref,
             LogicalExpression{
                 .operation = LogicalOperator::kProjection,
                 .children = {gb},
                 .target_list = {NamedExpression("n", ColumnValueExp("b.n"))},
                 .output_schema = sb})
            .HasValue());
    const Schema sx("a", {Column("unreg_x", ValueType::kInt64)});
    const Schema sy("a", {Column("unreg_y", ValueType::kInt64)});
    const GroupId u_ref = m.EnsureDerivedGroup({"a", "b"}, "unreg_ref");
    ASSERT_TRUE(
        m.TryAddExpression(
             u_ref, LogicalExpression{.operation = LogicalOperator::kJoin,
                                      .children = {ga, gb},
                                      .output_schema = sx})
            .HasValue());
    EXPECT_FALSE(
        m.TryAddExpression(
             u_ref,
             LogicalExpression{.operation = LogicalOperator::kProjection,
                               .children = {ga},
                               .target_list = {NamedExpression(
                                   "unreg_y", ColumnValueExp("a.unreg_y"))},
                               .output_schema = sy})
            .HasValue());
  }

  // 5. push_typed_ec merges all overlapping compatible classes transitively.
  {
    Memo m;
    const Schema sa(
        "a",
        {Column("c1", ValueType::kInt64), Column("c2", ValueType::kInt64),
         Column("c3", ValueType::kInt64), Column("c4", ValueType::kInt64)});
    m.SetTableSchemas({{"a", sa}});
    const GroupId ga = m.Build({"a"});
    const GroupId sel = m.EnsureDerivedGroup({"a"}, "ec_trans");
    const Expression p = CombineConjuncts(
        {BinaryExpressionExp(ColumnValueExp("a.c1"), BinaryOperation::kEquals,
                             ColumnValueExp("a.c2")),
         BinaryExpressionExp(ColumnValueExp("a.c3"), BinaryOperation::kEquals,
                             ColumnValueExp("a.c4")),
         BinaryExpressionExp(ColumnValueExp("a.c2"), BinaryOperation::kEquals,
                             ColumnValueExp("a.c3"))});
    ASSERT_TRUE(
        m.TryAddExpression(
             sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = p})
            .HasValue());
    const auto& tecs = m.Get(sel).logical_properties.typed_equivalence_classes;
    ASSERT_EQ(tecs.size(), 1U);
    EXPECT_EQ(tecs[0].columns.size(), 4U);
  }

  // 5b. push_typed_ec must not leave unrelated classes moved-from when a
  // transitively overlapping class has a mismatched type.
  {
    Memo m;
    const Schema sa(
        "a",
        {Column("u1", ValueType::kInt64), Column("u2", ValueType::kInt64),
         Column("c0", ValueType::kInt64), Column("c1", ValueType::kInt64),
         Column("c2", ValueType::kInt64), Column("c3", ValueType::kDouble)});
    m.SetTableSchemas({{"a", sa}});
    const GroupId ga = m.Build({"a"});
    const GroupId sel = m.EnsureDerivedGroup({"a"}, "ec_uam");
    const Expression p1 = CombineConjuncts(
        {BinaryExpressionExp(ColumnValueExp("a.u1"), BinaryOperation::kEquals,
                             ColumnValueExp("a.u2")),
         BinaryExpressionExp(ColumnValueExp("a.c1"), BinaryOperation::kEquals,
                             ColumnValueExp("a.c2"))});
    ASSERT_TRUE(
        m.TryAddExpression(
             sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = p1})
            .HasValue());
    ASSERT_EQ(m.Get(sel).logical_properties.typed_equivalence_classes.size(),
              2U);
    m.Get(sel).logical_properties.typed_equivalence_classes.push_back(
        TypedEquivalenceClass{.columns = {"a.c2", "a.c3"},
                              .type = ValueType::kDouble});
    const Expression p2 =
        BinaryExpressionExp(ColumnValueExp("a.c0"), BinaryOperation::kEquals,
                            ColumnValueExp("a.c1"));
    ASSERT_TRUE(
        m.TryAddExpression(
             sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = p2})
            .HasValue());
    const auto& tecs = m.Get(sel).logical_properties.typed_equivalence_classes;
    ASSERT_EQ(tecs.size(), 3U);
    EXPECT_EQ(tecs[0].columns, (std::vector<std::string>{"a.u1", "a.u2"}));
    EXPECT_EQ(tecs[1].columns, (std::vector<std::string>{"a.c1", "a.c2"}));
    EXPECT_EQ(tecs[2].columns, (std::vector<std::string>{"a.c2", "a.c3"}));
  }

  // 7 & 8. MergeGroups merges dg.filter into kg.filter and triggers congruence
  // closure when moving dg's expression collides with a 3rd group g3.
  {
    Memo m;
    const GroupId ga = m.Build({"a"});
    const GroupId kg = m.EnsureDerivedGroup({"a"}, "mg_ctx");
    const GroupId dg = m.EnsureDerivedGroup({"a"}, "mg_ctx_d");
    const GroupId g3 = m.EnsureDerivedGroup({"a"}, "mg_ctx_3");
    const GroupId g4 = m.EnsureDerivedGroup({"a"}, "mg_ctx_4");
    m.Get(g3).tag = "mg_ctx";
    m.Get(g4).tag = "mg_ctx";
    const Expression nn =
        UnaryExpressionExp(ColumnValueExp("a.k"), UnaryOperation::kIsNotNull);
    ASSERT_TRUE(m.MergeScanFilter(dg, nn));
    ASSERT_TRUE(m.MergeScanFilter(g3, nn));
    ASSERT_TRUE(
        m.TryAddExpression(
             kg, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.x", Value(10))})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             dg, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.y", Value(20))})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             g3, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.y", Value(20))})
            .HasValue());
    ASSERT_TRUE(
        m.TryAddExpression(
             g4, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {ga},
                                   .predicate = EqExp("a.y", Value(20))})
            .HasValue());
    const GroupId merged = m.MergeGroups(kg, dg);
    EXPECT_TRUE(m.Get(merged).logical_properties.IsNotNull("a.k"));
    EXPECT_EQ(m.FindGroup(g3), merged);
    EXPECT_NE(m.FindGroup(g4), merged);
  }

  // 9. Fingerprint distinguishes NestedColumns in output_schema.
  {
    Column arr_i("c", ValueType::kArray);
    ASSERT_EQ(arr_i.SetNestedColumns({Column("", ValueType::kInt64)}),
              Status::kSuccess);
    Column arr_s("c", ValueType::kArray);
    ASSERT_EQ(arr_s.SetNestedColumns({Column("", ValueType::kVarChar)}),
              Status::kSuccess);
    LogicalExpression e_i{.operation = LogicalOperator::kValues,
                          .output_schema = Schema("t", {arr_i})};
    LogicalExpression e_s{.operation = LogicalOperator::kValues,
                          .output_schema = Schema("t", {arr_s})};
    EXPECT_NE(e_i.Fingerprint(), e_s.Fingerprint());
  }

  // 11. max_memo_exprs hit in TryEnsureGroup returns error (no empty group).
  {
    Memo m;
    m.SetTotalExpressionCap(2);
    const auto res = m.TryBuild({"a", "b"});
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), StatusCode::kMemoryLimitExceeded);
    EXPECT_TRUE(m.LimitReached());
    EXPECT_EQ(m.FindGroup({"a", "b"}), kInvalidGroup);
    for (GroupId gid = 0; gid < m.GroupCount(); ++gid) {
      EXPECT_FALSE(m.Get(gid).expressions.empty()) << "empty group " << gid;
    }
  }

  // 12. JoinKind::kNullAwareAnti code is 3 (distinct from kAnti / 1).
  EXPECT_EQ(static_cast<uint8_t>(JoinKind::kNullAwareAnti), uint8_t{3});

  // 6. Sorted FD ColumnId vectors keep FunctionalDependency::operator== stable.
  {
    Memo m;
    const Schema s(
        "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
    m.SetTableSchemas({{"t", s}});
    const GroupId gt = m.Build({"t"});
    const GroupId ga = m.EnsureDerivedGroup({"t"}, "fd_eq");
    ASSERT_TRUE(
        m.TryAddExpression(
             ga,
             LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gt},
                 .target_list = {NamedExpression("a", ColumnValueExp("t.a")),
                                 NamedExpression("b", ColumnValueExp("t.b")),
                                 NamedExpression("c", ColumnValueExp("t.c")),
                                 NamedExpression("d", ColumnValueExp("t.d"))},
                 .grouping_sets = {ColumnValueExp("t.a"),
                                   ColumnValueExp("t.b")}})
            .HasValue());
    m.EnsureLogicalProperties(ga);
    const auto& fds = m.Get(ga).logical_properties.functional_dependencies;
    ASSERT_FALSE(fds.empty());
    for (const auto& fd : fds) {
      EXPECT_TRUE(std::ranges::is_sorted(fd.determinant_ids));
      EXPECT_TRUE(std::ranges::is_sorted(fd.dependent_ids));
    }
    const GroupId gdep = m.EnsureDerivedGroup({"t"}, "fd_eq_dep");
    ASSERT_TRUE(
        m.TryAddExpression(
             gdep, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {ga},
                                     .predicate = EqExp("t.a", Value(1))})
            .HasValue());
    m.EnsureLogicalProperties(gdep);
    ASSERT_FALSE(m.Get(gdep).logical_properties_stale);
    const LogicalProperties props_before = m.Get(ga).logical_properties;
    m.Get(ga).logical_properties_stale = true;
    m.EnsureLogicalProperties(ga);
    EXPECT_EQ(m.Get(ga).logical_properties, props_before);
    EXPECT_FALSE(m.Get(gdep).logical_properties_stale);
  }

  // 10. Explore / join_enumerated_ canonicalize merged-away GroupIds.
  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId g1 = m.EnsureDerivedGroup({"a", "b"}, "exp_canon_1");
    const GroupId g2 = m.EnsureDerivedGroup({"a", "b"}, "exp_canon_2");
    ASSERT_TRUE(m.TryAddExpression(g1, m.NewJoin(ga, gb)).HasValue());
    ASSERT_TRUE(m.TryAddExpression(g2, m.NewJoin(gb, ga)).HasValue());
    const GroupId merged = m.MergeGroups(g1, g2);
    EXPECT_TRUE(m.ClaimJoinEnumeration(g2));
    EXPECT_TRUE(m.JoinEnumerationClaimed(g1));
    EXPECT_TRUE(m.JoinEnumerationClaimed(g2));
    EXPECT_TRUE(m.JoinEnumerationClaimed(merged));

    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(g2);
    EXPECT_TRUE(se.GetMemo().JoinEnumerationClaimed(merged));
    EXPECT_EQ(se.GetMemo().FindGroup(g2), merged);
  }

  // 13. EmitJoinTreeForTest preserves non-inner ON predicates and encodes
  // kNullAwareAnti (3), kMark, and kSingle without dropping them.
  {
    auto eq_cols = [](std::string_view l, std::string_view r) {
      return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                                 ColumnValueExp(r));
    };
    const Expression on_left = eq_cols("a.k", "b.k");
    const Expression on_na = eq_cols("a.k", "c.k");
    const Expression on_mark = eq_cols("a.x", "b.x");
    const Expression on_single = eq_cols("a.y", "c.y");
    const std::vector<Expression> preds{on_left, on_na, on_mark, on_single};
    const std::vector<std::string> rels{"a", "b", "c"};
    const auto b0 = plan_ir::RelBitSet::Single(0);
    const auto b1 = plan_ir::RelBitSet::Single(1);
    const auto b2 = plan_ir::RelBitSet::Single(2);
    const std::vector<join_order::CdcEdge> edges{
        {.pred_id = 0,
         .kind = JoinKind::kLeftOuter,
         .ses = b0.Union(b1),
         .tes = {},
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 1,
         .kind = JoinKind::kNullAwareAnti,
         .ses = b0.Union(b2),
         .tes = {},
         .left = b0,
         .right = b2,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 2,
         .kind = JoinKind::kMark,
         .ses = b0.Union(b1),
         .tes = {},
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 3,
         .kind = JoinKind::kSingle,
         .ses = b0.Union(b2),
         .tes = {},
         .left = b0,
         .right = b2,
         .rules = {},
         .selectivity = 0.1},
    };
    auto mk_leaf = [](size_t idx) {
      auto n = std::make_shared<join_order::RelDpJoinNode>();
      n->rels = plan_ir::RelBitSet::Single(idx);
      return n;
    };
    auto mk_join = [](auto l, auto r, JoinKind k) {
      auto n = std::make_shared<join_order::RelDpJoinNode>();
      n->rels = l->rels.Union(r->rels);
      n->left = std::move(l);
      n->right = std::move(r);
      n->kind = k;
      return n;
    };
    Memo m;
    (void)m.Build(rels);
    const GroupId g_ab_left = m.EnsureDerivedGroup({"a", "b"}, "emit_left");
    const GroupId g_abc_na = m.EnsureDerivedGroup(rels, "emit_na");
    const GroupId g_ab_mark = m.EnsureDerivedGroup({"a", "b"}, "emit_mark");
    const GroupId g_ac_single = m.EnsureDerivedGroup({"a", "c"}, "emit_single");
    // Each tree gets the edges of its own block: an edge that a tree's cuts
    // cannot apply would be a dropped predicate and fail closed.
    const std::vector<join_order::CdcEdge> left_edges{edges[0]};
    const std::vector<join_order::CdcEdge> na_edges{edges[0], edges[1]};
    const std::vector<join_order::CdcEdge> mark_edges{edges[2]};
    const std::vector<join_order::CdcEdge> single_edges{edges[3]};
    EmitJoinTreeForTest(m, g_ab_left, rels,
                        mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kLeftOuter),
                        &left_edges, &preds);
    EmitJoinTreeForTest(
        m, g_abc_na, rels,
        mk_join(mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kLeftOuter),
                mk_leaf(2), JoinKind::kNullAwareAnti),
        &na_edges, &preds);
    EmitJoinTreeForTest(m, g_ab_mark, rels,
                        mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kMark),
                        &mark_edges, &preds);
    EmitJoinTreeForTest(m, g_ac_single, rels,
                        mk_join(mk_leaf(0), mk_leaf(2), JoinKind::kSingle),
                        &single_edges, &preds);
    auto has_expr = [&](GroupId gid, LogicalOperator op, uint8_t jt,
                        const Expression& want_on) {
      for (const LogicalExpression& e : m.Get(gid).expressions) {
        if (e.operation == op && e.join_type == jt && e.predicate &&
            (*e.predicate)->ToString() == want_on->ToString()) {
          return true;
        }
      }
      return false;
    };
    EXPECT_TRUE(has_expr(g_ab_left, LogicalOperator::kOuterJoin, 0, on_left));
    EXPECT_TRUE(has_expr(g_abc_na, LogicalOperator::kAntiJoin,
                         static_cast<uint8_t>(JoinKind::kNullAwareAnti),
                         on_na));
    EXPECT_TRUE(has_expr(g_ab_mark, LogicalOperator::kJoin,
                         static_cast<uint8_t>(JoinKind::kMark), on_mark));
    EXPECT_TRUE(has_expr(g_ac_single, LogicalOperator::kJoin,
                         static_cast<uint8_t>(JoinKind::kSingle), on_single));
  }
}

TEST(CascadesTest, EmitJoinTreeFailsClosedWhenACutWouldDropAnEdge) {
  auto eq_cols = [](std::string_view l, std::string_view r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  auto mk_leaf = [](size_t idx) {
    auto n = std::make_shared<join_order::RelDpJoinNode>();
    n->rels = plan_ir::RelBitSet::Single(idx);
    return n;
  };
  auto mk_join = [](auto l, auto r, JoinKind k) {
    auto n = std::make_shared<join_order::RelDpJoinNode>();
    n->rels = l->rels.Union(r->rels);
    n->left = std::move(l);
    n->right = std::move(r);
    n->kind = k;
    return n;
  };
  const Expression on_ab = eq_cols("a.k", "b.k");
  const Expression on_ac = eq_cols("a.x", "c.x");
  const std::vector<Expression> preds{on_ab, on_ac};
  const std::vector<std::string> rels{"a", "b", "c"};
  const auto b0 = plan_ir::RelBitSet::Single(0);
  const auto b1 = plan_ir::RelBitSet::Single(1);
  const auto b2 = plan_ir::RelBitSet::Single(2);
  // `a.x = c.x` has a TES extended over b (as CD-C does above an unsafe
  // residual), so it may only be applied by a cut that splits {a,b} | {c}.
  const std::vector<join_order::CdcEdge> edges{
      {.pred_id = 0,
       .kind = JoinKind::kInner,
       .ses = b0.Union(b1),
       .tes = b0.Union(b1),
       .left = b0,
       .right = b1},
      {.pred_id = 1,
       .kind = JoinKind::kInner,
       .ses = b0.Union(b2),
       .tes = b0.Union(b1).Union(b2),
       .left = b0.Union(b1),
       .right = b2},
  };
  auto join_preds = [](const Memo& m, GroupId g) {
    std::vector<std::string> out;
    for (const LogicalExpression& e : m.Get(m.FindGroup(g)).expressions) {
      if (e.operation == LogicalOperator::kJoin && e.predicate) {
        out.push_back((*e.predicate)->ToString());
      }
    }
    return out;
  };
  Memo bad;
  (void)bad.Build(rels);
  const GroupId g_bad = bad.EnsureDerivedGroup(rels, "emit_bad");
  const size_t before = bad.Get(g_bad).expressions.size();
  Memo good;
  (void)good.Build(rels);
  const GroupId g_good = good.EnsureDerivedGroup(rels, "emit_good");
  Memo wrong_kind;
  (void)wrong_kind.Build(rels);
  const GroupId g_kind = wrong_kind.EnsureDerivedGroup({"a", "b"}, "emit_k");
  const size_t kind_before = wrong_kind.Get(g_kind).expressions.size();
  std::vector<join_order::CdcEdge> outer_edges{edges[0]};
  outer_edges[0].kind = JoinKind::kLeftOuter;

  EmitJoinTreeForTest(bad, g_bad, rels,
                      mk_join(mk_join(mk_leaf(0), mk_leaf(2), JoinKind::kInner),
                              mk_leaf(1), JoinKind::kInner),
                      &edges, &preds);
  EmitJoinTreeForTest(good, g_good, rels,
                      mk_join(mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kInner),
                              mk_leaf(2), JoinKind::kInner),
                      &edges, &preds);
  EmitJoinTreeForTest(wrong_kind, g_kind, rels,
                      mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kInner),
                      &outer_edges, &preds);

  EXPECT_EQ(bad.Get(bad.FindGroup(g_bad)).expressions.size(), before);
  EXPECT_TRUE(bad.JoinEnumerationDegraded());
  EXPECT_FALSE(good.JoinEnumerationDegraded());
  const std::vector<std::string> good_preds = join_preds(good, g_good);
  EXPECT_TRUE(std::ranges::find(good_preds, on_ac->ToString()) !=
              good_preds.end());
  EXPECT_EQ(wrong_kind.Get(wrong_kind.FindGroup(g_kind)).expressions.size(),
            kind_before);
  EXPECT_TRUE(wrong_kind.JoinEnumerationDegraded());
}

TEST(CascadesTest, WaveE1SearchOrderingEnforcerLimitDopSpillAndDeepTree) {
  const RuleSet empty_rules;

  // 1. OrderingEquivalenceSet through SearchEngine: und:ci vs binary and
  //    NULLS FIRST vs NULLS LAST on nullable vs NOT NULL columns.
  {
    auto run_equiv_case = [&](bool col_a_ci, bool col_b_ci, bool key_not_null,
                              const std::string& req_col,
                              const std::string& req_coll,
                              const std::string& prov_col,
                              const std::string& prov_coll,
                              std::optional<bool> prov_nf,
                              std::optional<bool> req_nf) {
      Column ca("a", ValueType::kVarChar);
      ca.SetCollation(static_cast<uint8_t>(
          col_a_ci ? Collation::kCaseInsensitive : Collation::kBinary));
      Column cb("b", ValueType::kVarChar);
      cb.SetCollation(static_cast<uint8_t>(
          col_b_ci ? Collation::kCaseInsensitive : Collation::kBinary));
      Column ck("k", ValueType::kInt64,
                key_not_null ? Constraint(Constraint::kNotNull) : Constraint());
      Schema sc("t", {ca, cb, ck});

      Memo memo;
      memo.SetTableSchemas({{"t", sc}});
      const GroupId base = memo.Build({"t"});
      const GroupId sel = memo.EnsureDerivedGroup({"t"}, "ord_equiv_sel");
      const Expression eq_ab =
          BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kEquals,
                              ColumnValueExp("t.b"));
      EXPECT_TRUE(
          memo.TryAddExpression(
                  sel,
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {base},
                                    .predicate = eq_ab})
              .HasValue());

      auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
      auto sorted = std::make_shared<SortPlan>(
          leaf,
          std::vector<SortKey>{SortKey{ColumnValueExp("t." + prov_col), true,
                                       prov_nf, CollationFromName(prov_coll)}});
      SearchEngine engine(memo, empty_rules);
      PhysicalProperties req;
      req.ordering = {ColumnName("t", req_col)};
      req.sort_ascending = {true};
      req.sort_nulls_first = {req_nf};
      req.sort_collations = {req_coll};
      req.ordering_required = true;
      auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                      const std::vector<BestPlan>& kids,
                      const PhysicalProperties&, const RuleContext&) {
        std::vector<PlanAlternative> out;
        if (e.operation == LogicalOperator::kScan) {
          out.push_back(PlanAlternative{
              .plan = sorted, .local_cost = 10.0, .estimated_rows = 100.0});
        } else if (e.operation == LogicalOperator::kSelection &&
                   !kids.empty()) {
          out.push_back(PlanAlternative{.plan = kids[0].plan,
                                        .local_cost = 0.0,
                                        .estimated_rows = 100.0});
        }
        return out;
      };
      return engine.Optimize(sel, req, impl, RuleContext::Empty());
    };

    auto count_sorts = [](const Plan& p) {
      size_t n = 0;
      const PlanBase* cur = p.get();
      while (const auto* s = dynamic_cast<const SortPlan*>(cur)) {
        ++n;
        cur = s->Child().get();
      }
      return n;
    };

    // und:ci equivalence satisfies und:ci requirement without re-sorting.
    auto ci_ok = run_equiv_case(true, true, false, "a", "und:ci", "b", "und:ci",
                                true, true);
    ASSERT_TRUE(ci_ok.has_value());
    EXPECT_EQ(count_sorts(ci_ok->plan), 1U);

    // und:ci equivalence must NOT satisfy a binary ordering requirement.
    auto ci_vs_bin = run_equiv_case(true, true, false, "a", "binary", "b",
                                    "und:ci", true, true);
    ASSERT_TRUE(ci_vs_bin.has_value());
    EXPECT_EQ(count_sorts(ci_vs_bin->plan), 2U);

    // NULLS FIRST satisfies NULLS LAST when NOT NULL, but requires Sort when
    // nullable.
    auto nn_ok = run_equiv_case(false, false, true, "k", "binary", "k",
                                "binary", true, false);
    ASSERT_TRUE(nn_ok.has_value());
    EXPECT_EQ(count_sorts(nn_ok->plan), 1U);

    auto nullable_enforced = run_equiv_case(false, false, false, "k", "binary",
                                            "k", "binary", true, false);
    ASSERT_TRUE(nullable_enforced.has_value());
    EXPECT_EQ(count_sorts(nullable_enforced->plan), 2U);
  }

  // 2. Sort enforcer fails closed on unresolvable required key.
  {
    Schema sc("t", {Column("x", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId root = memo.Build({"t"});
    auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    SearchEngine engine(memo, empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "missing")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = leaf, .local_cost = 5.0, .estimated_rows = 10.0}};
    };
    EXPECT_FALSE(
        engine.Optimize(root, req, impl, RuleContext::Empty()).has_value());
  }

  // 3. LIMIT (limit_hint=10, est_rows=10000) selects low-startup pipelined
  //    plan over lower-total-cost blocking plan without false B&B pruning.
  {
    Schema sc("t", {Column("x", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId child = memo.Build({"t"});
    const GroupId root = memo.EnsureDerivedGroup({"t"}, "limit_root");
    auto two_rows = std::make_shared<std::vector<Row>>(
        std::vector<Row>{Row({Value(int64_t{2})}), Row({Value(int64_t{3})})});
    EXPECT_TRUE(
        memo.TryAddExpression(
                child, LogicalExpression{.operation = LogicalOperator::kValues,
                                         .shared_values = two_rows,
                                         .output_schema = sc})
            .HasValue());
    EXPECT_TRUE(
        memo.TryAddExpression(
                root, LogicalExpression{.operation = LogicalOperator::kLimit,
                                        .children = {child},
                                        .limit_count = 10})
            .HasValue());

    auto blocking = std::make_shared<ValuesPlan>(
        sc, std::vector<Row>{Row({Value(int64_t{1})})});
    auto pipelined = std::make_shared<ValuesPlan>(
        sc,
        std::vector<Row>{Row({Value(int64_t{2})}), Row({Value(int64_t{3})})});
    SearchEngine engine(memo, empty_rules);
    engine.SetBranchAndBoundForTest(true);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&, const RuleContext&) {
      std::vector<PlanAlternative> out;
      if (e.operation == LogicalOperator::kScan) {
        out.push_back(PlanAlternative{.plan = blocking,
                                      .local_cost = 1000.0,
                                      .estimated_rows = 10000.0,
                                      .rule_name = "blocking_scan",
                                      .startup_cost = 1000.0,
                                      .has_startup_cost = true});
      } else if (e.operation == LogicalOperator::kValues) {
        out.push_back(PlanAlternative{.plan = pipelined,
                                      .local_cost = 1500.0,
                                      .estimated_rows = 10000.0,
                                      .rule_name = "pipelined_scan",
                                      .startup_cost = 10.0,
                                      .has_startup_cost = true});
      } else if (e.operation == LogicalOperator::kLimit && !kids.empty()) {
        out.push_back(PlanAlternative{.plan = kids[0].plan,
                                      .local_cost = 0.0,
                                      .estimated_rows = 10.0,
                                      .rule_name = "limit_pass",
                                      .startup_cost = kids[0].startup_cost,
                                      .has_startup_cost = true});
      }
      return out;
    };
    const auto best =
        engine.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan.get(), pipelined.get());
    EXPECT_DOUBLE_EQ(best->cost, 1500.0);
    EXPECT_DOUBLE_EQ(best->startup_cost, 10.0);
  }

  // 4. Byte-based EstimateMemorySpillCost.
  {
    const MemoryBudget b64{.max_memory_bytes = 64.0 * 1024.0,
                           .row_size_bytes = 64.0};
    const MemoryBudget b256{.max_memory_bytes = 64.0 * 1024.0,
                            .row_size_bytes = 256.0};
    EXPECT_DOUBLE_EQ(
        EstimateMemorySpillCost(OperatorCostKind::kSort, 1000, b64), 0.0);
    const double sort_64 =
        EstimateMemorySpillCost(OperatorCostKind::kSort, 2000, b64);
    const double sort_256 =
        EstimateMemorySpillCost(OperatorCostKind::kSort, 2000, b256);
    const double hash_256 =
        EstimateMemorySpillCost(OperatorCostKind::kHashJoin, 2000, b256);
    EXPECT_GT(sort_64, 0.0);
    EXPECT_GT(sort_256, sort_64);
    EXPECT_GT(hash_256, sort_256);
  }

  // 5. Pattern::MatchAll sets truncated flag and SearchEngine reports
  //    "pattern_match_truncated".
  {
    Memo memo;
    const GroupId g_all = memo.Build({"a", "b", "c", "z"});
    const GroupId g_a = memo.EnsureGroup({"a"});
    const GroupId g_c = memo.EnsureGroup({"c"});
    const GroupId g_ab = memo.EnsureGroup({"a", "b"});
    const GroupId g_bc = memo.EnsureGroup({"b", "c"});
    const GroupId g_z = memo.EnsureGroup({"z"});
    const GroupId g_mid = memo.EnsureDerivedGroup({"a", "b", "c"}, "match_mid");
    EXPECT_TRUE(
        memo.TryAddExpression(
                g_mid, LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {g_ab, g_c}})
            .HasValue());
    EXPECT_TRUE(
        memo.TryAddExpression(
                g_mid, LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {g_a, g_bc}})
            .HasValue());
    const LogicalExpression top{.operation = LogicalOperator::kJoin,
                                .children = {g_mid, g_z}};
    EXPECT_TRUE(memo.TryAddExpression(g_all, top).HasValue());

    const Pattern pat =
        Pattern::Op(LogicalOperator::kJoin,
                    {Pattern::Op(LogicalOperator::kJoin,
                                 {Pattern::Any("x"), Pattern::Any("y")}),
                     Pattern::Any("z")});
    bool truncated = false;
    const auto matches = pat.MatchAll(memo, g_all, top, 1, &truncated);
    EXPECT_EQ(matches.size(), 1U);
    EXPECT_TRUE(truncated);
    memo.MarkPatternMatchTruncated();
    EXPECT_TRUE(memo.SearchIncomplete());
    SearchEngine engine(memo, empty_rules);
    EXPECT_NE(engine.TruncationReason().find("pattern_match_truncated"),
              std::string::npos);
  }

  // 6. N = 100 deep left-deep join chain completes via explicit task stack.
  {
    constexpr size_t kDepth = 100;
    std::vector<std::string> all_rels;
    all_rels.reserve(kDepth);
    for (size_t i = 0; i < kDepth; ++i) {
      all_rels.push_back("t" + std::to_string(i));
    }
    Memo memo;
    (void)memo.Build(all_rels);
    GroupId cur = memo.EnsureGroup({all_rels[0]});
    std::vector<std::string> prefix{all_rels[0]};
    for (size_t i = 1; i < kDepth; ++i) {
      const GroupId right = memo.EnsureGroup({all_rels[i]});
      prefix.push_back(all_rels[i]);
      const GroupId next =
          memo.EnsureDerivedGroup(prefix, "deep_j" + std::to_string(i));
      EXPECT_TRUE(
          memo.TryAddExpression(
                  next, LogicalExpression{.operation = LogicalOperator::kJoin,
                                          .children = {cur, right}})
              .HasValue());
      cur = next;
    }
    auto leaf = std::make_shared<ValuesPlan>(
        Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&, const RuleContext&) {
      if (e.operation == LogicalOperator::kJoin && kids.size() == 2) {
        return std::vector<PlanAlternative>{PlanAlternative{
            .plan = leaf, .local_cost = 1.0, .estimated_rows = 1.0}};
      }
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = leaf, .local_cost = 1.0, .estimated_rows = 1.0}};
    };
    const auto best =
        engine.Optimize(cur, PhysicalProperties{}, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_DOUBLE_EQ(best->cost, 2.0 * static_cast<double>(kDepth) - 1.0);
  }
}

TEST(CascadesTest, WaveE1SearchReviewRegressionFixes) {
  const RuleSet empty_rules;

  // 1. Unordered soft-prefix winner must never be fed into IncrementalSortPlan.
  {
    Schema sc("t",
              {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId root = memo.Build({"t"});
    auto unord = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = unord, .local_cost = 1.0, .estimated_rows = 100.0}};
    };
    PhysicalProperties soft_a;
    soft_a.ordering = {ColumnName("t", "a")};
    soft_a.sort_ascending = {true};
    soft_a.ordering_required = false;
    ASSERT_TRUE(
        engine.Optimize(root, soft_a, impl, RuleContext::Empty()).has_value());

    PhysicalProperties hard_ab;
    hard_ab.ordering = {ColumnName("t", "a"), ColumnName("t", "b")};
    hard_ab.sort_ascending = {true, true};
    hard_ab.ordering_required = true;
    const auto best =
        engine.Optimize(root, hard_ab, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kSort);
    EXPECT_NE(best->plan->NodeKind(), PlanKind::kIncrementalSort);
  }

  // 3. Projection dropping a prefix key stops ordering propagation.
  {
    Schema sc("t",
              {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId root = memo.Build({"t"});
    auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto sorted = std::make_shared<SortPlan>(
        leaf, std::vector<SortKey>{
                  {ColumnValueExp("t.a"), true, true, Collation::kBinary},
                  {ColumnValueExp("t.b"), true, true, Collation::kBinary}});
    auto proj = std::make_shared<ProjectionPlan>(
        sorted, std::vector<ColumnName>{ColumnName("t", "b")});
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = proj, .local_cost = 1.0, .estimated_rows = 10.0}};
    };
    PhysicalProperties req_b;
    req_b.ordering = {ColumnName("t", "b")};
    req_b.sort_ascending = {true};
    req_b.ordering_required = true;
    const auto best = engine.Optimize(root, req_b, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kSort);
  }

  // 5. MergeJoin does not claim left-child ordering beyond LeftKeys().
  {
    Schema lsc(
        "l", {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64)});
    Schema rsc("r", {Column("k", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    const GroupId root = memo.Build({"l", "r"});
    auto lsorted = std::make_shared<SortPlan>(
        std::make_shared<ValuesPlan>(lsc, std::vector<Row>{}),
        std::vector<SortKey>{
            {ColumnValueExp("l.k"), true, true, Collation::kBinary},
            {ColumnValueExp("l.b"), true, true, Collation::kBinary}});
    auto rsorted = std::make_shared<SortPlan>(
        std::make_shared<ValuesPlan>(rsc, std::vector<Row>{}),
        std::vector<SortKey>{
            {ColumnValueExp("r.k"), true, true, Collation::kBinary}});
    auto mj = std::make_shared<MergeJoinPlan>(
        lsorted, std::vector<ColumnName>{ColumnName("l", "k")}, rsorted,
        std::vector<ColumnName>{ColumnName("r", "k")}, JoinKind::kInner);
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = mj, .local_cost = 1.0, .estimated_rows = 10.0}};
    };
    PhysicalProperties req_k;
    req_k.ordering = {ColumnName("l", "k")};
    req_k.sort_ascending = {true};
    req_k.ordering_required = true;
    const auto best_k =
        engine.Optimize(root, req_k, impl, RuleContext::Empty());
    ASSERT_TRUE(best_k.has_value());
    EXPECT_EQ(best_k->plan->NodeKind(), PlanKind::kMergeJoin);

    PhysicalProperties req_kb;
    req_kb.ordering = {ColumnName("l", "k"), ColumnName("l", "b")};
    req_kb.sort_ascending = {true, true};
    req_kb.ordering_required = true;
    const auto best_kb =
        engine.Optimize(root, req_kb, impl, RuleContext::Empty());
    ASSERT_TRUE(best_kb.has_value());
    EXPECT_EQ(best_kb->plan->NodeKind(), PlanKind::kIncrementalSort);
  }

  // 9. order_enforcer_elided preserves startup_cost and scores via
  //    ScoreForLimitProps.
  {
    Schema sc("t", {Column("x", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId root = memo.Build({"t"});
    auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto ord_block = std::make_shared<SortPlan>(
        leaf, std::vector<SortKey>{
                  {ColumnValueExp("t.x"), true, true, Collation::kBinary}});
    auto ord_pipe = std::make_shared<SortPlan>(
        std::make_shared<ValuesPlan>(
            sc, std::vector<Row>{Row({Value(int64_t{1})})}),
        std::vector<SortKey>{
            {ColumnValueExp("t.x"), true, true, Collation::kBinary}});
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      return std::vector<PlanAlternative>{
          PlanAlternative{.plan = ord_block,
                          .local_cost = 1000.0,
                          .estimated_rows = 10000.0,
                          .startup_cost = 900.0,
                          .has_startup_cost = true},
          PlanAlternative{.plan = ord_pipe,
                          .local_cost = 1500.0,
                          .estimated_rows = 10000.0,
                          .startup_cost = 10.0,
                          .has_startup_cost = true}};
    };
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "x")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    req.limit_hint = 10;
    const auto best = engine.Optimize(root, req, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan.get(), ord_pipe.get());
    EXPECT_DOUBLE_EQ(best->startup_cost, 10.0);
  }

  // 10. Unary blocking ComputeCombinedStartup respects child_cost_override.
  {
    Schema sc("t", {Column("x", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId child = memo.Build({"t"});
    const GroupId root = memo.EnsureDerivedGroup({"t"}, "override_top");
    EXPECT_TRUE(
        memo.TryAddExpression(
                root, LogicalExpression{.operation = LogicalOperator::kLimit,
                                        .children = {child},
                                        .limit_count = 5})
            .HasValue());
    auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto sort_plan = std::make_shared<SortPlan>(
        leaf, std::vector<SortKey>{
                  {ColumnValueExp("t.x"), true, true, Collation::kBinary}});
    SearchEngine engine(memo, empty_rules);
    auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) {
      if (e.operation == LogicalOperator::kScan) {
        return std::vector<PlanAlternative>{
            PlanAlternative{.plan = leaf,
                            .local_cost = 1000.0,
                            .estimated_rows = 100.0,
                            .startup_cost = 1000.0,
                            .has_startup_cost = true}};
      }
      return std::vector<PlanAlternative>{
          PlanAlternative{.plan = sort_plan,
                          .local_cost = 50.0,
                          .estimated_rows = 5.0,
                          .child_cost_override = 100.0}};
    };
    const auto best =
        engine.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_DOUBLE_EQ(best->cost, 150.0);
    EXPECT_LE(best->startup_cost, best->cost);
  }
}

TEST(CascadesTest, OptionalLimitCountDistinguishesZeroFromUnbounded) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId lim_group = memo.EnsureDerivedGroup({"a"}, "opt-limit-fp");
  ASSERT_TRUE(memo.AddExpression(
      lim_group, LogicalExpression{.operation = LogicalOperator::kLimit,
                                   .children = {scan},
                                   .limit_count = std::nullopt,
                                   .limit_offset = 0}));
  ASSERT_TRUE(memo.AddExpression(
      lim_group, LogicalExpression{.operation = LogicalOperator::kLimit,
                                   .children = {scan},
                                   .limit_count = size_t{0},
                                   .limit_offset = 0}));
  EXPECT_EQ(memo.Get(lim_group).expressions.size(), 2U);

  const GroupId topn_group = memo.EnsureDerivedGroup({"a"}, "opt-topn-reject");
  EXPECT_FALSE(
      memo.TryAddExpression(
              topn_group,
              LogicalExpression{.operation = LogicalOperator::kTopN,
                                .children = {scan},
                                .target_list = {NamedExpression(
                                    "x", ColumnValueExp(ColumnName("a", "x")))},
                                .sort_ascending = {true},
                                .limit_count = std::nullopt})
          .HasValue());
  EXPECT_FALSE(
      memo.TryAddExpression(
              topn_group,
              LogicalExpression{.operation = LogicalOperator::kTopN,
                                .children = {scan},
                                .target_list = {NamedExpression(
                                    "x", ColumnValueExp(ColumnName("a", "x")))},
                                .sort_ascending = {true},
                                .limit_count = size_t{0}})
          .HasValue());

  Memo merge_memo;
  const GroupId mscan = merge_memo.Build({"a"});
  const GroupId inner = merge_memo.EnsureDerivedGroup({"a"}, "inner-5");
  ASSERT_TRUE(merge_memo.AddExpression(
      inner, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {mscan},
                               .limit_count = size_t{5},
                               .limit_offset = 0}));
  const GroupId outer = merge_memo.EnsureDerivedGroup({"a"}, "outer-0");
  ASSERT_TRUE(merge_memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {inner},
                               .limit_count = size_t{0},
                               .limit_offset = 2}));
  const normalize::NormalizedMemoRoot norm = RunRbo(merge_memo, outer);
  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(std::ranges::any_of(
      merge_memo.Get(norm.root).expressions,
      [mscan](const LogicalExpression& e) {
        return e.operation == LogicalOperator::kLimit &&
               e.children == std::vector<GroupId>{mscan} &&
               e.limit_count == std::optional<size_t>{0} && e.limit_offset == 2;
      }));
}

TEST(CascadesTest, JoinInterestingOrdersSkipUnindexedAndDeduplicateEcKeys) {
  const std::string prefix = "cascades_join_io_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema s_a("a", {Column("k", ValueType::kInt64)});
  const Schema s_b("b", {Column("k", ValueType::kInt64)});
  const Schema s_c("c", {Column("k", ValueType::kInt64)});
  const Schema s_d("d", {Column("k", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, s_a).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, s_b).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, s_c).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, s_d).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(tx, "d", IndexSchema("idx_d_k", {0})));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, tx.GetTable("c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, td, tx.GetTable("d"));
  RuleContext rctx;
  rctx.transaction = &tx;
  rctx.tables = {{"a", ta}, {"b", tb}, {"c", tc}, {"d", td}};

  const RuleSet empty_rules;
  auto make_recorder =
      [&](std::vector<std::pair<GroupId, PhysicalProperties>>* seen) {
        return [seen](GroupId g, const Memo&, const LogicalExpression& e,
                      const std::vector<BestPlan>& kids,
                      const PhysicalProperties& req, const RuleContext&) {
          seen->emplace_back(g, req);
          const Schema dummy("t", {Column("k", ValueType::kInt64)});
          Plan p;
          if (e.operation == LogicalOperator::kScan) {
            p = std::make_shared<ValuesPlan>(
                Schema(e.table, {Column("k", ValueType::kInt64)}),
                std::vector<Row>{});
          } else if (!kids.empty()) {
            p = kids[0].plan;
          } else {
            p = std::make_shared<ValuesPlan>(dummy, std::vector<Row>{});
          }
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(p), .local_cost = 1.0, .estimated_rows = 10.0}};
        };
      };

  // 1. Unindexed 3-way EC join emits zero soft join-order subproblems.
  {
    Memo m;
    m.SetTableSchemas({{"a", s_a}, {"b", s_b}, {"c", s_c}});
    const GroupId gabc = m.Build({"a", "b", "c"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureGroup({"a", "b"});
    const Expression eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const Expression eq_ac = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "k")));
    const Expression eq_bc = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "k")));
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = eq_ab}));
    ASSERT_TRUE(m.AddExpression(
        gabc, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gab, gc},
                                .predicate = BinaryExpressionExp(
                                    eq_ac, BinaryOperation::kAnd, eq_bc)}));
    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    ASSERT_TRUE(
        engine.Optimize(gabc, PhysicalProperties{}, make_recorder(&seen), rctx)
            .has_value());
    for (const auto& [g, req] : seen) {
      EXPECT_TRUE(req.ordering.empty())
          << "unexpected soft order on group " << g;
    }
  }

  // 2. When only `d` is indexed on `k`, soft order is requested on `d` ONLY
  // with SQL default NULLS FIRST normalized (`true`, not `std::nullopt`).
  {
    Memo m;
    m.SetTableSchemas({{"a", s_a}, {"d", s_d}});
    const GroupId gad = m.Build({"a", "d"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gd = m.EnsureGroup({"d"});
    ASSERT_TRUE(m.AddExpression(
        gad, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gd},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("a", "k")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("d", "k")))}));
    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    ASSERT_TRUE(
        engine.Optimize(gad, PhysicalProperties{}, make_recorder(&seen), rctx)
            .has_value());
    bool saw_d_soft = false;
    for (const auto& [g, req] : seen) {
      if (g == ga) {
        EXPECT_TRUE(req.ordering.empty());
      }
      if (g == gd && !req.ordering.empty()) {
        saw_d_soft = true;
        EXPECT_FALSE(req.ordering_required);
        EXPECT_EQ(req.ordering,
                  (std::vector<ColumnName>{ColumnName("d", "k")}));
        EXPECT_EQ(req.sort_nulls_first,
                  (std::vector<std::optional<bool>>{true}));
      }
    }
    EXPECT_TRUE(saw_d_soft);
  }

  // 3. RIGHT OUTER join must NOT push left_ord to the left child.
  {
    Memo m;
    m.SetTableSchemas({{"a", s_a}, {"d", s_d}});
    (void)m.Build({"a", "d"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gd = m.EnsureGroup({"d"});
    const GroupId gro = m.EnsureDerivedGroup({"a", "d"}, "right_outer");
    ASSERT_TRUE(m.AddExpression(
        gro, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                               .children = {ga, gd},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("a", "k")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("d", "k"))),
                               .join_type = 1}));
    PhysicalProperties req;
    req.ordering = {ColumnName("a", "k")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    (void)engine.Optimize(gro, req, make_recorder(&seen), rctx);
    for (const auto& [g, child_req] : seen) {
      if (g == ga) {
        EXPECT_TRUE(child_req.ordering.empty());
      }
    }
  }
  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, TopNNormalizesNullsAndGatesMultiKeyPrefixes) {
  const std::string db_name = "cascades_topn_pfx_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  ASSERT_NE(db, nullptr);
  Schema sc("t",
            {Column("pk", ValueType::kInt64), Column("c1", ValueType::kInt64),
             Column("c2", ValueType::kInt64)});
  {
    TransactionContext init_tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(init_tx, sc).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(init_tx, "t", IndexSchema("idx_pk", {0})));
    ASSERT_SUCCESS(init_tx.PreCommit());
  }
  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tt, tx.GetTable("t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st, tx.GetStats("t"));
  RuleContext rctx;
  rctx.tables = {{"t", tt}};
  rctx.statistics = {{"t", st}};
  RuleSet empty_rules;
  auto make_recorder =
      [](std::vector<std::pair<GroupId, PhysicalProperties>>* seen) {
        return [seen](GroupId g, const Memo&, const LogicalExpression& e,
                      const std::vector<BestPlan>&,
                      const PhysicalProperties& req, const RuleContext&) {
          seen->emplace_back(g, req);
          if (e.operation == LogicalOperator::kScan) {
            return std::vector<PlanAlternative>{
                PlanAlternative{.plan = std::make_shared<ValuesPlan>(
                                    Schema("t", {}), std::vector<Row>{}),
                                .local_cost = 1.0,
                                .estimated_rows = 10.0}};
          }
          return std::vector<PlanAlternative>{};
        };
      };

  // Indexed leading key: 3-key TopN with nullopt NULLS emits only unordered
  // and the normalized 1-key prefix [t.pk ASC NULLS FIRST].
  {
    Memo m;
    m.SetTableSchemas({{"t", sc}});
    const GroupId gt = m.Build({"t"});
    const GroupId gtop = m.EnsureDerivedGroup({"t"}, "topn_idx");
    ASSERT_TRUE(m.AddExpression(
        gtop,
        LogicalExpression{
            .operation = LogicalOperator::kTopN,
            .children = {gt},
            .target_list = {NamedExpression(ColumnName("t", "pk")),
                            NamedExpression(ColumnName("t", "c1")),
                            NamedExpression(ColumnName("t", "c2"))},
            .sort_ascending = {true, true, true},
            .sort_nulls_first = {std::nullopt, std::nullopt, std::nullopt},
            .limit_count = 10}));

    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    (void)engine.Optimize(gtop, PhysicalProperties{}, make_recorder(&seen),
                          rctx);

    bool saw_unord = false;
    bool saw_pk_norm = false;
    for (const auto& [g, req] : seen) {
      if (g != gt) {
        continue;
      }
      if (req.ordering.empty()) {
        saw_unord = true;
      } else {
        EXPECT_EQ(req.ordering,
                  (std::vector<ColumnName>{ColumnName("t", "pk")}));
        EXPECT_EQ(req.sort_nulls_first,
                  (std::vector<std::optional<bool>>{true}));
        saw_pk_norm = true;
      }
    }
    EXPECT_TRUE(saw_unord);
    EXPECT_TRUE(saw_pk_norm);
  }

  // Unindexed leading key: 2-key TopN emits only unordered child request.
  {
    Memo m;
    m.SetTableSchemas({{"t", sc}});
    const GroupId gt = m.Build({"t"});
    const GroupId gtop = m.EnsureDerivedGroup({"t"}, "topn_unidx");
    ASSERT_TRUE(m.AddExpression(
        gtop, LogicalExpression{
                  .operation = LogicalOperator::kTopN,
                  .children = {gt},
                  .target_list = {NamedExpression(ColumnName("t", "c1")),
                                  NamedExpression(ColumnName("t", "c2"))},
                  .sort_ascending = {true, false},
                  .sort_nulls_first = {std::nullopt, std::nullopt},
                  .limit_count = 10}));

    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    (void)engine.Optimize(gtop, PhysicalProperties{}, make_recorder(&seen),
                          rctx);

    bool saw_unord = false;
    for (const auto& [g, req] : seen) {
      if (g == gt) {
        EXPECT_TRUE(req.ordering.empty());
        saw_unord = true;
      }
    }
    EXPECT_TRUE(saw_unord);
  }

  // Unindexed Sort emits no soft ordering; indexed Sort emits only the
  // matched prefix.
  {
    Memo m;
    m.SetTableSchemas({{"t", sc}});
    const GroupId gt = m.Build({"t"});
    const GroupId gs = m.EnsureDerivedGroup({"t"}, "sort_pfx");
    ASSERT_TRUE(m.AddExpression(
        gs, LogicalExpression{
                .operation = LogicalOperator::kSort,
                .children = {gt},
                .target_list = {NamedExpression(ColumnName("t", "pk")),
                                NamedExpression(ColumnName("t", "c1"))},
                .sort_ascending = {true, true},
                .sort_nulls_first = {std::nullopt, std::nullopt}}));

    std::vector<std::pair<GroupId, PhysicalProperties>> seen;
    SearchEngine engine(std::move(m), empty_rules);
    (void)engine.Optimize(gs, PhysicalProperties{}, make_recorder(&seen), rctx);

    for (const auto& [g, req] : seen) {
      if (g == gt && !req.ordering.empty()) {
        EXPECT_EQ(req.ordering,
                  (std::vector<ColumnName>{ColumnName("t", "pk")}));
        EXPECT_EQ(req.sort_nulls_first,
                  (std::vector<std::optional<bool>>{true}));
      }
    }
  }

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, FullOuterJoinDecompositionClearsNullSupplyingConstraints) {
  Memo m;
  const Schema ls(
      "l",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Schema rs(
      "r",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  m.SetTableSchemas({{"l", ls}, {"r", rs}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const GroupId gf = m.EnsureDerivedGroup({"l", "r"}, "foj");
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp("l.id"), BinaryOperation::kEquals, ColumnValueExp("r.id"));
  ASSERT_TRUE(m.AddExpression(
      gf, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                            .children = {gl, gr},
                            .predicate = pred,
                            .join_type = 2}));

  RuleSet rules;
  for (const auto& r : RuleSet::Default().Rules()) {
    if (r.Name() == "full_outer_join_decomposition") {
      rules.Add(r);
    }
  }
  ASSERT_EQ(rules.Rules().size(), 1U);
  SearchEngine search(std::move(m), rules);
  search.ExploreForTest(gf);

  bool saw_union = false;
  for (const auto& expr : search.GetMemo().Get(gf).expressions) {
    if (expr.operation != LogicalOperator::kUnionAll) {
      continue;
    }
    saw_union = true;
    ASSERT_EQ(expr.output_schema.ColumnCount(), 4U);
    for (size_t i = 0; i < 4; ++i) {
      const Column& c = expr.output_schema.GetColumn(i);
      EXPECT_FALSE(c.IsNotNull()) << "union slot=" << i;
      EXPECT_NE(c.GetConstraint().ctype, Constraint::kPrimaryKey);
      EXPECT_NE(c.GetConstraint().ctype, Constraint::kNotNull);
    }
    ASSERT_EQ(expr.children.size(), 2U);
    const auto& lo_exprs = search.GetMemo().Get(expr.children[0]).expressions;
    ASSERT_FALSE(lo_exprs.empty());
    const Schema& lo_sc = lo_exprs.front().output_schema;
    ASSERT_EQ(lo_sc.ColumnCount(), 4U);
    EXPECT_TRUE(lo_sc.GetColumn(0).IsNotNull());
    EXPECT_TRUE(lo_sc.GetColumn(1).IsNotNull());
    EXPECT_FALSE(lo_sc.GetColumn(2).IsNotNull());
    EXPECT_FALSE(lo_sc.GetColumn(3).IsNotNull());
    EXPECT_NE(lo_sc.GetColumn(2).GetConstraint().ctype,
              Constraint::kPrimaryKey);
  }
  EXPECT_TRUE(saw_union);
}

TEST(CascadesTest, AggUnionTransposeTagIncludesGroupingSets) {
  Memo m;
  const Schema s1(
      "t1", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  m.SetTableSchemas({{"t1", s1}, {"t2", s2}});
  (void)m.Build({"t1", "t2"});
  const GroupId g1 = m.EnsureGroup({"t1"});
  const GroupId g2 = m.EnsureGroup({"t2"});
  const GroupId gu = m.EnsureDerivedGroup({"t1", "t2"}, "u");
  ASSERT_TRUE(m.AddExpression(
      gu, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                            .children = {g1, g2}}));
  const std::vector<NamedExpression> tl{NamedExpression(
      "m", AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")))};
  const GroupId ga1 = m.EnsureDerivedGroup({"t1", "t2"}, "agg_k1");
  const GroupId ga2 = m.EnsureDerivedGroup({"t1", "t2"}, "agg_k2");
  ASSERT_TRUE(m.AddExpression(
      ga1, LogicalExpression{.operation = LogicalOperator::kAggregation,
                             .children = {gu},
                             .target_list = tl,
                             .grouping_sets = {ColumnValueExp("k1")}}));
  ASSERT_TRUE(m.AddExpression(
      ga2, LogicalExpression{.operation = LogicalOperator::kAggregation,
                             .children = {gu},
                             .target_list = tl,
                             .grouping_sets = {ColumnValueExp("k2")}}));

  RuleSet rules;
  for (const auto& r : RuleSet::Default().Rules()) {
    if (r.Name() == "aggregate_union_transpose") {
      rules.Add(r);
    }
  }
  ASSERT_EQ(rules.Rules().size(), 1U);
  SearchEngine search(std::move(m), rules);
  search.ExploreForTest(ga1);
  search.ExploreForTest(ga2);

  const Memo& out = search.GetMemo();
  const auto pushed_branch0 = [&](GroupId ga) -> GroupId {
    for (const auto& e : out.Get(ga).expressions) {
      if (e.operation == LogicalOperator::kAggregation &&
          e.children.size() == 1 && e.children[0] != gu) {
        const auto& ue = out.Get(e.children[0]).expressions;
        if (!ue.empty() && ue.front().operation == LogicalOperator::kUnionAll &&
            !ue.front().children.empty()) {
          return ue.front().children[0];
        }
      }
    }
    return kInvalidGroup;
  };
  const GroupId b1 = pushed_branch0(ga1);
  const GroupId b2 = pushed_branch0(ga2);

  ASSERT_NE(b1, kInvalidGroup);
  ASSERT_NE(b2, kInvalidGroup);
  EXPECT_NE(b1, b2);
  EXPECT_EQ(out.Get(b1).expressions.size(), 1U);
  EXPECT_EQ(out.Get(b2).expressions.size(), 1U);
}

TEST(CascadesTest, OrToUnionJoinAssocAndUnionDistinctRespectGroupCap) {
  const auto only_rules = [](std::initializer_list<std::string_view> names) {
    RuleSet rs;
    for (const auto& r : RuleSet::Default().Rules()) {
      for (std::string_view n : names) {
        if (r.Name() == n) {
          rs.Add(r);
        }
      }
    }
    return rs;
  };

  {
    Memo m;
    m.SetTableSchemas({{"t", Schema("t", {Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64)})}});
    const GroupId gt = m.Build({"t"});
    const GroupId gs = m.EnsureDerivedGroup({"t"}, "or_sel");
    const Expression pred = BinaryExpressionExp(
        EqExp("t.a", Value(int64_t{1})), BinaryOperation::kOr,
        EqExp("t.b", Value(int64_t{2})));
    ASSERT_TRUE(m.AddExpression(
        gs, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {gt},
                              .predicate = pred}));
    m.SetGroupCap(m.GroupCount());

    const RuleSet rs = only_rules({"or_to_union"});
    SearchEngine search(std::move(m), rs);
    EXPECT_NO_THROW(search.ExploreForTest(gs));
  }

  {
    Memo m;
    const GroupId root =
        m.Build({"a", "b", "c"},
                {ConjunctInfo{BinaryExpressionExp(ColumnValueExp("a.k"),
                                                  BinaryOperation::kEquals,
                                                  ColumnValueExp("b.k")),
                              {"a", "b"}},
                 ConjunctInfo{BinaryExpressionExp(ColumnValueExp("b.k"),
                                                  BinaryOperation::kEquals,
                                                  ColumnValueExp("c.k")),
                              {"b", "c"}}});
    m.SetGroupCap(m.GroupCount());

    const RuleSet rs = only_rules({"join_enumeration"});
    SearchEngine search(std::move(m), rs);
    EXPECT_NO_THROW(search.ExploreForTest(root));
  }

  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId g1 = m.EnsureGroup({"a"});
    const GroupId g2 = m.EnsureGroup({"b"});
    const GroupId gu = m.EnsureDerivedGroup({"a", "b"}, "u_dist");
    ASSERT_TRUE(m.AddExpression(
        gu, LogicalExpression{.operation = LogicalOperator::kUnion,
                              .children = {g1, g2}}));
    m.SetGroupCap(m.GroupCount());

    const RuleSet rs = only_rules({"union_to_union_all_plus_distinct"});
    SearchEngine search(std::move(m), rs);
    EXPECT_NO_THROW(search.ExploreForTest(gu));
  }
}

TEST(CascadesTest, StructuralHashAndEqualityCoverAllExpressionTagsAndValues) {
  auto wrap = [](Expression e) {
    return LogicalExpression{
        .operation = LogicalOperator::kProjection,
        .children = {0},
        .target_list = {NamedExpression("x", std::move(e))}};
  };
  auto expect_same = [&](const LogicalExpression& a,
                         const LogicalExpression& b) {
    EXPECT_TRUE(a.StructurallyEquals(b));
    EXPECT_TRUE(b.StructurallyEquals(a));
    EXPECT_EQ(a.StructuralHash(), b.StructuralHash());
  };
  auto expect_diff = [&](const LogicalExpression& a,
                         const LogicalExpression& b) {
    EXPECT_FALSE(a.StructurallyEquals(b));
    EXPECT_FALSE(b.StructurallyEquals(a));
    EXPECT_NE(a.StructuralHash(), b.StructuralHash());
  };

  auto sub1 = std::make_shared<SelectStatement>();
  sub1->SetSelectList(
      {NamedExpression("c", ConstantValueExp(Value(int64_t{1})))});
  auto sub2 = std::make_shared<SelectStatement>();
  sub2->SetSelectList(
      {NamedExpression("c", ConstantValueExp(Value(int64_t{2})))});
  const auto p0_a = std::make_shared<ParameterSlot>(0, Value(int64_t{10}));
  const auto p0_b = std::make_shared<ParameterSlot>(0, Value(int64_t{99}));
  const auto p1 = std::make_shared<ParameterSlot>(1, Value(int64_t{10}));
  const auto p0_str = std::make_shared<ParameterSlot>(0, Value("ten"));
  const auto p0_prep =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, nullptr);
  const Value v_str("{\"a\":1}");
  const Value v_json = v_str.WithJson();
  const Value v_bytes = Value::Bytes(std::string(4, '\0'));
  const Value v_vec = Value::VectorFromPayload(std::string(4, '\0'));
  const Value v_signed(int64_t{7});
  const Value v_unsigned = Value(int64_t{7}).WithUnsigned();
  const Value v_pos_zero(0.0);
  const Value v_neg_zero(-0.0);
  const Value v_nan1(std::numeric_limits<double>::quiet_NaN());
  const Value v_nan2(std::numeric_limits<double>::quiet_NaN());
  const Value v_nan_alt(std::bit_cast<double>(0x7ff8000000000001ULL));
  const Schema vs("v", {Column("c", ValueType::kInt64)});
  auto shared_rows = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
  const Plan dp1 = std::make_shared<ValuesPlan>(vs, shared_rows);
  const Plan dp2 = std::make_shared<ValuesPlan>(vs, shared_rows);

  const std::vector<std::pair<Expression, Expression>> tag_pairs{
      {ColumnValueExp("t.a"), ColumnValueExp("t.b")},
      {ConstantValueExp(Value(int64_t{1})),
       ConstantValueExp(Value(int64_t{2}))},
      {BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kAdd,
                           ConstantValueExp(Value(int64_t{1}))),
       BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kSubtract,
                           ConstantValueExp(Value(int64_t{1})))},
      {UnaryExpressionExp(ColumnValueExp("t.a"), UnaryOperation::kIsNull),
       UnaryExpressionExp(ColumnValueExp("t.a"), UnaryOperation::kIsNotNull)},
      {AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t.a"),
                              false),
       AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t.a"),
                              true)},
      {CaseExpressionExp({{EqExp("t.a", Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{10}))}},
                         ConstantValueExp(Value(int64_t{0}))),
       CaseExpressionExp({{EqExp("t.a", Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{20}))}},
                         ConstantValueExp(Value(int64_t{0})))},
      {InExpressionExp(ColumnValueExp("t.a"),
                       {ConstantValueExp(Value(int64_t{1}))}),
       InExpressionExp(ColumnValueExp("t.a"),
                       {ConstantValueExp(Value(int64_t{2}))})},
      {FunctionCallExp("ABS", {ColumnValueExp("t.a")}),
       FunctionCallExp("SIGN", {ColumnValueExp("t.a")})},
      {QueryExpressionExp(sub1, nullptr, true, false),
       QueryExpressionExp(sub2, nullptr, true, false)},
      {IntervalExpressionExp(1, "day"), IntervalExpressionExp(2, "day")},
      {ArrayExpressionExp({ConstantValueExp(Value(int64_t{1}))}, "INT64"),
       ArrayExpressionExp({ConstantValueExp(Value(int64_t{1}))}, "UINT64")},
      {CastExpressionExp(ColumnValueExp("t.a"), "STRING", false),
       CastExpressionExp(ColumnValueExp("t.a"), "STRING", true)},
      {PrefixWindowCall("ROW_NUMBER", {}, {ColumnValueExp("t.a")}),
       PrefixWindowCall("RANK", {}, {ColumnValueExp("t.a")})},
      {std::make_shared<LambdaExpression>(std::vector<std::string>{"e"},
                                          ColumnValueExp("e")),
       std::make_shared<LambdaExpression>(std::vector<std::string>{"f"},
                                          ColumnValueExp("e"))},
  };

  for (const auto& [a, b] : tag_pairs) {
    expect_same(wrap(a), wrap(a));
    expect_diff(wrap(a), wrap(b));
  }
  expect_same(wrap(IntervalExpressionExp(3, "hour")),
              wrap(IntervalExpressionExp(3, "HOUR")));
  expect_same(wrap(std::make_shared<LambdaExpression>(
                  std::vector<std::string>{"e"}, ColumnValueExp("e"))),
              wrap(std::make_shared<LambdaExpression>(
                  std::vector<std::string>{"e"}, ColumnValueExp("e"))));
  EXPECT_NE(wrap(IntervalExpressionExp(1, "day")).Fingerprint(),
            wrap(IntervalExpressionExp(2, "day")).Fingerprint());
  EXPECT_NE(wrap(std::make_shared<LambdaExpression>(
                     std::vector<std::string>{"e"}, ColumnValueExp("e")))
                .Fingerprint(),
            wrap(std::make_shared<LambdaExpression>(
                     std::vector<std::string>{"f"}, ColumnValueExp("e")))
                .Fingerprint());
  expect_same(wrap(p0_a), wrap(p0_b));
  expect_diff(wrap(p0_a), wrap(p1));
  expect_diff(wrap(p0_a), wrap(p0_str));
  expect_diff(wrap(p0_a), wrap(p0_prep));
  expect_diff(wrap(p0_a), wrap(ConstantValueExp(Value(int64_t{10}))));
  expect_diff(wrap(ConstantValueExp(v_str)), wrap(ConstantValueExp(v_json)));
  expect_diff(wrap(ConstantValueExp(v_bytes)), wrap(ConstantValueExp(v_vec)));
  EXPECT_NE(wrap(ConstantValueExp(v_bytes)).Fingerprint(),
            wrap(ConstantValueExp(v_vec)).Fingerprint());
  expect_diff(wrap(ConstantValueExp(v_signed)),
              wrap(ConstantValueExp(v_unsigned)));
  expect_diff(wrap(ConstantValueExp(v_pos_zero)),
              wrap(ConstantValueExp(v_neg_zero)));
  expect_same(wrap(ConstantValueExp(v_nan1)), wrap(ConstantValueExp(v_nan2)));
  expect_diff(wrap(ConstantValueExp(v_nan1)),
              wrap(ConstantValueExp(v_nan_alt)));

  const LogicalExpression d_a{.operation = LogicalOperator::kDerivedPlan,
                              .table = "d",
                              .derived_plan = dp1};
  const LogicalExpression d_same{.operation = LogicalOperator::kDerivedPlan,
                                 .table = "d",
                                 .derived_plan = dp1};
  const LogicalExpression d_other{.operation = LogicalOperator::kDerivedPlan,
                                  .table = "d",
                                  .derived_plan = dp2};
  expect_same(d_a, d_same);
  expect_diff(d_a, d_other);

  const LogicalExpression val_shared{.operation = LogicalOperator::kValues,
                                     .shared_values = shared_rows,
                                     .output_schema = vs};
  const LogicalExpression val_owned{.operation = LogicalOperator::kValues,
                                    .values = *shared_rows,
                                    .output_schema = vs};
  const LogicalExpression val_diff{.operation = LogicalOperator::kValues,
                                   .values = {Row({Value(int64_t{9})})},
                                   .output_schema = vs};
  expect_same(val_shared, val_owned);
  expect_diff(val_shared, val_diff);

  LogicalExpression masked = wrap(ColumnValueExp("t.a"));
  masked.applied_rules_mask = {0x1234ULL, 0x5678ULL};
  expect_same(wrap(ColumnValueExp("t.a")), masked);
}

TEST(CascadesTest, ActiveCongruenceClosureMergesCrossTagAndRespectsGuards) {
  Memo m;
  (void)m.Build({"a", "b"});
  const GroupId ga = m.EnsureGroup({"a"});
  const GroupId s1 = m.EnsureDerivedGroup({"a"}, "sel_tag_1");
  const GroupId s2 = m.EnsureDerivedGroup({"a"}, "sel_tag_2");
  const GroupId p1 = m.EnsureDerivedGroup({"a"}, "par_tag_1");
  const GroupId p2 = m.EnsureDerivedGroup({"a"}, "par_tag_2");

  ASSERT_TRUE(m.AddExpression(
      s1, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {ga},
                            .predicate = EqExp("a.x", Value(int64_t{1}))}));
  (void)m.DrainTouchedGroups();
  const size_t rev_before_alias = m.Revision();
  ASSERT_TRUE(m.AddExpression(
      s2, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {ga},
                            .predicate = EqExp("a.x", Value(int64_t{1}))}));
  EXPECT_EQ(m.FindGroup(s2), m.FindGroup(s1));
  EXPECT_EQ(m.Revision(), rev_before_alias);
  EXPECT_TRUE(m.DrainTouchedGroups().empty());

  const GroupId c1 = m.EnsureDerivedGroup({"a"}, "casc_1");
  const GroupId c2 = m.EnsureDerivedGroup({"a"}, "casc_2");
  ASSERT_TRUE(m.AddExpression(
      c1, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {ga},
                            .predicate = EqExp("a.x", Value(int64_t{2}))}));
  ASSERT_TRUE(m.AddExpression(
      c2, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {ga},
                            .predicate = EqExp("a.x", Value(int64_t{3}))}));
  ASSERT_TRUE(m.AddExpression(
      p1, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {c1},
                            .predicate = EqExp("a.y", Value(int64_t{9}))}));
  ASSERT_TRUE(m.AddExpression(
      p2, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {c2},
                            .predicate = EqExp("a.y", Value(int64_t{9}))}));
  ASSERT_NE(m.FindGroup(p1), m.FindGroup(p2));
  ASSERT_TRUE(m.AddExpression(
      c2, LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {ga},
                            .predicate = EqExp("a.x", Value(int64_t{2}))}));
  EXPECT_EQ(m.FindGroup(c1), m.FindGroup(c2));
  EXPECT_EQ(m.FindGroup(p1), m.FindGroup(p2));

  // Untagged group survives even when created after a tagged congruent group,
  // and join_enumerated_ propagates from the dropped group.
  Memo m_surv;
  ASSERT_TRUE(m_surv.RegisterAuxRelation("a"));
  ASSERT_TRUE(m_surv.RegisterAuxRelation("b"));
  const GroupId sa = m_surv.EnsureGroup({"a"});
  const GroupId sb = m_surv.EnsureGroup({"b"});
  const GroupId tagged_j = m_surv.EnsureDerivedGroup({"a", "b"}, "early_join");
  ASSERT_TRUE(m_surv.AddExpression(tagged_j, m_surv.NewJoin(sa, sb)));
  ASSERT_TRUE(m_surv.ClaimJoinEnumeration(tagged_j));
  const GroupId base_j = m_surv.EnsureJoinGroup(sa, sb);
  EXPECT_EQ(m_surv.FindGroup(tagged_j), base_j);
  EXPECT_TRUE(m_surv.Get(base_j).tag.empty());
  EXPECT_TRUE(m_surv.Get(base_j).HasBaseCardinality());
  EXPECT_TRUE(m_surv.JoinEnumerationClaimed(base_j));

  // Non-merge guards: volatile RAND(), subquery, kSample, sample_barrier,
  // branch_local, kScan, kDerivedPlan, and differing Group::filter.
  auto expect_distinct = [&](std::string_view pfx, LogicalExpression e,
                             bool branch_local = false,
                             bool sample_barrier = false) {
    const GroupId g1 = m.EnsureDerivedGroup({"a"}, std::string(pfx) + "_1");
    const GroupId g2 = m.EnsureDerivedGroup({"a"}, std::string(pfx) + "_2");
    m.Get(g1).branch_local = branch_local;
    m.Get(g2).branch_local = branch_local;
    m.Get(g1).sample_barrier = sample_barrier;
    m.Get(g2).sample_barrier = sample_barrier;
    ASSERT_TRUE(m.AddExpression(g1, e));
    ASSERT_TRUE(m.AddExpression(g2, std::move(e)));
    EXPECT_NE(m.FindGroup(g1), m.FindGroup(g2)) << pfx;
  };
  expect_distinct("volatile",
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = BinaryExpressionExp(
                                        FunctionCallExp("RAND", {}),
                                        BinaryOperation::kLessThan,
                                        ConstantValueExp(Value(0.5)))});
  auto sub = std::make_shared<SelectStatement>();
  sub->SetSelectList(
      {NamedExpression("c", ConstantValueExp(Value(int64_t{1})))});
  expect_distinct("subquery",
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = QueryExpressionExp(
                                        sub, nullptr, true, false)});
  expect_distinct(
      "sample",
      LogicalExpression{.operation = LogicalOperator::kSample,
                        .children = {ga},
                        .sample_size = ConstantValueExp(Value(int64_t{10}))});
  expect_distinct(
      "branch_local",
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {ga},
                        .predicate = EqExp("a.x", Value(int64_t{50}))},
      /*branch_local=*/true);
  expect_distinct(
      "sample_barrier",
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {ga},
                        .predicate = EqExp("a.x", Value(int64_t{51}))},
      /*branch_local=*/false, /*sample_barrier=*/true);
  expect_distinct("scan", LogicalExpression{.operation = LogicalOperator::kScan,
                                            .table = "a"});
  const Plan dp = std::make_shared<ValuesPlan>(
      Schema("a", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
  expect_distinct("derived",
                  LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                    .table = "a",
                                    .derived_plan = dp});

  // MergeScanFilter re-keys congruence entries.
  const GroupId f1 = m.EnsureDerivedGroup({"a"}, "flt_1");
  const GroupId f2 = m.EnsureDerivedGroup({"a"}, "flt_2");
  const GroupId f3 = m.EnsureDerivedGroup({"a"}, "flt_3");
  const LogicalExpression sel77{.operation = LogicalOperator::kSelection,
                                .children = {ga},
                                .predicate = EqExp("a.x", Value(int64_t{77}))};
  ASSERT_TRUE(m.AddExpression(f1, sel77));
  ASSERT_TRUE(m.MergeScanFilter(f1, EqExp("a.k", Value(int64_t{1}))));
  ASSERT_TRUE(m.AddExpression(f2, sel77));
  EXPECT_NE(m.FindGroup(f1), m.FindGroup(f2));
  ASSERT_TRUE(m.MergeScanFilter(f3, EqExp("a.k", Value(int64_t{1}))));
  ASSERT_TRUE(m.AddExpression(f3, sel77));
  EXPECT_EQ(m.FindGroup(f1), m.FindGroup(f3));

  // MergeGroups only inherits preserves_base_cardinality when that side's
  // filter equals the merged filter.
  const GroupId pk_filt = m.EnsureDerivedGroup({"a"}, "pres_keep_filt");
  const GroupId pd_unfilt = m.EnsureDerivedGroup({"a"}, "pres_drop_unfilt");
  ASSERT_TRUE(m.MergeScanFilter(pk_filt, EqExp("a.k", Value(int64_t{9}))));
  m.Get(pk_filt).preserves_base_cardinality = false;
  m.Get(pd_unfilt).preserves_base_cardinality = true;
  const GroupId pm1 = m.MergeGroups(pk_filt, pd_unfilt);
  EXPECT_EQ(pm1, pk_filt);
  EXPECT_FALSE(m.Get(pm1).preserves_base_cardinality);
  EXPECT_FALSE(m.Get(pm1).HasBaseCardinality());

  const GroupId pk_same = m.EnsureDerivedGroup({"a"}, "pres_keep_same");
  const GroupId pd_same = m.EnsureDerivedGroup({"a"}, "pres_drop_same");
  m.Get(pk_same).preserves_base_cardinality = false;
  m.Get(pd_same).preserves_base_cardinality = true;
  const GroupId pm2 = m.MergeGroups(pk_same, pd_same);
  EXPECT_EQ(pm2, pk_same);
  EXPECT_TRUE(m.Get(pm2).preserves_base_cardinality);
  EXPECT_TRUE(m.Get(pm2).HasBaseCardinality());

  const GroupId pk_f1 = m.EnsureDerivedGroup({"a"}, "pres_keep_f1");
  const GroupId pd_f2 = m.EnsureDerivedGroup({"a"}, "pres_drop_f2");
  ASSERT_TRUE(m.MergeScanFilter(pk_f1, EqExp("a.k", Value(int64_t{11}))));
  ASSERT_TRUE(m.MergeScanFilter(pd_f2, EqExp("a.k", Value(int64_t{11}))));
  m.Get(pk_f1).preserves_base_cardinality = false;
  m.Get(pd_f2).preserves_base_cardinality = true;
  const GroupId pm3 = m.MergeGroups(pk_f1, pd_f2);
  EXPECT_EQ(pm3, pk_f1);
  EXPECT_TRUE(m.Get(pm3).preserves_base_cardinality);

  // ExploreGroup handles a rule merging the active group away mid-Apply.
  Memo m_exp;
  (void)m_exp.Build({"a", "b"});
  const GroupId ea = m_exp.EnsureGroup({"a"});
  const GroupId e_target = m_exp.EnsureDerivedGroup({"a"}, "exp_target");
  const GroupId e_src = m_exp.EnsureDerivedGroup({"a"}, "exp_src");
  const LogicalExpression shared_sel{
      .operation = LogicalOperator::kSelection,
      .children = {ea},
      .predicate = EqExp("a.x", Value(int64_t{100}))};
  ASSERT_TRUE(m_exp.AddExpression(e_target, shared_sel));
  ASSERT_TRUE(m_exp.AddExpression(
      e_src,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {ea},
                        .predicate = EqExp("a.x", Value(int64_t{101}))}));
  RuleSet rs;
  rs.Add(Rule(
      "merge_into_target",
      Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
      [&](const Bindings&, Memo& mm, GroupId g, const LogicalExpression&) {
        if (mm.FindGroup(g) == mm.FindGroup(e_src)) {
          (void)mm.AddExpression(g, shared_sel);
        }
      },
      LogicalOperator::kSelection));
  SearchEngine se(std::move(m_exp), rs);
  EXPECT_NO_THROW(se.ExploreForTest(e_src));
  EXPECT_EQ(se.GetMemo().FindGroup(e_src), se.GetMemo().FindGroup(e_target));
  EXPECT_EQ(se.RuleFailureCount(), 0U);

  // ExploreGroup RS-B2 must not suppress join_associativity_right on an
  // unrelated kJoin absorbed into the surviving group via congruence merge.
  Memo m_rsb2;
  const GroupId r_abc = m_rsb2.Build({"a", "b", "c"});
  const GroupId r_a = m_rsb2.EnsureGroup({"a"});
  const GroupId r_b = m_rsb2.EnsureGroup({"b"});
  const GroupId r_c = m_rsb2.EnsureGroup({"c"});
  const GroupId r_ac = m_rsb2.EnsureJoinGroup(r_a, r_c);
  const GroupId r_bc = m_rsb2.EnsureJoinGroup(r_b, r_c);
  const GroupId r_other =
      m_rsb2.EnsureDerivedGroup({"a", "b", "c"}, "rsb2_other");
  const LogicalExpression bridge_join{
      .operation = LogicalOperator::kJoin,
      .children = {r_a, r_bc},
      .predicate =
          BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                              ColumnValueExp("b.x"))};
  const LogicalExpression absorbed_join{
      .operation = LogicalOperator::kJoin,
      .children = {r_ac, r_b},
      .predicate =
          BinaryExpressionExp(ColumnValueExp("a.y"), BinaryOperation::kEquals,
                              ColumnValueExp("b.y"))};
  ASSERT_TRUE(m_rsb2.AddExpression(r_other, bridge_join));
  ASSERT_TRUE(m_rsb2.AddExpression(r_other, absorbed_join));
  bool triggered_merge = false;
  bool saw_absorbed_in_assoc_r = false;
  RuleSet rs_b2;
  rs_b2.Add(Rule(
      "join_commutativity",
      Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
      [&](const Bindings&, Memo& mm, GroupId g, const LogicalExpression&) {
        if (!triggered_merge && g == r_abc) {
          triggered_merge = true;
          (void)mm.AddExpression(g, bridge_join);
        }
      },
      LogicalOperator::kJoin));
  rs_b2.Add(Rule(
      "observe_absorbed_join",
      Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
      [&](const Bindings&, Memo&, GroupId g, const LogicalExpression& expr) {
        if (g == r_abc && expr.StructurallyEquals(absorbed_join)) {
          saw_absorbed_in_assoc_r = true;
        }
      },
      LogicalOperator::kJoin));
  SearchEngine se_b2(std::move(m_rsb2), rs_b2);
  se_b2.ExploreForTest(r_abc);
  EXPECT_TRUE(triggered_merge);
  EXPECT_EQ(se_b2.GetMemo().FindGroup(r_other), r_abc);
  EXPECT_GT(se_b2.GetMemo().Get(r_abc).merge_epoch, 0U);
  EXPECT_TRUE(saw_absorbed_in_assoc_r);
}

TEST(CascadesTest, SearchEngineOptimizeStopsMidExploreOnTxnCancel) {
  const std::string db_name = "cascades_cancel_" + RandomString(12);
  auto db = Database::Create(db_name).MoveValue();
  TransactionContext ctx = db->BeginContext();
  Memo m;
  const GroupId root = m.Build({"a", "b", "c"});
  size_t scan_visits = 0;
  RuleSet rs;
  rs.Add(Rule(
      "cancel_on_first_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](const Bindings&, Memo&, GroupId, const LogicalExpression&) {
        ++scan_visits;
        ctx.txn_.Cancel();
      },
      LogicalOperator::kScan));
  RuleContext rctx;
  rctx.transaction = &ctx;
  SearchEngine se(std::move(m), rs);

  const auto res = se.Optimize(root, PhysicalProperties{},
                               DefaultImplementationRules(), rctx);

  EXPECT_FALSE(res.has_value());
  EXPECT_TRUE(se.ExploreLimitReached());
  EXPECT_TRUE(se.OptimizeLimitReached());
  EXPECT_EQ(scan_visits, 1U);
  (void)ctx.Abort();
}

TEST(CascadesTest, LogicalPropertiesSection32GapsAndSharedTreeDerivation) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sa(
      "a",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
       Column("z", ValueType::kInt64), Column("w", ValueType::kInt64),
       Column("d", ValueType::kDouble), ci_col,
       Column("u", ValueType::kInt64, Constraint(Constraint::kUnique)),
       Column("ua", ValueType::kInt64), Column("ub", ValueType::kInt64)});
  const Schema sb(
      "b",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("y", ValueType::kInt64),
       Column("u", ValueType::kInt64, Constraint(Constraint::kUnique))});
  const Schema sd("d", {Column("k", ValueType::kDouble,
                               Constraint(Constraint::kPrimaryKey)),
                        Column("v", ValueType::kInt64)});
  Column ci_pk("k", ValueType::kVarChar, Constraint(Constraint::kPrimaryKey));
  ci_pk.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sci("ci_t", {ci_pk, Column("v", ValueType::kInt64)});

  Memo m;
  m.SetTableSchemas({{"a", sa}, {"b", sb}, {"d", sd}, {"ci_t", sci}});
  m.SetTableUniqueKeys({{"a", {{"ua", "ub"}, {"missing_col"}}}});
  (void)m.Build({"a", "b", "d", "ci_t"});
  const GroupId ga = m.EnsureGroup({"a"});
  const GroupId gb = m.EnsureGroup({"b"});
  const GroupId gd = m.EnsureGroup({"d"});
  const GroupId gci = m.EnsureGroup({"ci_t"});

  // (e) kScan PK FD splits binary and und:ci dependents; skips DOUBLE/und:ci
  // PK.
  const auto& ap = m.Get(ga).logical_properties;
  EXPECT_TRUE(ap.Determines({"a.id"}, {"a.x", "a.ci"}));
  bool found_bin_only_fd = false;
  for (const auto& fd : ap.functional_dependencies) {
    if (fd.determinant == std::unordered_set<std::string>{"a.id"} &&
        fd.dependent.contains("a.x")) {
      found_bin_only_fd = !fd.dependent.contains("a.ci");
    }
  }
  EXPECT_TRUE(found_bin_only_fd);
  EXPECT_TRUE(m.Get(gd).logical_properties.functional_dependencies.empty());
  EXPECT_TRUE(m.Get(gci).logical_properties.functional_dependencies.empty());

  // (g) Missing column in table_unique_keys_ fails closed to nullable.
  EXPECT_FALSE(ap.IsUniqueOn({"a.missing_col"}, /*null_rejecting=*/false));
  EXPECT_TRUE(ap.IsUniqueOn({"a.missing_col"}, /*null_rejecting=*/true));

  // (a) ExpressionRejectsNullsWhere in apply_filter.
  const GroupId gsel = m.EnsureDerivedGroup({"a"}, "nn_sel");
  const Expression pred_nn = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("a.x"),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{5}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(EqExp("a.y", Value(int64_t{1})),
                              BinaryOperation::kOr,
                              EqExp("a.y", Value(int64_t{2})))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(EqExp("a.z", Value(int64_t{1})), BinaryOperation::kOr,
                          EqExp("a.w", Value(int64_t{2}))));
  ASSERT_TRUE(m.AddExpression(
      gsel, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {ga},
                              .predicate = pred_nn}));
  EXPECT_TRUE(m.Get(gsel).logical_properties.IsNotNull("a.x"));
  EXPECT_TRUE(m.Get(gsel).logical_properties.IsNotNull("a.y"));
  EXPECT_FALSE(m.Get(gsel).logical_properties.IsNotNull("a.z"));
  EXPECT_FALSE(m.Get(gsel).logical_properties.IsNotNull("a.w"));

  const GroupId gbare1 = m.EnsureDerivedGroup({"a"}, "bare_1");
  ASSERT_TRUE(m.AddExpression(
      gbare1,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {ga},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})))}));
  EXPECT_TRUE(m.Get(gbare1).logical_properties.IsNotNull("a.x"));

  const GroupId gab = m.EnsureGroup({"a", "b"});
  const GroupId gbare2 = m.EnsureDerivedGroup({"a", "b"}, "bare_2");
  ASSERT_TRUE(m.AddExpression(
      gbare2,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {gab},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("y"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})))}));
  EXPECT_FALSE(m.Get(gbare2).logical_properties.IsNotNull("y"));
  EXPECT_FALSE(m.Get(gbare2).logical_properties.IsNotNull("a.y"));

  // (c) & (d) ck ⊆ constants -> max_1_row; composite & nullable UNIQUE.
  const GroupId gpk = m.EnsureDerivedGroup({"a"}, "pk_eq");
  ASSERT_TRUE(m.AddExpression(
      gpk, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {ga},
                             .predicate = EqExp("a.id", Value(int64_t{42}))}));
  EXPECT_TRUE(m.Get(gpk).logical_properties.max_1_row);

  const GroupId gu_eq = m.EnsureDerivedGroup({"a"}, "u_eq");
  ASSERT_TRUE(m.AddExpression(
      gu_eq, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {ga},
                               .predicate = EqExp("a.u", Value(int64_t{7}))}));
  EXPECT_TRUE(m.Get(gu_eq).logical_properties.max_1_row);

  const GroupId gu_null = m.EnsureDerivedGroup({"a"}, "u_null");
  ASSERT_TRUE(m.AddExpression(
      gu_null,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {ga},
                        .predicate = UnaryExpressionExp(
                            ColumnValueExp("a.u"), UnaryOperation::kIsNull)}));
  EXPECT_FALSE(m.Get(gu_null).logical_properties.max_1_row);
  EXPECT_FALSE(m.Get(gu_null).logical_properties.IsUniqueOn({"a.u"}, false));

  const GroupId gua = m.EnsureDerivedGroup({"a"}, "ua_eq");
  ASSERT_TRUE(m.AddExpression(
      gua, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {ga},
                             .predicate = EqExp("a.ua", Value(int64_t{1}))}));
  EXPECT_FALSE(m.Get(gua).logical_properties.max_1_row);
  EXPECT_TRUE(m.Get(gua).logical_properties.IsUniqueOn({"a.ub"}, true));
  EXPECT_FALSE(m.Get(gua).logical_properties.IsUniqueOn({"a.ub"}, false));

  const GroupId guab_nn = m.EnsureDerivedGroup({"a"}, "ua_eq_ub_nn");
  ASSERT_TRUE(m.AddExpression(
      guab_nn, LogicalExpression{
                   .operation = LogicalOperator::kSelection,
                   .children = {gua},
                   .predicate = UnaryExpressionExp(
                       ColumnValueExp("a.ub"), UnaryOperation::kIsNotNull)}));
  EXPECT_TRUE(m.Get(guab_nn).logical_properties.IsUniqueOn({"a.ub"}, false));

  // (b) & (f) Inner join apply_filter + max_1_row via unique RHS; semi vs anti.
  const GroupId gj = m.EnsureDerivedGroup({"a", "b"}, "inner_j");
  ASSERT_TRUE(m.AddExpression(
      gj, LogicalExpression{
              .operation = LogicalOperator::kJoin,
              .children = {gpk, gb},
              .predicate = BinaryExpressionExp(
                  BinaryExpressionExp(ColumnValueExp("a.x"),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp("b.u")),
                  BinaryOperation::kAnd,
                  BinaryExpressionExp(ColumnValueExp("a.w"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{0}))))}));
  EXPECT_TRUE(m.Get(gj).logical_properties.IsNotNull("a.x"));
  EXPECT_TRUE(m.Get(gj).logical_properties.IsNotNull("b.u"));
  EXPECT_TRUE(m.Get(gj).logical_properties.IsNotNull("a.w"));
  EXPECT_TRUE(m.Get(gj).logical_properties.max_1_row);

  const GroupId gsemi = m.EnsureDerivedGroup({"a"}, "semi_j");
  const Expression semi_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                          ColumnValueExp("b.y")),
      BinaryOperation::kAnd, EqExp("a.z", Value(int64_t{7})));
  ASSERT_TRUE(m.AddExpression(
      gsemi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                               .children = {ga, gb},
                               .predicate = semi_pred}));
  EXPECT_TRUE(m.Get(gsemi).logical_properties.IsNotNull("a.x"));
  EXPECT_TRUE(m.Get(gsemi).logical_properties.IsConstant("a.z"));
  EXPECT_FALSE(m.Get(gsemi).logical_properties.IsNotNull("b.y"));
  EXPECT_FALSE(m.Get(gsemi).logical_properties.AreEqual("a.x", "b.y"));

  const GroupId gb_empty = m.EnsureDerivedGroup({"b"}, "b_empty");
  ASSERT_TRUE(m.AddExpression(
      gb_empty, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                  .children = {gb}}));
  const GroupId gsemi_e = m.EnsureDerivedGroup({"a"}, "semi_empty");
  ASSERT_TRUE(m.AddExpression(
      gsemi_e, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                 .children = {ga, gb_empty},
                                 .predicate = semi_pred}));
  EXPECT_TRUE(m.Get(gsemi_e).logical_properties.is_empty);

  const GroupId ganti_e = m.EnsureDerivedGroup({"a"}, "anti_empty");
  ASSERT_TRUE(m.AddExpression(
      ganti_e, LogicalExpression{.operation = LogicalOperator::kAntiJoin,
                                 .children = {ga, gb_empty},
                                 .predicate = semi_pred}));
  EXPECT_FALSE(m.Get(ganti_e).logical_properties.is_empty);
  EXPECT_FALSE(m.Get(ganti_e).logical_properties.IsNotNull("a.x"));
  EXPECT_FALSE(m.Get(ganti_e).logical_properties.IsConstant("a.z"));

  // (e) kProjection pure scalar FD (rejects volatile, DOUBLE, und:ci).
  const GroupId gproj = m.EnsureDerivedGroup({"a"}, "proj_fd");
  ASSERT_TRUE(m.AddExpression(
      gproj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {ga},
          .target_list = {
              NamedExpression("x", ColumnValueExp("a.x")),
              NamedExpression("d", ColumnValueExp("a.d")),
              NamedExpression("ci", ColumnValueExp("a.ci")),
              NamedExpression("xp1",
                              BinaryExpressionExp(
                                  ColumnValueExp("a.x"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))),
              NamedExpression(
                  "dp1", BinaryExpressionExp(ColumnValueExp("a.d"),
                                             BinaryOperation::kAdd,
                                             ConstantValueExp(Value(1.0)))),
              NamedExpression(
                  "cil", FunctionCallExp("LENGTH", {ColumnValueExp("a.ci")})),
              NamedExpression("xr",
                              BinaryExpressionExp(ColumnValueExp("a.x"),
                                                  BinaryOperation::kAdd,
                                                  FunctionCallExp("RAND", {}))),
          }}));
  const auto& pp = m.Get(gproj).logical_properties;
  EXPECT_TRUE(pp.Determines({"x"}, {"xp1"}));
  EXPECT_FALSE(pp.Determines({"d"}, {"dp1"}));
  EXPECT_FALSE(pp.Determines({"ci"}, {"cil"}));
  EXPECT_FALSE(pp.Determines({"x"}, {"xr"}));

  // Computed-column FDs must not shadow base columns (incl. case variants,
  // alongside qualified base columns, aliased determinants, or sibling Memo
  // tables) or duplicate bare aliases differing only in ASCII case.
  const auto cid_ax = m.ResolveColumnId(ColumnName("a", "x"));
  const auto cid_aw = m.ResolveColumnId(ColumnName("a", "w"));
  const auto cid_dv = m.ResolveColumnId(ColumnName("d", "v"));
  ASSERT_TRUE(cid_ax.has_value());
  ASSERT_TRUE(cid_aw.has_value());
  ASSERT_TRUE(cid_dv.has_value());
  const auto has_id_fd = [](const LogicalProperties& lp,
                            plan_ir::ColumnId det_id,
                            plan_ir::ColumnId dep_id) {
    return std::ranges::any_of(lp.functional_dependencies, [&](const auto& fd) {
      return std::ranges::find(fd.determinant_ids, det_id) !=
                 fd.determinant_ids.end() &&
             std::ranges::find(fd.dependent_ids, dep_id) !=
                 fd.dependent_ids.end();
    });
  };
  const Expression ax_plus_1 =
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1})));
  const auto make_proj = [&](std::string_view tag,
                             std::vector<NamedExpression> tl) {
    const GroupId gp = m.EnsureDerivedGroup({"a"}, tag);
    EXPECT_TRUE(m.AddExpression(
        gp, LogicalExpression{.operation = LogicalOperator::kProjection,
                              .children = {ga},
                              .target_list = std::move(tl)}));
    return gp;
  };
  const GroupId gp_sh1 =
      make_proj("proj_sh1", {NamedExpression("x", ColumnValueExp("a.x")),
                             NamedExpression("w", ax_plus_1),
                             NamedExpression("orig_w", ColumnValueExp("a.w"))});
  const GroupId gp_sh2 =
      make_proj("proj_sh2", {NamedExpression("", ColumnValueExp("a.x")),
                             NamedExpression("", ColumnValueExp("a.w")),
                             NamedExpression("w", ax_plus_1)});
  const GroupId gp_sh3 =
      make_proj("proj_sh3", {NamedExpression("x", ColumnValueExp("a.x")),
                             NamedExpression("W", ax_plus_1)});
  for (const GroupId gp : {gp_sh1, gp_sh2, gp_sh3}) {
    const auto& sp = m.Get(gp).logical_properties;
    EXPECT_FALSE(sp.Determines({"a.x"}, {"a.w"}));
    EXPECT_FALSE(sp.Determines({"x"}, {"w"}));
    EXPECT_FALSE(sp.Determines({"x"}, {"W"}));
    EXPECT_FALSE(has_id_fd(sp, *cid_ax, *cid_aw));
  }
  const GroupId gp_sh_det =
      make_proj("proj_sh_det", {NamedExpression("w", ColumnValueExp("a.x")),
                                NamedExpression("xp1", ax_plus_1)});
  EXPECT_FALSE(m.Get(gp_sh_det).logical_properties.Determines({"w"}, {"xp1"}));
  EXPECT_TRUE(
      m.Get(gp_sh_det).logical_properties.functional_dependencies.empty());

  const GroupId gp_sh_other =
      make_proj("proj_sh_other", {NamedExpression("x", ColumnValueExp("a.x")),
                                  NamedExpression("v", ax_plus_1)});
  const GroupId gp_sh_join = m.EnsureDerivedGroup({"a", "d"}, "proj_sh_join");
  ASSERT_TRUE(m.AddExpression(
      gp_sh_join, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {gp_sh_other, gd}}));
  EXPECT_FALSE(
      has_id_fd(m.Get(gp_sh_join).logical_properties, *cid_ax, *cid_dv));

  const GroupId gp_dup = make_proj(
      "proj_dup_case",
      {NamedExpression("x", ColumnValueExp("a.x")),
       NamedExpression("dup_alias", ax_plus_1),
       NamedExpression(
           "DUP_ALIAS",
           BinaryExpressionExp(ColumnValueExp("a.y"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(int64_t{1}))))});
  EXPECT_FALSE(
      m.Get(gp_dup).logical_properties.Determines({"x"}, {"dup_alias"}));
  EXPECT_FALSE(
      m.Get(gp_dup).logical_properties.Determines({"x"}, {"DUP_ALIAS"}));

  // Shared ComputeLogicalTreeProperties matches Memo derivation and fails
  // closed on a null child.
  auto tree_res = normalize::ExportLogicalTreeFromMemo(m, gsemi);
  ASSERT_TRUE(tree_res.HasValue());
  const auto tree_props =
      normalize::ComputeLogicalTreeProperties(*tree_res.Value().root, m);
  ASSERT_TRUE(tree_props.contains(tree_res.Value().root.get()));
  EXPECT_EQ(tree_props.at(tree_res.Value().root.get()),
            m.Get(gsemi).logical_properties);

  normalize::LogicalNode bad;
  bad.expr.operation = LogicalOperator::kSelection;
  bad.kids.push_back(nullptr);
  EXPECT_TRUE(normalize::ComputeLogicalTreeProperties(bad, m).empty());
}

TEST(CascadesTest, MixedJoinCdcEnumerationMultiCutAndGuards) {
  auto eq_cols = [](std::string_view l, std::string_view r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };

  // 1. True-TES 4-table mixed join: ((a ⋈ b) ⟕ c) ⋈_{c.y IS NULL OR c.y=d.y} d
  //    reorders to a ⋈ ((b ⟕ c) ⋈ d) without poisoning untagged base groups.
  {
    const Schema sa("a", {Column("k", ValueType::kInt64)});
    const Schema sb("b", {Column("k", ValueType::kInt64)});
    const Schema sc(
        "c", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
    const Schema sd("d", {Column("y", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}, {"d", sd}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c", "d"}, {}).HasValue());
    m.SetRelationRows(
        {{"a", 10000.0}, {"b", 200.0}, {"c", 100.0}, {"d", 50.0}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gd = m.EnsureGroup({"d"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "jt_ab");
    ASSERT_TRUE(m.AddExpression(gab, m.NewJoin(ga, gb, eq_cols("a.k", "b.k"))));
    const GroupId gabc = m.EnsureDerivedGroup({"a", "b", "c"}, "jt_abc");
    ASSERT_TRUE(m.AddExpression(
        gabc, Memo::NewOuterJoin(gab, gc, eq_cols("b.k", "c.k"), 0)));
    const Expression non_nr = BinaryExpressionExp(
        UnaryExpressionExp(ColumnValueExp("c.y"), UnaryOperation::kIsNull),
        BinaryOperation::kOr, eq_cols("c.y", "d.y"));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c", "d"}, "jt_root");
    ASSERT_TRUE(m.AddExpression(root, m.NewJoin(gabc, gd, non_nr)));

    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(root);

    const Memo& em = se.GetMemo();
    EXPECT_TRUE(em.JoinEnumerationClaimed(root));
    bool found_a_outside_bcd = false;
    for (const LogicalExpression& ex : em.Get(root).expressions) {
      if (ex.operation != LogicalOperator::kJoin || ex.children.size() != 2) {
        continue;
      }
      const auto& lr = em.Get(ex.children[0]).relations;
      const auto& rr = em.Get(ex.children[1]).relations;
      if ((lr == std::vector<std::string>{"a"} &&
           rr == std::vector<std::string>{"b", "c", "d"}) ||
          (rr == std::vector<std::string>{"a"} &&
           lr == std::vector<std::string>{"b", "c", "d"})) {
        found_a_outside_bcd = true;
      }
    }
    EXPECT_TRUE(found_a_outside_bcd);
    for (const std::vector<std::string>& base_rels :
         {std::vector<std::string>{"b", "c"},
          std::vector<std::string>{"b", "c", "d"}}) {
      const GroupId bg = em.FindGroup(base_rels);
      if (bg != kInvalidGroup) {
        for (const LogicalExpression& ex : em.Get(bg).expressions) {
          EXPECT_NE(ex.operation, LogicalOperator::kOuterJoin);
        }
      }
    }
  }

  // 2. Tagged leaf kSelection is preserved (not replaced by base EnsureGroup)
  //    and kCrossJoin does not pull unrelated memo.conjuncts_.
  {
    const Schema sa(
        "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
    const Schema sb("b", {Column("k", ValueType::kInt64)});
    const Schema sc("c", {Column("k", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"},
                           {ConjunctInfo{eq_cols("a.k", "b.k"), {"a", "b"}}})
                    .HasValue());
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId sel_a = m.EnsureDerivedGroup({"a"}, "filt_a");
    ASSERT_TRUE(m.AddExpression(
        sel_a, LogicalExpression{
                   .operation = LogicalOperator::kSelection,
                   .children = {ga},
                   .predicate = BinaryExpressionExp(
                       ColumnValueExp("a.x"), BinaryOperation::kGreaterThan,
                       ConstantValueExp(Value(int64_t{5})))}));
    const GroupId cross_ab = m.EnsureDerivedGroup({"a", "b"}, "jt_cross_ab");
    ASSERT_TRUE(m.AddExpression(
        cross_ab, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                    .children = {sel_a, gb}}));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c"}, "jt_lo_root");
    ASSERT_TRUE(m.AddExpression(
        root, Memo::NewOuterJoin(cross_ab, gc, eq_cols("a.k", "c.k"), 0)));

    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(root);

    const Memo& em = se.GetMemo();
    EXPECT_TRUE(em.JoinEnumerationClaimed(root));
    bool found_reordered_cross_preserving_sel = false;
    for (const LogicalExpression& ex : em.Get(root).expressions) {
      if (ex.operation != LogicalOperator::kCrossJoin ||
          ex.children.size() != 2) {
        continue;
      }
      for (size_t s = 0; s < 2; ++s) {
        const GroupId ac_g = ex.children[s];
        const GroupId b_g = ex.children[1 - s];
        if (em.FindGroup(b_g) != em.FindGroup(gb)) {
          continue;
        }
        for (const LogicalExpression& sub : em.Get(ac_g).expressions) {
          if (sub.operation == LogicalOperator::kOuterJoin &&
              sub.join_type == 0 && sub.children.size() == 2 &&
              em.FindGroup(sub.children[0]) == em.FindGroup(sel_a) &&
              em.FindGroup(sub.children[1]) == em.FindGroup(gc)) {
            found_reordered_cross_preserving_sel = true;
          }
        }
      }
    }
    EXPECT_TRUE(found_reordered_cross_preserving_sel);
  }

  // 3. EmitJoinTreeForTest preserves commuted kFullOuter ON predicates,
  //    combines multi-edge kInner conjuncts, and never poisons base groups.
  {
    const auto b0 = plan_ir::RelBitSet::Single(0);
    const auto b1 = plan_ir::RelBitSet::Single(1);
    const auto b2 = plan_ir::RelBitSet::Single(2);
    const Expression on_fo = eq_cols("a.k", "b.k");
    const Expression on_in1 = eq_cols("a.x", "b.x");
    const Expression on_in2 = eq_cols("a.y", "b.y");
    const std::vector<Expression> preds{on_fo, on_in1, on_in2};
    const std::vector<join_order::CdcEdge> edges{
        {.pred_id = 0,
         .kind = JoinKind::kFullOuter,
         .ses = b0.Union(b1),
         .tes = b0.Union(b1),
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 1,
         .kind = JoinKind::kInner,
         .ses = b0.Union(b1),
         .tes = b0.Union(b1),
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 2,
         .kind = JoinKind::kInner,
         .ses = b0.Union(b1),
         .tes = b0.Union(b1),
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
    };
    auto mk_leaf = [](int idx) {
      auto n = std::make_shared<join_order::RelDpJoinNode>();
      n->rel_idx = idx;
      n->rels = plan_ir::RelBitSet::Single(static_cast<size_t>(idx));
      return n;
    };
    auto mk_join = [](auto l, auto r, JoinKind k) {
      auto n = std::make_shared<join_order::RelDpJoinNode>();
      n->rels = l->rels.Union(r->rels);
      n->left = std::move(l);
      n->right = std::move(r);
      n->kind = k;
      return n;
    };

    Memo m;
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"}, {}).HasValue());
    // Full-outer and inner edges over the same cut belong to different
    // blocks; a block whose cut cannot apply one of its edges fails closed.
    const std::vector<join_order::CdcEdge> fo_edges{edges[0]};
    const std::vector<join_order::CdcEdge> inner_edges{edges[1], edges[2]};
    const GroupId g_fo = m.EnsureDerivedGroup({"a", "b"}, "fo_commuted");
    EmitJoinTreeForTest(m, g_fo, {"a", "b", "c"},
                        mk_join(mk_leaf(1), mk_leaf(0), JoinKind::kFullOuter),
                        &fo_edges, &preds);
    bool fo_has_on = false;
    for (const LogicalExpression& ex : m.Get(g_fo).expressions) {
      if (ex.operation == LogicalOperator::kOuterJoin && ex.join_type == 2 &&
          ex.predicate && (*ex.predicate)->ToString() == on_fo->ToString()) {
        fo_has_on = true;
      }
    }
    EXPECT_TRUE(fo_has_on);

    const GroupId g_multi = m.EnsureDerivedGroup({"a", "b"}, "inner_multi");
    EmitJoinTreeForTest(m, g_multi, {"a", "b", "c"},
                        mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kInner),
                        &inner_edges, &preds);
    bool combined_both = false;
    for (const LogicalExpression& ex : m.Get(g_multi).expressions) {
      if (ex.operation == LogicalOperator::kJoin && ex.predicate) {
        const std::string s = (*ex.predicate)->ToString();
        if (s.find("a.x") != std::string::npos &&
            s.find("a.y") != std::string::npos) {
          combined_both = true;
        }
      }
    }
    EXPECT_TRUE(combined_both);

    const std::vector<join_order::CdcEdge> lo_edges{
        {.pred_id = 0,
         .kind = JoinKind::kLeftOuter,
         .ses = b0.Union(b1),
         .tes = b0.Union(b1),
         .left = b0,
         .right = b1,
         .rules = {},
         .selectivity = 0.1},
        {.pred_id = 1,
         .kind = JoinKind::kInner,
         .ses = b0.Union(b2),
         .tes = b0.Union(b2),
         .left = b0,
         .right = b2,
         .rules = {},
         .selectivity = 0.1},
    };
    const std::vector<Expression> lo_preds{eq_cols("a.k", "b.k"),
                                           eq_cols("a.k", "c.k")};
    const GroupId g_top = m.EnsureDerivedGroup({"a", "b", "c"}, "lo_top");
    EmitJoinTreeForTest(
        m, g_top, {"a", "b", "c"},
        mk_join(mk_join(mk_leaf(0), mk_leaf(1), JoinKind::kLeftOuter),
                mk_leaf(2), JoinKind::kInner),
        &lo_edges, &lo_preds);
    const GroupId base_ab = m.FindGroup({"a", "b"});
    if (base_ab != kInvalidGroup) {
      for (const LogicalExpression& ex : m.Get(base_ab).expressions) {
        EXPECT_NE(ex.operation, LogicalOperator::kOuterJoin);
      }
    }
  }

  // 4. GenerateCdcForRoot resolves unqualified columns, fails closed on
  //    unmapped columns, blocks unsafe/throwing/volatile predicates, and
  //    tracks kMark __mark dependencies.
  {
    const Schema sa("a", {Column("ak", ValueType::kInt64),
                          Column("ax", ValueType::kInt64)});
    const Schema sb("b", {Column("bk", ValueType::kInt64)});
    const Schema sc("c", {Column("ck", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"}, {}).HasValue());
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});

    // Unqualified `ak = bk` resolves to {0, 1} and allows l-asscom when typed.
    const GroupId g_unq = m.EnsureDerivedGroup({"a", "b"}, "unq_lo");
    ASSERT_TRUE(m.AddExpression(
        g_unq, Memo::NewOuterJoin(ga, gb, eq_cols("ak", "bk"), 0)));
    const GroupId g_unq_top =
        m.EnsureDerivedGroup({"a", "b", "c"}, "unq_lo_top");
    ASSERT_TRUE(
        m.AddExpression(g_unq_top, m.NewJoin(g_unq, gc, eq_cols("ak", "ck"))));
    const auto unq_cdc = m.GenerateCdcForRoot(g_unq_top, {"a", "b", "c"});
    ASSERT_TRUE(unq_cdc.has_value());
    ASSERT_EQ(unq_cdc->size(), 2U);
    const auto it_unq_in =
        std::ranges::find_if(*unq_cdc, [](const join_order::CdcEdge& ce) {
          return ce.kind == JoinKind::kInner;
        });
    ASSERT_NE(it_unq_in, unq_cdc->end());
    EXPECT_TRUE(it_unq_in->ses.Test(0));
    EXPECT_TRUE(it_unq_in->ses.Test(2));
    EXPECT_FALSE(it_unq_in->tes.Test(1));

    // Unmapped column fails closed.
    const GroupId g_bad = m.EnsureDerivedGroup({"a", "b"}, "bad_unmapped");
    ASSERT_TRUE(m.AddExpression(
        g_bad, Memo::NewOuterJoin(ga, gb, eq_cols("no_such_col", "bk"), 0)));
    EXPECT_FALSE(m.GenerateCdcForRoot(g_bad, {"a", "b"}).has_value());

    // Throwing `1 / a.ax = 1` blocks reordering across `a ⟕ b`.
    const GroupId g_lo = m.EnsureDerivedGroup({"a", "b"}, "lo_safe");
    ASSERT_TRUE(m.AddExpression(
        g_lo, Memo::NewOuterJoin(ga, gb, eq_cols("a.ak", "b.bk"), 0)));
    const Expression div_pred = BinaryExpressionExp(
        eq_cols("a.ak", "c.ck"), BinaryOperation::kAnd,
        BinaryExpressionExp(
            BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                BinaryOperation::kDivide,
                                ColumnValueExp("a.ax")),
            BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))));
    const GroupId g_throw = m.EnsureDerivedGroup({"a", "b", "c"}, "throw_top");
    ASSERT_TRUE(m.AddExpression(g_throw, m.NewJoin(g_lo, gc, div_pred)));
    const auto throw_cdc = m.GenerateCdcForRoot(g_throw, {"a", "b", "c"});
    ASSERT_TRUE(throw_cdc.has_value());
    const auto it_in =
        std::ranges::find_if(*throw_cdc, [](const join_order::CdcEdge& ce) {
          return ce.kind == JoinKind::kInner;
        });
    ASSERT_NE(it_in, throw_cdc->end());
    EXPECT_TRUE(it_in->tes.Test(1));

    // Volatile RAND() also blocks reordering across `a ⟕ b`.
    const Expression rand_pred =
        BinaryExpressionExp(eq_cols("a.ak", "c.ck"), BinaryOperation::kAnd,
                            BinaryExpressionExp(FunctionCallExp("RAND", {}),
                                                BinaryOperation::kLessThan,
                                                ConstantValueExp(Value(0.5))));
    const GroupId g_rand = m.EnsureDerivedGroup({"a", "b", "c"}, "rand_top");
    ASSERT_TRUE(m.AddExpression(g_rand, m.NewJoin(g_lo, gc, rand_pred)));
    const auto rand_cdc = m.GenerateCdcForRoot(g_rand, {"a", "b", "c"});
    ASSERT_TRUE(rand_cdc.has_value());
    const auto it_rin =
        std::ranges::find_if(*rand_cdc, [](const join_order::CdcEdge& ce) {
          return ce.kind == JoinKind::kInner;
        });
    ASSERT_NE(it_rin, rand_cdc->end());
    EXPECT_TRUE(it_rin->tes.Test(1));

    // kMark `__mark` reference forces inner join TES to include b.
    const GroupId g_mk = m.EnsureDerivedGroup({"a", "b"}, "mark_ab");
    ASSERT_TRUE(m.AddExpression(
        g_mk,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {ga, gb},
                          .predicate = eq_cols("a.ak", "b.bk"),
                          .join_type = static_cast<uint8_t>(JoinKind::kMark)}));
    const Expression mk_pred =
        BinaryExpressionExp(eq_cols("a.ak", "c.ck"), BinaryOperation::kAnd,
                            ColumnValueExp(ColumnName("", "__mark")));
    const GroupId g_mktop = m.EnsureDerivedGroup({"a", "b", "c"}, "mark_top");
    ASSERT_TRUE(m.AddExpression(g_mktop, m.NewJoin(g_mk, gc, mk_pred)));
    const auto mk_cdc = m.GenerateCdcForRoot(g_mktop, {"a", "b", "c"});
    ASSERT_TRUE(mk_cdc.has_value());
    const auto it_mkin =
        std::ranges::find_if(*mk_cdc, [](const join_order::CdcEdge& ce) {
          return ce.kind == JoinKind::kInner;
        });
    ASSERT_NE(it_mkin, mk_cdc->end());
    EXPECT_TRUE(it_mkin->tes.Test(0));
    EXPECT_TRUE(it_mkin->tes.Test(1));
    EXPECT_TRUE(it_mkin->tes.Test(2));
  }

  // 5. Pure-inner multi-cut (7-table cycle: 126 <= 512 cuts emits all 21*2=42
  //    root join shapes) vs overflow cap (9-table star: 1024 > 512 cuts emits
  //    res.root + top-4 alt root cuts, capped at <= 12 root join shapes).
  {
    std::vector<std::string> cyc_rels;
    std::vector<ConjunctInfo> cyc_conjs;
    for (size_t i = 0; i < 7; ++i) {
      cyc_rels.push_back("c" + std::to_string(i));
    }
    for (size_t i = 0; i < 7; ++i) {
      const std::string& l = cyc_rels[i];
      const std::string& r = cyc_rels[(i + 1) % 7];
      cyc_conjs.push_back(ConjunctInfo{eq_cols(l + ".k", r + ".k"), {l, r}});
    }
    Memo m_cyc;
    const GroupId cyc_root = m_cyc.Build(cyc_rels, cyc_conjs);
    SearchEngine se_cyc(std::move(m_cyc), RuleSet::Default());
    se_cyc.ExploreForTest(cyc_root);
    EXPECT_TRUE(se_cyc.GetMemo().JoinEnumerationClaimed(cyc_root));
    EXPECT_EQ(se_cyc.GetMemo().ExpressionCount(cyc_root), 42U);

    std::vector<std::string> star_rels;
    std::vector<ConjunctInfo> star_conjs;
    for (size_t i = 0; i < 9; ++i) {
      star_rels.push_back("s" + std::to_string(i));
    }
    for (size_t i = 1; i < 9; ++i) {
      star_conjs.push_back(ConjunctInfo{eq_cols("s0.k", star_rels[i] + ".k"),
                                        {"s0", star_rels[i]}});
    }
    Memo m_star;
    const GroupId star_root = m_star.Build(star_rels, star_conjs);
    SearchEngine se_star(std::move(m_star), RuleSet::Default());
    se_star.ExploreForTest(star_root);
    EXPECT_TRUE(se_star.GetMemo().JoinEnumerationClaimed(star_root));
    // Initial Build split (+ commute) + res.root + up to 4 alt root splits
    // (each x2 commuted) <= 12, strictly below full 8-spoke star's 16 splits.
    EXPECT_GE(se_star.GetMemo().ExpressionCount(star_root), 4U);
    EXPECT_LE(se_star.GetMemo().ExpressionCount(star_root), 12U);
  }

  // 6. Fail-closed guards: partial-schema scope (unqualified column and
  //    unqualified __mark) and duplicate visible kMark names must not be
  //    reordered or claimed by join_enumeration.
  {
    Memo m_partial;
    const Schema sa("a", {Column("k", ValueType::kInt64)});
    const Schema sb("b", {Column("x", ValueType::kInt64)});
    m_partial.SetTableSchemas({{"a", sa}, {"b", sb}});
    (void)m_partial.Build({"a", "b", "c"});
    const GroupId ga = m_partial.EnsureGroup({"a"});
    const GroupId gb = m_partial.EnsureGroup({"b"});
    const GroupId gc = m_partial.EnsureGroup({"c"});
    const GroupId loj_ab = m_partial.EnsureDerivedGroup({"a", "b"}, "loj_ab");
    ASSERT_TRUE(m_partial.AddExpression(
        loj_ab, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {ga, gb},
                                  .predicate = eq_cols("a.k", "b.x"),
                                  .join_type = 0}));
    const GroupId root_u =
        m_partial.EnsureDerivedGroup({"a", "b", "c"}, "partial_unqual");
    ASSERT_TRUE(m_partial.AddExpression(
        root_u, LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {loj_ab, gc},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("", "k")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("c", "k"))),
                                  .join_type = 0}));
    SearchEngine se_u(std::move(m_partial), RuleSet::Default());
    se_u.ExploreForTest(root_u);
    EXPECT_FALSE(se_u.GetMemo().JoinEnumerationClaimed(root_u));

    Memo m_pmark;
    m_pmark.SetTableSchemas({{"a", sa}, {"b", sb}});
    (void)m_pmark.Build({"a", "b", "c"});
    const GroupId ma = m_pmark.EnsureGroup({"a"});
    const GroupId mb = m_pmark.EnsureGroup({"b"});
    const GroupId mc = m_pmark.EnsureGroup({"c"});
    const GroupId mk_ab = m_pmark.EnsureDerivedGroup({"a", "b"}, "mk_ab");
    ASSERT_TRUE(m_pmark.AddExpression(
        mk_ab,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {ma, mb},
                          .predicate = eq_cols("a.k", "b.x"),
                          .join_type = static_cast<uint8_t>(JoinKind::kMark)}));
    const GroupId root_pm =
        m_pmark.EnsureDerivedGroup({"a", "b", "c"}, "partial_mark");
    ASSERT_TRUE(m_pmark.AddExpression(
        root_pm,
        LogicalExpression{
            .operation = LogicalOperator::kJoin,
            .children = {mk_ab, mc},
            .predicate = BinaryExpressionExp(
                BinaryExpressionExp(ColumnValueExp(ColumnName("", "__mark")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(true))),
                BinaryOperation::kAnd, eq_cols("a.k", "c.k")),
            .join_type = 0}));
    SearchEngine se_pm(std::move(m_pmark), RuleSet::Default());
    se_pm.ExploreForTest(root_pm);
    EXPECT_FALSE(se_pm.GetMemo().JoinEnumerationClaimed(root_pm));

    Memo m_dupmk;
    const Schema sc("c", {Column("k", ValueType::kInt64)});
    m_dupmk.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    (void)m_dupmk.Build({"a", "b", "c"});
    const GroupId da = m_dupmk.EnsureGroup({"a"});
    const GroupId db = m_dupmk.EnsureGroup({"b"});
    const GroupId dc = m_dupmk.EnsureGroup({"c"});
    const GroupId dmk_ab = m_dupmk.EnsureDerivedGroup({"a", "b"}, "dmk_ab");
    ASSERT_TRUE(m_dupmk.AddExpression(
        dmk_ab,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {da, db},
                          .predicate = eq_cols("a.k", "b.x"),
                          .join_type = static_cast<uint8_t>(JoinKind::kMark)}));
    const GroupId root_dmk =
        m_dupmk.EnsureDerivedGroup({"a", "b", "c"}, "dup_mark");
    ASSERT_TRUE(m_dupmk.AddExpression(
        root_dmk,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {dmk_ab, dc},
                          .predicate = eq_cols("a.k", "c.k"),
                          .join_type = static_cast<uint8_t>(JoinKind::kMark)}));
    SearchEngine se_dmk(std::move(m_dupmk), RuleSet::Default());
    se_dmk.ExploreForTest(root_dmk);
    EXPECT_FALSE(se_dmk.GetMemo().JoinEnumerationClaimed(root_dmk));
    EXPECT_EQ(se_dmk.GetMemo().ExpressionCount(root_dmk), 1U);
  }
}

TEST(CascadesTest,
     SingleStackColumbiaBnBMatchesExhaustiveAndPrunesWithLowerBounds) {
  const std::string db_name = "columbia_bnb_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  std::vector<std::string> rels = {"j0", "j1", "j2", "j3"};
  std::vector<ConjunctInfo> conjs;
  const std::array<size_t, 4> row_counts = {2000, 4000, 6000, 3000};
  TransactionContext setup = db->BeginContext();
  for (size_t i = 0; i < rels.size(); ++i) {
    Schema sc(rels[i],
              {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
               Column("a", ValueType::kInt64, Constraint(Constraint::kNotNull)),
               Column("b", ValueType::kInt64, Constraint(Constraint::kNotNull)),
               Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db->CreateTable(setup, sc).GetStatus());
    if (i == 0) {
      ASSERT_SUCCESS(
          db->CreateIndex(setup, rels[i], IndexSchema("idx_k", {0})));
      ASSERT_SUCCESS(
          db->CreateIndex(setup, rels[i], IndexSchema("idx_ab", {1, 2})));
    } else if (i == 1) {
      ASSERT_SUCCESS(
          db->CreateIndex(setup, rels[i], IndexSchema("idx_k", {0})));
    }
    if (i > 0) {
      conjs.push_back(ConjunctInfo{
          .conjunct =
              BinaryExpressionExp(ColumnValueExp(ColumnName(rels[i - 1], "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName(rels[i], "k"))),
          .relations = {rels[i - 1], rels[i]},
      });
    }
  }
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext tx = db->BeginContext();
  RuleContext rc;
  rc.transaction = &tx;
  for (size_t i = 0; i < rels.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(rels[i]));
    auto st = std::make_shared<TableStatistics>(tbl->GetSchema());
    const size_t n = row_counts[i];
    st->Assign(n, {ColumnStats::FromRawParts(ValueType::kInt64, n, 0, n / 4, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, n, 0, 10, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, n, 0, n / 2, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, n, 0, n, {}, {},
                                             {}, {}, 0.0)});
    rc.tables.emplace(rels[i], std::move(tbl));
    rc.statistics.emplace(rels[i], std::move(st));
  }

  auto run_opt = [&](const PhysicalProperties& props, bool enable_bnb,
                     size_t* pruned_out, size_t* steps_out) -> double {
    Memo memo;
    std::unordered_map<std::string, Schema> schemas;
    for (const auto& [name, tbl] : rc.tables) {
      schemas.emplace(name, tbl->GetSchema());
    }
    memo.SetTableSchemas(schemas);
    const GroupId root = memo.Build(rels, conjs);
    SearchEngine engine(std::move(memo), RuleSet::Default());
    engine.SetBranchAndBoundForTest(enable_bnb);
    const auto best = engine.Optimize(
        root, props, tinylamb::DefaultImplementationRules(), rc);
    EXPECT_TRUE(best.has_value());
    *pruned_out = engine.PrunedBranchesForTest();
    *steps_out = engine.OptimizeStepsForTest();
    return best ? best->cost : -1.0;
  };

  PhysicalProperties p_unord;
  PhysicalProperties p_ord;
  p_ord.ordering = {ColumnName("j0", "k")};
  p_ord.sort_ascending = {true};
  p_ord.ordering_required = true;
  PhysicalProperties p_lim;
  p_lim.limit_hint = 10;
  PhysicalProperties p_ord_lim = p_ord;
  p_ord_lim.limit_hint = 10;

  for (const PhysicalProperties* pp : {&p_unord, &p_ord, &p_lim, &p_ord_lim}) {
    size_t bnb_pruned = 0;
    size_t bnb_steps = 0;
    size_t full_pruned = 0;
    size_t full_steps = 0;
    const double bnb_cost = run_opt(*pp, true, &bnb_pruned, &bnb_steps);
    const double full_cost = run_opt(*pp, false, &full_pruned, &full_steps);

    EXPECT_DOUBLE_EQ(bnb_cost, full_cost);
    EXPECT_EQ(full_pruned, 0U);
    EXPECT_LE(bnb_steps, full_steps);
    if (pp == &p_unord || pp == &p_ord) {
      EXPECT_GT(bnb_pruned, 0U);
    }
  }

  {
    Memo cold_memo;
    cold_memo.SetTableSchemas({{"j0", rc.tables["j0"]->GetSchema()}});
    const GroupId root = cold_memo.Build({"j0"});
    RuleContext single_rc;
    single_rc.transaction = &tx;
    single_rc.tables.emplace("j0", rc.tables["j0"]);
    single_rc.statistics.emplace("j0", rc.statistics["j0"]);
    PhysicalProperties inc_req;
    inc_req.ordering = {ColumnName("j0", "k"), ColumnName("j0", "v")};
    inc_req.sort_ascending = {true, true};
    inc_req.ordering_required = true;
    inc_req.limit_hint = 10;
    SearchEngine cold_engine(std::move(cold_memo), RuleSet::Default());
    const auto best_inc = cold_engine.Optimize(
        root, inc_req, tinylamb::DefaultImplementationRules(), single_rc);

    ASSERT_TRUE(best_inc.has_value());
    EXPECT_EQ(best_inc->plan->NodeKind(), PlanKind::kIncrementalSort);
  }

  {
    Memo pin_memo;
    pin_memo.SetTableSchemas({{"j0", rc.tables["j0"]->GetSchema()}});
    const Expression pin_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("j0", "a")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    const GroupId root = pin_memo.Build(
        {"j0"}, {ConjunctInfo{.conjunct = pin_pred, .relations = {"j0"}}});
    RuleContext single_rc;
    single_rc.transaction = &tx;
    single_rc.tables.emplace("j0", rc.tables["j0"]);
    single_rc.statistics.emplace("j0", rc.statistics["j0"]);

    auto check_elides_sort = [&](const PhysicalProperties& req) {
      SearchEngine eng(pin_memo, RuleSet::Default());
      const auto best = eng.Optimize(
          root, req, tinylamb::DefaultImplementationRules(), single_rc);
      ASSERT_TRUE(best.has_value());
      EXPECT_NE(best->plan->NodeKind(), PlanKind::kSort)
          << best->plan->ToString();
      EXPECT_NE(best->plan->NodeKind(), PlanKind::kIncrementalSort)
          << best->plan->ToString();
    };

    PhysicalProperties req_b;
    req_b.ordering = {ColumnName("j0", "b")};
    req_b.sort_ascending = {true};
    req_b.ordering_required = true;
    check_elides_sort(req_b);

    PhysicalProperties req_ab;
    req_ab.ordering = {ColumnName("j0", "a"), ColumnName("j0", "b")};
    req_ab.sort_ascending = {true, true};
    req_ab.ordering_required = true;
    check_elides_sort(req_ab);

    PhysicalProperties req_a_asc_b_desc;
    req_a_asc_b_desc.ordering = {ColumnName("j0", "a"), ColumnName("j0", "b")};
    req_a_asc_b_desc.sort_ascending = {true, false};
    req_a_asc_b_desc.ordering_required = true;
    check_elides_sort(req_a_asc_b_desc);
  }

  {
    PhysicalProperties req;
    req.wait_for_write_intent = false;
    req.access_method = AccessMethod::kPreferIndex;
    req.require_row_position = true;
    req.ordering = {ColumnName("j0", "k")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    req.limit_hint = 5;

    for (LogicalOperator op :
         {LogicalOperator::kJoin, LogicalOperator::kOuterJoin,
          LogicalOperator::kCrossJoin, LogicalOperator::kUnionAll}) {
      LogicalExpression e{.operation = op, .children = {0, 1}};
      const auto kids = SearchEngine::RequiredChildProperties(e, req);
      ASSERT_EQ(kids.size(), 2U);
      for (const PhysicalProperties& cp : kids) {
        EXPECT_FALSE(cp.wait_for_write_intent);
        EXPECT_EQ(cp.access_method, AccessMethod::kPreferIndex);
        EXPECT_FALSE(cp.require_row_position);
        EXPECT_TRUE(cp.ordering.empty());
        EXPECT_FALSE(cp.ordering_required);
      }
    }

    for (LogicalOperator op :
         {LogicalOperator::kSemiJoin, LogicalOperator::kAntiJoin,
          LogicalOperator::kApply}) {
      LogicalExpression e{.operation = op, .children = {0, 1}};
      const auto kids = SearchEngine::RequiredChildProperties(e, req);
      ASSERT_EQ(kids.size(), 2U);
      EXPECT_TRUE(kids[0].require_row_position);
      EXPECT_FALSE(kids[1].require_row_position);
      for (const PhysicalProperties& cp : kids) {
        EXPECT_FALSE(cp.wait_for_write_intent);
        EXPECT_EQ(cp.access_method, AccessMethod::kPreferIndex);
        EXPECT_TRUE(cp.ordering.empty());
        EXPECT_FALSE(cp.ordering_required);
      }
    }

    for (LogicalOperator op :
         {LogicalOperator::kAggregation, LogicalOperator::kDistinct,
          LogicalOperator::kWindow, LogicalOperator::kUnnest,
          LogicalOperator::kSample}) {
      LogicalExpression e{.operation = op, .children = {0}};
      const auto kids = SearchEngine::RequiredChildProperties(e, req);
      ASSERT_EQ(kids.size(), 1U);
      EXPECT_FALSE(kids[0].wait_for_write_intent);
      EXPECT_EQ(kids[0].access_method, AccessMethod::kPreferIndex);
      EXPECT_FALSE(kids[0].require_row_position);
      EXPECT_TRUE(kids[0].ordering.empty());
      EXPECT_FALSE(kids[0].ordering_required);
      EXPECT_EQ(kids[0].limit_hint, std::numeric_limits<size_t>::max());
    }

    LogicalExpression sel{
        .operation = LogicalOperator::kSelection,
        .children = {0},
        .predicate = BinaryExpressionExp(ColumnValueExp(ColumnName("j0", "k")),
                                         BinaryOperation::kEquals,
                                         ConstantValueExp(Value(int64_t{1})))};
    const auto sel_kids = SearchEngine::RequiredChildProperties(sel, req);
    ASSERT_EQ(sel_kids.size(), 1U);
    EXPECT_FALSE(sel_kids[0].wait_for_write_intent);
    EXPECT_EQ(sel_kids[0].access_method, AccessMethod::kPreferIndex);
    EXPECT_TRUE(sel_kids[0].require_row_position);
    EXPECT_EQ(sel_kids[0].ordering.size(), 1U);
    EXPECT_TRUE(sel_kids[0].ordering_required);
    EXPECT_EQ(sel_kids[0].limit_hint, 50U);
  }

  // Regression: unconstrained group_min_startup_lb_ must not prune an ordered
  // child request whose streaming plan has lower startup cost than the
  // unconstrained total-cost winner.
  {
    const Schema& sc0 = rc.tables["j0"]->GetSchema();
    const Schema& sc1 = rc.tables["j1"]->GetSchema();
    const Schema& sc2 = rc.tables["j2"]->GetSchema();
    const auto mk_join_memo = [&]() {
      Memo m;
      m.SetTableSchemas({{"j0", sc0}, {"j1", sc1}, {"j2", sc2}});
      (void)m.Build({"j0", "j1", "j2"});
      const GroupId g0 = m.EnsureGroup({"j0"});
      const GroupId g1 = m.EnsureGroup({"j1"});
      const GroupId g2 = m.EnsureGroup({"j2"});
      const Expression eq01 = BinaryExpressionExp(
          ColumnValueExp(ColumnName("j0", "k")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("j1", "k")));
      const Expression eq02 = BinaryExpressionExp(
          ColumnValueExp(ColumnName("j0", "k")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("j2", "k")));
      const GroupId g01 = m.EnsureDerivedGroup({"j0", "j1"}, "sub_01");
      m.AddExpression(g01, LogicalExpression{
                               .operation = LogicalOperator::kJoin,
                               .children = {g0, g1},
                               .predicate = eq01,
                           });
      const GroupId root = m.EnsureDerivedGroup({"j0", "j1", "j2"}, "root_012");
      m.AddExpression(root, LogicalExpression{
                                .operation = LogicalOperator::kJoin,
                                .children = {g01, g2},
                                .predicate = eq02,
                            });
      return std::pair<Memo, GroupId>{std::move(m), root};
    };

    const Plan dummy0 = std::make_shared<ValuesPlan>(sc0, std::vector<Row>{});
    const Plan dummy1 = std::make_shared<ValuesPlan>(sc1, std::vector<Row>{});
    const Plan dummy2 = std::make_shared<ValuesPlan>(sc2, std::vector<Row>{});
    const Plan dummy01 = std::make_shared<ProductPlan>(
        dummy0, std::vector<ColumnName>{ColumnName("j0", "k")}, dummy1,
        std::vector<ColumnName>{ColumnName("j1", "k")});
    const Plan ordered01 = std::make_shared<MergeJoinPlan>(
        dummy0, std::vector<ColumnName>{ColumnName("j0", "k")}, dummy1,
        std::vector<ColumnName>{ColumnName("j1", "k")});
    const Plan dummy012 = std::make_shared<ProductPlan>(
        dummy01, std::vector<ColumnName>{ColumnName("j0", "k")}, dummy2,
        std::vector<ColumnName>{ColumnName("j2", "k")});

    bool saw_ordered_sub_bnb = false;
    auto make_impl = [&](bool* saw_ordered_sub) -> SearchEngine::Implement {
      return
          [&, saw_ordered_sub](
              GroupId g, const Memo& m, const LogicalExpression& e,
              const std::vector<BestPlan>& ch, const PhysicalProperties& props,
              const RuleContext&) -> std::vector<PlanAlternative> {
            if (e.operation == LogicalOperator::kScan) {
              Plan p = e.table == "j0" ? dummy0
                                       : (e.table == "j1" ? dummy1 : dummy2);
              return {PlanAlternative{.plan = p,
                                      .local_cost = 1.0,
                                      .estimated_rows = 1000.0,
                                      .startup_cost = 0.0,
                                      .has_startup_cost = true}};
            }
            if (m.Get(g).tag == "sub_01") {
              if (props.ordering.empty()) {
                return {PlanAlternative{.plan = dummy01,
                                        .local_cost = 100.0,
                                        .estimated_rows = 1000.0,
                                        .child_cost_override = 0.0,
                                        .startup_cost = 100.0,
                                        .has_startup_cost = true}};
              }
              if (saw_ordered_sub != nullptr) {
                *saw_ordered_sub = true;
              }
              return {PlanAlternative{.plan = ordered01,
                                      .local_cost = 500.0,
                                      .estimated_rows = 1000.0,
                                      .child_cost_override = 0.0,
                                      .startup_cost = 16.0,
                                      .has_startup_cost = true}};
            }
            const double ch_startup = ch.empty() ? 0.0 : ch[0].startup_cost;
            if (ch_startup >= 50.0) {
              return {PlanAlternative{.plan = dummy012,
                                      .local_cost = 80.0,
                                      .estimated_rows = 1000.0,
                                      .child_cost_override = 0.0,
                                      .startup_cost = 80.0,
                                      .has_startup_cost = true}};
            }
            return {PlanAlternative{.plan = dummy012,
                                    .local_cost = 2.0,
                                    .estimated_rows = 1000.0,
                                    .startup_cost = ch_startup,
                                    .has_startup_cost = true}};
          };
    };

    PhysicalProperties lim_req;
    lim_req.limit_hint = 10;

    RuleSet empty_rules;
    auto [m_bnb, root_bnb] = mk_join_memo();
    SearchEngine eng_bnb(std::move(m_bnb), empty_rules);
    eng_bnb.SetBranchAndBoundForTest(true);
    const auto best_bnb = eng_bnb.Optimize(root_bnb, lim_req,
                                           make_impl(&saw_ordered_sub_bnb), rc);

    auto [m_full, root_full] = mk_join_memo();
    SearchEngine eng_full(std::move(m_full), empty_rules);
    eng_full.SetBranchAndBoundForTest(false);
    const auto best_full =
        eng_full.Optimize(root_full, lim_req, make_impl(nullptr), rc);

    ASSERT_TRUE(best_bnb.has_value());
    ASSERT_TRUE(best_full.has_value());
    EXPECT_TRUE(saw_ordered_sub_bnb);
    EXPECT_DOUBLE_EQ(best_bnb->startup_cost, 16.0);
    EXPECT_DOUBLE_EQ(best_bnb->cost, best_full->cost);
  }

  ASSERT_SUCCESS(tx.Abort());
}

TEST(CascadesTest,
     CdcSplitsInnerConjunctsComputesEquivClassAndKeepsMixedLeafCe) {
  auto eq_cols = [](const char* a, const char* b) {
    return BinaryExpressionExp(ColumnValueExp(a), BinaryOperation::kEquals,
                               ColumnValueExp(b));
  };

  // 1. Splitting AND predicates on a pure inner-join node in a tagged block
  //    `(a JOIN b ON a.k = b.k) JOIN c ON a.x = c.x AND b.y = c.y` produces
  //    separate binary edges and unlocks `{a, c}` and `{b, c}` cuts.
  {
    const Schema sa(
        "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
    const Schema sb(
        "b", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
    const Schema sc(
        "c", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"}, {}).HasValue());
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "rbo_ab");
    ASSERT_TRUE(m.AddExpression(gab, m.NewJoin(ga, gb, eq_cols("a.k", "b.k"))));
    const GroupId gabc = m.EnsureDerivedGroup({"a", "b", "c"}, "rbo_abc");
    const Expression conj_pred = BinaryExpressionExp(
        eq_cols("a.x", "c.x"), BinaryOperation::kAnd, eq_cols("b.y", "c.y"));
    ASSERT_TRUE(m.AddExpression(gabc, m.NewJoin(gab, gc, conj_pred)));

    std::vector<Expression> preds;
    const auto cdc = m.GenerateCdcForRoot(gabc, {"a", "b", "c"}, {}, &preds);
    ASSERT_TRUE(cdc.has_value());
    ASSERT_EQ(cdc->size(), 3U);
    for (const join_order::CdcEdge& ce : *cdc) {
      EXPECT_EQ(ce.left.PopCount(), 1U);
      EXPECT_EQ(ce.right.PopCount(), 1U);
    }

    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(gabc);

    const Memo& em = se.GetMemo();
    EXPECT_TRUE(em.JoinEnumerationClaimed(gabc));
    bool found_ac_join_b = false;
    bool found_bc_join_a = false;
    for (const LogicalExpression& ex : em.Get(gabc).expressions) {
      if (ex.operation != LogicalOperator::kJoin || ex.children.size() != 2) {
        continue;
      }
      const auto& lr = em.Get(ex.children[0]).relations;
      const auto& rr = em.Get(ex.children[1]).relations;
      if ((lr == std::vector<std::string>{"a", "c"} &&
           rr == std::vector<std::string>{"b"}) ||
          (rr == std::vector<std::string>{"a", "c"} &&
           lr == std::vector<std::string>{"b"})) {
        found_ac_join_b = true;
      }
      if ((lr == std::vector<std::string>{"b", "c"} &&
           rr == std::vector<std::string>{"a"}) ||
          (rr == std::vector<std::string>{"b", "c"} &&
           lr == std::vector<std::string>{"a"})) {
        found_bc_join_a = true;
      }
    }
    EXPECT_TRUE(found_ac_join_b);
    EXPECT_TRUE(found_bc_join_a);
  }

  // 2. Non-inner descendant `(a LEFT JOIN b) INNER JOIN c ON a.x=c.x AND
  //    b.y=c.y` splits the safe inner conjuncts with per-conjunct CD-C TES:
  //    `b.y=c.y` absorbs `a` into its TES so `b` cannot join `c` before
  //    `LEFT JOIN b`, and `SolveJoinOrder` never drops `b.y=c.y`.
  {
    const Schema sa(
        "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
    const Schema sb(
        "b", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
    const Schema sc(
        "c", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"}, {}).HasValue());
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId glo = m.EnsureDerivedGroup({"a", "b"}, "lo_ab");
    ASSERT_TRUE(m.AddExpression(
        glo, Memo::NewOuterJoin(ga, gb, eq_cols("a.k", "b.k"), 0)));
    const GroupId gtop = m.EnsureDerivedGroup({"a", "b", "c"}, "lo_inner_top");
    ASSERT_TRUE(m.AddExpression(
        gtop, m.NewJoin(glo, gc,
                        BinaryExpressionExp(eq_cols("a.x", "c.x"),
                                            BinaryOperation::kAnd,
                                            eq_cols("b.y", "c.y")))));

    const auto cdc = m.GenerateCdcForRoot(gtop, {"a", "b", "c"});
    ASSERT_TRUE(cdc.has_value());
    EXPECT_EQ(cdc->size(), 3U);
    bool saw_bc_anchored = false;
    for (const join_order::CdcEdge& ce : *cdc) {
      if (ce.kind == JoinKind::kInner && ce.ses.Test(1) && ce.ses.Test(2)) {
        EXPECT_TRUE(ce.tes.Test(0));
        saw_bc_anchored = true;
      }
    }
    EXPECT_TRUE(saw_bc_anchored);
    const auto solved = m.SolveJoinOrder({"a", "b", "c"}, 1000, &*cdc);
    ASSERT_NE(solved.root, nullptr);
    EXPECT_EQ(solved.root->kind, JoinKind::kInner);
  }

  // 3. SolveAndEmitDphypCuts keeps JoinCardinalityCallback active when a leaf
  //    group has non-kScan alternatives alongside kScan AND when combined with
  //    an opaque non-scan leaf in a mixed join block.
  {
    const Schema sa("a", {Column("k", ValueType::kInt64)});
    const Schema sb("b", {Column("k", ValueType::kInt64)});
    const Schema sc("c", {Column("k", ValueType::kInt64)});
    const Schema sd("d", {Column("k", ValueType::kInt64)});
    Memo m;
    m.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}, {"d", sd}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c", "d"}, {}).HasValue());
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gd = m.EnsureGroup({"d"});
    // Add a non-kScan alternative (`kSelection`) into base scan group `a`.
    const GroupId a_alt = m.EnsureDerivedGroup({"a"}, "alt_a_child");
    m.Get(a_alt).branch_local = true;
    ASSERT_TRUE(m.AddExpression(
        a_alt,
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "a"}));
    ASSERT_TRUE(m.AddExpression(
        ga, LogicalExpression{
                .operation = LogicalOperator::kSelection,
                .children = {a_alt},
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("a.k"), BinaryOperation::kGreaterThan,
                    ConstantValueExp(Value(int64_t{0})))}));
    // Make leaf `d` an opaque kSelection group (no kScan expression).
    const GroupId d_opaque = m.EnsureDerivedGroup({"d"}, "opaque_d");
    ASSERT_TRUE(m.AddExpression(
        d_opaque, LogicalExpression{
                      .operation = LogicalOperator::kSelection,
                      .children = {gd},
                      .predicate = BinaryExpressionExp(
                          ColumnValueExp("d.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})))}));
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "mix_ab");
    ASSERT_TRUE(m.AddExpression(gab, m.NewJoin(ga, gb, eq_cols("a.k", "b.k"))));
    const GroupId gabc = m.EnsureDerivedGroup({"a", "b", "c"}, "mix_abc");
    ASSERT_TRUE(
        m.AddExpression(gabc, m.NewJoin(gab, gc, eq_cols("b.k", "c.k"))));
    const GroupId groot =
        m.EnsureDerivedGroup({"a", "b", "c", "d"}, "mix_root");
    ASSERT_TRUE(m.AddExpression(
        groot, Memo::NewOuterJoin(gabc, d_opaque, eq_cols("c.k", "d.k"), 0)));

    const size_t bit_a = m.RelBits({"a"}).MinBit().value();
    const size_t bit_b = m.RelBits({"b"}).MinBit().value();
    const size_t bit_d = m.RelBits({"d"}).MinBit().value();
    size_t saw_ab_cb = 0;
    bool saw_opaque_d_in_cb = false;
    m.SetJoinCardinalityCallback(
        [&](const join_order::JoinCardinalityInput& in) {
          const plan_ir::RelBitSet u = in.lhs_rels.Union(in.rhs_rels);
          if (u.Test(bit_d)) {
            saw_opaque_d_in_cb = true;
          }
          if (u.Test(bit_a) && u.Test(bit_b) && u.PopCount() == 2) {
            ++saw_ab_cb;
          }
          return 42.0;
        });

    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(groot);

    EXPECT_GT(saw_ab_cb, 0U);
    EXPECT_FALSE(saw_opaque_d_in_cb);
  }
}

TEST(CascadesTest, LogicalPropertiesCteConsumerPropagationAndOrderDfsa) {
  const Schema tsc(
      "t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("u", ValueType::kInt64, Constraint(Constraint::kUnique))});
  const Schema csc(
      "c1", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
             Column("b", ValueType::kInt64), Column("c", ValueType::kInt64),
             Column("v", ValueType::kInt64), Column("u", ValueType::kInt64)});
  const Schema c2sc(
      "c2", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
             Column("b", ValueType::kInt64), Column("c", ValueType::kInt64),
             Column("v", ValueType::kInt64), Column("u", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("w", ValueType::kInt64)});
  const Schema dup_sc(
      "dup_c",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("c", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("u", ValueType::kInt64),
       Column("id", ValueType::kInt64), Column("w", ValueType::kInt64)});

  Memo m;
  m.SetTableSchemas({{"t", tsc},
                     {"t$ci1", tsc},
                     {"c1", csc},
                     {"c2", c2sc},
                     {"r", rsc},
                     {"dup_c", dup_sc},
                     {"rec_c", csc},
                     {"unres_c", csc}});
  (void)m.Build({"t", "t$ci1", "c1", "c2", "r", "dup_c", "rec_c", "unres_c"});
  const plan_ir::CteId cid_shared = m.MutableCtes().Register(
      plan_ir::CteMeta{.name = "shared_cte", .output_schema = csc});
  const plan_ir::CteId cid_rec = m.MutableCtes().Register(plan_ir::CteMeta{
      .name = "rec_cte", .is_recursive = true, .output_schema = csc});
  const plan_ir::CteId cid_unres = m.MutableCtes().Register(
      plan_ir::CteMeta{.name = "unres_cte", .output_schema = csc});

  const GroupId gt = m.EnsureGroup({"t"});
  const GroupId gt_ci = m.EnsureGroup({"t$ci1"});
  const GroupId gr = m.EnsureGroup({"r"});
  const Expression pred = CombineConjuncts(
      {EqExp("t.c", Value(int64_t{7})),
       BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kEquals,
                           ColumnValueExp("t.b"))});
  const Expression pred_ci = CombineConjuncts(
      {EqExp("t$ci1.c", Value(int64_t{7})),
       BinaryExpressionExp(ColumnValueExp("t$ci1.a"), BinaryOperation::kEquals,
                           ColumnValueExp("t$ci1.b")),
       EqExp("t$ci1.v", Value(int64_t{99}))});
  const GroupId gsel = m.EnsureDerivedGroup({"t"}, "cte_sel");
  ASSERT_TRUE(m.AddExpression(
      gsel, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {gt},
                              .predicate = pred}));
  const GroupId gsel_ci = m.EnsureDerivedGroup({"t$ci1"}, "cte_sel_ci");
  ASSERT_TRUE(m.AddExpression(
      gsel_ci, LogicalExpression{.operation = LogicalOperator::kSelection,
                                 .children = {gt_ci},
                                 .predicate = pred_ci}));

  // Register 0-child consumer c2 BEFORE producer to verify invalidation.
  const GroupId gc2 = m.EnsureDerivedGroup({"c2"}, "cons2");
  ASSERT_TRUE(m.AddExpression(
      gc2, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                             .table = "c2",
                             .cte_id = cid_shared}));
  EXPECT_FALSE(m.Get(gc2).logical_properties.IsUniqueOn({"c2.id"}));

  const GroupId gprod = m.EnsureDerivedGroup({"t"}, "prod_shared");
  ASSERT_TRUE(m.AddExpression(
      gprod, LogicalExpression{.operation = LogicalOperator::kCteProducer,
                               .children = {gsel},
                               .cte_id = cid_shared}));
  m.EnsureLogicalProperties(gc2);

  // 1-child inlined consumer c1 (over cloned t$ci1) keeps distinct constants
  // without leaking t$ci1.v = 99 into c2.
  const GroupId gc1 = m.EnsureDerivedGroup({"c1"}, "cons1");
  ASSERT_TRUE(m.AddExpression(
      gc1, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                             .children = {gsel_ci},
                             .table = "c1",
                             .cte_id = cid_shared}));
  m.EnsureLogicalProperties(gc1);

  const auto& p1 = m.Get(gc1).logical_properties;
  const auto& p2 = m.Get(gc2).logical_properties;
  for (const auto& [lp, alias] :
       std::array<std::pair<const LogicalProperties&, std::string>, 2>{
           {{p1, "c1"}, {p2, "c2"}}}) {
    EXPECT_TRUE(lp.IsUniqueOn({alias + ".id"})) << alias;
    EXPECT_FALSE(lp.IsUniqueOn({alias + ".u"}, /*null_rejecting=*/false))
        << alias;
    EXPECT_TRUE(lp.IsUniqueOn({alias + ".u"}, /*null_rejecting=*/true))
        << alias;
    EXPECT_TRUE(lp.IsNotNull(alias + ".id")) << alias;
    EXPECT_TRUE(lp.IsConstant(alias + ".c")) << alias;
    EXPECT_TRUE(lp.AreEqual(alias + ".a", alias + ".b")) << alias;
    EXPECT_TRUE(lp.Determines({alias + ".id"}, {alias + ".v"})) << alias;
    const auto id_cid = m.ResolveColumnId(ColumnName(alias, "id"));
    const auto v_cid = m.ResolveColumnId(ColumnName(alias, "v"));
    const auto c_cid = m.ResolveColumnId(ColumnName(alias, "c"));
    ASSERT_TRUE(id_cid && v_cid && c_cid);
    EXPECT_TRUE(lp.not_null_column_ids.Test(id_cid->value)) << alias;
    EXPECT_TRUE(lp.constant_column_ids.Test(c_cid->value)) << alias;
    const bool has_id_v =
        std::ranges::any_of(lp.functional_dependencies, [&](const auto& fd) {
          return std::ranges::find(fd.determinant_ids, *id_cid) !=
                     fd.determinant_ids.end() &&
                 std::ranges::find(fd.dependent_ids, *v_cid) !=
                     fd.dependent_ids.end();
        });
    EXPECT_TRUE(has_id_v) << alias;
  }
  EXPECT_TRUE(p1.IsConstant("c1.v"));
  EXPECT_FALSE(p2.IsConstant("c2.v"));
  EXPECT_FALSE(p1.AreEqual("c1.id", "c2.id"));
  EXPECT_FALSE(p2.AreEqual("c1.id", "c2.id"));

  // Duplicate bare column name in producer join fails closed for `id`.
  const GroupId gj = m.EnsureDerivedGroup({"t", "r"}, "dup_j");
  ASSERT_TRUE(m.AddExpression(
      gj, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gt, gr},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp("t.a"), BinaryOperation::kEquals,
                                ColumnValueExp("r.id"))}));
  const GroupId gdup = m.EnsureDerivedGroup({"dup_c"}, "dup_cons");
  ASSERT_TRUE(m.AddExpression(
      gdup, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                              .children = {gj},
                              .table = "dup_c",
                              .output_schema = dup_sc}));
  m.EnsureLogicalProperties(gdup);
  const auto& pdup = m.Get(gdup).logical_properties;
  EXPECT_FALSE(pdup.IsNotNull("dup_c.id"));
  EXPECT_FALSE(pdup.IsUniqueOn({"dup_c.id"}));
  EXPECT_FALSE(pdup.AreEqual("dup_c.a", "dup_c.id"));

  // Recursive and unresolved CTE consumers fail closed.
  const GroupId grec = m.EnsureDerivedGroup({"rec_c"}, "rec_cons");
  ASSERT_TRUE(m.AddExpression(
      grec, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                              .children = {gsel},
                              .table = "rec_c",
                              .cte_id = cid_rec}));
  m.EnsureLogicalProperties(grec);
  EXPECT_FALSE(m.Get(grec).logical_properties.IsUniqueOn({"rec_c.id"}));
  EXPECT_FALSE(m.Get(grec).logical_properties.IsNotNull("rec_c.id"));
  EXPECT_FALSE(m.Get(grec).logical_properties.IsConstant("rec_c.c"));

  const GroupId gunres = m.EnsureDerivedGroup({"unres_c"}, "unres_cons");
  ASSERT_TRUE(m.AddExpression(
      gunres, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                                .table = "unres_c",
                                .cte_id = cid_unres}));
  m.EnsureLogicalProperties(gunres);
  EXPECT_FALSE(m.Get(gunres).logical_properties.IsUniqueOn({"unres_c.id"}));

  // OrderDfsa elides Sort over an inlined CTE consumer using remapped FD
  // (c1.id -> c1.a, where c1.a is non-constant), even when wrapped in
  // RelationRenamePlan(Projection(...)), while keeping Sort when shared_cte is
  // true or when the non-constant key c1.a comes first.
  const Plan leaf = std::make_shared<ValuesPlan>(tsc, std::vector<Row>{});
  const Plan sorted_id = std::make_shared<SortPlan>(
      leaf, std::vector<SortKey>{
                SortKey{.expression = ColumnValueExp(ColumnName("t", "id")),
                        .ascending = true,
                        .nulls_first = true}});
  const Plan inner_rn =
      std::make_shared<RelationRenamePlan>(sorted_id, "t$ci1", "t");
  const Plan inner_proj = std::make_shared<ProjectionPlan>(
      inner_rn,
      std::vector<NamedExpression>{
          NamedExpression("id", ColumnValueExp(ColumnName("t$ci1", "id"))),
          NamedExpression("a", ColumnValueExp(ColumnName("t$ci1", "a"))),
          NamedExpression("b", ColumnValueExp(ColumnName("t$ci1", "b"))),
          NamedExpression("c", ColumnValueExp(ColumnName("t$ci1", "c"))),
          NamedExpression("v", ColumnValueExp(ColumnName("t$ci1", "v"))),
          NamedExpression("u", ColumnValueExp(ColumnName("t$ci1", "u")))});
  auto inlined_rn = std::make_shared<RelationRenamePlan>(inner_proj, "c1", "");
  inlined_rn->SetSharedCte(false);
  auto shared_rn = std::make_shared<RelationRenamePlan>(inner_proj, "c2", "");
  shared_rn->SetSharedCte(true);

  const ImplementationRuleSet impl = DefaultImplementationRules();
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const auto run_sort = [&](GroupId child_g, const Plan& child_plan,
                            const std::string& alias, const std::string& col1,
                            const std::string& col2, std::string_view tag) {
    LogicalExpression le{
        .operation = LogicalOperator::kSort,
        .children = {child_g},
        .target_list = {
            NamedExpression(col1, ColumnValueExp(ColumnName(alias, col1))),
            NamedExpression(col2, ColumnValueExp(ColumnName(alias, col2)))},
        .sort_ascending = {true, true},
        .sort_nulls_first = {true, true}};
    const std::vector<BestPlan> ch{BestPlan{
        .plan = child_plan, .estimated_rows = 100.0, .group = child_g}};
    const GroupId sg = m.EnsureDerivedGroup({alias}, tag);
    for (const auto& rule : impl.Rules()) {
      if (rule.Name() == "sort") {
        return rule.Apply(m, sg, le, ch, PhysicalProperties{}, rctx);
      }
    }
    return std::vector<PlanAlternative>{};
  };

  OrderDfsa dfsa;
  OrderDfsa::GroupContext gctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gc1), &inlined_rn->GetSchema(), &gctx);
  const auto c1_id = m.ResolveColumnId(ColumnName("c1", "id"));
  const auto c1_a = m.ResolveColumnId(ColumnName("c1", "a"));
  ASSERT_TRUE(c1_id && c1_a);
  EXPECT_EQ(dfsa.ReduceRequired(
                gctx, dfsa.Intern(std::array<OrderAtom, 2>{
                          {OrderAtom{*c1_id, true, true, Collation::kBinary},
                           OrderAtom{*c1_a, true, true, Collation::kBinary}}})),
            dfsa.Intern(std::array<OrderAtom, 1>{
                {OrderAtom{*c1_id, true, true, Collation::kBinary}}}));

  const auto inl_alts = run_sort(gc1, inlined_rn, "c1", "id", "a", "sort_c1_a");
  ASSERT_EQ(inl_alts.size(), 1U);
  EXPECT_EQ(inl_alts[0].plan.get(), inlined_rn.get());
  EXPECT_DOUBLE_EQ(inl_alts[0].local_cost, 0.0);

  const auto sh_alts = run_sort(gc2, shared_rn, "c2", "id", "a", "sort_c2_a");
  ASSERT_FALSE(sh_alts.empty());
  EXPECT_EQ(sh_alts[0].plan->NodeKind(), PlanKind::kSort);

  // Ordering on non-key `c1.a` first is not satisfied by `c1.id` order, and
  // mismatched target ColumnId fails closed through nested RelationRenamePlan.
  const auto rev_alts =
      run_sort(gc1, inlined_rn, "c1", "a", "id", "sort_c1_rev");
  ASSERT_FALSE(rev_alts.empty());
  EXPECT_NE(rev_alts[0].plan.get(), inlined_rn.get());
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      m, m.Get(gc1), *inlined_rn, ColumnName("c1", "id"), *c1_a));
}

TEST(CascadesTest, LogicalPropertiesAggregationColumnIdAndOrderDfsa) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("s", ValueType::kVarChar), ci_col,
            Column("d", ValueType::kDouble)});

  Memo m;
  m.SetTableSchemas({{"t", tsc}});
  const GroupId gt = m.Build({"t"});

  // Grouped aggregation registers non-shadowing output aliases once per Memo,
  // splits binary vs und:ci dependents, and drops redundant `sum_x` in
  // OrderDfsa even when `plan_sc == nullptr`.
  const GroupId gagg = m.EnsureDerivedGroup({"t"}, "agg_k");
  const Expression sum_x_expr = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression max_ci_expr = AggregateExpressionExp(
      AggregationType::kMax, ColumnValueExp(ColumnName("t", "ci")));
  ASSERT_TRUE(m.AddExpression(
      gagg, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {gt},
                .target_list = {
                    NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
                    NamedExpression("sum_x", sum_x_expr),
                    NamedExpression("max_ci", max_ci_expr)},
                .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  const size_t reg_count_after_first = m.Columns().ColumnCount();
  const auto k_cid = m.ResolveColumnId(ColumnName("t", "k"));
  const auto sum_cid = m.Columns().FindColumn("", "sum_x");
  ASSERT_TRUE(k_cid && sum_cid);
  EXPECT_FALSE(m.Columns().LookupColumn(*sum_cid)->table_occ.Valid());

  // Re-deriving is idempotent and does not inflate ColumnRegistry.
  m.Get(gagg).logical_properties_stale = true;
  m.EnsureLogicalProperties(gagg);
  EXPECT_EQ(m.Columns().ColumnCount(), reg_count_after_first);
  EXPECT_EQ(m.Columns().FindColumn("", "sum_x"), sum_cid);

  // Separate Memo has independent per-Memo ColumnRegistry state.
  Memo other_memo;
  other_memo.SetTableSchemas({{"t", tsc}});
  (void)other_memo.Build({"t"});
  EXPECT_FALSE(other_memo.Columns().FindColumn("", "sum_x").has_value());

  OrderDfsa dfsa;
  OrderDfsa::GroupContext gctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gagg), /*plan_sc=*/nullptr, &gctx);
  const uint32_t s_k = dfsa.Intern(std::array<OrderAtom, 1>{
      {OrderAtom{*k_cid, true, true, Collation::kBinary}}});
  const uint32_t s_k_sum = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*k_cid, true, true, Collation::kBinary},
       OrderAtom{*sum_cid, true, true, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(gctx, s_k_sum), s_k);

  // Shadowing a base column (`SUM(t.x) AS x`) must not attach `t.x` or inflate
  // the registry with an alias for `x`.
  const auto x_cid = m.ResolveColumnId(ColumnName("t", "x"));
  ASSERT_TRUE(x_cid.has_value());
  const GroupId gshadow = m.EnsureDerivedGroup({"t"}, "agg_shadow");
  ASSERT_TRUE(m.AddExpression(
      gshadow,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("x", sum_x_expr)},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  EXPECT_FALSE(m.Get(gshadow).logical_properties.Determines({"t.k"}, {"x"}));
  EXPECT_FALSE(m.Get(gshadow).logical_properties.Determines({"t.k"}, {"t.x"}));

  // ImplSort elides Sort(t.k, sum_x) over StreamAggregate ordered by t.k.
  const Plan leaf = std::make_shared<ValuesPlan>(tsc, std::vector<Row>{});
  const Plan sorted_k = std::make_shared<SortPlan>(
      leaf, std::vector<SortKey>{
                SortKey{.expression = ColumnValueExp(ColumnName("t", "k")),
                        .ascending = true,
                        .nulls_first = true}});
  AggregatePayload payload;
  payload.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName("t", "k")))};
  payload.aggregates = {NamedExpression("sum_x", sum_x_expr),
                        NamedExpression("max_ci", max_ci_expr)};
  const Plan stream_agg = std::make_shared<StreamAggregatePlan>(
      sorted_k, payload, /*order_proven_by_planner=*/true);
  const Plan hash_agg = std::make_shared<HashAggregatePlan>(leaf, payload);
  const ImplementationRuleSet impl = DefaultImplementationRules();
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const auto apply_sort = [&](GroupId cg, const Plan& cp,
                              std::vector<ColumnName> cols,
                              std::string_view tag) {
    LogicalExpression le{.operation = LogicalOperator::kSort, .children = {cg}};
    for (const ColumnName& cn : cols) {
      le.target_list.emplace_back(cn.name, ColumnValueExp(cn));
      le.sort_ascending.push_back(true);
      le.sort_nulls_first.push_back(true);
    }
    const std::vector<BestPlan> ch{
        BestPlan{.plan = cp, .estimated_rows = 100.0, .group = cg}};
    const GroupId sg = m.EnsureDerivedGroup({"t"}, tag);
    for (const auto& rule : impl.Rules()) {
      if (rule.Name() == "sort") {
        return rule.Apply(m, sg, le, ch, PhysicalProperties{}, rctx);
      }
    }
    return std::vector<PlanAlternative>{};
  };
  const auto elided_alts = apply_sort(
      gagg, stream_agg, {ColumnName("t", "k"), ColumnName("", "sum_x")},
      "sort_agg_elide");
  ASSERT_EQ(elided_alts.size(), 1U);
  EXPECT_EQ(elided_alts[0].plan.get(), stream_agg.get());
  EXPECT_DOUBLE_EQ(elided_alts[0].local_cost, 0.0);

  const auto rev_agg_alts = apply_sort(
      gagg, stream_agg, {ColumnName("", "sum_x"), ColumnName("t", "k")},
      "sort_agg_rev");
  ASSERT_FALSE(rev_agg_alts.empty());
  EXPECT_NE(rev_agg_alts[0].plan.get(), stream_agg.get());

  // SearchEngine enforcer drops redundant `sum_x` when sorting HashAggregate.
  {
    Memo em;
    em.SetTableSchemas({{"t", tsc}});
    const GroupId egt = em.Build({"t"});
    const GroupId egagg = em.EnsureDerivedGroup({"t"}, "eagg");
    ASSERT_TRUE(em.AddExpression(
        egagg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {egt},
            .target_list = {
                NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
                NamedExpression("sum_x", sum_x_expr)},
            .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    ImplementationRuleSet custom_impl;
    custom_impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = leaf, .local_cost = 1.0, .estimated_rows = 100.0}};
        },
        LogicalOperator::kScan));
    custom_impl.Add(ImplementationRule(
        "agg", Pattern::Op(LogicalOperator::kAggregation, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = hash_agg, .local_cost = 10.0, .estimated_rows = 50.0}};
        },
        LogicalOperator::kAggregation));
    const RuleSet empty_rules;
    SearchEngine se(std::move(em), empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "k"), ColumnName("", "sum_x")};
    req.sort_ascending = {true, true};
    req.sort_nulls_first = {true, true};
    req.ordering_required = true;
    const auto best = se.Optimize(egagg, req, custom_impl, rctx);
    ASSERT_TRUE(best.has_value());
    ASSERT_EQ(best->plan->NodeKind(), PlanKind::kSort);
    const auto& sp = static_cast<const SortPlan&>(*best->plan);
    EXPECT_EQ(sp.Keys().size(), 1U);
  }

  // Ungrouped scalar aggregation marks output alias constant (not NOT NULL)
  // and elides Sort over HashAggregate.
  const GroupId gscalar = m.EnsureDerivedGroup({"t"}, "agg_scalar");
  ASSERT_TRUE(m.AddExpression(
      gscalar, LogicalExpression{
                   .operation = LogicalOperator::kAggregation,
                   .children = {gt},
                   .target_list = {NamedExpression("total_x", sum_x_expr)}}));
  const auto total_cid = m.Columns().FindColumn("", "total_x");
  ASSERT_TRUE(total_cid.has_value());
  const auto& sp = m.Get(gscalar).logical_properties;
  EXPECT_TRUE(sp.IsConstant("total_x"));
  EXPECT_TRUE(sp.Determines({}, {"total_x"}));
  EXPECT_TRUE(sp.constant_column_ids.Test(total_cid->value));
  EXPECT_FALSE(sp.IsNotNull("total_x"));
  AggregatePayload spayload;
  spayload.aggregates = {NamedExpression("total_x", sum_x_expr)};
  const Plan scalar_agg = std::make_shared<HashAggregatePlan>(leaf, spayload);
  const auto scalar_sort_alts = apply_sort(
      gscalar, scalar_agg, {ColumnName("", "total_x")}, "sort_scalar_elide");
  ASSERT_EQ(scalar_sort_alts.size(), 1U);
  EXPECT_EQ(scalar_sort_alts[0].plan.get(), scalar_agg.get());

  // und:ci group key: GROUP BY folds t.ci under und:ci, so t.ci (und:ci)
  // determines binary sum_x_ci, while min_ci_g keeps dep_collation = und:ci
  // (binary tie-breaker on min_ci_g is retained; und:ci is dropped). Use
  // distinct aliases per aggregation group so each remains unambiguous.
  const GroupId gci = m.EnsureDerivedGroup({"t"}, "agg_ci");
  ASSERT_TRUE(m.AddExpression(
      gci, LogicalExpression{
               .operation = LogicalOperator::kAggregation,
               .children = {gt},
               .target_list = {
                   NamedExpression("ci", ColumnValueExp(ColumnName("t", "ci"))),
                   NamedExpression("sum_x_ci", sum_x_expr),
                   NamedExpression("min_ci_g", max_ci_expr)},
               .grouping_sets = {ColumnValueExp(ColumnName("t", "ci"))}}));
  const auto ci_cid = m.ResolveColumnId(ColumnName("t", "ci"));
  const auto sum_ci_cid = m.Columns().FindColumn("", "sum_x_ci");
  const auto min_ci_g_cid = m.Columns().FindColumn("", "min_ci_g");
  ASSERT_TRUE(ci_cid && sum_ci_cid && min_ci_g_cid);
  OrderDfsa::GroupContext ci_ctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gci), nullptr, &ci_ctx);
  const uint32_t s_ci_only = dfsa.Intern(std::array<OrderAtom, 1>{
      {OrderAtom{*ci_cid, true, true, Collation::kCaseInsensitive}}});
  const uint32_t s_ci_sum = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*ci_cid, true, true, Collation::kCaseInsensitive},
       OrderAtom{*sum_ci_cid, true, true, Collation::kBinary}}});
  const uint32_t s_ci_min_bin = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*ci_cid, true, true, Collation::kCaseInsensitive},
       OrderAtom{*min_ci_g_cid, true, true, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(ci_ctx, s_ci_sum), s_ci_only);
  EXPECT_EQ(dfsa.ReduceRequired(ci_ctx, s_ci_min_bin), s_ci_min_bin);

  // Binary key sorted under und:ci, DOUBLE group key, UNION ALL (expanded
  // GROUPING SETS), and mismatched grouping.
  const GroupId gs = m.EnsureDerivedGroup({"t"}, "agg_s");
  ASSERT_TRUE(m.AddExpression(
      gs, LogicalExpression{
              .operation = LogicalOperator::kAggregation,
              .children = {gt},
              .target_list = {
                  NamedExpression("s", ColumnValueExp(ColumnName("t", "s"))),
                  NamedExpression("sum_x_s", sum_x_expr),
                  NamedExpression("max_ci_s", max_ci_expr)},
              .grouping_sets = {ColumnValueExp(ColumnName("t", "s"))}}));
  const auto s_cid = m.ResolveColumnId(ColumnName("t", "s"));
  const auto sum_s_cid = m.Columns().FindColumn("", "sum_x_s");
  const auto max_ci_s_cid = m.Columns().FindColumn("", "max_ci_s");
  ASSERT_TRUE(s_cid && sum_s_cid && max_ci_s_cid);
  OrderDfsa::GroupContext s_ctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gs), nullptr, &s_ctx);
  const uint32_t s_bin_s_sum = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*s_cid, true, true, Collation::kBinary},
       OrderAtom{*sum_s_cid, true, true, Collation::kBinary}}});
  const uint32_t s_bin_s = dfsa.Intern(std::array<OrderAtom, 1>{
      {OrderAtom{*s_cid, true, true, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(s_ctx, s_bin_s_sum), s_bin_s);
  const uint32_t s_ci_req_sum = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*s_cid, true, true, Collation::kCaseInsensitive},
       OrderAtom{*sum_s_cid, true, true, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(s_ctx, s_ci_req_sum), s_ci_req_sum);
  // Binary LHS -> und:ci RHS must keep det_collation = kBinary so coarse
  // und:ci ordering on `s` never drops `max_ci_s`.
  const uint32_t s_ci_req_max_ci = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*s_cid, true, true, Collation::kCaseInsensitive},
       OrderAtom{*max_ci_s_cid, false, false, Collation::kCaseInsensitive}}});
  const uint32_t s_bin_req_max_ci = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*s_cid, true, true, Collation::kBinary},
       OrderAtom{*max_ci_s_cid, false, false, Collation::kCaseInsensitive}}});
  const uint32_t s_bin_req_max_bin = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*s_cid, true, true, Collation::kBinary},
       OrderAtom{*max_ci_s_cid, false, false, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(s_ctx, s_ci_req_max_ci), s_ci_req_max_ci);
  EXPECT_EQ(dfsa.ReduceRequired(s_ctx, s_bin_req_max_ci), s_bin_s);
  EXPECT_EQ(dfsa.ReduceRequired(s_ctx, s_bin_req_max_bin), s_bin_req_max_bin);

  const GroupId gd = m.EnsureDerivedGroup({"t"}, "agg_d");
  ASSERT_TRUE(m.AddExpression(
      gd, LogicalExpression{
              .operation = LogicalOperator::kAggregation,
              .children = {gt},
              .target_list = {
                  NamedExpression("d", ColumnValueExp(ColumnName("t", "d"))),
                  NamedExpression("sum_x", sum_x_expr)},
              .grouping_sets = {ColumnValueExp(ColumnName("t", "d"))}}));
  EXPECT_TRUE(m.Get(gd).logical_properties.functional_dependencies.empty());

  const GroupId gua = m.EnsureDerivedGroup({"t"}, "agg_gsets_ua");
  ASSERT_TRUE(m.AddExpression(
      gua, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                             .children = {gagg, gagg}}));
  EXPECT_TRUE(m.Get(gua).logical_properties.functional_dependencies.empty());

  const GroupId gmis = m.EnsureDerivedGroup({"t"}, "agg_mismatch");
  ASSERT_TRUE(m.AddExpression(
      gmis, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {gt},
                .target_list = {
                    NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
                    NamedExpression("sum_x", sum_x_expr)},
                .partition_by = {ColumnValueExp(ColumnName("t", "x"))},
                .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  EXPECT_TRUE(m.Get(gmis).logical_properties.functional_dependencies.empty());

  if (!GoogleSqlFrontend::Available()) {
    return;
  }
  auto db = Database::Create("agg_fd_od_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  engine.SetBypassPlanCache(true);
  engine.SetBypassTemplateCache(true);
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << "\n" << engine.LastError();
    std::vector<Row> rows;
    if (prep.HasValue()) {
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
      }
    }
    return rows;
  };
  {
    TransactionContext ctx = db->BeginContext();
    (void)run(ctx,
              "CREATE TABLE ag (k INT64, x INT64, s STRING, "
              "ci STRING COLLATE 'und:ci')");
    (void)run(ctx,
              "INSERT INTO ag VALUES (1, 10, 'A', 'A'), (1, 5, 'a', 'a'), "
              "(NULL, 7, 'a', 'a'), (2, 100, 'b', 'b')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  // Binary GROUP BY s yields ('A', 10) and ('a', 12); ORDER BY s COLLATE
  // 'und:ci', sum_x DESC must put ('a', 12) before ('A', 10).
  const auto r_ci_tie = run(ctx,
                            "SELECT s, SUM(x) AS sum_x FROM ag GROUP BY s "
                            "ORDER BY s COLLATE 'und:ci' ASC, sum_x DESC");
  ASSERT_EQ(r_ci_tie.size(), 3U);
  EXPECT_EQ(r_ci_tie[0][0], Value("a"));
  EXPECT_EQ(r_ci_tie[0][1], Value(int64_t{12}));
  EXPECT_EQ(r_ci_tie[1][0], Value("A"));
  EXPECT_EQ(r_ci_tie[1][1], Value(int64_t{10}));

  // GROUPING SETS ((k), ()) yields two NULL-key rows (7 and 122); ORDER BY k,
  // sum_x DESC must order 122 before 7.
  const auto r_gs =
      run(ctx,
          "SELECT k, SUM(x) AS sum_x FROM ag GROUP BY GROUPING SETS ((k), ()) "
          "ORDER BY k ASC NULLS FIRST, sum_x DESC");
  ASSERT_EQ(r_gs.size(), 4U);
  EXPECT_TRUE(r_gs[0][0].IsNull());
  EXPECT_EQ(r_gs[0][1], Value(int64_t{122}));
  EXPECT_TRUE(r_gs[1][0].IsNull());
  EXPECT_EQ(r_gs[1][1], Value(int64_t{7}));

  // Standard GROUP BY k ORDER BY k, sum_x preserves exact grouped totals.
  const auto r_k = run(
      ctx,
      "SELECT k, SUM(x) AS sum_x FROM ag GROUP BY k ORDER BY k ASC, sum_x ASC");
  ASSERT_EQ(r_k.size(), 3U);
  EXPECT_TRUE(r_k[0][0].IsNull());
  EXPECT_EQ(r_k[0][1], Value(int64_t{7}));
  EXPECT_EQ(r_k[1][0], Value(int64_t{1}));
  EXPECT_EQ(r_k[1][1], Value(int64_t{15}));
  EXPECT_EQ(r_k[2][0], Value(int64_t{2}));
  EXPECT_EQ(r_k[2][1], Value(int64_t{100}));
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, LogicalPropertiesJoinFdAndCkPropagationAndOrderDfsa) {
  auto eq_cols = [](std::string_view l, std::string_view r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  auto is_ndf_cols = [](std::string_view l, std::string_view r) {
    return BinaryExpressionExp(ColumnValueExp(l),
                               BinaryOperation::kIsNotDistinctFrom,
                               ColumnValueExp(r));
  };
  Column r_ci("ci", ValueType::kVarChar);
  r_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema lsc(
      "l",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("fk", ValueType::kInt64), Column("x", ValueType::kInt64),
       Column("non_key", ValueType::kInt64)});
  const Schema rsc(
      "r",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("fk", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("non_key", ValueType::kInt64),
       Column("u", ValueType::kInt64, Constraint(Constraint::kUnique)), r_ci});

  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const GroupId gr_const = m.EnsureDerivedGroup({"r"}, "r_const");
  ASSERT_TRUE(m.AddExpression(
      gr_const,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {gr},
                        .predicate = EqExp("r.c", Value(int64_t{5}))}));

  const auto has_direct_fd = [](const LogicalProperties& lp,
                                const std::string& det,
                                const std::string& dep) {
    return std::ranges::any_of(lp.functional_dependencies, [&](const auto& fd) {
      return fd.determinant == std::unordered_set<std::string>{det} &&
             fd.dependent.contains(dep);
    });
  };

  // 1. kCrossJoin: union of FDs, CK = ck_L U ck_R (never ck_L alone), capped.
  const GroupId gcross = m.EnsureDerivedGroup({"l", "r"}, "cross_lr");
  ASSERT_TRUE(m.AddExpression(
      gcross, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                .children = {gl, gr}}));
  const auto& pc = m.Get(gcross).logical_properties;
  EXPECT_TRUE(pc.Determines({"l.id"}, {"l.x"}));
  EXPECT_TRUE(pc.Determines({"r.id"}, {"r.v"}));
  EXPECT_FALSE(pc.IsUniqueOn({"l.id"}));
  EXPECT_FALSE(pc.IsUniqueOn({"r.id"}));
  EXPECT_TRUE(pc.IsUniqueOn({"l.id", "r.id"}));
  {
    std::vector<Column> many_cols;
    for (int i = 0; i < 6; ++i) {
      Column col("k" + std::to_string(i), ValueType::kInt64,
                 Constraint(Constraint::kUnique));
      col.SetNotNull(true);
      many_cols.push_back(std::move(col));
    }
    const Schema msc("m", many_cols);
    Memo cm;
    cm.SetTableSchemas({{"m1", msc}, {"m2", msc}});
    (void)cm.Build({"m1", "m2"});
    const GroupId gx = cm.EnsureDerivedGroup({"m1", "m2"}, "cross_cap");
    ASSERT_TRUE(cm.AddExpression(
        gx, LogicalExpression{
                .operation = LogicalOperator::kCrossJoin,
                .children = {cm.EnsureGroup({"m1"}), cm.EnsureGroup({"m2"})}}));
    EXPECT_LE(cm.Get(gx).logical_properties.candidate_keys.size(), 16U);
    EXPECT_EQ(cm.Get(gx).logical_properties.candidate_keys.size(), 16U);
  }

  // 2. LEFT OUTER on PK without residual.
  const GroupId gloj = m.EnsureDerivedGroup({"l", "r"}, "loj_pk");
  ASSERT_TRUE(m.AddExpression(
      gloj, Memo::NewOuterJoin(gl, gr_const, eq_cols("l.fk", "r.id"), 0)));
  const auto& ploj = m.Get(gloj).logical_properties;
  EXPECT_TRUE(ploj.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(ploj.IsNotNull("l.id"));
  EXPECT_FALSE(ploj.IsNotNull("r.id"));
  EXPECT_FALSE(ploj.IsConstant("r.c"));
  EXPECT_FALSE(has_direct_fd(ploj, "r.id", "r.v"));
  EXPECT_TRUE(ploj.Determines({"l.id"}, {"l.x"}));
  EXPECT_TRUE(ploj.Determines({"l.id"}, {"r.v"}));
  EXPECT_TRUE(ploj.Determines({"l.fk"}, {"r.v"}));

  // Verify binary r.v FD is not downgraded by sibling r.ci.
  const auto l_fk_cid = m.ResolveColumnId(ColumnName("l", "fk"));
  const auto r_v_cid = m.ResolveColumnId(ColumnName("r", "v"));
  ASSERT_TRUE(l_fk_cid && r_v_cid);
  OrderDfsa dfsa;
  OrderDfsa::GroupContext loj_ctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gloj), nullptr, &loj_ctx);
  const uint32_t s_lfk = dfsa.Intern(std::array<OrderAtom, 1>{
      {OrderAtom{*l_fk_cid, true, true, Collation::kBinary}}});
  const uint32_t s_lfk_rv = dfsa.Intern(std::array<OrderAtom, 2>{
      {OrderAtom{*l_fk_cid, true, true, Collation::kBinary},
       OrderAtom{*r_v_cid, true, true, Collation::kBinary}}});
  EXPECT_EQ(dfsa.ReduceRequired(loj_ctx, s_lfk_rv), s_lfk);

  // LEFT OUTER on nullable UNIQUE: `=` is null-rejecting (safe), IS NOT
  // DISTINCT FROM is not (fails closed).
  const GroupId gloj_u = m.EnsureDerivedGroup({"l", "r"}, "loj_u_eq");
  ASSERT_TRUE(m.AddExpression(
      gloj_u, Memo::NewOuterJoin(gl, gr, eq_cols("l.fk", "r.u"), 0)));
  EXPECT_TRUE(m.Get(gloj_u).logical_properties.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(m.Get(gloj_u).logical_properties.Determines({"l.fk"}, {"r.v"}));

  const GroupId gloj_u_ns = m.EnsureDerivedGroup({"l", "r"}, "loj_u_ns");
  ASSERT_TRUE(m.AddExpression(
      gloj_u_ns, Memo::NewOuterJoin(gl, gr, is_ndf_cols("l.fk", "r.u"), 0)));
  EXPECT_FALSE(m.Get(gloj_u_ns).logical_properties.IsUniqueOn({"l.id"}));
  EXPECT_FALSE(
      m.Get(gloj_u_ns).logical_properties.Determines({"l.fk"}, {"r.v"}));
  EXPECT_FALSE(
      m.Get(gloj_u_ns).logical_properties.Determines({"l.id"}, {"r.v"}));

  const GroupId gloj_pk_ns = m.EnsureDerivedGroup({"l", "r"}, "loj_pk_ns");
  ASSERT_TRUE(m.AddExpression(
      gloj_pk_ns, Memo::NewOuterJoin(gl, gr, is_ndf_cols("l.fk", "r.id"), 0)));
  EXPECT_TRUE(m.Get(gloj_pk_ns).logical_properties.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(
      m.Get(gloj_pk_ns).logical_properties.Determines({"l.fk"}, {"r.v"}));

  // LEFT OUTER with residual: l.id -> r.v still holds, l.fk -> r.v does NOT.
  const Expression res_pred = CombineConjuncts(
      {eq_cols("l.fk", "r.id"),
       BinaryExpressionExp(ColumnValueExp("l.x"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(int64_t{0})))});
  const GroupId gloj_res = m.EnsureDerivedGroup({"l", "r"}, "loj_res");
  ASSERT_TRUE(
      m.AddExpression(gloj_res, Memo::NewOuterJoin(gl, gr, res_pred, 0)));
  const auto& ploj_res = m.Get(gloj_res).logical_properties;
  EXPECT_TRUE(ploj_res.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(ploj_res.Determines({"l.id"}, {"r.v"}));
  EXPECT_FALSE(ploj_res.Determines({"l.fk"}, {"r.v"}));

  // LEFT OUTER on non-key right column: l.id -> l.x holds, no CK or r.* FD.
  const GroupId gloj_nk = m.EnsureDerivedGroup({"l", "r"}, "loj_nk");
  ASSERT_TRUE(m.AddExpression(
      gloj_nk, Memo::NewOuterJoin(gl, gr, eq_cols("l.fk", "r.non_key"), 0)));
  const auto& ploj_nk = m.Get(gloj_nk).logical_properties;
  EXPECT_TRUE(ploj_nk.Determines({"l.id"}, {"l.x"}));
  EXPECT_FALSE(ploj_nk.IsUniqueOn({"l.id"}));
  EXPECT_FALSE(ploj_nk.Determines({"l.id"}, {"r.v"}));
  EXPECT_FALSE(ploj_nk.Determines({"l.fk"}, {"r.v"}));

  // RIGHT OUTER symmetric mirror (with and without residual).
  const GroupId groj = m.EnsureDerivedGroup({"l", "r"}, "roj_pk");
  ASSERT_TRUE(m.AddExpression(
      groj, Memo::NewOuterJoin(gl, gr, eq_cols("r.fk", "l.id"), 1)));
  const auto& proj = m.Get(groj).logical_properties;
  EXPECT_TRUE(proj.IsUniqueOn({"r.id"}));
  EXPECT_TRUE(proj.IsNotNull("r.id"));
  EXPECT_FALSE(proj.IsNotNull("l.id"));
  EXPECT_FALSE(has_direct_fd(proj, "l.id", "l.x"));
  EXPECT_TRUE(proj.Determines({"r.id"}, {"r.v"}));
  EXPECT_TRUE(proj.Determines({"r.id"}, {"l.x"}));
  EXPECT_TRUE(proj.Determines({"r.fk"}, {"l.x"}));

  const Expression r_res_pred = CombineConjuncts(
      {eq_cols("r.fk", "l.id"),
       BinaryExpressionExp(ColumnValueExp("r.v"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(int64_t{0})))});
  const GroupId groj_res = m.EnsureDerivedGroup({"l", "r"}, "roj_res");
  ASSERT_TRUE(
      m.AddExpression(groj_res, Memo::NewOuterJoin(gl, gr, r_res_pred, 1)));
  EXPECT_TRUE(m.Get(groj_res).logical_properties.IsUniqueOn({"r.id"}));
  EXPECT_TRUE(m.Get(groj_res).logical_properties.Determines({"r.id"}, {"l.x"}));
  EXPECT_FALSE(
      m.Get(groj_res).logical_properties.Determines({"r.fk"}, {"l.x"}));

  // FULL OUTER: neither side's FDs, NOT NULLs, or constants propagate.
  const GroupId gfoj = m.EnsureDerivedGroup({"l", "r"}, "foj_pk");
  ASSERT_TRUE(m.AddExpression(
      gfoj, Memo::NewOuterJoin(gl, gr_const, eq_cols("l.id", "r.id"), 2)));
  const auto& pfoj = m.Get(gfoj).logical_properties;
  EXPECT_TRUE(pfoj.functional_dependencies.empty());
  EXPECT_FALSE(pfoj.IsNotNull("l.id"));
  EXPECT_FALSE(pfoj.IsNotNull("r.id"));
  EXPECT_FALSE(pfoj.IsConstant("r.c"));

  // 3. kMark and kSingle (on kJoin).
  const GroupId gmark = m.EnsureDerivedGroup({"l", "r"}, "join_mark");
  ASSERT_TRUE(m.AddExpression(
      gmark,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {gl, gr},
                        .join_type = static_cast<uint8_t>(JoinKind::kMark)}));
  EXPECT_TRUE(m.Get(gmark).logical_properties.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(m.Get(gmark).logical_properties.Determines({"l.id"}, {"l.x"}));
  EXPECT_FALSE(m.Get(gmark).logical_properties.Determines({"l.id"}, {"r.v"}));

  const GroupId gsingle = m.EnsureDerivedGroup({"l", "r"}, "join_single");
  ASSERT_TRUE(m.AddExpression(
      gsingle,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {gl, gr},
                        .predicate = res_pred,
                        .join_type = static_cast<uint8_t>(JoinKind::kSingle)}));
  const auto& psing = m.Get(gsingle).logical_properties;
  EXPECT_TRUE(psing.IsUniqueOn({"l.id"}));
  EXPECT_TRUE(psing.Determines({"l.id"}, {"l.x"}));
  EXPECT_TRUE(psing.Determines({"l.id"}, {"r.v"}));
  EXPECT_FALSE(psing.IsNotNull("r.id"));

  // 4. kApply across join kinds.
  for (const JoinKind jk :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti,
        JoinKind::kMark, JoinKind::kSingle, JoinKind::kInner,
        JoinKind::kLeftOuter, JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    const GroupId gap = m.EnsureDerivedGroup(
        {"l", "r"}, "apply_fd_" + std::to_string(static_cast<unsigned>(jk)));
    ASSERT_TRUE(m.AddExpression(
        gap, LogicalExpression{.operation = LogicalOperator::kApply,
                               .children = {gl, gr},
                               .join_type = static_cast<uint8_t>(jk)}));
    const auto& pa = m.Get(gap).logical_properties;
    const bool left_preserved =
        jk != JoinKind::kRightOuter && jk != JoinKind::kFullOuter;
    const bool keeps_ck =
        IsSemiOrAntiJoinKind(jk) || IsMarkOrSingleJoinKind(jk);
    EXPECT_EQ(pa.Determines({"l.id"}, {"l.x"}), left_preserved)
        << static_cast<unsigned>(jk);
    EXPECT_EQ(pa.IsUniqueOn({"l.id"}), keeps_ck) << static_cast<unsigned>(jk);
    EXPECT_EQ(pa.Determines({"l.id"}, {"r.v"}), jk == JoinKind::kSingle)
        << static_cast<unsigned>(jk);
  }

  // 5. OrderDfsa Sort elimination over MergeJoinPlan (LEFT OUTER): elides
  // Sort(l.fk, r.v) without residual, keeps Sort with residual.
  const Plan l_leaf = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan r_leaf = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Plan l_sorted = std::make_shared<SortPlan>(
      l_leaf, std::vector<SortKey>{
                  SortKey{.expression = ColumnValueExp(ColumnName("l", "fk")),
                          .ascending = true,
                          .nulls_first = true}});
  const Plan r_sorted = std::make_shared<SortPlan>(
      r_leaf, std::vector<SortKey>{
                  SortKey{.expression = ColumnValueExp(ColumnName("r", "id")),
                          .ascending = true,
                          .nulls_first = true}});
  const Plan mj_loj = std::make_shared<MergeJoinPlan>(
      l_sorted, std::vector<ColumnName>{ColumnName("l", "fk")}, r_sorted,
      std::vector<ColumnName>{ColumnName("r", "id")}, JoinKind::kLeftOuter);
  const ImplementationRuleSet impl = DefaultImplementationRules();
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const auto apply_join_sort = [&](GroupId jg, std::string_view tag) {
    LogicalExpression le{
        .operation = LogicalOperator::kSort,
        .children = {jg},
        .target_list = {
            NamedExpression("fk", ColumnValueExp(ColumnName("l", "fk"))),
            NamedExpression("v", ColumnValueExp(ColumnName("r", "v")))},
        .sort_ascending = {true, true},
        .sort_nulls_first = {true, true}};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = mj_loj, .estimated_rows = 100.0, .group = jg}};
    const GroupId sg = m.EnsureDerivedGroup({"l", "r"}, tag);
    for (const auto& rule : impl.Rules()) {
      if (rule.Name() == "sort") {
        return rule.Apply(m, sg, le, ch, PhysicalProperties{}, rctx);
      }
    }
    return std::vector<PlanAlternative>{};
  };
  const auto no_res_alts = apply_join_sort(gloj, "sort_loj_elide");
  ASSERT_EQ(no_res_alts.size(), 1U);
  EXPECT_EQ(no_res_alts[0].plan.get(), mj_loj.get());
  EXPECT_DOUBLE_EQ(no_res_alts[0].local_cost, 0.0);

  const auto with_res_alts = apply_join_sort(gloj_res, "sort_loj_keep");
  ASSERT_FALSE(with_res_alts.empty());
  for (const auto& alt : with_res_alts) {
    EXPECT_NE(alt.plan.get(), mj_loj.get());
  }

  // 6. Live SQL ORDER BY tie parity.
  if (!GoogleSqlFrontend::Available()) {
    return;
  }
  auto db = Database::Create("join_fd_od_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  engine.SetBypassPlanCache(true);
  engine.SetBypassTemplateCache(true);
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << "\n" << engine.LastError();
    std::vector<Row> rows;
    if (prep.HasValue()) {
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
      }
    }
    return rows;
  };
  {
    TransactionContext ctx = db->BeginContext();
    (void)run(ctx, "CREATE TABLE jl (id INT64 PRIMARY KEY, fk INT64, x INT64)");
    (void)run(ctx, "CREATE TABLE jr (id INT64 PRIMARY KEY, u INT64, v INT64)");
    (void)run(ctx, "CREATE UNIQUE INDEX idx_jr_u ON jr (u)");
    (void)run(ctx, "CREATE INDEX idx_jl_fk ON jl (fk)");
    (void)run(ctx,
              "INSERT INTO jl VALUES (1, 10, 1), (2, 10, -1), (3, NULL, 1)");
    (void)run(ctx,
              "INSERT INTO jr VALUES (10, 10, 50), (20, NULL, 100), "
              "(30, NULL, 200)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  // Residual turns row (2, 10, -1) into NULL-pad: r.v NULLS FIRST must put
  // NULL before 50.
  const auto r_res =
      run(ctx,
          "SELECT jl.id, jl.fk, jr.v FROM jl LEFT JOIN jr "
          "ON jl.fk = jr.id AND jl.x > 0 "
          "ORDER BY jl.fk ASC NULLS FIRST, jr.v ASC NULLS FIRST");
  ASSERT_EQ(r_res.size(), 3U);
  EXPECT_EQ(r_res[0][0], Value(int64_t{3}));
  EXPECT_TRUE(r_res[0][2].IsNull());
  EXPECT_EQ(r_res[1][0], Value(int64_t{2}));
  EXPECT_TRUE(r_res[1][2].IsNull());
  EXPECT_EQ(r_res[2][0], Value(int64_t{1}));
  EXPECT_EQ(r_res[2][2], Value(int64_t{50}));

  // Same query with r.v DESC NULLS LAST must flip (1, 50) before (2, NULL).
  const auto r_res_desc =
      run(ctx,
          "SELECT jl.id, jl.fk, jr.v FROM jl LEFT JOIN jr "
          "ON jl.fk = jr.id AND jl.x > 0 "
          "ORDER BY jl.fk ASC NULLS FIRST, jr.v DESC NULLS LAST");
  ASSERT_EQ(r_res_desc.size(), 3U);
  EXPECT_EQ(r_res_desc[1][0], Value(int64_t{1}));
  EXPECT_EQ(r_res_desc[1][2], Value(int64_t{50}));
  EXPECT_EQ(r_res_desc[2][0], Value(int64_t{2}));
  EXPECT_TRUE(r_res_desc[2][2].IsNull());

  // IS NOT DISTINCT FROM on nullable UNIQUE r.u matches both NULL rows for
  // jl.id = 3; ORDER BY jl.id, jr.v DESC must keep 200 before 100.
  const auto r_ns = run(ctx,
                        "SELECT jl.id, jr.v FROM jl LEFT JOIN jr "
                        "ON jl.fk IS NOT DISTINCT FROM jr.u "
                        "WHERE jl.id = 3 ORDER BY jl.id ASC, jr.v DESC");
  ASSERT_EQ(r_ns.size(), 2U);
  EXPECT_EQ(r_ns[0][1], Value(int64_t{200}));
  EXPECT_EQ(r_ns[1][1], Value(int64_t{100}));

  // FULL OUTER JOIN: unmatched jr rows NULL-pad jl.fk and jl.x; ORDER BY
  // jl.fk NULLS FIRST, jr.v DESC preserves tie ordering among NULL jl.fk rows.
  const auto r_foj =
      run(ctx,
          "SELECT jl.fk, jr.v FROM jl FULL OUTER JOIN jr ON jl.fk = jr.id "
          "ORDER BY jl.fk ASC NULLS FIRST, jr.v DESC NULLS LAST");
  ASSERT_EQ(r_foj.size(), 5U);
  EXPECT_TRUE(r_foj[0][0].IsNull());
  EXPECT_EQ(r_foj[0][1], Value(int64_t{200}));
  EXPECT_TRUE(r_foj[1][0].IsNull());
  EXPECT_EQ(r_foj[1][1], Value(int64_t{100}));
  EXPECT_TRUE(r_foj[2][0].IsNull());
  EXPECT_TRUE(r_foj[2][1].IsNull());
  EXPECT_EQ(r_foj[3][0], Value(int64_t{10}));
  EXPECT_EQ(r_foj[3][1], Value(int64_t{50}));
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, FdCollationDoesNotDowngradeDeterminantFromDependent) {
  Column r_ci("ci", ValueType::kVarChar);
  r_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema lsc("l", {Column("s", ValueType::kVarChar,
                                Constraint(Constraint::kPrimaryKey)),
                         r_ci});
  const Schema rsc("r", {Column("id", ValueType::kVarChar,
                                Constraint(Constraint::kPrimaryKey)),
                         r_ci, Column("v", ValueType::kInt64)});

  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const GroupId gloj = m.EnsureDerivedGroup({"l", "r"}, "loj_s_ci");
  ASSERT_TRUE(m.AddExpression(
      gloj, Memo::NewOuterJoin(gl, gr,
                               BinaryExpressionExp(ColumnValueExp("l.s"),
                                                   BinaryOperation::kEquals,
                                                   ColumnValueExp("r.id")),
                               0)));

  const auto l_s = m.ResolveColumnId(ColumnName("l", "s"));
  const auto l_ci = m.ResolveColumnId(ColumnName("l", "ci"));
  const auto r_ci_id = m.ResolveColumnId(ColumnName("r", "ci"));
  const auto r_v = m.ResolveColumnId(ColumnName("r", "v"));
  ASSERT_TRUE(l_s && l_ci && r_ci_id && r_v);

  // Unknown-collation determinant and mixed (und:ci, binary) determinant must
  // both fail closed to det_collation = kBinary.
  const plan_ir::ColumnId unk_id = m.MutableColumns().RegisterSynthetic("unk");
  m.Get(gloj).logical_properties.functional_dependencies.push_back(
      FunctionalDependency{.determinant = {"unk"},
                           .dependent = {"r.ci"},
                           .determinant_ids = {unk_id},
                           .dependent_ids = {*r_ci_id}});
  m.Get(gloj).logical_properties.functional_dependencies.push_back(
      FunctionalDependency{.determinant = {"l.ci", "l.s"},
                           .dependent = {"r.v"},
                           .determinant_ids = {*l_ci, *l_s},
                           .dependent_ids = {*r_v}});

  OrderDfsa dfsa;
  OrderDfsa::GroupContext ctx;
  PopulateOrderDfsaGroupContext(m, m.Get(gloj), nullptr, &ctx);

  const uint32_t ls_ci_rci_ci = dfsa.Intern(std::vector<OrderAtom>{
      {*l_s, true, true, Collation::kCaseInsensitive},
      {*r_ci_id, false, false, Collation::kCaseInsensitive}});
  const uint32_t ls_bin = dfsa.Intern(
      std::vector<OrderAtom>{{*l_s, true, true, Collation::kBinary}});
  const uint32_t ls_bin_rci_ci = dfsa.Intern(std::vector<OrderAtom>{
      {*l_s, true, true, Collation::kBinary},
      {*r_ci_id, false, false, Collation::kCaseInsensitive}});
  const uint32_t unk_ci_rci_ci = dfsa.Intern(std::vector<OrderAtom>{
      {unk_id, true, true, Collation::kCaseInsensitive},
      {*r_ci_id, false, false, Collation::kCaseInsensitive}});
  const uint32_t mix_ci_rv = dfsa.Intern(
      std::vector<OrderAtom>{{*l_ci, true, true, Collation::kCaseInsensitive},
                             {*l_s, true, true, Collation::kCaseInsensitive},
                             {*r_v, false, false, Collation::kBinary}});

  EXPECT_EQ(dfsa.ReduceRequired(ctx, ls_ci_rci_ci), ls_ci_rci_ci);
  EXPECT_EQ(dfsa.ReduceRequired(ctx, ls_bin_rci_ci), ls_bin);
  EXPECT_EQ(dfsa.ReduceRequired(ctx, unk_ci_rci_ci), unk_ci_rci_ci);
  EXPECT_EQ(dfsa.ReduceRequired(ctx, mix_ci_rv), mix_ci_rv);

  if (!GoogleSqlFrontend::Available()) {
    return;
  }
  auto db = Database::Create("fd_coll_dir_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  engine.SetBypassPlanCache(true);
  engine.SetBypassTemplateCache(true);
  auto run = [&](TransactionContext& tc, const std::string& sql) {
    StatusOr<Executor> prep = engine.Prepare(tc, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << "\n" << engine.LastError();
    std::vector<Row> rows;
    if (prep.HasValue()) {
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
      }
    }
    return rows;
  };
  {
    TransactionContext tc = db->BeginContext();
    (void)run(
        tc, "CREATE TABLE fc (s STRING, ci STRING COLLATE 'und:ci', x INT64)");
    (void)run(
        tc,
        "INSERT INTO fc VALUES ('A', 'a', 10), ('a', 'Z', 5), ('b', 'm', 1)");
    ASSERT_SUCCESS(tc.PreCommit());
  }
  TransactionContext tc = db->BeginContext();
  const auto r_min =
      run(tc,
          "SELECT s, MIN(ci) AS min_ci FROM fc GROUP BY s "
          "ORDER BY s COLLATE 'und:ci' ASC, min_ci COLLATE 'und:ci' DESC");
  ASSERT_EQ(r_min.size(), 3U);
  EXPECT_EQ(r_min[0][0], Value("a"));
  EXPECT_EQ(r_min[0][1], Value("Z"));
  EXPECT_EQ(r_min[1][0], Value("A"));
  EXPECT_EQ(r_min[1][1], Value("a"));

  const auto r_ci_grp = run(tc,
                            "SELECT ci, SUM(x) AS sum_x FROM fc GROUP BY ci "
                            "ORDER BY ci COLLATE 'und:ci' ASC, sum_x DESC");
  ASSERT_EQ(r_ci_grp.size(), 3U);
  EXPECT_EQ(r_ci_grp[0][1], Value(int64_t{10}));
  EXPECT_EQ(r_ci_grp[1][1], Value(int64_t{1}));
  EXPECT_EQ(r_ci_grp[2][1], Value(int64_t{5}));
  ASSERT_SUCCESS(tc.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, AggregationAliasedKeyAndCteConsumerSchemaCollision) {
  Column only_t("only_t", ValueType::kInt64);
  only_t.SetNotNull(true);
  const Schema tsc(
      "t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
       Column("y", ValueType::kInt64), only_t});
  // `r.id` is nullable and carries no properties in `sp`.
  const Schema rsc(
      "r", {Column("id", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema c_agg_sc(
      "c_agg", {Column("a", ValueType::kInt64), Column("k", ValueType::kInt64),
                Column("sum_y", ValueType::kInt64)});
  const Schema c_join_sc("c_join", {Column("id", ValueType::kInt64),
                                    Column("only_t", ValueType::kInt64)});

  Memo m;
  m.SetTableSchemas({{"t", tsc}, {"r", rsc}});
  (void)m.Build({"t", "r"});
  ASSERT_TRUE(m.RegisterAuxRelation("c_agg"));
  ASSERT_TRUE(m.RegisterAuxRelation("c_join"));
  const GroupId gt = m.EnsureGroup({"t"});
  const GroupId gr = m.EnsureGroup({"r"});
  const Expression sum_x = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression sum_y = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "y")));

  // (a) `t.k AS a, SUM(t.x) AS k, SUM(t.y) AS sum_y`: raw `t.k` must not leak.
  const GroupId gagg = m.EnsureDerivedGroup({"t"}, "agg_rename_k");
  ASSERT_TRUE(m.AddExpression(
      gagg,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("k", sum_x), NamedExpression("sum_y", sum_y)},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  const auto& ap = m.Get(gagg).logical_properties;
  EXPECT_FALSE(ap.IsUniqueOn({"t.k"}));
  EXPECT_TRUE(ap.IsUniqueOn({"a"}));
  EXPECT_FALSE(ap.Determines({"t.k"}, {"sum_y"}));
  EXPECT_TRUE(ap.Determines({"a"}, {"sum_y"}));

  const GroupId gc_agg = m.EnsureDerivedGroup({"c_agg"}, "cons_agg");
  ASSERT_TRUE(m.AddExpression(
      gc_agg, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                                .children = {gagg},
                                .table = "c_agg",
                                .output_schema = c_agg_sc}));
  const auto& cap = m.Get(gc_agg).logical_properties;
  EXPECT_FALSE(cap.IsUniqueOn({"c_agg.k"}));
  EXPECT_TRUE(cap.IsUniqueOn({"c_agg.a"}));
  EXPECT_FALSE(cap.Determines({"c_agg.k"}, {"c_agg.sum_y"}));
  EXPECT_TRUE(cap.Determines({"c_agg.a"}, {"c_agg.sum_y"}));

  // Alias shadowing base column `t.x` fails closed.
  const GroupId gshadow = m.EnsureDerivedGroup({"t"}, "agg_alias_shadow");
  ASSERT_TRUE(m.AddExpression(
      gshadow,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("x", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("k", sum_y)},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  EXPECT_TRUE(m.Get(gshadow).logical_properties.candidate_keys.empty());
  EXPECT_TRUE(
      m.Get(gshadow).logical_properties.functional_dependencies.empty());

  // Duplicate output alias (`t.k AS a, SUM(t.y) AS a`) fails closed.
  const GroupId gdup_alias = m.EnsureDerivedGroup({"t"}, "agg_dup_alias");
  ASSERT_TRUE(m.AddExpression(
      gdup_alias,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("a", sum_y)},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  EXPECT_TRUE(m.Get(gdup_alias).logical_properties.candidate_keys.empty());

  // Duplicate unaliased output (`t.k AS k, SUM(t.y) AS k`) fails closed.
  const GroupId gdup_raw = m.EnsureDerivedGroup({"t"}, "agg_dup_raw");
  ASSERT_TRUE(m.AddExpression(
      gdup_raw,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("k", sum_y)},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
  EXPECT_TRUE(m.Get(gdup_raw).logical_properties.candidate_keys.empty());

  // (b) Multi-relation kCteConsumer checks table_schemas even when `r.id` has
  // no properties in `sp`, while keeping unambiguous `t.only_t`.
  const GroupId gj = m.EnsureDerivedGroup({"t", "r"}, "join_tr_bare");
  ASSERT_TRUE(m.AddExpression(
      gj, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gt, gr},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp("t.k"), BinaryOperation::kEquals,
                                ColumnValueExp("r.b"))}));
  const GroupId gc_join = m.EnsureDerivedGroup({"c_join"}, "cons_join");
  ASSERT_TRUE(m.AddExpression(
      gc_join, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                                 .children = {gj},
                                 .table = "c_join",
                                 .output_schema = c_join_sc}));
  const auto& cjp = m.Get(gc_join).logical_properties;
  EXPECT_FALSE(cjp.IsNotNull("c_join.id"));
  EXPECT_FALSE(cjp.IsUniqueOn({"c_join.id"}));
  EXPECT_TRUE(cjp.IsNotNull("c_join.only_t"));
}

TEST(CascadesTest, SyntheticAggAliasCollisionAcrossGroupsFailsClosed) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("y", ValueType::kInt64), Column("s", ValueType::kVarChar),
            ci_col});
  const Expression sum_x = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression sum_y = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "y")));
  const Expression min_ci = AggregateExpressionExp(
      AggregationType::kMin, ColumnValueExp(ColumnName("t", "ci")));
  const Expression max_s = AggregateExpressionExp(
      AggregationType::kMax, ColumnValueExp(ColumnName("t", "s")));

  // 1. Scalar agg + grouped agg sharing `__gw_agg_0`: distinct ColumnId is
  // allocated, bare lookup becomes ambiguous, stale constant_column_ids bit is
  // invalidated on the prior owner, and a 3rd group does not inflate the count.
  {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "agg_scalar_gw");
    ASSERT_TRUE(m.AddExpression(
        g_scalar, LogicalExpression{
                      .operation = LogicalOperator::kAggregation,
                      .children = {gt},
                      .target_list = {NamedExpression("__gw_agg_0", sum_x)}}));
    const auto cid1 = m.Columns().FindColumn("", "__gw_agg_0");
    ASSERT_TRUE(cid1.has_value());
    EXPECT_TRUE(m.Get(g_scalar).logical_properties.constant_column_ids.Test(
        cid1->value));
    const size_t cnt_after_1 = m.Columns().ColumnCount();

    const GroupId g_grp = m.EnsureDerivedGroup({"t"}, "agg_grp_gw");
    ASSERT_TRUE(m.AddExpression(
        g_grp,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gt},
            .target_list = {
                NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
                NamedExpression("__gw_agg_0", sum_y)},
            .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    EXPECT_EQ(m.Columns().ColumnCount(), cnt_after_1 + 1);
    EXPECT_FALSE(m.Columns().FindColumn("", "__gw_agg_0").has_value());
    EXPECT_FALSE(
        m.Get(g_grp).logical_properties.constant_column_ids.Test(cid1->value));

    m.EnsureLogicalProperties(g_scalar);
    EXPECT_FALSE(m.Get(g_scalar).logical_properties.constant_column_ids.Test(
        cid1->value));

    const GroupId g_third = m.EnsureDerivedGroup({"t"}, "agg_third_gw");
    ASSERT_TRUE(m.AddExpression(
        g_third, LogicalExpression{
                     .operation = LogicalOperator::kAggregation,
                     .children = {gt},
                     .target_list = {NamedExpression("__gw_agg_0", sum_x)}}));
    EXPECT_EQ(m.Columns().ColumnCount(), cnt_after_1 + 1);
  }

  // 2. Both derivation orders of und:ci vs binary `__gw_agg_0` fail closed.
  for (const bool ci_first : {true, false}) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const auto add_agg = [&](std::string_view tag, const Expression& expr) {
      const GroupId g = m.EnsureDerivedGroup({"t"}, tag);
      EXPECT_TRUE(m.AddExpression(
          g, LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gt},
                 .target_list = {
                     NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
                     NamedExpression("__gw_agg_0", expr)},
                 .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
      return g;
    };
    const GroupId g1 =
        ci_first ? add_agg("agg_ci_gw", min_ci) : add_agg("agg_bin_gw", max_s);
    const auto first_cid = m.Columns().FindColumn("", "__gw_agg_0");
    ASSERT_TRUE(first_cid.has_value()) << ci_first;
    const GroupId g2 =
        ci_first ? add_agg("agg_bin_gw", max_s) : add_agg("agg_ci_gw", min_ci);
    (void)g1;
    (void)g2;
    EXPECT_FALSE(m.Columns().FindColumn("", "__gw_agg_0").has_value())
        << ci_first;
  }

  // 3. Pre-registered synthetic (as from SyncMemoColumnRegistry) still detects
  // collisions across distinct kAggregation groups.
  {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const plan_ir::ColumnId pre =
        m.MutableColumns().RegisterSynthetic("__gw_agg_0");
    const size_t cnt_pre = m.Columns().ColumnCount();
    const GroupId g1 = m.EnsureDerivedGroup({"t"}, "agg_pre_1");
    ASSERT_TRUE(m.AddExpression(
        g1, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {gt},
                .target_list = {NamedExpression("__gw_agg_0", sum_x)}}));
    EXPECT_EQ(m.Columns().ColumnCount(), cnt_pre);
    EXPECT_EQ(m.Columns().FindColumn("", "__gw_agg_0"), pre);

    const GroupId g2 = m.EnsureDerivedGroup({"t"}, "agg_pre_2");
    ASSERT_TRUE(m.AddExpression(
        g2, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {gt},
                .target_list = {NamedExpression("__gw_agg_0", sum_y)}}));
    EXPECT_EQ(m.Columns().ColumnCount(), cnt_pre + 1);
    EXPECT_FALSE(m.Columns().FindColumn("", "__gw_agg_0").has_value());
  }
}

TEST(CascadesTest, OutputAliasCollisionAcrossOperatorsFailsClosed) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("s", ValueType::kVarChar), ci_col});
  const auto col = [](std::string_view name) {
    return ColumnValueExp(ColumnName("t", name));
  };
  const Expression sum_y =
      AggregateExpressionExp(AggregationType::kSum, col("y"));
  const Expression min_ci =
      AggregateExpressionExp(AggregationType::kMin, col("ci"));
  const auto agg = [](GroupId child, std::vector<NamedExpression> targets,
                      std::vector<Expression> keys) {
    return LogicalExpression{.operation = LogicalOperator::kAggregation,
                             .children = {child},
                             .target_list = std::move(targets),
                             .grouping_sets = std::move(keys)};
  };
  const auto binds = [](const LogicalProperties& lp, plan_ir::ColumnId cid) {
    return lp.constant_column_ids.Test(cid.value) ||
           std::ranges::any_of(lp.functional_dependencies, [&](const auto& fd) {
             return std::ranges::find(fd.determinant_ids, cid) !=
                        fd.determinant_ids.end() ||
                    std::ranges::find(fd.dependent_ids, cid) !=
                        fd.dependent_ids.end();
           });
  };

  // 1. `MIN(t.ci) AS a` (und:ci) vs. the binary aliased key `t.s AS a`: neither
  // group may keep a ColumnId for `a`, in either derivation order.
  for (const bool ci_first : {true, false}) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const auto add_ci = [&] {
      const GroupId g = m.EnsureDerivedGroup({"t"}, "agg_ci");
      EXPECT_TRUE(m.AddExpression(
          g, agg(gt,
                 {NamedExpression("k", col("k")), NamedExpression("a", min_ci)},
                 {col("k")})));
      return g;
    };
    const auto add_key = [&] {
      const GroupId g = m.EnsureDerivedGroup({"t"}, "agg_key");
      EXPECT_TRUE(m.AddExpression(
          g, agg(gt,
                 {NamedExpression("a", col("s")), NamedExpression("sy", sum_y)},
                 {col("s")})));
      return g;
    };
    const GroupId g1 = ci_first ? add_ci() : add_key();
    const auto cid = m.Columns().FindColumn("", "a");
    ASSERT_TRUE(cid.has_value()) << ci_first;
    ASSERT_TRUE(binds(m.Get(g1).logical_properties, *cid)) << ci_first;

    const GroupId g2 = ci_first ? add_key() : add_ci();

    EXPECT_FALSE(m.Columns().FindColumn("", "a").has_value()) << ci_first;
    EXPECT_EQ(m.SyntheticAliasOwner("A"), kInvalidGroup) << ci_first;
    EXPECT_FALSE(binds(m.Get(g1).logical_properties, *cid)) << ci_first;
    EXPECT_FALSE(binds(m.Get(g2).logical_properties, *cid)) << ci_first;
    const GroupId g_key = ci_first ? g2 : g1;
    EXPECT_FALSE(m.Get(g_key).logical_properties.IsUniqueOn({"a"}));
    EXPECT_FALSE(m.Get(g_key).logical_properties.Determines({"a"}, {"sy"}));
  }

  // 2. A scalar `SUM(t.y) AS a` constant never survives another group's
  // kProjection / kWindow / aliased kAggregation key `a`. The owner and its
  // dependents are re-derived on the spot and their caches invalidated.
  for (const LogicalOperator op :
       {LogicalOperator::kProjection, LogicalOperator::kWindow,
        LogicalOperator::kAggregation}) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "agg_scalar");
    ASSERT_TRUE(
        m.AddExpression(g_scalar, agg(gt, {NamedExpression("a", sum_y)}, {})));
    const GroupId g_dep = m.EnsureDerivedGroup({"t"}, "limit_scalar");
    ASSERT_TRUE(m.AddExpression(
        g_dep, LogicalExpression{.operation = LogicalOperator::kLimit,
                                 .children = {g_scalar},
                                 .limit_count = 1}));
    const auto cid = m.Columns().FindColumn("", "a");
    ASSERT_TRUE(cid.has_value());
    ASSERT_TRUE(binds(m.Get(g_scalar).logical_properties, *cid));
    ASSERT_TRUE(binds(m.Get(g_dep).logical_properties, *cid));
    const GroupId g_other = m.EnsureDerivedGroup({"t"}, "other");
    const uint64_t scalar_epoch = m.Get(g_scalar).merge_epoch;
    const uint64_t dep_epoch = m.Get(g_dep).merge_epoch;
    const size_t revision = m.Revision();
    (void)m.DrainInvalidatedGroups();

    LogicalExpression other{.operation = op,
                            .children = {gt},
                            .target_list = {NamedExpression("a", col("s"))}};
    if (op == LogicalOperator::kAggregation) {
      other.grouping_sets = {col("s")};
    }
    ASSERT_TRUE(m.AddExpression(g_other, std::move(other)));

    EXPECT_FALSE(m.Columns().FindColumn("", "a").has_value());
    EXPECT_FALSE(binds(m.Get(g_scalar).logical_properties, *cid));
    EXPECT_FALSE(binds(m.Get(g_dep).logical_properties, *cid));
    EXPECT_FALSE(binds(m.Get(g_other).logical_properties, *cid));
    EXPECT_FALSE(m.Get(g_scalar).logical_properties_stale);
    EXPECT_FALSE(m.Get(g_dep).logical_properties_stale);
    EXPECT_GT(m.Get(g_scalar).merge_epoch, scalar_epoch);
    EXPECT_GT(m.Get(g_dep).merge_epoch, dep_epoch);
    // One bump for the added expression plus one for the invalidation.
    EXPECT_GE(m.Revision(), revision + 2);
    const auto invalidated = m.DrainInvalidatedGroups();
    EXPECT_TRUE(std::ranges::find(invalidated, g_scalar) != invalidated.end());
    EXPECT_TRUE(std::ranges::find(invalidated, g_dep) != invalidated.end());
  }

  // 3. A kProjection owner blocks a later aggregate from binding `a`.
  {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const GroupId g_proj = m.EnsureDerivedGroup({"t"}, "proj");
    ASSERT_TRUE(m.AddExpression(
        g_proj,
        LogicalExpression{.operation = LogicalOperator::kProjection,
                          .children = {gt},
                          .target_list = {NamedExpression("a", col("s"))}}));
    EXPECT_EQ(m.SyntheticAliasOwner("a"), g_proj);
    const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "agg_scalar");
    ASSERT_TRUE(
        m.AddExpression(g_scalar, agg(gt, {NamedExpression("a", sum_y)}, {})));
    EXPECT_FALSE(m.Columns().FindColumn("", "a").has_value());
    EXPECT_TRUE(m.Get(g_scalar).logical_properties.constant_column_ids.Empty());
  }

  // 4. A pass-through projection keeps the child's alias; a parent redefining
  // it over its own descendant drops the constant from both.
  {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "agg_scalar");
    ASSERT_TRUE(
        m.AddExpression(g_scalar, agg(gt, {NamedExpression("a", sum_y)}, {})));
    const auto cid = m.Columns().FindColumn("", "a");
    ASSERT_TRUE(cid.has_value());
    const GroupId g_pass = m.EnsureDerivedGroup({"t"}, "pass");
    ASSERT_TRUE(m.AddExpression(
        g_pass, LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {g_scalar},
                                  .target_list = {NamedExpression(
                                      "a", ColumnValueExp("a"))}}));
    EXPECT_EQ(m.Columns().FindColumn("", "a"), cid);
    EXPECT_EQ(m.SyntheticAliasOwner("a"), g_scalar);
    EXPECT_TRUE(binds(m.Get(g_pass).logical_properties, *cid));

    const GroupId g_win = m.EnsureDerivedGroup({"t"}, "win");
    ASSERT_TRUE(m.AddExpression(
        g_win,
        LogicalExpression{.operation = LogicalOperator::kWindow,
                          .children = {g_pass},
                          .target_list = {NamedExpression("a", min_ci)}}));
    for (const GroupId g : {g_scalar, g_pass, g_win}) {
      EXPECT_FALSE(binds(m.Get(g).logical_properties, *cid)) << g;
      EXPECT_FALSE(m.Get(g).logical_properties_stale) << g;
    }
  }
}

TEST(CascadesTest, AliasCollisionInvalidatesCachedOrderContexts) {
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const auto agg = [](GroupId child, std::vector<NamedExpression> targets,
                      std::vector<Expression> keys) {
    return LogicalExpression{.operation = LogicalOperator::kAggregation,
                             .children = {child},
                             .target_list = std::move(targets),
                             .grouping_sets = std::move(keys)};
  };
  const Expression key = ColumnValueExp(ColumnName("t", "k"));
  const Expression sum_y = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "y")));
  // STRING_AGG has no inferable logical metadata, so its collation comes from
  // the physical schema and the context is cached per plan schema.
  const Expression str_agg = AggregateExpressionExp(
      AggregationType::kStringAgg, ColumnValueExp(ColumnName("t", "y")));
  Memo m;
  m.SetTableSchemas({{"t", tsc}});
  const GroupId gt = m.Build({"t"});
  const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "agg_scalar");
  ASSERT_TRUE(
      m.AddExpression(g_scalar, agg(gt, {NamedExpression("a", sum_y)}, {})));
  const GroupId g_keyed = m.EnsureDerivedGroup({"t"}, "agg_keyed");
  ASSERT_TRUE(m.AddExpression(
      g_keyed, agg(gt,
                   {NamedExpression("k", key), NamedExpression("s", str_agg),
                    NamedExpression("z", sum_y)},
                   {key})));
  const auto cid_a = m.Columns().FindColumn("", "a");
  ASSERT_TRUE(cid_a.has_value());
  const GroupId g_sort = m.EnsureDerivedGroup({"t"}, "sort");
  const GroupId g_other = m.EnsureDerivedGroup({"t"}, "other");

  OrderDfsa dfsa;
  const uint32_t a_asc = dfsa.Intern(
      std::vector<OrderAtom>{{*cid_a, true, true, Collation::kBinary}});
  const auto drops_a = [&] {
    // Reads the group as is, like the const readers in the search do.
    OrderDfsa::GroupContext ctx;
    PopulateOrderDfsaGroupContext(m, std::as_const(m).Get(g_scalar), nullptr,
                                  &ctx);
    return dfsa.ReduceRequired(ctx, a_asc) != a_asc;
  };
  ASSERT_TRUE(drops_a());

  const Schema out_sc("", {Column(ColumnName("t", "k"), ValueType::kInt64),
                           Column(ColumnName("", "s"), ValueType::kVarChar)});
  const Plan sorted_k = std::make_shared<BufferedSortPlan>(
      std::make_shared<ValuesPlan>(out_sc, std::vector<Row>{}),
      std::vector<SortKey>{SortKey{key, true, true}});
  OrderDfsa::GroupContext base_ctx;
  PopulateOrderDfsaGroupContext(m, m.Get(g_keyed), nullptr, &base_ctx);
  RuleContext rctx;
  rctx.stats_filter_cache = MakeStatsFilterCache();
  const ScopedOrderDfsaCache scope(
      &rctx.stats_filter_cache, &dfsa, &m, &base_ctx,
      +[](void* p, GroupId) -> OrderDfsa::GroupContext& {
        return *static_cast<OrderDfsa::GroupContext*>(p);
      });
  const auto& rules = DefaultImplementationRules().Rules();
  const auto sort_rule = std::ranges::find_if(
      rules, [](const ImplementationRule& r) { return r.Name() == "sort"; });
  ASSERT_TRUE(sort_rule != rules.end());
  const LogicalExpression sort{
      .operation = LogicalOperator::kSort,
      .children = {g_keyed},
      .target_list = {NamedExpression("k", key),
                      NamedExpression("s", ColumnValueExp("s"))},
      .sort_ascending = {true, true}};
  const std::vector<BestPlan> kids{
      BestPlan{.plan = sorted_k, .estimated_rows = 10.0, .group = g_keyed}};
  const auto apply_sort = [&] {
    return sort_rule->Apply(m, g_sort, sort, kids, PhysicalProperties{}, rctx)
        .size();
  };
  ASSERT_EQ(apply_sort(), 1U);
  ASSERT_EQ(apply_sort(), 1U);
  const size_t builds = scope.ContextBuildsForTest();
  ASSERT_GE(builds, 1U);
  ASSERT_EQ(apply_sort(), 1U);
  ASSERT_EQ(scope.ContextBuildsForTest(), builds);

  // Another group claims `a` and `z`; `s` stays unambiguous.
  ASSERT_TRUE(m.AddExpression(
      g_other, LogicalExpression{.operation = LogicalOperator::kProjection,
                                 .children = {gt},
                                 .target_list = {NamedExpression("a", key),
                                                 NamedExpression("z", key)}}));

  EXPECT_FALSE(drops_a());
  ASSERT_EQ(apply_sort(), 1U);
  const size_t rebuilt = scope.ContextBuildsForTest();
  EXPECT_GT(rebuilt, builds);
  // Nothing is left to re-derive that could silently change the properties the
  // rebuilt context was cached for.
  const size_t revision = m.Revision();
  const LogicalProperties before = m.Get(g_keyed).logical_properties;
  m.EnsureLogicalProperties(g_keyed);
  EXPECT_TRUE(m.Get(g_keyed).logical_properties == before);
  EXPECT_EQ(m.Revision(), revision);
  ASSERT_EQ(apply_sort(), 1U);
  EXPECT_EQ(scope.ContextBuildsForTest(), rebuilt);
}

TEST(CascadesTest, FdCollationResolvesAliasedSourceColumn) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc("t", {Column("y", ValueType::kInt64),
                         Column("s", ValueType::kVarChar), ci_col});
  plan_ir::ColumnMeta ci_meta;
  ci_meta.type = ValueType::kVarChar;
  ci_meta.collation = static_cast<uint8_t>(Collation::kCaseInsensitive);

  // Whether `ORDER BY a COLLATE <order_coll>, sy DESC` drops `sy` above
  // `SELECT t.<key> AS a, SUM(t.y) AS sy ... GROUP BY t.<key>`, optionally
  // below a renaming projection `SELECT a AS b, sy`.
  const auto drops_sy = [&](std::string_view key, Collation order_coll,
                            bool through_projection, bool preregister_ci) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    if (preregister_ci) {
      (void)m.MutableColumns().RegisterSynthetic("a", "", ci_meta);
    }
    if (through_projection) {
      (void)m.MutableColumns().RegisterSynthetic("b", "", ci_meta);
    }
    GroupId g = m.EnsureDerivedGroup({"t"}, "agg");
    EXPECT_TRUE(m.AddExpression(
        g, LogicalExpression{
               .operation = LogicalOperator::kAggregation,
               .children = {gt},
               .target_list = {
                   NamedExpression("a", ColumnValueExp(ColumnName("t", key))),
                   NamedExpression("sy",
                                   AggregateExpressionExp(
                                       AggregationType::kSum,
                                       ColumnValueExp(ColumnName("t", "y"))))},
               .grouping_sets = {ColumnValueExp(ColumnName("t", key))}}));
    const char* det = "a";
    if (through_projection) {
      det = "b";
      const GroupId gp = m.EnsureDerivedGroup({"t"}, "proj");
      EXPECT_TRUE(m.AddExpression(
          gp,
          LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {g},
              .target_list = {NamedExpression("b", ColumnValueExp("a")),
                              NamedExpression("sy", ColumnValueExp("sy"))}}));
      g = gp;
    }
    const auto det_id = m.Columns().FindColumn("", det);
    const auto sy_id = m.Columns().FindColumn("", "sy");
    EXPECT_TRUE(det_id && sy_id);
    if (!det_id || !sy_id) {
      return false;
    }
    if (through_projection) {
      m.Get(g).logical_properties.functional_dependencies.push_back(
          FunctionalDependency{.determinant = {det},
                               .dependent = {"sy"},
                               .determinant_ids = {*det_id},
                               .dependent_ids = {*sy_id}});
    }
    OrderDfsa dfsa;
    OrderDfsa::GroupContext ctx;
    PopulateOrderDfsaGroupContext(m, m.Get(g), nullptr, &ctx);
    const OrderAtom lead{*det_id, true, true, order_coll};
    const uint32_t full = dfsa.Intern(std::vector<OrderAtom>{
        lead, {*sy_id, false, false, Collation::kBinary}});
    const uint32_t reduced = dfsa.Intern(std::vector<OrderAtom>{lead});
    return dfsa.ReduceRequired(ctx, full) == reduced;
  };

  for (const bool through_projection : {false, true}) {
    // The registry claims und:ci for the alias, but its source is binary.
    EXPECT_FALSE(drops_sy("s", Collation::kCaseInsensitive, through_projection,
                          /*preregister_ci=*/true));
    EXPECT_FALSE(drops_sy("s", Collation::kCaseInsensitive, through_projection,
                          /*preregister_ci=*/false));
    EXPECT_TRUE(drops_sy("s", Collation::kBinary, through_projection,
                         /*preregister_ci=*/true));
    EXPECT_TRUE(drops_sy("ci", Collation::kCaseInsensitive, through_projection,
                         /*preregister_ci=*/false));
    // An unresolvable source never borrows the registry's collation.
    EXPECT_FALSE(drops_sy("missing", Collation::kCaseInsensitive,
                          through_projection, /*preregister_ci=*/true));
  }
}

TEST(CascadesTest, OutputAliasCollisionOfNonTargetOperatorsFailsClosed) {
  using LO = LogicalOperator;
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const Schema usc("u", {Column("id", ValueType::kInt64)});
  const Schema bare_a("", {Column(ColumnName("", "a"), ValueType::kVarChar)});
  const auto col = [](std::string_view name) {
    return ColumnValueExp(ColumnName("t", name));
  };
  constexpr auto kMark = static_cast<uint8_t>(JoinKind::kMark);
  struct Case {
    const char* label;
    LogicalExpression expr;  // Children are filled in from `child_count`.
    size_t child_count;
  };
  std::vector<Case> cases{
      {"unnest", {.operation = LO::kUnnest, .unnest_alias = "a"}, 1},
      {"unnest offset",
       {.operation = LO::kUnnest, .unnest_alias = "e", .offset_alias = "a"},
       1},
      {"mark join",
       {.operation = LO::kJoin,
        .join_type = kMark,
        .mark_column = ColumnName("", "a")},
       2},
      {"mark apply",
       {.operation = LO::kApply,
        .join_type = kMark,
        .mark_column = ColumnName("", "a")},
       2},
      {"sample weight",
       {.operation = LO::kSample,
        .sample_with_weight = true,
        .sample_weight_alias = "a"},
       1},
      {"values", {.operation = LO::kValues, .output_schema = bare_a}, 0},
      {"derived",
       {.operation = LO::kDerivedPlan,
        .derived_plan =
            std::make_shared<ValuesPlan>(bare_a, std::vector<Row>{}),
        .output_schema = bare_a},
       0},
      {"derived plan schema",
       {.operation = LO::kDerivedPlan,
        .derived_plan =
            std::make_shared<ValuesPlan>(bare_a, std::vector<Row>{})},
       0},
      {"consumer schema",
       {.operation = LO::kCteConsumer, .output_schema = bare_a},
       0},
      {"consumer metadata", {.operation = LO::kCteConsumer}, 0},
      {"union", {.operation = LO::kUnion, .output_schema = bare_a}, 2},
      {"union all", {.operation = LO::kUnionAll, .output_schema = bare_a}, 2},
      {"intersect", {.operation = LO::kIntersect, .output_schema = bare_a}, 2},
      {"intersect all",
       {.operation = LO::kIntersectAll, .output_schema = bare_a},
       2},
      {"except", {.operation = LO::kExcept, .output_schema = bare_a}, 2},
      {"except all", {.operation = LO::kExceptAll, .output_schema = bare_a}, 2},
      {"recursive cte",
       {.operation = LO::kRecursiveCte, .output_schema = bare_a},
       2},
      {"vector search",
       {.operation = LO::kVectorSearch,
        .table = "t",
        .limit_count = 1,
        .vector_search =
            std::make_shared<VectorSearchLogicalSpec>(VectorSearchLogicalSpec{
                .table = "t", .index_name = "i", .top_k = 1}),
        .output_schema = bare_a},
       0},
      {"unnamed target",
       {.operation = LO::kProjection,
        .target_list = {NamedExpression("", col("s"))},
        .output_schema = bare_a},
       1},
      {"unnamed window target",
       {.operation = LO::kWindow,
        .target_list = {NamedExpression("", col("s"))},
        .output_schema =
            Schema("", {Column(ColumnName("t", "k"), ValueType::kInt64),
                        Column(ColumnName("", "a"), ValueType::kVarChar)})},
       1},
  };

  // An unnamed aggregate named by a targets-only or a keys-then-targets schema,
  // a renamed grouping-key slot, and an unnest whose explicit schema names a
  // field that is neither its alias nor its offset alias.
  const Expression sum_k =
      AggregateExpressionExp(AggregationType::kSum, col("k"));
  const Column key_slot(ColumnName("t", "k"), ValueType::kInt64);
  const Column a_slot(ColumnName("", "a"), ValueType::kInt64);
  const auto grouped = [&](std::vector<Column> slots) {
    return LogicalExpression{.operation = LO::kAggregation,
                             .target_list = {NamedExpression("", sum_k)},
                             .output_schema = Schema("", std::move(slots)),
                             .grouping_sets = {col("k")}};
  };
  cases.push_back({"unnamed aggregate", grouped({a_slot}), 1});
  cases.push_back(
      {"unnamed aggregate after keys", grouped({key_slot, a_slot}), 1});
  cases.push_back({"renamed key slot", grouped({a_slot, key_slot}), 1});
  cases.push_back(
      {"unnest schema",
       {.operation = LO::kUnnest,
        .output_schema = Schema(
            "", {Column(ColumnName("", "e"), ValueType::kInt64), a_slot}),
        .unnest_alias = "e"},
       1});

  for (const Case& c : cases) {
    for (const bool other_first : {false, true}) {
      const std::string label =
          std::string(c.label) + (other_first ? "/first" : "/second");
      Memo m;
      m.SetTableSchemas({{"t", tsc}, {"u", usc}});
      (void)m.Build({"t", "u"});
      const GroupId gt = m.EnsureGroup({"t"});
      const GroupId gu = m.EnsureGroup({"u"});
      const GroupId g_scalar = m.EnsureDerivedGroup({"t"}, "scalar");
      const GroupId g_dep = m.EnsureDerivedGroup({"t"}, "limit");
      const GroupId g_other = m.EnsureDerivedGroup(
          c.child_count == 2 ? std::vector<std::string>{"t", "u"}
                             : std::vector<std::string>{"t"},
          "other");
      const auto add_scalar = [&] {
        EXPECT_TRUE(m.AddExpression(
            g_scalar,
            LogicalExpression{.operation = LO::kAggregation,
                              .children = {gt},
                              .target_list = {NamedExpression(
                                  "a", AggregateExpressionExp(
                                           AggregationType::kSum, col("y")))}}))
            << label;
        EXPECT_TRUE(
            m.AddExpression(g_dep, LogicalExpression{.operation = LO::kLimit,
                                                     .children = {g_scalar},
                                                     .limit_count = 1}))
            << label;
      };
      const auto add_other = [&] {
        LogicalExpression e = c.expr;
        if (e.operation == LO::kCteConsumer) {
          e.cte_id = m.MutableCtes().Register(plan_ir::CteMeta{
              .name = "cte",
              .output_schema =
                  e.output_schema.ColumnCount() == 0 ? bare_a : Schema{}});
        }
        if (c.child_count > 0) {
          e.children.push_back(gt);
        }
        if (c.child_count > 1) {
          e.children.push_back(gu);
        }
        EXPECT_TRUE(m.AddExpression(g_other, std::move(e))) << label;
      };

      if (other_first) {
        const size_t columns = m.Columns().ColumnCount();
        add_other();
        // Claiming alone allocates no ColumnId.
        EXPECT_EQ(m.Columns().ColumnCount(), columns) << label;
        EXPECT_EQ(m.SyntheticAliasOwner("A"), g_other) << label;
        add_scalar();
        EXPECT_EQ(m.Columns().ColumnCount(), columns) << label;
      } else {
        add_scalar();
        ASSERT_TRUE(m.Columns().FindColumn("", "a").has_value()) << label;
        ASSERT_FALSE(
            m.Get(g_dep).logical_properties.constant_column_ids.Empty())
            << label;
        const uint64_t scalar_epoch = m.Get(g_scalar).merge_epoch;
        const uint64_t dep_epoch = m.Get(g_dep).merge_epoch;
        const size_t revision = m.Revision();
        (void)m.DrainInvalidatedGroups();
        add_other();
        EXPECT_GT(m.Get(g_scalar).merge_epoch, scalar_epoch) << label;
        EXPECT_GT(m.Get(g_dep).merge_epoch, dep_epoch) << label;
        EXPECT_GE(m.Revision(), revision + 2) << label;
        const auto invalidated = m.DrainInvalidatedGroups();
        for (const GroupId g : {g_scalar, g_dep}) {
          EXPECT_TRUE(std::ranges::find(invalidated, g) != invalidated.end())
              << label;
        }
      }

      EXPECT_EQ(m.SyntheticAliasOwner("a"), kInvalidGroup) << label;
      EXPECT_FALSE(m.Columns().FindColumn("", "a").has_value()) << label;
      for (const GroupId g : {g_scalar, g_dep, g_other}) {
        EXPECT_FALSE(m.Get(g).logical_properties_stale) << label;
        EXPECT_TRUE(m.Get(g).logical_properties.constant_column_ids.Empty())
            << label;
      }
    }
  }
}

TEST(CascadesTest, FdCollationOfForwardedAliasNeverUsesAnotherGroupsColumn) {
  using LO = LogicalOperator;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("s", ValueType::kVarChar), ci_col});
  const Schema usc("u", {Column("id", ValueType::kInt64)});
  const Schema values_sc("", {Column(ColumnName("", "a"), ValueType::kVarChar),
                              Column(ColumnName("", "v"), ValueType::kInt64)});
  const auto col = [](std::string_view name) {
    return ColumnValueExp(ColumnName("t", name));
  };
  const auto project = [&](std::string_view src, std::string_view alias) {
    return LogicalExpression{.operation = LO::kProjection,
                             .target_list = {NamedExpression(alias, col(src)),
                                             NamedExpression("v", col("y"))}};
  };
  enum class Forward : uint8_t { kNamed, kUnnamed, kGroupKeyOnly };
  // Collation of the determinant `alias` of `alias -> sy` in
  // `SELECT alias, SUM(v) AS sy FROM (<source>) GROUP BY alias`, while an
  // unrelated group defines `MIN(t.ci) AS a` (und:ci).
  const auto det_collation = [&](LogicalExpression source,
                                 const std::string& alias, Forward forward,
                                 LO wrapper = LO::kEmpty, size_t wraps = 1,
                                 const Schema* plan_sc = nullptr) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}, {"u", usc}});
    (void)m.Build({"t", "u"});
    const GroupId gt = m.EnsureGroup({"t"});
    const std::vector<std::string> out_rels =
        wrapper == LO::kCrossJoin ? std::vector<std::string>{"t", "u"}
                                  : std::vector<std::string>{"t"};
    const GroupId g1 = m.EnsureDerivedGroup({"t"}, "min_ci");
    EXPECT_TRUE(m.AddExpression(
        g1, LogicalExpression{
                .operation = LO::kAggregation,
                .children = {gt},
                .target_list = {NamedExpression("k", col("k")),
                                NamedExpression("a", AggregateExpressionExp(
                                                         AggregationType::kMin,
                                                         col("ci")))},
                .grouping_sets = {col("k")}}));
    if (source.operation != LO::kValues) {
      source.children = {gt};
    }
    GroupId g_src = m.EnsureDerivedGroup({"t"}, "src");
    EXPECT_TRUE(m.AddExpression(g_src, std::move(source)));
    for (size_t w = 0; wrapper != LO::kEmpty && w < wraps; ++w) {
      const GroupId g_wrap =
          m.EnsureDerivedGroup(out_rels, "wrap" + std::to_string(w));
      LogicalExpression wrap{.operation = wrapper, .children = {g_src}};
      if (wrapper == LO::kCrossJoin) {
        wrap.children.push_back(m.EnsureGroup({"u"}));
      } else if (wrapper == LO::kLimit) {
        wrap.limit_count = 100 + w;
      }
      EXPECT_TRUE(m.AddExpression(g_wrap, std::move(wrap)));
      g_src = g_wrap;
    }
    std::vector<NamedExpression> targets;
    if (forward != Forward::kGroupKeyOnly) {
      targets.emplace_back(forward == Forward::kNamed ? alias : "",
                           ColumnValueExp(alias));
    }
    targets.emplace_back("sy", AggregateExpressionExp(AggregationType::kSum,
                                                      ColumnValueExp("v")));
    const GroupId g2 = m.EnsureDerivedGroup(out_rels, "agg");
    EXPECT_TRUE(m.AddExpression(
        g2, LogicalExpression{.operation = LO::kAggregation,
                              .children = {g_src},
                              .target_list = std::move(targets),
                              .grouping_sets = {ColumnValueExp(alias)}}));
    // Give the FD ColumnIds regardless of alias ambiguity: the collation must
    // be right on its own.
    const plan_ir::ColumnId det = m.MutableColumns().RegisterSynthetic("d0");
    const plan_ir::ColumnId dep = m.MutableColumns().RegisterSynthetic("d1");
    m.Get(g2).logical_properties.functional_dependencies = {
        FunctionalDependency{.determinant = {alias},
                             .dependent = {"sy"},
                             .determinant_ids = {det},
                             .dependent_ids = {dep}}};
    OrderDfsa::GroupContext ctx;
    PopulateOrderDfsaGroupContext(m, m.Get(g2), plan_sc, &ctx);
    EXPECT_EQ(ctx.fds.size(), 1U);
    return ctx.fds.empty() ? Collation::kNone : ctx.fds[0].det_collation;
  };

  for (const Forward f :
       {Forward::kNamed, Forward::kUnnamed, Forward::kGroupKeyOnly}) {
    const int label = static_cast<int>(f);
    EXPECT_EQ(
        det_collation({.operation = LO::kValues, .output_schema = values_sc},
                      "a", f),
        Collation::kBinary)
        << label;
    // An unresolvable source is unknown, never the registry's und:ci `a`.
    EXPECT_EQ(det_collation({.operation = LO::kValues}, "a", f),
              Collation::kBinary)
        << label;
    EXPECT_EQ(det_collation(project("s", "a"), "a", f), Collation::kBinary)
        << label;
    EXPECT_EQ(det_collation(project("ci", "a"), "a", f),
              Collation::kCaseInsensitive)
        << label;
    // An alias shadowing the base column `t.ci` keeps its own binary source.
    EXPECT_EQ(det_collation(project("s", "ci"), "ci", f), Collation::kBinary)
        << label;
  }
  for (const LO wrapper : {LO::kDistinct, LO::kSample}) {
    EXPECT_EQ(det_collation(project("s", "a"), "a", Forward::kNamed, wrapper),
              Collation::kBinary);
    EXPECT_EQ(det_collation(project("ci", "a"), "a", Forward::kNamed, wrapper),
              Collation::kCaseInsensitive);
  }

  // `t.s AS ci` shadows the und:ci base column `t.ci`. A walk that cannot see
  // the alias (too deep, or below a join) must not answer with `t.ci`.
  for (const size_t wraps : {1U, 15U, 16U, 17U, 40U}) {
    EXPECT_EQ(det_collation(project("s", "ci"), "ci", Forward::kNamed,
                            LO::kLimit, wraps),
              Collation::kBinary)
        << wraps;
  }
  EXPECT_EQ(
      det_collation(project("s", "ci"), "ci", Forward::kNamed, LO::kCrossJoin),
      Collation::kBinary);

  // The plan schema answers an otherwise unknown name only when unambiguous.
  Column ci_a(ColumnName("", "a"), ValueType::kVarChar);
  ci_a.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Column bin_a(ColumnName("", "a"), ValueType::kVarChar);
  const Schema one("", {ci_a});
  const Schema two("", {ci_a, bin_a});
  const auto with_plan = [&](const Schema& plan_sc) {
    return det_collation({.operation = LO::kValues}, "a", Forward::kNamed,
                         LO::kEmpty, 1, &plan_sc);
  };
  EXPECT_EQ(with_plan(one), Collation::kCaseInsensitive);
  EXPECT_EQ(with_plan(two), Collation::kBinary);
}

TEST(CascadesTest, FdCollationRequiresTheScanThatOwnsTheBaseColumn) {
  using LO = LogicalOperator;
  Column ci("ci", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column unnest_col("unnest", ValueType::kVarChar);
  unnest_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema rsc("r", {ci, Column("s", ValueType::kVarChar), unnest_col});
  const Schema lsc("l", {Column("id", ValueType::kInt64)});
  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId left = m.EnsureGroup({"l"});
  const GroupId right = m.EnsureGroup({"r"});
  const auto add = [&](const std::string& tag, LogicalExpression expr) {
    const GroupId g = m.EnsureDerivedGroup({"r"}, tag);
    EXPECT_TRUE(m.AddExpression(g, std::move(expr))) << tag;
    return g;
  };
  // r.s AS ci shadows r.ci. The second output proves we actually read the
  // child/schema rather than simply treating every non-scan as unknown.
  const GroupId project =
      add("project",
          {.operation = LO::kProjection,
           .children = {right},
           .target_list = {NamedExpression("ci", ColumnValueExp("r.s")),
                           NamedExpression("folded", ColumnValueExp("r.ci"))}});
  Column folded(ColumnName("out", "folded"), ValueType::kVarChar);
  folded.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema output(
      "out", {Column(ColumnName("out", "ci"), ValueType::kVarChar), folded});
  const auto shared =
      m.MutableCtes().Register(plan_ir::CteMeta{.name = "shared"});
  const auto typed = m.MutableCtes().Register(
      plan_ir::CteMeta{.name = "typed", .output_schema = output});
  add("producer",
      {.operation = LO::kCteProducer, .children = {project}, .cte_id = shared});
  const GroupId consumer =
      add("consumer",
          {.operation = LO::kCteConsumer, .table = "r", .cte_id = shared});
  const GroupId inlined =
      add("inlined",
          {.operation = LO::kCteConsumer, .children = {project}, .table = "r"});
  const GroupId unknown =
      add("unknown",
          {.operation = LO::kCteConsumer,
           .children = {right},
           .table = "x",
           .output_schema = Schema("x", {Column("ci", ValueType::kNull),
                                         Column("z", ValueType::kInt64)})});
  const GroupId declared =
      add("declared",
          {.operation = LO::kCteConsumer, .table = "r", .cte_id = typed});
  const GroupId derived =
      add("derived", {.operation = LO::kDerivedPlan,
                      .derived_plan = std::make_shared<ValuesPlan>(
                          output, std::vector<Row>{})});
  const GroupId values = add("values", {.operation = LO::kValues});
  const GroupId dummy = add("dummy", {.operation = LO::kDummyScan});
  const GroupId search =
      add("search", {.operation = LO::kVectorSearch,
                     .table = "r",
                     .vector_search = std::make_shared<VectorSearchLogicalSpec>(
                         VectorSearchLogicalSpec{
                             .table = "r", .index_name = "idx", .top_k = 1})});
  const GroupId empty = m.EnsureDerivedGroup({"r"}, "empty");
  const GroupId implicit_unnest =
      add("implicit", {.operation = LO::kUnnest, .children = {right}});
  const GroupId unnest = add(
      "unnest", {.operation = LO::kUnnest,
                 .children = {right},
                 .output_schema = Schema("u", {Column("ci", ValueType::kNull)}),
                 .unnest_alias = "u"});

  // Supply IDs independently of alias resolution, as in the forwarding test.
  const auto det = m.MutableColumns().RegisterSynthetic("det");
  const auto dep = m.MutableColumns().RegisterSynthetic("dep");
  const auto check = [&](GroupId g, const std::string& name,
                         Collation expected) {
    Group group = m.Get(g);
    SCOPED_TRACE(group.tag + ":" + name);
    group.logical_properties.functional_dependencies = {
        FunctionalDependency{.determinant = {name},
                             .dependent = {"sy"},
                             .determinant_ids = {det},
                             .dependent_ids = {dep}}};
    OrderDfsa::GroupContext ctx;
    PopulateOrderDfsaGroupContext(m, group, nullptr, &ctx);

    ASSERT_EQ(ctx.fds.size(), 1U);
    EXPECT_EQ(ctx.fds.front().det_collation, expected);
  };

  check(right, "ci", Collation::kCaseInsensitive);
  check(implicit_unnest, "unnest", Collation::kBinary);
  for (const auto g : {consumer, inlined, unknown, declared, derived, values,
                       dummy, search, empty, unnest}) {
    check(g, "ci", Collation::kBinary);
  }
  for (const auto g : {inlined, declared, derived}) {
    check(g, "folded", Collation::kCaseInsensitive);
  }
  for (const LO op : {LO::kSemiJoin, LO::kAntiJoin}) {
    const GroupId join =
        m.EnsureDerivedGroup({"l", "r"}, op == LO::kSemiJoin ? "semi" : "anti");
    ASSERT_TRUE(
        m.AddExpression(join, {.operation = op, .children = {left, right}}));
    check(join, "ci", Collation::kBinary);
  }
}

TEST(CascadesTest, AggregateOverForwardedAliasKeepsOrderTieBreaker) {
  using LO = LogicalOperator;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema tsc("t", {Column("k", ValueType::kInt64), ci_col});
  const Schema values_sc("", {Column(ColumnName("", "a"), ValueType::kVarChar),
                              Column(ColumnName("", "v"), ValueType::kInt64)});
  // g1 = `MIN(t.ci) AS a` (und:ci), g2 = `SELECT a, SUM(v) AS sy ... GROUP BY
  // a` over binary VALUES: `ORDER BY a COLLATE 'und:ci', sy DESC` needs `sy`.
  for (const bool ci_first : {true, false}) {
    Memo m;
    m.SetTableSchemas({{"t", tsc}});
    const GroupId gt = m.Build({"t"});
    const auto add_ci = [&] {
      const GroupId g = m.EnsureDerivedGroup({"t"}, "min_ci");
      EXPECT_TRUE(m.AddExpression(
          g, LogicalExpression{
                 .operation = LO::kAggregation,
                 .children = {gt},
                 .target_list = {
                     NamedExpression("k", ColumnValueExp("t.k")),
                     NamedExpression(
                         "a", AggregateExpressionExp(AggregationType::kMin,
                                                     ColumnValueExp("t.ci")))},
                 .grouping_sets = {ColumnValueExp("t.k")}}));
    };
    if (ci_first) {
      add_ci();
    }
    const GroupId gv = m.EnsureDerivedGroup({"t"}, "values");
    ASSERT_TRUE(
        m.AddExpression(gv, LogicalExpression{.operation = LO::kValues,
                                              .output_schema = values_sc}));
    const GroupId g2 = m.EnsureDerivedGroup({"t"}, "agg");
    ASSERT_TRUE(m.AddExpression(
        g2,
        LogicalExpression{
            .operation = LO::kAggregation,
            .children = {gv},
            .target_list = {NamedExpression("a", ColumnValueExp("a")),
                            NamedExpression("sy", AggregateExpressionExp(
                                                      AggregationType::kSum,
                                                      ColumnValueExp("v")))},
            .grouping_sets = {ColumnValueExp("a")}}));
    if (!ci_first) {
      add_ci();
    }

    OrderDfsa::GroupContext ctx;
    PopulateOrderDfsaGroupContext(m, m.Get(g2), nullptr, &ctx);

    EXPECT_FALSE(m.Columns().FindColumn("", "a").has_value()) << ci_first;
    for (const ColumnFunctionalDep& fd : ctx.fds) {
      EXPECT_EQ(fd.det_collation, Collation::kBinary) << ci_first;
    }
  }
}

TEST(CascadesTest, CrossJoinSkipsUnqualifiedAndOverlappingCandidateKeys) {
  const Schema lsc("l", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey))});
  const Schema rsc("r", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey))});

  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});

  const GroupId gl_agg = m.EnsureDerivedGroup({"l"}, "agg_l_k");
  ASSERT_TRUE(m.AddExpression(
      gl_agg, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gl},
                  .target_list = {NamedExpression(
                      "kl", ColumnValueExp(ColumnName("l", "id")))},
                  .grouping_sets = {ColumnValueExp(ColumnName("l", "id"))}}));
  const GroupId gr_agg = m.EnsureDerivedGroup({"r"}, "agg_r_k");
  ASSERT_TRUE(m.AddExpression(
      gr_agg, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gr},
                  .target_list = {NamedExpression(
                      "kr", ColumnValueExp(ColumnName("r", "id")))},
                  .grouping_sets = {ColumnValueExp(ColumnName("r", "id"))}}));
  ASSERT_TRUE(m.Get(gl_agg).logical_properties.IsUniqueOn({"kl"}));
  ASSERT_TRUE(m.Get(gr_agg).logical_properties.IsUniqueOn({"kr"}));

  const GroupId g_both_unqual = m.EnsureDerivedGroup({"l", "r"}, "x_unqual");
  ASSERT_TRUE(m.AddExpression(
      g_both_unqual, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                       .children = {gl_agg, gr_agg}}));
  EXPECT_TRUE(m.Get(g_both_unqual).logical_properties.candidate_keys.empty());
  EXPECT_FALSE(
      m.Get(g_both_unqual).logical_properties.IsUniqueOn({"kl", "kr"}));

  const GroupId g_one_unqual = m.EnsureDerivedGroup({"l", "r"}, "x_mixed");
  ASSERT_TRUE(m.AddExpression(
      g_one_unqual, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                      .children = {gl, gr_agg}}));
  EXPECT_TRUE(m.Get(g_one_unqual).logical_properties.candidate_keys.empty());

  LogicalProperties left_ov;
  left_ov.candidate_keys.push_back({"l.id"});
  LogicalProperties right_ov;
  right_ov.candidate_keys.push_back({"l.id"});
  const std::vector<std::string> l_rels{"l"};
  const std::vector<std::string> lr_rels{"l", "r"};
  const LogicalProperties p_overlap = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                        .children = {gl, gr}},
      {LogicalChildView{.props = &left_ov, .relations = &l_rels},
       LogicalChildView{.props = &right_ov, .relations = &l_rels}});
  EXPECT_TRUE(p_overlap.candidate_keys.empty());

  const GroupId g_ok = m.EnsureDerivedGroup({"l", "r"}, "x_ok");
  ASSERT_TRUE(m.AddExpression(
      g_ok, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                              .children = {gl, gr}}));
  EXPECT_TRUE(m.Get(g_ok).logical_properties.IsUniqueOn({"l.id", "r.id"}));
}

TEST(CascadesTest, TwoChildJoinsDropUnqualifiedCandidateKeys) {
  const Schema lsc("l", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("x", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey))});
  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  // SELECT l.id AS k FROM l GROUP BY l.id  x  SELECT COUNT(*) AS k FROM r:
  // `k` is unique on the left only.
  LogicalProperties keyed;
  keyed.candidate_keys = {{"k"}, {"l.id"}, {"l.x", "k"}};
  keyed.nullable_candidate_keys = {{"n"}, {"l.x"}};
  LogicalProperties one_row;
  one_row.max_1_row = true;
  const std::vector<std::string> l_rels{"l"};
  const std::vector<std::string> r_rels{"r"};
  const std::vector<std::string> lr_rels{"l", "r"};
  const auto derive = [&](LogicalOperator op, JoinKind kind, bool keyed_left) {
    const LogicalChildView keyed_view{
        .props = &keyed, .relations = keyed_left ? &l_rels : &r_rels};
    const LogicalChildView one_view{
        .props = &one_row, .relations = keyed_left ? &r_rels : &l_rels};
    return DeriveNodeLogicalProperties(
        m, lr_rels, Expression{},
        LogicalExpression{.operation = op,
                          .children = {gl, gr},
                          .join_type = static_cast<uint8_t>(kind)},
        keyed_left ? std::vector<LogicalChildView>{keyed_view, one_view}
                   : std::vector<LogicalChildView>{one_view, keyed_view});
  };
  struct Case {
    LogicalOperator op;
    JoinKind kind;
    bool keyed_left;
  };
  const std::vector<Case> cases{
      {LogicalOperator::kCrossJoin, JoinKind::kInner, true},
      {LogicalOperator::kCrossJoin, JoinKind::kInner, false},
      {LogicalOperator::kJoin, JoinKind::kInner, true},
      {LogicalOperator::kJoin, JoinKind::kInner, false},
      {LogicalOperator::kJoin, JoinKind::kSingle, true},
      {LogicalOperator::kJoin, JoinKind::kMark, true},
      {LogicalOperator::kApply, JoinKind::kSingle, true},
      {LogicalOperator::kApply, JoinKind::kMark, true},
  };

  for (const Case& c : cases) {
    const LogicalProperties p = derive(c.op, c.kind, c.keyed_left);
    const std::string label = std::to_string(static_cast<int>(c.op)) + "/" +
                              std::to_string(static_cast<int>(c.kind)) + "/" +
                              std::to_string(c.keyed_left);
    EXPECT_FALSE(p.IsUniqueOn({"k"})) << label;
    EXPECT_EQ(p.candidate_keys,
              (std::vector<std::unordered_set<std::string>>{{"l.id"}}))
        << label;
    EXPECT_EQ(p.nullable_candidate_keys,
              (std::vector<std::unordered_set<std::string>>{{"l.x"}}))
        << label;
  }

  // kOuterJoin join_type 0 / 1 = LEFT / RIGHT with the keyed side preserved.
  for (const bool left : {true, false}) {
    const LogicalProperties p = derive(
        LogicalOperator::kOuterJoin, static_cast<JoinKind>(left ? 0 : 1), left);
    EXPECT_FALSE(p.IsUniqueOn({"k"})) << left;
    EXPECT_TRUE(p.IsUniqueOn({"l.id"})) << left;
    EXPECT_EQ(p.candidate_keys.size(), 1U) << left;
    EXPECT_EQ(p.nullable_candidate_keys.size(), 1U) << left;
  }

  // The reported shape through the Memo.
  const GroupId gl_agg = m.EnsureDerivedGroup({"l"}, "agg_l_bare");
  ASSERT_TRUE(m.AddExpression(
      gl_agg, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gl},
                  .target_list = {NamedExpression(
                      "k", ColumnValueExp(ColumnName("l", "id")))},
                  .grouping_sets = {ColumnValueExp(ColumnName("l", "id"))}}));
  const GroupId gr_cnt = m.EnsureDerivedGroup({"r"}, "agg_r_cnt");
  ASSERT_TRUE(m.AddExpression(
      gr_cnt, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gr},
                  .target_list = {NamedExpression(
                      "k", AggregateExpressionExp(
                               AggregationType::kCount,
                               ColumnValueExp(ColumnName("r", "id"))))}}));
  const GroupId gx = m.EnsureDerivedGroup({"l", "r"}, "x_max1");
  ASSERT_TRUE(m.AddExpression(
      gx, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                            .children = {gl_agg, gr_cnt}}));
  EXPECT_FALSE(m.Get(gx).logical_properties.IsUniqueOn({"k"}));
}

TEST(CascadesTest, TwoChildJoinsDropUnqualifiedColumnProperties) {
  const Schema lsc(
      "l", {Column("id", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("y", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64)});
  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const plan_ir::ColumnId a_id = m.MutableColumns().RegisterSynthetic("a");
  const auto l_id = m.ResolveColumnId(ColumnName("l", "id"));
  const auto l_x = m.ResolveColumnId(ColumnName("l", "x"));
  const auto l_y = m.ResolveColumnId(ColumnName("l", "y"));
  ASSERT_TRUE(l_id && l_x && l_y);
  // Every property once over qualified names only and once touching `a`.
  LogicalProperties src;
  src.not_null_columns = {"l.id", "a"};
  src.not_null_column_ids.Set(l_id->value);
  src.not_null_column_ids.Set(a_id.value);
  src.constant_columns = {"l.x", "a"};
  src.constant_value_keys = {{"l.x", "7"}, {"a", "8"}};
  src.constant_column_ids.Set(l_x->value);
  src.constant_column_ids.Set(a_id.value);
  src.functional_dependencies = {
      FunctionalDependency{.determinant = {"l.id"},
                           .dependent = {"l.y", "a"},
                           .determinant_ids = {*l_id},
                           .dependent_ids = {*l_y, a_id}},
      FunctionalDependency{.determinant = {"a"},
                           .dependent = {"l.x"},
                           .determinant_ids = {a_id},
                           .dependent_ids = {*l_x}},
      FunctionalDependency{.determinant = {"l.x"},
                           .dependent = {"a"},
                           .determinant_ids = {*l_x},
                           .dependent_ids = {a_id}}};
  src.equivalence_classes = {{"l.id", "l.y", "a"}, {"l.x", "b"}};
  src.typed_equivalence_classes = {
      TypedEquivalenceClass{.column_ids = {*l_id, *l_y, a_id},
                            .columns = {"a", "l.id", "l.y"},
                            .type = ValueType::kInt64},
      TypedEquivalenceClass{.column_ids = {*l_x},
                            .columns = {"b", "l.x"},
                            .type = ValueType::kInt64}};
  const LogicalProperties empty;
  const std::vector<std::string> l_rels{"l"};
  const std::vector<std::string> r_rels{"r"};
  const std::vector<std::string> lr_rels{"l", "r"};
  struct Case {
    LogicalOperator op;
    uint8_t join_type;
    bool src_left;
    bool keeps_ecs;
  };
  const auto kind = [](JoinKind k) { return static_cast<uint8_t>(k); };
  // kOuterJoin join_type 0 / 1 = LEFT / RIGHT.
  const std::vector<Case> cases{
      {LogicalOperator::kCrossJoin, 0, true, false},
      {LogicalOperator::kCrossJoin, 0, false, false},
      {LogicalOperator::kJoin, 0, true, true},
      {LogicalOperator::kJoin, 0, false, true},
      {LogicalOperator::kJoin, kind(JoinKind::kSingle), true, false},
      {LogicalOperator::kJoin, kind(JoinKind::kMark), true, false},
      {LogicalOperator::kOuterJoin, 0, true, false},
      {LogicalOperator::kOuterJoin, 1, false, false},
      {LogicalOperator::kApply, kind(JoinKind::kInner), true, false},
      {LogicalOperator::kApply, kind(JoinKind::kLeftOuter), true, false},
      {LogicalOperator::kApply, kind(JoinKind::kMark), true, false},
      {LogicalOperator::kApply, kind(JoinKind::kSingle), true, false},
  };
  const auto derive = [&](LogicalOperator op, uint8_t join_type,
                          bool src_left) {
    const LogicalChildView src_view{.props = &src, .relations = &l_rels};
    const LogicalChildView other{.props = &empty, .relations = &r_rels};
    return DeriveNodeLogicalProperties(
        m, lr_rels, Expression{},
        LogicalExpression{
            .operation = op, .children = {gl, gr}, .join_type = join_type},
        src_left ? std::vector<LogicalChildView>{src_view, other}
                 : std::vector<LogicalChildView>{other, src_view});
  };

  for (const Case& c : cases) {
    const LogicalProperties p = derive(c.op, c.join_type, c.src_left);

    const std::string label = std::to_string(static_cast<int>(c.op)) + "/" +
                              std::to_string(c.join_type) + "/" +
                              std::to_string(c.src_left);
    EXPECT_EQ(p.not_null_columns, (std::unordered_set<std::string>{"l.id"}))
        << label;
    EXPECT_TRUE(p.not_null_column_ids.Test(l_id->value)) << label;
    EXPECT_FALSE(p.not_null_column_ids.Test(a_id.value)) << label;
    EXPECT_EQ(p.constant_columns, (std::unordered_set<std::string>{"l.x"}))
        << label;
    EXPECT_FALSE(p.constant_value_keys.contains("a")) << label;
    EXPECT_EQ(p.constant_value_keys.at("l.x"), "7") << label;
    EXPECT_TRUE(p.constant_column_ids.Test(l_x->value)) << label;
    EXPECT_FALSE(p.constant_column_ids.Test(a_id.value)) << label;
    ASSERT_EQ(p.functional_dependencies.size(), 1U) << label;
    const FunctionalDependency& fd = p.functional_dependencies.front();
    EXPECT_EQ(fd.determinant, (std::unordered_set<std::string>{"l.id"}))
        << label;
    EXPECT_EQ(fd.dependent, (std::unordered_set<std::string>{"l.y"})) << label;
    EXPECT_EQ(fd.determinant_ids, (std::vector<plan_ir::ColumnId>{*l_id}))
        << label;
    EXPECT_EQ(fd.dependent_ids, (std::vector<plan_ir::ColumnId>{*l_y}))
        << label;
    ASSERT_EQ(p.equivalence_classes.size(), c.keeps_ecs ? 1U : 0U) << label;
    ASSERT_EQ(p.typed_equivalence_classes.size(), c.keeps_ecs ? 1U : 0U)
        << label;
    if (c.keeps_ecs) {
      EXPECT_EQ(p.equivalence_classes.front(),
                (std::unordered_set<std::string>{"l.id", "l.y"}))
          << label;
      const auto& tec = p.typed_equivalence_classes.front();
      EXPECT_EQ(tec.columns, (std::vector<std::string>{"l.id", "l.y"}))
          << label;
      EXPECT_EQ(tec.column_ids, (std::vector<plan_ir::ColumnId>{*l_id, *l_y}))
          << label;
    }
  }

  // Semi / anti joins expose the left side only: its bare aliases stay valid
  // and nothing of the right side is copied.
  for (const LogicalOperator op :
       {LogicalOperator::kSemiJoin, LogicalOperator::kAntiJoin}) {
    const LogicalProperties left = derive(op, 0, /*src_left=*/true);
    const LogicalProperties right = derive(op, 0, /*src_left=*/false);

    EXPECT_TRUE(left.IsConstant("a"));
    EXPECT_TRUE(left.IsNotNull("a"));
    EXPECT_TRUE(left.AreEqual("l.id", "a"));
    EXPECT_TRUE(right.not_null_columns.empty());
    EXPECT_TRUE(right.not_null_column_ids.Empty());
    EXPECT_TRUE(right.constant_columns.empty());
    EXPECT_TRUE(right.constant_column_ids.Empty());
    EXPECT_TRUE(right.constant_value_keys.empty());
    EXPECT_TRUE(right.functional_dependencies.empty());
    EXPECT_TRUE(right.equivalence_classes.empty());
    EXPECT_TRUE(right.typed_equivalence_classes.empty());
    EXPECT_TRUE(right.candidate_keys.empty());
    EXPECT_TRUE(right.nullable_candidate_keys.empty());
  }
}

TEST(CascadesTest, TwoChildJoinsNeverLinkSidesThroughSharedBareAlias) {
  const Schema lsc("l", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("v", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("x", ValueType::kInt64)});
  const Schema csc("c", {Column("a", ValueType::kInt64)});
  const auto project = [](GroupId child, std::vector<NamedExpression> targets) {
    return LogicalExpression{.operation = LogicalOperator::kProjection,
                             .children = {child},
                             .target_list = std::move(targets)};
  };

  // 1. {l.id, a} and {r.x, a} must not merge into l.id = r.x.
  {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    (void)m.Build({"l", "r"});
    const GroupId pl = m.EnsureDerivedGroup({"l"}, "pl");
    ASSERT_TRUE(m.AddExpression(
        pl, project(m.EnsureGroup({"l"}),
                    {NamedExpression("", ColumnValueExp("l.id")),
                     NamedExpression("a", ColumnValueExp("l.id"))})));
    const GroupId pr = m.EnsureDerivedGroup({"r"}, "pr");
    ASSERT_TRUE(m.AddExpression(
        pr, project(m.EnsureGroup({"r"}),
                    {NamedExpression("", ColumnValueExp("r.x")),
                     NamedExpression("a", ColumnValueExp("r.x"))})));
    ASSERT_TRUE(m.Get(pl).logical_properties.AreEqual("l.id", "a"));
    ASSERT_TRUE(m.Get(pr).logical_properties.AreEqual("r.x", "a"));
    const GroupId gj = m.EnsureDerivedGroup({"l", "r"}, "join");

    ASSERT_TRUE(m.AddExpression(
        gj, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {pl, pr}}));

    EXPECT_FALSE(m.Get(gj).logical_properties.AreEqual("l.id", "r.x"));
    EXPECT_FALSE(m.Get(gj).logical_properties.AreEqual("l.id", "a"));
  }

  // 2. l.id -> a and a -> r.x must not chain into l.id -> r.x.
  {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    (void)m.Build({"l", "r"});
    const GroupId pl = m.EnsureDerivedGroup({"l"}, "pl");
    ASSERT_TRUE(m.AddExpression(
        pl, project(m.EnsureGroup({"l"}),
                    {NamedExpression("", ColumnValueExp("l.id")),
                     NamedExpression(
                         "a", BinaryExpressionExp(ColumnValueExp("l.v"),
                                                  BinaryOperation::kAdd,
                                                  ColumnValueExp("l.id"))),
                     NamedExpression("", ColumnValueExp("l.v"))})));
    const GroupId pr = m.EnsureDerivedGroup({"r"}, "pr");
    ASSERT_TRUE(m.AddExpression(
        pr, project(m.EnsureGroup({"r"}),
                    {NamedExpression("a", ColumnValueExp("r.id")),
                     NamedExpression("", ColumnValueExp("r.x"))})));
    ASSERT_TRUE(m.Get(pl).logical_properties.Determines({"l.id"}, {"a"}));
    ASSERT_TRUE(m.Get(pr).logical_properties.Determines({"a"}, {"r.x"}));
    const GroupId gx = m.EnsureDerivedGroup({"l", "r"}, "cross");

    ASSERT_TRUE(m.AddExpression(
        gx, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                              .children = {pl, pr}}));

    EXPECT_FALSE(m.Get(gx).logical_properties.Determines({"l.id"}, {"r.x"}));
    EXPECT_FALSE(m.Get(gx).logical_properties.Determines({"l.id"}, {"a"}));
    EXPECT_TRUE(m.Get(gx).logical_properties.Determines({"l.id"}, {"l.v"}));
  }

  // 3. The left side's constant NOT NULL `a` must not become `c.a`, which may
  // be the right side's nullable `r.x AS a`.
  {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}, {"c", csc}});
    (void)m.Build({"l", "r"});
    ASSERT_TRUE(m.RegisterAuxRelation("c"));
    const GroupId pl = m.EnsureDerivedGroup({"l"}, "pl");
    ASSERT_TRUE(m.AddExpression(
        pl,
        project(m.EnsureGroup({"l"}),
                {NamedExpression("", ColumnValueExp("l.id")),
                 NamedExpression("b", ConstantValueExp(Value(int64_t{7})))})));
    ASSERT_TRUE(m.Get(pl).logical_properties.IsConstant("b"));
    // `a` shadows the consumer's own column, so inject the bare properties the
    // same way a producer over an unrelated memo relation would carry them.
    LogicalProperties left = m.Get(pl).logical_properties;
    left.constant_columns.insert("a");
    left.not_null_columns.insert("a");
    const LogicalProperties right;
    const std::vector<std::string> l_rels{"l"};
    const std::vector<std::string> r_rels{"r"};
    const std::vector<std::string> lr_rels{"l", "r"};
    const std::vector<std::string> c_rels{"c"};
    const LogicalProperties cross = DeriveNodeLogicalProperties(
        m, lr_rels, Expression{},
        LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                          .children = {pl, m.EnsureGroup({"r"})}},
        {LogicalChildView{.props = &left, .relations = &l_rels},
         LogicalChildView{.props = &right, .relations = &r_rels}});

    const LogicalProperties p = DeriveNodeLogicalProperties(
        m, c_rels, Expression{},
        LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                          .children = {pl},
                          .table = "c",
                          .output_schema = csc},
        {LogicalChildView{.props = &cross, .relations = &lr_rels}});

    const auto c_a = m.ResolveColumnId(ColumnName("c", "a"));
    ASSERT_TRUE(c_a.has_value());
    EXPECT_FALSE(cross.IsConstant("b"));
    EXPECT_FALSE(p.IsConstant("c.a"));
    EXPECT_FALSE(p.IsNotNull("c.a"));
    EXPECT_FALSE(p.constant_column_ids.Test(c_a->value));
    EXPECT_FALSE(p.not_null_column_ids.Test(c_a->value));
  }
}

TEST(CascadesTest, CteConsumerRemapFailsClosedOnUnknownSourceSchema) {
  Column only_t("only_t", ValueType::kInt64);
  only_t.SetNotNull(true);
  const Schema tsc("t", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         only_t});
  const Schema inner_sc("inner_cte", {Column("id", ValueType::kInt64)});
  const Schema cons_sc("c", {Column("id", ValueType::kInt64),
                             Column("only_t", ValueType::kInt64)});

  // `inner_cte` (e.g. a nested CTE added through RegisterAuxRelation) may
  // expose its own nullable, non-unique `id` / `only_t` that the producer's
  // properties never mention.
  for (const bool schema_known : {false, true}) {
    Memo m;
    if (schema_known) {
      m.SetTableSchemas({{"t", tsc}, {"inner_cte", inner_sc}});
    } else {
      m.SetTableSchemas({{"t", tsc}});
    }
    (void)m.Build({"t"});
    ASSERT_TRUE(m.RegisterAuxRelation("inner_cte"));
    ASSERT_TRUE(m.RegisterAuxRelation("c"));
    LogicalProperties src;
    src.candidate_keys = {{"t.id"}, {"t.only_t"}};
    src.not_null_columns = {"t.id", "t.only_t"};
    src.constant_columns = {"t.only_t"};
    src.max_1_row = true;
    const std::vector<std::string> src_rels{"t", "inner_cte"};
    const std::vector<std::string> cons_rels{"c"};

    const LogicalProperties p = DeriveNodeLogicalProperties(
        m, cons_rels, Expression{},
        LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                          .children = {m.EnsureGroup({"t"})},
                          .table = "c",
                          .output_schema = cons_sc},
        {LogicalChildView{.props = &src, .relations = &src_rels}});

    EXPECT_FALSE(p.IsNotNull("c.id")) << schema_known;
    EXPECT_EQ(p.IsNotNull("c.only_t"), schema_known);
    EXPECT_EQ(p.IsConstant("c.only_t"), schema_known);
    EXPECT_EQ(p.candidate_keys.size(), schema_known ? 1U : 0U);
    EXPECT_TRUE(p.max_1_row) << schema_known;
  }
}

TEST(CascadesTest, CteConsumerRemapRejectsEmptySchemasAndBareProducerColumns) {
  const Schema tsc("t", {Column("id", ValueType::kInt64),
                         Column("only_t", ValueType::kInt64)});
  const Schema usc("u", {Column("id", ValueType::kInt64)});
  const Schema cons_sc("c", {Column("id", ValueType::kInt64),
                             Column("only_t", ValueType::kInt64),
                             Column("a", ValueType::kInt64)});
  const GroupId any_child = 0;
  LogicalProperties src;
  src.candidate_keys = {{"t.only_t"}, {"a"}};
  src.nullable_candidate_keys = {{"a", "t.only_t"}};
  src.not_null_columns = {"t.only_t", "a"};
  src.constant_columns = {"t.only_t", "a"};
  src.equivalence_classes = {{"t.only_t", "a"}};
  src.functional_dependencies = {
      FunctionalDependency{.determinant = {"a"}, .dependent = {"t.only_t"}}};
  const std::vector<std::string> cons_rels{"c"};
  // `with_schema`: whether the consumer declares its own output schema.
  const auto derive = [&](std::unordered_map<std::string, Schema> schemas,
                          const std::vector<std::string>& src_rels,
                          bool with_schema) {
    Memo m;
    m.SetTableSchemas(std::move(schemas));
    EXPECT_EQ(m.Build({"t"}), any_child);
    EXPECT_TRUE(m.RegisterAuxRelation("u"));
    EXPECT_TRUE(m.RegisterAuxRelation("c"));
    LogicalExpression consumer{.operation = LogicalOperator::kCteConsumer,
                               .children = {any_child},
                               .table = "c"};
    if (with_schema) {
      consumer.output_schema = cons_sc;
    }
    return DeriveNodeLogicalProperties(
        m, cons_rels, Expression{}, consumer,
        {LogicalChildView{.props = &src, .relations = &src_rels}});
  };
  const auto expect_nothing = [](const LogicalProperties& p,
                                 const char* label) {
    EXPECT_TRUE(p.not_null_columns.empty()) << label;
    EXPECT_TRUE(p.constant_columns.empty()) << label;
    EXPECT_TRUE(p.candidate_keys.empty()) << label;
    EXPECT_TRUE(p.nullable_candidate_keys.empty()) << label;
    EXPECT_TRUE(p.equivalence_classes.empty()) << label;
    EXPECT_TRUE(p.functional_dependencies.empty()) << label;
  };

  // An empty Schema() placeholder is as unknown as a missing entry.
  expect_nothing(derive({{"t", tsc}, {"u", Schema()}}, {"t", "u"}, true),
                 "multi/empty");
  expect_nothing(derive({{"t", tsc}}, {"t", "u"}, true), "multi/missing");
  expect_nothing(derive({{"t", Schema()}}, {"t"}, false), "single/empty");
  expect_nothing(derive({{"u", usc}}, {"t"}, false), "single/missing");

  // Several relations: `t.only_t` is unambiguous, the bare `a` is not.
  const LogicalProperties multi =
      derive({{"t", tsc}, {"u", usc}}, {"t", "u"}, true);
  EXPECT_TRUE(multi.IsNotNull("c.only_t"));
  EXPECT_TRUE(multi.IsConstant("c.only_t"));
  EXPECT_FALSE(multi.IsNotNull("c.a"));
  EXPECT_FALSE(multi.IsConstant("c.a"));
  EXPECT_EQ(multi.candidate_keys,
            (std::vector<std::unordered_set<std::string>>{{"c.only_t"}}));
  EXPECT_TRUE(multi.nullable_candidate_keys.empty());
  EXPECT_TRUE(multi.equivalence_classes.empty());
  EXPECT_TRUE(multi.functional_dependencies.empty());

  // A single known source keeps remapping both spellings.
  for (const bool with_schema : {true, false}) {
    const LogicalProperties single = derive({{"t", tsc}}, {"t"}, with_schema);
    EXPECT_TRUE(single.IsNotNull("c.only_t")) << with_schema;
    EXPECT_TRUE(single.IsConstant("c.a")) << with_schema;
    EXPECT_EQ(single.candidate_keys.size(), 2U) << with_schema;
    EXPECT_TRUE(single.AreEqual("c.only_t", "c.a")) << with_schema;
  }
}

TEST(CascadesTest, CteConsumerRemapDistinguishesCaseVariantRelations) {
  const Schema upper_sc("A", {Column("id", ValueType::kInt64),
                              Column("only_upper", ValueType::kInt64)});
  const Schema lower_sc("a", {Column("id", ValueType::kInt64)});
  const Schema cons_sc("c", {Column("id", ValueType::kInt64),
                             Column("only_upper", ValueType::kInt64)});
  Memo m;
  m.SetTableSchemas({{"A", upper_sc}, {"a", lower_sc}});
  const GroupId child = m.Build({"A"});
  ASSERT_TRUE(m.RegisterAuxRelation("c"));
  LogicalProperties src;
  src.not_null_columns = {"A.id", "A.only_upper"};
  src.candidate_keys = {{"A.id"}};
  const std::vector<std::string> src_rels{"A", "a"};
  const std::vector<std::string> cons_rels{"c"};

  const LogicalProperties p = DeriveNodeLogicalProperties(
      m, cons_rels, Expression{},
      LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                        .children = {child},
                        .table = "c",
                        .output_schema = cons_sc},
      {LogicalChildView{.props = &src, .relations = &src_rels}});

  EXPECT_FALSE(p.IsNotNull("c.id"));
  EXPECT_TRUE(p.candidate_keys.empty());
  EXPECT_TRUE(p.IsNotNull("c.only_upper"));
}

TEST(CascadesTest, OuterJoinBindsEqAndKeyToSideFdsFailClosed) {
  Column l_b("b", ValueType::kInt64);
  l_b.SetBool(true);
  Column r_b("b", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
  r_b.SetBool(true);
  const Schema lsc("l", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("x", ValueType::kInt64), l_b});
  const Schema rsc("r", {r_b, Column("v", ValueType::kInt64)});
  const Schema r_miss_sc("rm", {Column("v", ValueType::kInt64)});
  const Schema dot_sc(
      "s.l",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("d", ValueType::kDouble, Constraint(Constraint::kUnique))});

  Memo m;
  m.SetTableSchemas(
      {{"l", lsc}, {"r", rsc}, {"rm", r_miss_sc}, {"s.l", dot_sc}});
  m.SetTableUniqueKeys({{"rm", {{"missing"}}}});
  (void)m.Build({"l", "r", "rm", "s.l"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const GroupId grm = m.EnsureGroup({"rm"});
  const GroupId gdot = m.EnsureGroup({"s.l"});

  // `binds_eq`: unresolved column `rm.missing` fails closed when table_schemas
  // is populated.
  const GroupId g_miss = m.EnsureDerivedGroup({"l", "rm"}, "loj_miss");
  ASSERT_TRUE(m.AddExpression(
      g_miss,
      Memo::NewOuterJoin(gl, grm, EqExp("rm.missing", Value(int64_t{1})), 0)));
  EXPECT_FALSE(m.Get(g_miss).logical_properties.IsUniqueOn({"l.id"}));

  // `binds_eq` / `binds_ns`: INT64 vs BOOL mismatch fails closed; BOOL vs BOOL
  // succeeds.
  const GroupId g_bool_mm = m.EnsureDerivedGroup({"l", "r"}, "loj_bool_mm");
  ASSERT_TRUE(m.AddExpression(
      g_bool_mm,
      Memo::NewOuterJoin(
          gl, gr,
          BinaryExpressionExp(ColumnValueExp("l.x"), BinaryOperation::kEquals,
                              ColumnValueExp("r.b")),
          0)));
  EXPECT_FALSE(m.Get(g_bool_mm).logical_properties.IsUniqueOn({"l.id"}));

  const GroupId g_bool_ns_mm =
      m.EnsureDerivedGroup({"l", "r"}, "loj_bool_ns_mm");
  ASSERT_TRUE(m.AddExpression(
      g_bool_ns_mm, Memo::NewOuterJoin(
                        gl, gr,
                        BinaryExpressionExp(ColumnValueExp("l.x"),
                                            BinaryOperation::kIsNotDistinctFrom,
                                            ColumnValueExp("r.b")),
                        0)));
  EXPECT_FALSE(m.Get(g_bool_ns_mm).logical_properties.IsUniqueOn({"l.id"}));

  const GroupId g_bool_lit_bad =
      m.EnsureDerivedGroup({"l", "r"}, "loj_bool_lit_bad");
  ASSERT_TRUE(m.AddExpression(
      g_bool_lit_bad,
      Memo::NewOuterJoin(gl, gr, EqExp("r.b", Value(int64_t{2})), 0)));
  EXPECT_FALSE(m.Get(g_bool_lit_bad).logical_properties.IsUniqueOn({"l.id"}));

  const GroupId g_bool_ok = m.EnsureDerivedGroup({"l", "r"}, "loj_bool_ok");
  ASSERT_TRUE(m.AddExpression(
      g_bool_ok,
      Memo::NewOuterJoin(
          gl, gr,
          BinaryExpressionExp(ColumnValueExp("l.b"), BinaryOperation::kEquals,
                              ColumnValueExp("r.b")),
          0)));
  EXPECT_TRUE(m.Get(g_bool_ok).logical_properties.IsUniqueOn({"l.id"}));

  // `emit_key_to_side_fds`: unresolved aliased determinant fails closed when
  // table_schemas is non-empty.
  const GroupId gl_alias = m.EnsureDerivedGroup({"l"}, "agg_l_unk");
  ASSERT_TRUE(m.AddExpression(
      gl_alias,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gl},
          .target_list = {
              NamedExpression("alias_k", ColumnValueExp(ColumnName("l", "id"))),
              NamedExpression("b", AggregateExpressionExp(
                                       AggregationType::kMin,
                                       ColumnValueExp(ColumnName("l", "b"))))},
          .grouping_sets = {ColumnValueExp(ColumnName("l", "id"))}}));
  const GroupId g_unk_det = m.EnsureDerivedGroup({"l", "r"}, "loj_unk_det");
  ASSERT_TRUE(m.AddExpression(
      g_unk_det,
      Memo::NewOuterJoin(gl_alias, gr, EqExp("r.b", Value(int64_t{1})), 0)));
  EXPECT_FALSE(
      m.Get(g_unk_det).logical_properties.Determines({"alias_k"}, {"r.v"}));

  // `emit_key_to_side_fds`: `rfind('.')` resolves dotted relation alias `s.l`
  // so DOUBLE `s.l.d` is rejected while INT64 `s.l.id` emits `s.l.id -> r.v`.
  Column dot_d_nn("d", ValueType::kDouble, Constraint(Constraint::kPrimaryKey));
  const Schema dot_d_sc("s.ld", {dot_d_nn});
  m.RegisterAuxTableSchema("s.ld", dot_d_sc);
  const GroupId gdot_d = m.EnsureGroup({"s.ld"});

  const GroupId g_dot_id = m.EnsureDerivedGroup({"s.l", "r"}, "loj_dot_id");
  ASSERT_TRUE(m.AddExpression(
      g_dot_id,
      Memo::NewOuterJoin(gdot, gr, EqExp("r.b", Value(int64_t{1})), 0)));
  EXPECT_TRUE(
      m.Get(g_dot_id).logical_properties.Determines({"s.l.id"}, {"r.v"}));

  const GroupId g_dot_d = m.EnsureDerivedGroup({"s.ld", "r"}, "loj_dot_d");
  ASSERT_TRUE(m.AddExpression(
      g_dot_d,
      Memo::NewOuterJoin(gdot_d, gr, EqExp("r.b", Value(int64_t{1})), 0)));
  EXPECT_FALSE(
      m.Get(g_dot_d).logical_properties.Determines({"s.ld.d"}, {"r.v"}));
}

TEST(CascadesTest, ExtractProvidedOrderAtomsTruncatesRenamedAggGroupKey) {
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema csc(
      "c1", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});

  Memo m;
  m.SetTableSchemas({{"t", tsc}, {"c1", csc}});
  (void)m.Build({"t", "c1"});
  const GroupId gt = m.EnsureGroup({"t"});
  const GroupId gc = m.EnsureGroup({"c1"});
  const auto tk = m.ResolveColumnId(ColumnName("t", "k"));
  const auto tx = m.ResolveColumnId(ColumnName("t", "x"));
  const auto ck = m.ResolveColumnId(ColumnName("c1", "k"));
  const auto cx = m.ResolveColumnId(ColumnName("c1", "x"));
  ASSERT_TRUE(tk && tx && ck && cx);

  const Plan leaf = std::make_shared<ValuesPlan>(tsc, std::vector<Row>{});
  const auto make_sorted = [&](const std::string& first,
                               const std::string& second) {
    return std::make_shared<SortPlan>(
        leaf, std::vector<SortKey>{
                  SortKey{.expression = ColumnValueExp(ColumnName("t", first)),
                          .ascending = true,
                          .nulls_first = true},
                  SortKey{.expression = ColumnValueExp(ColumnName("t", second)),
                          .ascending = true,
                          .nulls_first = true}});
  };

  // Swapped aliases `[t.x AS k, t.k AS x]` must truncate at index 0 so
  // RelationRenamePlan cannot invert the ordering to `[c1.x, c1.k]`.
  AggregatePayload swapped_payload;
  swapped_payload.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName("t", "x"))),
      NamedExpression("x", ColumnValueExp(ColumnName("t", "k")))};
  const Plan swapped_agg = std::make_shared<StreamAggregatePlan>(
      make_sorted("x", "k"), swapped_payload, /*order_proven_by_planner=*/true);
  const Plan swapped_rn =
      std::make_shared<RelationRenamePlan>(swapped_agg, "c1", "");
  std::vector<OrderAtom> atoms;
  EXPECT_FALSE(ExtractProvidedOrderAtoms(m, m.Get(gt), *swapped_agg, &atoms));
  EXPECT_TRUE(atoms.empty());
  EXPECT_FALSE(ExtractProvidedOrderAtoms(m, m.Get(gc), *swapped_rn, &atoms));
  EXPECT_TRUE(atoms.empty());

  // Partially renamed `[t.k AS k, t.x AS y]` keeps only the unrenamed prefix.
  AggregatePayload partial_payload;
  partial_payload.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
      NamedExpression("y", ColumnValueExp(ColumnName("t", "x")))};
  const Plan partial_agg = std::make_shared<StreamAggregatePlan>(
      make_sorted("k", "x"), partial_payload, /*order_proven_by_planner=*/true);
  atoms.clear();
  ASSERT_TRUE(ExtractProvidedOrderAtoms(m, m.Get(gt), *partial_agg, &atoms));
  ASSERT_EQ(atoms.size(), 1U);
  EXPECT_EQ(atoms[0].column, *tk);

  // Case-only identity `[t.k AS K, t.x AS X]` preserves both keys and remaps.
  AggregatePayload id_payload;
  id_payload.group_keys = {
      NamedExpression("K", ColumnValueExp(ColumnName("t", "k"))),
      NamedExpression("X", ColumnValueExp(ColumnName("t", "x")))};
  const Plan id_agg = std::make_shared<StreamAggregatePlan>(
      make_sorted("k", "x"), id_payload, /*order_proven_by_planner=*/true);
  const Plan id_rn = std::make_shared<RelationRenamePlan>(id_agg, "c1", "");
  atoms.clear();
  ASSERT_TRUE(ExtractProvidedOrderAtoms(m, m.Get(gc), *id_rn, &atoms));
  ASSERT_EQ(atoms.size(), 2U);
  EXPECT_EQ(atoms[0].column, *ck);
  EXPECT_EQ(atoms[1].column, *cx);
}

TEST(CascadesTest,
     CeFeedbackTreeKeysCoverAggregationAndDirectionalNonInnerJoins) {
  const feedback::RelationInstance a{
      .alias = "a", .physical_table = "Orders", .layout_generation = 10};
  const feedback::RelationInstance b{
      .alias = "b", .physical_table = "LineItem", .layout_generation = 20};
  const feedback::RelationInstance x{
      .alias = "x", .physical_table = "Orders", .layout_generation = 10};
  const feedback::RelationInstance y{
      .alias = "y", .physical_table = "LineItem", .layout_generation = 20};

  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp("a.id"), BinaryOperation::kEquals, ColumnValueExp("b.id"));
  const Expression eq_xy = BinaryExpressionExp(
      ColumnValueExp("x.id"), BinaryOperation::kEquals, ColumnValueExp("y.id"));
  const Expression fa1 = EqExp("a.k", Value(int64_t{1}));
  const Expression fa2 = EqExp("a.k", Value(int64_t{2}));
  const Expression fb5 = EqExp("b.m", Value(int64_t{5}));

  const auto spj_a = feedback::FeedbackNode::Spj({a}, {});
  const auto spj_b = feedback::FeedbackNode::Spj({b}, {});
  const auto spj_x = feedback::FeedbackNode::Spj({x}, {});
  const auto spj_y = feedback::FeedbackNode::Spj({y}, {});

  // GROUP BY keys: non-collision across keys, empty marker, and bare scan;
  // order- and duplicate-insensitive; alias-independent.
  const std::vector<feedback::RelationInstance> inst_a{a};
  const std::vector<feedback::RelationInstance> inst_ab{a, b};
  const std::vector<Expression> empty_conjs{};
  const std::vector<Expression> eq_ab_conjs{eq_ab};
  const auto bare_scan = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst_a, empty_conjs);
  const auto agg_empty = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {}));
  const auto agg_k = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.k")}));
  const auto agg_v = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.v")}));
  const auto agg_x_k = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_x, {ColumnValueExp("x.k")}));
  const auto agg_kv = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          spj_a, {ColumnValueExp("a.k"), ColumnValueExp("a.v")}));
  const auto agg_vk_dup = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          spj_a, {ColumnValueExp("a.v"), ColumnValueExp("a.k"),
                  ColumnValueExp("a.k")}));
  ASSERT_TRUE(bare_scan && agg_empty && agg_k && agg_v && agg_x_k && agg_kv &&
              agg_vk_dup);
  EXPECT_NE(*agg_empty, *bare_scan);
  EXPECT_NE(*agg_k, *bare_scan);
  EXPECT_NE(*agg_k, *agg_empty);
  EXPECT_NE(*agg_k, *agg_v);
  EXPECT_EQ(*agg_k, *agg_x_k);
  EXPECT_EQ(*agg_kv, *agg_vk_dup);
  EXPECT_NE(*agg_k, *agg_kv);

  // Template keys generalize child filter literals, NEVER GROUP BY literals
  // (MOD(a, 2) vs MOD(a, 100)) or COLLATE specs.
  const Expression mod2 = FunctionCallExp(
      "mod", {ColumnValueExp("a.k"), ConstantValueExp(Value(int64_t{2}))});
  const Expression mod100 = FunctionCallExp(
      "mod", {ColumnValueExp("a.k"), ConstantValueExp(Value(int64_t{100}))});
  const auto t_agg_f1_m2 = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::Spj({a}, {fa1}), {mod2}));
  const auto t_agg_f2_m2 = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::Spj({a}, {fa2}), {mod2}));
  const auto t_agg_f1_m100 = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::Spj({a}, {fa1}), {mod100}));
  ASSERT_TRUE(t_agg_f1_m2 && t_agg_f2_m2 && t_agg_f1_m100);
  EXPECT_EQ(*t_agg_f1_m2, *t_agg_f2_m2);
  EXPECT_NE(*t_agg_f1_m2, *t_agg_f1_m100);
  EXPECT_EQ(t_agg_f1_m2->layout_generation, 0U);
  EXPECT_FALSE(feedback::BuildTemplateFeedbackTreeKey(
                   *feedback::FeedbackNode::Aggregation(spj_a, {mod2}))
                   .has_value());

  const Expression col_ci = FunctionCallExp(
      "collate", {ColumnValueExp("a.s"), ConstantValueExp(Value("und:ci"))});
  const Expression col_bin = FunctionCallExp(
      "collate", {ColumnValueExp("a.s"), ConstantValueExp(Value("binary"))});
  const auto t_col_ci = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::Spj({a}, {fa1}), {col_ci}));
  const auto t_col_bin = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::Spj({a}, {fa1}), {col_bin}));
  ASSERT_TRUE(t_col_ci && t_col_bin);
  EXPECT_NE(*t_col_ci, *t_col_bin);

  // Directional non-inner joins: LEFT/SEMI/ANTI/NAA are asymmetric; RIGHT
  // normalizes to swapped LEFT; FULL is symmetric; all distinct from INNER.
  std::vector<std::string> left_tables;
  const auto k_inner = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kJoin), inst_ab, eq_ab_conjs);
  const auto k_left_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_a, spj_b,
                                          {eq_ab}),
      &left_tables);
  const auto k_left_xy = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_x, spj_y,
                                          {eq_xy}));
  const auto k_left_ba = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_b, spj_a,
                                          {eq_ab}));
  const auto k_right_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kRightOuter, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_full_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kFullOuter, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_full_ba = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kFullOuter, spj_b, spj_a,
                                          {eq_ab}));
  const auto k_semi_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kSemi, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_semi_ba = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kSemi, spj_b, spj_a,
                                          {eq_ab}));
  const auto k_anti_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kAnti, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_anti_ba = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kAnti, spj_b, spj_a,
                                          {eq_ab}));
  const auto k_naa_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kNullAwareAnti, spj_a,
                                          spj_b, {eq_ab}));
  ASSERT_TRUE(k_inner && k_left_ab && k_left_xy && k_left_ba && k_right_ab &&
              k_full_ab && k_full_ba && k_semi_ab && k_semi_ba && k_anti_ab &&
              k_anti_ba && k_naa_ab);
  EXPECT_EQ(left_tables, (std::vector<std::string>{"lineitem", "orders"}));
  EXPECT_EQ(*k_left_ab, *k_left_xy);
  EXPECT_NE(*k_left_ab, *k_left_ba);
  EXPECT_EQ(*k_right_ab, *k_left_ba);
  EXPECT_EQ(*k_full_ab, *k_full_ba);
  EXPECT_NE(*k_semi_ab, *k_semi_ba);
  EXPECT_NE(*k_anti_ab, *k_anti_ba);
  EXPECT_NE(*k_left_ab, *k_inner);
  EXPECT_NE(*k_left_ab, *k_full_ab);
  EXPECT_NE(*k_left_ab, *k_semi_ab);
  EXPECT_NE(*k_left_ab, *k_anti_ab);
  EXPECT_NE(*k_semi_ab, *k_anti_ab);
  EXPECT_NE(*k_anti_ab, *k_naa_ab);

  // Predicate placement on LEFT JOIN: WHERE a.k = 1 != ON ... AND a.k = 1.
  const auto k_left_where_a = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(
          JoinKind::kLeftOuter, feedback::FeedbackNode::Spj({a}, {fa1}),
          feedback::FeedbackNode::Spj({b}, {fb5}), {eq_ab}));
  const auto k_left_on_a = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(
          JoinKind::kLeftOuter, spj_a, feedback::FeedbackNode::Spj({b}, {fb5}),
          {eq_ab, fa1}));
  ASSERT_TRUE(k_left_where_a && k_left_on_a);
  EXPECT_NE(*k_left_where_a, *k_left_on_a);

  // 3VL kNullAwareAnti preserves IS NOT NULL distinction, while non-NAA joins
  // fold implied IS NOT NULL from strict equality.
  const Expression a_nn =
      UnaryExpressionExp(ColumnValueExp("a.id"), UnaryOperation::kIsNotNull);
  const auto k_left_nn = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_a, spj_b,
                                          {eq_ab, a_nn}));
  const auto k_naa_nn = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kNullAwareAnti, spj_a,
                                          spj_b, {eq_ab, a_nn}));
  ASSERT_TRUE(k_left_nn && k_naa_nn);
  EXPECT_EQ(*k_left_ab, *k_left_nn);
  EXPECT_NE(*k_naa_ab, *k_naa_nn);
}

TEST(CascadesTest,
     SearchEngineCeFeedbackLookupCoversAggAndNonInnerJoinsWithGuards) {
  const std::string db_name = "ce_fb_ext_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ta,
        db->CreateTable(w, Schema("CfA", {Column("id", ValueType::kInt64),
                                          Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tb,
        db->CreateTable(w, Schema("CfB", {Column("id", ValueType::kInt64),
                                          Column("m", ValueType::kInt64)})));
    for (int i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(ta.Insert(w.txn_, Row({Value(i), Value(i % 5), Value(i)}))
                         .GetStatus());
    }
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          tb.Insert(w.txn_, Row({Value(i), Value(i % 4)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "CfA"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "CfB"));
    ASSERT_SUCCESS(st.PreCommit());
  }

  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("CfA"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("CfB"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                        ctx.GetStats("CfA"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                        ctx.GetStats("CfB"));
  const uint64_t ep_a = ctx.TableLayoutEpoch(*ta);
  const uint64_t ep_b = ctx.TableLayoutEpoch(*tb);
  const feedback::RelationInstance ia{
      .alias = "a", .physical_table = "CfA", .layout_generation = ep_a};
  const feedback::RelationInstance ib{
      .alias = "b", .physical_table = "CfB", .layout_generation = ep_b};
  const auto spj_a = feedback::FeedbackNode::Spj({ia}, {});
  const auto spj_b = feedback::FeedbackNode::Spj({ib}, {});
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp("a.id"), BinaryOperation::kEquals, ColumnValueExp("b.id"));

  RuleContext base_rc;
  base_rc.transaction = &ctx;
  base_rc.tables = {{"a", ta}, {"b", tb}};
  base_rc.statistics = {{"a", sa}, {"b", sb}};
  const RuleSet empty_rules;

  // Aggregation lookup honors kNone/kFinal, rejects kPartial/kCombine,
  // DISTINCT-only, $pre_agg_, HAVING, and sample_barrier.
  feedback::CeFeedbackCache agg_cache;
  const auto k_agg_k = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.k")}));
  ASSERT_TRUE(k_agg_k.has_value());
  agg_cache.Record(*k_agg_k, 5.0, 17.0);
  RuleContext agg_rc = base_rc;
  agg_rc.ce_feedback = &agg_cache;

  auto run_agg = [&](std::optional<PartialAggMode> mode, std::string out_name,
                     bool with_having, bool barrier,
                     const std::string& gcol) -> double {
    Memo m;
    const GroupId ga = m.Build({"a"});
    const GroupId g = m.EnsureDerivedGroup({"a"}, "agg");
    m.Get(g).sample_barrier = barrier;
    LogicalExpression le{.operation = LogicalOperator::kAggregation,
                         .children = {ga},
                         .grouping_sets = {ColumnValueExp(gcol)}};
    if (mode.has_value()) {
      auto agg_e = std::make_shared<AggregateExpression>(
          AggregationType::kSum, ColumnValueExp("a.v"), false);
      agg_e->SetPartialMode(*mode);
      le.target_list = {NamedExpression(std::move(out_name), std::move(agg_e))};
    } else {
      le.target_list = {NamedExpression("k", ColumnValueExp(gcol))};
    }
    if (with_having) {
      le.predicate = EqExp(gcol, Value(int64_t{1}));
    }
    (void)m.AddExpression(g, std::move(le));
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(g, PhysicalProperties{},
                                   DefaultImplementationRules(), agg_rc);
    EXPECT_TRUE(best.has_value());
    return best ? best->estimated_rows : -1.0;
  };
  EXPECT_DOUBLE_EQ(run_agg(PartialAggMode::kNone, "sv", false, false, "a.k"),
                   17.0);
  EXPECT_DOUBLE_EQ(run_agg(PartialAggMode::kFinal, "sv", false, false, "a.k"),
                   17.0);
  EXPECT_NE(run_agg(PartialAggMode::kPartial, "sv", false, false, "a.k"), 17.0);
  EXPECT_NE(run_agg(PartialAggMode::kCombine, "sv", false, false, "a.k"), 17.0);
  EXPECT_NE(run_agg(PartialAggMode::kNone, "$pre_agg_0", false, false, "a.k"),
            17.0);
  EXPECT_NE(run_agg(std::nullopt, "k", false, false, "a.k"), 17.0);
  EXPECT_NE(run_agg(PartialAggMode::kNone, "sv", true, false, "a.k"), 17.0);
  EXPECT_NE(run_agg(PartialAggMode::kNone, "sv", false, true, "a.k"), 17.0);
  EXPECT_NE(run_agg(PartialAggMode::kNone, "sv", false, false, "a.v"), 17.0);

  // Directional non-inner joins: exact hits respect side orientation and kind.
  feedback::CeFeedbackCache jcache;
  const auto record_join = [&](JoinKind jk, double obs) {
    const auto k = feedback::BuildCanonicalFeedbackTreeKey(
        *feedback::FeedbackNode::KindedJoin(jk, spj_a, spj_b, {eq_ab}));
    ASSERT_TRUE(k.has_value());
    jcache.Record(*k, 10.0, obs);
  };
  record_join(JoinKind::kLeftOuter, 111.0);
  record_join(JoinKind::kFullOuter, 222.0);
  record_join(JoinKind::kSemi, 13.0);
  record_join(JoinKind::kAnti, 27.0);
  record_join(JoinKind::kNullAwareAnti, 9.0);
  RuleContext jrc = base_rc;
  jrc.ce_feedback = &jcache;

  auto run_join = [&](LogicalOperator op, uint8_t jt, const std::string& l,
                      const std::string& r) -> double {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId gl = m.FindGroup({l});
    const GroupId gr = m.FindGroup({r});
    const GroupId gj = m.EnsureDerivedGroup({l, r}, "kj");
    (void)m.AddExpression(gj, LogicalExpression{.operation = op,
                                                .children = {gl, gr},
                                                .predicate = eq_ab,
                                                .join_type = jt});
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(gj, PhysicalProperties{},
                                   DefaultImplementationRules(), jrc);
    EXPECT_TRUE(best.has_value());
    return best ? best->estimated_rows : -1.0;
  };
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kOuterJoin, 0, "a", "b"), 111.0);
  EXPECT_NE(run_join(LogicalOperator::kOuterJoin, 0, "b", "a"), 111.0);
  // RIGHT JOIN(b, a) normalizes to LEFT JOIN(a, b) and hits 111.0.
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kOuterJoin, 1, "b", "a"), 111.0);
  // FULL JOIN is symmetric.
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kOuterJoin, 2, "a", "b"), 222.0);
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kOuterJoin, 2, "b", "a"), 222.0);
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kSemiJoin, 0, "a", "b"), 13.0);
  EXPECT_NE(run_join(LogicalOperator::kSemiJoin, 0, "b", "a"), 13.0);
  EXPECT_DOUBLE_EQ(run_join(LogicalOperator::kAntiJoin, 0, "a", "b"), 27.0);
  EXPECT_DOUBLE_EQ(
      run_join(LogicalOperator::kAntiJoin,
               static_cast<uint8_t>(JoinKind::kNullAwareAnti), "a", "b"),
      9.0);

  // Template multiplier clamping: LEFT JOIN never drops below left rows;
  // SEMI JOIN never exceeds left rows.
  feedback::CeFeedbackCache tcache;
  const Expression fa1 = EqExp("a.v", Value(int64_t{1}));
  const Expression fa2 = EqExp("a.v", Value(int64_t{2}));
  const auto tk_left = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(
          JoinKind::kLeftOuter, feedback::FeedbackNode::Spj({ia}, {}),
          feedback::FeedbackNode::Spj({ib}, {EqExp("b.m", Value(int64_t{1}))}),
          {eq_ab}));
  const auto tk_semi = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(
          JoinKind::kSemi, feedback::FeedbackNode::Spj({ia}, {fa1}), spj_b,
          {eq_ab}));
  ASSERT_TRUE(tk_left && tk_semi);
  for (int i = 0; i < 8; ++i) {
    tcache.RecordTemplate(*tk_left, 1000.0, 0.0);
    tcache.RecordTemplate(*tk_semi, 1.0, 1000.0);
  }
  RuleContext trc = base_rc;
  trc.ce_feedback = &tcache;
  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId ga = m.FindGroup({"a"});
    const GroupId gb = m.FindGroup({"b"});
    (void)m.MergeScanFilter(gb, EqExp("b.m", Value(int64_t{2})));
    const GroupId gj = m.EnsureDerivedGroup({"a", "b"}, "lj_clamp");
    (void)m.AddExpression(
        gj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                              .children = {ga, gb},
                              .predicate = eq_ab,
                              .join_type = 0});
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(gj, PhysicalProperties{},
                                   DefaultImplementationRules(), trc);
    ASSERT_TRUE(best.has_value());
    EXPECT_GE(best->estimated_rows, 40.0);
  }
  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId ga = m.FindGroup({"a"});
    (void)m.MergeScanFilter(ga, fa2);
    const GroupId gb = m.FindGroup({"b"});
    const GroupId gj = m.EnsureDerivedGroup({"a", "b"}, "sj_clamp");
    (void)m.AddExpression(
        gj, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                              .children = {ga, gb},
                              .predicate = eq_ab});
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(gj, PhysicalProperties{},
                                   DefaultImplementationRules(), trc);
    ASSERT_TRUE(best.has_value());
    EXPECT_LE(best->estimated_rows, 40.0);
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(CascadesTest, CteSpoolAndJoinSideRowBytesUseMeasuredEstimatePlanRowBytes) {
  const std::string db_name = "cte_join_rb_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  Column vc_l("payload", ValueType::kVarChar);
  vc_l.SetMaxLength(4000);
  const Schema l_sc("l_tbl", {Column("id", ValueType::kInt64), vc_l});
  std::vector<Column> r_cols;
  r_cols.emplace_back("id", ValueType::kInt64);
  for (int i = 0; i < 19; ++i) {
    r_cols.emplace_back("p" + std::to_string(i), ValueType::kInt64);
  }
  const Schema r_sc("r_tbl", std::move(r_cols));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, l_sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, r_sc).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, l_tbl, ctx.GetTable("l_tbl"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, r_tbl, ctx.GetTable("r_tbl"));

  auto narrow_l_st = std::make_shared<TableStatistics>(l_sc);
  narrow_l_st->Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0),
       ColumnStats::FromRawParts(ValueType::kVarChar, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0)},
      1, true);
  std::vector<ColumnStats> r_cs(
      20, ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {},
                                    {}, {}, 0.0, 0.0, 0.0, 8.0));
  auto wide_r_st = std::make_shared<TableStatistics>(r_sc);
  wide_r_st->Assign(1000, std::move(r_cs), 1, true);

  const RuleSet empty_rules;
  auto probe_cte_spool = [&](const Plan& prod_plan,
                             const RuleContext& rc) -> double {
    Memo m;
    const GroupId gp = m.Build({"l_tbl"});
    const GroupId gc = m.EnsureDerivedGroup({"l_tbl"}, "cte_body");
    (void)m.AddExpression(
        gc, LogicalExpression{.operation = LogicalOperator::kDummyScan});
    const GroupId ga = m.EnsureDerivedGroup({"l_tbl"}, "cte_anchor");
    (void)m.AddExpression(
        ga, LogicalExpression{.operation = LogicalOperator::kCteAnchor,
                              .children = {gp, gc},
                              .cte_id = 0});
    double write_cost = -1.0;
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = prod_plan, .local_cost = 1.0, .estimated_rows = 1000.0}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(l_sc, std::vector<Row>{}),
              .local_cost = 1.0,
              .estimated_rows = 1.0}};
        },
        LogicalOperator::kDummyScan));
    impl.Add(ImplementationRule(
        "anchor",
        Pattern::Op(LogicalOperator::kCteAnchor,
                    {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& ch, const PhysicalProperties&,
            const RuleContext& rctx) -> std::vector<PlanAlternative> {
          if (rctx.active_ctes != nullptr) {
            if (const auto it = rctx.active_ctes->find(0);
                it != rctx.active_ctes->end()) {
              write_cost = it->second.spool_write_cost;
            }
          }
          return {PlanAlternative{
              .plan = ch[1].plan, .local_cost = 1.0, .estimated_rows = 1.0}};
        },
        LogicalOperator::kCteAnchor));
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(ga, PhysicalProperties{}, impl, rc);
    EXPECT_TRUE(best.has_value());
    return write_cost;
  };

  RuleContext unmeas_rc;
  unmeas_rc.operator_memory_budget_bytes = 100'000;
  unmeas_rc.cardinality_oracle =
      [](const std::vector<std::string>&) -> std::optional<double> {
    return 1000.0;
  };
  const Plan unmeas_prod =
      std::make_shared<FullScanPlan>(*l_tbl, TableStatistics(l_sc));
  const Plan meas_prod = std::make_shared<FullScanPlan>(*l_tbl, *narrow_l_st);
  const double unmeas_write = probe_cte_spool(unmeas_prod, unmeas_rc);
  const double meas_plan_write = probe_cte_spool(meas_prod, unmeas_rc);
  RuleContext meas_rc = unmeas_rc;
  meas_rc.tables["l_tbl"] = l_tbl;
  meas_rc.statistics["l_tbl"] = narrow_l_st;
  const double meas_ctx_write = probe_cte_spool(unmeas_prod, meas_rc);

  EXPECT_DOUBLE_EQ(meas_plan_write, 250.0);
  EXPECT_DOUBLE_EQ(meas_ctx_write, 250.0);
  EXPECT_GT(unmeas_write, 1000.0);

  auto probe_left_limit_hint = [&](const RuleContext& rc) -> size_t {
    Memo m;
    (void)m.Build({"l_tbl", "r_tbl"});
    m.SetTableSchemas({{"l_tbl", l_sc}, {"r_tbl", r_sc}});
    const GroupId gl = m.FindGroup({"l_tbl"});
    const GroupId gr = m.FindGroup({"r_tbl"});
    const GroupId gj = m.EnsureDerivedGroup({"l_tbl", "r_tbl"}, "lj_rb");
    (void)m.AddExpression(
        gj, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gl, gr},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("l_tbl", "id")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("r_tbl", "id"))),
                              .join_type = 0});
    size_t min_left_hint = std::numeric_limits<size_t>::max();
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId g, const Memo& memo, const Bindings&,
            const LogicalExpression&, const std::vector<BestPlan>&,
            const PhysicalProperties& req,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (memo.Get(g).relations.size() == 1 &&
              memo.Get(g).relations[0] == "l_tbl") {
            min_left_hint = std::min(min_left_hint, req.limit_hint);
          }
          const Schema& sc = memo.Get(g).relations[0] == "l_tbl" ? l_sc : r_sc;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 1.0,
              .estimated_rows = 1000.0}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& ch, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = ch[0].plan, .local_cost = 1.0, .estimated_rows = 1000.0}};
        },
        LogicalOperator::kJoin));
    SearchEngine eng(std::move(m), empty_rules);
    PhysicalProperties req;
    req.limit_hint = 10;
    const auto best = eng.Optimize(gj, req, impl, rc);
    EXPECT_TRUE(best.has_value());
    return min_left_hint;
  };

  RuleContext join_rc;
  join_rc.cardinality_oracle =
      [](const std::vector<std::string>&) -> std::optional<double> {
    return 1000.0;
  };
  EXPECT_LT(probe_left_limit_hint(join_rc), std::numeric_limits<size_t>::max());

  join_rc.tables["l_tbl"] = l_tbl;
  join_rc.statistics["l_tbl"] = narrow_l_st;
  join_rc.tables["r_tbl"] = r_tbl;
  join_rc.statistics["r_tbl"] = wide_r_st;
  EXPECT_EQ(probe_left_limit_hint(join_rc), std::numeric_limits<size_t>::max());

  ASSERT_SUCCESS(ctx.Abort());
}

TEST(CascadesTest, TemplateMultiplierClampsToLiveRows) {
  const std::string db_name = "tmpl_live_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema sc("TmplT", {Column("id", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 1; i <= 100; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "TmplT"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("TmplT"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, base_st,
                        ctx.GetStats("TmplT"));
  const uint64_t ep = ctx.TableLayoutEpoch(*tbl);
  const feedback::RelationInstance inst{
      .alias = "TmplT", .physical_table = "TmplT", .layout_generation = ep};
  const Expression pred_train = BinaryExpressionExp(
      ColumnValueExp(ColumnName("TmplT", "v")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const Expression pred_probe = BinaryExpressionExp(
      ColumnValueExp(ColumnName("TmplT", "v")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{2})));
  const std::vector<feedback::RelationInstance> insts{inst};
  const std::vector<Expression> train_preds{pred_train};
  const auto tk = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), insts, train_preds);
  ASSERT_TRUE(tk.has_value());
  feedback::CeFeedbackCache cache;
  for (int i = 0; i < 8; ++i) {
    cache.RecordTemplate(*tk, 1.0, 100.0);
  }

  auto run_est = [&](const std::shared_ptr<TableStatistics>& st) -> double {
    Memo m;
    const GroupId g = m.Build({"TmplT"});
    (void)m.MergeScanFilter(g, pred_probe);
    RuleContext rc;
    rc.tables["TmplT"] = tbl;
    rc.statistics["TmplT"] = st;
    rc.transaction = &ctx;
    rc.ce_feedback = &cache;
    const RuleSet empty_rules;
    SearchEngine eng(std::move(m), empty_rules);
    const auto best =
        eng.Optimize(g, PhysicalProperties{}, DefaultImplementationRules(), rc);
    EXPECT_TRUE(best.has_value());
    return best ? best->estimated_rows : -1.0;
  };

  auto grown_st = std::make_shared<TableStatistics>(*base_st);
  grown_st->SetModificationCount(50);
  grown_st->SetDeletedModificationCount(0);
  auto shrunk_st = std::make_shared<TableStatistics>(*base_st);
  shrunk_st->SetModificationCount(60);
  shrunk_st->SetDeletedModificationCount(60);

  const double base_est = run_est(base_st);
  const double grown_est = run_est(grown_st);
  const double shrunk_est = run_est(shrunk_st);
  EXPECT_DOUBLE_EQ(base_est, 100.0);
  EXPECT_DOUBLE_EQ(grown_est, 150.0);
  EXPECT_DOUBLE_EQ(shrunk_est, 40.0);

  ASSERT_SUCCESS(ctx.Abort());
}

TEST(CascadesTest, TemplateFeedbackAppliesToRawRowsWithoutCompounding) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ce_raw_" + RandomString()));
  const Schema asc(
      "RawA", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("v", ValueType::kInt64)});
  const Schema bsc("RawB", {Column("id", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, asc).HasValue());
    ASSERT_TRUE(db->CreateTable(ctx, bsc).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("RawA"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("RawB"));
  const auto make_stats = [](const Schema& sc, size_t rows,
                             const std::vector<size_t>& ndvs) {
    std::vector<ColumnStats> cols;
    cols.reserve(ndvs.size());
    for (const size_t ndv : ndvs) {
      cols.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv,
                                               {}, {}, {}, {}, 0.0));
    }
    auto st = std::make_shared<TableStatistics>(sc);
    st->Assign(rows, std::move(cols), 0, true);
    return st;
  };
  RuleContext plain_rc;
  plain_rc.transaction = &ctx;
  plain_rc.tables = {{"a", ta}, {"b", tb}};
  plain_rc.statistics = {{"a", make_stats(asc, 100000, {100000, 100000, 100})},
                         {"b", make_stats(bsc, 100000, {100000})}};
  const feedback::RelationInstance ia{
      .alias = "a",
      .physical_table = "RawA",
      .layout_generation = ctx.TableLayoutEpoch(*ta)};
  const feedback::RelationInstance ib{
      .alias = "b",
      .physical_table = "RawB",
      .layout_generation = ctx.TableLayoutEpoch(*tb)};
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp("a.id"), BinaryOperation::kEquals, ColumnValueExp("b.id"));
  const auto filter = [](int64_t v) { return EqExp("a.v", Value(v)); };
  const auto spj_a =
      feedback::FeedbackNode::Spj({ia}, std::vector<Expression>{filter(1)});
  const std::vector<feedback::RelationInstance> scan_insts{ia};
  const std::vector<Expression> scan_preds{filter(1)};
  const auto scan_key = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), scan_insts, scan_preds);
  const auto join_key = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_a,
                                          feedback::FeedbackNode::Spj({ib}, {}),
                                          {eq_ab}));
  const auto agg_key = feedback::BuildTemplateFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.k")}));
  ASSERT_TRUE(scan_key && join_key && agg_key);
  const RuleSet empty_rules;

  enum class Shape : uint8_t { kScan, kLeftJoin, kGroupBy };
  struct Estimate {
    double rows{-1.0};
    double raw{-1.0};
  };
  const auto estimate = [&](Shape shape, int64_t literal,
                            const feedback::CeFeedbackCache* cache) {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas({{"a", asc}, {"b", bsc}});
    const GroupId ga = m.FindGroup({"a"});
    EXPECT_TRUE(m.MergeScanFilter(ga, filter(literal)));
    GroupId root = ga;
    if (shape == Shape::kLeftJoin) {
      root = m.EnsureDerivedGroup({"a", "b"}, "lj");
      EXPECT_TRUE(m.AddExpression(
          root, Memo::NewOuterJoin(ga, m.FindGroup({"b"}), eq_ab, 0)));
    } else if (shape == Shape::kGroupBy) {
      root = m.EnsureDerivedGroup({"a"}, "agg");
      EXPECT_TRUE(m.AddExpression(
          root, LogicalExpression{
                    .operation = LogicalOperator::kAggregation,
                    .children = {ga},
                    .target_list = {NamedExpression(
                        "sv", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("a.v")))},
                    .grouping_sets = {ColumnValueExp("a.k")}}));
    }
    RuleContext rc = plain_rc;
    rc.ce_feedback = cache;
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(root, PhysicalProperties{},
                                   DefaultImplementationRules(), rc);
    EXPECT_TRUE(best.has_value());
    if (!best.has_value()) {
      return Estimate{};
    }
    return Estimate{.rows = best->estimated_rows,
                    .raw = best->plan->RawEstimatedRows().value_or(-1.0)};
  };

  struct Case {
    Shape shape;
    double factor;
  };
  for (const Case& c :
       {Case{Shape::kLeftJoin, 4.0}, Case{Shape::kLeftJoin, 0.25},
        Case{Shape::kGroupBy, 4.0}, Case{Shape::kGroupBy, 0.25}}) {
    const double scan_raw = estimate(Shape::kScan, 1, nullptr).rows;
    const double root_raw = estimate(c.shape, 1, nullptr).rows;
    ASSERT_GT(scan_raw, 100.0);
    ASSERT_GT(root_raw, 100.0);
    // The filter and the operator above it are off by the same factor.
    const double scan_actual = c.factor * scan_raw;
    const double root_actual = c.factor * root_raw;
    const auto& root_key = c.shape == Shape::kLeftJoin ? join_key : agg_key;
    feedback::CeFeedbackCache cache;

    // Every run binds a new literal, so only template feedback applies.
    double prev_error = std::numeric_limits<double>::infinity();
    for (int64_t run = 1; run <= 12; ++run) {
      const std::string label =
          "shape " + std::to_string(static_cast<int>(c.shape)) + " x" +
          std::to_string(c.factor) + " run " + std::to_string(run);
      const Estimate scan = estimate(Shape::kScan, run, &cache);
      const Estimate root = estimate(c.shape, run, &cache);
      EXPECT_DOUBLE_EQ(root.raw, root_raw) << label;
      const double error = std::fabs(std::log(root_actual / root.rows));
      EXPECT_LE(error, prev_error + 1e-9) << label;
      prev_error = error;
      cache.RecordTemplate(*scan_key, scan.raw, scan_actual);
      cache.RecordTemplate(*root_key, root.raw, root_actual);
    }
    EXPECT_LT(prev_error, std::log(1.5));
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

}  // namespace tinylamb::cascades
