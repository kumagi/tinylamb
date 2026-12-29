/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <atomic>
#include <cstdlib>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/statement_deadline.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "expression/cast_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/cascades_test.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/join_ce.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"

namespace tinylamb::cascades {

TEST(CascadesTest, TopNProjectionVariantsUseDistinctGroups) {
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId projection = memo.EnsureDerivedGroup({"t"}, "projection");
  ASSERT_TRUE(memo.AddExpression(
      projection, LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {scan},
                                    .target_list = {NamedExpression(
                                        "a", ColumnValueExp("t.a"))}}));
  std::vector<GroupId> tops;
  for (int i = 0; i < 4; ++i) {
    const GroupId top =
        memo.EnsureDerivedGroup({"t"}, "top-" + std::to_string(i));
    ASSERT_TRUE(memo.AddExpression(
        top, LogicalExpression{
                 .operation = LogicalOperator::kTopN,
                 .children = {projection},
                 .target_list = {NamedExpression("a", ColumnValueExp("a"))},
                 .sort_ascending = {i != 1},
                 .sort_nulls_first = {i != 2},
                 .limit_count = 5,
                 .with_ties = i == 3}));
    tops.push_back(top);
  }
  std::vector<GroupId> pushed;
  for (const auto top : tops) {
    const normalize::NormalizedMemoRoot norm = RunRbo(memo, top);
    EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_proj"));
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kProjection &&
          !expr.children.empty() &&
          std::ranges::any_of(memo.Get(expr.children[0]).expressions,
                              [](const LogicalExpression& child) {
                                return child.operation ==
                                       LogicalOperator::kTopN;
                              })) {
        pushed.push_back(expr.children[0]);
      }
    }
  }
  ASSERT_EQ(pushed.size(), 4U);
  for (size_t i = 0; i < pushed.size(); ++i) {
    for (size_t j = i + 1; j < pushed.size(); ++j) {
      EXPECT_NE(pushed[i], pushed[j]);
    }
  }
}

TEST(CascadesTest, SortMergePreservesStrongerInnerOrder) {
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId inner = memo.EnsureDerivedGroup({"t"}, "inner_sort");
  const GroupId outer = memo.EnsureDerivedGroup({"t"}, "outer_sort");
  const NamedExpression a("a", ColumnValueExp("t.a"));
  const NamedExpression b("b", ColumnValueExp("t.b"));
  const LogicalExpression stronger{.operation = LogicalOperator::kSort,
                                   .children = {scan},
                                   .target_list = {a, b},
                                   .sort_ascending = {true, false},
                                   .sort_nulls_first = {false, true}};
  ASSERT_TRUE(memo.AddExpression(inner, stronger));
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kSort,
                               .children = {inner},
                               .target_list = {a},
                               .sort_ascending = {true},
                               .sort_nulls_first = {false}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions, [&](const LogicalExpression& expr) {
        return expr.Fingerprint() == stronger.Fingerprint();
      }));
}

TEST(CascadesTest, EliminateDoubleSortRequiresSameKeyExpressions) {
  // Matching directions are insufficient when the key expressions differ.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  // Inner: ORDER BY t.a ASC
  const GroupId inner_sort = memo.EnsureDerivedGroup({"t"}, "inner_sort");
  ASSERT_TRUE(memo.AddExpression(
      inner_sort, LogicalExpression{.operation = LogicalOperator::kSort,
                                    .children = {scan},
                                    .target_list = {NamedExpression(
                                        "a", ColumnValueExp("t.a"))},
                                    .sort_ascending = {true},
                                    .sort_nulls_first = {false}}));
  // Outer: ORDER BY t.b ASC (different key, same direction)
  const GroupId outer_sort = memo.EnsureDerivedGroup({"t"}, "outer_sort");
  ASSERT_TRUE(memo.AddExpression(
      outer_sort, LogicalExpression{.operation = LogicalOperator::kSort,
                                    .children = {inner_sort},
                                    .target_list = {NamedExpression(
                                        "b", ColumnValueExp("t.b"))},
                                    .sort_ascending = {true},
                                    .sort_nulls_first = {false}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_sort);

  EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_EQ(norm.root, outer_sort);
  // The outer sort should NOT have been eliminated because the keys differ.
  const bool eliminated = std::ranges::any_of(
      memo.Get(norm.root).expressions, [&](const LogicalExpression& expr) {
        if (expr.operation != LogicalOperator::kSort ||
            expr.children.size() != 1) {
          return false;
        }
        // If the child is the scan directly, the sort was eliminated.
        return memo.Get(expr.children[0]).relations ==
                   std::vector<std::string>{"t"} &&
               std::ranges::none_of(memo.Get(expr.children[0]).expressions,
                                    [](const LogicalExpression& e) {
                                      return e.operation ==
                                             LogicalOperator::kSort;
                                    });
      });
  EXPECT_FALSE(eliminated);
}

TEST(CascadesTest, EliminateDoubleSortRequiresSameNullsFirst) {
  // Different NULL placements make otherwise identical orders incompatible.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  // Inner: ORDER BY t.a ASC NULLS FIRST
  const GroupId inner_sort = memo.EnsureDerivedGroup({"t"}, "inner_sort");
  ASSERT_TRUE(memo.AddExpression(
      inner_sort, LogicalExpression{.operation = LogicalOperator::kSort,
                                    .children = {scan},
                                    .target_list = {NamedExpression(
                                        "a", ColumnValueExp("t.a"))},
                                    .sort_ascending = {true},
                                    .sort_nulls_first = {true}}));
  // Outer: ORDER BY t.a ASC NULLS LAST (different nulls order)
  const GroupId outer_sort = memo.EnsureDerivedGroup({"t"}, "outer_sort");
  ASSERT_TRUE(memo.AddExpression(
      outer_sort, LogicalExpression{.operation = LogicalOperator::kSort,
                                    .children = {inner_sort},
                                    .target_list = {NamedExpression(
                                        "a", ColumnValueExp("t.a"))},
                                    .sort_ascending = {true},
                                    .sort_nulls_first = {false}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_sort);

  EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_EQ(norm.root, outer_sort);
  // The outer sort should NOT have been eliminated because nulls_first differs.
  const bool eliminated = std::ranges::any_of(
      memo.Get(norm.root).expressions, [&](const LogicalExpression& expr) {
        if (expr.operation != LogicalOperator::kSort ||
            expr.children.size() != 1) {
          return false;
        }
        return memo.Get(expr.children[0]).relations ==
                   std::vector<std::string>{"t"} &&
               std::ranges::none_of(memo.Get(expr.children[0]).expressions,
                                    [](const LogicalExpression& e) {
                                      return e.operation ==
                                             LogicalOperator::kSort;
                                    });
      });
  EXPECT_FALSE(eliminated);
}

TEST(CascadesTest, InListToSemiJoinRejectsMixedColumnOr) {
  // D5 counterexample: in_list_to_semi_join must NOT transform a predicate
  // where OR branches reference different columns into a semi join.
  // `x = 1 OR y = 2` cannot become SemiJoin(x, {1}) because y is lost.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "sel");
  // WHERE x = 1 OR y = 2
  Expression predicate = BinaryExpressionExp(
      EqExp("t.x", Value(1)), BinaryOperation::kOr, EqExp("t.y", Value(2)));
  ASSERT_TRUE(memo.AddExpression(
      sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {scan},
                             .predicate = predicate}));
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);

  // The rule should NOT have created a SemiJoin.
  const bool has_semi_join = std::ranges::any_of(
      search.GetMemo().Get(sel).expressions, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kSemiJoin;
      });
  EXPECT_FALSE(has_semi_join);
}

TEST(CascadesTest, OuterToAntiJoinRequiresNullCheckOnAllRightColumns) {
  // D5 counterexample: outer_to_anti_join must NOT convert when the
  // WHERE clause references right-side columns that are NOT IS NULL checked.
  // SELECT * FROM a LEFT JOIN b ON a.id = b.id
  //   WHERE b.id IS NULL AND b.name = 'foo'
  // The b.name predicate needs actual right-side data, not NULL padding.
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId join_group = memo.EnsureDerivedGroup({"a", "b"}, "oj");
  ASSERT_TRUE(memo.AddExpression(
      join_group,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("a.id"), BinaryOperation::kEquals,
                            ColumnValueExp("b.id")),
                        .join_type = 0}));
  // WHERE b.id IS NULL AND b.name = 'foo'
  Expression null_check =
      UnaryExpressionExp(ColumnValueExp("b.id"), UnaryOperation::kIsNull);
  Expression name_check = EqExp("b.name", Value("foo"));
  Expression combined =
      BinaryExpressionExp(null_check, BinaryOperation::kAnd, name_check);
  const GroupId sel = memo.EnsureDerivedGroup({"a", "b"}, "sel");
  ASSERT_TRUE(memo.AddExpression(
      sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {join_group},
                             .predicate = combined}));
  // Disable outer_join_reduce_tree so outer_to_anti directly inspects the
  // LEFT JOIN rather than having b.name = 'foo' demote it to INNER JOIN first.
  normalize::RboOptions opts;
  opts.disabled_passes.insert("outer_join_reduce_tree");
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel, opts);

  EXPECT_FALSE(RboPassFired(norm, "outer_to_anti"));
  EXPECT_EQ(norm.root, sel);
  // The rule should NOT have created an AntiJoin because b.name = 'foo'
  // still needs right-side data.
  const bool has_anti_join = std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kAntiJoin;
      });
  EXPECT_FALSE(has_anti_join);
}

TEST(CascadesTest, InListToSemiJoinRejectsUncollectableBranch) {
  // D5 counterexample (収集できなかったOR枝を捨てない): three collectable
  // same-column equalities PLUS one range branch.  The old rule fired on the
  // three collected values and silently dropped `t.x > 9`, losing rows.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "sel");
  Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(EqExp("t.x", Value(1)), BinaryOperation::kOr,
                              EqExp("t.x", Value(2))),
          BinaryOperation::kOr, EqExp("t.x", Value(3))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{9}))));
  ASSERT_TRUE(memo.AddExpression(
      sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {scan},
                             .predicate = predicate}));
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);
  const bool has_semi_join = std::ranges::any_of(
      search.GetMemo().Get(sel).expressions, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kSemiJoin;
      });
  EXPECT_FALSE(has_semi_join);
}

TEST(CascadesTest, DerivedGroupFingerprintSeparatesDifferentInLists) {
  // D5 (docs/design.md, "ルールゲートの必須検証" / derived group): two
  // IN-lists over the same column with the same SIZE but different values
  // must not share one derived constant group (a count-only tag would
  // collide and mix both value sets). The gate requires a fingerprint over
  // semantic content, not a fixed string or a mere count.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sel_a = memo.EnsureDerivedGroup({"t"}, "sel_a");
  const GroupId sel_b = memo.EnsureDerivedGroup({"t"}, "sel_b");
  const auto eq = [](std::string_view col, int64_t v) {
    return EqExp(col, Value(v));
  };
  Expression pred_a = BinaryExpressionExp(
      BinaryExpressionExp(eq("t.x", 1), BinaryOperation::kOr, eq("t.x", 2)),
      BinaryOperation::kOr, eq("t.x", 3));
  Expression pred_b = BinaryExpressionExp(
      BinaryExpressionExp(eq("t.x", 4), BinaryOperation::kOr, eq("t.x", 5)),
      BinaryOperation::kOr, eq("t.x", 6));
  ASSERT_TRUE(memo.AddExpression(
      sel_a, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {scan},
                               .predicate = pred_a}));
  ASSERT_TRUE(memo.AddExpression(
      sel_b, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {scan},
                               .predicate = pred_b}));
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel_a);
  search.ExploreForTest(sel_b);
  const auto& memo_ref = search.GetMemo();
  GroupId const_a = 0;
  GroupId const_b = 0;
  bool found_a = false;
  bool found_b = false;
  for (const auto& expr : memo_ref.Get(sel_a).expressions) {
    if (expr.operation == LogicalOperator::kSemiJoin) {
      const_a = expr.children[1];
      found_a = true;
    }
  }
  for (const auto& expr : memo_ref.Get(sel_b).expressions) {
    if (expr.operation == LogicalOperator::kSemiJoin) {
      const_b = expr.children[1];
      found_b = true;
    }
  }
  ASSERT_TRUE(found_a);
  ASSERT_TRUE(found_b);
  EXPECT_NE(const_a, const_b);
}

TEST(CascadesTest, UniqueSemiToInnerDoesNotFireWithoutKeyEquality) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId semi_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "semi_no_key");
  memo.AddExpression(
      semi_group, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                    .children = {left, right},
                                    .predicate = BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("t1", "a")),
                                        BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(0)))});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(semi_group);
  bool found_inner = false;
  for (const auto& expr : search.GetMemo().Get(semi_group).expressions) {
    if (expr.operation == LogicalOperator::kJoin) {
      found_inner = true;
    }
  }
  EXPECT_FALSE(found_inner);
}

TEST(CascadesTest, PushFilterPastSetopRejectsUnresolvedQualifier) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId union_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "union_branch");
  memo.AddExpression(union_group,
                     LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                       .children = {left, right}});
  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "sel_over_union");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {union_group},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("t1", "a")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(0)))});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));
  EXPECT_EQ(norm.root, sel_group);
  // The t1-qualified predicate must not be pushed into the t2 branch.
  bool pushed_into_right = false;
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (group.relations != std::vector<std::string>{"t2"}) {
      continue;
    }
    if (group.filter) {
      pushed_into_right = true;
    }
    for (const auto& expr : group.expressions) {
      if (expr.operation == LogicalOperator::kSelection && expr.predicate) {
        pushed_into_right = true;
      }
    }
  }
  EXPECT_FALSE(pushed_into_right);
}

TEST(CascadesTest, PushFilterPastSetopRejectsUnqualifiedColumnMissingInBranch) {
  // `WHERE x > 1` over UNION ALL of (a.x) and (b.y): pushing x > 1 into the
  // b branch would filter on a column b does not have.  The published
  // schemas prove the name only resolves in one branch.
  Memo memo;
  (void)memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("y", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId union_group =
      memo.EnsureDerivedGroup({"a", "b"}, "union_branch");
  memo.AddExpression(union_group,
                     LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                       .children = {left, right}});
  const GroupId sel_group =
      memo.EnsureDerivedGroup({"a", "b"}, "sel_over_union");
  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {union_group},
                                       .predicate = BinaryExpressionExp(
                                           ColumnValueExp(ColumnName("x")),
                                           BinaryOperation::kGreaterThan,
                                           ConstantValueExp(Value(0)))});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  // Equal-arity UNION ALL remaps positionally (x -> b.y) in a branch-local
  // derived group; it must never push the un-remapped missing column `x` into
  // branch `b` or mutate the base `b` group.
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
  EXPECT_FALSE(memo.Get(right).filter);
  EXPECT_TRUE(std::ranges::none_of(
      memo.Get(right).expressions, [](const LogicalExpression& expr) {
        return expr.operation == LogicalOperator::kSelection;
      }));
  const auto touches_col = [](const Expression& pred, std::string_view name) {
    return pred && std::ranges::any_of(
                       pred->TouchedColumns(),
                       [name](const ColumnName& c) { return c.name == name; });
  };
  bool remapped_to_y = false;
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (group.relations != std::vector<std::string>{"b"}) {
      continue;
    }
    EXPECT_FALSE(touches_col(group.filter, "x"));
    remapped_to_y |= touches_col(group.filter, "y");
    for (const LogicalExpression& expr : group.expressions) {
      if (expr.operation == LogicalOperator::kSelection && expr.predicate) {
        EXPECT_FALSE(touches_col(*expr.predicate, "x"));
        remapped_to_y |= touches_col(*expr.predicate, "y");
      }
    }
  }
  EXPECT_TRUE(remapped_to_y);

  // Without positional remapping (mismatched branch arity), `x > 0` must not
  // be pushed into the branch missing `x`.
  Memo mismatch_memo;
  (void)mismatch_memo.Build({"a", "b"});
  mismatch_memo.SetTableSchemas(
      {{"a", Schema("a", {Column("x", ValueType::kInt64)})},
       {"b", Schema("b", {Column("y", ValueType::kInt64),
                          Column("z", ValueType::kInt64)})}});
  const GroupId mm_union =
      mismatch_memo.EnsureDerivedGroup({"a", "b"}, "union_branch");
  ASSERT_TRUE(mismatch_memo.AddExpression(
      mm_union,
      LogicalExpression{.operation = LogicalOperator::kUnionAll,
                        .children = {mismatch_memo.EnsureGroup({"a"}),
                                     mismatch_memo.EnsureGroup({"b"})}}));
  const GroupId mm_sel =
      mismatch_memo.EnsureDerivedGroup({"a", "b"}, "sel_over_union");
  ASSERT_TRUE(mismatch_memo.AddExpression(
      mm_sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {mm_union},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("x")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(0)))}));
  const normalize::NormalizedMemoRoot mm_norm = RunRbo(mismatch_memo, mm_sel);
  EXPECT_FALSE(RboPassFired(mm_norm, "push_filter_through_ops"));
  EXPECT_EQ(mm_norm.root, mm_sel);
}

TEST(CascadesTest, LimitPushThroughSortKeepsOffsetOnTop) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId scan = memo.EnsureGroup({"t"});
  memo.AddExpression(
      scan,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "t"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t"}, "sort");
  memo.AddExpression(
      sort_group,
      LogicalExpression{
          .operation = LogicalOperator::kSort,
          .children = {scan},
          .target_list = {NamedExpression("a", ColumnValueExp("t.a"))},
          .sort_ascending = {true},
          .sort_nulls_first = {std::optional<bool>{}}});
  const GroupId limit_group = memo.EnsureDerivedGroup({"t"}, "limit_offset");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {sort_group},
                                       .limit_count = 10,
                                       .limit_offset = 5});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);

  EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_EQ(norm.root, limit_group);
  // With OFFSET 5 the rule must not push Limit(10, 5) below the sort (that
  // would skip pre-sort rows). The offset must survive on a Limit above Sort.
  bool offset_preserved = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kLimit && expr.limit_offset == 5 &&
        expr.children == std::vector<GroupId>{sort_group}) {
      offset_preserved = true;
    }
  }
  EXPECT_TRUE(offset_preserved);
}

TEST(CascadesTest, JoinOnFalseToEmptyPreservesRelationSet) {
  // Fixed: the rule emitted Limit(left), which fails relation validation
  // (and drops the right schema), so it never fired. It must emit Empty
  // over the full relation set instead.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId join_group = memo.EnsureDerivedGroup({"t1", "t2"}, "jfalse");
  memo.AddExpression(
      join_group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {left, right},
                                    .predicate = ConstantValueExp(Value(0))});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  EXPECT_EQ(memo.Get(norm.root).relations,
            (std::vector<std::string>{"t1", "t2"}));
  bool found_empty = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kEmpty) {
      EXPECT_EQ(expr.children.size(), 1U);
      found_empty = true;
    }
  }
  EXPECT_TRUE(found_empty);
}

TEST(CascadesTest, SelfJoinEliminationRejectsDistinctRealTables) {
  // Fixed: alias-stripping conflated real tables `orders` and `orders_1`.
  Memo memo;
  (void)memo.Build({"orders", "orders_1"});
  const GroupId left = memo.EnsureGroup({"orders"});
  memo.AddExpression(left,
                     LogicalExpression{.operation = LogicalOperator::kScan,
                                       .table = "orders"});
  const GroupId right = memo.EnsureGroup({"orders_1"});
  memo.AddExpression(right,
                     LogicalExpression{.operation = LogicalOperator::kScan,
                                       .table = "orders_1"});
  const GroupId join_group =
      memo.EnsureDerivedGroup({"orders", "orders_1"}, "selfjoin_distinct");
  memo.AddExpression(
      join_group, LogicalExpression{
                      .operation = LogicalOperator::kJoin,
                      .children = {left, right},
                      .predicate = BinaryExpressionExp(
                          ColumnValueExp(ColumnName("orders", "id")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("orders_1", "id"))),
                      .target_list = {NamedExpression(
                          "id", ColumnValueExp(ColumnName("orders", "id")))}});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, join_group);

  EXPECT_FALSE(RboPassFired(norm, "simplify_selections_and_joins"));
  EXPECT_EQ(norm.root, join_group);
  for (const auto& expr : memo.Get(norm.root).expressions) {
    EXPECT_NE(expr.operation, LogicalOperator::kScan)
        << "distinct real tables must not collapse to a single scan";
  }
}

TEST(CascadesTest, IntersectWithoutEquatableColumnsDoesNotInventIdJoin) {
  // Fixed: BuildEqualityOnAllColumns invented an `id` equality when no
  // columns were known, joining on a possibly nonexistent key.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId setop = memo.EnsureDerivedGroup({"t1", "t2"}, "isect_nokey");
  memo.AddExpression(setop,
                     LogicalExpression{.operation = LogicalOperator::kIntersect,
                                       .children = {left, right}});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(setop);
  // The rule must simply not add a SemiJoin alternative here.
  bool found_semi = false;
  for (const auto& expr : search.GetMemo().Get(setop).expressions) {
    if (expr.operation == LogicalOperator::kSemiJoin) {
      found_semi = true;
    }
  }
  EXPECT_FALSE(found_semi);
}

TEST(CascadesTest, SetopToExistenceJoinAliasesNeutralProjectionNameCollisions) {
  for (const bool right_projected : {true, false}) {
    for (const LogicalOperator op :
         {LogicalOperator::kIntersect, LogicalOperator::kExcept}) {
      Memo memo;
      const Schema s1("s1", {Column("x", ValueType::kInt64)});
      const Schema s2("s2", {Column("x", ValueType::kInt64)});
      memo.SetTableSchemas({{"s1", s1}, {"s2", s2}});
      (void)memo.Build({"s1", "s2"});
      const GroupId s1_scan = memo.EnsureGroup({"s1"});
      const GroupId s2_scan = memo.EnsureGroup({"s2"});
      const GroupId left = memo.EnsureDerivedGroup({"s1"}, "proj_s1");
      memo.AddExpression(
          left,
          LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s1_scan},
              .target_list = {
                  NamedExpression("x", ColumnValueExp(ColumnName("s1", "x")))},
              .output_schema = Schema("", {Column("x", ValueType::kInt64)})});
      GroupId right = s2_scan;
      if (right_projected) {
        right = memo.EnsureDerivedGroup({"s2"}, "proj_s2");
        memo.AddExpression(
            right,
            LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {s2_scan},
                .target_list = {NamedExpression(
                    "x", ColumnValueExp(ColumnName("s2", "x")))},
                .output_schema = Schema("", {Column("x", ValueType::kInt64)})});
      }
      const GroupId setop = memo.EnsureDerivedGroup({"s1", "s2"}, "setop");
      memo.AddExpression(
          setop, LogicalExpression{.operation = op,
                                   .children = {left, right},
                                   .output_schema = Schema(
                                       "", {Column("x", ValueType::kInt64)})});
      SearchEngine search(std::move(memo), RuleSet::Default());

      search.ExploreForTest(setop);

      bool found_aliased_existence_join = false;
      const LogicalOperator want_join = op == LogicalOperator::kIntersect
                                            ? LogicalOperator::kSemiJoin
                                            : LogicalOperator::kAntiJoin;
      for (const auto& expr : search.GetMemo().Get(setop).expressions) {
        if (expr.operation != LogicalOperator::kProjection ||
            expr.children.size() != 1) {
          continue;
        }
        for (const auto& d :
             search.GetMemo().Get(expr.children[0]).expressions) {
          if (d.operation != LogicalOperator::kDistinct ||
              d.children.size() != 1) {
            continue;
          }
          for (const auto& j :
               search.GetMemo().Get(d.children[0]).expressions) {
            if (j.operation == want_join && j.children.size() == 2) {
              found_aliased_existence_join = true;
            }
          }
        }
      }
      EXPECT_TRUE(found_aliased_existence_join)
          << "right_projected=" << right_projected
          << " op=" << static_cast<int>(op);
    }
  }
}

TEST(CascadesTest, GroupLogicalPropertiesPropagation) {
  Memo memo;
  const Schema user_schema(
      "users",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("email", ValueType::kVarChar, Constraint(Constraint::kUnique)),
       Column("name", ValueType::kVarChar)});
  memo.SetTableSchemas({{"users", user_schema}});
  const GroupId users_group = memo.Build({"users"});
  const auto& props = memo.Get(users_group).logical_properties;
  EXPECT_TRUE(props.IsUniqueOn({"users.id"}));
  EXPECT_TRUE(props.IsUniqueOn({"id"}));
  // A nullable UNIQUE column may repeat NULLs (multi-value key encoding), so
  // it is not a uniqueness proof.
  EXPECT_FALSE(props.IsUniqueOn({"users.email"}));
  EXPECT_TRUE(props.IsNotNull("users.id"));
  EXPECT_FALSE(props.IsUniqueOn({"users.name"}));
}

TEST(CascadesTest, RepeatedTryBuildRebuildsLogicalProperties) {
  Memo memo;
  const Schema users("users", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("name", ValueType::kVarChar)});
  memo.SetTableSchemas({{"users", users}});
  const ConjunctInfo by_name{
      .conjunct = UnaryExpressionExp(ColumnValueExp("users.name"),
                                     UnaryOperation::kIsNotNull),
      .relations = {"users"}};
  const GroupId group = memo.Build({"users"}, {by_name});
  ASSERT_FALSE(memo.Get(group).logical_properties_stale);

  // A second TryBuild replaces the conjunct set and rewrites the group's scan
  // filter. The stale flag alone is not observed by the rules that read
  // logical_properties directly, so the rebuild must happen here (as it does
  // in MergeScanFilter/AddExpression) instead of being deferred to Explore.
  const ConjunctInfo by_id{
      .conjunct = UnaryExpressionExp(ColumnValueExp("users.id"),
                                     UnaryOperation::kIsNotNull),
      .relations = {"users"}};
  EXPECT_EQ(memo.Build({"users"}, {by_id}), group);
  EXPECT_FALSE(memo.Get(group).logical_properties_stale);
  EXPECT_EQ(memo.Get(group).logical_properties_expression_count,
            memo.Get(group).expressions.size());
}

TEST(CascadesTest, IncrementalPropertiesRefreshChangedChildren) {
  Memo memo;
  const GroupId base = memo.Build({"users"});
  const GroupId child = memo.EnsureDerivedGroup({"users"}, "child");
  const GroupId parent = memo.EnsureDerivedGroup({"users"}, "parent");

  ASSERT_TRUE(memo.AddExpression(
      child, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {base},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("users", "id")),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(0)))}));
  ASSERT_TRUE(memo.AddExpression(
      parent, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {child},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("users", "id")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(0)))}));
  ASSERT_TRUE(memo.AddExpression(
      child, LogicalExpression{
                 .operation = LogicalOperator::kSelection,
                 .children = {base},
                 .predicate = BinaryExpressionExp(
                     ColumnValueExp(ColumnName("users", "id")),
                     BinaryOperation::kEquals,
                     ColumnValueExp(ColumnName("users", "employee_id")))}));
  ASSERT_TRUE(memo.AddExpression(
      parent, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {child},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("users", "id")),
                                    BinaryOperation::kLessThan,
                                    ConstantValueExp(Value(100)))}));

  EXPECT_TRUE(memo.Get(parent).logical_properties.AreEqual(
      "users.id", "users.employee_id"));
}

TEST(CascadesTest, LogicalPropertiesSchemaRefreshIsChildFirst) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId parent = memo.EnsureDerivedGroup({"a", "b"}, "join");
  ASSERT_TRUE(memo.AddExpression(
      parent, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {left, right},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("a", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("b", "id")))}));

  memo.SetTableSchemas(
      {{"a", Schema("a", {Column("x", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))})},
       {"b", Schema("b", {Column("id", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))})}});

  EXPECT_TRUE(memo.Get(parent).logical_properties.IsUniqueOn({"a.x"}));
}

TEST(CascadesTest, PushDownLimitThroughJoinOnUniqueKey) {
  // DISABLED-RULE counterexample (docs/cascades_optimizer.md):
  // push_down_limit_through_join pushed Limit(k) into the left side of an
  // inner join whose right keys are unique.  Uniqueness bounds the match
  // count at one but does NOT prove every left row matches, so an unmatched
  // left row inside the limit prefix silently shrinks the result: with
  // L = {1, 2, 3}, R matching only key 3, `LIMIT 2` must return the single
  // row {3} (the only join output), while the pushed plan returned the
  // matches of {1, 2} -- one row fewer.  Re-enabling requires
  // referential-integrity metadata proving ">= 1 match per left row".
  Memo memo;
  const Schema orders_schema(
      "orders",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("user_id", ValueType::kInt64)});
  const Schema users_schema(
      "users",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("name", ValueType::kVarChar)});
  memo.SetTableSchemas({{"orders", orders_schema}, {"users", users_schema}});
  (void)memo.Build({"orders", "users"});
  const GroupId left = memo.EnsureGroup({"orders"});
  const GroupId right = memo.EnsureGroup({"users"});
  const GroupId join_group =
      memo.EnsureDerivedGroup({"orders", "users"}, "inner_join");
  memo.AddExpression(
      join_group,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("orders", "user_id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("users", "id")))});

  const GroupId limit_group =
      memo.EnsureDerivedGroup({"orders", "users"}, "limit_join");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {join_group},
                                       .limit_count = 10,
                                       .limit_offset = 0});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_EQ(norm.root, limit_group);
  bool found_limit_pushed = false;
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (group.relations != std::vector<std::string>{"orders"}) {
      continue;
    }
    if (std::ranges::any_of(group.expressions, [](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kLimit;
        })) {
      found_limit_pushed = true;
      break;
    }
  }
  EXPECT_FALSE(found_limit_pushed);
}

TEST(CascadesTest, AuditOuterJoinProofKeepsSuffixedRelationsDistinct) {
  Memo memo;
  (void)memo.Build({"audit_t", "audit_t_1"});
  const GroupId left = memo.EnsureGroup({"audit_t"});
  const GroupId right = memo.EnsureGroup({"audit_t_1"});
  const GroupId joined =
      memo.EnsureDerivedGroup({"audit_t", "audit_t_1"}, "outer");
  memo.AddExpression(
      joined,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("audit_t", "id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("audit_t_1", "id"))),
                        .join_type = 0});
  const GroupId selected =
      memo.EnsureDerivedGroup({"audit_t", "audit_t_1"}, "filtered");
  memo.AddExpression(
      selected,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {joined},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("audit_t", "val")),
              BinaryOperation::kGreaterThan, ConstantValueExp(Value(10)))});
  normalize::RboOptions opts;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "outer_join_reduce_tree") {
      opts.disabled_passes.insert(name);
    }
  }
  ASSERT_EQ(opts.disabled_passes.size(),
            normalize::DefaultLogicalRboPassNames().size() - 1U);
  const size_t before = memo.GroupCount();
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, selected, opts);

  EXPECT_FALSE(RboPassFired(norm, "outer_join_reduce_tree"));
  EXPECT_EQ(norm.root, selected);
  EXPECT_EQ(memo.GroupCount(), before);
  EXPECT_EQ(memo.Get(norm.root).expressions.size(), 1U);
}

TEST(CascadesTest, OuterToInnerJoinOnNullRejectingFilter) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64),
                            Column("val", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId oj_group = memo.EnsureDerivedGroup({"t1", "t2"}, "loj");
  memo.AddExpression(
      oj_group, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {left, right},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("t1", "id")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("t2", "id"))),
                                  .join_type = 0});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1", "t2"}, "sel_oj");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {oj_group},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "val")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(10L)))});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_TRUE(RboPassFired(norm, "outer_join_reduce_tree"));
  bool found_inner_join = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kJoin && expr.children.size() == 2 &&
        memo.Get(expr.children[1]).filter &&
        memo.Get(expr.children[1]).filter->ToString().find("t2.val") !=
            std::string::npos) {
      found_inner_join = true;
      break;
    }
  }
  EXPECT_TRUE(found_inner_join);
}

TEST(CascadesTest, OuterToInnerJoinOnNullRejectingIsNotNull) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId oj_group = memo.EnsureDerivedGroup({"t1", "t2"}, "loj");
  memo.AddExpression(
      oj_group, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {left, right},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("t1", "id")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("t2", "id"))),
                                  .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "sel_is_not_null");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {oj_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "val")),
                                       UnaryOperation::kIsNotNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_TRUE(RboPassFired(norm, "outer_join_reduce_tree"));
  bool found_inner_join = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kJoin && expr.children.size() == 2 &&
        memo.Get(expr.children[1]).filter &&
        memo.Get(expr.children[1]).filter->ToString().find("t2.val") !=
            std::string::npos) {
      found_inner_join = true;
      break;
    }
  }
  EXPECT_TRUE(found_inner_join);
}

TEST(CascadesTest, OuterJoinAssociativity) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("id", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("id", ValueType::kInt64),
                                           Column("c_id", ValueType::kInt64)})},
                        {"c", Schema("c", {Column("id", ValueType::kInt64)})}});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId c = memo.EnsureGroup({"c"});
  const GroupId ab = memo.EnsureDerivedGroup({"a", "b"}, "ab_loj");
  memo.AddExpression(
      ab, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                            .children = {a, b},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("a", "id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("b", "id"))),
                            .join_type = 0});

  const GroupId abc = memo.EnsureDerivedGroup({"a", "b", "c"}, "abc_loj");
  memo.AddExpression(
      abc, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                             .children = {ab, c},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("b", "c_id")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("c", "id"))),
                             .join_type = 0});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(abc);

  bool found_associated = false;
  for (const auto& expr : search.GetMemo().Get(abc).expressions) {
    if (expr.operation == LogicalOperator::kOuterJoin &&
        expr.children.size() == 2) {
      if (expr.children[0] == a) {
        found_associated = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_associated);
}

TEST(CascadesTest, SemiJoinInnerJoinReorder) {
  Memo memo;
  (void)memo.Build({"r", "s", "t"});
  memo.SetTableSchemas({{"r", Schema("r", {Column("s_id", ValueType::kInt64),
                                           Column("t_id", ValueType::kInt64)})},
                        {"s", Schema("s", {Column("id", ValueType::kInt64)})},
                        {"t", Schema("t", {Column("id", ValueType::kInt64)})}});
  const GroupId r = memo.EnsureGroup({"r"});
  const GroupId s = memo.EnsureGroup({"s"});
  const GroupId t = memo.EnsureGroup({"t"});
  const GroupId rs = memo.EnsureDerivedGroup({"r", "s"}, "rs_semi");
  memo.AddExpression(
      rs, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                            .children = {r, s},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("r", "s_id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("s", "id")))});

  const GroupId rst = memo.EnsureDerivedGroup({"r", "s", "t"}, "rst_join");
  memo.AddExpression(
      rst, LogicalExpression{.operation = LogicalOperator::kJoin,
                             .children = {rs, t},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("r", "t_id")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("t", "id")))});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(rst);

  bool found_reordered = false;
  for (const auto& expr : search.GetMemo().Get(rst).expressions) {
    if (expr.operation == LogicalOperator::kSemiJoin &&
        expr.children.size() == 2) {
      if (expr.children[1] == s) {
        found_reordered = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_reordered);
}

TEST(CascadesTest, SemiJoinCommutativity) {
  Memo memo;
  (void)memo.Build({"r", "s", "t"});
  memo.SetTableSchemas({{"r", Schema("r", {Column("s_id", ValueType::kInt64),
                                           Column("t_id", ValueType::kInt64)})},
                        {"s", Schema("s", {Column("id", ValueType::kInt64)})},
                        {"t", Schema("t", {Column("id", ValueType::kInt64)})}});
  const GroupId r = memo.EnsureGroup({"r"});
  const GroupId s = memo.EnsureGroup({"s"});
  const GroupId t = memo.EnsureGroup({"t"});
  const GroupId rs = memo.EnsureDerivedGroup({"r", "s"}, "rs_semi");
  memo.AddExpression(
      rs, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                            .children = {r, s},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("r", "s_id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("s", "id")))});

  const GroupId rst = memo.EnsureDerivedGroup({"r", "s", "t"}, "rst_semi");
  memo.AddExpression(
      rst, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                             .children = {rs, t},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("r", "t_id")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("t", "id")))});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(rst);

  bool found_commuted = false;
  for (const auto& expr : search.GetMemo().Get(rst).expressions) {
    if (expr.operation == LogicalOperator::kSemiJoin &&
        expr.children.size() == 2) {
      if (expr.children[1] == s) {
        found_commuted = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_commuted);
}

TEST(CascadesTest, OuterToInnerJoinNullAllowingPredicateDoesNotRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId oj_group = memo.EnsureDerivedGroup({"t1", "t2"}, "loj_null_ok");
  memo.AddExpression(
      oj_group, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {left, right},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("t1", "id")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("t2", "id"))),
                                  .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "sel_is_null");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {oj_group},
                                   .predicate = UnaryExpressionExp(
                                       ColumnValueExp(ColumnName("t2", "val")),
                                       UnaryOperation::kIsNull)});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_FALSE(RboPassFired(norm, "outer_join_reduce_tree"));
  EXPECT_EQ(norm.root, sel_group);
  bool found_inner_join = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kJoin) {
      found_inner_join = true;
      break;
    }
    if (expr.operation == LogicalOperator::kSelection &&
        expr.children.size() == 1) {
      const Group& child_group = memo.Get(expr.children[0]);
      for (const auto& child_expr : child_group.expressions) {
        if (child_expr.operation == LogicalOperator::kJoin) {
          found_inner_join = true;
          break;
        }
      }
    }
  }
  EXPECT_FALSE(found_inner_join);
}

TEST(CascadesTest, OuterToInnerJoinCoalesceDoesNotRewrite) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId oj_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "loj_coalesce");
  memo.AddExpression(
      oj_group, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {left, right},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("t1", "id")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("t2", "id"))),
                                  .join_type = 0});

  const GroupId sel_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "sel_coalesce");
  memo.AddExpression(
      sel_group,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {oj_group},
          .predicate = BinaryExpressionExp(
              FunctionCallExp("coalesce",
                              {ColumnValueExp(ColumnName("t2", "val")),
                               ConstantValueExp(Value(0L))}),
              BinaryOperation::kEquals, ConstantValueExp(Value(0L)))});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_FALSE(RboPassFired(norm, "outer_join_reduce_tree"));
  EXPECT_EQ(norm.root, sel_group);
  bool found_inner_join = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kJoin) {
      found_inner_join = true;
      break;
    }
    if (expr.operation == LogicalOperator::kSelection &&
        expr.children.size() == 1) {
      const Group& child_group = memo.Get(expr.children[0]);
      for (const auto& child_expr : child_group.expressions) {
        if (child_expr.operation == LogicalOperator::kJoin) {
          found_inner_join = true;
          break;
        }
      }
    }
  }
  EXPECT_FALSE(found_inner_join);
}

TEST(CascadesTest, NonRejectingRightFilterKeepsEveryOuterKind) {
  for (uint8_t kind : {uint8_t{0}, uint8_t{1}, uint8_t{2}}) {
    SCOPED_TRACE(kind);
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    const GroupId left = memo.EnsureGroup({"t1"});
    const GroupId right = memo.EnsureGroup({"t2"});
    const GroupId outer = memo.EnsureDerivedGroup({"t1", "t2"}, "outer");
    memo.AddExpression(
        outer, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                 .children = {left, right},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("t1", "id")),
                                     BinaryOperation::kEquals,
                                     ColumnValueExp(ColumnName("t2", "id"))),
                                 .join_type = kind});
    const GroupId selection =
        memo.EnsureDerivedGroup({"t1", "t2"}, "selection");
    memo.AddExpression(
        selection,
        LogicalExpression{
            .operation = LogicalOperator::kSelection,
            .children = {outer},
            .predicate = BinaryExpressionExp(
                FunctionCallExp("coalesce",
                                {ColumnValueExp(ColumnName("t2", "val")),
                                 ConstantValueExp(Value(int64_t{0}))}),
                BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{0})))});
    const normalize::NormalizedMemoRoot norm = RunRbo(memo, selection);
    EXPECT_FALSE(RboPassFired(norm, "outer_join_reduce_tree"));
    EXPECT_EQ(RboPassFired(norm, "normalize_right_outer_join"), kind == 1);
    if (kind != 1) {
      EXPECT_EQ(norm.root, selection);
    }
    bool found_inner = false;
    bool kept_outer_kind = false;
    for (const LogicalExpression& expression :
         memo.Get(norm.root).expressions) {
      if (expression.operation == LogicalOperator::kJoin) {
        found_inner = true;
        continue;
      }
      if (expression.operation != LogicalOperator::kSelection ||
          expression.children.size() != 1) {
        continue;
      }
      for (const LogicalExpression& child :
           memo.Get(expression.children[0]).expressions) {
        found_inner = found_inner || child.operation == LogicalOperator::kJoin;
        const bool expected_match =
            kind == 1
                ? (child.operation == LogicalOperator::kOuterJoin &&
                   child.join_type == 0 && child.children.size() == 2 &&
                   child.children[0] == right && child.children[1] == left)
                : (child.operation == LogicalOperator::kOuterJoin &&
                   child.join_type == kind);
        if (expected_match) {
          kept_outer_kind = true;
        }
      }
    }
    EXPECT_FALSE(found_inner);
    EXPECT_TRUE(kept_outer_kind);
  }
}

TEST(CascadesTest, OuterJoinAssociativityRejectsInvalidPredicate) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId c = memo.EnsureGroup({"c"});
  const GroupId ab = memo.EnsureDerivedGroup({"a", "b"}, "ab_loj_invalid");
  memo.AddExpression(
      ab, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                            .children = {a, b},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("a", "id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("b", "id"))),
                            .join_type = 0});

  const GroupId abc =
      memo.EnsureDerivedGroup({"a", "b", "c"}, "abc_loj_invalid");
  memo.AddExpression(
      abc, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                             .children = {ab, c},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("a", "id")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("c", "id"))),
                             .join_type = 0});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(abc);

  bool found_associated = false;
  for (const auto& expr : search.GetMemo().Get(abc).expressions) {
    if (expr.operation == LogicalOperator::kOuterJoin &&
        expr.children.size() == 2) {
      if (expr.children[0] == a) {
        found_associated = true;
        break;
      }
    }
  }
  EXPECT_FALSE(found_associated);
}

TEST(CascadesTest, LogicalPropertiesAggregationAndLimitOne) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId t1 = memo.EnsureGroup({"t1"});

  const GroupId agg_group = memo.EnsureDerivedGroup({"t1"}, "agg_grouped");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {t1},
          .target_list = {NamedExpression(
              "dept", ColumnValueExp(ColumnName("t1", "dept_id")))},
          .grouping_sets = {ColumnValueExp(ColumnName("t1", "dept_id"))}});
  // R2-P0-8: when a grouping key is aliased (`t1.dept_id AS dept`), do not
  // leak the dropped raw input column `t1.dept_id` into candidate_keys.
  EXPECT_FALSE(
      memo.Get(agg_group).logical_properties.IsUniqueOn({"t1.dept_id"}));
  EXPECT_TRUE(memo.Get(agg_group).logical_properties.IsUniqueOn({"dept"}));
  EXPECT_FALSE(memo.Get(agg_group).logical_properties.max_1_row);

  const GroupId scalar_agg = memo.EnsureDerivedGroup({"t1"}, "agg_scalar");
  memo.AddExpression(
      scalar_agg,
      LogicalExpression{.operation = LogicalOperator::kAggregation,
                        .children = {t1},
                        .target_list = {NamedExpression(
                            "cnt", ColumnValueExp(ColumnName("t1", "id")))}});
  EXPECT_TRUE(memo.Get(scalar_agg).logical_properties.max_1_row);
  EXPECT_TRUE(
      memo.Get(scalar_agg).logical_properties.IsUniqueOn({"any_column"}));

  const GroupId limit_group = memo.EnsureDerivedGroup({"t1"}, "limit_one");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {t1},
                                       .limit_count = 1});
  EXPECT_TRUE(memo.Get(limit_group).logical_properties.max_1_row);
}

TEST(CascadesTest, PushSelectionThroughWindowOnPartitionColumns) {
  Memo memo;
  (void)memo.Build({"t1"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("part_col", ValueType::kInt64)})}});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win");
  const Expression rn_call = WindowFunctionCallExp(
      "row_number", {}, {ColumnValueExp(ColumnName("t1", "part_col"))}, {});
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression("rn", rn_call)},
          .partition_by = {ColumnValueExp(ColumnName("t1", "part_col"))}});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1"}, "sel_win");
  memo.AddExpression(
      sel_group,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {win_group},
          .predicate = BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "part_col")),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{10}))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "rn")),
                                  BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(Value(int64_t{5}))))});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group);

  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
  bool found_pushed_selection = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation != LogicalOperator::kSelection ||
        expr.children.size() != 1 || !expr.predicate || !*expr.predicate) {
      continue;
    }
    const std::string outer_pred = (*expr.predicate)->ToString();
    EXPECT_NE(outer_pred.find("rn"), std::string::npos);
    EXPECT_EQ(outer_pred.find("part_col"), std::string::npos);
    const Group& win_g = memo.Get(expr.children[0]);
    for (const auto& win_expr : win_g.expressions) {
      if (win_expr.operation == LogicalOperator::kWindow &&
          win_expr.children.size() == 1) {
        const Group& child_g = memo.Get(win_expr.children[0]);
        if (child_g.filter && child_g.filter->ToString().find("t1.part_col") !=
                                  std::string::npos) {
          found_pushed_selection = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_pushed_selection);
}

TEST(CascadesTest, PushLimitThroughUnionAll) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId t1 = memo.EnsureGroup({"t1"});
  const GroupId t2 = memo.EnsureGroup({"t2"});
  const GroupId union_group = memo.EnsureDerivedGroup({"t1", "t2"}, "union");
  memo.AddExpression(union_group,
                     LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                       .children = {t1, t2}});

  const GroupId limit_group = memo.EnsureDerivedGroup({"t1", "t2"}, "limit");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {union_group},
                                       .limit_count = 5,
                                       .limit_offset = 2});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_union_all"));
  bool found_pushed_limit = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kLimit && expr.limit_count == 5 &&
        expr.limit_offset == 2 && expr.children.size() == 1) {
      const Group& ug = memo.Get(expr.children[0]);
      for (const auto& u_expr : ug.expressions) {
        if (u_expr.operation == LogicalOperator::kUnionAll &&
            u_expr.children.size() == 2) {
          const Group& c1 = memo.Get(u_expr.children[0]);
          const Group& c2 = memo.Get(u_expr.children[1]);
          bool c1_limited = false;
          bool c2_limited = false;
          for (const auto& e : c1.expressions) {
            if (e.operation == LogicalOperator::kLimit && e.limit_count == 7 &&
                e.limit_offset == 0) {
              c1_limited = true;
              break;
            }
          }
          for (const auto& e : c2.expressions) {
            if (e.operation == LogicalOperator::kLimit && e.limit_count == 7 &&
                e.limit_offset == 0) {
              c2_limited = true;
              break;
            }
          }
          if (c1_limited && c2_limited) {
            found_pushed_limit = true;
            break;
          }
        }
      }
    }
  }
  EXPECT_TRUE(found_pushed_limit);
}

TEST(CascadesTest, LimitWithTiesIsNeitherPushedNorMerged) {
  for (const bool inner_ties : {false, true}) {
    Memo memo;
    (void)memo.Build({"t"});
    const GroupId base = memo.EnsureGroup({"t"});
    const GroupId setop = memo.EnsureDerivedGroup({"t"}, "union_all");
    memo.AddExpression(
        setop, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                 .children = {base, base}});
    const GroupId with_ties = memo.EnsureDerivedGroup({"t"}, "with_ties");
    memo.AddExpression(with_ties,
                       LogicalExpression{.operation = LogicalOperator::kLimit,
                                         .children = {setop},
                                         .limit_count = 7,
                                         .with_ties = true});

    const GroupId input =
        inner_ties ? with_ties
                   : memo.EnsureDerivedGroup({"t"}, "inner_plain_limit");
    if (!inner_ties) {
      memo.AddExpression(input,
                         LogicalExpression{.operation = LogicalOperator::kLimit,
                                           .children = {base},
                                           .limit_count = 7});
    }
    const GroupId root = memo.EnsureDerivedGroup({"t"}, "outer_limit");
    memo.AddExpression(root,
                       LogicalExpression{.operation = LogicalOperator::kLimit,
                                         .children = {input},
                                         .limit_count = 3,
                                         .with_ties = !inner_ties});
    const normalize::NormalizedMemoRoot norm_ties = RunRbo(memo, with_ties);
    const normalize::NormalizedMemoRoot norm_root = RunRbo(memo, root);
    EXPECT_FALSE(RboPassFired(norm_ties, "push_limit_topn_through_union_all"));
    EXPECT_FALSE(RboPassFired(norm_root, "push_limit_topn_through_union_all"));
    EXPECT_FALSE(RboPassFired(norm_root, "simplify_sorts_and_limits"));
    EXPECT_EQ(norm_ties.root, with_ties);
    EXPECT_EQ(norm_root.root, root);
  }
}

TEST(CascadesTest, InferFilterFromEquivalenceClass) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});

  const GroupId join_group = memo.EnsureDerivedGroup({"t1", "t2"}, "join");
  memo.AddExpression(
      join_group,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id")))});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1", "t2"}, "sel");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {join_group},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("t1", "id")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{10})))});

  // Keep the selection above the join to isolate equivalence-class inference.
  normalize::RboOptions opts;
  opts.disabled_passes.insert("push_filter_to_scan");

  // Stage 1b tree_equivalence_propagate fails closed when schemas are absent.
  const normalize::NormalizedMemoRoot missing_norm =
      RunRbo(memo, sel_group, opts);
  EXPECT_FALSE(RboPassFired(missing_norm, "tree_equivalence_propagate"));

  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group, opts);

  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));
  bool found_inferred_predicate = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kSelection && expr.predicate &&
        *expr.predicate) {
      const std::string pred_str = (*expr.predicate)->ToString();
      if (pred_str.find("t2.id") != std::string::npos &&
          pred_str.find("t1.id") != std::string::npos) {
        found_inferred_predicate = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_inferred_predicate);
}

// The recorded classes are pairwise ({a,b} from one join expression, {b,c}
// from another). The inference rule merges them, so a filter on `a` must
// reach `c` through the chain without any direct a=c equality.
TEST(CascadesTest, InferFilterFromEquivalenceClassTransitiveChain) {
  Memo memo;
  (void)memo.Build({"t1", "t2", "t3"});
  const GroupId t1 = memo.EnsureGroup({"t1"});
  const GroupId t2 = memo.EnsureGroup({"t2"});
  const GroupId t3 = memo.EnsureGroup({"t3"});

  const GroupId join_12 = memo.EnsureDerivedGroup({"t1", "t2"}, "join_12");
  memo.AddExpression(
      join_12, LogicalExpression{.operation = LogicalOperator::kJoin,
                                 .children = {t1, t2},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("t1", "id")),
                                     BinaryOperation::kEquals,
                                     ColumnValueExp(ColumnName("t2", "id")))});

  const GroupId join_group =
      memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "join_all");
  memo.AddExpression(
      join_group,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {join_12, t3},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t2", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t3", "id")))});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "sel");
  memo.AddExpression(
      sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {join_group},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("t1", "id")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{10})))});

  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})},
       {"t3", Schema("t3", {Column("id", ValueType::kInt64)})}});
  normalize::RboOptions opts;
  opts.disabled_passes.insert("push_filter_to_scan");
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel_group, opts);

  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));
  bool found_t3_inferred = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kSelection && expr.predicate &&
        *expr.predicate) {
      const std::string pred_str = (*expr.predicate)->ToString();
      if (pred_str.find("t3.id") != std::string::npos) {
        found_t3_inferred = true;
        break;
      }
    }
  }
  EXPECT_TRUE(found_t3_inferred);
}

TEST(CascadesTest, PushSemiJoinThroughInnerJoin) {
  Memo memo;
  (void)memo.Build({"t1", "t2", "t3"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})},
       {"t3", Schema("t3", {Column("id", ValueType::kInt64)})}});
  const GroupId t1 = memo.EnsureGroup({"t1"});
  const GroupId t2 = memo.EnsureGroup({"t2"});
  const GroupId t3 = memo.EnsureGroup({"t3"});

  const GroupId inner_join = memo.EnsureDerivedGroup({"t1", "t2"}, "join_12");
  memo.AddExpression(
      inner_join,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {t1, t2},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id")))});

  const GroupId semi_group =
      memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "semi_12_3");
  memo.AddExpression(
      semi_group,
      LogicalExpression{
          .operation = LogicalOperator::kSemiJoin,
          .children = {inner_join, t3},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t3", "id")))});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(semi_group);

  bool found_pushed_semi = false;
  for (const auto& expr : search.GetMemo().Get(semi_group).expressions) {
    if (expr.operation == LogicalOperator::kJoin && expr.children.size() == 2) {
      const Group& child_left = search.GetMemo().Get(expr.children[0]);
      for (const auto& child_expr : child_left.expressions) {
        if (child_expr.operation == LogicalOperator::kSemiJoin &&
            child_expr.children.size() == 2 && child_expr.children[0] == t1 &&
            child_expr.children[1] == t3) {
          found_pushed_semi = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_pushed_semi);
}

TEST(CascadesTest, PushLimitThroughLeftJoinRejectsUnprovenComparisonTypes) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const Schema keyed("t2", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))});
  memo.SetTableSchemas({{"t2", keyed}});
  memo.MarkProvenOneToOne("t1", "t2");
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});

  const GroupId ojoin_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "left_join");
  memo.AddExpression(
      ojoin_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "fk")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0});

  const GroupId limit_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "limit_ojoin");
  memo.AddExpression(limit_group,
                     LogicalExpression{.operation = LogicalOperator::kLimit,
                                       .children = {ojoin_group},
                                       .limit_count = 5,
                                       .limit_offset = 0});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_EQ(norm.root, limit_group);
  bool found_pushed_limit = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kLimit &&
        expr.children.size() == 1) {
      const Group& ojoin_child = memo.Get(expr.children[0]);
      for (const auto& ojoin_expr : ojoin_child.expressions) {
        if (ojoin_expr.operation == LogicalOperator::kOuterJoin &&
            ojoin_expr.children.size() == 2) {
          const Group& left_child = memo.Get(ojoin_expr.children[0]);
          for (const auto& left_expr : left_child.expressions) {
            if (left_expr.operation == LogicalOperator::kLimit &&
                left_expr.limit_count == 5 &&
                left_expr.children == std::vector<GroupId>{left}) {
              found_pushed_limit = true;
              break;
            }
          }
        }
      }
    }
  }
  // Schema-free comparison analysis cannot prove compatible operand types.
  // Reducing input evaluation must not erase an error in a later join row.
  EXPECT_FALSE(found_pushed_limit);
}

TEST(CascadesTest, PushLimitThroughLeftJoinWithoutContainmentProof) {
  // Stage 1b relaxes push_limit_through_left_join: every left row yields >= 1
  // output row, so capping the left input to (count + offset) while retaining
  // the outer Limit is sound without uniqueness or 1:1 containment when ON is
  // safe and non-throwing.
  const Schema left_schema("t1", {Column("fk", ValueType::kInt64)});
  const Schema right_schema("t2", {Column("id", ValueType::kInt64)});
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas({{"t1", left_schema}, {"t2", right_schema}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId ojoin_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "left_join_without_proof");
  ASSERT_TRUE(memo.AddExpression(
      ojoin_group,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {left, right},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("t1", "fk")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0}));
  const GroupId limit_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "limit_without_proof");
  ASSERT_TRUE(memo.AddExpression(
      limit_group, LogicalExpression{.operation = LogicalOperator::kLimit,
                                     .children = {ojoin_group},
                                     .limit_count = 5,
                                     .limit_offset = 0}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit_group);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
  bool found_pushed_limit = false;
  for (const LogicalExpression& limit : memo.Get(norm.root).expressions) {
    if (limit.operation != LogicalOperator::kLimit || limit.limit_count != 5 ||
        limit.limit_offset != 0 || limit.children.size() != 1) {
      continue;
    }
    const Group& child = memo.Get(limit.children.front());
    for (const LogicalExpression& outer : child.expressions) {
      if (outer.operation != LogicalOperator::kOuterJoin ||
          outer.join_type != 0 || outer.children.size() != 2) {
        continue;
      }
      const Group& left_child = memo.Get(outer.children[0]);
      if (std::ranges::any_of(
              left_child.expressions, [&](const LogicalExpression& item) {
                return item.operation == LogicalOperator::kLimit &&
                       item.limit_count == 5 && item.limit_offset == 0 &&
                       item.children == std::vector<GroupId>{left};
              })) {
        found_pushed_limit = true;
      }
    }
  }
  EXPECT_TRUE(found_pushed_limit);

  // Must still refuse when ON may throw (e.g. unchecked INT64 addition).
  Memo unsafe_memo;
  (void)unsafe_memo.Build({"t1", "t2"});
  unsafe_memo.SetTableSchemas({{"t1", left_schema}, {"t2", right_schema}});
  const GroupId unsafe_oj =
      unsafe_memo.EnsureDerivedGroup({"t1", "t2"}, "left_join_unsafe_on");
  ASSERT_TRUE(unsafe_memo.AddExpression(
      unsafe_oj,
      LogicalExpression{
          .operation = LogicalOperator::kOuterJoin,
          .children = {unsafe_memo.EnsureGroup({"t1"}),
                       unsafe_memo.EnsureGroup({"t2"})},
          .predicate = BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "fk")),
                                  BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1}))),
              BinaryOperation::kEquals, ColumnValueExp(ColumnName("t2", "id"))),
          .join_type = 0}));
  const GroupId unsafe_limit =
      unsafe_memo.EnsureDerivedGroup({"t1", "t2"}, "limit_unsafe_on");
  ASSERT_TRUE(unsafe_memo.AddExpression(
      unsafe_limit, LogicalExpression{.operation = LogicalOperator::kLimit,
                                      .children = {unsafe_oj},
                                      .limit_count = 5,
                                      .limit_offset = 0}));

  const normalize::NormalizedMemoRoot unsafe_norm =
      RunRbo(unsafe_memo, unsafe_limit);

  EXPECT_FALSE(RboPassFired(unsafe_norm, "push_limit_topn_through_join"));
  EXPECT_EQ(unsafe_norm.root, unsafe_limit);
}

TEST(CascadesTest, MergeAdjacentWindows) {
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId inner_win = memo.EnsureDerivedGroup({"t"}, "inner_win");
  const Expression dept = ColumnValueExp(ColumnName("t", "dept"));
  const Expression w1 = WindowFunctionCallExp(
      "sum", {ColumnValueExp(ColumnName("t", "v1"))}, {dept}, {});
  const Expression w2 = WindowFunctionCallExp(
      "sum", {ColumnValueExp(ColumnName("t", "v2"))}, {dept}, {});
  memo.AddExpression(
      inner_win, LogicalExpression{.operation = LogicalOperator::kWindow,
                                   .children = {scan},
                                   .target_list = {NamedExpression("w1", w1)},
                                   .sort_ascending = {true},
                                   .sort_nulls_first = {false},
                                   .partition_by = {dept}});

  const GroupId outer_win = memo.EnsureDerivedGroup({"t"}, "outer_win");
  memo.AddExpression(
      outer_win, LogicalExpression{.operation = LogicalOperator::kWindow,
                                   .children = {inner_win},
                                   .target_list = {NamedExpression("w2", w2)},
                                   .sort_ascending = {true},
                                   .sort_nulls_first = {false},
                                   .partition_by = {dept}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer_win);

  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));
  bool found_merged = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kWindow &&
        expr.children == std::vector<GroupId>{scan} &&
        expr.target_list.size() == 2) {
      found_merged = true;
      break;
    }
  }
  EXPECT_TRUE(found_merged);
}

TEST(CascadesTest, JoinIdentityDummyEliminatesDummySide) {
  Memo memo;
  (void)memo.Build({"a"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId dummy = memo.EnsureDerivedGroup({}, "dummy");
  ASSERT_TRUE(memo.AddExpression(
      dummy, LogicalExpression{.operation = LogicalOperator::kDummyScan}));
  const GroupId cross = memo.EnsureDerivedGroup({"a"}, "cross_dummy");
  ASSERT_TRUE(memo.AddExpression(
      cross, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                               .children = {left, dummy}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, cross);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  // The DummyScan side contributes one row with no columns, so the normalized
  // root collapses directly to the {a} scan group.
  const bool scan_present = std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kScan;
      });
  EXPECT_TRUE(scan_present);
}

TEST(CascadesTest, CountStarRewriteOnNotNullColumn) {
  Memo memo;
  const Schema schema(
      "t", {Column("c", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  memo.SetTableSchemas({{"t", schema}});
  (void)memo.Build({"t"});
  const GroupId input = memo.EnsureGroup({"t"});
  const GroupId agg = memo.EnsureDerivedGroup({"t"}, "agg_count");
  ASSERT_TRUE(memo.AddExpression(
      agg,
      LogicalExpression{.operation = LogicalOperator::kAggregation,
                        .children = {input},
                        .target_list = {NamedExpression(
                            "n", AggregateExpressionExp(
                                     AggregationType::kCount,
                                     ColumnValueExp(ColumnName("t", "c"))))}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, agg);

  EXPECT_TRUE(RboPassFired(norm, "simplify_aggregates"));
  bool found_star = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation != LogicalOperator::kAggregation) {
      continue;
    }
    for (const NamedExpression& target : expression.target_list) {
      if (target.expression &&
          target.expression->Type() == TypeTag::kAggregateExp &&
          target.expression->AsAggregateExpression().GetType() ==
              AggregationType::kCount &&
          !target.expression->AsAggregateExpression().Child()) {
        found_star = true;
      }
    }
  }
  EXPECT_TRUE(found_star);
}

TEST(CascadesTest, CountStarRewriteKeepsNullableColumn) {
  Memo memo;
  const Schema schema("t", {Column("c", ValueType::kInt64)});
  memo.SetTableSchemas({{"t", schema}});
  (void)memo.Build({"t"});
  const GroupId input = memo.EnsureGroup({"t"});
  const GroupId agg = memo.EnsureDerivedGroup({"t"}, "agg_count_null");
  ASSERT_TRUE(memo.AddExpression(
      agg,
      LogicalExpression{.operation = LogicalOperator::kAggregation,
                        .children = {input},
                        .target_list = {NamedExpression(
                            "n", AggregateExpressionExp(
                                     AggregationType::kCount,
                                     ColumnValueExp(ColumnName("t", "c"))))}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, agg);

  EXPECT_FALSE(RboPassFired(norm, "simplify_aggregates"));
  EXPECT_EQ(norm.root, agg);
  const bool found_star = std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kAggregation) {
          return false;
        }
        return std::ranges::any_of(
            expression.target_list, [](const NamedExpression& target) {
              return target.expression &&
                     target.expression->Type() == TypeTag::kAggregateExp &&
                     target.expression->AsAggregateExpression().GetType() ==
                         AggregationType::kCount &&
                     !target.expression->AsAggregateExpression().Child();
            });
      });
  EXPECT_FALSE(found_star);
}

TEST(CascadesTest, TopNPushThroughInnerJoinOnForeignKey) {
  // DISABLED-RULE counterexample (docs/cascades_optimizer.md):
  // topn_push_through_inner_join pushed TopN(Join(L, R)) ->
  // Join(TopN(L), R) when the right keys were unique and the left keys NOT
  // NULL.  That gate proves "at most one match per left row", not "exactly
  // one": with L = {2, 3, 4, 5, 6} and R = {5, 6}, TopN(L, a ASC, 1) = {2}
  // joins to zero rows, while the correct first join output is a = 5.
  // The rule must stay disabled until ">= 1 match per left row" is provable
  // from memo metadata.
  Memo memo;
  const Schema orders_schema(
      "orders",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("user_id", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Schema users_schema(
      "users",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey))});
  memo.SetTableSchemas({{"orders", orders_schema}, {"users", users_schema}});
  const Expression join_key = BinaryExpressionExp(
      ColumnValueExp(ColumnName("orders", "user_id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("users", "id")));
  const GroupId root =
      memo.Build({"orders", "users"}, {{join_key, {"orders", "users"}}});
  const GroupId topn = memo.EnsureDerivedGroup({"orders", "users"}, "topn_fk");
  ASSERT_TRUE(memo.AddExpression(
      topn, LogicalExpression{
                .operation = LogicalOperator::kTopN,
                .children = {root},
                .target_list = {NamedExpression(
                    "", ColumnValueExp(ColumnName("orders", "user_id")))},
                .sort_ascending = {true},
                .limit_count = 5,
                .limit_offset = 0}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  bool found_pushed = false;
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (group.relations != std::vector<std::string>{"orders"}) {
      continue;
    }
    if (std::ranges::any_of(group.expressions, [](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kTopN;
        })) {
      found_pushed = true;
      break;
    }
  }
  EXPECT_FALSE(found_pushed);
}

TEST(CascadesTest, SplitWindowSeparatesPartitionSpecs) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId input = memo.EnsureGroup({"t"});
  const Expression first =
      WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "x"))},
                            {ColumnValueExp(ColumnName("t", "p"))}, {});
  const Expression second =
      WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "y"))},
                            {ColumnValueExp(ColumnName("t", "q"))}, {});
  const GroupId window = memo.EnsureDerivedGroup({"t"}, "window_split");
  ASSERT_TRUE(memo.AddExpression(
      window, LogicalExpression{
                  .operation = LogicalOperator::kWindow,
                  .children = {input},
                  .target_list = {NamedExpression("s1", first),
                                  NamedExpression("s2", second)},
                  .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, window);

  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));
  // The outer alternative keeps one spec; the other spec must appear in a
  // stacked window below it.
  bool found_stacked = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation != LogicalOperator::kWindow ||
        expression.children.size() != 1 || expression.target_list.size() != 1) {
      continue;
    }
    for (const LogicalExpression& child :
         memo.Get(expression.children[0]).expressions) {
      if (child.operation == LogicalOperator::kWindow &&
          child.target_list.size() == 1) {
        found_stacked = true;
      }
    }
  }
  EXPECT_TRUE(found_stacked);
}

TEST(CascadesTest, ValuesFoldIntoUnionAll) {
  Memo memo;
  (void)memo.Build({"t"});
  const Schema schema("", {Column("x", ValueType::kInt64)});
  const GroupId left = memo.EnsureDerivedGroup({"t"}, "values_left");
  ASSERT_TRUE(memo.AddExpression(
      left, LogicalExpression{.operation = LogicalOperator::kValues,
                              .values = {Row({Value(1)})},
                              .output_schema = schema}));
  const GroupId right = memo.EnsureDerivedGroup({"t"}, "values_right");
  ASSERT_TRUE(memo.AddExpression(
      right, LogicalExpression{.operation = LogicalOperator::kValues,
                               .values = {Row({Value(2)})},
                               .output_schema = schema}));
  const GroupId union_group = memo.EnsureDerivedGroup({"t"}, "union_fold");
  ASSERT_TRUE(memo.AddExpression(
      union_group, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                     .children = {left, right}}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, union_group);

  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));
  bool found_folded = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation == LogicalOperator::kValues &&
        expression.values.size() == 2) {
      found_folded = true;
    }
  }
  EXPECT_TRUE(found_folded);
}

TEST(CascadesTest, OuterNestedLoopPlansNonEquiLeftJoin) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  ASSERT_TRUE(memo.AddExpression(
      left, LogicalExpression{
                .operation = LogicalOperator::kValues,
                .values = {Row({Value(1)})},
                .output_schema = Schema(
                    "", {Column(ColumnName("a", "x"), ValueType::kInt64)})}));
  const GroupId right = memo.EnsureGroup({"b"});
  ASSERT_TRUE(memo.AddExpression(
      right, LogicalExpression{
                 .operation = LogicalOperator::kValues,
                 .values = {Row({Value(2)})},
                 .output_schema = Schema(
                     "", {Column(ColumnName("b", "y"), ValueType::kInt64)})}));
  const GroupId outer = memo.EnsureDerivedGroup({"a", "b"}, "outer_nl");
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                               .children = {left, right},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("a", "x")),
                                   BinaryOperation::kLessThan,
                                   ColumnValueExp(ColumnName("b", "y"))),
                               .join_type = 0}));
  SearchEngine search(std::move(memo), RuleSet::Default());
  // Scans need catalog tables; keep only table-free implementations so the
  // single-relation children plan through their Values alternatives.
  ImplementationRuleSet rules;
  for (const ImplementationRule& rule :
       tinylamb::DefaultImplementationRules().Rules()) {
    // No catalog tables here (scans need them), and the hash/merge outer
    // rule cannot serve a non-equi predicate, so the only remaining outer
    // implementation is the nested loop.
    if (rule.Name() != "scan" && rule.Name() != "hash_join") {
      rules.Add(rule);
    }
  }
  const std::optional<BestPlan> best =
      search.Optimize(outer, PhysicalProperties{}, rules);
  ASSERT_TRUE(best.has_value());
  if (!best) {
    return;
  }
  EXPECT_NE(best->plan->ToString().find("Left Outer Join"), std::string::npos);
}

TEST(CascadesTest, AppliedRuleNamesTrackFiredRules) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);
  EXPECT_TRUE(search.AppliedRuleNames().contains("join_commutativity"));
}

TEST(CascadesTest, SearchStepBudgetDegradesToBestSoFar) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b", "c"});
  SearchEngine limited(std::move(memo), RuleSet::Default());
  limited.SetStepBudget(3);
  limited.ExploreForTest(root);
  EXPECT_TRUE(limited.BudgetExhausted());
  EXPECT_FALSE(limited.ExploreLimitReached());

  Memo full_memo;
  const GroupId full_root = full_memo.Build({"a", "b", "c"});
  SearchEngine full(std::move(full_memo), RuleSet::Default());
  full.ExploreForTest(full_root);
  EXPECT_FALSE(full.BudgetExhausted());
  // The budgeted exploration still covers the initial join tree.
  EXPECT_GE(limited.GetMemo().ExpressionCount(root), 1U);
}

TEST(CascadesTest, TopNWithTiesCarriesPayload) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId input = memo.EnsureGroup({"t"});
  const GroupId topn = memo.EnsureDerivedGroup({"t"}, "topn_ties");
  LogicalExpression with_ties{.operation = LogicalOperator::kTopN,
                              .children = {input},
                              .target_list = {NamedExpression(
                                  "", ColumnValueExp(ColumnName("t", "x")))},
                              .sort_ascending = {true},
                              .limit_count = 2,
                              .limit_offset = 0,
                              .with_ties = true};
  LogicalExpression without_ties = with_ties;
  without_ties.with_ties = false;
  EXPECT_NE(with_ties.Fingerprint(), without_ties.Fingerprint());
  ASSERT_TRUE(memo.AddExpression(topn, std::move(with_ties)));
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(topn);
  const bool ties_kept = std::ranges::any_of(
      search.GetMemo().Get(topn).expressions,
      [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kTopN &&
               expression.with_ties;
      });
  EXPECT_TRUE(ties_kept);
}

TEST(CascadesTest, ExploreTwiceReachesSameFixpoint) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b", "c"});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);
  const size_t groups_once = search.GetMemo().GroupCount();
  const size_t root_exprs_once = search.GetMemo().ExpressionCount(root);
  search.ExploreForTest(root);
  EXPECT_EQ(search.GetMemo().GroupCount(), groups_once);
  EXPECT_EQ(search.GetMemo().ExpressionCount(root), root_exprs_once);
}

TEST(CascadesTest, SpillCostIsMonotone) {
  const std::vector<double> row_counts = {
      0.0,   0.1,   0.5,    0.9,    1.0,     1.05,    1.1,
      1.5,   2.0,   5.0,    10.0,   20.0,    50.0,    100.0,
      250.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0, 100000.0};

  // Memory spill cost monotonicity.
  MemoryBudget budget{.max_memory_bytes = 64.0 * 1024.0,
                      .row_size_bytes = 64.0,
                      .io_spill_cost_multiplier = 3.5};
  for (OperatorCostKind kind :
       {OperatorCostKind::kSort, OperatorCostKind::kHashJoin}) {
    for (size_t i = 1; i < row_counts.size(); ++i) {
      double spill_prev =
          EstimateMemorySpillCost(kind, row_counts[i - 1], budget);
      double spill_curr = EstimateMemorySpillCost(kind, row_counts[i], budget);
      EXPECT_LE(spill_prev, spill_curr + 1e-9)
          << "Spill cost not monotonic for kind " << static_cast<int>(kind)
          << " between " << row_counts[i - 1] << " and " << row_counts[i];
    }
  }
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinWithForeignKey) {
  TopNProvenJoinFixture fixture(/*fk=*/true, /*mark=*/false);
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_TRUE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinRejectsNullableForeignKey) {
  TopNProvenJoinFixture fixture(true, false, "dim(id)", false);
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinRejectsFilteredOtherSide) {
  // The FK certificate is scan-free: it cannot see that the other side's
  // WHERE conjunct (`dim.val > 0`) removes exactly the row it guarantees, so
  // a fact row inside the pushed top-(limit+offset) prefix would keep a
  // joined row the plain join filters away.
  TopNProvenJoinFixture fixture(/*fk=*/true, /*mark=*/false,
                                /*fk_reference=*/"dim(id)",
                                /*filter_null=*/true, /*residual=*/false,
                                /*other_side_filter=*/true);
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest,
     TopNPushThroughProvenOneToOneJoinRejectsFilteredOtherSideWithSnapshot) {
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/true,
                                /*fk_reference=*/"dim(id)",
                                /*filter_null=*/true, /*residual=*/false,
                                /*other_side_filter=*/true);

  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughJoinAcceptsSnapshotInclusionProof) {
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/false);
  std::vector<std::string> asked;
  normalize::RboOptions opts;
  opts.snapshot_fk_proof =
      [&](const std::string& child_rel, const std::string& child_col,
          const std::string& parent_rel, const std::string& parent_col) {
        asked.push_back(child_rel + "." + child_col + "->" + parent_rel + "." +
                        parent_col);
        return true;
      };

  const normalize::NormalizedMemoRoot norm =
      RunRbo(fixture.memo, fixture.topn, opts);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_TRUE(fixture.HasPushedTopN(fixture.memo));
  EXPECT_NE(std::ranges::find(asked, "fact.dim_id->dim.id"), asked.end());
}

TEST(CascadesTest, TopNPushThroughJoinRejectsFailedSnapshotInclusionProof) {
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/false);
  normalize::RboOptions opts;
  opts.snapshot_fk_proof = [](const std::string&, const std::string&,
                              const std::string&,
                              const std::string&) { return false; };

  const normalize::NormalizedMemoRoot norm =
      RunRbo(fixture.memo, fixture.topn, opts);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TransitiveEquiJoinClosureAddsOnlySameTypedMissingPairs) {
  Column ci("s", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const std::unordered_map<std::string, Schema> schemas = {
      {"a", Schema("ta", {Column("x", ValueType::kInt64),
                          Column("s", ValueType::kVarChar)})},
      {"b", Schema("tb", {Column("y", ValueType::kInt64),
                          Column("s", ValueType::kVarChar)})},
      {"c", Schema("tc", {Column("z", ValueType::kInt64), ci})},
      {"d", Schema("td", {Column("w", ValueType::kDouble)})}};
  const auto eq = [](const char* l_rel, const char* l, const char* r_rel,
                     const char* r) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(l_rel, l)),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(r_rel, r)));
  };

  const std::vector<Expression> closed = normalize::TransitiveEquiJoinClosure(
      {eq("a", "x", "b", "y"), eq("b", "y", "c", "z")}, schemas);
  const std::vector<Expression> mixed_type =
      normalize::TransitiveEquiJoinClosure(
          {eq("a", "x", "b", "y"), eq("b", "y", "d", "w")}, schemas);
  const std::vector<Expression> mixed_collation =
      normalize::TransitiveEquiJoinClosure(
          {eq("a", "s", "b", "s"), eq("b", "s", "c", "s")}, schemas);
  const std::vector<Expression> already_closed =
      normalize::TransitiveEquiJoinClosure(
          {eq("a", "x", "b", "y"), eq("b", "y", "c", "z"),
           eq("c", "z", "a", "x")},
          schemas);

  ASSERT_EQ(closed.size(), 1U);
  EXPECT_EQ(closed[0]->ToString(), eq("a", "x", "c", "z")->ToString());
  EXPECT_TRUE(mixed_type.empty());
  EXPECT_TRUE(mixed_collation.empty());
  EXPECT_TRUE(already_closed.empty());
}

TEST(CascadesTest,
     MixedJoinEnumerationSplitsSafeConjunctsAroundUnsafeResidual) {
  // (a JOIN b ON a.k = b.k) JOIN c ON b.k = c.k AND a.k = c.k
  //                                 AND a.x + c.y > 3
  // The INT64 addition may overflow, so it must never run on a x c pairs
  // that b would have rejected. The two safe equalities still become binary
  // edges, so {a, c} may join first; the residual keeps the whole {a, b, c}
  // TES and lands only on the cut that completes the subtree.
  const Schema a_schema(
      "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema b_schema("b", {Column("k", ValueType::kInt64)});
  const Schema c_schema(
      "c", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
  Memo memo;
  memo.SetTableSchemas({{"a", a_schema}, {"b", b_schema}, {"c", c_schema}});
  (void)memo.Build({"a", "b", "c"});
  const auto scan = [&](const char* rel, const Schema& schema) {
    const GroupId g = memo.EnsureGroup({rel});
    memo.AddExpression(g, LogicalExpression{.operation = LogicalOperator::kScan,
                                            .table = rel,
                                            .output_schema = schema});
    return g;
  };
  const GroupId ga = scan("a", a_schema);
  const GroupId gb = scan("b", b_schema);
  const GroupId gc = scan("c", c_schema);
  const auto col_eq = [](const char* l, const char* r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  const Expression residual = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kAdd,
                          ColumnValueExp("c.y")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{3})));
  const GroupId g_ab = memo.EnsureDerivedGroup({"a", "b"}, "ab_written");
  memo.AddExpression(g_ab, memo.NewJoin(ga, gb, col_eq("a.k", "b.k")));
  const GroupId g_top = memo.EnsureDerivedGroup({"a", "b", "c"}, "abc_written");
  memo.AddExpression(
      g_top, memo.NewJoin(g_ab, gc,
                          CombineConjuncts({col_eq("b.k", "c.k"),
                                            col_eq("a.k", "c.k"), residual})));
  const std::string residual_text = residual->ToString();
  const auto carries_residual = [&](const LogicalExpression& e) {
    return e.predicate.has_value() &&
           std::ranges::any_of(SplitConjuncts(*e.predicate),
                               [&](const Expression& c) {
                                 return c && c->ToString() == residual_text;
                               });
  };
  const auto rel_set = [](const Group& g) {
    return std::set<std::string>(g.relations.begin(), g.relations.end());
  };
  const std::set<std::string> ac{"a", "c"};
  const std::set<std::string> b_only{"b"};

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(g_top);

  const Memo& out = search.GetMemo();
  bool ac_first = false;
  bool residual_on_every_ac_first_cut = true;
  for (const LogicalExpression& e : out.Get(out.FindGroup(g_top)).expressions) {
    if (e.operation != LogicalOperator::kJoin || e.children.size() != 2) {
      continue;
    }
    const auto l = rel_set(out.Get(out.FindGroup(e.children[0])));
    const auto r = rel_set(out.Get(out.FindGroup(e.children[1])));
    if ((l == ac && r == b_only) || (l == b_only && r == ac)) {
      ac_first = true;
      residual_on_every_ac_first_cut &= carries_residual(e);
    }
  }
  bool residual_below_root = false;
  for (GroupId g = 0; g < out.GroupCount(); ++g) {
    if (out.FindGroup(g) != g || out.Get(g).relations.size() >= 3) {
      continue;
    }
    for (const LogicalExpression& e : out.Get(g).expressions) {
      residual_below_root |= carries_residual(e);
    }
  }
  EXPECT_TRUE(ac_first);
  EXPECT_TRUE(residual_on_every_ac_first_cut);
  EXPECT_FALSE(residual_below_root);
}

TEST(CascadesTest, InListToSemiJoinRejectsCaseInsensitiveColumn) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {Column("id", ValueType::kInt64), ci_col});

  Memo memo;
  memo.SetTableSchemas({{"t", schema}});
  (void)memo.Build({"t"});
  const GroupId scan = memo.EnsureGroup({"t"});
  memo.AddExpression(scan,
                     LogicalExpression{.operation = LogicalOperator::kScan,
                                       .table = "t",
                                       .output_schema = schema});
  const Expression col_expr = ColumnValueExp(ColumnName("t", "s"));
  const Expression or_pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(col_expr, BinaryOperation::kEquals,
                              ConstantValueExp(Value("Apple"))),
          BinaryOperation::kOr,
          BinaryExpressionExp(col_expr, BinaryOperation::kEquals,
                              ConstantValueExp(Value("Banana")))),
      BinaryOperation::kOr,
      BinaryExpressionExp(col_expr, BinaryOperation::kEquals,
                          ConstantValueExp(Value("Cherry"))));
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "ci_in_list");
  memo.AddExpression(sel,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {scan},
                                       .predicate = or_pred,
                                       .output_schema = schema});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);

  EXPECT_FALSE(search.AppliedRuleNames().contains("in_list_to_semi_join"));
}

TEST(CascadesTest,
     TopNPushThroughProvenOneToOneJoinRejectsWrongForeignKeyColumn) {
  TopNProvenJoinFixture fixture(true, false, "dim(code)");
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinRejectsResidual) {
  {
    TopNProvenJoinFixture fixture(false, true, "dim(id)", true, true);
    const normalize::RboOptions opts{
        .disabled_passes = {"push_filter_to_scan"}};
    const normalize::NormalizedMemoRoot norm =
        RunRbo(fixture.memo, fixture.topn, opts);
    EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
    EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
  }
  {
    // A cross-side residual cannot be pushed to either scan, so full Stage 1b
    // RBO must still refuse pushing TopN onto the fact side.
    TopNProvenJoinFixture fixture(false, true, "dim(id)", true, false);
    const Expression cross_pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("fact", "dim_id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("dim", "id"))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("fact", "payload")),
                            BinaryOperation::kGreaterThan,
                            ColumnValueExp(ColumnName("dim", "val"))));
    const GroupId join =
        fixture.memo.EnsureDerivedGroup({"fact", "dim"}, "cross_res_join");
    ASSERT_TRUE(fixture.memo.AddExpression(
        join, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {fixture.fact, fixture.dim},
                                .predicate = cross_pred}));
    const GroupId topn =
        fixture.memo.EnsureDerivedGroup({"fact", "dim"}, "cross_res_topn");
    ASSERT_TRUE(fixture.memo.AddExpression(
        topn,
        LogicalExpression{.operation = LogicalOperator::kTopN,
                          .children = {join},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("fact", "id")))},
                          .sort_ascending = {true},
                          .sort_nulls_first = {std::nullopt},
                          .limit_count = 5,
                          .limit_offset = 0}));
    const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, topn);
    EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
    EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
  }
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinWithSnapshotProof) {
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/true);
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_TRUE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinSkipsWithoutProof) {
  // Uniqueness on dim.id alone must NOT fire the rule (the D5 disabled-rule
  // counterexample: an unmatched fact row inside the TopN prefix).
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/false);
  const normalize::NormalizedMemoRoot norm = RunRbo(fixture.memo, fixture.topn);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  EXPECT_FALSE(fixture.HasPushedTopN(fixture.memo));
}

TEST(CascadesTest, TopNPushThroughProvenKeepsJoinPredicatesSeparate) {
  // D1: two joins with different predicates over the same relations must not
  // share one pushed-join group, or the best plan could pair a TopN with the
  // wrong predicate's rows.
  TopNProvenJoinFixture fixture(/*fk=*/false, /*mark=*/true);
  const GroupId fact = fixture.fact;
  const GroupId dim = fixture.dim;
  Memo memo = std::move(fixture.memo);
  std::unordered_set<GroupId> pushed_join_groups;
  std::unordered_set<std::string> pushed_join_tags;
  std::unordered_set<std::string> pushed_join_preds;
  for (const char* outer_col : {"dim_id", "payload"}) {
    const std::string suffix(outer_col);
    const GroupId join =
        memo.EnsureDerivedGroup({"fact", "dim"}, "pred_join_" + suffix);
    ASSERT_TRUE(memo.AddExpression(
        join,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {fact, dim},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("fact", outer_col)),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("dim", "id")))}));
    const GroupId topn =
        memo.EnsureDerivedGroup({"fact", "dim"}, "topn_" + suffix);
    ASSERT_TRUE(memo.AddExpression(
        topn,
        LogicalExpression{.operation = LogicalOperator::kTopN,
                          .children = {join},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("fact", "id")))},
                          .sort_ascending = {true},
                          .sort_nulls_first = {std::nullopt},
                          .limit_count = 5,
                          .limit_offset = 0}));
    const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);
    EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation != LogicalOperator::kTopN ||
          expr.children.size() != 1) {
        continue;
      }
      const GroupId jid = expr.children[0];
      const Group& jgroup = memo.Get(jid);
      if (!jgroup.tag.starts_with("topn_proven_join:")) {
        continue;
      }
      pushed_join_groups.insert(jid);
      pushed_join_tags.insert(jgroup.tag);
      ASSERT_EQ(jgroup.expressions.size(), 1U);
      const LogicalExpression& jexpr = jgroup.expressions.front();
      ASSERT_EQ(jexpr.operation, LogicalOperator::kJoin);
      ASSERT_TRUE(jexpr.predicate.has_value());
      ASSERT_TRUE(*jexpr.predicate != nullptr);
      pushed_join_preds.insert((*jexpr.predicate)->ToString());
    }
  }
  // fact.payload is not a foreign key and has no snapshot mark issues here
  // (the mark covers the pair, both predicates share it), so both fire and
  // each gets its own distinct pushed-join group and predicate.
  EXPECT_EQ(pushed_join_groups.size(), 2U);
  EXPECT_EQ(pushed_join_tags.size(), 2U);
  EXPECT_EQ(pushed_join_preds.size(), 2U);
}

TEST(CascadesTest, TopNPushThroughProvenOneToOneJoinSkipsNonLocalKeys) {
  // TopN keys spanning both sides (with a non-unique leading fact key) cannot
  // be evaluated on one side alone.
  TopNProvenJoinFixture fixture(/*fk=*/true, /*mark=*/false);
  Memo memo = std::move(fixture.memo);
  const GroupId join =
      memo.EnsureDerivedGroup({"fact", "dim"}, "inner_join_wide");
  memo.AddExpression(
      join, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {fixture.fact, fixture.dim},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("fact", "dim_id")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("dim", "id")))});
  const GroupId wide_topn =
      memo.EnsureDerivedGroup({"fact", "dim"}, "topn_wide");
  memo.AddExpression(
      wide_topn,
      LogicalExpression{
          .operation = LogicalOperator::kTopN,
          .children = {join},
          .target_list = {
              NamedExpression("",
                              ColumnValueExp(ColumnName("fact", "payload"))),
              NamedExpression("", ColumnValueExp(ColumnName("dim", "val")))},
          .sort_ascending = {true, true},
          .sort_nulls_first = {std::nullopt, std::nullopt},
          .limit_count = 5,
          .limit_offset = 0});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, wide_topn);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
  // No pushed TopN over the fact side may appear for the wide key set.
  bool pushed = false;
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (!group.tag.starts_with("topn_proven_one_to_one:")) {
      continue;
    }
    for (const auto& expr : group.expressions) {
      if (expr.operation == LogicalOperator::kTopN &&
          expr.target_list.size() == 2) {
        pushed = true;
      }
    }
  }
  EXPECT_FALSE(pushed);

  // When the leading key IS a unique PK (`fact.id`), simplify_sorts_and_limits
  // soundly prunes redundant trailing `dim.val` and
  // push_limit_topn_through_join pushes the resulting local TopN(fact.id).
  TopNProvenJoinFixture pk_fixture(/*fk=*/true, /*mark=*/false);
  Memo pk_memo = std::move(pk_fixture.memo);
  const GroupId pk_join =
      pk_memo.EnsureDerivedGroup({"fact", "dim"}, "inner_join_pk_wide");
  pk_memo.AddExpression(
      pk_join,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {pk_fixture.fact, pk_fixture.dim},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("fact", "dim_id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("dim", "id")))});
  const GroupId pk_topn =
      pk_memo.EnsureDerivedGroup({"fact", "dim"}, "topn_pk_wide");
  pk_memo.AddExpression(
      pk_topn,
      LogicalExpression{
          .operation = LogicalOperator::kTopN,
          .children = {pk_join},
          .target_list = {
              NamedExpression("", ColumnValueExp(ColumnName("fact", "id"))),
              NamedExpression("", ColumnValueExp(ColumnName("dim", "val")))},
          .sort_ascending = {true, true},
          .sort_nulls_first = {std::nullopt, std::nullopt},
          .limit_count = 5,
          .limit_offset = 0});
  const normalize::NormalizedMemoRoot pk_norm = RunRbo(pk_memo, pk_topn);
  EXPECT_TRUE(RboPassFired(pk_norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(RboPassFired(pk_norm, "push_limit_topn_through_join"));
}

TEST(CascadesTest, OrToUnionSplitsTwoBranchDisjunction) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId base = memo.EnsureGroup({"t"});
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "or_sel");
  Expression predicate = BinaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                         UnaryOperation::kIsNull),
      BinaryOperation::kOr,
      UnaryExpressionExp(ColumnValueExp(ColumnName("t", "b")),
                         UnaryOperation::kIsNull));
  memo.AddExpression(sel,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {base},
                                       .predicate = predicate});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);
  EXPECT_TRUE(search.AppliedRuleNames().contains("or_to_union"));
  bool found_union = false;
  size_t branch_selections = 0;
  for (const auto& expr : search.GetMemo().Get(sel).expressions) {
    if (expr.operation != LogicalOperator::kUnionAll ||
        expr.children.size() != 2) {
      continue;
    }
    found_union = true;
    for (const GroupId branch : expr.children) {
      for (const auto& branch_expr : search.GetMemo().Get(branch).expressions) {
        if (branch_expr.operation == LogicalOperator::kSelection) {
          ++branch_selections;
        }
      }
    }
  }
  EXPECT_TRUE(found_union);
  EXPECT_EQ(branch_selections, 2U);
}

TEST(CascadesTest, OrToUnionSkipsSameColumnEqualities) {
  // Same-column `a=1 OR a=2` folds to IN instead; a deduping union would
  // only add overhead there.
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId base = memo.EnsureGroup({"t"});
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "or_same_col");
  Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  memo.AddExpression(sel,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {base},
                                       .predicate = predicate});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);
  EXPECT_FALSE(search.AppliedRuleNames().contains("or_to_union"));
}

TEST(CascadesTest, OrToUnionSplitsThreeBranchDisjunction) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId base = memo.EnsureGroup({"t"});
  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "or_three");
  auto is_null = [](const char* column) {
    return UnaryExpressionExp(ColumnValueExp(ColumnName("t", column)),
                              UnaryOperation::kIsNull);
  };
  Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(is_null("a"), BinaryOperation::kOr, is_null("b")),
      BinaryOperation::kOr, is_null("c"));
  memo.AddExpression(sel,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {base},
                                       .predicate = predicate});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel);
  EXPECT_TRUE(search.AppliedRuleNames().contains("or_to_union"));
  bool found_union = false;
  size_t branch_selections = 0;
  for (const auto& expr : search.GetMemo().Get(sel).expressions) {
    if (expr.operation != LogicalOperator::kUnionAll ||
        expr.children.size() != 3) {
      continue;
    }
    found_union = true;
    for (const GroupId branch : expr.children) {
      for (const auto& branch_expr : search.GetMemo().Get(branch).expressions) {
        if (branch_expr.operation == LogicalOperator::kSelection) {
          ++branch_selections;
        }
      }
    }
  }
  EXPECT_TRUE(found_union);
  EXPECT_EQ(branch_selections, 3U);
}

TEST(CascadesTest, OrToUnionSplitsMultiRelationDisjunction) {
  Memo memo;
  (void)memo.Build({"left_table", "right_table"});
  const GroupId left = memo.EnsureGroup({"left_table"});
  const GroupId right = memo.EnsureGroup({"right_table"});
  const GroupId join_group =
      memo.EnsureDerivedGroup({"left_table", "right_table"}, "multi_or_join");
  ASSERT_TRUE(memo.AddExpression(
      join_group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {left, right}}));
  const GroupId selection =
      memo.EnsureDerivedGroup({"left_table", "right_table"}, "multi_or_filter");
  const Expression predicate = BinaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp(ColumnName("left_table", "a")),
                         UnaryOperation::kIsNull),
      BinaryOperation::kOr,
      UnaryExpressionExp(ColumnValueExp(ColumnName("right_table", "b")),
                         UnaryOperation::kIsNull));
  ASSERT_TRUE(memo.AddExpression(
      selection, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {join_group},
                                   .predicate = predicate}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(selection);
  EXPECT_TRUE(search.AppliedRuleNames().contains("or_to_union"));
  EXPECT_TRUE(std::ranges::any_of(search.GetMemo().Get(selection).expressions,
                                  [](const LogicalExpression& expression) {
                                    return expression.operation ==
                                               LogicalOperator::kUnionAll &&
                                           expression.children.size() == 2;
                                  }));
}

TEST(CascadesTest, OrToUnionFiresOnScanGroupWithFilterAndResidualConjunct) {
  auto eq_const = [](const char* col, int64_t val) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("t", col)),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(val)));
  };

  {
    Memo memo;
    (void)memo.Build({"t"});
    memo.SetTableSchemas(
        {{"t", Schema("t", {Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64)})}});
    const GroupId scan = memo.EnsureGroup({"t"});
    ASSERT_TRUE(memo.MergeScanFilter(
        scan, BinaryExpressionExp(eq_const("a", 1), BinaryOperation::kOr,
                                  eq_const("b", 2))));

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(scan);

    EXPECT_TRUE(search.AppliedRuleNames().contains("or_to_union"));
    bool found_union = false;
    for (const LogicalExpression& expr :
         search.GetMemo().Get(scan).expressions) {
      if (expr.operation != LogicalOperator::kUnionAll ||
          expr.children.size() != 2) {
        continue;
      }
      found_union = true;
      for (const GroupId branch : expr.children) {
        const Group& bg = search.GetMemo().Get(branch);
        EXPECT_TRUE(bg.tag.starts_with("or_union_branch:")) << bg.tag;
        EXPECT_TRUE(bg.branch_local);
        ASSERT_TRUE(bg.filter);
        // Branch filters must stay index-sargable (no outer IS TRUE wrapper).
        EXPECT_EQ(bg.filter->ToString().find("IS TRUE"), std::string::npos)
            << bg.filter->ToString();
        EXPECT_TRUE(std::ranges::any_of(bg.expressions, [](const auto& be) {
          return be.operation == LogicalOperator::kScan;
        }));
      }
    }
    EXPECT_TRUE(found_union);
  }

  {
    Memo memo;
    const Expression j_tu = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("u", "id")));
    const Expression j_uv = BinaryExpressionExp(
        ColumnValueExp(ColumnName("u", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("v", "id")));
    const GroupId tuv =
        memo.Build({"t", "u", "v"},
                   {ConjunctInfo{.conjunct = j_tu, .relations = {"t", "u"}},
                    ConjunctInfo{.conjunct = j_uv, .relations = {"u", "v"}}});
    memo.SetTableSchemas(
        {{"t", Schema("t", {Column("id", ValueType::kInt64),
                            Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64),
                            Column("c", ValueType::kInt64)})},
         {"u", Schema("u", {Column("id", ValueType::kInt64)})},
         {"v", Schema("v", {Column("id", ValueType::kInt64)})}});
    const GroupId t_scan = memo.EnsureGroup({"t"});
    ASSERT_TRUE(memo.MergeScanFilter(
        t_scan, BinaryExpressionExp(
                    eq_const("c", 3), BinaryOperation::kAnd,
                    BinaryExpressionExp(eq_const("a", 1), BinaryOperation::kOr,
                                        eq_const("b", 2)))));

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(tuv);

    EXPECT_TRUE(search.AppliedRuleNames().contains("or_to_union"));
    EXPECT_TRUE(search.AppliedRuleNames().contains("join_enumeration"));
    bool found_branch_with_residual = false;
    for (const LogicalExpression& expr :
         search.GetMemo().Get(t_scan).expressions) {
      if (expr.operation != LogicalOperator::kUnionAll ||
          expr.children.size() != 2) {
        continue;
      }
      found_branch_with_residual = true;
      for (const GroupId branch : expr.children) {
        const Group& bg = search.GetMemo().Get(branch);
        ASSERT_TRUE(bg.filter);
        EXPECT_NE(bg.filter->ToString().find("t.c = 3"), std::string::npos)
            << bg.filter->ToString();
      }
    }
    EXPECT_TRUE(found_branch_with_residual);
  }
}

TEST(CascadesTest, DistinctEagerOverJoinPushesDistinctBelowJoin) {
  Memo memo;
  const Schema r_schema("r", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))});
  memo.SetTableSchemas({{"r", r_schema}});
  (void)memo.Build({"l", "r"});
  const GroupId left = memo.EnsureGroup({"l"});
  const GroupId right = memo.EnsureGroup({"r"});
  memo.AddExpression(right,
                     LogicalExpression{.operation = LogicalOperator::kScan,
                                       .table = "r",
                                       .output_schema = r_schema});
  const GroupId join = memo.EnsureDerivedGroup({"l", "r"}, "inner_join");
  memo.AddExpression(
      join, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {left, right},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("l", "rid")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("r", "id")))});
  const GroupId distinct = memo.EnsureDerivedGroup({"l", "r"}, "distinct");
  memo.AddExpression(distinct,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {join}});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(distinct);
  EXPECT_TRUE(search.AppliedRuleNames().contains("eager_distinct_below_join"));
  bool found_narrow_join = false;
  for (size_t i = 0; i < search.GetMemo().GroupCount(); ++i) {
    const Group& group = search.GetMemo().Get(i);
    if (!group.tag.starts_with("distinct_eager_join:l:")) {
      continue;
    }
    for (const auto& expr : group.expressions) {
      if (expr.operation != LogicalOperator::kJoin ||
          expr.children.size() != 2) {
        continue;
      }
      const Group& pushed = search.GetMemo().Get(expr.children[0]);
      if (!pushed.tag.starts_with("distinct_eager:l:")) {
        continue;
      }
      for (const auto& pushed_expr : pushed.expressions) {
        if (pushed_expr.operation == LogicalOperator::kDistinct &&
            pushed_expr.children.size() == 1 &&
            pushed_expr.children[0] == left) {
          found_narrow_join = true;
        }
      }
    }
  }
  EXPECT_TRUE(found_narrow_join);
}

TEST(CascadesTest, DistinctEagerOverJoinSkipsNonUniqueSide) {
  Memo memo;
  (void)memo.Build({"l", "r"});
  const GroupId left = memo.EnsureGroup({"l"});
  const GroupId right = memo.EnsureGroup({"r"});
  const GroupId join = memo.EnsureDerivedGroup({"l", "r"}, "inner_join");
  memo.AddExpression(
      join, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {left, right},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("l", "rid")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("r", "id")))});
  const GroupId distinct = memo.EnsureDerivedGroup({"l", "r"}, "distinct");
  memo.AddExpression(distinct,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {join}});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(distinct);
  EXPECT_FALSE(search.AppliedRuleNames().contains("eager_distinct_below_join"));
}

TEST(CascadesTest, UnionBranchTopNUsesProjectedKeys) {
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId branch = memo.EnsureDerivedGroup({"t"}, "branch");
  const auto raw = ColumnValueExp("t.a");
  const auto computed = BinaryExpressionExp(raw, BinaryOperation::kAdd,
                                            ConstantValueExp(Value(1)));
  ASSERT_TRUE(memo.AddExpression(
      branch, LogicalExpression{
                  .operation = LogicalOperator::kProjection,
                  .children = {scan},
                  .target_list = {NamedExpression("renamed", raw),
                                  NamedExpression("computed", computed)}}));
  const auto un = memo.EnsureDerivedGroup({"t"}, "union");
  ASSERT_TRUE(memo.AddExpression(
      un, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                            .children = {branch, branch}}));
  const auto top = memo.EnsureDerivedGroup({"t"}, "top");
  ASSERT_TRUE(memo.AddExpression(
      top, LogicalExpression{
               .operation = LogicalOperator::kTopN,
               .children = {un},
               .target_list = {NamedExpression("", ColumnValueExp("computed")),
                               NamedExpression("", ColumnValueExp("renamed"))},
               .sort_ascending = {false, true},
               .limit_count = 3}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, top);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_union_all"));
  size_t checked = 0;
  for (const auto& root_expr : memo.Get(norm.root).expressions) {
    if (root_expr.operation != LogicalOperator::kTopN ||
        root_expr.children.size() != 1) {
      continue;
    }
    for (const auto& u_expr : memo.Get(root_expr.children[0]).expressions) {
      if (u_expr.operation != LogicalOperator::kUnionAll) {
        continue;
      }
      for (const GroupId child_id : u_expr.children) {
        const Group& g = memo.Get(child_id);
        if (!g.tag.starts_with("topn_union_child:")) {
          continue;
        }
        for (const auto& e : g.expressions) {
          if (e.operation != LogicalOperator::kTopN || e.children.empty()) {
            continue;
          }
          const Group& proj_g = memo.Get(e.children.front());
          if (!std::ranges::any_of(
                  proj_g.expressions, [](const LogicalExpression& pe) {
                    return pe.operation == LogicalOperator::kProjection;
                  })) {
            continue;
          }
          ASSERT_EQ(e.target_list.size(), 2U);
          EXPECT_EQ(e.target_list[0].expression->ToString(), "computed");
          EXPECT_EQ(e.target_list[1].expression->ToString(), "renamed");
          ++checked;
        }
      }
    }
  }
  EXPECT_EQ(checked, 2U);
}

TEST(CascadesTest, TopNPushThroughUnionAllCapsBranches) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId base = memo.EnsureGroup({"t"});
  const GroupId branch0 = memo.EnsureDerivedGroup({"t"}, "branch0");
  memo.AddExpression(
      branch0, LogicalExpression{.operation = LogicalOperator::kSelection,
                                 .children = {base},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("t", "a")),
                                     BinaryOperation::kEquals,
                                     ConstantValueExp(Value(int64_t{1})))});
  const GroupId branch1 = memo.EnsureDerivedGroup({"t"}, "branch1");
  memo.AddExpression(
      branch1, LogicalExpression{.operation = LogicalOperator::kSelection,
                                 .children = {base},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("t", "a")),
                                     BinaryOperation::kEquals,
                                     ConstantValueExp(Value(int64_t{2})))});
  const GroupId un = memo.EnsureDerivedGroup({"t"}, "union_all");
  memo.AddExpression(un,
                     LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                       .children = {branch0, branch1}});
  const GroupId topn = memo.EnsureDerivedGroup({"t"}, "topn");
  memo.AddExpression(
      topn, LogicalExpression{.operation = LogicalOperator::kTopN,
                              .children = {un},
                              .target_list = {NamedExpression(
                                  "", ColumnValueExp(ColumnName("t", "a")))},
                              .sort_ascending = {true},
                              .sort_nulls_first = {std::nullopt},
                              .limit_count = 5,
                              .limit_offset = 0});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_union_all"));
  size_t capped_branches = 0;
  bool found_capped_union = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation != LogicalOperator::kTopN || expr.children.size() != 1) {
      continue;
    }
    const Group& child = memo.Get(expr.children[0]);
    if (!child.tag.starts_with("topn_union_pushed:")) {
      continue;
    }
    found_capped_union = true;
    for (const auto& u_expr : child.expressions) {
      if (u_expr.operation != LogicalOperator::kUnionAll) {
        continue;
      }
      for (const GroupId branch_id : u_expr.children) {
        const Group& group = memo.Get(branch_id);
        if (!group.tag.starts_with("topn_union_child:")) {
          continue;
        }
        for (const auto& b_expr : group.expressions) {
          if (b_expr.operation == LogicalOperator::kTopN &&
              b_expr.limit_count == 5 && b_expr.limit_offset == 0) {
            ++capped_branches;
          }
        }
      }
    }
  }
  EXPECT_EQ(capped_branches, 2U);
  EXPECT_TRUE(found_capped_union);
}

TEST(CascadesTest, TopNPushThroughUnionAllSkipsWithTies) {
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId base = memo.EnsureGroup({"t"});
  const GroupId un = memo.EnsureDerivedGroup({"t"}, "union_all");
  memo.AddExpression(un,
                     LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                       .children = {base, base}});
  const GroupId topn = memo.EnsureDerivedGroup({"t"}, "topn_ties");
  memo.AddExpression(
      topn, LogicalExpression{.operation = LogicalOperator::kTopN,
                              .children = {un},
                              .target_list = {NamedExpression(
                                  "", ColumnValueExp(ColumnName("t", "a")))},
                              .sort_ascending = {true},
                              .sort_nulls_first = {std::nullopt},
                              .limit_count = 5,
                              .limit_offset = 0,
                              .with_ties = true});
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);

  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_union_all"));
  EXPECT_EQ(norm.root, topn);
}

TEST(CascadesTest, EliminateTrueSelectionPreservesInputScanFilter) {
  // Selection(true, X) copies X's alternatives into its own group so costing
  // can skip the residual filter. The input group's pushed-down scan filter
  // must travel with them (the same contract
  // pk_unique_distinct_elimination follows): without the merge the copied
  // bare scan implements with an empty filter and the WHERE conditions are
  // dropped. Run the rule in isolation so push_selection_into_scan cannot
  // mask the missing merge.
  Memo memo;
  (void)memo.Build({"t"});
  const GroupId filtered = memo.EnsureDerivedGroup({"t"}, "filtered_input");
  memo.AddExpression(
      filtered,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "t"});
  memo.MergeScanFilter(
      filtered, BinaryExpressionExp(ColumnValueExp(ColumnName("t", "v")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{5}))));
  const GroupId root = memo.EnsureDerivedGroup({"t"}, "true_selection");
  memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {filtered},
                              .predicate = ConstantValueExp(Value(true))});
  normalize::RboOptions opts;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_selections_and_joins") {
      opts.disabled_passes.insert(name);
    }
  }
  ASSERT_EQ(opts.disabled_passes.size(),
            normalize::DefaultLogicalRboPassNames().size() - 1U);
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root, opts);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  const Group& after = memo.Get(norm.root);
  ASSERT_TRUE(after.filter);
  EXPECT_NE(after.filter->ToString().find("t.v"), std::string::npos);
  bool copied_scan = false;
  for (const auto& expr : after.expressions) {
    copied_scan |= expr.operation == LogicalOperator::kScan;
  }
  EXPECT_TRUE(copied_scan);
}

TEST(CascadesTest, WindowHaloTopNPushesSliceAndPreservesOffset) {
  const ScopedEnvVar env_guard("TINYLAMB_DISABLE_WINDOW_HALO", nullptr);
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const Schema pk_schema("t",
                         {Column(ColumnName("t", "id"), ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey)),
                          Column(ColumnName("t", "val"), ValueType::kInt64),
                          Column(ColumnName("t", "grp"), ValueType::kInt64)});
  memo.SetTableSchemas({{"t", pk_schema}});

  auto make_call = []() {
    auto c = std::make_shared<WindowFunctionCallExpression>();
    c->function = "AVG";
    c->args = {ColumnValueExp(ColumnName("t", "val"))};
    c->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp(ColumnName("t", "id")),
                        .ascending = true}};
    c->has_frame = true;
    c->frame_unit = WindowFrameUnit::kRows;
    c->frame_start =
        WindowFrameBound{.type = WindowFrameBoundType::kOffsetPreceding,
                         .offset = ConstantValueExp(Value(int64_t{2}))};
    c->frame_end =
        WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                         .offset = ConstantValueExp(Value(int64_t{3}))};
    return c;
  };
  auto call = make_call();

  const GroupId win_group = memo.EnsureDerivedGroup({"t"}, "window|halo");
  ASSERT_TRUE(memo.AddExpression(
      win_group,
      LogicalExpression{.operation = LogicalOperator::kWindow,
                        .children = {scan},
                        .target_list = {NamedExpression("$win0", call)}}));

  const GroupId topn_group = memo.EnsureDerivedGroup({"t"}, "topn_halo");
  ASSERT_TRUE(memo.AddExpression(
      topn_group,
      LogicalExpression{.operation = LogicalOperator::kTopN,
                        .children = {win_group},
                        .target_list = {NamedExpression(
                            "", ColumnValueExp(ColumnName("t", "id")))},
                        .sort_ascending = {true},
                        .limit_count = 50,
                        .limit_offset = 1000,
                        .with_ties = false}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn_group);

  EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));
  bool found_outer_slice = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kTopN && !expr.children.empty() &&
        memo.Get(expr.children[0]).tag.starts_with("window-halo-window:")) {
      EXPECT_EQ(expr.limit_count, 50U);
      EXPECT_EQ(expr.limit_offset, 2U);
      const GroupId halo_win_id = expr.children[0];
      for (const auto& hw : memo.Get(halo_win_id).expressions) {
        if (hw.operation == LogicalOperator::kWindow && !hw.children.empty()) {
          const GroupId halo_topn_id = hw.children[0];
          for (const auto& ht : memo.Get(halo_topn_id).expressions) {
            if (ht.operation == LogicalOperator::kTopN) {
              EXPECT_EQ(ht.limit_count, 55U);
              EXPECT_EQ(ht.limit_offset, 998U);
              found_outer_slice = true;
            }
          }
        }
      }
    }
  }
  EXPECT_TRUE(found_outer_slice);

  // Must decline on UNBOUNDED PRECEDING, non-empty PARTITION BY, mismatched
  // ORDER BY, or non-unique sort keys (where ties could leak boundary halo
  // rows).
  for (int bad_case = 0; bad_case < 4; ++bad_case) {
    Memo bad_memo;
    const GroupId bad_scan = bad_memo.Build({"t"});
    if (bad_case != 3) {
      bad_memo.SetTableSchemas({{"t", pk_schema}});
    } else {
      bad_memo.SetTableSchemas(
          {{"t",
            Schema("t", {Column(ColumnName("t", "id"), ValueType::kInt64),
                         Column(ColumnName("t", "val"), ValueType::kInt64)})}});
    }
    auto bad_call = make_call();
    if (bad_case == 0) {
      bad_call->frame_start = WindowFrameBound{
          .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    } else if (bad_case == 1) {
      bad_call->partition_by = {ColumnValueExp(ColumnName("t", "grp"))};
    } else if (bad_case == 2) {
      bad_call->order_by[0].ascending = false;
    }
    const GroupId bad_win = bad_memo.EnsureDerivedGroup({"t"}, "bad_win");
    ASSERT_TRUE(bad_memo.AddExpression(
        bad_win,
        LogicalExpression{.operation = LogicalOperator::kWindow,
                          .children = {bad_scan},
                          .target_list = {NamedExpression("$win0", bad_call)},
                          .partition_by = bad_call->partition_by}));
    const GroupId bad_topn = bad_memo.EnsureDerivedGroup({"t"}, "bad_topn");
    ASSERT_TRUE(bad_memo.AddExpression(
        bad_topn,
        LogicalExpression{.operation = LogicalOperator::kTopN,
                          .children = {bad_win},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("t", "id")))},
                          .sort_ascending = {true},
                          .limit_count = 50,
                          .limit_offset = 1000}));
    const normalize::NormalizedMemoRoot bad_norm = RunRbo(bad_memo, bad_topn);
    EXPECT_FALSE(RboPassFired(bad_norm, "simplify_and_schedule_windows"));
    EXPECT_EQ(bad_norm.root, bad_topn);
  }
}

TEST(CascadesTest, OuterFetchTiesPushesThroughLeftJoin) {
  const ScopedEnvVar env_guard("TINYLAMB_DISABLE_OUTER_FETCH_TIES", nullptr);
  for (const bool with_ties : {false, true}) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column("id", ValueType::kInt64),
                            Column("score", ValueType::kInt64)})},
         {"r", Schema("r", {Column("id", ValueType::kInt64)})}});
    const GroupId l_scan = memo.EnsureGroup({"l"});
    const GroupId r_scan = memo.EnsureGroup({"r"});
    const GroupId ojoin = memo.EnsureDerivedGroup({"l", "r"}, "left_outer");
    ASSERT_TRUE(memo.AddExpression(
        ojoin, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                 .children = {l_scan, r_scan},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("l", "id")),
                                     BinaryOperation::kEquals,
                                     ColumnValueExp(ColumnName("r", "id"))),
                                 .join_type = 0}));
    const GroupId topn = memo.EnsureDerivedGroup({"l", "r"}, "topn_left_join");
    ASSERT_TRUE(memo.AddExpression(
        topn,
        LogicalExpression{.operation = LogicalOperator::kTopN,
                          .children = {ojoin},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("l", "score")))},
                          .sort_ascending = {false},
                          .limit_count = 5,
                          .limit_offset = 2,
                          .with_ties = with_ties}));

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);

    EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_join"));
    bool found_pushed_left_ties = false;
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kTopN && !expr.children.empty() &&
          memo.Get(expr.children[0]).tag.starts_with("ojoin_topn_ties_join:")) {
        EXPECT_EQ(expr.with_ties, with_ties);
        EXPECT_EQ(expr.limit_count, 5U);
        EXPECT_EQ(expr.limit_offset, 2U);
        const GroupId pushed_join_id = expr.children[0];
        for (const auto& je : memo.Get(pushed_join_id).expressions) {
          if (je.operation == LogicalOperator::kOuterJoin &&
              !je.children.empty()) {
            const GroupId pushed_left_id = je.children[0];
            for (const auto& le : memo.Get(pushed_left_id).expressions) {
              if (le.operation == LogicalOperator::kTopN) {
                EXPECT_TRUE(le.with_ties);
                EXPECT_EQ(le.limit_count, 7U);
                EXPECT_EQ(le.limit_offset, 0U);
                found_pushed_left_ties = true;
              }
            }
          }
        }
      }
    }
    EXPECT_TRUE(found_pushed_left_ties);
  }

  // Must decline when ORDER BY touches right-side column `r.v`.
  Memo bad_memo;
  (void)bad_memo.Build({"l", "r"});
  const GroupId l_scan = bad_memo.EnsureGroup({"l"});
  const GroupId r_scan = bad_memo.EnsureGroup({"r"});
  const GroupId ojoin = bad_memo.EnsureDerivedGroup({"l", "r"}, "left_outer");
  ASSERT_TRUE(bad_memo.AddExpression(
      ojoin, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                               .children = {l_scan, r_scan},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("l", "id")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("r", "id"))),
                               .join_type = 0}));
  const GroupId bad_topn =
      bad_memo.EnsureDerivedGroup({"l", "r"}, "topn_right");
  ASSERT_TRUE(bad_memo.AddExpression(
      bad_topn,
      LogicalExpression{.operation = LogicalOperator::kTopN,
                        .children = {ojoin},
                        .target_list = {NamedExpression(
                            "", ColumnValueExp(ColumnName("r", "v")))},
                        .sort_ascending = {false},
                        .limit_count = 5,
                        .limit_offset = 0,
                        .with_ties = true}));
  const normalize::NormalizedMemoRoot bad_norm = RunRbo(bad_memo, bad_topn);
  EXPECT_FALSE(RboPassFired(bad_norm, "push_limit_topn_through_join"));
  EXPECT_EQ(bad_norm.root, bad_topn);
}

TEST(CascadesTest, EquivalenceClassDoesNotMergeMismatchedCollations) {
  Column ci_col("x", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column plain_col("x", ValueType::kVarChar);

  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  memo.SetTableSchemas({{"a", Schema("a", {ci_col})},
                        {"b", Schema("b", {plain_col})},
                        {"c", Schema("c", {ci_col})}});
  const GroupId scan_a = memo.EnsureGroup({"a"});
  const GroupId scan_b = memo.EnsureGroup({"b"});
  const GroupId scan_c = memo.EnsureGroup({"c"});
  const GroupId join_ab = memo.EnsureDerivedGroup({"a", "b"}, "join_ab");
  const GroupId join_ac = memo.EnsureDerivedGroup({"a", "c"}, "join_ac");
  const GroupId sel_ab = memo.EnsureDerivedGroup({"a", "b"}, "sel_ab");

  ASSERT_TRUE(memo.AddExpression(
      join_ab, LogicalExpression{.operation = LogicalOperator::kJoin,
                                 .children = {scan_a, scan_b},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("a", "x")),
                                     BinaryOperation::kEquals,
                                     ColumnValueExp(ColumnName("b", "x")))}));
  ASSERT_TRUE(memo.AddExpression(
      join_ac, LogicalExpression{.operation = LogicalOperator::kJoin,
                                 .children = {scan_a, scan_c},
                                 .predicate = BinaryExpressionExp(
                                     ColumnValueExp(ColumnName("a", "x")),
                                     BinaryOperation::kEquals,
                                     ColumnValueExp(ColumnName("c", "x")))}));
  ASSERT_TRUE(memo.AddExpression(
      sel_ab, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {join_ab},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("a", "x")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value("A")))}));

  EXPECT_FALSE(memo.Get(join_ab).logical_properties.AreEqual("a.x", "b.x"));
  EXPECT_FALSE(memo.Get(sel_ab).logical_properties.AreEqual("a.x", "b.x"));
  EXPECT_TRUE(memo.Get(join_ac).logical_properties.AreEqual("a.x", "c.x"));

  // Exercise both infer_filter_from_equivalence_class (with scan pushdown
  // disabled) and infer_join_predicates (with full RBO).
  normalize::RboOptions opts;
  opts.disabled_passes.insert("push_filter_to_scan");
  const normalize::NormalizedMemoRoot sel_norm = RunRbo(memo, sel_ab, opts);
  EXPECT_FALSE(RboPassFired(sel_norm, "tree_equivalence_propagate"));
  bool inferred_on_b = false;
  for (const auto& expr : memo.Get(sel_norm.root).expressions) {
    if (expr.operation == LogicalOperator::kSelection && expr.predicate &&
        *expr.predicate) {
      for (const auto& conjunct : SplitConjuncts(*expr.predicate)) {
        if (conjunct &&
            conjunct->ToString().find("b.x = 'A'") != std::string::npos) {
          inferred_on_b = true;
        }
      }
    }
  }
  EXPECT_FALSE(inferred_on_b);

  const normalize::NormalizedMemoRoot full_norm = RunRbo(memo, sel_ab);
  EXPECT_FALSE(RboPassFired(full_norm, "tree_equivalence_propagate"));
  for (size_t i = 0; i < memo.GroupCount(); ++i) {
    const Group& group = memo.Get(i);
    if (group.relations == std::vector<std::string>{"b"}) {
      EXPECT_FALSE(group.filter);
    }
  }
}

TEST(CascadesTest, RecursiveCteFingerprintIncludesStatement) {
  auto stmt_a = std::make_shared<SelectStatement>();
  stmt_a->SetLimit(1);
  auto stmt_b = std::make_shared<SelectStatement>();
  stmt_b->SetLimit(2);

  Memo memo;
  const GroupId anchor = memo.Build({"t"});
  const GroupId rcte = memo.EnsureDerivedGroup({"t"}, "rcte_fp");
  LogicalExpression first{.operation = LogicalOperator::kRecursiveCte,
                          .children = {anchor},
                          .relational_statement = stmt_a,
                          .cte_name = "r"};
  LogicalExpression second = first;
  second.relational_statement = stmt_b;

  EXPECT_NE(first.Fingerprint(), second.Fingerprint());
  EXPECT_TRUE(memo.AddExpression(rcte, first));
  EXPECT_TRUE(memo.AddExpression(rcte, second));
  EXPECT_EQ(memo.ExpressionCount(rcte), 2U);
}

TEST(CascadesTest, OptimizeStepLimitBoundsCyclicMemo) {
  Memo memo;
  const GroupId leaf = memo.Build({"t"});
  const GroupId a = memo.EnsureDerivedGroup({"t"}, "cyc_a");
  const GroupId b = memo.EnsureDerivedGroup({"t"}, "cyc_b");
  ASSERT_TRUE(memo.AddExpression(
      a, LogicalExpression{.operation = LogicalOperator::kDistinct,
                           .children = {b}}));
  ASSERT_TRUE(memo.AddExpression(
      b, LogicalExpression{.operation = LogicalOperator::kDistinct,
                           .children = {a}}));
  ASSERT_TRUE(memo.AddExpression(
      b, LogicalExpression{.operation = LogicalOperator::kDistinct,
                           .children = {leaf}}));

  RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);
  search.SetOptimizeStepLimitForTest(1);
  auto result = search.Optimize(
      a, PhysicalProperties{},
      [](GroupId, const Memo&, const LogicalExpression&,
         const std::vector<BestPlan>&, const PhysicalProperties&,
         const RuleContext&) { return std::vector<PlanAlternative>{}; },
      RuleContext{});

  EXPECT_FALSE(result.has_value());
  EXPECT_TRUE(search.OptimizeLimitReached());
}

TEST(CascadesTest, NegativeLocalCostCustomAlternativeIsNotPruned) {
  Memo memo;
  const GroupId leaf = memo.Build({"t"});
  const GroupId root = memo.EnsureDerivedGroup({"t"}, "neg_cost_root");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kDistinct,
                              .children = {leaf}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSort,
                              .children = {leaf},
                              .target_list = {NamedExpression(
                                  "x", ColumnValueExp(ColumnName("t", "x")))},
                              .sort_ascending = {true}}));

  Plan cheap_leaf = std::make_shared<ValuesPlan>(
      Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
  Plan win_plan = std::make_shared<ValuesPlan>(
      Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
  RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);
  auto best = search.Optimize(
      root, PhysicalProperties{},
      [&](GroupId, const Memo&, const LogicalExpression& expr,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        if (expr.operation == LogicalOperator::kScan) {
          return {PlanAlternative{
              .plan = cheap_leaf, .local_cost = 150.0, .estimated_rows = 10.0}};
        }
        if (expr.operation == LogicalOperator::kDistinct) {
          return {PlanAlternative{
              .plan = cheap_leaf, .local_cost = -50.0, .estimated_rows = 10.0}};
        }
        if (expr.operation == LogicalOperator::kSort) {
          return {PlanAlternative{
              .plan = win_plan, .local_cost = -60.0, .estimated_rows = 10.0}};
        }
        return {};
      },
      RuleContext{});

  if (!best.has_value()) {
    FAIL() << "Expected a winning sort plan";
  }
  EXPECT_EQ(best->plan.get(), win_plan.get());
  EXPECT_DOUBLE_EQ(best->cost, 90.0);
}

TEST(CascadesTest, LimitOneWithTiesDoesNotClaimMaxOneRow) {
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId tied = memo.EnsureDerivedGroup({"t"}, "limit1_ties");
  const GroupId untied = memo.EnsureDerivedGroup({"t"}, "limit1_untied");
  ASSERT_TRUE(memo.AddExpression(
      tied, LogicalExpression{.operation = LogicalOperator::kLimit,
                              .children = {scan},
                              .limit_count = 1,
                              .with_ties = true}));
  ASSERT_TRUE(memo.AddExpression(
      untied, LogicalExpression{.operation = LogicalOperator::kLimit,
                                .children = {scan},
                                .limit_count = 1,
                                .with_ties = false}));

  EXPECT_FALSE(memo.Get(tied).logical_properties.max_1_row);
  EXPECT_TRUE(memo.Get(untied).logical_properties.max_1_row);
}

TEST(CascadesTest, TopNLimitHintPreservesOffsetUnderOuterCap) {
  LogicalExpression topn{.operation = LogicalOperator::kTopN,
                         .children = {0},
                         .limit_count = 100,
                         .limit_offset = 10};
  PhysicalProperties required;
  required.limit_hint = 3;

  const auto child_props =
      SearchEngine::RequiredChildProperties(topn, required);

  ASSERT_EQ(child_props.size(), 1U);
  EXPECT_EQ(child_props[0].limit_hint, 13U);
}

TEST(CascadesTest, DeriveLogicalPropertiesPropagatesSortTopNWindowEmptyAndEc) {
  Memo memo;
  const Schema schema(
      "t",
      {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey), 0U),
       Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  memo.SetTableSchemas({{"t", schema}});
  const GroupId scan = memo.Build({"t"});

  const GroupId sel = memo.EnsureDerivedGroup({"t"}, "sel_eq");
  ASSERT_TRUE(memo.AddExpression(
      sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {scan},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("t", "x")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("t", "y")))}));

  const GroupId proj = memo.EnsureDerivedGroup({"t"}, "proj_ec");
  ASSERT_TRUE(memo.AddExpression(
      proj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {sel},
          .target_list = {
              NamedExpression("a", ColumnValueExp(ColumnName("t", "x"))),
              NamedExpression("b", ColumnValueExp(ColumnName("t", "y"))),
              NamedExpression("p", ColumnValueExp(ColumnName("t", "pk")))}}));

  const GroupId sort_g = memo.EnsureDerivedGroup({"t"}, "sort_props");
  ASSERT_TRUE(memo.AddExpression(
      sort_g, LogicalExpression{
                  .operation = LogicalOperator::kSort,
                  .children = {proj},
                  .target_list = {NamedExpression("a", ColumnValueExp("a"))},
                  .sort_ascending = {true}}));

  const GroupId topn_g = memo.EnsureDerivedGroup({"t"}, "topn1_props");
  ASSERT_TRUE(memo.AddExpression(
      topn_g, LogicalExpression{.operation = LogicalOperator::kTopN,
                                .children = {scan},
                                .target_list = {NamedExpression(
                                    "x", ColumnValueExp(ColumnName("t", "x")))},
                                .sort_ascending = {true},
                                .limit_count = 1,
                                .with_ties = false}));

  const GroupId empty_g = memo.EnsureDerivedGroup({"t"}, "empty_props");
  ASSERT_TRUE(memo.AddExpression(
      empty_g, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                 .children = {scan}}));

  EXPECT_TRUE(memo.Get(proj).logical_properties.AreEqual("a", "b"));
  EXPECT_TRUE(memo.Get(sort_g).logical_properties.IsUniqueOn({"p"}));
  EXPECT_TRUE(memo.Get(sort_g).logical_properties.AreEqual("a", "b"));
  EXPECT_TRUE(memo.Get(topn_g).logical_properties.max_1_row);
  EXPECT_TRUE(memo.Get(empty_g).logical_properties.max_1_row);
}

TEST(CascadesTest, ScanGroupFilterContributesNotNullAndEquivalence) {
  Memo memo;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  memo.SetTableSchemas({{"t", schema}});
  const GroupId scan = memo.Build({"t"});
  ASSERT_TRUE(memo.MergeScanFilter(
      scan, BinaryExpressionExp(
                UnaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                                   UnaryOperation::kIsNotNull),
                BinaryOperation::kAnd,
                BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("t", "b"))))));

  EXPECT_TRUE(memo.Get(scan).logical_properties.IsNotNull("t.a"));
  EXPECT_TRUE(memo.Get(scan).logical_properties.AreEqual("t.a", "t.b"));
}

TEST(CascadesTest, ProjectionRequiredOrderingAllowsDuplicateSameSource) {
  LogicalExpression proj{
      .operation = LogicalOperator::kProjection,
      .children = {0},
      .target_list = {
          NamedExpression("a", ColumnValueExp(ColumnName("t", "x"))),
          NamedExpression("b", ColumnValueExp(ColumnName("t", "x")))}};
  PhysicalProperties required;
  required.ordering = {ColumnName("t", "x")};
  required.sort_ascending = {true};

  const auto child_props =
      SearchEngine::RequiredChildProperties(proj, required);

  ASSERT_EQ(child_props.size(), 1U);
  ASSERT_EQ(child_props[0].ordering.size(), 1U);
  EXPECT_EQ(child_props[0].ordering[0], ColumnName("t", "x"));
}

TEST(CascadesTest, ValuesFoldIntoUnionRejectsUnsignedAndCollationMismatch) {
  Memo memo;
  (void)memo.Build({"b1", "b2"});
  Column signed_col("v", ValueType::kInt64);
  Column unsigned_col("v", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema s1("b1", {signed_col});
  const Schema s2("b2", {unsigned_col});
  const GroupId g1 = memo.EnsureDerivedGroup({"b1"}, "val_signed");
  const GroupId g2 = memo.EnsureDerivedGroup({"b2"}, "val_unsigned");
  ASSERT_TRUE(memo.AddExpression(
      g1, LogicalExpression{.operation = LogicalOperator::kValues,
                            .values = {Row({Value(int64_t{1})})},
                            .output_schema = s1}));
  ASSERT_TRUE(memo.AddExpression(
      g2,
      LogicalExpression{.operation = LogicalOperator::kValues,
                        .values = {Row({Value(int64_t{-1}).WithUnsigned()})},
                        .output_schema = s2}));
  const GroupId u = memo.EnsureDerivedGroup({"b1", "b2"}, "union_vals");
  ASSERT_TRUE(memo.AddExpression(
      u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                           .children = {g1, g2}}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, u);

  EXPECT_FALSE(RboPassFired(norm, "simplify_setops_unnest_cte"));
  EXPECT_EQ(norm.root, u);
  const bool folded = std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& e) {
        return e.operation == LogicalOperator::kValues;
      });
  EXPECT_FALSE(folded);
}

TEST(CascadesTest, UnionAggregateTransposeSkipsVolatileBranchProjection) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId s1 = memo.EnsureGroup({"t1"});
  const GroupId s2 = memo.EnsureGroup({"t2"});
  const GroupId p1 = memo.EnsureDerivedGroup({"t1"}, "p1_rand");
  const GroupId p2 = memo.EnsureDerivedGroup({"t2"}, "p2_rand");
  ASSERT_TRUE(memo.AddExpression(
      p1, LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s1},
              .target_list = {
                  NamedExpression("tag", ConstantValueExp(Value(int64_t{1}))),
                  NamedExpression("v", FunctionCallExp("rand", {}))}}));
  ASSERT_TRUE(memo.AddExpression(
      p2, LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s2},
              .target_list = {
                  NamedExpression("tag", ConstantValueExp(Value(int64_t{2}))),
                  NamedExpression("v", FunctionCallExp("rand", {}))}}));
  const GroupId u = memo.EnsureDerivedGroup({"t1", "t2"}, "u_rand");
  ASSERT_TRUE(memo.AddExpression(
      u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                           .children = {p1, p2}}));
  const GroupId agg = memo.EnsureDerivedGroup({"t1", "t2"}, "agg_rand");
  ASSERT_TRUE(memo.AddExpression(
      agg, LogicalExpression{
               .operation = LogicalOperator::kAggregation,
               .children = {u},
               .target_list = {NamedExpression("tag", ColumnValueExp("tag")),
                               NamedExpression("v", ColumnValueExp("v")),
                               NamedExpression("s", AggregateExpressionExp(
                                                        AggregationType::kSum,
                                                        ColumnValueExp("v")))},
               .grouping_sets = {ColumnValueExp("tag"), ColumnValueExp("v")}}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(agg);

  const bool pushed_union = std::ranges::any_of(
      search.GetMemo().Get(agg).expressions, [](const LogicalExpression& e) {
        return e.operation == LogicalOperator::kUnionAll;
      });
  EXPECT_FALSE(pushed_union);
}

TEST(CascadesTest, PushTopNWithTiesThroughLeftJoinDeclinesThrowingOnPredicate) {
  auto test_predicate = [](Expression pred) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    const GroupId l_scan = memo.EnsureGroup({"l"});
    const GroupId r_scan = memo.EnsureGroup({"r"});
    const GroupId ojoin = memo.EnsureDerivedGroup({"l", "r"}, "left_outer");
    ASSERT_TRUE(memo.AddExpression(
        ojoin, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                 .children = {l_scan, r_scan},
                                 .predicate = std::move(pred),
                                 .join_type = 0}));
    const GroupId topn = memo.EnsureDerivedGroup({"l", "r"}, "topn_left_join");
    ASSERT_TRUE(memo.AddExpression(
        topn,
        LogicalExpression{.operation = LogicalOperator::kTopN,
                          .children = {ojoin},
                          .target_list = {NamedExpression(
                              "", ColumnValueExp(ColumnName("l", "score")))},
                          .sort_ascending = {false},
                          .limit_count = 1,
                          .limit_offset = 0,
                          .with_ties = true}));

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, topn);

    EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));
    EXPECT_EQ(norm.root, topn);
  };

  test_predicate(BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                          BinaryOperation::kAdd,
                          ColumnValueExp(ColumnName("l", "b"))),
      BinaryOperation::kEquals, ColumnValueExp(ColumnName("r", "id"))));
  test_predicate(BinaryExpressionExp(
      FunctionCallExp("abs", {ColumnValueExp(ColumnName("l", "a"))}),
      BinaryOperation::kEquals, ColumnValueExp(ColumnName("r", "id"))));
}

TEST(CascadesTest, UniqueSemiToInnerDeclinesMismatchedCollation) {
  Column ci_key("k", ValueType::kVarChar);
  ci_key.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column pk_key("k", ValueType::kVarChar, Constraint(Constraint::kPrimaryKey));

  Memo memo;
  (void)memo.Build({"kept", "dim"});
  memo.SetTableSchemas(
      {{"kept", Schema("kept", {ci_key})}, {"dim", Schema("dim", {pk_key})}});
  const GroupId kept = memo.EnsureGroup({"kept"});
  const GroupId dim = memo.EnsureGroup({"dim"});
  const GroupId semi = memo.EnsureDerivedGroup({"kept", "dim"}, "semi_ci");
  ASSERT_TRUE(memo.AddExpression(
      semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                              .children = {kept, dim},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("kept", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("dim", "k")))}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(semi);

  EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
}

TEST(CascadesTest,
     UniqueSemiToInnerHandlesDifferentColumnNamesMultiRelLhsAndUniqueIndex) {
  // 1. Typical FK=PK with different column names (`o.customer_id = c.id`).
  {
    Memo memo;
    (void)memo.Build({"o", "c"});
    memo.SetTableSchemas(
        {{"o", Schema("o", {Column("order_id", ValueType::kInt64),
                            Column("customer_id", ValueType::kInt64)})},
         {"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("name", ValueType::kVarChar)})}});
    const GroupId o = memo.EnsureGroup({"o"});
    const GroupId c = memo.EnsureGroup({"c"});
    const GroupId semi = memo.EnsureDerivedGroup({"o", "c"}, "semi_fk_pk");
    ASSERT_TRUE(memo.AddExpression(
        semi,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {o, c},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("o", "customer_id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "id")))}));

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
    const Memo& out = search.GetMemo();
    const bool has_proj_inner = std::ranges::any_of(
        out.Get(semi).expressions, [&](const LogicalExpression& ex) {
          return ex.operation == LogicalOperator::kProjection &&
                 ex.children.size() == 1 && ex.target_list.size() == 2 &&
                 std::ranges::any_of(
                     out.Get(ex.children[0]).expressions,
                     [&](const LogicalExpression& ce) {
                       return ce.operation == LogicalOperator::kJoin &&
                              ce.children.size() == 2 && ce.children[0] == o &&
                              ce.children[1] == c;
                     });
        });
    EXPECT_TRUE(has_proj_inner);
  }

  // 2. Multi-rel LHS with extra AND conjunct and composite unique index on RHS.
  {
    Memo memo;
    const Expression j_ol = BinaryExpressionExp(
        ColumnValueExp(ColumnName("o", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("l", "oid")));
    (void)memo.Build({"o", "l", "ps"},
                     {ConjunctInfo{.conjunct = j_ol, .relations = {"o", "l"}}});
    const GroupId ol = memo.EnsureGroup({"l", "o"});
    const GroupId ps = memo.EnsureGroup({"ps"});
    memo.SetTableSchemas(
        {{"o", Schema("o", {Column("id", ValueType::kInt64),
                            Column("p_id", ValueType::kInt64)})},
         {"l", Schema("l", {Column("oid", ValueType::kInt64),
                            Column("s_id", ValueType::kInt64),
                            Column("qty", ValueType::kInt64)})},
         {"ps", Schema("ps", {Column("partkey", ValueType::kInt64),
                              Column("suppkey", ValueType::kInt64),
                              Column("avail", ValueType::kInt64)})}});
    memo.SetTableUniqueKeys({{"ps", {{"partkey", "suppkey"}}}});

    // Partial composite key (only partkey) must NOT fire.
    const GroupId semi_partial =
        memo.EnsureDerivedGroup({"l", "o", "ps"}, "semi_partial_uk");
    ASSERT_TRUE(memo.AddExpression(
        semi_partial,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {ol, ps},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("o", "p_id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("ps", "partkey")))}));
    SearchEngine search_partial(memo, RuleSet::Default());
    search_partial.ExploreForTest(semi_partial);
    EXPECT_FALSE(
        search_partial.AppliedRuleNames().contains("unique_semi_to_inner"));

    // Full composite key + extra conjunct MUST fire.
    const GroupId semi_full =
        memo.EnsureDerivedGroup({"l", "o", "ps"}, "semi_full_uk");
    const Expression pred_full = BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName("o", "p_id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("ps", "partkey"))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp(ColumnName("l", "s_id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("ps", "suppkey")))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "qty")),
                            BinaryOperation::kLessThan,
                            ColumnValueExp(ColumnName("ps", "avail"))));
    ASSERT_TRUE(memo.AddExpression(
        semi_full, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                     .children = {ol, ps},
                                     .predicate = pred_full}));
    SearchEngine search_full(std::move(memo), RuleSet::Default());
    search_full.ExploreForTest(semi_full);
    EXPECT_TRUE(
        search_full.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 3. Row-duplicating RHS (`UNION ALL` over a PK table) must NOT fire.
  {
    Memo memo;
    (void)memo.Build({"o", "c"});
    memo.SetTableSchemas(
        {{"o", Schema("o", {Column("customer_id", ValueType::kInt64)})},
         {"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId o = memo.EnsureGroup({"o"});
    const GroupId c = memo.EnsureGroup({"c"});
    const GroupId dup_c = memo.EnsureDerivedGroup({"c"}, "dup_c_union");
    ASSERT_TRUE(memo.AddExpression(
        dup_c, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                 .children = {c, c}}));
    const GroupId semi = memo.EnsureDerivedGroup({"o", "c"}, "semi_dup_rhs");
    ASSERT_TRUE(memo.AddExpression(
        semi,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {o, dup_c},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("o", "customer_id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "id")))}));

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 4. Derived/unregistered LHS (`Values` / CTE) must validate LHS column
  // type/collation from resolved `ls` and fail closed on DOUBLE, und:ci, or
  // unknown columns.
  {
    // 4a. Unregistered DOUBLE LHS vs UNIQUE INT64 RHS must NOT fire.
    Memo memo;
    (void)memo.Build({"c", "drv"});
    memo.SetTableSchemas(
        {{"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId c = memo.EnsureGroup({"c"});
    const GroupId drv = memo.EnsureDerivedGroup({"drv"}, "drv_double");
    ASSERT_TRUE(memo.AddExpression(
        drv, LogicalExpression{
                 .operation = LogicalOperator::kValues,
                 .values = {Row({Value(1.0)})},
                 .output_schema = Schema("", {Column(ColumnName("drv", "fk"),
                                                     ValueType::kDouble)})}));
    const GroupId semi =
        memo.EnsureDerivedGroup({"c", "drv"}, "semi_drv_double");
    ASSERT_TRUE(memo.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {drv, c},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("drv", "fk")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("c", "id")))}));
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
  {
    // 4b. Unregistered VARCHAR COLLATE 'und:ci' LHS vs binary UNIQUE VARCHAR
    // RHS must NOT fire.
    Column ci_fk(ColumnName("drv", "k"), ValueType::kVarChar);
    ci_fk.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Memo memo;
    (void)memo.Build({"c", "drv"});
    memo.SetTableSchemas(
        {{"c", Schema("c", {Column("k", ValueType::kVarChar,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId c = memo.EnsureGroup({"c"});
    const GroupId drv = memo.EnsureDerivedGroup({"drv"}, "drv_ci");
    ASSERT_TRUE(memo.AddExpression(
        drv, LogicalExpression{.operation = LogicalOperator::kValues,
                               .values = {Row({Value("a")})},
                               .output_schema = Schema("", {ci_fk})}));
    const GroupId semi = memo.EnsureDerivedGroup({"c", "drv"}, "semi_drv_ci");
    ASSERT_TRUE(memo.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {drv, c},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("drv", "k")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("c", "k")))}));
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
  {
    // 4c. Unregistered matching INT64 LHS vs UNIQUE INT64 RHS fires cleanly,
    // while missing LHS column fails closed.
    Memo memo;
    (void)memo.Build({"c", "drv"});
    memo.SetTableSchemas(
        {{"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId c = memo.EnsureGroup({"c"});
    const GroupId drv = memo.EnsureDerivedGroup({"drv"}, "drv_i64");
    ASSERT_TRUE(memo.AddExpression(
        drv, LogicalExpression{
                 .operation = LogicalOperator::kValues,
                 .values = {Row({Value(int64_t{1})})},
                 .output_schema = Schema("", {Column(ColumnName("drv", "fk"),
                                                     ValueType::kInt64)})}));
    const GroupId semi_ok =
        memo.EnsureDerivedGroup({"c", "drv"}, "semi_drv_i64_ok");
    ASSERT_TRUE(memo.AddExpression(
        semi_ok,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {drv, c},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("drv", "fk")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "id")))}));
    SearchEngine search_ok(memo, RuleSet::Default());
    search_ok.ExploreForTest(semi_ok);
    EXPECT_TRUE(search_ok.AppliedRuleNames().contains("unique_semi_to_inner"));

    const GroupId semi_missing =
        memo.EnsureDerivedGroup({"c", "drv"}, "semi_drv_missing_col");
    ASSERT_TRUE(memo.AddExpression(
        semi_missing,
        LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                          .children = {drv, c},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("drv", "ghost")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "id")))}));
    SearchEngine search_missing(std::move(memo), RuleSet::Default());
    search_missing.ExploreForTest(semi_missing);
    EXPECT_FALSE(
        search_missing.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
}

TEST(CascadesTest, EagerAggLeftOuterRightCountUsesCoalesceAndCrossKeys) {
  auto unsigned_col = [](const char* n) {
    Column c(n, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  auto make_memo = [&](std::vector<Expression> group_keys,
                       std::vector<NamedExpression> targets) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column("k", ValueType::kInt64),
                            Column("g", ValueType::kVarChar)})},
         {"r",
          Schema("r", {Column("k", ValueType::kInt64),
                       Column("rg", ValueType::kVarChar),
                       Column("v", ValueType::kInt64),
                       Column("d", ValueType::kDouble),
                       Column("n", ValueType::kNumeric), unsigned_col("u")})}});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const GroupId oj = memo.EnsureDerivedGroup({"l", "r"}, "oj");
    memo.AddExpression(
        oj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                              .children = {gl, gr},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("l", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("r", "k"))),
                              .join_type = 0});
    const GroupId root = memo.EnsureDerivedGroup({"l", "r"}, "agg");
    memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kAggregation,
                                .children = {oj},
                                .target_list = std::move(targets),
                                .grouping_sets = std::move(group_keys)});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(root);
    return std::pair{std::move(search), root};
  };

  // Strict COUNT(r.v) wraps final_agg in Projection(COALESCE($pre_agg_0, 0)),
  // while cross-table GROUP BY (l.g, r.rg) keeps r.rg in pre_keys only.
  {
    auto [search, root] = make_memo(
        {ColumnValueExp(ColumnName("l", "g")),
         ColumnValueExp(ColumnName("r", "rg"))},
        {NamedExpression("g", ColumnValueExp(ColumnName("l", "g"))),
         NamedExpression("rg", ColumnValueExp(ColumnName("r", "rg"))),
         NamedExpression("c", AggregateExpressionExp(
                                  AggregationType::kCount,
                                  ColumnValueExp(ColumnName("r", "v"))))});
    const Memo& m = search.GetMemo();
    bool saw_coalesce_proj = false;
    bool saw_rg_in_pre_keys = false;
    bool saw_lg_in_pre_keys = false;
    for (const LogicalExpression& e : m.Get(root).expressions) {
      if (e.operation != LogicalOperator::kProjection ||
          e.children.size() != 1) {
        continue;
      }
      const Group& fg = m.Get(e.children[0]);
      if (!fg.tag.starts_with("eager_final_agg:")) {
        continue;
      }
      for (const NamedExpression& t : e.target_list) {
        if (t.name == "c" && t.expression &&
            t.expression->ToString().find("coalesce") != std::string::npos &&
            t.expression->ToString().find(", 0)") != std::string::npos) {
          saw_coalesce_proj = true;
        }
      }
      for (const LogicalExpression& fe : fg.expressions) {
        if (fe.operation != LogicalOperator::kAggregation ||
            fe.children.size() != 1) {
          continue;
        }
        const Group& og = m.Get(fe.children[0]);
        for (const LogicalExpression& oe : og.expressions) {
          if (oe.operation != LogicalOperator::kOuterJoin ||
              oe.children.size() != 2) {
            continue;
          }
          const Group& pg = m.Get(oe.children[1]);
          if (!pg.tag.starts_with("eager_pre_agg:")) {
            continue;
          }
          for (const LogicalExpression& pe : pg.expressions) {
            for (const Expression& gk : pe.grouping_sets) {
              if (gk->ToString() == "r.rg") {
                saw_rg_in_pre_keys = true;
              }
              if (gk->ToString() == "l.g") {
                saw_lg_in_pre_keys = true;
              }
            }
          }
        }
      }
    }
    EXPECT_TRUE(saw_coalesce_proj);
    EXPECT_TRUE(saw_rg_in_pre_keys);
    EXPECT_FALSE(saw_lg_in_pre_keys);
  }

  // COUNT(*) and COUNT(1) emit SUM(COALESCE($pre_agg_i, 1)) with no outer
  // Projection and never coalesce NULL to 0.
  {
    auto [search, root] = make_memo(
        {ColumnValueExp(ColumnName("l", "g"))},
        {NamedExpression("g", ColumnValueExp(ColumnName("l", "g"))),
         NamedExpression(
             "cs", AggregateExpressionExp(AggregationType::kCount, nullptr)),
         NamedExpression("c1",
                         AggregateExpressionExp(AggregationType::kCount,
                                                ConstantValueExp(Value(1))))});
    const Memo& m = search.GetMemo();
    bool saw_sum_coalesce_1 = false;
    for (const LogicalExpression& e : m.Get(root).expressions) {
      if (e.operation != LogicalOperator::kAggregation ||
          e.children.size() != 1 ||
          !m.Get(e.children[0]).tag.starts_with("eager_agg_left_join:")) {
        continue;
      }
      size_t count_ones = 0;
      for (const NamedExpression& t : e.target_list) {
        if ((t.name == "cs" || t.name == "c1") && t.expression &&
            t.expression->Type() == TypeTag::kAggregateExp &&
            t.expression->AsAggregateExpression().GetType() ==
                AggregationType::kSum &&
            t.expression->AsAggregateExpression().Child() &&
            t.expression->AsAggregateExpression().Child()->ToString().find(
                "coalesce") != std::string::npos &&
            t.expression->AsAggregateExpression().Child()->ToString().find(
                ", 1)") != std::string::npos) {
          ++count_ones;
        }
      }
      saw_sum_coalesce_1 = (count_ones == 2);
    }
    EXPECT_TRUE(saw_sum_coalesce_1);
  }

  // Non-strict COUNT(COALESCE(r.v, 1)) fails closed on LEFT OUTER right side.
  {
    auto [search, root] = make_memo(
        {ColumnValueExp(ColumnName("l", "g"))},
        {NamedExpression("g", ColumnValueExp(ColumnName("l", "g"))),
         NamedExpression(
             "c", AggregateExpressionExp(
                      AggregationType::kCount,
                      FunctionCallExp("coalesce",
                                      {ColumnValueExp(ColumnName("r", "v")),
                                       ConstantValueExp(Value(1))})))});
    EXPECT_FALSE(
        search.AppliedRuleNames().contains("eager_aggregation_over_join") &&
        std::ranges::any_of(
            search.GetMemo().Get(root).expressions,
            [&](const LogicalExpression& e) {
              return e.children.size() == 1 &&
                     (search.GetMemo()
                          .Get(e.children[0])
                          .tag.starts_with("eager_agg_left_join:") ||
                      search.GetMemo()
                          .Get(e.children[0])
                          .tag.starts_with("eager_final_agg:"));
            }));
  }

  // INT64, UINT64, DOUBLE, and NUMERIC SUM/AVG push via kPartial (kBytes) ->
  // kFinal without COALESCE (NUMERIC uses deferred-overflow WideNumericSum).
  struct Case {
    AggregationType at;
    const char* col;
    const char* elem;
  };
  for (const Case& c : {Case{AggregationType::kSum, "v", "INT64"},
                        Case{AggregationType::kSum, "u", "UINT64"},
                        Case{AggregationType::kSum, "d", "FLOAT64"},
                        Case{AggregationType::kSum, "n", "NUMERIC"},
                        Case{AggregationType::kAvg, "v", "INT64"},
                        Case{AggregationType::kAvg, "d", "FLOAT64"},
                        Case{AggregationType::kAvg, "n", "NUMERIC"}}) {
    const AggregationType at = c.at;
    const char* col = c.col;
    const char* elem = c.elem;
    auto [search, root] = make_memo(
        {ColumnValueExp(ColumnName("l", "g"))},
        {NamedExpression("g", ColumnValueExp(ColumnName("l", "g"))),
         NamedExpression("m", AggregateExpressionExp(
                                  at, ColumnValueExp(ColumnName("r", col))))});
    const Memo& m = search.GetMemo();
    bool saw_partial_and_final = false;
    for (const LogicalExpression& e : m.Get(root).expressions) {
      if (e.operation != LogicalOperator::kAggregation ||
          e.children.size() != 1 ||
          !m.Get(e.children[0]).tag.starts_with("eager_agg_left_join:")) {
        continue;
      }
      bool fin_ok = false;
      for (const NamedExpression& t : e.target_list) {
        if (t.name == "m" && t.expression &&
            t.expression->Type() == TypeTag::kAggregateExp) {
          const auto& fa = t.expression->AsAggregateExpression();
          fin_ok = fa.GetPartialMode() == PartialAggMode::kFinal &&
                   fa.ArrayElementSqlType() == elem;
        }
      }
      bool pre_ok = false;
      for (const LogicalExpression& oe : m.Get(e.children[0]).expressions) {
        if (oe.operation != LogicalOperator::kOuterJoin ||
            oe.children.size() != 2) {
          continue;
        }
        for (const LogicalExpression& pe : m.Get(oe.children[1]).expressions) {
          for (const NamedExpression& pt : pe.target_list) {
            if (pt.expression &&
                pt.expression->Type() == TypeTag::kAggregateExp) {
              const auto& pa = pt.expression->AsAggregateExpression();
              pre_ok = pa.GetPartialMode() == PartialAggMode::kPartial &&
                       pa.ArrayElementSqlType() == elem;
            }
          }
        }
      }
      saw_partial_and_final = saw_partial_and_final || (fin_ok && pre_ok);
    }
    EXPECT_TRUE(saw_partial_and_final) << col;
  }
}

TEST(CascadesTest, EagerAggInnerAndLeftPreservedPushPartialSumAndAvg) {
  auto unsigned_col = [](const char* n) {
    Column c(n, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  auto bool_col = [](const char* n) {
    Column c(n, ValueType::kInt64);
    c.SetBool(true);
    return c;
  };
  auto has_eager = [&](AggregationType at, const char* col_name,
                       bool left_outer_unique_right) {
    Memo memo;
    (void)memo.Build({"sales", "dept"});
    memo.SetTableSchemas(
        {{"sales",
          Schema("sales", {Column("dept_id", ValueType::kInt64),
                           Column("region", ValueType::kVarChar),
                           Column("vi", ValueType::kInt64), unsigned_col("vu"),
                           Column("vd", ValueType::kDouble),
                           Column("vn", ValueType::kNumeric), bool_col("vb")})},
         {"dept", Schema("dept", {Column("id", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey)),
                                  Column("region", ValueType::kVarChar)})}});
    const GroupId gs = memo.EnsureGroup({"sales"});
    const GroupId gd = memo.EnsureGroup({"dept"});
    const GroupId jg = memo.EnsureDerivedGroup({"sales", "dept"}, "j");
    memo.AddExpression(
        jg,
        LogicalExpression{.operation = left_outer_unique_right
                                           ? LogicalOperator::kOuterJoin
                                           : LogicalOperator::kJoin,
                          .children = {gs, gd},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp(ColumnName("sales", "dept_id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("dept", "id"))),
                          .join_type = 0});
    const GroupId root = memo.EnsureDerivedGroup({"sales", "dept"}, "agg");
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {jg},
                  .target_list = {
                      NamedExpression("region", ColumnValueExp("sales.region")),
                      NamedExpression("m", AggregateExpressionExp(
                                               at, ColumnValueExp(ColumnName(
                                                       "sales", col_name))))},
                  .grouping_sets = {ColumnValueExp("sales.region")}});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(root);
    const Memo& m = search.GetMemo();
    return std::ranges::any_of(
        m.Get(root).expressions, [&](const LogicalExpression& e) {
          return e.children.size() == 1 &&
                 (m.Get(e.children[0]).tag.starts_with("eager_agg_join:") ||
                  m.Get(e.children[0]).tag.starts_with("eager_agg_left_join:"));
        });
  };

  for (bool lo : {false, true}) {
    EXPECT_TRUE(has_eager(AggregationType::kSum, "vi", lo));
    EXPECT_TRUE(has_eager(AggregationType::kSum, "vu", lo));
    EXPECT_TRUE(has_eager(AggregationType::kSum, "vd", lo));
    EXPECT_TRUE(has_eager(AggregationType::kSum, "vn", lo));
    EXPECT_TRUE(has_eager(AggregationType::kAvg, "vi", lo));
    EXPECT_TRUE(has_eager(AggregationType::kAvg, "vd", lo));
    EXPECT_TRUE(has_eager(AggregationType::kAvg, "vn", lo));
    EXPECT_FALSE(has_eager(AggregationType::kSum, "vb", lo));
    EXPECT_FALSE(has_eager(AggregationType::kAvg, "vb", lo));
  }
}

TEST(CascadesTest, EagerAggInnerJoinCrossTableGroupByWithNonUniquePartner) {
  Memo memo;
  (void)memo.Build({"l", "r"});
  // Neither side declares a PK/UNIQUE key (M:N join).
  memo.SetTableSchemas(
      {{"l", Schema("l", {Column("k", ValueType::kInt64),
                          Column("lg", ValueType::kVarChar),
                          Column("v", ValueType::kInt64)})},
       {"r", Schema("r", {Column("k", ValueType::kInt64),
                          Column("rg", ValueType::kVarChar)})}});
  const GroupId gl = memo.EnsureGroup({"l"});
  const GroupId gr = memo.EnsureGroup({"r"});
  const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "j");
  memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gl, gr},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("l", "k")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("r", "k")))});
  const GroupId root = memo.EnsureDerivedGroup({"l", "r"}, "agg");
  memo.AddExpression(
      root,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {jg},
          .target_list = {
              NamedExpression("lg", ColumnValueExp(ColumnName("l", "lg"))),
              NamedExpression("rg", ColumnValueExp(ColumnName("r", "rg"))),
              NamedExpression("mx", AggregateExpressionExp(
                                        AggregationType::kMax,
                                        ColumnValueExp(ColumnName("l", "v")))),
              NamedExpression("n", AggregateExpressionExp(
                                       AggregationType::kCount, nullptr))},
          .grouping_sets = {ColumnValueExp(ColumnName("l", "lg")),
                            ColumnValueExp(ColumnName("r", "rg"))}});
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);

  const Memo& m = search.GetMemo();
  bool found_two_stage = false;
  bool pre_has_lg = false;
  bool pre_has_k = false;
  bool pre_has_rg = false;
  for (const LogicalExpression& e : m.Get(root).expressions) {
    if (e.operation != LogicalOperator::kAggregation ||
        e.children.size() != 1 ||
        !m.Get(e.children[0]).tag.starts_with("eager_agg_join:")) {
      continue;
    }
    for (const LogicalExpression& j : m.Get(e.children[0]).expressions) {
      if (j.operation != LogicalOperator::kJoin || j.children.size() != 2) {
        continue;
      }
      const Group& pg = m.Get(j.children[0]);
      if (!pg.tag.starts_with("eager_pre_agg:")) {
        continue;
      }
      found_two_stage = true;
      for (const LogicalExpression& pe : pg.expressions) {
        for (const Expression& gk : pe.grouping_sets) {
          if (gk->ToString() == "l.lg") {
            pre_has_lg = true;
          } else if (gk->ToString() == "l.k") {
            pre_has_k = true;
          } else if (gk->ToString() == "r.rg") {
            pre_has_rg = true;
          }
        }
      }
    }
  }
  EXPECT_TRUE(found_two_stage);
  EXPECT_TRUE(pre_has_lg);
  EXPECT_TRUE(pre_has_k);
  EXPECT_FALSE(pre_has_rg);
}

TEST(CascadesTest, EagerAggTwoSidedInnerJoinOffersScaledPreAggAndGuards) {
  auto ci_col = [](const char* n) {
    Column c(n, ValueType::kVarChar);
    c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return c;
  };
  auto u64_col = [](const char* n) {
    Column c(n, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  struct InspectResult {
    bool has_two_sided{false};
    bool has_scale_proj{false};
    bool has_scale_fn{false};
    bool has_outer_coalesce{false};
  };
  auto run_case = [&](std::vector<Expression> gkeys,
                      std::vector<NamedExpression> targets,
                      Expression join_pred,
                      LogicalOperator join_op = LogicalOperator::kJoin,
                      bool both_pk = false,
                      std::optional<Expression> having = std::nullopt) {
    Memo memo;
    (void)memo.Build({"x", "y"});
    Column xk("k", ValueType::kInt64);
    Column yk("k", ValueType::kInt64);
    if (both_pk) {
      xk = Column("k", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
      yk = Column("k", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    }
    memo.SetTableSchemas(
        {{"x", Schema("x", {xk, Column("g", ValueType::kInt64),
                            Column("v1", ValueType::kInt64),
                            Column("kd", ValueType::kDouble), ci_col("sc"),
                            Column("sb", ValueType::kVarChar), u64_col("vu")})},
         {"y",
          Schema("y", {yk, Column("g", ValueType::kInt64),
                       Column("v2", ValueType::kInt64),
                       Column("kd", ValueType::kDouble), ci_col("sc"),
                       Column("sb", ValueType::kVarChar), u64_col("vu")})}});
    const GroupId gx = memo.EnsureGroup({"x"});
    const GroupId gy = memo.EnsureGroup({"y"});
    const GroupId jg = memo.EnsureDerivedGroup({"x", "y"}, "j");
    memo.AddExpression(jg, LogicalExpression{.operation = join_op,
                                             .children = {gx, gy},
                                             .predicate = std::move(join_pred),
                                             .join_type = 0});
    const GroupId root = memo.EnsureDerivedGroup({"x", "y"}, "agg");
    memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kAggregation,
                                .children = {jg},
                                .predicate = std::move(having),
                                .target_list = std::move(targets),
                                .grouping_sets = std::move(gkeys)});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(root);

    const Memo& m = search.GetMemo();
    InspectResult res;
    auto check_agg_input = [&](GroupId gid) {
      const Group& cg = m.Get(gid);
      if (cg.tag.starts_with("eager_scale_proj:")) {
        res.has_scale_proj = true;
        for (const LogicalExpression& pe : cg.expressions) {
          if (pe.operation != LogicalOperator::kProjection ||
              pe.children.size() != 1) {
            continue;
          }
          for (const NamedExpression& pt : pe.target_list) {
            if (pt.expression &&
                pt.expression->ToString().find("__scale_partial_sum") !=
                    std::string::npos) {
              res.has_scale_fn = true;
            }
          }
          for (const LogicalExpression& je :
               m.Get(pe.children[0]).expressions) {
            if (je.operation == LogicalOperator::kJoin &&
                je.children.size() == 2 &&
                m.Get(je.children[0]).tag.starts_with("eager_pre_agg:") &&
                m.Get(je.children[1]).tag.starts_with("eager_pre_agg:")) {
              res.has_two_sided = true;
            }
          }
        }
      } else if (cg.tag.starts_with("eager_agg_join:")) {
        for (const LogicalExpression& je : cg.expressions) {
          if (je.operation == LogicalOperator::kJoin &&
              je.children.size() == 2 &&
              m.Get(je.children[0]).tag.starts_with("eager_pre_agg:") &&
              m.Get(je.children[1]).tag.starts_with("eager_pre_agg:")) {
            res.has_two_sided = true;
          }
        }
      }
    };
    for (const LogicalExpression& e : m.Get(root).expressions) {
      if (e.operation == LogicalOperator::kAggregation &&
          e.children.size() == 1) {
        check_agg_input(e.children[0]);
      } else if (e.operation == LogicalOperator::kProjection &&
                 e.children.size() == 1 &&
                 m.Get(e.children[0]).tag.starts_with("eager_final_agg:")) {
        for (const NamedExpression& t : e.target_list) {
          if (t.expression &&
              t.expression->ToString().find("coalesce") != std::string::npos) {
            res.has_outer_coalesce = true;
          }
        }
        for (const LogicalExpression& fe : m.Get(e.children[0]).expressions) {
          if (fe.operation == LogicalOperator::kAggregation &&
              fe.children.size() == 1) {
            check_agg_input(fe.children[0]);
          }
        }
      }
    }
    return res;
  };
  const Expression eq_k = BinaryExpressionExp(
      ColumnValueExp("x.k"), BinaryOperation::kEquals, ColumnValueExp("y.k"));

  const auto both_sum = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("g", ColumnValueExp("x.g")),
       NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2"))),
       NamedExpression(
           "n", AggregateExpressionExp(AggregationType::kCount, nullptr)),
       NamedExpression("mn", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("y.v2")))},
      eq_k);
  const auto one_sum_mn = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("g", ColumnValueExp("x.g")),
       NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1")))},
      eq_k);
  const auto pure_minmax = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("g", ColumnValueExp("x.g")),
       NamedExpression("mn", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("mx", AggregateExpressionExp(AggregationType::kMax,
                                                    ColumnValueExp("y.v2")))},
      eq_k);
  const auto ungrouped = run_case(
      {},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2"))),
       NamedExpression(
           "n", AggregateExpressionExp(AggregationType::kCount, nullptr))},
      eq_k);
  const auto cross_expr = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("s", AggregateExpressionExp(
                                AggregationType::kSum,
                                BinaryExpressionExp(ColumnValueExp("x.v1"),
                                                    BinaryOperation::kAdd,
                                                    ColumnValueExp("y.v2"))))},
      eq_k);
  const auto dist_agg = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("s", AggregateExpressionExp(AggregationType::kSum,
                                                   ColumnValueExp("x.v1"),
                                                   /*distinct=*/true))},
      eq_k);
  const auto non_equi = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      BinaryExpressionExp(ColumnValueExp("x.k"), BinaryOperation::kLessThan,
                          ColumnValueExp("y.k")));
  const auto outer_join = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      eq_k, LogicalOperator::kOuterJoin);
  const auto unique_both = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      eq_k, LogicalOperator::kJoin, /*both_pk=*/true);
  const auto with_having = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      eq_k, LogicalOperator::kJoin, false,
      BinaryExpressionExp(ColumnValueExp("sx"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))));
  const auto mixed_type = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      BinaryExpressionExp(ColumnValueExp("x.k"), BinaryOperation::kEquals,
                          ColumnValueExp("y.kd")));
  const auto mixed_coll = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      BinaryExpressionExp(ColumnValueExp("x.sc"), BinaryOperation::kEquals,
                          ColumnValueExp("y.sb")));
  const auto same_ci_coll = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("sx", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("x.v1"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      BinaryExpressionExp(ColumnValueExp("x.sc"), BinaryOperation::kEquals,
                          ColumnValueExp("y.sc")));
  const auto u64_minmax = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("mn", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("x.vu"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      eq_k);
  const auto ci_minmax = run_case(
      {ColumnValueExp("x.g")},
      {NamedExpression("mn", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("x.sc"))),
       NamedExpression("sy", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("y.v2")))},
      eq_k);

  EXPECT_TRUE(both_sum.has_two_sided);
  EXPECT_TRUE(both_sum.has_scale_proj);
  EXPECT_TRUE(both_sum.has_scale_fn);
  EXPECT_FALSE(both_sum.has_outer_coalesce);
  EXPECT_TRUE(one_sum_mn.has_two_sided);
  EXPECT_TRUE(one_sum_mn.has_scale_fn);
  EXPECT_TRUE(pure_minmax.has_two_sided);
  EXPECT_FALSE(pure_minmax.has_scale_proj);
  EXPECT_TRUE(ungrouped.has_two_sided);
  EXPECT_TRUE(ungrouped.has_outer_coalesce);
  EXPECT_TRUE(same_ci_coll.has_two_sided);
  EXPECT_FALSE(cross_expr.has_two_sided);
  EXPECT_FALSE(dist_agg.has_two_sided);
  EXPECT_FALSE(non_equi.has_two_sided);
  EXPECT_FALSE(outer_join.has_two_sided);
  EXPECT_FALSE(unique_both.has_two_sided);
  EXPECT_FALSE(with_having.has_two_sided);
  EXPECT_FALSE(mixed_type.has_two_sided);
  EXPECT_FALSE(mixed_coll.has_two_sided);
  EXPECT_FALSE(u64_minmax.has_two_sided);
  EXPECT_FALSE(ci_minmax.has_two_sided);
}

TEST(CascadesTest, EagerAggTwoSidedCanonicalizesCommutedInnerJoinGroups) {
  Memo memo;
  (void)memo.Build({"x", "y"});
  memo.SetTableSchemas({{"x", Schema("x", {Column("k", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})},
                        {"y", Schema("y", {Column("k", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})}});
  const GroupId gx = memo.EnsureGroup({"x"});
  const GroupId gy = memo.EnsureGroup({"y"});
  const GroupId jg = memo.EnsureDerivedGroup({"x", "y"}, "j");
  memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gx, gy},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("x", "k")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("y", "k"))),
                            .join_type = 0});
  memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gy, gx},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("y", "k")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("x", "k"))),
                            .join_type = 0});
  const GroupId root = memo.EnsureDerivedGroup({"x", "y"}, "agg");
  memo.AddExpression(
      root,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {jg},
          .target_list = {NamedExpression(
              "c", AggregateExpressionExp(AggregationType::kCount, nullptr))}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);

  const Memo& m = search.GetMemo();
  size_t eager_joins = 0;
  size_t eager_projs = 0;
  size_t eager_finals = 0;
  for (GroupId gid = 0; gid < m.GroupCount(); ++gid) {
    if (m.FindGroup(gid) != gid) {
      continue;
    }
    const std::string& tag = m.Get(gid).tag;
    eager_joins += static_cast<size_t>(tag.starts_with("eager_agg_join:"));
    eager_projs += static_cast<size_t>(tag.starts_with("eager_scale_proj:"));
    eager_finals += static_cast<size_t>(tag.starts_with("eager_final_agg:"));
  }
  EXPECT_EQ(eager_joins, 1U);
  EXPECT_EQ(eager_projs, 1U);
  EXPECT_EQ(eager_finals, 1U);
}

TEST(CascadesTest, JoinEnumerationCapIgnoresTaggedDerivedGroups) {
  Memo memo;
  std::vector<std::string> rels;
  rels.reserve(12);
  for (int i = 0; i < 12; ++i) {
    rels.push_back("t" + std::to_string(i));
  }
  (void)memo.Build(rels);
  std::unordered_map<std::string, Schema> schemas;
  for (const std::string& r : rels) {
    schemas.emplace(r, Schema(r, {Column("k", ValueType::kInt64)}));
  }
  memo.SetTableSchemas(std::move(schemas));
  const auto eq = [](const std::string& a, const std::string& b) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(a, "k")),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(b, "k")));
  };
  const GroupId g0 = memo.EnsureGroup({"t0"});
  const GroupId g1 = memo.EnsureGroup({"t1"});
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId g01 = memo.EnsureGroup({"t0", "t1"});
  memo.AddExpression(g01, LogicalExpression{.operation = LogicalOperator::kJoin,
                                            .children = {g0, g1},
                                            .predicate = eq("t0", "t1"),
                                            .join_type = 0});
  const GroupId g012 = memo.EnsureGroup({"t0", "t1", "t2"});
  memo.AddExpression(g012,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {g01, g2},
                                       .predicate = eq("t1", "t2"),
                                       .join_type = 0});
  for (int i = 0; i < 260; ++i) {
    ASSERT_NE(memo.EnsureDerivedGroup({"t0"},
                                      "eager_pre_agg:pad_" + std::to_string(i)),
              kInvalidGroup);
  }
  ASSERT_GE(memo.GroupCount(), 256U);

  RuleSet rules;
  for (const auto& r : RuleSet::Default().Rules()) {
    if (r.Name() == "join_enumeration") {
      rules.Add(r);
      break;
    }
  }
  SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(g012);

  EXPECT_TRUE(search.AppliedRuleNames().contains("join_enumeration"));
  EXPECT_FALSE(search.GetMemo().JoinEnumerationDegraded());
}

TEST(CascadesTest, CloneAggregatePreservesPartialMode) {
  for (PartialAggMode mode :
       {PartialAggMode::kNone, PartialAggMode::kPartial,
        PartialAggMode::kCombine, PartialAggMode::kFinal}) {
    AggregateExpression src(AggregationType::kSum, ColumnValueExp("v"), false);
    src.SetPartialMode(mode);
    src.SetArrayElementSqlType("UINT64");

    auto cloned = rule_detail::CloneAggregate(src, false);

    ASSERT_NE(cloned, nullptr);
    EXPECT_EQ(cloned->GetPartialMode(), mode);
    EXPECT_EQ(cloned->ArrayElementSqlType(), "UINT64");
  }

  auto make_id = [](PartialAggMode mode) {
    auto a = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                   ColumnValueExp("v"), false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType("INT64");
    return rule_detail::ExpressionIdentity(a);
  };
  EXPECT_NE(make_id(PartialAggMode::kNone), make_id(PartialAggMode::kPartial));
  EXPECT_NE(make_id(PartialAggMode::kPartial),
            make_id(PartialAggMode::kCombine));
  EXPECT_NE(make_id(PartialAggMode::kCombine), make_id(PartialAggMode::kFinal));
  EXPECT_NE(make_id(PartialAggMode::kPartial), make_id(PartialAggMode::kFinal));
  EXPECT_NE(make_id(PartialAggMode::kNone), make_id(PartialAggMode::kFinal));
}

TEST(CascadesTest, SelfJoinAggToWindowSkipsPartialAggMode) {
  auto run = [](PartialAggMode mode) {
    Memo memo;
    (void)memo.Build({"sales_1", "sales_2"});
    const Schema sales_schema("sales", {Column("g", ValueType::kInt64),
                                        Column("v", ValueType::kInt64),
                                        Column("id", ValueType::kInt64)});
    memo.SetTableSchemas(
        {{"sales_1", sales_schema}, {"sales_2", sales_schema}});
    const GroupId gs = memo.EnsureGroup({"sales_1"});
    const GroupId gb_scan = memo.EnsureGroup({"sales_2"});
    auto avg = std::make_shared<AggregateExpression>(
        AggregationType::kAvg, ColumnValueExp(ColumnName("sales_2", "v")),
        false);
    avg->SetPartialMode(mode);
    if (mode != PartialAggMode::kNone) {
      avg->SetArrayElementSqlType("INT64");
      EXPECT_FALSE(rule_detail::SimpleAgg(*avg));
    } else {
      EXPECT_TRUE(rule_detail::SimpleAgg(*avg));
    }
    const GroupId gb_agg = memo.EnsureDerivedGroup({"sales_2"}, "b_agg");
    memo.AddExpression(
        gb_agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gb_scan},
            .target_list = {NamedExpression("g", ColumnValueExp(ColumnName(
                                                     "sales_2", "g"))),
                            NamedExpression("avg_v", std::move(avg))},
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

    return std::ranges::any_of(
        search.GetMemo().Get(proj).expressions,
        [&](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kProjection &&
                 e.children.size() == 1 &&
                 search.GetMemo()
                     .Get(e.children[0])
                     .tag.starts_with("self_join_win_sel:");
        });
  };

  EXPECT_TRUE(run(PartialAggMode::kNone));
  EXPECT_FALSE(run(PartialAggMode::kPartial));
  EXPECT_FALSE(run(PartialAggMode::kFinal));
}

TEST(CascadesTest, SemiJoinInnerJoinReorderDoesNotPingPongOrTruncate) {
  Memo memo;
  const std::vector<std::string> rels{"f1", "f2", "f3", "d1", "d2", "d3", "s"};
  std::unordered_map<std::string, Schema> schemas;
  for (const std::string& r : rels) {
    schemas.emplace(r, Schema(r, {Column("k", ValueType::kInt64),
                                  Column("k2", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)}));
  }
  memo.SetTableSchemas(std::move(schemas));
  const auto eq = [](const char* r1, const char* c1, const char* r2,
                     const char* c2) {
    return ConjunctInfo{
        .conjunct = BinaryExpressionExp(ColumnValueExp(ColumnName(r1, c1)),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp(ColumnName(r2, c2))),
        .relations = {r1, r2}};
  };
  const GroupId join_root =
      memo.Build(rels, {eq("f1", "k", "f2", "k"), eq("f2", "k2", "f3", "k"),
                        eq("f1", "k2", "d1", "k"), eq("f2", "k", "d2", "k"),
                        eq("f3", "k2", "d3", "k"), eq("f1", "k", "s", "k")});
  const GroupId agg = memo.EnsureDerivedGroup(rels, "idem_agg");
  ASSERT_TRUE(memo.AddExpression(
      agg,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {join_root},
          .target_list = {
              NamedExpression("sv", ColumnValueExp(ColumnName("s", "v"))),
              NamedExpression("m1", AggregateExpressionExp(
                                        AggregationType::kMax,
                                        ColumnValueExp(ColumnName("f1", "v")))),
              NamedExpression("m2", AggregateExpressionExp(
                                        AggregationType::kMax,
                                        ColumnValueExp(ColumnName("f2", "v")))),
              NamedExpression("m3",
                              AggregateExpressionExp(
                                  AggregationType::kMax,
                                  ColumnValueExp(ColumnName("f3", "v"))))},
          .grouping_sets = {ColumnValueExp(ColumnName("s", "v"))}}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(agg);

  const Memo& out = search.GetMemo();
  EXPECT_FALSE(search.BudgetExhausted());
  EXPECT_FALSE(search.ExploreLimitReached());
  EXPECT_EQ(out.PatternMatchTruncations(), 0U);
  for (GroupId gid = 0; gid < out.GroupCount(); ++gid) {
    EXPECT_FALSE(out.Get(gid).tag.starts_with("semi_inner_join:"))
        << out.Get(gid).tag;
  }
}

TEST(CascadesTest, PushProjectionThroughJoinDeduplicatesDerivedGroups) {
  Memo memo;
  const std::vector<std::string> rels{"t1", "t2", "t3", "t4", "t5", "t6"};
  std::unordered_map<std::string, Schema> schemas;
  std::vector<ConjunctInfo> conjs;
  std::vector<NamedExpression> targets;
  for (size_t i = 0; i < rels.size(); ++i) {
    schemas.emplace(rels[i],
                    Schema(rels[i], {Column("k", ValueType::kInt64),
                                     Column("v", ValueType::kInt64),
                                     Column("u1", ValueType::kInt64),
                                     Column("u2", ValueType::kInt64)}));
    targets.emplace_back("v" + std::to_string(i),
                         ColumnValueExp(ColumnName(rels[i], "v")));
    for (size_t j = i + 1; j < rels.size(); ++j) {
      conjs.push_back(
          {BinaryExpressionExp(ColumnValueExp(ColumnName(rels[i], "k")),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(rels[j], "k"))),
           {rels[i], rels[j]}});
    }
  }
  memo.SetTableSchemas(std::move(schemas));
  const GroupId join_root = memo.Build(rels, conjs);
  const GroupId proj = memo.EnsureDerivedGroup(rels, "proj_clique");
  ASSERT_TRUE(memo.AddExpression(
      proj, LogicalExpression{.operation = LogicalOperator::kProjection,
                              .children = {join_root},
                              .target_list = std::move(targets)}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(proj);

  const Memo& out = search.GetMemo();
  size_t side_groups = 0;
  size_t join_groups = 0;
  for (GroupId gid = 0; gid < out.GroupCount(); ++gid) {
    const std::string& tag = out.Get(gid).tag;
    if (tag.starts_with("join-project-side:")) {
      ++side_groups;
    } else if (tag.starts_with("join-project-join:")) {
      ++join_groups;
    }
  }
  EXPECT_GT(side_groups, 0U);
  EXPECT_GT(join_groups, 0U);
  // 6-table clique has 62 proper non-empty subsets and 57 multi-table subsets;
  // each subset shares one side projection and one projected-join group.
  EXPECT_LE(side_groups, 62U);
  EXPECT_LE(join_groups, 57U);
  EXPECT_EQ(out.PatternMatchTruncations(), 0U);
}

TEST(CascadesTest, TopNClearsLimitHintForUnorderedExpressionKeyAndCandidate) {
  LogicalExpression expr_topn{
      .operation = LogicalOperator::kTopN,
      .children = {0},
      .target_list = {NamedExpression(
          "", BinaryExpressionExp(ColumnValueExp(ColumnName("t", "x")),
                                  BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1}))))},
      .sort_ascending = {true},
      .limit_count = 10,
      .limit_offset = 0};
  LogicalExpression col_topn{.operation = LogicalOperator::kTopN,
                             .children = {0},
                             .target_list = {NamedExpression(
                                 "", ColumnValueExp(ColumnName("t", "x")))},
                             .sort_ascending = {true},
                             .limit_count = 10,
                             .limit_offset = 0};

  const auto expr_props =
      SearchEngine::RequiredChildProperties(expr_topn, PhysicalProperties{});
  const auto col_props =
      SearchEngine::RequiredChildProperties(col_topn, PhysicalProperties{});

  ASSERT_EQ(expr_props.size(), 1U);
  EXPECT_TRUE(expr_props[0].ordering.empty());
  EXPECT_EQ(expr_props[0].limit_hint, std::numeric_limits<size_t>::max());
  ASSERT_EQ(col_props.size(), 1U);
  EXPECT_EQ(col_props[0].ordering.size(), 1U);
  EXPECT_EQ(col_props[0].limit_hint, 10U);

  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId topn = memo.EnsureDerivedGroup({"t"}, "topn");
  col_topn.children = {scan};
  ASSERT_TRUE(memo.AddExpression(topn, col_topn));
  const Plan leaf = std::make_shared<ValuesPlan>(
      Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
  bool saw_unordered_unlimited = false;
  bool saw_unordered_limited = false;
  RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);
  (void)search.Optimize(
      topn, PhysicalProperties{},
      [&](GroupId, const Memo&, const LogicalExpression& e,
          const std::vector<BestPlan>&, const PhysicalProperties& req,
          const RuleContext&) -> std::vector<PlanAlternative> {
        if (e.operation == LogicalOperator::kScan && req.ordering.empty()) {
          if (req.limit_hint == std::numeric_limits<size_t>::max()) {
            saw_unordered_unlimited = true;
          } else {
            saw_unordered_limited = true;
          }
        }
        return {PlanAlternative{
            .plan = leaf, .local_cost = 10.0, .estimated_rows = 1000.0}};
      },
      RuleContext{});

  EXPECT_TRUE(saw_unordered_unlimited);
  EXPECT_FALSE(saw_unordered_limited);
}

TEST(CascadesTest, AggUnionTransposeUsesPartialAggModeForSumAndAvg) {
  auto run_case = [](const Column& c1, const Column& c2, AggregationType at,
                     bool expect_pushed, std::string_view expected_elem) {
    Memo m;
    (void)m.Build({"b1", "b2"});
    const GroupId g1 = m.EnsureGroup({"b1"});
    const GroupId g2 = m.EnsureGroup({"b2"});
    m.SetTableSchemas(
        {{"b1", Schema("b1", {Column("k", ValueType::kInt64), c1})},
         {"b2", Schema("b2", {Column("k", ValueType::kInt64), c2})}});
    const GroupId ug = m.EnsureDerivedGroup({"b1", "b2"}, "u_src");
    ASSERT_TRUE(m.AddExpression(
        ug, LogicalExpression{
                .operation = LogicalOperator::kUnionAll,
                .children = {g1, g2},
                .target_list = {NamedExpression("k", ColumnValueExp("k")),
                                NamedExpression("v", ColumnValueExp("v"))}}));
    const GroupId ag = m.EnsureDerivedGroup({"b1", "b2"}, "agg_src");
    ASSERT_TRUE(m.AddExpression(
        ag, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {ug},
                .target_list = {NamedExpression(
                    "res", AggregateExpressionExp(at, ColumnValueExp("v")))},
                .grouping_sets = {ColumnValueExp("k")}}));
    RuleSet rules;
    for (const Rule& r : RuleSet::Default().Rules()) {
      if (r.Name() == "aggregate_union_transpose") {
        rules.Add(r);
      }
    }

    SearchEngine eng(std::move(m), rules);
    eng.ExploreForTest(ag);
    const Memo& out = eng.GetMemo();

    bool found = false;
    for (const LogicalExpression& e : out.Get(ag).expressions) {
      if (e.operation != LogicalOperator::kAggregation ||
          e.children.size() != 1 ||
          !out.Get(e.children[0]).tag.starts_with("union_all_pushed_aggs:")) {
        continue;
      }
      found = true;
      ASSERT_EQ(e.target_list.size(), 1U);
      const auto& fa = e.target_list[0].expression->AsAggregateExpression();
      EXPECT_EQ(fa.GetType(), at);
      EXPECT_EQ(fa.GetPartialMode(), PartialAggMode::kFinal);
      EXPECT_EQ(fa.ArrayElementSqlType(), expected_elem);
      const auto& u_expr = out.Get(e.children[0]).expressions.front();
      ASSERT_EQ(u_expr.children.size(), 2U);
      for (GroupId bg : u_expr.children) {
        const auto& be = out.Get(bg).expressions.front();
        ASSERT_EQ(be.target_list.size(), 1U);
        const auto& pa = be.target_list[0].expression->AsAggregateExpression();
        EXPECT_EQ(pa.GetType(), at);
        EXPECT_EQ(pa.GetPartialMode(), PartialAggMode::kPartial);
        EXPECT_EQ(pa.ArrayElementSqlType(), expected_elem);
      }
    }
    EXPECT_EQ(found, expect_pushed);
  };

  Column u64("v", ValueType::kInt64);
  u64.SetUnsigned(true);
  Column u32("v", ValueType::kInt64);
  u32.SetUnsigned(true);
  u32.SetIntegerBits(32);
  run_case(Column("v", ValueType::kInt64), Column("v", ValueType::kInt64),
           AggregationType::kSum, true, "INT64");
  run_case(u64, u64, AggregationType::kSum, true, "UINT64");
  run_case(u32, u32, AggregationType::kSum, false, "");
  run_case(Column("v", ValueType::kDouble), Column("v", ValueType::kDouble),
           AggregationType::kAvg, true, "FLOAT64");
  run_case(Column("v", ValueType::kInt64), Column("v", ValueType::kDouble),
           AggregationType::kSum, false, "");
  run_case(Column("v", ValueType::kInt64), u64, AggregationType::kSum, false,
           "");
  run_case(Column("v", ValueType::kNumeric), Column("v", ValueType::kNumeric),
           AggregationType::kSum, true, "NUMERIC");
  run_case(Column("v", ValueType::kNumeric), Column("v", ValueType::kNumeric),
           AggregationType::kAvg, true, "NUMERIC");
  run_case(Column("v", ValueType::kNumeric), Column("v", ValueType::kDouble),
           AggregationType::kSum, false, "");
}

TEST(CascadesTest, AggUnionTransposeSumAvgTypingGuards) {
  auto explore_transpose = [](Memo m, GroupId br1, GroupId br2,
                              std::vector<NamedExpression> u_targets = {}) {
    if (u_targets.empty()) {
      u_targets = {NamedExpression("k", ColumnValueExp("k")),
                   NamedExpression("v", ColumnValueExp("v"))};
    }
    const GroupId ug = m.EnsureDerivedGroup({"b1", "b2"}, "u_src");
    EXPECT_TRUE(m.AddExpression(
        ug, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                              .children = {br1, br2},
                              .target_list = std::move(u_targets)}));
    const GroupId ag = m.EnsureDerivedGroup({"b1", "b2"}, "agg_src");
    EXPECT_TRUE(m.AddExpression(
        ag, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {ug},
                .target_list = {NamedExpression(
                    "res", AggregateExpressionExp(AggregationType::kSum,
                                                  ColumnValueExp("v")))},
                .grouping_sets = {ColumnValueExp("k")}}));
    RuleSet rules;
    for (const Rule& r : RuleSet::Default().Rules()) {
      if (r.Name() == "aggregate_union_transpose") {
        rules.Add(r);
      }
    }
    SearchEngine eng(std::move(m), rules);
    eng.ExploreForTest(ag);
    const Memo& out = eng.GetMemo();
    std::optional<std::string> elem;
    for (const LogicalExpression& e : out.Get(ag).expressions) {
      if (e.operation == LogicalOperator::kAggregation &&
          e.children.size() == 1 &&
          out.Get(e.children[0]).tag.starts_with("union_all_pushed_aggs:")) {
        elem = e.target_list[0]
                   .expression->AsAggregateExpression()
                   .ArrayElementSqlType();
      }
    }
    return elem;
  };

  // 1. kSelection(kProjection(CAST(b1.v AS FLOAT64) AS v, b1)) must see FLOAT64
  //    rather than base b1.v's INT64.
  for (const ValueType b2_type : {ValueType::kInt64, ValueType::kDouble}) {
    Memo m;
    (void)m.Build({"b1", "b2"});
    const GroupId g1 = m.EnsureGroup({"b1"});
    const GroupId g2 = m.EnsureGroup({"b2"});
    m.SetTableSchemas({{"b1", Schema("b1", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})},
                       {"b2", Schema("b2", {Column("k", ValueType::kInt64),
                                            Column("v", b2_type)})}});
    const GroupId p1 = m.EnsureDerivedGroup({"b1"}, "p1");
    ASSERT_TRUE(m.AddExpression(
        p1,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {g1},
            .target_list = {
                NamedExpression("k", ColumnValueExp(ColumnName("b1", "k"))),
                NamedExpression("v", std::make_shared<CastExpression>(
                                         ColumnValueExp(ColumnName("b1", "v")),
                                         "FLOAT64"))}}));
    const GroupId s1 = m.EnsureDerivedGroup({"b1"}, "s1");
    ASSERT_TRUE(m.AddExpression(
        s1, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {p1},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("b1", "k")),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0})))}));

    const auto elem = explore_transpose(std::move(m), s1, g2);
    if (b2_type == ValueType::kDouble) {
      EXPECT_EQ(elem, std::optional<std::string>{"FLOAT64"});
    } else {
      EXPECT_FALSE(elem.has_value());
    }
  }

  // 2. Re-typed kDerivedPlan overrides m.GetTableSchemas()["b1"] and must not
  //    fall through when the derived column is unsupported (BOOL).
  {
    Column bool_v("v", ValueType::kInt64);
    bool_v.SetBool(true);
    struct Case {
      Column derived_v;
      ValueType b2_type;
      std::optional<std::string> expected;
    };
    for (const Case& tc :
         {Case{Column("v", ValueType::kDouble), ValueType::kInt64,
               std::nullopt},
          Case{Column("v", ValueType::kDouble), ValueType::kDouble, "FLOAT64"},
          Case{bool_v, ValueType::kInt64, std::nullopt}}) {
      Memo m;
      (void)m.Build({"b1", "b2"});
      const GroupId g2 = m.EnsureGroup({"b2"});
      m.SetTableSchemas({{"b1", Schema("b1", {Column("k", ValueType::kInt64),
                                              Column("v", ValueType::kInt64)})},
                         {"b2", Schema("b2", {Column("k", ValueType::kInt64),
                                              Column("v", tc.b2_type)})}});
      const Plan dp = std::make_shared<ValuesPlan>(
          Schema("b1", {Column("k", ValueType::kInt64), tc.derived_v}),
          std::vector<Row>{});
      const GroupId d1 = m.EnsureDerivedGroup({"b1"}, "d1");
      ASSERT_TRUE(m.AddExpression(
          d1, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = dp}));

      EXPECT_EQ(explore_transpose(std::move(m), d1, g2), tc.expected);
    }
  }

  // 3. kAggregation without output_schema fails closed instead of reading base
  //    b1.v's INT64.
  {
    Memo m;
    (void)m.Build({"b1", "b2"});
    const GroupId g1 = m.EnsureGroup({"b1"});
    const GroupId g2 = m.EnsureGroup({"b2"});
    m.SetTableSchemas({{"b1", Schema("b1", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})},
                       {"b2", Schema("b2", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})}});
    const GroupId a1 = m.EnsureDerivedGroup({"b1"}, "a1");
    ASSERT_TRUE(m.AddExpression(
        a1, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {g1},
                .target_list = {
                    NamedExpression("k", ColumnValueExp(ColumnName("b1", "k"))),
                    NamedExpression(
                        "v", AggregateExpressionExp(
                                 AggregationType::kAvg,
                                 ColumnValueExp(ColumnName("b1", "v"))))},
                .grouping_sets = {ColumnValueExp(ColumnName("b1", "k"))}}));

    EXPECT_FALSE(explore_transpose(std::move(m), a1, g2).has_value());
  }

  // 4. Branch whose output columns cannot be matched to ucols fails closed for
  //    partial SUM/AVG instead of leaving branch 1 un-remapped.
  {
    Memo m;
    (void)m.Build({"b1", "b2"});
    const GroupId g1 = m.EnsureGroup({"b1"});
    const GroupId g2 = m.EnsureGroup({"b2"});
    m.SetTableSchemas(
        {{"b1", Schema("b1", {Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64)})},
         {"b2", Schema("b2", {Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64),
                              Column("extra", ValueType::kInt64)})}});

    EXPECT_FALSE(explore_transpose(std::move(m), g1, g2).has_value());
  }

  // 5. Duplicate alias in kProjection target_list fails closed.
  {
    Memo m;
    (void)m.Build({"b1", "b2"});
    const GroupId g1 = m.EnsureGroup({"b1"});
    const GroupId g2 = m.EnsureGroup({"b2"});
    m.SetTableSchemas({{"b1", Schema("b1", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})},
                       {"b2", Schema("b2", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})}});
    const GroupId p1 = m.EnsureDerivedGroup({"b1"}, "p_dup");
    ASSERT_TRUE(m.AddExpression(
        p1,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {g1},
            .target_list = {
                NamedExpression("v", ColumnValueExp(ColumnName("b1", "k"))),
                NamedExpression("v", ColumnValueExp(ColumnName("b1", "v")))}}));

    EXPECT_FALSE(explore_transpose(std::move(m), p1, g2).has_value());
  }
}

TEST(CascadesTest,
     FkPkEdgeSelectivityFifteenTableStarAndDisconnectedComponentCuts) {
  // 1. FK-PK edge selectivity divides by unfiltered PK side, not max(|F|, |D|).
  {
    Memo m;
    m.SetTableSchemas({
        {"fact", Schema("fact", {Column("d_id", ValueType::kInt64)})},
        {"dim", Schema("dim", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey))})},
    });
    m.SetRelationRows({{"fact", 1e6}, {"dim", 10.0}});
    m.SetUnfilteredRelationRows({{"fact", 1e6}, {"dim", 100.0}});
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("fact", "d_id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("dim", "id")));
    ASSERT_TRUE(
        m.TryBuild({"fact", "dim"}, {{eq, {"fact", "dim"}}}).HasValue());

    const auto hg = m.BuildRelHyperGraph({"dim", "fact"});
    ASSERT_EQ(hg.edges.size(), 1U);
    EXPECT_NEAR(hg.edges[0].selectivity, 0.01, 1e-12);
  }

  // 2. 15-table star routes to RelDpHypSolver (no 256-group TryEmitTreeCuts
  // cliff) and joins the single selective filtered dimension (d14: 1/1000)
  // directly with fact.
  {
    std::vector<std::string> rels{"fact"};
    std::unordered_map<std::string, Schema> schemas;
    std::unordered_map<std::string, double> filt_rows{{"fact", 1e6}};
    std::unordered_map<std::string, double> base_rows{{"fact", 1e6}};
    std::vector<Column> fcols;
    std::vector<ConjunctInfo> conjs;
    for (int i = 1; i <= 14; ++i) {
      const std::string d = (i < 10 ? "d0" : "d") + std::to_string(i);
      const std::string fk = "k" + std::to_string(i);
      rels.push_back(d);
      fcols.emplace_back(fk, ValueType::kInt64);
      schemas.emplace(d,
                      Schema(d, {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey))}));
      filt_rows.emplace(d, i == 14 ? 1.0 : 1000.0);
      base_rows.emplace(d, 1000.0);
      conjs.push_back(
          {BinaryExpressionExp(ColumnValueExp(ColumnName("fact", fk)),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(d, "id"))),
           {"fact", d}});
    }
    schemas.emplace("fact", Schema("fact", std::move(fcols)));
    Memo m;
    m.SetTableSchemas(std::move(schemas));
    m.SetRelationRows(std::move(filt_rows));
    m.SetUnfilteredRelationRows(std::move(base_rows));
    const auto root_or = m.TryBuild(rels, conjs);
    ASSERT_TRUE(root_or.HasValue());

    SearchEngine eng(std::move(m), RuleSet::Default());
    eng.ExploreForTest(root_or.Value());
    EXPECT_NE(eng.GetMemo().FindGroup(std::vector<std::string>{"d14", "fact"}),
              kInvalidGroup);
  }

  // 3. Disconnected {a-b, c-d} emits the clean {a,b}|{c,d} cut and does not
  // emit component-splitting {a,c}|{b,d}.
  {
    Memo m;
    const auto eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const auto eq_cd = BinaryExpressionExp(
        ColumnValueExp(ColumnName("c", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("d", "k")));
    const auto root_or = m.TryBuild({"a", "b", "c", "d"},
                                    {{eq_ab, {"a", "b"}}, {eq_cd, {"c", "d"}}});
    ASSERT_TRUE(root_or.HasValue());

    SearchEngine eng(std::move(m), RuleSet::Default());
    eng.ExploreForTest(root_or.Value());
    const Memo& out = eng.GetMemo();
    bool saw_clean = false;
    bool saw_split = false;
    for (const LogicalExpression& e : out.Get(root_or.Value()).expressions) {
      if (e.children.size() != 2) continue;
      const auto& lr = out.Get(e.children[0]).relations;
      if (lr == std::vector<std::string>{"a", "b"}) saw_clean = true;
      if (lr == std::vector<std::string>{"a", "c"}) saw_split = true;
    }
    EXPECT_TRUE(saw_clean);
    EXPECT_FALSE(saw_split);
  }
}

TEST(CascadesTest, SolveJoinOrderWiresCostFnGlobalBitsAndDumpTelemetry) {
  std::vector<Column> wide_cols{Column("k", ValueType::kInt64)};
  for (int i = 0; i < 64; ++i) {
    wide_cols.emplace_back("p" + std::to_string(i), ValueType::kInt64);
  }
  Memo m;
  m.SetTableSchemas({
      {"a_wide", Schema("a_wide", std::move(wide_cols))},
      {"b_mid", Schema("b_mid", {Column("k", ValueType::kInt64)})},
      {"c_narrow", Schema("c_narrow", {Column("k", ValueType::kInt64)})},
      {"0_unused", Schema("0_unused", {Column("k", ValueType::kInt64)})},
  });
  m.SetRelationRows(
      {{"a_wide", 1000.0}, {"b_mid", 1000.0}, {"c_narrow", 1000.0}});
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a_wide", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b_mid", "k")));
  const Expression eq_bc = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b_mid", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("c_narrow", "k")));
  // Put 0_unused first (both lexicographically and by insertion) so subset
  // {a_wide, b_mid, c_narrow} has non-identity global Memo relation bits.
  ASSERT_TRUE(
      m.TryBuild({"0_unused", "a_wide", "b_mid", "c_narrow"},
                 {{eq_ab, {"a_wide", "b_mid"}}, {eq_bc, {"b_mid", "c_narrow"}}})
          .HasValue());
  const size_t unused_bit = m.RelBits({"0_unused"}).MinBit().value();
  ASSERT_EQ(unused_bit, 0U);
  const plan_ir::RelBitSet subset_global =
      m.RelBits({"a_wide", "b_mid", "c_narrow"});
  bool saw_unused_bit = false;
  bool all_in_subset = true;
  size_t cb_calls = 0;
  m.SetJoinCardinalityCallback([&](const join_order::JoinCardinalityInput& in) {
    ++cb_calls;
    const plan_ir::RelBitSet u = in.lhs_rels.Union(in.rhs_rels);
    if (u.Test(unused_bit)) {
      saw_unused_bit = true;
    }
    if (!u.IsSubsetOf(subset_global)) {
      all_in_subset = false;
    }
    return 1000.0;
  });

  // Fit-in-memory solve: joining narrow c_narrow with b_mid first keeps the
  // intermediate narrow (< 128 B) instead of carrying a_wide (~536 B) into the
  // second join.
  m.SetJoinCostBudget(size_t{64} << 20, /*effective_dop=*/1);
  const auto fit_res = m.SolveJoinOrder({"a_wide", "b_mid", "c_narrow"});
  m.SetJoinCostBudget(size_t{8} << 10, /*effective_dop=*/1);
  const auto spill_res = m.SolveJoinOrder({"a_wide", "b_mid", "c_narrow"});
  std::ostringstream dump;
  m.Dump(dump);

  ASSERT_NE(fit_res.root, nullptr);
  ASSERT_NE(spill_res.root, nullptr);
  EXPECT_GT(cb_calls, 0U);
  EXPECT_FALSE(saw_unused_bit);
  EXPECT_TRUE(all_in_subset);
  const auto& inner = fit_res.root->left->rels.PopCount() == 2
                          ? fit_res.root->left
                          : fit_res.root->right;
  EXPECT_TRUE(inner->rels.Test(1));  // b_mid
  EXPECT_TRUE(inner->rels.Test(2));  // c_narrow
  EXPECT_GT(spill_res.root->cost, fit_res.root->cost);
  EXPECT_NE(dump.str().find("dphyp pairs="), std::string::npos);
  EXPECT_NE(dump.str().find("visits="), std::string::npos);
}

TEST(CascadesTest, HundredTableChainExploresWithout64TableCap) {
  constexpr size_t kN = 100;
  std::vector<std::string> rels;
  rels.reserve(kN);
  std::unordered_map<std::string, double> rows;
  std::vector<ConjunctInfo> conjs;
  for (size_t i = 0; i < kN; ++i) {
    std::string name = (i < 10 ? "r0" : "r") + std::to_string(i);
    rows.emplace(name, i == 50 ? 10.0 : 1000.0);
    rels.push_back(std::move(name));
  }
  for (size_t i = 0; i + 1 < kN; ++i) {
    conjs.push_back(
        {BinaryExpressionExp(ColumnValueExp(ColumnName(rels[i], "b")),
                             BinaryOperation::kEquals,
                             ColumnValueExp(ColumnName(rels[i + 1], "a"))),
         {rels[i], rels[i + 1]}});
  }
  Memo m;
  m.SetRelationRows(std::move(rows));
  const auto root_or = m.TryBuild(rels, conjs);
  ASSERT_TRUE(root_or.HasValue());

  SearchEngine eng(std::move(m), RuleSet::Default());
  eng.ExploreForTest(root_or.Value());

  const Group& root = eng.GetMemo().Get(root_or.Value());
  EXPECT_EQ(root.relations.size(), kN);
  EXPECT_FALSE(root.expressions.empty());
  EXPECT_EQ(eng.GetMemo().RelationCount(), kN);
}

TEST(CascadesTest, CanonicalGroupCardinalityPinnedAndEnforcerClearsLimitHint) {
  // 1. Canonical expression (kJoin with predicate, rank 4) is evaluated before
  //    a kSelection sibling (promise 3 < 4, rank 5 > 4) when GroupCardinality
  //    is not yet cached, and left-deep (2 x 1) precedes right-deep (1 x 2).
  {
    Memo m;
    const auto eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const auto eq_bc = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "k")));
    const GroupId root =
        m.Build({"a", "b", "c"}, {{eq_ab, {"a", "b"}}, {eq_bc, {"b", "c"}}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gbc = m.EnsureGroup({"b", "c"});
    const auto eq_ab_alt = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "v")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "v")));
    const auto eq_bc_alt = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "v")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "v")));
    const GroupId g = m.EnsureDerivedGroup({"a", "b", "c"}, "mix");
    ASSERT_TRUE(m.AddExpression(
        g, LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {root},
                             .predicate = ConstantValueExp(Value(true))}));
    ASSERT_TRUE(m.AddExpression(g, m.NewJoin(ga, gbc, eq_ab_alt)));
    const GroupId gab = m.EnsureGroup({"a", "b"});
    const GroupId gc = m.EnsureGroup({"c"});
    ASSERT_TRUE(m.AddExpression(g, m.NewJoin(gab, gc, eq_bc_alt)));
    ASSERT_NE(m.FindGroup(g), m.FindGroup(root));
    const Plan stub = std::make_shared<ValuesPlan>(
        Schema("v", {Column("k", ValueType::kInt64)}), std::vector<Row>{});
    RuleSet empty_rules;
    SearchEngine eng(std::move(m), empty_rules);
    (void)eng.Optimize(
        g, PhysicalProperties{},
        [&](GroupId gid, const Memo&, const LogicalExpression& e,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          double rows = 10.0;
          if (gid == g) {
            rows = e.operation == LogicalOperator::kSelection
                       ? 999.0
                       : (e.children[0] == gab ? 42.0 : 77.0);
          }
          return {PlanAlternative{
              .plan = stub, .local_cost = 10.0, .estimated_rows = rows}};
        },
        RuleContext{});

    const auto cached = eng.CachedGroupCardinalityForTest(g);
    ASSERT_TRUE(cached.has_value());
    EXPECT_DOUBLE_EQ(cached->rows, 42.0);
  }

  // 2. Sort enforcer requests the unordered fallback with unlimited limit_hint.
  {
    Memo m;
    const GroupId scan = m.Build({"t"});
    const Plan stub = std::make_shared<ValuesPlan>(
        Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "x")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    req.limit_hint = 5;
    bool saw_unord_unlimited = false;
    bool saw_unord_limited = false;
    RuleSet empty_rules;
    SearchEngine eng(std::move(m), empty_rules);
    const auto best = eng.Optimize(
        scan, req,
        [&](GroupId, const Memo&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties& p,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (p.ordering.empty()) {
            if (p.limit_hint == std::numeric_limits<size_t>::max()) {
              saw_unord_unlimited = true;
            } else {
              saw_unord_limited = true;
            }
          }
          return {PlanAlternative{
              .plan = stub, .local_cost = 10.0, .estimated_rows = 100.0}};
        },
        RuleContext{});

    ASSERT_TRUE(best.has_value());
    EXPECT_TRUE(saw_unord_unlimited);
    EXPECT_FALSE(saw_unord_limited);
  }
}

TEST(CascadesTest, EmptySkipsOptimizingChildWhenSchemaIsKnown) {
  Memo m;
  const Schema sc(
      "t", {Column("id", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  m.SetTableSchemas({{"t", sc}});
  const GroupId scan = m.Build({"t"});
  const GroupId empty_g = m.EnsureDerivedGroup({"t"}, "empty");
  ASSERT_TRUE(m.AddExpression(
      empty_g, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                 .children = {scan}}));
  size_t scan_calls = 0;
  ImplementationRuleSet impls;
  impls.Add(ImplementationRule(
      "scan_probe", dsl::Scan(),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        ++scan_calls;
        return {};
      },
      LogicalOperator::kScan));
  for (const auto& r : DefaultImplementationRules().Rules()) {
    if (r.Name() == "empty") {
      impls.Add(r);
    }
  }
  RuleSet empty_rules;
  SearchEngine eng(std::move(m), empty_rules);

  const auto best = eng.Optimize(empty_g, PhysicalProperties{}, impls);

  ASSERT_TRUE(best.has_value());
  ASSERT_NE(best->plan, nullptr);
  EXPECT_EQ(best->plan->NodeKind(), PlanKind::kEmpty);
  EXPECT_EQ(best->plan->GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(best->plan->ScanSource(), nullptr);
  EXPECT_TRUE(best->plan->PlanChildren().empty());
  EXPECT_EQ(scan_calls, 0U);
  EXPECT_DOUBLE_EQ(best->cost, 0.0);
  EXPECT_DOUBLE_EQ(best->estimated_rows, 0.0);
}

TEST(CascadesTest, SearchEngineHonorsThreadCancelFlagAndMemoBillsMemory) {
  {
    std::atomic<bool> canceled{true};
    const ScopedStatementDeadline guard(/*deadline_ns=*/0, &canceled);
    Memo m;
    const GroupId root = m.Build({"a", "b"});
    SearchEngine eng(std::move(m), RuleSet::Default());
    bool impl_called = false;

    const auto best = eng.Optimize(
        root, PhysicalProperties{},
        [&](GroupId, const Memo&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) {
          impl_called = true;
          return std::vector<PlanAlternative>{};
        },
        RuleContext{});

    EXPECT_FALSE(best.has_value());
    EXPECT_FALSE(impl_called);
    EXPECT_TRUE(eng.ExploreLimitReached());
    EXPECT_TRUE(eng.OptimizeLimitReached());
  }

  {
    const auto& pmb = ProcessMemoryBudget::Global();
    const size_t before = pmb.QueryUsed();
    {
      Memo m;
      const GroupId base = m.Build({"t"});
      // Insert enough derived groups with 1 KiB tags to cross the 64 KiB
      // batching quantum at least once.
      const std::string pad(1024, 'x');
      for (int i = 0; i < 80; ++i) {
        const GroupId dg =
            m.EnsureDerivedGroup({"t"}, "mem_" + std::to_string(i) + "_" + pad);
        ASSERT_NE(dg, kInvalidGroup);
        ASSERT_TRUE(m.AddExpression(
            dg, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {base}}));
      }
      const size_t after_grow = pmb.QueryUsed();
      EXPECT_GE(after_grow, before + (size_t{64} << 10));
      {
        Memo copy(m);
        EXPECT_EQ(copy.GroupCount(), m.GroupCount());
        EXPECT_GE(pmb.QueryUsed(), after_grow + (size_t{64} << 10));
      }
      EXPECT_EQ(pmb.QueryUsed(), after_grow);
    }
    EXPECT_EQ(pmb.QueryUsed(), before);
  }
}

TEST(CascadesTest,
     PushProjectionThroughJoinSkipsRedundantSideProjectionWhenScanNarrowed) {
  const Schema sa(
      "a", {Column("k", ValueType::kInt64), Column("p1", ValueType::kInt64),
            Column("p2", ValueType::kInt64), Column("p3", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("q1", ValueType::kInt64), Column("q2", ValueType::kInt64)});
  auto ta = std::make_shared<Table>(sa, 1);
  auto tb = std::make_shared<Table>(sb, 2);
  auto sta = std::make_shared<TableStatistics>(sa);
  sta->Assign(100,
              {ColumnStats(), ColumnStats(), ColumnStats(), ColumnStats()});
  auto stb = std::make_shared<TableStatistics>(sb);
  stb->Assign(100,
              {ColumnStats(), ColumnStats(), ColumnStats(), ColumnStats()});

  auto run_with_scan_proj = [&](bool a_has_extra_filter_col) -> size_t {
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    Memo memo;
    const GroupId jg = memo.Build(
        {"a", "b"}, {ConjunctInfo{.conjunct = eq, .relations = {"a", "b"}}});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "top_proj");
    EXPECT_TRUE(memo.AddExpression(
        root,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {jg},
            .target_list = {NamedExpression("k", ColumnValueExp("a.k")),
                            NamedExpression("v", ColumnValueExp("b.v"))}}));

    RuleContext rc;
    rc.tables = {{"a", ta}, {"b", tb}};
    rc.statistics = {{"a", sta}, {"b", stb}};
    rc.scan_projections["a"] = {NamedExpression(ColumnName("a", "k"))};
    if (a_has_extra_filter_col) {
      rc.scan_projections["a"].emplace_back(ColumnName("a", "p1"));
    }
    rc.scan_projections["b"] = {NamedExpression(ColumnName("b", "k")),
                                NamedExpression(ColumnName("b", "v"))};

    RuleSet rules;
    for (const Rule& r : RuleSet::Default().Rules()) {
      if (r.Name() == "push_projection_through_join") {
        rules.Add(r);
      }
    }
    SearchEngine eng(std::move(memo), rules);
    auto stub_impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                         const std::vector<BestPlan>&,
                         const PhysicalProperties&,
                         const RuleContext&) -> std::vector<PlanAlternative> {
      return {
          PlanAlternative{.plan = std::make_shared<ValuesPlan>(
                              Schema(e.table, {Column("k", ValueType::kInt64)}),
                              std::vector<Row>{}),
                          .local_cost = 1.0,
                          .estimated_rows = 1.0}};
    };
    (void)eng.Optimize(root, PhysicalProperties{}, stub_impl, rc);

    size_t side_groups = 0;
    for (GroupId gid = 0; gid < eng.GetMemo().GroupCount(); ++gid) {
      if (eng.GetMemo().Get(gid).tag.starts_with("join-project-side:")) {
        ++side_groups;
      }
    }
    return side_groups;
  };

  const size_t exact_narrow_groups = run_with_scan_proj(false);
  const size_t extra_filter_col_groups = run_with_scan_proj(true);

  EXPECT_EQ(exact_narrow_groups, 0U);
  EXPECT_GT(extra_filter_col_groups, 0U);
}

TEST(CascadesTest, SafePlannerPushdownExpressionGuardsLikePatterns) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema sx(
      "x", {Column("s", ValueType::kVarChar), Column("s2", ValueType::kVarChar),
            ci_col, bin_col, Column("i", ValueType::kInt64),
            Column("b", ValueType::kBytes)});
  Memo memo;
  (void)memo.Build({"x"});
  memo.SetTableSchemas({{"x", sx}});

  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("x", name));
  };
  const auto slot = [](size_t idx, Value v) {
    return std::make_shared<ParameterSlot>(idx, std::move(v));
  };
  const auto prep_slot = [](size_t idx) {
    return std::make_shared<ParameterSlot>(idx, ValueType::kVarChar, nullptr);
  };
  const auto like = [](Expression lhs, Expression rhs,
                       BinaryOperation op = BinaryOperation::kLike) {
    return BinaryExpressionExp(std::move(lhs), op, std::move(rhs));
  };

  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value("%tomato%")))));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo,
      like(col("s"), slot(0, Value("%tomato%")), BinaryOperation::kNotLike)));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("bin"), slot(0, Value("a\\\\b\\%")))));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value("a\\_b")))));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), ConstantValueExp(Value()))));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, like(ConstantValueExp(Value()), slot(0, Value("a\\")))));

  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value("a\\")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value("a_")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("ci"), slot(0, Value("%tomato%")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), prep_slot(0))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), col("s2"))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), FunctionCallExp("trim", {slot(0, Value("a\\ "))}))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), FunctionCallExp("coalesce",
                                           {slot(0, Value("a%")),
                                            ConstantValueExp(Value("b%"))}))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("i"), slot(0, Value("a%")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("b"), slot(0, Value::Bytes("a%")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value(int64_t{1})))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, like(col("s"), slot(0, Value("\"a\"").WithJson()))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo,
      like(col("bin"), slot(0, Value("a%").WithCollation(static_cast<uint8_t>(
                                   Collation::kCaseInsensitive))))));
  // Collations > Collation::kCaseInsensitive are rejected by Value/Column
  // setters; verify the public boundary rejects non-collated JSON tags and
  // preserves valid binary/none comparisons while failing closed on conflicts.
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(
      memo, BinaryExpressionExp(col("bin"), BinaryOperation::kEquals,
                                slot(0, Value("a")))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo, BinaryExpressionExp(col("bin"), BinaryOperation::kEquals,
                                slot(0, Value("\"a\"").WithJson()))));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(
      memo,
      BinaryExpressionExp(col("bin"), BinaryOperation::kEquals,
                          slot(0, Value("a").WithCollation(static_cast<uint8_t>(
                                      Collation::kCaseInsensitive))))));
}

TEST(CascadesTest, FilterImpliesEqOrAndScanMergeDeduplicateInAndOr) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sn("nation", {Column("n_nationkey", ValueType::kInt64),
                             Column("n_name", ValueType::kVarChar),
                             Column("u", ValueType::kInt64), ci_col});
  Memo memo;
  const GroupId gn1 = memo.Build({"n1"});
  memo.SetTableSchemas({{"n1", sn}});

  const auto col = [](const char* rel, const char* name) {
    return ColumnValueExp(ColumnName(rel, name));
  };
  const auto eq = [](Expression c, Value v) {
    return BinaryExpressionExp(std::move(c), BinaryOperation::kEquals,
                               ConstantValueExp(std::move(v)));
  };
  const Expression sa_or_uk = BinaryExpressionExp(
      eq(col("n1", "n_name"), Value("SA")), BinaryOperation::kOr,
      eq(col("n1", "n_name"), Value("UK")));
  const Expression sa_in_uk = InExpressionExp(
      col("n1", "n_name"),
      {ConstantValueExp(Value("SA")), ConstantValueExp(Value("UK"))});
  const Expression sa_only = eq(col("n1", "n_name"), Value("SA"));
  const Expression sa_in_null = InExpressionExp(
      col("n1", "n_name"),
      {ConstantValueExp(Value("SA")), ConstantValueExp(Value())});
  const Expression in_u_signed =
      InExpressionExp(col("n1", "u"), {ConstantValueExp(Value(int64_t{1}))});
  const Expression eq_u_unsigned =
      eq(col("n1", "u"), Value(int64_t{1}).WithUnsigned());
  const Expression eq_ci_plain = eq(col("n1", "ci"), Value("a"));
  const Expression eq_ci_upper = eq(col("n1", "ci"), Value("A"));
  const Expression eq_ci_bin =
      eq(col("n1", "ci"),
         Value("a").WithCollation(static_cast<uint8_t>(Collation::kBinary)));

  EXPECT_TRUE(rule_detail::FilterImpliesEqOr(sa_in_uk, sa_or_uk, false));
  EXPECT_TRUE(rule_detail::FilterImpliesEqOr(sa_or_uk, sa_in_uk, false));
  EXPECT_TRUE(rule_detail::FilterImpliesEqOr(sa_only, sa_in_uk, false));
  EXPECT_FALSE(rule_detail::FilterImpliesEqOr(sa_in_uk, sa_only, false));
  EXPECT_FALSE(rule_detail::FilterImpliesEqOr(sa_in_uk, sa_in_null, false));
  EXPECT_FALSE(
      rule_detail::FilterImpliesEqOr(in_u_signed, eq_u_unsigned, false));
  EXPECT_FALSE(rule_detail::FilterImpliesEqOr(eq_ci_plain, eq_ci_upper, false));
  EXPECT_FALSE(rule_detail::FilterImpliesEqOr(eq_ci_plain, eq_ci_bin, false));

  ASSERT_TRUE(memo.MergeScanFilter(gn1, sa_or_uk));
  ASSERT_TRUE(memo.MergeScanFilter(gn1, sa_in_uk));
  ASSERT_NE(memo.Get(gn1).filter, nullptr);
  EXPECT_EQ(memo.Get(gn1).filter->Type(), TypeTag::kInExp)
      << memo.Get(gn1).filter->ToString();

  ASSERT_TRUE(memo.MergeScanFilter(gn1, sa_or_uk));
  EXPECT_EQ(memo.Get(gn1).filter->Type(), TypeTag::kInExp)
      << memo.Get(gn1).filter->ToString();

  ASSERT_TRUE(memo.MergeScanFilter(gn1, sa_only));
  EXPECT_EQ(memo.Get(gn1).filter->Type(), TypeTag::kBinaryExp)
      << memo.Get(gn1).filter->ToString();

  Memo memo_null;
  const GroupId gn_null = memo_null.Build({"n1"});
  memo_null.SetTableSchemas({{"n1", sn}});
  ASSERT_TRUE(memo_null.MergeScanFilter(gn_null, sa_or_uk));
  ASSERT_TRUE(memo_null.MergeScanFilter(gn_null, sa_in_null));
  EXPECT_EQ(SplitConjuncts(memo_null.Get(gn_null).filter).size(), 2U)
      << memo_null.Get(gn_null).filter->ToString();

  // RBO PushSingleRelConjunctsIntoJoin -> MergeFilterIntoScanSlot (Q07 path):
  // OR envelope already on scan n1, then IN arrives on non-base inner join.
  Memo memo_rbo;
  (void)memo_rbo.Build({"n1", "n2"});
  const GroupId rscan1 = memo_rbo.EnsureGroup({"n1"});
  const GroupId rscan2 = memo_rbo.EnsureGroup({"n2"});
  memo_rbo.SetTableSchemas({{"n1", sn}, {"n2", sn}});
  ASSERT_TRUE(memo_rbo.MergeScanFilter(rscan1, sa_or_uk));
  const GroupId rjoin = memo_rbo.EnsureDerivedGroup({"n1", "n2"}, "join_in");
  ASSERT_TRUE(memo_rbo.AddExpression(
      rjoin, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {rscan1, rscan2},
                               .predicate = sa_in_uk}));
  const normalize::NormalizedMemoRoot norm =
      RunRbo(memo_rbo, rjoin, {}, /*allow_strengthen_base_scans=*/true);
  const auto& jexprs = memo_rbo.Get(norm.root).expressions;
  ASSERT_FALSE(jexprs.empty());
  bool found_dedup_n1 = false;
  for (GroupId gid = 0; gid < memo_rbo.GroupCount(); ++gid) {
    const Group& g = memo_rbo.Get(gid);
    if (g.relations == std::vector<std::string>{"n1"} && g.filter != nullptr) {
      EXPECT_EQ(SplitConjuncts(g.filter).size(), 1U) << g.filter->ToString();
      if (g.filter->Type() == TypeTag::kInExp) {
        found_dedup_n1 = true;
      }
    }
  }
  EXPECT_TRUE(found_dedup_n1);

  Memo memo_throw;
  const GroupId gt = memo_throw.Build({"n1"});
  memo_throw.SetTableSchemas({{"n1", sn}});
  const Expression div0 = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, col("n1", "n_nationkey")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  ASSERT_TRUE(memo_throw.MergeScanFilter(gt, sa_or_uk));
  ASSERT_TRUE(memo_throw.MergeScanFilter(gt, div0));
  ASSERT_TRUE(memo_throw.MergeScanFilter(gt, sa_in_uk));
  EXPECT_EQ(SplitConjuncts(memo_throw.Get(gt).filter).size(), 3U)
      << memo_throw.Get(gt).filter->ToString();
}

TEST(CascadesTest, FactorJoinCompositeKeyConditionalSelectivity) {
  const std::string prefix = "cascades_fj_comp_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();

  const Schema sp(
      "p", {Column("pk", ValueType::kInt64), Column("tag", ValueType::kInt64)});
  const Schema sps(
      "ps", {Column("pk", ValueType::kInt64), Column("sk", ValueType::kInt64)});
  const Schema sli(
      "li", {Column("pk", ValueType::kInt64), Column("sk", ValueType::kInt64)});
  const Schema sdisj("ps_disj", {Column("pk", ValueType::kInt64),
                                 Column("sk", ValueType::kInt64)});
  constexpr int64_t kParts = 500;
  constexpr int64_t kSupps = 400;
  constexpr int64_t kSuppsPerPart = 4;
  constexpr int64_t kRowsPerPair = 5;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tp, db->CreateTable(tx, sp));
    ASSIGN_OR_ASSERT_FAIL(Table, tps, db->CreateTable(tx, sps));
    ASSIGN_OR_ASSERT_FAIL(Table, tli, db->CreateTable(tx, sli));
    ASSIGN_OR_ASSERT_FAIL(Table, tdisj, db->CreateTable(tx, sdisj));
    for (int64_t pk = 1; pk <= kParts; ++pk) {
      ASSERT_SUCCESS(
          tp.Insert(tx.txn_, Row({Value(pk), Value(int64_t{pk <= 50 ? 1 : 0})}))
              .GetStatus());
      for (int64_t s = 0; s < kSuppsPerPart; ++s) {
        const int64_t sk = ((pk + s * 100) % kSupps) + 1;
        ASSERT_SUCCESS(
            tps.Insert(tx.txn_, Row({Value(pk), Value(sk)})).GetStatus());
        ASSERT_SUCCESS(tdisj.Insert(tx.txn_, Row({Value(pk), Value(sk + 1000)}))
                           .GetStatus());
        for (int64_t r = 0; r < kRowsPerPair; ++r) {
          ASSERT_SUCCESS(
              tli.Insert(tx.txn_, Row({Value(pk), Value(sk)})).GetStatus());
        }
      }
    }
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "p"));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "ps"));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "li"));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "ps_disj"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tp, tx.GetTable("p"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tps, tx.GetTable("ps"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tli, tx.GetTable("li"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tdisj, tx.GetTable("ps_disj"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stp,
                        tx.GetStats("p"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stps,
                        tx.GetStats("ps"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stli,
                        tx.GetStats("li"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stdisj,
                        tx.GetStats("ps_disj"));

  const auto eval_three = [&](const char* a_li, const char* a_ps,
                              const std::shared_ptr<Table>& ps_tbl,
                              const std::shared_ptr<TableStatistics>& ps_st) {
    Memo memo;
    const Expression eq_lp = BinaryExpressionExp(
        ColumnValueExp(ColumnName(a_li, "pk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("p", "pk")));
    const Expression eq_psp = BinaryExpressionExp(
        ColumnValueExp(ColumnName(a_ps, "pk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("p", "pk")));
    const Expression eq_lps_pk = BinaryExpressionExp(
        ColumnValueExp(ColumnName(a_li, "pk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(a_ps, "pk")));
    const Expression eq_lps_sk = BinaryExpressionExp(
        ColumnValueExp(ColumnName(a_li, "sk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(a_ps, "sk")));
    const Expression filt_p = BinaryExpressionExp(
        ColumnValueExp(ColumnName("p", "tag")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    (void)memo.Build({a_li, a_ps, "p"}, {{eq_lp, {a_li, "p"}},
                                         {eq_psp, {a_ps, "p"}},
                                         {eq_lps_pk, {a_li, a_ps}},
                                         {eq_lps_sk, {a_li, a_ps}},
                                         {filt_p, {"p"}}});
    memo.SetTableSchemas({{a_li, sli}, {a_ps, ps_tbl->GetSchema()}, {"p", sp}});
    RuleContext rc;
    rc.tables = {{a_li, tli}, {a_ps, ps_tbl}, {"p", tp}};
    rc.statistics = {{a_li, stli}, {a_ps, ps_st}, {"p", stp}};
    auto cache = MakeJoinCeCache();
    EXPECT_TRUE(PrimeJoinCeCache(*cache, memo, {a_li, a_ps, "p"},
                                 {eq_lp, eq_psp, eq_lps_pk, eq_lps_sk}, rc,
                                 false));
    return EvalCachedJoinCeAndLpBound(*cache, memo.RelBits({a_li, a_ps, "p"}),
                                      true, false);
  };

  // True cardinality: 50 * 4 * 5 = 1000 (independent 1-col product gave ~10).
  const JoinCeOutcome matched = eval_three("li", "ps", tps, stps);
  EXPECT_EQ(matched.ce.source, JoinCeSource::kFactorJoin);
  EXPECT_GT(matched.ce.rows, 400.0);
  EXPECT_LT(matched.ce.rows, 2500.0);

  // Reversed alias order must produce the same order-of-magnitude estimate.
  const JoinCeOutcome reversed = eval_three("z_li", "a_ps", tps, stps);
  EXPECT_EQ(reversed.ce.source, JoinCeSource::kFactorJoin);
  EXPECT_GT(reversed.ce.rows, 400.0);
  EXPECT_LT(reversed.ce.rows, 2500.0);

  // Disjoint secondary key ranges must remain 0 (not inflated by sel_cond).
  const JoinCeOutcome disjoint = eval_three("li", "ps_disj", tdisj, stdisj);
  EXPECT_EQ(disjoint.ce.source, JoinCeSource::kFactorJoin);
  EXPECT_DOUBLE_EQ(disjoint.ce.rows, 0.0);

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, SolveJoinOrderResolvesZeroDopToConfiguredCapAndAlignsCost) {
  const auto solve_pair = [](size_t dop, double out_rows,
                             double side_rows = 10000.0) {
    Memo m;
    const Schema sc("t", {Column("k", ValueType::kInt64)});
    m.SetTableSchemas({{"l", sc}, {"r", sc}});
    m.SetRelationRows({{"l", side_rows}, {"r", side_rows}});
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("r", "k")));
    EXPECT_TRUE(m.TryBuild({"l", "r"}, {{eq, {"l", "r"}}}).HasValue());
    m.SetJoinCardinalityCallback(
        [out_rows](const join_order::JoinCardinalityInput&) {
          return out_rows;
        });
    m.SetJoinCostBudget(size_t{64} << 20, dop);
    const auto res = m.SolveJoinOrder({"l", "r"});
    EXPECT_NE(res.root, nullptr);
    return res.root ? res.root->cost : -1.0;
  };

  size_t hw_cap = 1;
  {
    const ScopedQueryParallelismBudget uncontended(nullptr, 1);
    hw_cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
  }
  const size_t cap8 = std::min(hw_cap, size_t{8});
  const size_t cap_20k = std::min(cap8, size_t{2});
  std::atomic<size_t> outstanding{16};
  std::atomic<size_t> reads{8};

  double auto_under_load = 0.0;
  double explicit_cap_20k = 0.0;
  double auto_large_under_load = 0.0;
  double explicit_large_cap8 = 0.0;
  double auto_slot1 = 0.0;
  double explicit_1 = 0.0;
  {
    const ScopedQueryParallelismBudget budget(&outstanding, 8, &reads);
    auto_under_load = solve_pair(/*dop=*/0, /*out_rows=*/1000.0);
    explicit_cap_20k = solve_pair(/*dop=*/cap_20k, /*out_rows=*/1000.0);
    auto_large_under_load =
        solve_pair(/*dop=*/0, /*out_rows=*/1000.0, /*side_rows=*/100000.0);
    explicit_large_cap8 =
        solve_pair(/*dop=*/cap8, /*out_rows=*/1000.0, /*side_rows=*/100000.0);
  }
  {
    const ScopedQueryParallelismBudget tight(&outstanding, 1, &reads);
    auto_slot1 = solve_pair(/*dop=*/0, /*out_rows=*/1000.0);
    explicit_1 = solve_pair(/*dop=*/1, /*out_rows=*/1000.0);
  }
  const double non_expanding_small = solve_pair(/*dop=*/1, /*out_rows=*/10.0);
  const double non_expanding_mid = solve_pair(/*dop=*/1, /*out_rows=*/5000.0);
  const double expanding = solve_pair(/*dop=*/1, /*out_rows=*/50000.0);

  EXPECT_DOUBLE_EQ(auto_under_load, explicit_cap_20k);
  EXPECT_DOUBLE_EQ(auto_large_under_load, explicit_large_cap8);
  EXPECT_DOUBLE_EQ(auto_slot1, explicit_1);
  if (cap8 >= 2) {
    EXPECT_LT(auto_under_load, explicit_1);
  }
  EXPECT_DOUBLE_EQ(non_expanding_small, non_expanding_mid);
  EXPECT_GT(expanding, non_expanding_mid);
  EXPECT_DOUBLE_EQ(
      expanding - non_expanding_mid,
      (50000.0 - 20000.0) * cost_model::kDefaultWeights.seq_row_scan);

  auto db_or = Database::Create("dphyp_avgw_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus().GetMessage();
  auto db = db_or.MoveValue();
  auto make_vschema = [](const char* name) {
    return Schema(name, {Column("k", ValueType::kInt64),
                         Column("payload", ValueType::kVarChar)});
  };
  {
    TransactionContext setup = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(setup, make_vschema("a_wide")).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(setup, make_vschema("b_mid")).GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(setup, make_vschema("c_narrow")).GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a_wide"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable("b_mid"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, tx.GetTable("c_narrow"));
  const auto make_st = [](const Schema& sc, double avg_w) {
    auto st = std::make_shared<TableStatistics>(sc);
    st->Assign(
        1000,
        {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                   {}, 0.0, 0.0, 0.0, 8.0),
         ColumnStats::FromRawParts(ValueType::kVarChar, 1000, 0, 1000, {}, {},
                                   {}, {}, 0.0, 0.0, 0.0, avg_w)},
        0, true);
    return st;
  };
  Memo wm;
  // Alias `a_wide` as `aw` so columns still carry `a_wide.*` qualifier while
  // stats are keyed under the query alias `aw`.
  wm.SetTableSchemas({{"aw", ta->GetSchema()},
                      {"b_mid", tb->GetSchema()},
                      {"c_narrow", tc->GetSchema()}});
  wm.SetRelationRows({{"aw", 1000.0}, {"b_mid", 1000.0}, {"c_narrow", 1000.0}});
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp(ColumnName("aw", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b_mid", "k")));
  const Expression eq_bc = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b_mid", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("c_narrow", "k")));
  ASSERT_TRUE(
      wm.TryBuild({"aw", "b_mid", "c_narrow"},
                  {{eq_ab, {"aw", "b_mid"}}, {eq_bc, {"b_mid", "c_narrow"}}})
          .HasValue());
  wm.SetJoinCardinalityCallback(
      [](const join_order::JoinCardinalityInput&) { return 1000.0; });
  wm.SetJoinCostBudget(size_t{64} << 20, /*effective_dop=*/1);
  RuleContext rc;
  rc.tables = {{"aw", ta}, {"b_mid", tb}, {"c_narrow", tc}};
  rc.statistics = {{"aw", make_st(ta->GetSchema(), 4096.0)},
                   {"b_mid", make_st(tb->GetSchema(), 8.0)},
                   {"c_narrow", make_st(tc->GetSchema(), 8.0)}};
  const auto unmeasured = wm.SolveJoinOrder({"aw", "b_mid", "c_narrow"});
  wm.SetActiveRuleContext(&rc);
  const auto measured = wm.SolveJoinOrder({"aw", "b_mid", "c_narrow"});
  wm.SetActiveRuleContext(nullptr);

  ASSERT_NE(unmeasured.root, nullptr);
  ASSERT_NE(measured.root, nullptr);
  EXPECT_GT(measured.root->cost, unmeasured.root->cost);
  const auto& inner = measured.root->left->rels.PopCount() == 2
                          ? measured.root->left
                          : measured.root->right;
  EXPECT_TRUE(inner->rels.Test(1));  // b_mid
  EXPECT_TRUE(inner->rels.Test(2));  // c_narrow

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, ExtractCdcJoinBlockReordersSingleJoinAndPreservesSemantics) {
  const auto eq_cols = [](const char* lrel, const char* lcol, const char* rrel,
                          const char* rcol) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(lrel, lcol)),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(rrel, rcol)));
  };
  const auto k_schema = [](const char* name) {
    return Schema(name, {Column("k", ValueType::kInt64)});
  };
  const auto single_jt = static_cast<uint8_t>(JoinKind::kSingle);

  // 1. (a kSingle b) LEFT OUTER c can left-asscom to (a LEFT OUTER c) kSingle b
  // without ever commuting kSingle or demoting it to inner join.
  {
    Memo m;
    (void)m.Build({"a", "b", "c"});
    m.SetTableSchemas(
        {{"a", k_schema("a")}, {"b", k_schema("b")}, {"c", k_schema("c")}});
    m.SetRelationRows({{"a", 100.0}, {"b", 10000.0}, {"c", 10.0}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_single");
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = eq_cols("a", "k", "b", "k"),
                               .join_type = single_jt}));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_root");
    ASSERT_TRUE(m.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                .children = {gab, gc},
                                .predicate = eq_cols("a", "k", "c", "k"),
                                .join_type = 0}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(root);
    const Memo& out = search.GetMemo();

    bool saw_reordered_single = false;
    bool saw_commuted_single = false;
    bool saw_inner_at_root = false;
    for (const LogicalExpression& e : out.Get(root).expressions) {
      if (e.operation == LogicalOperator::kJoin && e.join_type == 0) {
        saw_inner_at_root = true;
      }
      if (e.operation == LogicalOperator::kJoin && e.join_type == single_jt &&
          e.children.size() == 2) {
        const GroupId lg = out.FindGroup(e.children[0]);
        const GroupId rg = out.FindGroup(e.children[1]);
        if (rg == out.FindGroup(gb) &&
            out.Get(lg).relations == std::vector<std::string>{"a", "c"}) {
          saw_reordered_single = true;
        }
        if (lg == out.FindGroup(gb)) {
          saw_commuted_single = true;
        }
      }
    }
    EXPECT_TRUE(saw_reordered_single);
    EXPECT_FALSE(saw_commuted_single);
    EXPECT_FALSE(saw_inner_at_root);
  }

  // 2. (a kSingle b) INNER c must NOT pull INNER below kSingle (would suppress
  // >1-row errors on filtered-out rows).
  {
    Memo m;
    (void)m.Build({"a", "b", "c"});
    m.SetTableSchemas(
        {{"a", k_schema("a")}, {"b", k_schema("b")}, {"c", k_schema("c")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_single");
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = eq_cols("a", "k", "b", "k"),
                               .join_type = single_jt}));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_inner");
    ASSERT_TRUE(m.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gab, gc},
                                .predicate = eq_cols("a", "k", "c", "k"),
                                .join_type = 0}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(root);

    for (const LogicalExpression& e : search.GetMemo().Get(root).expressions) {
      EXPECT_FALSE(e.operation == LogicalOperator::kJoin &&
                   e.join_type == single_jt);
    }
  }

  // 3. (a INNER b) kSingle c must NOT push kSingle below INNER (would fire
  // >1-row errors on filtered-out rows).
  {
    Memo m;
    (void)m.Build({"a", "b", "c"});
    m.SetTableSchemas(
        {{"a", k_schema("a")}, {"b", k_schema("b")}, {"c", k_schema("c")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_inner");
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = eq_cols("a", "k", "b", "k"),
                               .join_type = 0}));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_single");
    ASSERT_TRUE(m.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gab, gc},
                                .predicate = eq_cols("a", "k", "c", "k"),
                                .join_type = single_jt}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(root);

    for (const LogicalExpression& e : search.GetMemo().Get(root).expressions) {
      EXPECT_FALSE(e.operation == LogicalOperator::kJoin && e.join_type == 0);
    }
  }

  // 4. Throwing predicate or predicate-less kSingle must NOT reorder.
  for (const bool throwing : {true, false}) {
    Memo m;
    (void)m.Build({"a", "b", "c"});
    m.SetTableSchemas(
        {{"a", k_schema("a")}, {"b", k_schema("b")}, {"c", k_schema("c")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_s");
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{
                 .operation = LogicalOperator::kJoin,
                 .children = {ga, gb},
                 .predicate = throwing ? std::optional<Expression>(
                                             eq_cols("a", "k", "b", "k"))
                                       : std::nullopt,
                 .join_type = single_jt}));
    const Expression loj_pred =
        throwing
            ? BinaryExpressionExp(
                  eq_cols("a", "k", "c", "k"), BinaryOperation::kAnd,
                  BinaryExpressionExp(
                      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                          BinaryOperation::kDivide,
                                          ColumnValueExp(ColumnName("a", "k"))),
                      BinaryOperation::kEquals,
                      ConstantValueExp(Value(int64_t{1}))))
            : eq_cols("a", "k", "c", "k");
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_guard");
    ASSERT_TRUE(m.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                .children = {gab, gc},
                                .predicate = loj_pred,
                                .join_type = 0}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(root);

    for (const LogicalExpression& e : search.GetMemo().Get(root).expressions) {
      EXPECT_FALSE(e.operation == LogicalOperator::kJoin &&
                   e.join_type == single_jt)
          << "throwing=" << throwing;
    }
  }

  // 5. End-to-end SQL parity: NULL-padding and >1-row cardinality error.
  if (GoogleSqlFrontend::Available()) {
    auto db_or = Database::Create("cdc_single_e2e_" + RandomString());
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus().GetMessage();
    auto db = db_or.MoveValue();
    SqlEngine engine(*db);
    auto run_sql = [&](TransactionContext& ctx, const std::string& sql,
                       std::vector<Row>* out_rows = nullptr) -> Status {
      auto prep = engine.Prepare(ctx, sql);
      if (!prep.HasValue() && engine.LastError().empty()) {
        prep = engine.Prepare(ctx, sql);
      }
      if (!prep.HasValue()) {
        return prep.GetStatus();
      }
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
        if (out_rows != nullptr) {
          out_rows->push_back(row);
        }
        row = Row();
      }
      return prep.Value()->GetStatus();
    };
    {
      TransactionContext setup = db->BeginContext();
      ASSERT_SUCCESS(run_sql(setup, "CREATE TABLE cs_a (id INT64, k INT64)"));
      ASSERT_SUCCESS(run_sql(setup, "CREATE TABLE cs_b (k INT64, v INT64)"));
      ASSERT_SUCCESS(run_sql(setup, "CREATE TABLE cs_c (k INT64, w INT64)"));
      ASSERT_SUCCESS(
          run_sql(setup, "INSERT INTO cs_a VALUES (1, 10), (2, 20), (3, 30)"));
      ASSERT_SUCCESS(run_sql(
          setup, "INSERT INTO cs_b VALUES (10, 100), (99, 1), (99, 2)"));
      ASSERT_SUCCESS(run_sql(
          setup, "INSERT INTO cs_c VALUES (10, 1000), (10, 1001), (20, 2000)"));
      ASSERT_SUCCESS(setup.txn_.PreCommit());
    }
    const std::string loj_sql =
        "SELECT a.id, c.w, (SELECT b.v FROM cs_b b WHERE b.k = a.k) AS sv "
        "FROM cs_a a LEFT JOIN cs_c c ON a.k = c.k ORDER BY a.id, c.w";
    const std::string ij_sql =
        "SELECT a.id, c.w, (SELECT b.v FROM cs_b b WHERE b.k = a.k) AS sv "
        "FROM cs_a a JOIN cs_c c ON a.k = c.k ORDER BY a.id, c.w";
    {
      TransactionContext tx = db->BeginContext();
      std::vector<Row> rows;
      ASSERT_SUCCESS(run_sql(tx, loj_sql, &rows));
      ASSERT_EQ(rows.size(), 4U);
      EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{1000}),
                              Value(int64_t{100})}));
      EXPECT_EQ(rows[1], Row({Value(int64_t{1}), Value(int64_t{1001}),
                              Value(int64_t{100})}));
      EXPECT_EQ(rows[2],
                Row({Value(int64_t{2}), Value(int64_t{2000}), Value()}));
      EXPECT_EQ(rows[3], Row({Value(int64_t{3}), Value(), Value()}));
      ASSERT_SUCCESS(tx.Abort());
    }
    {
      TransactionContext w = db->BeginContext();
      ASSERT_SUCCESS(
          run_sql(w, "INSERT INTO cs_b VALUES (30, 300), (30, 301)"));
      ASSERT_SUCCESS(w.txn_.PreCommit());
    }
    {
      TransactionContext tx = db->BeginContext();
      EXPECT_NE(run_sql(tx, loj_sql), Status::kSuccess);
      ASSERT_SUCCESS(tx.Abort());
    }
    {
      TransactionContext tx = db->BeginContext();
      std::vector<Row> rows;
      ASSERT_SUCCESS(run_sql(tx, ij_sql, &rows));
      ASSERT_EQ(rows.size(), 3U);
      ASSERT_SUCCESS(tx.Abort());
    }
    db->DeleteAll();
  }
}

TEST(CascadesTest, UniqueSemiToInnerRespectsCandidateKeysAndGuards) {
  auto bool_col = [](const char* name) {
    Column c(name, ValueType::kInt64);
    c.SetBool(true);
    return c;
  };
  auto uint_col = [](const char* name) {
    Column c(name, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  auto ci_col = [](const char* name) {
    Column c(name, ValueType::kVarChar);
    c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return c;
  };

  // 1. GROUP BY k on non-unique t fires for both `=` and `IS NOT DISTINCT FROM`
  // (at most 1 NULL row in GROUP BY output).
  for (const BinaryOperation op :
       {BinaryOperation::kEquals, BinaryOperation::kIsNotDistinctFrom}) {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                       {"t", Schema("t", {Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_grp");
    ASSERT_TRUE(m.AddExpression(
        agg, LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gt},
                 .target_list = {NamedExpression(
                     "k", ColumnValueExp(ColumnName("t", "k")))},
                 .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_grp");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {go, agg},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("o", "x")), op,
                                    ColumnValueExp(ColumnName("t", "k")))}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
        << "op=" << static_cast<int>(op);
  }

  // 2. Multi-table GROUP BY a.k (rr.size() == 2) fires when matched on a.k.
  {
    Memo m;
    const Expression j_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "id")));
    (void)m.Build({"a", "b", "o"}, {{j_ab, {"a", "b"}}});
    m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                       {"a", Schema("a", {Column("id", ValueType::kInt64),
                                          Column("k", ValueType::kInt64)})},
                       {"b", Schema("b", {Column("id", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gab = m.EnsureGroup({"a", "b"});
    const GroupId agg = m.EnsureDerivedGroup({"a", "b"}, "ab_grp");
    ASSERT_TRUE(m.AddExpression(
        agg, LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gab},
                 .target_list = {NamedExpression(
                     "k", ColumnValueExp(ColumnName("a", "k")))},
                 .grouping_sets = {ColumnValueExp(ColumnName("a", "k"))}}));
    const GroupId semi = m.EnsureDerivedGroup({"a", "b", "o"}, "semi_ab_grp");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {go, agg},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("o", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("a", "k")))}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 3. Composite GROUP BY requires all grouping keys; COUNT(*) is NOT a key
  // when grouped, and keyless COUNT(*) fires only on matching INT64 (not BOOL).
  {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas(
        {{"o", Schema("o", {Column("x", ValueType::kInt64),
                            Column("y", ValueType::kInt64), bool_col("b")})},
         {"t", Schema("t", {Column("k1", ValueType::kInt64),
                            Column("k2", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_grp2");
    ASSERT_TRUE(m.AddExpression(
        agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gt},
            .target_list = {
                NamedExpression("k1", ColumnValueExp(ColumnName("t", "k1"))),
                NamedExpression("k2", ColumnValueExp(ColumnName("t", "k2"))),
                NamedExpression(
                    "cnt", AggregateExpressionExp(
                               AggregationType::kCount,
                               ConstantValueExp(Value(int64_t{1})), false))},
            .output_schema = Schema("", {Column("k1", ValueType::kInt64),
                                         Column("k2", ValueType::kInt64),
                                         Column("cnt", ValueType::kInt64)}),
            .grouping_sets = {ColumnValueExp(ColumnName("t", "k1")),
                              ColumnValueExp(ColumnName("t", "k2"))}}));
    const GroupId semi_partial =
        m.EnsureDerivedGroup({"o", "t"}, "semi_partial");
    ASSERT_TRUE(m.AddExpression(
        semi_partial,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, agg},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("t", "k1")))}));
    const GroupId semi_cnt = m.EnsureDerivedGroup({"o", "t"}, "semi_cnt");
    ASSERT_TRUE(m.AddExpression(
        semi_cnt,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, agg},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("", "cnt")))}));
    const GroupId semi_full = m.EnsureDerivedGroup({"o", "t"}, "semi_full");
    ASSERT_TRUE(m.AddExpression(
        semi_full,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, agg},
            .predicate = BinaryExpressionExp(
                BinaryExpressionExp(ColumnValueExp(ColumnName("o", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("t", "k1"))),
                BinaryOperation::kAnd,
                BinaryExpressionExp(ColumnValueExp(ColumnName("o", "y")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("t", "k2"))))}));
    const GroupId scalar_agg = m.EnsureDerivedGroup({"t"}, "t_cnt_only");
    ASSERT_TRUE(m.AddExpression(
        scalar_agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gt},
            .target_list = {NamedExpression(
                "cnt", AggregateExpressionExp(
                           AggregationType::kCount,
                           ConstantValueExp(Value(int64_t{1})), false))},
            .output_schema = Schema("", {Column("cnt", ValueType::kInt64)})}));
    const GroupId semi_scalar_ok =
        m.EnsureDerivedGroup({"o", "t"}, "semi_scalar_ok");
    ASSERT_TRUE(m.AddExpression(
        semi_scalar_ok,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, scalar_agg},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("", "cnt")))}));
    const GroupId semi_scalar_bool =
        m.EnsureDerivedGroup({"o", "t"}, "semi_scalar_bool");
    ASSERT_TRUE(m.AddExpression(
        semi_scalar_bool,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, scalar_agg},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "b")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("", "cnt")))}));

    SearchEngine s_partial(m, RuleSet::Default());
    s_partial.ExploreForTest(semi_partial);
    EXPECT_FALSE(s_partial.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_cnt(m, RuleSet::Default());
    s_cnt.ExploreForTest(semi_cnt);
    EXPECT_FALSE(s_cnt.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_full(m, RuleSet::Default());
    s_full.ExploreForTest(semi_full);
    EXPECT_TRUE(s_full.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_scalar_ok(m, RuleSet::Default());
    s_scalar_ok.ExploreForTest(semi_scalar_ok);
    EXPECT_TRUE(
        s_scalar_ok.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_scalar_bool(std::move(m), RuleSet::Default());
    s_scalar_bool.ExploreForTest(semi_scalar_bool);
    EXPECT_FALSE(
        s_scalar_bool.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 4. Nullable UNIQUE rejects IS NOT DISTINCT FROM (multiple NULLs allowed).
  {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas(
        {{"o", Schema("o", {Column("x", ValueType::kInt64)})},
         {"t", Schema("t", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kUnique))})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId semi_ns = m.EnsureDerivedGroup({"o", "t"}, "semi_nullsafe");
    ASSERT_TRUE(m.AddExpression(
        semi_ns, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                   .children = {go, gt},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("o", "x")),
                                       BinaryOperation::kIsNotDistinctFrom,
                                       ColumnValueExp(ColumnName("t", "k")))}));
    const GroupId semi_eq = m.EnsureDerivedGroup({"o", "t"}, "semi_eq");
    ASSERT_TRUE(m.AddExpression(
        semi_eq, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                   .children = {go, gt},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("o", "x")),
                                       BinaryOperation::kEquals,
                                       ColumnValueExp(ColumnName("t", "k")))}));

    SearchEngine s_ns(m, RuleSet::Default());
    s_ns.ExploreForTest(semi_ns);
    EXPECT_FALSE(s_ns.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_eq(std::move(m), RuleSet::Default());
    s_eq.ExploreForTest(semi_eq);
    EXPECT_TRUE(s_eq.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 5. Negative type/collation cases on GROUP BY k (und:ci, UINT64, DOUBLE,
  // BOOL) and plain non-unique scan must NOT fire.
  auto check_grp_rejected = [](Column lcol, Column rcol, bool with_group_by) {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas({{"o", Schema("o", {lcol})}, {"t", Schema("t", {rcol})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    GroupId rhs = gt;
    if (with_group_by) {
      rhs = m.EnsureDerivedGroup({"t"}, "t_grp");
      ASSERT_TRUE(m.AddExpression(
          rhs, LogicalExpression{
                   .operation = LogicalOperator::kAggregation,
                   .children = {gt},
                   .target_list = {NamedExpression(
                       "k", ColumnValueExp(ColumnName("t", "k")))},
                   .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    }
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_neg");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {go, rhs},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("o", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("t", "k")))}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  };
  check_grp_rejected(ci_col("x"), ci_col("k"), true);
  check_grp_rejected(ci_col("x"), Column("k", ValueType::kVarChar), true);
  check_grp_rejected(uint_col("x"), Column("k", ValueType::kInt64), true);
  check_grp_rejected(Column("x", ValueType::kDouble),
                     Column("k", ValueType::kInt64), true);
  check_grp_rejected(bool_col("x"), Column("k", ValueType::kInt64), true);
  check_grp_rejected(Column("x", ValueType::kInt64),
                     Column("k", ValueType::kInt64), false);

  // 6. Shadowed base column via COUNT(*) AS k (no output_schema) and
  // idempotent_agg_semi: tag must NOT fire.
  {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas(
        {{"o", Schema("o", {Column("x", ValueType::kInt64)})},
         {"t", Schema("t", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("v", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_shadow");
    ASSERT_TRUE(m.AddExpression(
        agg, LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gt},
                 .target_list = {
                     NamedExpression("v", ColumnValueExp(ColumnName("t", "v"))),
                     NamedExpression(
                         "k", AggregateExpressionExp(
                                  AggregationType::kCount,
                                  ConstantValueExp(Value(int64_t{1})), false))},
                 .grouping_sets = {ColumnValueExp(ColumnName("t", "v"))}}));
    const GroupId semi_shadow = m.EnsureDerivedGroup({"o", "t"}, "semi_shadow");
    ASSERT_TRUE(m.AddExpression(
        semi_shadow,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, agg},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("", "k")))}));
    const GroupId semi_idem =
        m.EnsureDerivedGroup({"o", "t"}, "idempotent_agg_semi:0_1");
    ASSERT_TRUE(m.AddExpression(
        semi_idem,
        LogicalExpression{
            .operation = LogicalOperator::kSemiJoin,
            .children = {go, gt},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("t", "k")))}));

    SearchEngine s_shadow(m, RuleSet::Default());
    s_shadow.ExploreForTest(semi_shadow);
    EXPECT_FALSE(s_shadow.AppliedRuleNames().contains("unique_semi_to_inner"));

    SearchEngine s_idem(std::move(m), RuleSet::Default());
    s_idem.ExploreForTest(semi_idem);
    EXPECT_FALSE(s_idem.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 7. Reuses canonical untagged inner-join group when predicate matches stored
  // join condition, and enables DPhyp enumeration on 3-table (o JOIN l) JOIN
  // agg_t when predicate is not stored.
  {
    Memo m;
    const Expression eq_ot = BinaryExpressionExp(
        ColumnValueExp(ColumnName("o", "x")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t", "k")));
    (void)m.Build({"o", "t"}, {{eq_ot, {"o", "t"}}});
    m.SetTableSchemas(
        {{"o", Schema("o", {Column("x", ValueType::kInt64)})},
         {"t", Schema("t", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId base_ot = m.EnsureGroup({"o", "t"});
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_canon");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {go, gt},
                                .predicate = eq_ot}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    const Memo& out = search.GetMemo();

    const bool reused_base = std::ranges::any_of(
        out.Get(semi).expressions, [&](const LogicalExpression& ex) {
          return ex.operation == LogicalOperator::kProjection &&
                 ex.children.size() == 1 &&
                 out.FindGroup(ex.children[0]) == out.FindGroup(base_ot) &&
                 out.Get(ex.children[0]).tag.empty();
        });
    EXPECT_TRUE(reused_base);
  }
  {
    Memo m;
    const Expression j_ol = BinaryExpressionExp(
        ColumnValueExp(ColumnName("o", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("l", "oid")));
    (void)m.Build({"l", "o", "t"}, {{j_ol, {"l", "o"}}});
    m.SetTableSchemas({{"o", Schema("o", {Column("id", ValueType::kInt64),
                                          Column("x", ValueType::kInt64)})},
                       {"l", Schema("l", {Column("oid", ValueType::kInt64)})},
                       {"t", Schema("t", {Column("k", ValueType::kInt64)})}});
    const GroupId gol = m.EnsureGroup({"l", "o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_grp");
    ASSERT_TRUE(m.AddExpression(
        agg, LogicalExpression{
                 .operation = LogicalOperator::kAggregation,
                 .children = {gt},
                 .target_list = {NamedExpression(
                     "k", ColumnValueExp(ColumnName("t", "k")))},
                 .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "o", "t"}, "semi_3t");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {gol, agg},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("o", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("t", "k")))}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    const Memo& out = search.GetMemo();

    bool saw_reordered_ot = false;
    for (const LogicalExpression& pe : out.Get(semi).expressions) {
      if (pe.operation != LogicalOperator::kProjection ||
          pe.children.size() != 1) {
        continue;
      }
      for (const LogicalExpression& je : out.Get(pe.children[0]).expressions) {
        if (je.operation == LogicalOperator::kJoin && je.join_type == 0 &&
            je.children.size() == 2) {
          const auto& lr = out.Get(je.children[0]).relations;
          const auto& rr = out.Get(je.children[1]).relations;
          const std::vector<std::string> ot{"o", "t"};
          if (lr == ot || rr == ot) {
            saw_reordered_ot = true;
          }
        }
      }
    }
    EXPECT_TRUE(saw_reordered_ot);
  }

  // 8. End-to-end SQL check for IN (SELECT k FROM t GROUP BY k).
  if (GoogleSqlFrontend::Available()) {
    auto db_or = Database::Create("semi_ck_e2e_" + RandomString());
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus().GetMessage();
    auto db = db_or.MoveValue();
    SqlEngine engine(*db);
    auto run_sql = [&](TransactionContext& ctx, const std::string& sql) {
      auto prep = engine.Prepare(ctx, sql);
      if (!prep.HasValue() && engine.LastError().empty()) {
        prep = engine.Prepare(ctx, sql);
      }
      EXPECT_TRUE(prep.HasValue()) << sql << ": " << engine.LastError();
      std::vector<Row> rows;
      if (!prep.HasValue()) {
        return rows;
      }
      Row row;
      while (prep.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
        row = Row();
      }
      EXPECT_EQ(prep.Value()->GetStatus(), Status::kSuccess) << sql;
      return rows;
    };
    {
      TransactionContext setup = db->BeginContext();
      (void)run_sql(setup, "CREATE TABLE sc_o (x INT64)");
      (void)run_sql(setup, "CREATE TABLE sc_t (k INT64, v INT64)");
      (void)run_sql(setup, "INSERT INTO sc_o VALUES (1), (1), (2), (NULL)");
      (void)run_sql(setup,
                    "INSERT INTO sc_t VALUES (1, 10), (1, 20), (3, 30), "
                    "(NULL, 40), (NULL, 50)");
      ASSERT_SUCCESS(setup.txn_.PreCommit());
    }
    {
      TransactionContext tx = db->BeginContext();
      const std::string sql =
          "SELECT o.x FROM sc_o o "
          "WHERE o.x IN (SELECT t.k FROM sc_t t GROUP BY t.k) ORDER BY o.x";
      const std::vector<Row> rows = run_sql(tx, sql);
      ASSERT_EQ(rows.size(), 2U);
      EXPECT_EQ(rows[0][0], Value(int64_t{1}));
      EXPECT_EQ(rows[1][0], Value(int64_t{1}));

      const std::vector<Row> cnt_rows =
          run_sql(tx,
                  "SELECT o.x FROM sc_o o "
                  "WHERE o.x IN (SELECT COUNT(*) FROM sc_t t GROUP BY t.k) "
                  "ORDER BY o.x");
      ASSERT_EQ(cnt_rows.size(), 3U);
      EXPECT_EQ(cnt_rows[0][0], Value(int64_t{1}));
      EXPECT_EQ(cnt_rows[1][0], Value(int64_t{1}));
      EXPECT_EQ(cnt_rows[2][0], Value(int64_t{2}));
      ASSERT_SUCCESS(tx.Abort());
    }
    db->DeleteAll();
  }
}

TEST(CascadesTest, SymmetricThreeTableHyperedgeEnumeratesAllCutsOnce) {
  const auto col = [](const char* rel, const char* name) {
    return ColumnValueExp(ColumnName(rel, name));
  };
  const auto eq_cols = [&](const char* r1, const char* c1, const char* r2,
                           const char* c2) {
    return BinaryExpressionExp(col(r1, c1), BinaryOperation::kEquals,
                               col(r2, c2));
  };
  const Expression three_rel_pred = BinaryExpressionExp(
      BinaryExpressionExp(col("a", "v"), BinaryOperation::kAdd, col("b", "v")),
      BinaryOperation::kEquals, col("c", "v"));

  // Each single binary edge enables exactly one split of {a, b, c}; with a
  // symmetric hyperedge, every one of {0}|{1,2}, {1}|{0,2}, {2}|{0,1} connects
  // and applies the 3-table predicate selectivity exactly once.
  const struct SplitCase {
    const char* name;
    const char* r1;
    const char* r2;
    uint64_t expected_singleton_mask;
  } cases[] = {
      {"b_c_edge_enables_a_vs_bc", "b", "c", uint64_t{1} << 0},
      {"a_c_edge_enables_b_vs_ac", "a", "c", uint64_t{1} << 1},
      {"a_b_edge_enables_c_vs_ab", "a", "b", uint64_t{1} << 2},
  };
  for (const SplitCase& sc : cases) {
    SCOPED_TRACE(sc.name);
    Memo m;
    m.SetTableSchemas({
        {"a", Schema("a", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
        {"b", Schema("b", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
        {"c", Schema("c", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
    });
    m.SetRelationRows({{"a", 100.0}, {"b", 100.0}, {"c", 100.0}});
    ASSERT_TRUE(m.TryBuild({"a", "b", "c"},
                           {{eq_cols(sc.r1, "k", sc.r2, "k"), {sc.r1, sc.r2}},
                            {three_rel_pred, {"a", "b", "c"}}})
                    .HasValue());

    const auto hg = m.BuildRelHyperGraph({"a", "b", "c"});
    ASSERT_EQ(hg.edges.size(), 2U);
    EXPECT_FALSE(hg.edges[0].symmetric);
    EXPECT_TRUE(hg.edges[1].symmetric);

    size_t root_hyper_matches = 0;
    double root_sel = -1.0;
    join_order::DpHypOptions opts;
    opts.cardinality_fn = [&](const join_order::JoinCardinalityInput& in) {
      const uint64_t lm = join_order::detail::RelBitSetToMask64(in.lhs_rels);
      const uint64_t rm = join_order::detail::RelBitSetToMask64(in.rhs_rels);
      const size_t hyper_hits = static_cast<size_t>(
          std::count(in.edge_indices.begin(), in.edge_indices.end(), 1U));
      if ((lm | rm) == 0b111U) {
        EXPECT_EQ(hyper_hits, 1U);
        root_hyper_matches += hyper_hits;
        root_sel = in.combined_selectivity;
      } else {
        EXPECT_EQ(hyper_hits, 0U);
      }
      return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
    };
    join_order::RelDpHypSolver solver(hg, std::move(opts));
    const auto res = solver.Solve();
    ASSERT_NE(res.root, nullptr);
    ASSERT_NE(res.root->left, nullptr);
    ASSERT_NE(res.root->right, nullptr);
    const uint64_t lm =
        join_order::detail::RelBitSetToMask64(res.root->left->rels);
    const uint64_t rm =
        join_order::detail::RelBitSetToMask64(res.root->right->rels);
    EXPECT_TRUE(lm == sc.expected_singleton_mask ||
                rm == sc.expected_singleton_mask);
    EXPECT_EQ(root_hyper_matches, 2U);  // both orientations of the root cut
    EXPECT_NEAR(root_sel, hg.edges[1].selectivity, 1e-12);
  }

  // Triangle graph + 3-table predicate: all 3 root cuts ({0}|{1,2}, {1}|{0,2},
  // {2}|{0,1}) are enumerated and each matches the hyperedge exactly once.
  {
    Memo m;
    m.SetTableSchemas({
        {"a", Schema("a", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
        {"b", Schema("b", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
        {"c", Schema("c", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)})},
    });
    m.SetRelationRows({{"a", 100.0}, {"b", 100.0}, {"c", 100.0}});
    ASSERT_TRUE(
        m.TryBuild({"a", "b", "c"}, {{eq_cols("a", "k", "b", "k"), {"a", "b"}},
                                     {eq_cols("b", "k", "c", "k"), {"b", "c"}},
                                     {eq_cols("a", "k", "c", "k"), {"a", "c"}},
                                     {three_rel_pred, {"a", "b", "c"}}})
            .HasValue());

    const auto hg = m.BuildRelHyperGraph({"a", "b", "c"});
    ASSERT_EQ(hg.edges.size(), 4U);
    EXPECT_TRUE(hg.edges[3].symmetric);

    std::set<uint64_t> seen_singletons;
    join_order::DpHypOptions opts;
    opts.cardinality_fn = [&](const join_order::JoinCardinalityInput& in) {
      const uint64_t lm = join_order::detail::RelBitSetToMask64(in.lhs_rels);
      const uint64_t rm = join_order::detail::RelBitSetToMask64(in.rhs_rels);
      const size_t hyper_hits = static_cast<size_t>(
          std::count(in.edge_indices.begin(), in.edge_indices.end(), 3U));
      if ((lm | rm) == 0b111U) {
        EXPECT_EQ(hyper_hits, 1U);
        if (std::popcount(lm) == 1) {
          seen_singletons.insert(lm);
        } else if (std::popcount(rm) == 1) {
          seen_singletons.insert(rm);
        }
      } else {
        EXPECT_EQ(hyper_hits, 0U);
      }
      return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
    };
    join_order::RelDpHypSolver solver(hg, std::move(opts));
    const auto res = solver.Solve();
    ASSERT_NE(res.root, nullptr);
    EXPECT_EQ(seen_singletons, (std::set<uint64_t>{1U, 2U, 4U}));
  }

  // 10-table inner predicate stays a single symmetric hyperedge (no 2^(k-1)
  // edge explosion).
  {
    std::vector<std::string> rels;
    std::unordered_map<std::string, Schema> schemas;
    std::unordered_map<std::string, double> rows;
    Expression sum;
    for (int i = 0; i < 10; ++i) {
      const std::string r = "t" + std::to_string(i);
      rels.push_back(r);
      schemas.emplace(r, Schema(r, {Column("v", ValueType::kInt64)}));
      rows.emplace(r, 10.0);
      const Expression c = ColumnValueExp(ColumnName(r, "v"));
      sum = sum ? BinaryExpressionExp(sum, BinaryOperation::kAdd, c) : c;
    }
    const Expression pred = BinaryExpressionExp(sum, BinaryOperation::kEquals,
                                                ConstantValueExp(Value(0)));
    Memo m;
    m.SetTableSchemas(std::move(schemas));
    m.SetRelationRows(std::move(rows));
    ASSERT_TRUE(m.TryBuild(rels, {{pred, rels}}).HasValue());

    const auto hg = m.BuildRelHyperGraph(rels);
    ASSERT_EQ(hg.edges.size(), 1U);
    EXPECT_TRUE(hg.edges[0].symmetric);
  }

  // Fail closed when symmetric is set on a non-inner edge: fixed left/right
  // endpoints must still be honored.
  {
    join_order::RelHyperGraph g;
    g.num_relations = 3;
    g.base_rows = {10.0, 10.0, 10.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    join_order::RelHyperEdge non_inner;
    non_inner.left = plan_ir::RelBitSet::Single(0);
    non_inner.right.Set(1);
    non_inner.right.Set(2);
    non_inner.kind = JoinKind::kLeftOuter;
    non_inner.symmetric = true;
    non_inner.selectivity = 0.2;
    g.edges.push_back(std::move(non_inner));

    join_order::RelDpHypSolver solver(g);
    EXPECT_EQ(solver.Solve().root, nullptr);
  }

  // Disconnected component copy must preserve `residual` so a manual
  // {symmetric=true, residual=true} edge stays non-symmetric.
  {
    join_order::RelHyperGraph g;
    g.num_relations = 4;  // relation 3 is isolated to trigger component copy
    g.base_rows = {10.0, 10.0, 10.0, 10.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(1),
        .right = plan_ir::RelBitSet::Single(2),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    join_order::RelHyperEdge manual;
    manual.left = plan_ir::RelBitSet::Single(0);
    manual.right.Set(1);
    manual.right.Set(2);
    manual.kind = JoinKind::kInner;
    manual.residual = true;
    manual.symmetric = true;
    manual.selectivity = 0.2;
    g.edges.push_back(std::move(manual));

    size_t root_hits = 0;
    join_order::DpHypOptions opts;
    opts.cardinality_fn = [&](const join_order::JoinCardinalityInput& in) {
      const uint64_t lm = join_order::detail::RelBitSetToMask64(in.lhs_rels);
      const uint64_t rm = join_order::detail::RelBitSetToMask64(in.rhs_rels);
      const size_t hits = static_cast<size_t>(
          std::count(in.edge_indices.begin(), in.edge_indices.end(), 2U));
      if ((lm | rm) == 0b111U) {
        if (lm == 0b001U || rm == 0b001U) {
          EXPECT_EQ(hits, 1U);
          root_hits += hits;
        } else {
          EXPECT_EQ(hits, 0U);
        }
      }
      return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
    };
    join_order::RelDpHypSolver solver(g, std::move(opts));
    const auto res = solver.Solve();
    ASSERT_NE(res.root, nullptr);
    EXPECT_EQ(root_hits, 2U);
  }
}

TEST(CascadesTest, DpHypDisconnectedComponentPreservesSesGuard) {
  auto make_graph = [](plan_ir::RelBitSet ses) {
    join_order::RelHyperGraph g;
    g.num_relations = 4;  // relation 3 is isolated to force component copy
    g.base_rows = {100.0, 100.0, 100.0, 10.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.001,
    });
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(1),
        .right = plan_ir::RelBitSet::Single(2),
        .kind = JoinKind::kInner,
        .selectivity = 1.0,
    });
    join_order::RelHyperEdge guarded;
    guarded.left = plan_ir::RelBitSet::Single(0);
    guarded.right.Set(1);
    guarded.right.Set(2);
    guarded.kind = JoinKind::kInner;
    guarded.selectivity = 0.5;
    guarded.ses = std::move(ses);
    guarded.residual = false;
    g.edges.push_back(std::move(guarded));
    return g;
  };

  // In-range `ses = {0, 1}` strictly inside TES = {0} U {1, 2}: joining {0}
  // and {1} first unites `ses` without covering `right = {1, 2}` and must be
  // rejected even with an isolated fourth relation.
  {
    plan_ir::RelBitSet ses;
    ses.Set(0);
    ses.Set(1);
    const auto g = make_graph(std::move(ses));

    bool saw_01_pair = false;
    join_order::DpHypOptions opts;
    opts.emit_pair_fn =
        [&](const std::shared_ptr<join_order::RelDpJoinNode>& n) {
          if (n != nullptr && n->rels.PopCount() == 2 && n->rels.Test(0) &&
              n->rels.Test(1)) {
            saw_01_pair = true;
          }
        };
    join_order::RelDpHypSolver solver(g, std::move(opts));
    const auto res = solver.Solve();

    ASSERT_NE(res.root, nullptr);
    EXPECT_FALSE(saw_01_pair);

    // The same guard must also hold on the disconnected fallback path.
    join_order::DpHypOptions fb_opts;
    fb_opts.max_pairs = 0;
    join_order::RelDpHypSolver fb_solver(g, std::move(fb_opts));
    const auto fb_res = fb_solver.Solve();

    ASSERT_NE(fb_res.root, nullptr);
    EXPECT_TRUE(fb_res.truncated);
    auto has_01_subtree = [](auto& self,
                             const join_order::RelDpJoinNode* n) -> bool {
      if (n == nullptr) return false;
      if (n->rels.PopCount() == 2 && n->rels.Test(0) && n->rels.Test(1)) {
        return true;
      }
      return self(self, n->left.get()) || self(self, n->right.get());
    };
    EXPECT_FALSE(has_01_subtree(has_01_subtree, fb_res.root.get()));
  }

  // Out-of-range `ses` bit (>= num_relations) stays ignored (matching
  // single-component PrepareFastEdges) rather than truncating to {0, 1}.
  {
    plan_ir::RelBitSet ses;
    ses.Set(0);
    ses.Set(1);
    ses.Set(4);
    const auto g = make_graph(std::move(ses));

    bool saw_01_pair = false;
    join_order::DpHypOptions opts;
    opts.emit_pair_fn =
        [&](const std::shared_ptr<join_order::RelDpJoinNode>& n) {
          if (n != nullptr && n->rels.PopCount() == 2 && n->rels.Test(0) &&
              n->rels.Test(1)) {
            saw_01_pair = true;
          }
        };
    join_order::RelDpHypSolver solver(g, std::move(opts));
    const auto res = solver.Solve();

    ASSERT_NE(res.root, nullptr);
    EXPECT_TRUE(saw_01_pair);
  }

  // Cross-component `ses` bit (relation 3) unites component 0 with 3 instead
  // of remapping relation 3 to an unrelated local index.
  {
    plan_ir::RelBitSet ses;
    ses.Set(0);
    ses.Set(3);
    const auto g = make_graph(std::move(ses));

    bool saw_03_pair = false;
    join_order::DpHypOptions opts;
    opts.emit_pair_fn =
        [&](const std::shared_ptr<join_order::RelDpJoinNode>& n) {
          if (n != nullptr && n->rels.PopCount() == 2 && n->rels.Test(0) &&
              n->rels.Test(3)) {
            saw_03_pair = true;
          }
        };
    join_order::RelDpHypSolver solver(g, std::move(opts));
    const auto res = solver.Solve();

    ASSERT_NE(res.root, nullptr);
    EXPECT_FALSE(saw_03_pair);
  }
}

TEST(CascadesTest, CdcGooHonorsSymmetricHyperedges) {
  // 1. {0,1,2} with binary {0,1} + symmetric {0,1,2}: must not return nullptr
  //    and must apply the 3-table selectivity.
  {
    join_order::RelHyperGraph g;
    g.num_relations = 3;
    g.base_rows = {10.0, 10.0, 10.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    join_order::RelHyperEdge sym;
    sym.left = plan_ir::RelBitSet::Single(0);
    sym.right.Set(1);
    sym.right.Set(2);
    sym.kind = JoinKind::kInner;
    sym.symmetric = true;
    sym.selectivity = 0.1;
    g.edges.push_back(std::move(sym));

    join_order::RelDpHypSolver solver(g);
    join_order::JoinOrderStage stage = join_order::JoinOrderStage::kExactDphyp;
    const auto root = solver.SolveFallback(&stage);

    ASSERT_NE(root, nullptr);
    EXPECT_EQ(stage, join_order::JoinOrderStage::kCdcGoo);
    EXPECT_NEAR(root->rows, 50.0, 1e-6);
  }

  // 2. Symmetric hyperedge selectivity must influence GOO merge choice even
  //    when its arbitrary {left, right} split straddles the first merged tree.
  {
    join_order::RelHyperGraph g;
    g.num_relations = 4;
    g.base_rows = {100.0, 100.0, 100.0, 100.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.1,
    });
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(2),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(3),
        .kind = JoinKind::kInner,
        .selectivity = 0.3,
    });
    // Arbitrary split left={1}, right={0,2}: after {0,1} merges, right={0,2}
    // spans two trees, so only symmetric span matching fires on ({0,1}, {2}).
    join_order::RelHyperEdge sym;
    sym.left = plan_ir::RelBitSet::Single(1);
    sym.right.Set(0);
    sym.right.Set(2);
    sym.kind = JoinKind::kInner;
    sym.symmetric = true;
    sym.selectivity = 0.01;
    g.edges.push_back(std::move(sym));

    join_order::RelDpHypSolver solver(g);
    join_order::JoinOrderStage stage = join_order::JoinOrderStage::kExactDphyp;
    const auto root = solver.SolveFallback(&stage);

    ASSERT_NE(root, nullptr);
    EXPECT_EQ(stage, join_order::JoinOrderStage::kCdcGoo);
    const bool merged_012_before_3 =
        (root->left && root->left->rels.PopCount() == 3 &&
         root->left->rels.Test(0) && root->left->rels.Test(1) &&
         root->left->rels.Test(2)) ||
        (root->right && root->right->rels.PopCount() == 3 &&
         root->right->rels.Test(0) && root->right->rels.Test(1) &&
         root->right->rels.Test(2));
    EXPECT_TRUE(merged_012_before_3);
  }

  // 3. Fail closed when symmetric is set on a non-inner edge.
  {
    join_order::RelHyperGraph g;
    g.num_relations = 3;
    g.base_rows = {10.0, 10.0, 10.0};
    g.edges.push_back(join_order::RelHyperEdge{
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .kind = JoinKind::kInner,
        .selectivity = 0.5,
    });
    join_order::RelHyperEdge non_inner;
    non_inner.left = plan_ir::RelBitSet::Single(0);
    non_inner.right.Set(1);
    non_inner.right.Set(2);
    non_inner.kind = JoinKind::kLeftOuter;
    non_inner.symmetric = true;
    non_inner.selectivity = 0.2;
    g.edges.push_back(std::move(non_inner));

    join_order::RelDpHypSolver solver(g);
    EXPECT_EQ(solver.SolveFallback(), nullptr);
  }

  // 4. N > 64 routes Solve() -> SolveFallback() -> SolveCdcGoo().
  {
    join_order::RelHyperGraph g;
    g.num_relations = 65;
    g.base_rows.assign(65, 10.0);
    for (size_t i = 0; i + 1 < 65; ++i) {
      g.edges.push_back(join_order::RelHyperEdge{
          .left = plan_ir::RelBitSet::Single(i),
          .right = plan_ir::RelBitSet::Single(i + 1),
          .kind = JoinKind::kInner,
          .selectivity = 0.5,
      });
    }
    join_order::RelHyperEdge sym;
    sym.left = plan_ir::RelBitSet::Single(0);
    sym.right.Set(1);
    sym.right.Set(2);
    sym.kind = JoinKind::kInner;
    sym.symmetric = true;
    sym.selectivity = 0.1;
    g.edges.push_back(std::move(sym));

    join_order::RelDpHypSolver solver(g);
    const auto res = solver.Solve();

    ASSERT_NE(res.root, nullptr);
    EXPECT_TRUE(res.truncated);
    EXPECT_EQ(res.stage, join_order::JoinOrderStage::kCdcGoo);
  }
}

}  // namespace tinylamb::cascades
