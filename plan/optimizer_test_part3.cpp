/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <limits>

#include "executor/pipeline_lowering.hpp"
#include "expression/collation.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/limit_plan.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/optimizer_test.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/lstable_bridge.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"

namespace tinylamb {

TEST_F(OptimizerTest, BandJoinSurvivesJoinCommutativity) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, left_tbl,
      rs_->CreateTable(setup,
                       Schema("BandLeft", {Column("a", ValueType::kInt64)})));
  for (const auto& row : {Row({Value(10)}), Row({Value(2)}), Row({Value(4)})}) {
    ASSERT_SUCCESS(left_tbl.Insert(setup.txn_, row).GetStatus());
  }
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_tbl,
      rs_->CreateTable(setup,
                       Schema("BandRight", {Column("k", ValueType::kInt64)})));
  for (const auto& row : {Row({Value(1)}), Row({Value(3)}), Row({Value(5)})}) {
    ASSERT_SUCCESS(right_tbl.Insert(setup.txn_, row).GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());
  TransactionContext stat_ctx = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->RefreshStatistics(stat_ctx, "BandLeft"));
  ASSERT_SUCCESS(rs_->RefreshStatistics(stat_ctx, "BandRight"));
  ASSERT_SUCCESS(stat_ctx.PreCommit());

  TransactionContext context = rs_->BeginContext();
  const auto left = context.GetTable("BandLeft");
  const auto right = context.GetTable("BandRight");
  const auto left_stats = context.GetStats("BandLeft");
  const auto right_stats = context.GetStats("BandRight");
  ASSERT_TRUE(left.HasValue());
  ASSERT_TRUE(right.HasValue());
  ASSERT_TRUE(left_stats.HasValue());
  ASSERT_TRUE(right_stats.HasValue());

  cascades::RuleContext rule_context;
  rule_context.transaction = &context;
  rule_context.tables = {{"BandLeft", left.Value()},
                         {"BandRight", right.Value()}};
  rule_context.statistics = {{"BandLeft", left_stats.Value()},
                             {"BandRight", right_stats.Value()}};
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "band_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);

  // The nested-loop mirror: every (a, k) pair with a <= k.
  std::vector<std::pair<int64_t, int64_t>> expected;
  expected.reserve(9);
  for (const int64_t a : {10, 2, 4}) {
    for (const int64_t k : {1, 3, 5}) {
      if (a <= k) {
        expected.emplace_back(a, k);
      }
    }
  }
  std::ranges::sort(expected);

  // FullScanPlan owns a snapshot copy of its statistics, so the stats passed
  // here need not outlive the plans (no local copy is required).
  Plan left_plan =
      std::make_shared<FullScanPlan>(*left.Value(), *left_stats.Value());
  Plan right_plan =
      std::make_shared<FullScanPlan>(*right.Value(), *right_stats.Value());
  const Expression written =
      BinaryExpressionExp(ColumnValueExp(ColumnName("BandLeft", "a")),
                          BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("BandRight", "k")));

  // Both orientations are exercised, each with a fresh memo so the child order
  // in the bindings is exactly the one under test.
  for (const bool swapped : {false, true}) {
    SCOPED_TRACE(swapped ? "children (right, left)" : "children (left, right)");
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({"BandLeft", "BandRight"});
    cascades::LogicalExpression logical = memo.Get(root).expressions.front();
    logical.predicate = written;
    std::vector<cascades::BestPlan> children;
    children.reserve(2);
    if (swapped) {
      children.push_back(
          cascades::BestPlan{.plan = right_plan, .estimated_rows = 3.0});
      children.push_back(
          cascades::BestPlan{.plan = left_plan, .estimated_rows = 3.0});
    } else {
      children.push_back(
          cascades::BestPlan{.plan = left_plan, .estimated_rows = 3.0});
      children.push_back(
          cascades::BestPlan{.plan = right_plan, .estimated_rows = 3.0});
    }
    const std::vector<cascades::PlanAlternative> alternatives =
        rule->Apply(memo, logical.children[1], logical, children,
                    cascades::PhysicalProperties{}, rule_context);
    ASSERT_EQ(alternatives.size(), 1U);
    const auto band =
        std::dynamic_pointer_cast<BandJoinPlan>(alternatives.front().plan);
    ASSERT_NE(band, nullptr);
    // Each side is ordered by its OWN key, and the comparison reads in the
    // child order the plan actually has.
    if (swapped) {
      EXPECT_EQ(band->LeftKeys().front(), ColumnName("BandRight", "k"));
      EXPECT_EQ(band->RightKeys().front(), ColumnName("BandLeft", "a"));
      EXPECT_EQ(band->Comparison(), BinaryOperation::kGreaterThanEquals);
    } else {
      EXPECT_EQ(band->LeftKeys().front(), ColumnName("BandLeft", "a"));
      EXPECT_EQ(band->RightKeys().front(), ColumnName("BandRight", "k"));
      EXPECT_EQ(band->Comparison(), BinaryOperation::kLessThanEquals);
    }
    // The plan is ordered by each child's own key.
    EXPECT_TRUE(band->Left()->IsOrderedBy(
        {ColumnValueExp(band->LeftKeys().front())}, {true}));
    EXPECT_TRUE(band->Right()->IsOrderedBy(
        {ColumnValueExp(band->RightKeys().front())}, {true}));

    Executor executor = alternatives.front().plan->EmitExecutor(context);
    std::vector<std::pair<int64_t, int64_t>> got;
    Row row;
    while (executor->Next(&row, nullptr)) {
      const int64_t first = row[0].value.int_value;
      const int64_t second = row[1].value.int_value;
      // The join emits (left, right); normalize to (a, k) either way.
      got.emplace_back(swapped ? second : first, swapped ? first : second);
    }
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
    std::ranges::sort(got);
    EXPECT_EQ(got, expected);
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, AliasedOrderByLimitFoldsTopK) {
  // Phase 8 follow-up: the relation rename translates ordering requests back
  // to physical names. An ordered IndexOnlyScan already delivers rows in the
  // requested order, so no Sort (and no Top-N heap) is needed above the scan;
  // LIMIT applies straight to the ordered stream.
  QueryData query{
      {"a"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("a", "c1")),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(80))),
      {NamedExpression("ac1", ColumnValueExp(ColumnName("a", "c1")))}};
  query.aliases_ = {{"a", "Sc1"}};
  query.order_expressions_ = {ColumnValueExp(ColumnName("a", "c1"))};
  query.order_ascending_ = {true};
  query.limit_count_ = 5;
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("Rename"), std::string::npos) << dump.str();
  EXPECT_EQ(plan->IsOrderedBy(query.order_expressions_, query.order_ascending_),
            true)
      << dump.str();
  EXPECT_EQ(
      plan->EnforcesLimit(query.limit_count_.value_or(0), query.limit_offset_),
      true)
      << dump.str();

  Executor executor = plan->EmitExecutor(context);
  Row row;
  std::vector<int64_t> keys;
  while (executor->Next(&row, nullptr)) {
    keys.push_back(row[0].value.int_value);
  }
  EXPECT_EQ(keys, (std::vector<int64_t>{80, 81, 82, 83, 84}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, GeneralCascadesPathUsesLogicalTopN) {
  // Unindexed ORDER BY column (`Sc2.d2`) cannot be satisfied by an index scan,
  // so the general Cascades path emits a blocking TopN operator.
  {
    QueryData query{
        {"Sc1", "Sc2"},
        BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("Sc2", "d1"))),
        {NamedExpression("key", ColumnValueExp(ColumnName("Sc1", "c1"))),
         NamedExpression("name", ColumnValueExp(ColumnName("Sc2", "d3")))}};
    query.order_expressions_ = {ColumnValueExp(ColumnName("Sc2", "d2"))};
    query.order_ascending_ = {false};
    query.limit_count_ = 2;
    query.limit_offset_ = 1;
    TransactionContext context = rs_->BeginContext();
    ASSERT_SUCCESS(query.Rewrite(context));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("TopN"), std::string::npos) << dump.str();

    Executor executor = plan->EmitExecutor(context);
    Row row;
    std::vector<int64_t> keys;
    while (executor->Next(&row, nullptr)) {
      keys.push_back(row[0].value.int_value);
    }
    EXPECT_EQ(keys, (std::vector<int64_t>{98, 97}));
    ASSERT_SUCCESS(context.PreCommit());
  }

  // Indexed ORDER BY column (`Sc1.c1 DESC`) is preserved through the streaming
  // Index Join over reverse `Sc1PK`, so Cascades elides TopN into Limit.
  {
    QueryData query{
        {"Sc1", "Sc2"},
        BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("Sc2", "d1"))),
        {NamedExpression("key", ColumnValueExp(ColumnName("Sc1", "c1"))),
         NamedExpression("name", ColumnValueExp(ColumnName("Sc2", "d3")))}};
    query.order_expressions_ = {ColumnValueExp(ColumnName("Sc1", "c1"))};
    query.order_ascending_ = {false};
    query.limit_count_ = 2;
    query.limit_offset_ = 1;
    TransactionContext context = rs_->BeginContext();
    ASSERT_SUCCESS(query.Rewrite(context));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("Limit"), std::string::npos) << dump.str();

    Executor executor = plan->EmitExecutor(context);
    Row row;
    std::vector<int64_t> keys;
    while (executor->Next(&row, nullptr)) {
      keys.push_back(row[0].value.int_value);
    }
    EXPECT_EQ(keys, (std::vector<int64_t>{98, 97}));
    ASSERT_SUCCESS(context.PreCommit());
  }
}

TEST_F(OptimizerTest, CommonEqualityInEveryOrBranchBecomesJoinKey) {
  const Expression left_key = ColumnValueExp(ColumnName("Sc1", "c1"));
  const Expression right_key = ColumnValueExp(ColumnName("Sc2", "d1"));
  const auto conjunction = [](Expression left, Expression right) {
    return BinaryExpressionExp(std::move(left), BinaryOperation::kAnd,
                               std::move(right));
  };
  QueryData query{
      {"Sc1", "Sc2"},
      BinaryExpressionExp(
          conjunction(
              BinaryExpressionExp(
                  left_key, BinaryOperation::kEquals,
                  right_key),  // NOLINT(readability-suspicious-call-argument)
              BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                                  BinaryOperation::kLessThan,
                                  ConstantValueExp(Value(10)))),
          BinaryOperation::kOr,
          conjunction(
              // NOLINTNEXTLINE(readability-suspicious-call-argument)
              BinaryExpressionExp(right_key, BinaryOperation::kEquals,
                                  left_key),
              BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(90))))),
      {NamedExpression("key", ColumnValueExp(ColumnName("Sc1", "c1")))}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  OptimizerOptions options = OptimizerOptions::Default();
  options.expression_rules.Remove("factor_or_common_and");
  options.expression_rules.Remove("distribute_or_over_and_budgeted");
  options.disabled_implementation_rules = {"merge_join", "index_join",
                                           "nested_loop_join"};
  ASSIGN_OR_ASSERT_FAIL(Plan, plan,
                        Optimizer::Optimize(query, context, options));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("Hash Join"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("Cross Join"), std::string::npos) << dump.str();

  Executor executor = plan->EmitExecutor(context);
  size_t rows = 0;
  Row row;
  while (executor->Next(&row, nullptr)) {
    ++rows;
  }
  EXPECT_EQ(rows, 20U);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, EqualityMissingFromOneOrBranchDoesNotBecomeJoinKey) {
  const Expression key = ColumnValueExp(ColumnName("Sc1", "c1"));
  QueryData query{
      {"Sc1", "Sc2"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(90))),
          BinaryOperation::kOr,
          BinaryExpressionExp(
              BinaryExpressionExp(key, BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("Sc2", "d1"))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                                  BinaryOperation::kLessThan,
                                  ConstantValueExp(Value(10))))),
      {NamedExpression("key", ColumnValueExp(ColumnName("Sc1", "c1")))}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  OptimizerOptions options = OptimizerOptions::Default();
  options.expression_rules.Remove("factor_or_common_and");
  options.expression_rules.Remove("distribute_or_over_and_budgeted");
  options.disabled_implementation_rules = {"merge_join", "index_join"};
  ASSIGN_OR_ASSERT_FAIL(Plan, plan,
                        Optimizer::Optimize(query, context, options));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_EQ(dump.str().find("Hash Join"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("Cross Join"), std::string::npos) << dump.str();

  Executor executor = plan->EmitExecutor(context);
  ASSERT_NE(executor, nullptr);
  std::ostringstream physical;
  executor->Dump(physical, 0);
  EXPECT_FALSE(physical.str().empty());
  size_t rows = 0;
  Row row;
  while (executor->Next(&row, nullptr)) {
    ++rows;
  }
  EXPECT_EQ(rows, 2010U);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, InListDrivesPointUnionIndexAccess) {
  // Phase 8 follow-up: a constant IN list on the leading index key becomes
  // one point range per distinct value instead of a full scan.
  QueryData query{
      {"a"},
      InExpressionExp(ColumnValueExp(ColumnName("a", "c1")),
                      {ConstantValueExp(Value(2)), ConstantValueExp(Value(97)),
                       ConstantValueExp(Value(99))}),
      {NamedExpression("ac3", ColumnValueExp(ColumnName("a", "c3")))}};
  query.aliases_ = {{"a", "Sc1"}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("x3 points"), std::string::npos) << dump.str();

  Executor executor = plan->EmitExecutor(context);
  std::ostringstream physical_dump;
  executor->Dump(physical_dump, 0);
  EXPECT_NE(physical_dump.str().find("x3 points"), std::string::npos)
      << physical_dump.str();
  Row row;
  std::vector<double> sums;
  while (executor->Next(&row, nullptr)) {
    sums.push_back(row[0].value.double_value);
  }
  std::sort(sums.begin(), sums.end());
  const std::vector<double> expected{11.9, 106.9, 108.9};
  ASSERT_EQ(sums.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_DOUBLE_EQ(sums[i], expected[i]);
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, DisjointRangesUseBitmapOrWithResidualRecheck) {
  // Project non-covering `c2` alongside `c1` so BitmapOr + BitmapHeapScan
  // genuinely beats UnionAll(IndexOnlyScan) over the covering PK index.
  QueryData query{
      {"Sc1"},
      BinaryExpressionExp(
          BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp("c1"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(1))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp("c1"),
                                  BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(Value(2)))),
          BinaryOperation::kOr,
          BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp("c1"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(95))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp("c1"),
                                  BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(Value(99))))),
      {NamedExpression("key", ColumnValueExp("c1")),
       NamedExpression("val", ColumnValueExp("c2"))}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream logical;
  plan->Dump(logical, 0);
  EXPECT_NE(logical.str().find("BitmapOr"), std::string::npos) << logical.str();
  Executor executor = plan->EmitExecutor(context);
  std::ostringstream physical;
  executor->Dump(physical, 0);
  EXPECT_NE(physical.str().find("BitmapHeapScan"), std::string::npos)
      << physical.str();
  Row row;
  std::vector<int64_t> keys;
  while (executor->Next(&row, nullptr)) {
    keys.push_back(row[0].value.int_value);
  }
  std::ranges::sort(keys);
  EXPECT_EQ(keys, (std::vector<int64_t>{1, 2, 95, 96, 97, 98, 99}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, IndependentIndexPredicatesUseBitmapAnd) {
  // Dedicated table with two non-covering selective indexes so BitmapAnd
  // genuinely beats both a single IndexScan (100 heap fetches) and FullScan
  // (2000 rows), unlike Sc2 whose NameIdx covers (d1, d3) via INCLUDE.
  const std::string kTable = "BitmapAndChoice";
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(writer,
                         Schema(kTable, {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kInt64),
                                         Column("pad", ValueType::kVarChar)})));
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_,
                     Row({Value(i % 20), Value((i / 20) % 20),
                          Value(std::string("p-") + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, kTable, IndexSchema("bm_a", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, kTable, IndexSchema("bm_b", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stx, kTable));
    ASSERT_SUCCESS(stx.PreCommit());
  }

  QueryData query{
      {kTable},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{0}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{0})))),
      {NamedExpression("a", ColumnValueExp("a")),
       NamedExpression("b", ColumnValueExp("b")),
       NamedExpression("pad", ColumnValueExp("pad"))}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream logical;
  plan->Dump(logical, 0);
  EXPECT_NE(logical.str().find("BitmapAnd"), std::string::npos)
      << logical.str();
  EXPECT_GT(plan->AccessRowCount(), 0U);
  EXPECT_GT(plan->EmitRowCount(), 1U);
  Executor executor = plan->EmitExecutor(context);
  Row row;
  size_t rows = 0;
  while (executor->Next(&row, nullptr)) {
    EXPECT_EQ(row[0].value.int_value, 0);
    EXPECT_EQ(row[1].value.int_value, 0);
    ++rows;
  }
  EXPECT_EQ(rows, 5U);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, EqualityPrefixAndInListDriveCompositePointUnion) {
  // A predicate such as (warehouse = ?) AND (item IN (...)) must use one
  // composite point range per item instead of scanning every row under the
  // equality prefix.  The dedicated table makes the IN list selective: the
  // prefix a matches 20 rows while each (a, b) point matches exactly one, so
  // the point union is genuinely cheaper than the single equality-prefix
  // range (which a covering index would otherwise win on cost).
  const std::string kTable = "PointUnionChoice";
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(writer,
                         Schema(kTable, {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kInt64),
                                         Column("c", ValueType::kInt64)})));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_, Row({Value(i % 20), Value(i / 20), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, kTable,
        IndexSchema("CompositeIdx", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, kTable));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  QueryData query{
      {kTable},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{5}))),
          BinaryOperation::kAnd,
          InExpressionExp(ColumnValueExp("b"),
                          {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{2}))})),
      {NamedExpression("a"), NamedExpression("b")}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("x2 points"), std::string::npos) << dump.str();

  Executor executor = plan->EmitExecutor(context);
  Row row;
  std::vector<int64_t> keys;
  while (executor->Next(&row, nullptr)) {
    keys.push_back(row[0].value.int_value);
  }
  EXPECT_EQ(keys.size(), 2U);
  EXPECT_TRUE(std::all_of(keys.begin(), keys.end(),
                          [](int64_t key) { return key == 5; }));
  ASSERT_SUCCESS(context.PreCommit());
}

// Arrange: a plain equality query planned with the Access-method hint and
// Phase 9 memo dumping enabled.
TEST_F(OptimizerTest, AccessMethodHintAndMemoDumpDiagnosticsSmoke) {
  QueryData query{
      {"Sc1"},
      BinaryExpressionExp(ColumnValueExp("c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))),
      {NamedExpression("c1"), NamedExpression("c2")}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  OptimizerOptions options = OptimizerOptions::Default();
  options.access_method = cascades::AccessMethod::kPreferIndex;
  options.dump_memo = true;

  // Act + Assert: planning succeeds and returns the matching row.
  const auto plan_or = (Optimizer::Optimize(query, context, options));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  Executor executor = plan->EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(2));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, ParallelScanEmittedForLargeAnalyzedTable) {
  // Arrange: an analyzed table whose row count exceeds the parallel threshold.
  const std::string kTable = "BigParallelScan";
  InsertAnalyzedBigTable(rs_.get(), kTable);
  QueryData query{{kTable},
                  BinaryExpressionExp(ColumnValueExp("key"),
                                      BinaryOperation::kGreaterThanEquals,
                                      ConstantValueExp(Value(0))),
                  {NamedExpression("key"), NamedExpression("payload")}};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();

  // Act + Assert (batch path): the emitted executor is a morsel-driven
  // ParallelScan that streams every row exactly once.
  Executor batch_executor = plan->EmitExecutor(context);
  std::ostringstream physical;
  batch_executor->Dump(physical, 0);
  EXPECT_NE(physical.str().find("ParallelScan"), std::string::npos)
      << physical.str();
  DataChunk chunk;
  size_t rows = 0;
  size_t batches = 0;
  while (batch_executor->NextBatch(&chunk) != 0) {
    rows += chunk.Size();
    ++batches;
  }
  EXPECT_EQ(rows, static_cast<size_t>(kParallelTestRows));
  EXPECT_GT(batches, 1U);

  // Act + Assert (scalar path): Next() observes the same data.
  Executor scalar_executor = plan->EmitExecutor(context);
  int64_t count = 0;
  int64_t key_sum = 0;
  Row row;
  while (scalar_executor->Next(&row, nullptr)) {
    ++count;
    key_sum += row[0].value.int_value;
  }
  EXPECT_EQ(count, kParallelTestRows);
  EXPECT_EQ(key_sum, kParallelTestRows * (kParallelTestRows - 1) / 2);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, IntegerAggregationFoldsLargeParallelScan) {
  // Arrange: aggregation over a child estimated above the parallel threshold.
  const std::string kTable = "BigParallelAgg";
  InsertAnalyzedBigTable(rs_.get(), kTable);
  QueryData query{
      {kTable},
      BinaryExpressionExp(ColumnValueExp("key"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(0))),
      {NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*"))),
       NamedExpression("total",
                       AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("key")))}};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();

  // Integer payloads fold in the parallel scan without a second worker
  // pool. Keep the parallel scan and validate both aggregate results.
  Executor executor = plan->EmitExecutor(context);
  std::ostringstream physical;
  executor->Dump(physical, 0);
  EXPECT_NE(physical.str().find("ParallelScan"), std::string::npos)
      << physical.str();
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(kParallelTestRows));
  EXPECT_EQ(row[1], Value(kParallelTestRows * (kParallelTestRows - 1) / 2));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, ClusteredFullScanDoesNotOutrankASelectiveIndexPath) {
  // The clustered order is a measured property of the heap, not a free access
  // path: a point/range index lookup must still win the cost comparison, and
  // the plan must not borrow the ordering preference an index scan earns.
  const std::string kTable = "ClusteredCost";
  InsertAnalyzedClusteredTable(rs_.get(), kTable, 40);
  QueryData query{
      {kTable},
      BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      {NamedExpression("key"), NamedExpression("payload")}};
  query.order_expressions_ = {ColumnValueExp(ColumnName("ClusteredCost.key"))};
  query.order_ascending_ = {true};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  std::ostringstream dump;
  dump << plan_or.Value();
  EXPECT_NE(dump.str().find("Index"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("FullScan"), std::string::npos) << dump.str();
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, ClusteredFullScanIsNotPricedAsALimitEarlyStop) {
  // ORDER BY <clustered key> LIMIT n must not price a whole-chain read as an
  // n-row prefix: the LIMIT stays above the scan, so the covering index (which
  // can stop after the prefix) keeps winning.
  const std::string kTable = "ClusteredLimit";
  InsertAnalyzedClusteredTable(rs_.get(), kTable, 40);
  QueryData query{
      {kTable}, nullptr, {NamedExpression("key"), NamedExpression("payload")}};
  query.order_expressions_ = {ColumnValueExp(ColumnName("ClusteredLimit.key"))};
  query.order_ascending_ = {true};
  query.limit_count_ = 1;

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream dump;
  dump << plan;
  EXPECT_NE(dump.str().find("IndexScan"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("FullScan"), std::string::npos) << dump.str();
  // The result is the same either way, and it must be the smallest key.
  Executor executor = plan->EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(0));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, UpdateOverParallelScanStaysCorrect) {
  // Arrange: an UPDATE-shaped plan (row positions required) over an analyzed
  // big table, mirroring how SqlEngine builds UPDATE statements.
  const std::string kTable = "BigParallelUpdate";
  InsertAnalyzedBigTable(rs_.get(), kTable);
  QueryData query;
  query.from_ = {kTable};
  query.where_ =
      BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(100)));
  query.select_ = {NamedExpression("key", ColumnValueExp("key")),
                   NamedExpression("payload", BinaryExpressionExp(
                                                  ColumnValueExp("payload"),
                                                  BinaryOperation::kAdd,
                                                  ConstantValueExp(Value(1))))};
  query.require_row_position_ = true;

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();

  // Act: emit the mutation source. A DML source must acquire a write
  // intent and re-resolve each row's committed head; the morsel-based
  // ParallelScan has no such hook, so the plan stays on the single-threaded
  // FullScan even for an analyzed big table.
  Executor source = plan->EmitExecutor(context);
  std::ostringstream physical;
  source->Dump(physical, 0);
  EXPECT_NE(physical.str().find("FullScan"), std::string::npos)
      << physical.str();
  EXPECT_EQ(physical.str().find("ParallelScan"), std::string::npos)
      << physical.str();
  const auto table_or = (context.GetTable(kTable));
  ASSERT_EQ(table_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& table = table_or.Value();
  Update update(context.txn_, table.get(), std::move(source));
  Row row;
  ASSERT_TRUE(update.Next(&row, nullptr));
  EXPECT_EQ(row[1], Value(100));
  EXPECT_FALSE(update.Next(&row, nullptr));
  ASSERT_SUCCESS(context.PreCommit());

  // Assert: exactly the targeted payloads incremented, everything else intact.
  TransactionContext reader = rs_->BeginContext();
  const auto verify_table_or = (reader.GetTable(kTable));
  ASSERT_EQ(verify_table_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& verify_table = verify_table_or.Value();
  int64_t total = 0;
  int64_t mismatched = 0;
  for (Iterator it = verify_table->BeginFullScan(reader.txn_); it.IsValid();
       ++it) {
    ++total;
    const int64_t key = (*it)[0].value.int_value;
    const int64_t expected = (key * 3) + (key < 100 ? 1 : 0);
    if ((*it)[1].value.int_value != expected) {
      ++mismatched;
    }
  }
  EXPECT_EQ(total, kParallelTestRows);
  EXPECT_EQ(mismatched, 0);
  ASSERT_SUCCESS(reader.PreCommit());
}
// ---------------------------------------------------------------------------
// Semi/anti join decorrelation (tpch Phase2-4 / P1-5).
// ---------------------------------------------------------------------------

TEST_F(OptimizerTest, InSubqueryBecomesSemiJoin) {
  // Arrange: Sc1.c1 = 0..99, Sc3.e1 = 1..20. `c1 IN (SELECT e1 FROM Sc3)`
  // must keep exactly the 20 intersecting rows.
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(ColumnName("Sc3", "e1"))},
      std::vector<std::string>{"Sc3"}, Expression());
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ =
      QueryExpressionExp(std::move(statement),
                         ColumnValueExp(ColumnName("Sc1", "c1")), false, false);
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream logical;
  logical << *plan;
  EXPECT_NE(logical.str().find("Semi Join"), std::string::npos)
      << logical.str();

  // Act + Assert: emit and count.
  Executor executor = plan->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 20);
}

TEST_F(OptimizerTest, CorrelatedExistsBecomesSemiJoin) {
  // Arrange: EXISTS(SELECT ... FROM Sc3 WHERE Sc3.e1 = Sc1.c1) decorrelates
  // to a semi join on that equality; inner-only conjuncts stay as filters.
  Expression sub_where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(10))));
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ =
      ExistsSubquery({NamedExpression("e1")}, "Sc3", std::move(sub_where));
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream logical;
  logical << *plan;
  EXPECT_NE(logical.str().find("Semi Join"), std::string::npos)
      << logical.str();

  Executor executor = plan->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 9);  // c1 in 1..9
}

TEST_F(OptimizerTest, CorrelatedExistsUnsafeInnerFilterNotHoisted) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(writer,
                       Schema("ScUnsafe", {Column("k", ValueType::kInt64),
                                           Column("d", ValueType::kInt64)})));
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(1), Value(1)})).GetStatus());
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(999), Value(0)})).GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  Expression sub_where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("ScUnsafe", "k")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                              BinaryOperation::kDivide,
                              ColumnValueExp(ColumnName("ScUnsafe", "d"))),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0}))));
  QueryData exists_query;
  exists_query.from_ = {"Sc1"};
  exists_query.where_ =
      ExistsSubquery({NamedExpression("k")}, "ScUnsafe", sub_where);
  exists_query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(exists_query.Rewrite(context));
  const auto exists_plan_or = Optimizer::Optimize(exists_query, context);
  ASSERT_EQ(exists_plan_or.GetStatus(), Status::kSuccess);
  std::ostringstream exists_dump;
  exists_dump << *exists_plan_or.Value();
  EXPECT_EQ(exists_dump.str().find("Semi Join"), std::string::npos)
      << exists_dump.str();

  auto in_stmt = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression(ColumnName("ScUnsafe", "k"))},
      std::vector<std::string>{"ScUnsafe"}, sub_where);
  QueryData in_query;
  in_query.from_ = {"Sc1"};
  in_query.where_ =
      QueryExpressionExp(std::move(in_stmt),
                         ColumnValueExp(ColumnName("Sc1", "c1")), false, false);
  in_query.select_ = {NamedExpression("c1")};
  ASSERT_SUCCESS(in_query.Rewrite(context));
  const auto in_plan_or = Optimizer::Optimize(in_query, context);
  ASSERT_EQ(in_plan_or.GetStatus(), Status::kSuccess);
  std::ostringstream in_dump;
  in_dump << *in_plan_or.Value();
  EXPECT_EQ(in_dump.str().find("Semi Join"), std::string::npos)
      << in_dump.str();

  SqlEngine engine(*rs_);
  for (const char* sql : {
           "SELECT c1 FROM Sc1 WHERE EXISTS ("
           "SELECT k FROM ScUnsafe WHERE k = c1 AND 10 / d > 0);",
           "SELECT c1 FROM Sc1 WHERE c1 IN ("
           "SELECT k FROM ScUnsafe WHERE k = c1 AND 10 / d > 0);",
       }) {
    TransactionContext sql_ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(sql_ctx, sql));
    const auto rows = qr.Collect();
    EXPECT_SUCCESS(qr.GetStatus()) << sql;
    ASSERT_EQ(rows.size(), 1U) << sql;
    EXPECT_EQ(rows[0][0].AsInt64(), 1) << sql;
  }
}

TEST_F(OptimizerTest, CorrelatedExistsKeepsCompositeCorrelationKey) {
  // A single-column decorrelation would incorrectly retain Sc1.c1 == 0.
  // The second equality must participate in the semi join as well.
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(writer,
                       Schema("Sc5", {Column("x", ValueType::kInt64),
                                      Column("y", ValueType::kDouble)})));
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(0), Value(999.0)})).GetStatus());
  for (int64_t key = 1; key < 50; ++key) {
    ASSERT_SUCCESS(
        tbl.Insert(writer.txn_,
                   Row({Value(key), Value(static_cast<double>(key) + 9.9)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(writer.PreCommit());
  auto stats_context = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->RefreshStatistics(stats_context, "Sc5"));
  ASSERT_SUCCESS(stats_context.PreCommit());

  Expression correlation = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc5", "x")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc5", "y")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c3"))));
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ =
      ExistsSubquery({NamedExpression("x")}, "Sc5", std::move(correlation));
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = Optimizer::Optimize(query, context);
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  std::ostringstream dump;
  dump << *plan_or.Value();
  EXPECT_NE(dump.str().find("Semi Join"), std::string::npos) << dump.str();
  Executor executor = plan_or.Value()->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 49);
  ASSERT_SUCCESS(context.PreCommit());

  // The same composite key machinery also applies when the projected inner
  // column supplies the positive IN probe key in addition to a correlation
  // predicate.
  auto in_statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(ColumnName("Sc5", "x"))},
      std::vector<std::string>{"Sc5"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc5", "y")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c3"))));
  QueryData in_query;
  in_query.from_ = {"Sc1"};
  in_query.where_ =
      QueryExpressionExp(std::move(in_statement),
                         ColumnValueExp(ColumnName("Sc1", "c1")), false, false);
  in_query.select_ = {NamedExpression("c1")};
  TransactionContext in_context = rs_->BeginContext();
  ASSERT_SUCCESS(in_query.Rewrite(in_context));
  const auto in_plan_or = Optimizer::Optimize(in_query, in_context);
  ASSERT_EQ(in_plan_or.GetStatus(), Status::kSuccess);
  Executor in_executor = in_plan_or.Value()->EmitExecutor(in_context);
  EXPECT_EQ(CountRows(in_executor), 49);
  ASSERT_SUCCESS(in_context.PreCommit());
}

TEST_F(OptimizerTest, NotExistsBecomesAntiJoin) {
  // Arrange: NOT EXISTS keeps rows with no match: c1 outside 1..20 -> 80.
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ = ExistsSubquery(
      {NamedExpression("e1")}, "Sc3",
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))),
      true);
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream logical;
  logical << *plan;
  EXPECT_TRUE(logical.str().find("Anti Join") != std::string::npos ||
              logical.str().find("MergeAntiJoin") != std::string::npos)
      << logical.str();
  EXPECT_EQ(logical.str().find("Null-aware Anti Join"), std::string::npos)
      << logical.str();

  Executor executor = plan->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 80);
}

TEST_F(OptimizerTest, NotExistsChecksResidualBeforeRejectingProbe) {
  const auto key = BinaryExpressionExp(ColumnValueExp(ColumnName("Sc2", "d1")),
                                       BinaryOperation::kEquals,
                                       ColumnValueExp(ColumnName("Sc1", "c1")));
  const auto residual = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2", "d4")), BinaryOperation::kGreaterThan,
      ColumnValueExp(ColumnName("Sc1", "c1")));
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ = ExistsSubquery(
      {NamedExpression("d1")}, "Sc2",
      BinaryExpressionExp(key, BinaryOperation::kAnd, residual), true);
  query.select_ = {NamedExpression("c2")};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream logical;
  logical << *plan;
  Executor executor = plan->EmitExecutor(context);

  EXPECT_TRUE(logical.str().find("Anti Join") != std::string::npos ||
              logical.str().find("MergeAntiJoin") != std::string::npos)
      << logical.str();
  // All keys match, but d4 = 16 only excludes c1 in [0, 16).
  EXPECT_EQ(CountRows(executor), 84);
}

TEST_F(OptimizerTest, DistinctCorrelatedExistsConjunctsBothSurvive) {
  // Regression for sql_session_fuzz-repro-11321685160750415786 &
  // 17469116453365515993: two sibling EXISTS / NOT EXISTS conjuncts with
  // different inner correlation predicates share the printed form
  // "EXISTS(...)" / "NOT EXISTS(...)" and must not be deduplicated into one.
  QueryData query;
  query.from_ = {"Sc1"};
  Expression first_exists = ExistsSubquery(
      {NamedExpression("e1")}, "Sc3",
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("Sc1", "c1"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                              BinaryOperation::kLessThan,
                              ConstantValueExp(Value(10)))));
  Expression second_exists = ExistsSubquery(
      {NamedExpression("e1")}, "Sc3",
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("Sc1", "c1"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(5)))));
  query.where_ = BinaryExpressionExp(
      std::move(first_exists), BinaryOperation::kAnd, std::move(second_exists));
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = Optimizer::Optimize(query, context);
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  Executor executor = plan_or.Value()->EmitExecutor(context);
  // First EXISTS matches c1 in 1..9; second matches c1 in 6..20;
  // intersection is 6..9 -> 4 rows.
  EXPECT_EQ(CountRows(executor), 4);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, NotInWithoutNotNullConstraintUsesNullAwareAntiJoin) {
  // Arrange: fixture columns carry no NOT NULL constraint, so `NOT IN` uses
  // the null-aware anti implementation rather than silently treating NULL as
  // an ordinary unmatched key.
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(ColumnName("Sc3", "e1"))},
      std::vector<std::string>{"Sc3"}, Expression());
  QueryData query;
  query.from_ = {"Sc1"};
  query.where_ =
      QueryExpressionExp(std::move(statement),
                         ColumnValueExp(ColumnName("Sc1", "c1")), false, true);
  query.select_ = {NamedExpression("c1")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream logical;
  logical << *plan;
  EXPECT_NE(logical.str().find("Null-aware Anti Join"), std::string::npos)
      << logical.str();

  // Act + Assert: Sc3 has no NULL values, so the null-aware path has the same
  // row result as ordinary NOT IN while remaining correct if NULL is added.
  Executor executor = plan->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 80);
}

TEST_F(OptimizerTest, NotInWithNotNullKeysBecomesAntiJoin) {
  // Arrange: both key columns are declared NOT NULL (primary keys), which is
  // exactly the gate that makes `NOT IN` -> anti join sound.
  TransactionContext writer = rs_->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            writer,
            Schema("Po", {Column("c", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))})));
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl2,
        rs_->CreateTable(
            writer,
            Schema("Nn", {Column("k", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))})));
    for (int i = 5; i <= 7; ++i) {
      ASSERT_SUCCESS(tbl2.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
  }
  ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "Po"));
  ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "Nn"));
  ASSERT_SUCCESS(writer.txn_.PreCommit());

  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(ColumnName("Nn", "k"))},
      std::vector<std::string>{"Nn"}, Expression());
  QueryData query;
  query.from_ = {"Po"};
  query.where_ = QueryExpressionExp(
      std::move(statement), ColumnValueExp(ColumnName("Po", "c")), false, true);
  query.select_ = {NamedExpression("c")};

  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  const auto plan_or = (Optimizer::Optimize(query, context));
  ASSERT_EQ(plan_or.GetStatus(), Status::kSuccess);
  const Plan& plan = plan_or.Value();
  std::ostringstream logical;
  logical << *plan;
  EXPECT_TRUE(logical.str().find("Anti Join") != std::string::npos ||
              logical.str().find("MergeAntiJoin") != std::string::npos)
      << logical.str();
  EXPECT_EQ(logical.str().find("Null-aware Anti Join"), std::string::npos)
      << logical.str();

  Executor executor = plan->EmitExecutor(context);
  EXPECT_EQ(CountRows(executor), 17);  // 0..19 minus 5..7
}

namespace {

std::vector<Row> RunHashJoinKind(std::vector<Row> left_rows,
                                 std::vector<Row> right_rows, JoinKind kind) {
  auto db = Database::Create("hash_join_kind-" + RandomString()).MoveValue();
  std::vector<Row> out;
  {
    TransactionContext ctx = db->BeginContext();
    Plan left = std::make_shared<ValuesPlan>(
        Schema("l", {Column("k", ValueType::kInt64)}), std::move(left_rows));
    Plan right = std::make_shared<ValuesPlan>(
        Schema("r", {Column("k", ValueType::kInt64)}), std::move(right_rows));
    ProductPlan plan(std::move(left), {ColumnName("l", "k")}, std::move(right),
                     {ColumnName("r", "k")}, HashJoinMode::kInMemory, kind);
    Executor exec = plan.EmitExecutor(ctx);
    EXPECT_NE(exec, nullptr);
    if (exec != nullptr) {
      Row row;
      while (exec->Next(&row, nullptr)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    }
  }
  db->DeleteAll();
  std::ranges::sort(out, [](const Row& a, const Row& b) {
    if (a[0].IsNull() != b[0].IsNull()) {
      return a[0].IsNull();
    }
    return !a[0].IsNull() && a[0].value.int_value < b[0].value.int_value;
  });
  return out;
}

}  // namespace

TEST(HashJoinKindTest, SemiJoinEmitsProbeRowOnceAndNullNeverMatches) {
  using tinylamb::Value;
  // Build side holds duplicates of 5 plus a NULL: semi emits each matching
  // probe row once regardless of duplicate build matches.
  std::vector<Row> right_rows{Row({Value(int64_t{5})}),
                              Row({Value(int64_t{5})}), Row({Value()})};
  std::vector<Row> left_rows{Row({Value(int64_t{5})}), Row({Value(int64_t{7})}),
                             Row({Value()})};
  const std::vector<Row> out = RunHashJoinKind(
      std::move(left_rows), std::move(right_rows), JoinKind::kSemi);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0], Value(5));
}

TEST(HashJoinKindTest, AntiJoinKeepsUnmatchedRowsOnly) {
  std::vector<Row> right_rows{Row({Value(int64_t{5})})};
  std::vector<Row> left_rows{Row({Value(int64_t{5})}), Row({Value(int64_t{7})}),
                             Row({Value(int64_t{9})})};
  const std::vector<Row> out = RunHashJoinKind(
      std::move(left_rows), std::move(right_rows), JoinKind::kAnti);
  ASSERT_EQ(out.size(), 2U);
  EXPECT_EQ(out[0][0], Value(7));
  EXPECT_EQ(out[1][0], Value(9));
}

TEST(HashJoinKindTest, AntiJoinEmptyBuildSideEmitsEverythingIncludingNull) {
  // `x NOT IN ()` is TRUE even for x IS NULL: every probe row survives,
  // NULL keys included.
  std::vector<Row> left_rows{Row({Value()}), Row({Value(int64_t{1})})};
  const std::vector<Row> out =
      RunHashJoinKind(std::move(left_rows), {}, JoinKind::kAnti);
  ASSERT_EQ(out.size(), 2U);
  EXPECT_TRUE(out[0][0].IsNull());
  EXPECT_EQ(out[1][0], Value(1));
}

TEST(HashJoinKindTest, NullAwareAntiJoinRejectsAllRowsWhenBuildContainsNull) {
  std::vector<Row> left_rows{Row({Value(int64_t{1})}), Row({Value()})};
  std::vector<Row> right_rows{Row({Value(int64_t{9})}), Row({Value()})};
  const std::vector<Row> out = RunHashJoinKind(
      std::move(left_rows), std::move(right_rows), JoinKind::kNullAwareAnti);
  EXPECT_TRUE(out.empty());
}

TEST(HashJoinKindTest, NullAwareAntiJoinDropsNullProbeButKeepsUnmatchedValue) {
  std::vector<Row> left_rows{Row({Value()}), Row({Value(int64_t{1})}),
                             Row({Value(int64_t{9})})};
  std::vector<Row> right_rows{Row({Value(int64_t{9})})};
  const std::vector<Row> out = RunHashJoinKind(
      std::move(left_rows), std::move(right_rows), JoinKind::kNullAwareAnti);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0], Value(1));
}

TEST_F(OptimizerTest, TopNPushThroughSnapshotProvenOneToOneJoin) {
  BuildTopNOneToOneTables(rs_.get());
  const std::vector<int64_t> expected{0, 1, 2, 3, 4};
  std::string plan_dump;
  EXPECT_EQ(RunTopNOneToOneJoin(rs_.get(), /*disable_rule=*/false, &plan_dump),
            expected);
  EXPECT_NE(plan_dump.find("TopN"), std::string::npos) << plan_dump;
  // The same rows come back with the rule disabled: the push is a pure
  // performance alternative, never a semantic change.
  EXPECT_EQ(RunTopNOneToOneJoin(rs_.get(), /*disable_rule=*/true, nullptr),
            expected);
}

TEST_F(OptimizerTest, SnapshotProofMarksPlanUncacheableWhileSchemaFkDoesNot) {
  BuildTopNOneToOneTables(rs_.get());

  {
    // Snapshot containment join elimination marks the returned plan.
    QueryData elim_query;
    elim_query.from_ = {"TopnFact", "TopnDim"};
    elim_query.select_ = {
        NamedExpression("id", ColumnValueExp(ColumnName("TopnFact", "id")))};
    elim_query.where_ = BinaryExpressionExp(
        ColumnValueExp(ColumnName("TopnFact", "dim_id")),
        BinaryOperation::kEquals, ColumnValueExp(ColumnName("TopnDim", "id")));

    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(elim_query, ctx));
    EXPECT_TRUE(plan->DependsOnSnapshotProof());
  }

  {
    // Snapshot-scanned 1:1 TopN proof marks the returned plan.
    QueryData topn_query;
    topn_query.from_ = {"TopnFact", "TopnDim"};
    topn_query.select_ = {
        NamedExpression("id", ColumnValueExp(ColumnName("TopnFact", "id"))),
        NamedExpression("val", ColumnValueExp(ColumnName("TopnDim", "val")))};
    topn_query.where_ = BinaryExpressionExp(
        ColumnValueExp(ColumnName("TopnFact", "dim_id")),
        BinaryOperation::kEquals, ColumnValueExp(ColumnName("TopnDim", "id")));
    topn_query.order_expressions_.push_back(
        ColumnValueExp(ColumnName("TopnFact", "id")));
    topn_query.order_ascending_.push_back(true);
    topn_query.limit_count_ = 5;

    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(topn_query.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(topn_query, ctx));
    EXPECT_TRUE(plan->DependsOnSnapshotProof());
  }

  {
    // Schema-level FOREIGN KEY + IS NOT NULL proof does NOT depend on snapshot.
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim,
        rs_->CreateTable(
            writer,
            Schema("FkDim", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("label", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        rs_->CreateTable(
            writer, Schema("FkFact", {Column("id", ValueType::kInt64),
                                      Column("dim_id", ValueType::kInt64),
                                      Column("payload", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        rs_->SetTableForeignKeys(writer, "FkFact",
                                 {TableForeignKey{.name = {},
                                                  .child_columns = {"dim_id"},
                                                  .parent_table = "FkDim",
                                                  .parent_columns = {"id"},
                                                  .enforced = true}}));
    ASSERT_SUCCESS(
        dim.Insert(writer.txn_, Row({Value(1), Value(10)})).GetStatus());
    ASSERT_SUCCESS(
        fact.Insert(writer.txn_, Row({Value(1), Value(1), Value(100)}))
            .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());

    QueryData fk_query;
    fk_query.from_ = {"FkFact", "FkDim"};
    fk_query.select_ = {
        NamedExpression("id", ColumnValueExp(ColumnName("FkFact", "id"))),
        NamedExpression("label", ColumnValueExp(ColumnName("FkDim", "label")))};
    fk_query.where_ = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("FkFact", "dim_id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("FkDim", "id"))),
        BinaryOperation::kAnd,
        UnaryExpressionExp(ColumnValueExp(ColumnName("FkFact", "dim_id")),
                           UnaryOperation::kIsNotNull));
    fk_query.order_expressions_.push_back(
        ColumnValueExp(ColumnName("FkFact", "id")));
    fk_query.order_ascending_.push_back(true);
    fk_query.limit_count_ = 1;

    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(fk_query.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(fk_query, ctx));
    EXPECT_FALSE(plan->DependsOnSnapshotProof());
  }

  {
    // stats_minmax_empty_prune produces an EmptyPlan that must carry
    // DependsOnSnapshotProof so later INSERTs cannot hit a stale cached plan.
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, mm,
        rs_->CreateTable(writer,
                         Schema("MmPrune", {Column("a", ValueType::kInt64)})));
    for (int64_t i = 1; i <= 16; ++i) {
      ASSERT_SUCCESS(mm.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    {
      TransactionContext stats_ctx = rs_->BeginContext();
      ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "MmPrune"));
      ASSERT_SUCCESS(stats_ctx.PreCommit());
    }

    QueryData q;
    q.from_ = {"MmPrune"};
    q.select_ = {
        NamedExpression("a", ColumnValueExp(ColumnName("MmPrune", "a")))};
    q.where_ = BinaryExpressionExp(ColumnValueExp(ColumnName("MmPrune", "a")),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{5000})));
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("EmptyResult"), std::string::npos) << dump.str();
    EXPECT_TRUE(plan->DependsOnSnapshotProof()) << dump.str();
  }
}

TEST_F(OptimizerTest, TopNPushSkippedWhenReferentialIntegrityFails) {
  BuildTopNOneToOneTables(rs_.get());
  // An unmatched key and a NULL key sort first, so an unsound push of
  // TopN(5) below the join would surface them (or truncate the output to
  // 3-4 rows). The snapshot proof must fail and the join must drop them.
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact,
                          writer.GetTable("TopnFact"));
    ASSERT_SUCCESS(
        fact->Insert(writer.txn_, Row({Value(-1), Value(999), Value(7)}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact->Insert(writer.txn_, Row({Value(-2), Value(), Value(8)}))
            .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  const std::vector<int64_t> expected{0, 1, 2, 3, 4};
  EXPECT_EQ(RunTopNOneToOneJoin(rs_.get(), /*disable_rule=*/false, nullptr),
            expected);
  EXPECT_EQ(RunTopNOneToOneJoin(rs_.get(), /*disable_rule=*/true, nullptr),
            expected);
}

TEST_F(OptimizerTest, TopNPushSkippedWhenOtherSideHasNonKeyIsNotNullFilter) {
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, a,
        rs_->CreateTable(writer,
                         Schema("TopnA", {Column("id", ValueType::kInt64),
                                          Column("x", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, b,
        rs_->CreateTable(
            writer,
            Schema("TopnB", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("v", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        a.Insert(writer.txn_, Row({Value(1), Value(1)})).GetStatus());
    ASSERT_SUCCESS(
        a.Insert(writer.txn_, Row({Value(2), Value(2)})).GetStatus());
    ASSERT_SUCCESS(
        a.Insert(writer.txn_, Row({Value(3), Value(3)})).GetStatus());
    ASSERT_SUCCESS(b.Insert(writer.txn_, Row({Value(1), Value()})).GetStatus());
    ASSERT_SUCCESS(
        b.Insert(writer.txn_, Row({Value(2), Value(10)})).GetStatus());
    ASSERT_SUCCESS(
        b.Insert(writer.txn_, Row({Value(3), Value(20)})).GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "TopnA"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "TopnB"));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }

  QueryData query{
      {"TopnA", "TopnB"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("TopnA", "id")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("TopnB", "id"))),
          BinaryOperation::kAnd,
          UnaryExpressionExp(ColumnValueExp(ColumnName("TopnB", "v")),
                             UnaryOperation::kIsNotNull)),
      {NamedExpression("id", ColumnValueExp(ColumnName("TopnA", "id"))),
       NamedExpression("x", ColumnValueExp(ColumnName("TopnA", "x")))}};
  query.order_expressions_.push_back(ColumnValueExp(ColumnName("TopnA", "x")));
  query.order_ascending_.push_back(true);
  query.limit_count_ = 2;

  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(
      Plan, plan, Optimizer::Optimize(query, ctx, OptimizerOptions::Default()));
  Executor exec = plan->EmitExecutor(ctx);
  std::vector<int64_t> ids;
  Row row;
  while (exec->Next(&row, nullptr)) {
    ids.push_back(row[0].value.int_value);
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  const std::vector<int64_t> expected{2, 3};
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_EQ(ids, expected) << dump.str();
}

TEST_F(OptimizerTest, ClusteringPenaltySteersSelectiveRangeScanChoice) {
  // Two 2000-row tables with an index on key: one in ascending order,
  // one permuted with adjacent comparisons balanced in both directions.
  // A selective range still wins on clustered data after charging heap
  // fetches, but its random-access penalty makes the unclustered scan lose.
  constexpr int64_t kRows = 2000;
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, clust,
        rs_->CreateTable(
            writer,
            Schema("ClustKeys", {Column("key", ValueType::kInt64),
                                 Column("payload", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, unclust,
        rs_->CreateTable(
            writer,
            Schema("UnclustKeys", {Column("key", ValueType::kInt64),
                                   Column("payload", ValueType::kInt64)})));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          clust.Insert(writer.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          unclust.Insert(writer.txn_, Row({Value((i * 997) % kRows), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(writer, "ClustKeys", IndexSchema("ClustIdx", {0})));
    ASSERT_SUCCESS(rs_->CreateIndex(writer, "UnclustKeys",
                                    IndexSchema("UnclustIdx", {0})));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "ClustKeys"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "UnclustKeys"));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  auto plan_for = [&](std::string_view table) {
    QueryData query{
        {std::string(table)},
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp("key"),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(int64_t{200}))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp("key"),
                                BinaryOperation::kLessThan,
                                ConstantValueExp(Value(int64_t{400})))),
        {NamedExpression("key"), NamedExpression("payload")}};
    TransactionContext context = rs_->BeginContext();
    EXPECT_EQ(query.Rewrite(context), Status::kSuccess);
    auto plan_or = Optimizer::Optimize(query, context);
    EXPECT_EQ(plan_or.GetStatus(), Status::kSuccess);
    // EXPECT is non-fatal: Value() on an empty StatusOr aborts the process, so
    // bail out of this lambda instead of letting that happen.
    if (!plan_or.HasValue()) {
      ADD_FAILURE() << "Optimize() returned no plan";
      return std::make_pair(std::string{}, size_t{0});
    }
    std::ostringstream dump;
    dump << plan_or.Value();
    size_t rows = 0;
    Executor executor = plan_or.Value()->EmitExecutor(context);
    Row row;
    while (executor->Next(&row, nullptr)) {
      ++rows;
    }
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
    return std::make_pair(dump.str(), rows);
  };
  const auto [clust_dump, clust_rows] = plan_for("ClustKeys");
  EXPECT_NE(clust_dump.find("IndexScan"), std::string::npos) << clust_dump;
  EXPECT_EQ(clust_rows, 200U);
  const auto [unclust_dump, unclust_rows] = plan_for("UnclustKeys");
  EXPECT_NE(unclust_dump.find("FullScan"), std::string::npos) << unclust_dump;
  EXPECT_EQ(unclust_rows, 200U);
}

TEST_F(OptimizerTest, CoveringIndexWinsOverNonCoveringIndexForTheSameRange) {
  // Two indexes over the same leading key with identical range selectivity:
  // the covering one answers the projection without a heap fetch, so it must
  // win the cost comparison even though the non-covering one was created
  // first (a cost tie keeps the first candidate found).
  constexpr int64_t kRows = 2000;
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            writer,
            Schema("CoveringChoice", {Column("key", ValueType::kInt64),
                                      Column("payload", ValueType::kInt64)})));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }
    // Non-covering first: `SELECT key, payload` needs the heap through it.
    ASSERT_SUCCESS(rs_->CreateIndex(writer, "CoveringChoice",
                                    IndexSchema("WideIdx", {0})));
    // Covering second: the same projection is answered by the index alone.
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, "CoveringChoice",
        IndexSchema("CoverIdx", {0}, {1}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "CoveringChoice"));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  QueryData query{
      {"CoveringChoice"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("key"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{200}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{1400})))),
      {NamedExpression("key"), NamedExpression("payload")}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("IndexOnlyScan"), std::string::npos) << dump.str();
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, CoveringIndexRangeSkipsTheClusteringPenalty) {
  // A covering range scan reads only the index (already key-ordered): the
  // heap-seek clustering penalty must not apply, so an unclustered column's
  // covering index still beats the full scan on a wide range.
  constexpr int64_t kRows = 2000;
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(writer,
                         Schema("CoveringUnclustered",
                                {Column("key", ValueType::kInt64),
                                 Column("payload", ValueType::kInt64)})));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_, Row({Value((i * 997) % kRows), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, "CoveringUnclustered",
        IndexSchema("CoverIdx", {0}, {1}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, "CoveringUnclustered"));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  QueryData query{
      {"CoveringUnclustered"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("key"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{200}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{1400})))),
      {NamedExpression("key"), NamedExpression("payload")}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("IndexOnlyScan"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("FullScan"), std::string::npos) << dump.str();
  // The rows are still exactly the range's, and none of them are duplicated.
  Executor executor = plan->EmitExecutor(context);
  size_t rows = 0;
  Row row;
  while (executor->Next(&row, nullptr)) {
    ++rows;
  }
  EXPECT_EQ(rows, 1200U);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, ParallelIndexScanEmittedForLargeIndexRange) {
  // A large ascending range scan over a non-covering index partitions at
  // leaf boundaries and scans the partitions in parallel (RangePartitionedScan
  // + ParallelIndexScan); a small range stays on the serial executor.
  const std::string kTable = "BigIdxRange";
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            writer, Schema(kTable, {Column("key", ValueType::kInt64),
                                    Column("payload", ValueType::kInt64)})));
    // Keep selectivity (3.33%) below the parallel FullScan crossover (at 4x
    // heap fetch and Amdahl f=0.85, dfac/4 approaches 3.75% as dop->inf).
    for (int64_t key = 0; key < 30 * kParallelTestRows; ++key) {
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(key), Value(key * 3)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(writer, kTable, IndexSchema("BigIdx", {0})));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, kTable));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  QueryData query{
      {kTable},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("key"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{0}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(kParallelTestRows)))),
      {NamedExpression("key"), NamedExpression("payload")}};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream logical;
  plan->Dump(logical, 0);
  EXPECT_NE(logical.str().find("IndexScan"), std::string::npos)
      << logical.str();
  Executor executor = plan->EmitExecutor(context);
  ASSERT_NE(executor, nullptr);
  // The scan delivers every row in the range exactly once, in key order.
  int64_t expected = 0;
  Row row;
  while (executor->Next(&row, nullptr)) {
    ASSERT_EQ(row[0], Value(expected));
    ++expected;
  }
  EXPECT_EQ(expected, kParallelTestRows);
  ASSERT_SUCCESS(context.PreCommit());

  // A small range (10 rows) keeps the serial IndexScan.
  QueryData small{
      {kTable},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("key"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(kParallelTestRows - 10))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(kParallelTestRows)))),
      {NamedExpression("key"), NamedExpression("payload")}};
  TransactionContext small_ctx = rs_->BeginContext();
  ASSERT_SUCCESS(small.Rewrite(small_ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, small_plan,
                        Optimizer::Optimize(small, small_ctx));
  Executor small_executor = small_plan->EmitExecutor(small_ctx);
  ASSERT_NE(small_executor, nullptr);
  std::ostringstream small_logical;
  small_plan->Dump(small_logical, 0);
  EXPECT_NE(small_logical.str().find("IndexScan"), std::string::npos)
      << small_logical.str();
  int64_t small_rows = 0;
  while (small_executor->Next(&row, nullptr)) {
    ++small_rows;
  }
  EXPECT_EQ(small_rows, 10);
  ASSERT_SUCCESS(small_ctx.PreCommit());
}

TEST_F(OptimizerTest, InListPointUnionKeepsKeyOrderWithoutSort) {
  // Multi-range point unions scan sorted, disjoint ranges in sequence, so the
  // output is globally key-ordered: the plan must claim the order (and the
  // SQL layer therefore needs no Sort above it).
  const std::string kTable = "PointOrder";
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            writer, Schema(kTable, {Column("key", ValueType::kInt64),
                                    Column("payload", ValueType::kInt64)})));
    for (int64_t key = 0; key < 200; ++key) {
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(key), Value(key * 2)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(writer, kTable, IndexSchema("PointIdx", {0})));
    ASSERT_SUCCESS(writer.PreCommit());
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, kTable));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  QueryData query{{kTable},
                  InExpressionExp(ColumnValueExp("key"),
                                  {ConstantValueExp(Value(int64_t{9})),
                                   ConstantValueExp(Value(int64_t{3})),
                                   ConstantValueExp(Value(int64_t{7}))}),
                  {NamedExpression("key"), NamedExpression("payload")}};
  query.order_expressions_ = {ColumnValueExp(ColumnName(kTable + ".key"))};
  query.order_ascending_ = {true};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("x3 points"), std::string::npos) << dump.str();
  EXPECT_TRUE(
      plan->IsOrderedBy(query.order_expressions_, query.order_ascending_))
      << dump.str();
  Executor executor = plan->EmitExecutor(context);
  Row row;
  std::vector<int64_t> keys;
  while (executor->Next(&row, nullptr)) {
    keys.push_back(row[0].value.int_value);
  }
  EXPECT_EQ(keys, (std::vector<int64_t>{3, 7, 9}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, DisjunctivePrefixRangesKeepKeyOrderWithoutSort) {
  // OR-of-conjunctions over distinct key prefixes is a union of sorted,
  // disjoint ranges: the plan must claim the full key order.  Three
  // single-comparison disjuncts keep the shape intact through the rewrites
  // (OR-to-union needs exactly two branches; OR-distribution needs one side
  // to be an AND), so the disjunctive index scan is the index alternative.
  const std::string kTable = "PrefixOrder";
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            writer, Schema(kTable, {Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("payload", ValueType::kInt64)})));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_, Row({Value(i % 10), Value(i / 10), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        writer, kTable,
        IndexSchema("PrefixIdx", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(writer.PreCommit());
    TransactionContext stats_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stats_ctx, kTable));
    ASSERT_SUCCESS(stats_ctx.PreCommit());
  }
  const auto equality = [](std::string_view column, int64_t value) {
    return BinaryExpressionExp(ColumnValueExp(column), BinaryOperation::kEquals,
                               ConstantValueExp(Value(value)));
  };
  QueryData query{
      {kTable},
      BinaryExpressionExp(
          BinaryExpressionExp(equality("a", 2), BinaryOperation::kOr,
                              equality("a", 5)),
          BinaryOperation::kOr, equality("a", 8)),
      {NamedExpression("a"), NamedExpression("b"), NamedExpression("payload")}};
  query.order_expressions_ = {ColumnValueExp(ColumnName(kTable + ".a")),
                              ColumnValueExp(ColumnName(kTable + ".b"))};
  query.order_ascending_ = {true, true};
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("x3 points"), std::string::npos) << dump.str();
  EXPECT_TRUE(
      plan->IsOrderedBy(query.order_expressions_, query.order_ascending_))
      << dump.str();
  Executor executor = plan->EmitExecutor(context);
  Row row;
  std::vector<std::pair<int64_t, int64_t>> rows;
  while (executor->Next(&row, nullptr)) {
    rows.emplace_back(row[0].value.int_value, row[1].value.int_value);
  }
  ASSERT_EQ(rows.size(), 60U);
  for (size_t i = 1; i < rows.size(); ++i) {
    EXPECT_LT(rows[i - 1], rows[i]) << "row " << i;
  }
  EXPECT_EQ(rows.front(), (std::pair<int64_t, int64_t>{2, 0}));
  EXPECT_EQ(rows.back(), (std::pair<int64_t, int64_t>{8, 19}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(OptimizerTest, OrderedOuterDiscountsTheIndexProbeIntoAWin) {
  // Lookup locality (docs/todo.md Phase 2 "ソート済み外側からのlookup
  // locality"). Two outer tables hold the same 100 rows; only one of them has
  // an index on the join key, so only that one can hand the probe its keys in
  // probe order. The filter keeps 20 outer rows and the inner side has 37 rows
  // with a unique key: the ordered probe (0.75x -> 55) beats the best hash
  // orientation (37 + 20 = 57) while the unordered probe (60) loses to it, so
  // the chosen shape IS the evidence that the discount exists.
  TransactionContext setup = rs_->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(
        Table, ordered_outer,
        rs_->CreateTable(
            setup,
            Schema("LocOrdered", {Column("k", ValueType::kInt64),
                                  Column("payload", ValueType::kInt64)})));
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(ordered_outer.Insert(setup.txn_, Row({Value(i), Value(i)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(setup, "LocOrdered",
                                    IndexSchema("LocOrderedPK", {0})));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(
        Table, plain_outer,
        rs_->CreateTable(
            setup, Schema("LocPlain", {Column("k", ValueType::kInt64),
                                       Column("payload", ValueType::kInt64)})));
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(plain_outer.Insert(setup.txn_, Row({Value(i), Value(i)}))
                         .GetStatus());
    }
  }
  {
    ASSIGN_OR_ASSERT_FAIL(
        Table, inner,
        rs_->CreateTable(setup,
                         Schema("LocInner", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
    for (int i = 80; i < 117; ++i) {
      ASSERT_SUCCESS(
          inner.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "LocInner", IndexSchema("LocInnerPK", {0})));
  }
  ASSERT_SUCCESS(rs_->RefreshStatistics(setup, "LocOrdered"));
  ASSERT_SUCCESS(rs_->RefreshStatistics(setup, "LocPlain"));
  ASSERT_SUCCESS(rs_->RefreshStatistics(setup, "LocInner"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  // Returns the plan text and the emitted rows for one outer table.
  const auto plan_and_rows = [&](const std::string& outer) {
    QueryData query{
        {outer, "LocInner"},
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName(outer, "k")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("LocInner", "k"))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp(ColumnName(outer, "k")),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(80)))),
        {NamedExpression("k", ColumnValueExp(ColumnName(outer, "k"))),
         NamedExpression("v", ColumnValueExp(ColumnName("LocInner", "v")))}};
    TransactionContext context = rs_->BeginContext();
    EXPECT_SUCCESS(query.Rewrite(context));
    StatusOr<Plan> optimized = Optimizer::Optimize(query, context);
    EXPECT_TRUE(optimized.HasValue());
    // EXPECT is non-fatal: Value() on an empty StatusOr aborts the process, so
    // bail out of this lambda instead of letting that happen.
    if (!optimized.HasValue()) {
      ADD_FAILURE() << "Optimize() returned no plan";
      return std::pair<std::string, std::vector<std::pair<int64_t, int64_t>>>{};
    }
    const Plan& plan = optimized.Value();
    std::ostringstream dump;
    plan->Dump(dump, 0);
    std::vector<std::pair<int64_t, int64_t>> rows;
    Executor executor = plan->EmitExecutor(context);
    Row row;
    while (executor->Next(&row, nullptr)) {
      rows.emplace_back(row[0].value.int_value, row[1].value.int_value);
    }
    EXPECT_SUCCESS(context.PreCommit());
    return std::pair<std::string, std::vector<std::pair<int64_t, int64_t>>>{
        dump.str(), std::move(rows)};
  };

  const auto [ordered_text, ordered_rows] = plan_and_rows("LocOrdered");
  const auto [plain_text, plain_rows] = plan_and_rows("LocPlain");
  // Same answer either way -- the discount may only change the shape.
  EXPECT_EQ(ordered_rows, plain_rows);
  EXPECT_EQ(ordered_rows.size(), 20U);
  // The ordered outer side keeps the index nested-loop; without an order to
  // offer, the same query loses to the hash join.
  EXPECT_NE(ordered_text.find("Index Join"), std::string::npos) << ordered_text;
  EXPECT_EQ(plain_text.find("Index Join"), std::string::npos) << plain_text;
}

TEST_F(OptimizerTest, UnboundedNonCoveringIndexPaysForHeapAccess) {
  QueryData query{{"Sc1"},
                  nullptr,
                  {NamedExpression("key", ColumnValueExp("c1")),
                   NamedExpression("payload", ColumnValueExp("c2")),
                   NamedExpression("score", ColumnValueExp("c3"))}};
  auto context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("FullScan"), std::string::npos) << dump.str();
  auto executor = plan->EmitExecutor(context);
  Row row;
  size_t count = 0;
  while (executor->Next(&row, nullptr)) {
    EXPECT_EQ(row.values_.size(), 3);
    ++count;
  }
  EXPECT_EQ(count, 100);
  ASSERT_SUCCESS(executor->GetStatus());
}

TEST_F(OptimizerTest, MixedDirectionTopNUsesStreamingOrderedPrefix) {
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(
            writer, Schema("PrefixTopN", {Column("x", ValueType::kInt64),
                                          Column("y", ValueType::kInt64)})));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(
          table.Insert(writer.txn_, Row{Value(i / 10), Value(i % 10)})
              .GetStatus());
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(writer, "PrefixTopN",
                         IndexSchema("xy", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "PrefixTopN"));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  QueryData query{
      {"PrefixTopN"}, nullptr, {NamedExpression("x"), NamedExpression("y")}};
  query.order_expressions_ = {ColumnValueExp("x"), ColumnValueExp("y")};
  query.order_ascending_ = {false, true};
  query.limit_count_ = 5;
  auto context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("IncrementalSort"), std::string::npos)
      << dump.str();
  auto executor = plan->EmitExecutor(context);
  Row row;
  for (int64_t y = 0; y < 5; ++y) {
    ASSERT_TRUE(executor->Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(99), Value(y)}));
  }
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(executor->GetStatus());
}

TEST_F(OptimizerTest, FilteredOrderedLimitUsesIndexAfterLayoutRewrite) {
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(
            writer,
            Schema("ResidualLimit", {Column("id", ValueType::kInt64),
                                     Column("bucket", ValueType::kInt64),
                                     Column("payload", ValueType::kInt64)})));
    for (int64_t i = 0; i < 10000; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, position,
          table.Insert(writer.txn_,
                       Row({Value(i), Value(i % 100), Value(10)})));
      if (i == 0) {
        ASSERT_SUCCESS(table
                           .Update(writer.txn_, position,
                                   Row({Value(i), Value(i % 100), Value(11)}))
                           .GetStatus());
      }
    }
    ASSERT_SUCCESS(
        rs_->CreateIndex(writer, "ResidualLimit",
                         IndexSchema("pk", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "ResidualLimit"));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  QueryData query{
      {"ResidualLimit"},
      BinaryExpressionExp(ColumnValueExp("bucket"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      {NamedExpression("id"), NamedExpression("payload")}};
  query.order_expressions_ = {ColumnValueExp("id")};
  query.order_ascending_ = {true};
  query.limit_count_ = 3;
  auto context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("IndexScan"), std::string::npos) << dump.str();
  const uint64_t hits_before = rs_->CacheHits();
  auto executor = plan->EmitExecutor(context);
  std::ostringstream physical;
  executor->Dump(physical, 0);
  EXPECT_EQ(physical.str().find("ParallelIndexScan"), std::string::npos)
      << physical.str();
  Row row;
  for (int64_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(executor->Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(7 + (i * 100)), Value(10)}));
  }
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(executor->GetStatus());
  EXPECT_LT(rs_->CacheHits() - hits_before, 5000U);
}

TEST_F(OptimizerTest, ReboundFirstKeyUpperRangeKeepsCurrentEndpoint) {
  auto context = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, context.GetTable("Sc1"));
  const Index* index = nullptr;
  for (size_t i = 0; i < table->IndexCount(); ++i) {
    if (table->GetIndex(i).sc_.key_ == std::vector<slot_t>{0}) {
      index = &table->GetIndex(i);
    }
  }
  ASSERT_NE(index, nullptr);
  auto bound = std::make_shared<ParameterSlot>(0, Value(2));
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp("c1"), BinaryOperation::kLessThan, bound);
  for (int64_t upper : {2, 7, -1}) {
    bound->Bind(Value(upper));
    const auto keys = ReboundIndexKeysFromPredicate(
        predicate, table->GetSchema(), *index, false);
    EXPECT_TRUE(keys.begin_key.empty());
    EXPECT_EQ(keys.end_key, std::vector<Value>{Value(upper)});
  }
}

TEST_F(OptimizerTest,
       RemoveIdentityProjectionKeepsComputedExpressionWithChildColumnName) {
  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(writer,
                         Schema("WinProj", {Column("a", ValueType::kInt64)})));
    for (int64_t v : {1, 2, 10}) {
      ASSERT_SUCCESS(table.Insert(writer.txn_, Row({Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "WinProj"));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  QueryData query{
      {"WinProj"},
      ConstantValueExp(Value(true)),
      {NamedExpression("a"),
       NamedExpression(
           "$win0",
           BinaryExpressionExp(
               WindowFunctionCallExp("MAX", {ColumnValueExp("a")}, {}, {}),
               BinaryOperation::kAdd, ConstantValueExp(Value(1))))}};
  query.order_expressions_ = {ColumnValueExp("a")};
  query.order_ascending_ = {true};

  auto context = rs_->BeginContext();
  ASSERT_SUCCESS(query.Rewrite(context));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
  auto executor = plan->EmitExecutor(context);
  std::vector<Row> rows;
  Row row;
  while (executor->Next(&row, nullptr)) {
    rows.push_back(row);
  }
  ASSERT_SUCCESS(executor->GetStatus());

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(1), Value(11)}));
  EXPECT_EQ(rows[1], Row({Value(2), Value(11)}));
  EXPECT_EQ(rows[2], Row({Value(10), Value(11)}));
}

TEST_F(OptimizerTest, PropagateEqualityConstantsRespectsPerEqualityCollation) {
  {
    auto writer = rs_->BeginContext();
    Column col_a("a", ValueType::kVarChar);
    col_a.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column col_b("b", ValueType::kVarChar);
    Column col_c("c", ValueType::kVarChar);
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(writer, Schema("CollateEq", {col_a, col_b, col_c})));
    ASSERT_SUCCESS(
        table.Insert(writer.txn_, Row({Value("X"), Value("X"), Value("X")}))
            .GetStatus());
    ASSERT_SUCCESS(
        table.Insert(writer.txn_, Row({Value("X"), Value("x"), Value("x")}))
            .GetStatus());
    ASSERT_SUCCESS(
        table.Insert(writer.txn_, Row({Value("x"), Value("X"), Value("x")}))
            .GetStatus());
    ASSERT_SUCCESS(
        table.Insert(writer.txn_, Row({Value("X"), Value("Y"), Value("Y")}))
            .GetStatus());
    ASSERT_SUCCESS(rs_->RefreshStatistics(writer, "CollateEq"));
    ASSERT_SUCCESS(writer.PreCommit());
  }

  // Case 1: a (CI) = b (binary) AND a = 'x' must keep CI semantics for both
  // predicates and never synthesize a strict binary `b = 'x'`.
  {
    QueryData query{
        {"CollateEq"},
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                                ColumnValueExp("b")),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                                ConstantValueExp(Value("x")))),
        {NamedExpression("a"), NamedExpression("b")}};
    auto context = rs_->BeginContext();
    ASSERT_SUCCESS(query.Rewrite(context));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
    auto executor = plan->EmitExecutor(context);
    std::vector<Row> rows;
    Row row;
    while (executor->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    ASSERT_SUCCESS(executor->GetStatus());

    EXPECT_EQ(rows.size(), 3U);
  }

  // Case 2: a (CI) = b (binary) AND b = c (binary) AND a = 'x' must preserve
  // the binary `b = c` predicate so ('x', 'X', 'x') is rejected while
  // ('X', 'X', 'X') and ('X', 'x', 'x') are returned.
  {
    QueryData query{
        {"CollateEq"},
        BinaryExpressionExp(
            BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp("a"),
                                                    BinaryOperation::kEquals,
                                                    ColumnValueExp("b")),
                                BinaryOperation::kAnd,
                                BinaryExpressionExp(ColumnValueExp("b"),
                                                    BinaryOperation::kEquals,
                                                    ColumnValueExp("c"))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                                ConstantValueExp(Value("x")))),
        {NamedExpression("a"), NamedExpression("b"), NamedExpression("c")}};
    auto context = rs_->BeginContext();
    ASSERT_SUCCESS(query.Rewrite(context));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, context));
    auto executor = plan->EmitExecutor(context);
    std::vector<Row> rows;
    Row row;
    while (executor->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    ASSERT_SUCCESS(executor->GetStatus());

    ASSERT_EQ(rows.size(), 2U);
    std::ostringstream actual_dump;
    plan->Dump(actual_dump, 0);
    for (const Row& r : rows) {
      actual_dump << r << "\n";
    }
    EXPECT_TRUE(std::ranges::any_of(rows, [](const Row& r) {
      return r.values_.size() == 3U && r[0].AsStringView() == "X" &&
             r[1].AsStringView() == "X" && r[2].AsStringView() == "X";
    })) << actual_dump.str();
    EXPECT_TRUE(std::ranges::any_of(rows, [](const Row& r) {
      return r.values_.size() == 3U && r[0].AsStringView() == "X" &&
             r[1].AsStringView() == "x" && r[2].AsStringView() == "x";
    })) << actual_dump.str();
  }
}

TEST_F(OptimizerTest, BandJoinClampsOverflowingEstimatedRows) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, left_tbl,
      rs_->CreateTable(setup,
                       Schema("BandClampL", {Column("a", ValueType::kInt64)})));
  ASSERT_SUCCESS(left_tbl.Insert(setup.txn_, Row({Value(1)})).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_tbl,
      rs_->CreateTable(setup,
                       Schema("BandClampR", {Column("k", ValueType::kInt64)})));
  ASSERT_SUCCESS(right_tbl.Insert(setup.txn_, Row({Value(2)})).GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext context = rs_->BeginContext();
  const auto left = context.GetTable("BandClampL");
  const auto right = context.GetTable("BandClampR");
  const auto left_stats = context.GetStats("BandClampL");
  const auto right_stats = context.GetStats("BandClampR");
  ASSERT_TRUE(left.HasValue());
  ASSERT_TRUE(right.HasValue());
  ASSERT_TRUE(left_stats.HasValue());
  ASSERT_TRUE(right_stats.HasValue());

  cascades::RuleContext rule_context;
  rule_context.transaction = &context;
  rule_context.tables = {{"BandClampL", left.Value()},
                         {"BandClampR", right.Value()}};
  rule_context.statistics = {{"BandClampL", left_stats.Value()},
                             {"BandClampR", right_stats.Value()}};
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "band_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);

  Plan left_plan =
      std::make_shared<FullScanPlan>(*left.Value(), *left_stats.Value());
  Plan right_plan =
      std::make_shared<FullScanPlan>(*right.Value(), *right_stats.Value());
  cascades::Memo memo;
  const cascades::GroupId root = memo.Build({"BandClampL", "BandClampR"});
  cascades::LogicalExpression logical = memo.Get(root).expressions.front();
  logical.predicate =
      BinaryExpressionExp(ColumnValueExp(ColumnName("BandClampL", "a")),
                          BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("BandClampR", "k")));
  std::vector<cascades::BestPlan> children;
  children.push_back(
      cascades::BestPlan{.plan = left_plan, .estimated_rows = 1e25});
  children.push_back(cascades::BestPlan{
      .plan = right_plan,
      .estimated_rows = std::numeric_limits<double>::infinity()});

  const std::vector<cascades::PlanAlternative> alternatives =
      rule->Apply(memo, logical.children[1], logical, children,
                  cascades::PhysicalProperties{}, rule_context);

  ASSERT_EQ(alternatives.size(), 1U);
  EXPECT_EQ(alternatives.front().estimated_rows,
            static_cast<double>(std::numeric_limits<size_t>::max()));
}

TEST_F(OptimizerTest, DirectOptimizeKeepsOrderByColumnsInScanProjection) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(
          setup, Schema("OrderProjT", {Column("c1", ValueType::kInt64),
                                       Column("c2", ValueType::kInt64),
                                       Column("c3", ValueType::kInt64)})));
  ASSERT_SUCCESS(
      tbl.Insert(setup.txn_, Row({Value(1), Value(2), Value(30)})).GetStatus());
  ASSERT_SUCCESS(
      tbl.Insert(setup.txn_, Row({Value(2), Value(4), Value(10)})).GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  QueryData q;
  q.from_ = {"OrderProjT"};
  q.select_ = {
      NamedExpression("c1", ColumnValueExp(ColumnName("OrderProjT", "c1")))};
  q.order_expressions_ = {ColumnValueExp(ColumnName("OrderProjT", "c3"))};
  q.order_ascending_ = {true};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  Executor exec = plan->EmitExecutor(ctx);
  Row row;
  std::vector<int64_t> out;
  while (exec->Next(&row)) {
    out.push_back(row[0].value.int_value);
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_EQ(out, (std::vector<int64_t>{2, 1}));
}

TEST_F(OptimizerTest, UnusedOuterJoinUniqueArmRejectsThrowingOnCondition) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, left_tbl,
      rs_->CreateTable(setup,
                       Schema("OJL", {Column("s", ValueType::kVarChar)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_tbl,
      rs_->CreateTable(
          setup,
          Schema("OJR", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey), false)})));
  ASSERT_SUCCESS(left_tbl.Insert(setup.txn_, Row({Value("abc")})).GetStatus());
  ASSERT_SUCCESS(right_tbl.Insert(setup.txn_, Row({Value(1)})).GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  QueryData q;
  q.from_ = {"OJL", "OJR"};
  q.select_ = {NamedExpression("s", ColumnValueExp(ColumnName("OJL", "s")))};
  q.outer_joins_.push_back(QueryData::OuterJoinEdge{
      .right_index = 1,
      .join_kind = 0,
      .on_condition = BinaryExpressionExp(
          ColumnValueExp(ColumnName("OJL", "s")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("OJR", "id")))});

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  std::ostringstream dumped;
  plan->Dump(dumped, 0);
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_NE(dumped.str().find("OJR"), std::string::npos);
}

TEST_F(OptimizerTest, ExpandSelectLiftedCteWithoutSchemaReturnsNotImplemented) {
  QueryData q;
  q.from_ = {"cte_leaf"};
  q.select_ = {NamedExpression("*", ColumnValueExp(ColumnName("", "*")))};
  q.lifted_ctes_.recursive.emplace("cte_leaf", RecursiveCteRef{});

  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<Plan> result = Optimizer::Optimize(q, ctx);
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_FALSE(result.HasValue());
  EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kNotImplemented);
}

TEST_F(OptimizerTest, OrderedUnionAllPropagatesCollationAndNullsFirst) {
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "set_operation") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);

  Schema schema("t", {Column("k", ValueType::kVarChar)});
  Plan leaf = std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  SortKey ci_key{.expression = ColumnValueExp(ColumnName("t", "k")),
                 .ascending = true,
                 .nulls_first = false,
                 .collation = Collation::kCaseInsensitive};
  Plan sorted_branch = MakeSortPlan(leaf, {ci_key}, 10.0, SortMemoryPolicy{});

  cascades::Memo memo;
  (void)memo.Build({"t1", "t2"});
  const cascades::GroupId g1 = memo.EnsureGroup({"t1"});
  const cascades::GroupId g2 = memo.EnsureGroup({"t2"});
  cascades::LogicalExpression logical{
      .operation = cascades::LogicalOperator::kUnionAll, .children = {g1, g2}};
  std::vector<cascades::BestPlan> children{
      cascades::BestPlan{.plan = sorted_branch, .estimated_rows = 10.0},
      cascades::BestPlan{.plan = sorted_branch, .estimated_rows = 10.0}};
  cascades::PhysicalProperties required;
  required.ordering = {ColumnName("t", "k")};
  required.sort_ascending = {true};
  required.sort_nulls_first = {false};
  required.collation = std::string(CollationName(Collation::kCaseInsensitive));

  const auto alts = rule->Apply(memo, g1, logical, children, required,
                                cascades::RuleContext{});

  ASSERT_EQ(alts.size(), 1U);
  auto set_op = std::dynamic_pointer_cast<SetOperationPlan>(alts.front().plan);
  ASSERT_NE(set_op, nullptr);
  ASSERT_EQ(set_op->OrderKeys().size(), 1U);
  EXPECT_EQ(set_op->OrderKeys()[0].collation, Collation::kCaseInsensitive);
  EXPECT_EQ(set_op->OrderKeys()[0].nulls_first, std::optional(false));
  EXPECT_EQ(set_op->OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_TRUE(set_op->IsOrderedBy({ColumnValueExp(ColumnName("t", "k"))},
                                  {true}, {false}));
}

TEST_F(OptimizerTest, EqualityPrefixIndexScanElidesOrderByIncludingPinnedKey) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(setup,
                       Schema("EqPrefT", {Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64)})));
  ASSERT_SUCCESS(rs_->CreateIndex(
      setup, "EqPrefT",
      IndexSchema("idx_ab", {0, 1}, {}, IndexMode::kNonUnique)));
  for (int64_t i = 0; i < 20; ++i) {
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_, Row({Value(int64_t{5}), Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());
  TransactionContext stat_ctx = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->RefreshStatistics(stat_ctx, "EqPrefT"));
  ASSERT_SUCCESS(stat_ctx.PreCommit());

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t, ctx.GetTable("EqPrefT"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        ctx.GetStats("EqPrefT"));
  const Index& idx = t->GetIndex(0);
  IndexScanPlan scan(*t, idx, *st, {Value(int64_t{5}), Value(int64_t{0})},
                     {Value(int64_t{5})}, true, nullptr,
                     {ColumnName("EqPrefT", "b")});
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_TRUE(
      scan.IsOrderedBy({ColumnValueExp(ColumnName("EqPrefT", "b"))}, {true}));
  EXPECT_TRUE(scan.IsOrderedBy({ColumnValueExp(ColumnName("EqPrefT", "a")),
                                ColumnValueExp(ColumnName("EqPrefT", "b"))},
                               {true, true}));
  EXPECT_TRUE(
      scan.IsOrderedBy({ColumnValueExp(ColumnName("EqPrefT", "a"))}, {true}));
}

TEST_F(OptimizerTest, IndexScanRejectsOverflowingInt64AffineMultiply) {
  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(setup,
                       Schema("AffMulT", {Column("k", ValueType::kInt64)})));
  ASSERT_SUCCESS(rs_->CreateIndex(
      setup, "AffMulT", IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(
      tbl.Insert(setup.txn_, Row({Value(int64_t{5000000000000000000LL})}))
          .GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t, ctx.GetTable("AffMulT"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        ctx.GetStats("AffMulT"));
  const Index& idx = t->GetIndex(0);
  IndexScanPlan scan(*t, idx, *st, {}, {}, true, nullptr,
                     {ColumnName("AffMulT", "k")});
  ASSERT_SUCCESS(ctx.PreCommit());

  Expression k_mul_2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("AffMulT", "k")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(int64_t{2})));
  Expression k_mul_neg1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("AffMulT", "k")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(int64_t{-1})));
  Expression k_mul_1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("AffMulT", "k")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(int64_t{1})));

  EXPECT_FALSE(scan.IsOrderedBy({k_mul_2}, {true}));
  EXPECT_FALSE(scan.IsOrderedBy({k_mul_neg1}, {false}));
  EXPECT_TRUE(scan.IsOrderedBy({k_mul_1}, {true}));
}

TEST_F(OptimizerTest, SnapshotProofScansRespectExplainFlagAndFkFastPath) {
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim,
        rs_->CreateTable(
            writer,
            Schema("Opt17Dim", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("label", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact_no_fk,
        rs_->CreateTable(
            writer,
            Schema("Opt17FactNoFk", {Column("id", ValueType::kInt64),
                                     Column("dim_id", ValueType::kInt64)})));
    Column fk_col("dim_id", ValueType::kInt64);
    fk_col.SetNotNull(true);
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact_fk,
        rs_->CreateTable(
            writer,
            Schema("Opt17FactFk", {Column("id", ValueType::kInt64), fk_col})));
    ASSERT_SUCCESS(
        rs_->SetTableForeignKeys(writer, "Opt17FactFk",
                                 {TableForeignKey{.name = {},
                                                  .child_columns = {"dim_id"},
                                                  .parent_table = "Opt17Dim",
                                                  .parent_columns = {"id"},
                                                  .enforced = true}}));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          dim.Insert(writer.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      ASSERT_SUCCESS(fact_no_fk.Insert(writer.txn_, Row({Value(i), Value(i)}))
                         .GetStatus());
      ASSERT_SUCCESS(
          fact_fk.Insert(writer.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  // Without FK and with allow_snapshot_proof_scans=false (EXPLAIN mode),
  // TryEliminateUnusedJoins must NOT scan tables or mark snapshot proof.
  {
    QueryData no_fk_query{
        {"Opt17FactNoFk", "Opt17Dim"},
        BinaryExpressionExp(
            ColumnValueExp(ColumnName("Opt17FactNoFk", "dim_id")),
            BinaryOperation::kEquals,
            ColumnValueExp(ColumnName("Opt17Dim", "id"))),
        {NamedExpression("id",
                         ColumnValueExp(ColumnName("Opt17FactNoFk", "id")))}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(no_fk_query.Rewrite(ctx));
    OptimizerOptions explain_opts = OptimizerOptions::Default();
    explain_opts.allow_snapshot_proof_scans = false;
    ASSIGN_OR_ASSERT_FAIL(Plan, plan,
                          Optimizer::Optimize(no_fk_query, ctx, explain_opts));
    ASSERT_SUCCESS(ctx.PreCommit());

    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_FALSE(plan->DependsOnSnapshotProof());
    EXPECT_NE(dump.str().find("Opt17Dim"), std::string::npos) << dump.str();
  }

  // With declared FK + NOT NULL, TryEliminateUnusedJoins eliminates the unused
  // dimension in O(1) without scanning even when
  // allow_snapshot_proof_scans=false, and keeps the plan cacheable
  // (DependsOnSnapshotProof() == false).
  {
    QueryData fk_query{
        {"Opt17FactFk", "Opt17Dim"},
        BinaryExpressionExp(ColumnValueExp(ColumnName("Opt17FactFk", "dim_id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("Opt17Dim", "id"))),
        {NamedExpression("id",
                         ColumnValueExp(ColumnName("Opt17FactFk", "id")))}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(fk_query.Rewrite(ctx));
    OptimizerOptions explain_opts = OptimizerOptions::Default();
    explain_opts.allow_snapshot_proof_scans = false;
    ASSIGN_OR_ASSERT_FAIL(Plan, plan,
                          Optimizer::Optimize(fk_query, ctx, explain_opts));
    ASSERT_SUCCESS(ctx.PreCommit());

    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_FALSE(plan->DependsOnSnapshotProof());
    EXPECT_EQ(dump.str().find("Opt17Dim"), std::string::npos) << dump.str();
  }
}

TEST_F(OptimizerTest, OptimizeGroupingForwardsOptimizerOptions) {
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(
            writer, Schema("Opt18Grouped", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 8; ++i) {
      ASSERT_SUCCESS(
          table.Insert(writer.txn_, Row({Value(i % 3), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    TransactionContext stat_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stat_ctx, "Opt18Grouped"));
    ASSERT_SUCCESS(stat_ctx.PreCommit());
  }
  QueryData core{
      {"Opt18Grouped"},
      nullptr,
      {NamedExpression("k", ColumnValueExp(ColumnName("Opt18Grouped", "k"))),
       NamedExpression("v", ColumnValueExp(ColumnName("Opt18Grouped", "v")))}};
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(core.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, input, Optimizer::Optimize(core, ctx));
  const std::vector<Expression> keys{ColumnValueExp("k")};
  const std::vector<NamedExpression> outputs{
      NamedExpression("k", ColumnValueExp("k")),
      NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("v")))};
  constexpr size_t kCustomBudgetBytes = size_t{32} << 10;
  OptimizerOptions custom_options = OptimizerOptions::Default();
  custom_options.operator_memory_budget_bytes = kCustomBudgetBytes;

  ASSIGN_OR_ASSERT_FAIL(
      Plan, default_plan,
      Optimizer::OptimizeGrouping(core, input, keys, outputs, ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, custom_plan,
                        Optimizer::OptimizeGrouping(core, input, keys, outputs,
                                                    ctx, custom_options));
  ASSERT_SUCCESS(ctx.PreCommit());

  const auto* default_proj =
      dynamic_cast<const ProjectionPlan*>(default_plan.get());
  ASSERT_NE(default_proj, nullptr);
  const auto* default_agg =
      dynamic_cast<const AggregationPlan*>(default_proj->GetSource().get());
  ASSERT_NE(default_agg, nullptr);
  const auto* custom_proj =
      dynamic_cast<const ProjectionPlan*>(custom_plan.get());
  ASSERT_NE(custom_proj, nullptr);
  const auto* custom_agg =
      dynamic_cast<const AggregationPlan*>(custom_proj->GetSource().get());
  ASSERT_NE(custom_agg, nullptr);
  EXPECT_NE(default_agg->Memory().memory_budget_bytes, kCustomBudgetBytes);
  EXPECT_EQ(custom_agg->Memory().memory_budget_bytes, kCustomBudgetBytes);
}

TEST_F(OptimizerTest, UnstattedEquiJoinPrefersHashJoinOverMergeJoin) {
  {
    Schema left_sc("OptUnstattedLeft", {Column("k", ValueType::kInt64),
                                        Column("v", ValueType::kInt64)});
    Schema right_sc("OptUnstattedRight", {Column("k", ValueType::kInt64),
                                          Column("w", ValueType::kInt64)});
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_TRUE(rs_->CreateTable(ctx, left_sc).HasValue());
    ASSERT_TRUE(rs_->CreateTable(ctx, right_sc).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  QueryData q{
      {"OptUnstattedLeft", "OptUnstattedRight"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("OptUnstattedLeft", "k")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("OptUnstattedRight", "k"))),
      {NamedExpression("k",
                       ColumnValueExp(ColumnName("OptUnstattedLeft", "k"))),
       NamedExpression("v",
                       ColumnValueExp(ColumnName("OptUnstattedLeft", "v"))),
       NamedExpression("w",
                       ColumnValueExp(ColumnName("OptUnstattedRight", "w")))}};
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(q.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  ASSERT_SUCCESS(ctx.PreCommit());

  std::ostringstream os;
  plan->Dump(os, 0);
  const std::string dumped = os.str();
  EXPECT_NE(dumped.find("Hash Join"), std::string::npos) << dumped;
  EXPECT_EQ(dumped.find("MergeJoin"), std::string::npos) << dumped;
}

TEST_F(OptimizerTest, ForeignKeyJoinEliminationChecksCatalogTableNotAlias) {
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim_tbl,
        rs_->CreateTable(
            writer,
            Schema("R7Dim", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey))})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, other_tbl,
        rs_->CreateTable(
            writer,
            Schema("R7Other", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey))})));
    (void)other_tbl;
    Column fk_col("id", ValueType::kInt64);
    fk_col.SetNotNull(true);
    ASSIGN_OR_ASSERT_FAIL(Table, fact_tbl,
                          rs_->CreateTable(writer, Schema("R7Fact", {fk_col})));
    ASSERT_SUCCESS(
        rs_->SetTableForeignKeys(writer, "R7Fact",
                                 {TableForeignKey{.name = {},
                                                  .child_columns = {"id"},
                                                  .parent_table = "R7Dim",
                                                  .parent_columns = {"id"},
                                                  .enforced = true}}));
    ASSERT_TRUE(
        dim_tbl.Insert(writer.txn_, Row({Value(int64_t{1})})).HasValue());
    ASSERT_TRUE(
        fact_tbl.Insert(writer.txn_, Row({Value(int64_t{1})})).HasValue());
    ASSERT_SUCCESS(writer.PreCommit());
  }

  // R7: fact JOIN other AS R7Dim must NOT eliminate other even though its
  // alias matches the FK target table name R7Dim.
  {
    QueryData aliased_other{
        {"R7Fact", "R7Dim"},
        BinaryExpressionExp(ColumnValueExp(ColumnName("R7Fact", "id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("R7Dim", "id"))),
        {NamedExpression("id", ColumnValueExp(ColumnName("R7Fact", "id")))}};
    aliased_other.aliases_["R7Dim"] = "R7Other";
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(aliased_other.Rewrite(ctx));
    OptimizerOptions opts = OptimizerOptions::Default();
    opts.allow_snapshot_proof_scans = false;
    ASSIGN_OR_ASSERT_FAIL(Plan, plan,
                          Optimizer::Optimize(aliased_other, ctx, opts));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("R7Other"), std::string::npos) << dump.str();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Positive case: fact JOIN R7Dim AS d CAN eliminate R7Dim via catalog name.
  {
    QueryData real_fk{
        {"R7Fact", "d"},
        BinaryExpressionExp(ColumnValueExp(ColumnName("R7Fact", "id")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("d", "id"))),
        {NamedExpression("id", ColumnValueExp(ColumnName("R7Fact", "id")))}};
    real_fk.aliases_["d"] = "R7Dim";
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(real_fk.Rewrite(ctx));
    OptimizerOptions opts = OptimizerOptions::Default();
    opts.allow_snapshot_proof_scans = false;
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(real_fk, ctx, opts));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_EQ(dump.str().find("R7Dim"), std::string::npos) << dump.str();
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, P0Section2FingerprintInListDoubleOrderAndTryBuild64) {
  // 1. Fingerprint separates LEFT vs CROSS UNNEST and column collation/sign.
  {
    cascades::LogicalExpression u_cross;
    u_cross.operation = cascades::LogicalOperator::kUnnest;
    u_cross.join_type = 0;
    cascades::LogicalExpression u_left = u_cross;
    u_left.join_type = 1;
    EXPECT_NE(u_cross.Fingerprint(), u_left.Fingerprint());

    Column signed_col("k", ValueType::kInt64);
    Column unsigned_col("k", ValueType::kInt64);
    unsigned_col.SetUnsigned(true);
    cascades::LogicalExpression e_signed;
    e_signed.operation = cascades::LogicalOperator::kValues;
    e_signed.output_schema = Schema("s", {signed_col});
    cascades::LogicalExpression e_unsigned = e_signed;
    e_unsigned.output_schema = Schema("s", {unsigned_col});
    EXPECT_NE(e_signed.Fingerprint(), e_unsigned.Fingerprint());

    Column bin_col("s", ValueType::kVarChar);
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(2);
    cascades::LogicalExpression e_bin;
    e_bin.operation = cascades::LogicalOperator::kValues;
    e_bin.output_schema = Schema("s", {bin_col});
    cascades::LogicalExpression e_ci = e_bin;
    e_ci.output_schema = Schema("s", {ci_col});
    EXPECT_NE(e_bin.Fingerprint(), e_ci.Fingerprint());
  }

  // 2. SimplifyFilter: k NOT IN (1, 1) AND k IN (1, 2) must NOT fold to FALSE.
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(writer,
                         Schema("P02In", {Column("k", ValueType::kInt64)})));
    ASSERT_TRUE(tbl.Insert(writer.txn_, Row({Value(int64_t{1})})).HasValue());
    ASSERT_TRUE(tbl.Insert(writer.txn_, Row({Value(int64_t{2})})).HasValue());
    ASSERT_SUCCESS(writer.PreCommit());

    const Expression col = ColumnValueExp(ColumnName("P02In", "k"));
    const Expression not_in_11 = UnaryExpressionExp(
        InExpressionExp(col, {ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{1}))}),
        UnaryOperation::kNot);
    const Expression in_12 =
        InExpressionExp(col, {ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{2}))});
    QueryData q{{"P02In"},
                BinaryExpressionExp(not_in_11, BinaryOperation::kAnd, in_12),
                {NamedExpression("k", col)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    std::vector<Value> vals;
    while (exec->Next(&row, nullptr)) {
      vals.push_back(row[0]);
      row = Row();
    }
    ASSERT_EQ(vals.size(), 1U);
    EXPECT_EQ(vals[0], Value(int64_t{2}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 3. 63-table TryBuild succeeds; 64-table query returns clean Status error.
  {
    std::vector<std::string> rels63;
    rels63.reserve(63);
    for (int i = 0; i < 63; ++i) {
      rels63.push_back("r" + std::to_string(i));
    }
    cascades::Memo m63;
    EXPECT_TRUE(m63.TryBuild(rels63).HasValue());

    QueryData big;
    for (int i = 0; i < 64; ++i) {
      const std::string alias = "t" + std::to_string(i);
      big.from_.push_back(alias);
      big.aliases_[alias] = "Sc1";
    }
    big.select_ = {
        NamedExpression("c1", ColumnValueExp(ColumnName("t0", "c1")))};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(big.Rewrite(ctx));
    const auto res = Optimizer::Optimize(big, ctx);
    EXPECT_TRUE(res.HasValue());
    ASSERT_NE(res.Value(), nullptr);
    EXPECT_EQ(res.Value()->GetSchema().ColumnCount(), 1U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 4. Fingerprint separates column type and LIMIT WITH TIES.
  {
    Column s_plain("s", ValueType::kVarChar);
    cascades::LogicalExpression e_plain;
    e_plain.operation = cascades::LogicalOperator::kValues;
    e_plain.output_schema = Schema("s", {s_plain});

    Column iv_col("s", ValueType::kInterval);
    cascades::LogicalExpression e_iv = e_plain;
    e_iv.output_schema = Schema("s", {iv_col});
    EXPECT_NE(e_plain.Fingerprint(), e_iv.Fingerprint());

    cascades::LogicalExpression lim_plain;
    lim_plain.operation = cascades::LogicalOperator::kLimit;
    lim_plain.limit_count = 5;
    lim_plain.with_ties = false;
    cascades::LogicalExpression lim_ties = lim_plain;
    lim_ties.with_ties = true;
    EXPECT_NE(lim_plain.Fingerprint(), lim_ties.Fingerprint());
  }

  // 5. SimplifyFilter must NOT fold throwing (1/0) IN/NOT IN to FALSE.
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(writer,
                         Schema("P02Throw", {Column("k", ValueType::kInt64)})));
    ASSERT_TRUE(tbl.Insert(writer.txn_, Row({Value(int64_t{0})})).HasValue());
    ASSERT_SUCCESS(writer.PreCommit());

    const Expression col = ColumnValueExp(ColumnName("P02Throw", "k"));
    const Expression div0 = BinaryExpressionExp(
        ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide, col);
    const Expression in1 =
        InExpressionExp(div0, {ConstantValueExp(Value(int64_t{1}))});
    const Expression not_in1 = UnaryExpressionExp(in1, UnaryOperation::kNot);
    QueryData q{{"P02Throw"},
                BinaryExpressionExp(in1, BinaryOperation::kAnd, not_in1),
                {NamedExpression("k", col)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    EXPECT_FALSE(exec->Next(&row, nullptr));
    EXPECT_NE(exec->GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, DependsOnClusteredOrderPropagatesThroughAllWrappers) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats, rs_->GetStatistics(ctx, "Sc1"));

  auto leaf = std::make_shared<FullScanPlan>(tbl, stats);
  leaf->MarkDependsOnSnapshotProof();
  ASSERT_TRUE(leaf->DependsOnClusteredOrder());

  auto distinct = std::make_shared<DistinctPlan>(leaf);
  EXPECT_TRUE(distinct->DependsOnClusteredOrder());

  auto sort_distinct = std::make_shared<SortDistinctPlan>(leaf);
  EXPECT_TRUE(sort_distinct->DependsOnClusteredOrder());

  auto agg = std::make_shared<HashAggregatePlan>(
      leaf, std::vector<NamedExpression>{NamedExpression(
                "cnt", AggregateExpressionExp(AggregationType::kCount,
                                              ConstantValueExp(Value(1))))});
  EXPECT_TRUE(agg->DependsOnClusteredOrder());

  TableSampleSpec spec;
  spec.method = TableSampleMethod::kSystem;
  spec.unit = TableSampleUnit::kPercent;
  spec.size = ConstantValueExp(Value(100));
  auto sample = std::make_shared<SamplePlan>(leaf, std::move(spec));
  EXPECT_TRUE(sample->DependsOnClusteredOrder());

  auto empty = std::make_shared<EmptyPlan>(leaf);
  EXPECT_TRUE(empty->DependsOnClusteredOrder());

  ASSERT_SUCCESS(ctx.PreCommit());
}

namespace {

std::vector<Row> ExecSqlRows(Database& db, std::string_view sql) {
  SqlEngine engine(db);
  TransactionContext ctx = db.BeginContext();
  auto res = engine.Execute(ctx, sql);
  EXPECT_TRUE(res.HasValue()) << sql << " err=" << engine.LastError();
  if (!res.HasValue()) {
    (void)ctx.Abort();
    return {};
  }
  QueryResult qr = res.MoveValue();
  std::vector<Row> rows = qr.Collect();
  EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
  EXPECT_EQ(ctx.PreCommit(), Status::kSuccess) << sql;
  return rows;
}

std::string ExecSqlExplain(Database& db, std::string_view sql) {
  const std::vector<Row> rows = ExecSqlRows(db, sql);
  std::string out;
  for (const Row& r : rows) {
    if (r.Count() == 1 && r[0].type == ValueType::kVarChar && !r[0].IsNull()) {
      out += r[0].value.varchar_value;
    } else {
      out += r.ToString();
    }
    out.push_back('\n');
  }
  return out;
}

Status ExecSqlStatus(Database& db, std::string_view sql,
                     std::string* err_out = nullptr) {
  SqlEngine engine(db);
  TransactionContext ctx = db.BeginContext();
  auto res = engine.Execute(ctx, sql);
  if (!res.HasValue()) {
    if (err_out != nullptr) {
      *err_out = engine.LastError().empty()
                     ? std::string(res.GetStatus().GetMessage())
                     : engine.LastError();
    }
    (void)ctx.Abort();
    return res.GetStatus();
  }
  QueryResult qr = res.MoveValue();
  (void)qr.Collect();
  const Status st = qr.GetStatus();
  if (st != Status::kSuccess && err_out != nullptr) {
    *err_out = std::string(st.GetMessage());
  }
  (void)ctx.Abort();
  return st;
}

}  // namespace

TEST_F(OptimizerTest, DefaultRuleSetQ7AndQ19CrossTableOrEnvelopesRealSql) {
  ExecSqlRows(*rs_,
              "CREATE TABLE q7_nation (n_nationkey INT64, n_name STRING(MAX))");
  ExecSqlRows(*rs_, "CREATE TABLE q7_ship (s_nk INT64, c_nk INT64, vol INT64)");
  for (int i = 0; i < 20; ++i) {
    const std::string name =
        i == 1 ? "FRANCE" : (i == 2 ? "GERMANY" : "OTHER_" + std::to_string(i));
    ExecSqlRows(*rs_, "INSERT INTO q7_nation VALUES (" + std::to_string(i) +
                          ", '" + name + "')");
  }
  ExecSqlRows(*rs_, "INSERT INTO q7_nation VALUES (99, NULL)");
  ExecSqlRows(*rs_,
              "INSERT INTO q7_ship VALUES (1, 2, 10), (2, 1, 20), (1, 1, 30), "
              "(2, 2, 40), (1, 3, 50), (1, 99, 60), (99, 2, 70)");
  ExecSqlRows(*rs_, "ANALYZE q7_nation");
  ExecSqlRows(*rs_, "ANALYZE q7_ship");

  const std::string q7_sql =
      "SELECT n1.n_name, n2.n_name, SUM(s.vol) "
      "FROM q7_ship s, q7_nation n1, q7_nation n2 "
      "WHERE s.s_nk = n1.n_nationkey AND s.c_nk = n2.n_nationkey "
      "AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') "
      "  OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) "
      "GROUP BY n1.n_name, n2.n_name ORDER BY n1.n_name, n2.n_name";
  const std::string q7_plan = ExecSqlExplain(*rs_, "EXPLAIN " + q7_sql);
  const std::vector<Row> q7_rows = ExecSqlRows(*rs_, q7_sql);

  // The cross-table OR residual is either printed as a Selection above the join
  // or absorbed directly into BatchNestedLoopJoin(n1, n2) (whose duplicate
  // Selection is then dropped by R3); q7_rows below verifies it rejects (1, 1)
  // and (2, 2).
  const bool bnl_absorbed =
      q7_plan.find("BatchNestedLoopJoin") != std::string::npos;
  if (!bnl_absorbed) {
    EXPECT_NE(q7_plan.find("n1.n_name = \"FRANCE\""), std::string::npos)
        << q7_plan;
    EXPECT_NE(q7_plan.find("n2.n_name = \"GERMANY\""), std::string::npos)
        << q7_plan;
  }
  // Both nation scans (n1 and n2) must carry a single-table OR envelope
  // (FRANCE/GERMANY), not scan all 21 rows unfiltered into the join.
  const std::string n1_env =
      "((q7_nation.n_name = \"FRANCE\") OR (q7_nation.n_name = \"GERMANY\"))";
  const std::string n1_env_rev =
      "((q7_nation.n_name = \"GERMANY\") OR (q7_nation.n_name = \"FRANCE\"))";
  size_t q7_env_lines = 0;
  {
    std::istringstream q7_iss(q7_plan);
    std::string line;
    while (std::getline(q7_iss, line)) {
      if (line.find("Selection:") != std::string::npos &&
          (line.find(n1_env) != std::string::npos ||
           line.find(n1_env_rev) != std::string::npos ||
           line.find("q7_nation.n_name IN (") != std::string::npos)) {
        ++q7_env_lines;
      }
    }
  }
  EXPECT_GE(q7_env_lines, 2U) << q7_plan;
  ASSERT_EQ(q7_rows.size(), 2U);
  EXPECT_EQ(q7_rows[0][0].value.varchar_value, "FRANCE");
  EXPECT_EQ(q7_rows[0][1].value.varchar_value, "GERMANY");
  EXPECT_EQ(q7_rows[0][2].AsInt64(), 10);
  EXPECT_EQ(q7_rows[1][0].value.varchar_value, "GERMANY");
  EXPECT_EQ(q7_rows[1][1].value.varchar_value, "FRANCE");
  EXPECT_EQ(q7_rows[1][2].AsInt64(), 20);

  ExecSqlRows(*rs_,
              "CREATE TABLE q19_part (p_partkey INT64, p_brand STRING(MAX), "
              "p_container STRING(MAX), p_size INT64)");
  ExecSqlRows(*rs_,
              "CREATE TABLE q19_line (l_partkey INT64, l_quantity NUMERIC, "
              "l_shipmode STRING(MAX), l_price INT64)");
  for (int i = 1; i <= 30; ++i) {
    if (i == 1) {
      ExecSqlRows(*rs_,
                  "INSERT INTO q19_part VALUES (1, 'Brand#12', 'SM CASE', 3)");
    } else if (i == 2) {
      ExecSqlRows(*rs_,
                  "INSERT INTO q19_part VALUES (2, 'Brand#23', 'MED BAG', 7)");
    } else if (i == 3) {
      ExecSqlRows(*rs_,
                  "INSERT INTO q19_part VALUES (3, 'Brand#34', 'LG CASE', 12)");
    } else {
      ExecSqlRows(*rs_, "INSERT INTO q19_part VALUES (" + std::to_string(i) +
                            ", 'Brand#99', 'WRAP BOX', 2)");
    }
  }
  ExecSqlRows(*rs_, "INSERT INTO q19_part VALUES (31, NULL, 'SM CASE', 3)");
  ExecSqlRows(*rs_,
              "INSERT INTO q19_line VALUES "
              "(1, NUMERIC '5', 'AIR', 100), "
              "(1, NUMERIC '25', 'AIR', 999), "
              "(2, NUMERIC '15', 'AIR REG', 200), "
              "(3, NUMERIC '25', 'AIR', 300), "
              "(4, NUMERIC '5', 'AIR', 888), "
              "(31, NUMERIC '5', 'AIR', 777), "
              "(1, NULL, 'AIR', 666)");
  ExecSqlRows(*rs_, "ANALYZE q19_part");
  ExecSqlRows(*rs_, "ANALYZE q19_line");

  for (const bool outer_eq : {true, false}) {
    SCOPED_TRACE(outer_eq ? "with outer eq" : "without outer eq");
    const std::string eq_prefix =
        outer_eq ? "p_partkey = l_partkey AND (" : "(";
    const std::string branch_eq = outer_eq ? "" : "p_partkey = l_partkey AND ";
    const std::string q19_sql =
        "SELECT SUM(l_price), COUNT(*) FROM q19_line, q19_part WHERE " +
        eq_prefix + "(" + branch_eq +
        "p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX') "
        "AND l_quantity >= 1 AND l_quantity <= 1 + 10 "
        "AND p_size BETWEEN 1 AND 5 AND l_shipmode IN ('AIR', 'AIR REG')) "
        "OR (" +
        branch_eq +
        "p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'MED BOX') "
        "AND l_quantity >= 10 AND l_quantity <= 10 + 10 "
        "AND p_size BETWEEN 1 AND 10 AND l_shipmode IN ('AIR', 'AIR REG')) "
        "OR (" +
        branch_eq +
        "p_brand = 'Brand#34' AND p_container IN ('LG CASE', 'LG BOX') "
        "AND l_quantity >= 20 AND l_quantity <= 20 + 10 "
        "AND p_size BETWEEN 1 AND 15 AND l_shipmode IN ('AIR', 'AIR REG')))";
    const std::string q19_plan = ExecSqlExplain(*rs_, "EXPLAIN " + q19_sql);
    const std::vector<Row> q19_rows = ExecSqlRows(*rs_, q19_sql);

    EXPECT_NE(q19_plan.find("HashJoin"), std::string::npos) << q19_plan;
    // Count Selection lines referencing Brand#12: must appear both on the
    // pushed part scan envelope and on the cross-table join residual.
    size_t brand_lines = 0;
    size_t qty_lines = 0;
    std::istringstream iss(q19_plan);
    std::string line;
    while (std::getline(iss, line)) {
      if (line.find("Selection:") != std::string::npos &&
          line.find("Brand#12") != std::string::npos &&
          line.find("l_quantity") == std::string::npos) {
        ++brand_lines;
      }
      if (line.find("Selection:") != std::string::npos &&
          line.find("l_quantity") != std::string::npos &&
          line.find("Brand#12") == std::string::npos) {
        ++qty_lines;
      }
    }
    EXPECT_GE(brand_lines, 1U) << q19_plan;
    EXPECT_GE(qty_lines, 1U) << q19_plan;
    ASSERT_EQ(q19_rows.size(), 1U);
    EXPECT_EQ(q19_rows[0][0].AsInt64(), 600);
    EXPECT_EQ(q19_rows[0][1].AsInt64(), 3);
  }
}

TEST_F(OptimizerTest, CrossTableOrEnvelopeGuardsNaNVolatileThrowAndLeftJoin) {
  ExecSqlRows(*rs_, "CREATE TABLE or_l (k INT64, x INT64, d FLOAT64)");
  ExecSqlRows(*rs_, "CREATE TABLE or_r (k INT64, y INT64, d FLOAT64)");
  ExecSqlRows(*rs_,
              "INSERT INTO or_l VALUES (1, 1, 1.0), (2, 2, CAST('NaN' AS "
              "FLOAT64)), (3, 0, 3.0)");
  ExecSqlRows(*rs_, "INSERT INTO or_r VALUES (1, 10, 1.0), (2, 20, 2.0)");
  ExecSqlRows(*rs_, "ANALYZE or_l");
  ExecSqlRows(*rs_, "ANALYZE or_r");

  const std::vector<Row> nan_rows = ExecSqlRows(
      *rs_,
      "SELECT or_l.k FROM or_l JOIN or_r ON or_l.k = or_r.k "
      "WHERE (or_l.d > 0.0 AND or_r.y = 10) OR (or_l.d > 0.0 AND or_r.y = 20)");
  ASSERT_EQ(nan_rows.size(), 1U);
  EXPECT_EQ(nan_rows[0][0].AsInt64(), 1);

  // LEFT JOIN must not push an OR envelope onto the null-supplying right side.
  const std::vector<Row> lj_rows = ExecSqlRows(
      *rs_,
      "SELECT or_l.k, or_r.y FROM or_l LEFT JOIN or_r ON or_l.k = or_r.k "
      "WHERE (or_l.x = 1 AND or_r.y = 10) OR (or_l.x = 0 AND or_r.y IS NULL) "
      "ORDER BY or_l.k");
  ASSERT_EQ(lj_rows.size(), 2U);
  EXPECT_EQ(lj_rows[0][0].AsInt64(), 1);
  EXPECT_EQ(lj_rows[0][1].AsInt64(), 10);
  EXPECT_EQ(lj_rows[1][0].AsInt64(), 3);
  EXPECT_TRUE(lj_rows[1][1].IsNull());

  const std::string lj_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT or_l.k FROM or_l LEFT JOIN or_r ON or_l.k = or_r.k "
      "WHERE (or_l.x = 1 AND or_r.y = 10) OR (or_l.x = 2 AND or_r.y IS NULL)");
  // Single-table or_r envelope containing IS NULL must not be pushed under
  // LEFT JOIN (that would turn matched row k=2,y=20 into unmatched NULL!).
  const std::vector<Row> lj_trap = ExecSqlRows(
      *rs_,
      "SELECT or_l.k FROM or_l LEFT JOIN or_r ON or_l.k = or_r.k "
      "WHERE (or_l.x = 1 AND or_r.y = 10) OR (or_l.x = 2 AND or_r.y IS NULL)");
  ASSERT_EQ(lj_trap.size(), 1U) << lj_plan;
  EXPECT_EQ(lj_trap[0][0].AsInt64(), 1);

  // Volatile RAND() and potentially-throwing DIV(1, x) must not extract a
  // single-table scan envelope.
  const std::string vol_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT or_l.k FROM or_l JOIN or_r ON or_l.k = or_r.k "
      "WHERE (or_l.x = 1 AND or_r.y = 10 AND RAND() >= 0.0) "
      "   OR (or_l.x = 2 AND or_r.y = 20)");
  EXPECT_EQ(vol_plan.find("((or_l.x = 1) OR (or_l.x = 2))"), std::string::npos)
      << vol_plan;

  const std::string div_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT or_l.k FROM or_l JOIN or_r ON or_l.k = or_r.k "
      "WHERE (DIV(10, or_l.x) = 10 AND or_r.y = 10) "
      "   OR (or_l.x = 2 AND or_r.y = 20)");
  EXPECT_EQ(div_plan.find("((or_r.y = 10) OR (or_r.y = 20))"),
            std::string::npos)
      << div_plan;
}

TEST_F(OptimizerTest, WindowHaloTopNFiresOnPrimaryKeyAndSkipsTiedKeyRealSql) {
  ExecSqlRows(*rs_, "CREATE TABLE wh_u (id INT64 PRIMARY KEY, val INT64)");
  ExecSqlRows(*rs_, "CREATE TABLE wh_dup (id INT64, val INT64)");
  for (int i = 0; i < 40; ++i) {
    ExecSqlRows(*rs_, "INSERT INTO wh_u VALUES (" + std::to_string(i) + ", " +
                          std::to_string(i * 3) + ")");
    ExecSqlRows(*rs_, "INSERT INTO wh_dup VALUES (" + std::to_string(i / 2) +
                          ", " + std::to_string(i * 3) + ")");
  }
  ExecSqlRows(*rs_, "ANALYZE wh_u");
  ExecSqlRows(*rs_, "ANALYZE wh_dup");

  const std::string pk_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT id, AVG(val) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING "
      "AND 3 FOLLOWING) FROM wh_u ORDER BY id LIMIT 8 OFFSET 10");
  const std::string dup_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT id, AVG(val) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING "
      "AND 3 FOLLOWING) FROM wh_dup ORDER BY id LIMIT 8 OFFSET 10");

  EXPECT_NE(pk_plan.find("rbo:simplify_and_schedule_windows"),
            std::string::npos)
      << pk_plan;
  EXPECT_NE(pk_plan.find("Limit: 13 offset 8"), std::string::npos) << pk_plan;
  EXPECT_EQ(dup_plan.find("rbo:simplify_and_schedule_windows"),
            std::string::npos)
      << dup_plan;
  EXPECT_EQ(dup_plan.find("Limit: 13 offset 8"), std::string::npos) << dup_plan;
}

TEST_F(OptimizerTest, IndexJoinPreservesUnpushedSelectionAndGuardsCycles) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t2, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, s1,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, s2,
                        ctx.GetStats("Sc2"));
  const cascades::ImplementationRule* idx_rule = nullptr;
  for (const auto& r : DefaultImplementationRules().Rules()) {
    if (r.Name() == "index_join") {
      idx_rule = &r;
      break;
    }
  }
  ASSERT_NE(idx_rule, nullptr);
  cascades::RuleContext rc;
  rc.transaction = &ctx;
  rc.tables = {{"Sc1", t1}, {"Sc2", t2}};
  rc.statistics = {{"Sc1", s1}, {"Sc2", s2}};

  cascades::Memo memo;
  (void)memo.Build({"Sc1", "Sc2"});
  const cascades::GroupId g1 = memo.EnsureGroup({"Sc1"});
  const cascades::GroupId g2 = memo.EnsureGroup({"Sc2"});
  const cascades::GroupId g2_sel =
      memo.EnsureDerivedGroup({"Sc2"}, "unpushed_sel");
  const Expression unpushed = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2", "d3")), BinaryOperation::kEquals,
      ConstantValueExp(Value(std::string("d3-7"))));
  ASSERT_TRUE(memo.AddExpression(
      g2_sel, cascades::LogicalExpression{
                  .operation = cascades::LogicalOperator::kSelection,
                  .children = {g2},
                  .predicate = unpushed}));
  const cascades::GroupId gj = memo.EnsureDerivedGroup({"Sc1", "Sc2"}, "ij");
  const cascades::LogicalExpression join_le{
      .operation = cascades::LogicalOperator::kJoin,
      .children = {g1, g2_sel},
      .predicate = BinaryExpressionExp(
          ColumnValueExp(ColumnName("Sc1", "c1")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("Sc2", "d1")))};
  Plan p1 = std::make_shared<FullScanPlan>(*t1, *s1);
  Plan p2 = std::make_shared<SelectionPlan>(
      std::make_shared<FullScanPlan>(*t2, *s2), unpushed, *s2);
  const auto alts =
      idx_rule->Apply(memo, gj, join_le,
                      {cascades::BestPlan{.plan = p1, .estimated_rows = 10.0},
                       cascades::BestPlan{.plan = p2, .estimated_rows = 20.0}},
                      cascades::PhysicalProperties{}, rc);

  ASSERT_FALSE(alts.empty());
  for (const auto& alt : alts) {
    Executor exec = alt.plan->EmitExecutor(ctx);
    ASSERT_EQ(exec->GetStatus(), Status::kSuccess);
    size_t count = 0;
    Row row;
    while (exec->Next(&row, nullptr)) {
      EXPECT_EQ(row[0].AsInt64() % 10, 7);
      ++count;
    }
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(count, 10U);
  }

  // Mutual kSelection cycle with no kScan leaf must terminate and return {}.
  const cascades::GroupId cyc_a = memo.EnsureDerivedGroup({"Sc2"}, "cyc_a");
  const cascades::GroupId cyc_b = memo.EnsureDerivedGroup({"Sc2"}, "cyc_b");
  ASSERT_TRUE(memo.AddExpression(
      cyc_a, cascades::LogicalExpression{
                 .operation = cascades::LogicalOperator::kSelection,
                 .children = {cyc_b},
                 .predicate = unpushed}));
  ASSERT_TRUE(memo.AddExpression(
      cyc_b, cascades::LogicalExpression{
                 .operation = cascades::LogicalOperator::kSelection,
                 .children = {cyc_a},
                 .predicate = unpushed}));
  cascades::LogicalExpression cyc_join = join_le;
  cyc_join.children = {g1, cyc_a};
  const auto cyc_alts =
      idx_rule->Apply(memo, gj, cyc_join,
                      {cascades::BestPlan{.plan = p1, .estimated_rows = 10.0},
                       cascades::BestPlan{.plan = p2, .estimated_rows = 20.0}},
                      cascades::PhysicalProperties{}, rc);
  EXPECT_TRUE(cyc_alts.empty());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, RightSemiOfferedAlongsideSemiReductionAndUsesBudget) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, small,
        rs_->CreateTable(setup,
                         Schema("RsSmall", {Column("k", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, big,
        rs_->CreateTable(setup,
                         Schema("RsBig", {Column("k", ValueType::kInt64)})));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(small.Insert(setup.txn_, Row({Value(i)})).GetStatus());
    }
    for (int i = 0; i < 600; ++i) {
      ASSERT_SUCCESS(big.Insert(setup.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    TransactionContext st = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st, "RsSmall"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st, "RsBig"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, ctx.GetTable("RsSmall"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("RsBig"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ss,
                        ctx.GetStats("RsSmall"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                        ctx.GetStats("RsBig"));
  Plan ps = std::make_shared<FullScanPlan>(*ts, *ss);
  Plan pb = std::make_shared<FullScanPlan>(*tb, *sb);
  const cascades::ImplementationRule* semi_rule = nullptr;
  for (const auto& r : DefaultImplementationRules().Rules()) {
    if (r.Name() == "hash_join") {
      semi_rule = &r;
      break;
    }
  }
  ASSERT_NE(semi_rule, nullptr);
  cascades::Memo memo;
  (void)memo.Build({"RsSmall", "RsBig"});
  const cascades::GroupId gs = memo.EnsureGroup({"RsSmall"});
  const cascades::GroupId gb = memo.EnsureGroup({"RsBig"});
  const cascades::GroupId gj =
      memo.EnsureDerivedGroup({"RsSmall", "RsBig"}, "sj");
  const cascades::LogicalExpression le{
      .operation = cascades::LogicalOperator::kSemiJoin,
      .children = {gs, gb},
      .predicate = BinaryExpressionExp(
          ColumnValueExp(ColumnName("RsSmall", "k")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("RsBig", "k")))};

  auto run_budget = [&](size_t budget) {
    cascades::RuleContext rc;
    rc.transaction = &ctx;
    rc.tables = {{"RsSmall", ts}, {"RsBig", tb}};
    rc.statistics = {{"RsSmall", ss}, {"RsBig", sb}};
    rc.operator_memory_budget_bytes = budget;
    return semi_rule->Apply(
        memo, gj, le,
        {cascades::BestPlan{.plan = ps, .estimated_rows = 1000.0},
         cascades::BestPlan{.plan = pb, .estimated_rows = 200000.0}},
        cascades::PhysicalProperties{}, rc);
  };
  const auto tight = run_budget(size_t{1024});
  const auto roomy = run_budget(size_t{1} << 20);

  auto left_build_cost = [](const std::vector<cascades::PlanAlternative>& as)
      -> std::optional<double> {
    for (const auto& a : as) {
      if (const auto* pp = dynamic_cast<const ProductPlan*>(a.plan.get());
          pp != nullptr && pp->BuildLeft()) {
        return a.local_cost;
      }
    }
    return std::nullopt;
  };
  const auto tight_cost = left_build_cost(tight);
  const auto roomy_cost = left_build_cost(roomy);
  ASSERT_TRUE(tight_cost.has_value());
  ASSERT_TRUE(roomy_cost.has_value());
  EXPECT_GT(*tight_cost, *roomy_cost);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, UnusedJoinEliminationRespectsHavingAndFilterValueCtx) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim,
        rs_->CreateTable(
            setup, Schema("JeDim", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("w", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        rs_->CreateTable(setup,
                         Schema("JeFact", {Column("id", ValueType::kInt64),
                                           Column("did", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        dim.Insert(setup.txn_, Row({Value(1), Value(5)})).GetStatus());
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(10), Value(1)})).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  QueryData q{
      {"JeFact", "JeDim"},
      nullptr,
      {NamedExpression("id", ColumnValueExp(ColumnName("JeFact", "id")))}};
  QueryData::OuterJoinEdge edge;
  edge.right_index = 1;
  edge.join_kind = 0;
  edge.on_condition = BinaryExpressionExp(
      ColumnValueExp(ColumnName("JeFact", "did")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("JeDim", "id")));
  q.outer_joins_.push_back(edge);
  q.having_ = BinaryExpressionExp(ColumnValueExp(ColumnName("JeDim", "w")),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0})));
  ASSERT_SUCCESS(q.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("JeDim"), std::string::npos) << dump.str();

  // Custom opts.expression_rules must filter out predicate-only rules in
  // SELECT / ORDER BY so `NULL LIKE '%'` stays NULL instead of FALSE.
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, lt,
        rs_->CreateTable(
            w, Schema("LikeNull", {Column("s", ValueType::kVarChar)})));
    ASSERT_SUCCESS(lt.Insert(w.txn_, Row({Value()})).GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext rctx = rs_->BeginContext();
  const Expression like_all = BinaryExpressionExp(
      ColumnValueExp(ColumnName("LikeNull", "s")), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("%"))));
  QueryData lq{{"LikeNull"}, nullptr, {NamedExpression("m", like_all)}};
  ASSERT_SUCCESS(lq.Rewrite(rctx));
  OptimizerOptions opts = OptimizerOptions::Default();
  opts.expression_rules = ExpressionRuleSet::Default();
  // Remove an unrelated rule so Optimizer takes the custom FilterValueContext()
  // branch rather than the DefaultValueContextRules() equality fast path.
  ASSERT_TRUE(opts.expression_rules.Remove("canonicalize_comparison"));
  ASSIGN_OR_ASSERT_FAIL(Plan, lplan, Optimizer::Optimize(lq, rctx, opts));
  Executor lexec = lplan->EmitExecutor(rctx);
  Row lrow;
  ASSERT_TRUE(lexec->Next(&lrow, nullptr));
  EXPECT_TRUE(lrow[0].IsNull()) << lrow.ToString();
  ASSERT_SUCCESS(rctx.Abort());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest,
       SimplifyFilterNaNPrefixLikeUndCiEqConstAndParenthesizedInnerJoin) {
  ExecSqlRows(*rs_, "CREATE TABLE sf_d (d FLOAT64)");
  ExecSqlRows(*rs_,
              "INSERT INTO sf_d VALUES (1.0), (5.0), (CAST('NaN' AS FLOAT64))");
  const std::vector<Row> nan_res = ExecSqlRows(
      *rs_, "SELECT d FROM sf_d WHERE d > 1.0 AND d > CAST('NaN' AS FLOAT64)");
  EXPECT_TRUE(nan_res.empty());

  ExecSqlRows(*rs_, "CREATE TABLE ci_t (s STRING(MAX) COLLATE 'und:ci')");
  ExecSqlRows(*rs_,
              "INSERT INTO ci_t VALUES ('@a'), ('Aa'), ('[a'), ('Za'), ('za'), "
              "('ya'), ('{a')");
  const std::vector<Row> at_rows =
      ExecSqlRows(*rs_, "SELECT s FROM ci_t WHERE s LIKE '@%' ORDER BY s");
  ASSERT_EQ(at_rows.size(), 1U);
  EXPECT_EQ(at_rows[0][0].value.varchar_value, "@a");
  const std::vector<Row> z_rows =
      ExecSqlRows(*rs_, "SELECT s FROM ci_t WHERE s LIKE 'Z%' ORDER BY s");
  EXPECT_EQ(z_rows.size(), 2U);

  // PropagateEqConsts preserves cross-relation equality (no accidental cross
  // join when both sides equal a constant).
  const std::string eq_plan =
      ExecSqlExplain(*rs_,
                     "EXPLAIN SELECT Sc1.c1 FROM Sc1, Sc4 WHERE Sc1.c1 = "
                     "Sc4.c1 AND Sc1.c1 = 2");
  EXPECT_EQ(eq_plan.find("CrossJoin"), std::string::npos) << eq_plan;

  // Parenthesized pure INNER JOIN flattens cleanly.
  TransactionContext ctx = rs_->BeginContext();
  QueryData jq{
      {"Sc1", "Sc2", "Sc3"},
      nullptr,
      {NamedExpression("c1", ColumnValueExp(ColumnName("Sc1", "c1")))}};
  auto n0 = std::make_shared<QueryData::JoinTreeNode>();
  n0->from_index = 0;
  auto n1 = std::make_shared<QueryData::JoinTreeNode>();
  n1->from_index = 1;
  auto n2 = std::make_shared<QueryData::JoinTreeNode>();
  n2->from_index = 2;
  auto rhs = std::make_shared<QueryData::JoinTreeNode>();
  rhs->join_kind = 3;
  rhs->left = n1;
  rhs->right = n2;
  rhs->on_condition = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2", "d1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("Sc3", "e1")));
  auto root = std::make_shared<QueryData::JoinTreeNode>();
  root->join_kind = 3;
  root->left = n0;
  root->right = rhs;
  root->on_condition = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc1", "c1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("Sc2", "d1")));
  jq.join_tree_ = root;
  ASSERT_SUCCESS(jq.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, jplan, Optimizer::Optimize(jq, ctx));
  Executor jexec = jplan->EmitExecutor(ctx);
  size_t jcnt = 0;
  Row jrow;
  while (jexec->Next(&jrow, nullptr)) {
    ++jcnt;
  }
  EXPECT_EQ(jexec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(jcnt, 20U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, GroupingDecorrelateAndImplRuleCount) {
  EXPECT_EQ(DefaultImplementationRules().Rules().size(), 27U);

  TransactionContext ctx = rs_->BeginContext();
  auto collect_first = [&](const Plan& p) {
    Executor ex = p->EmitExecutor(ctx);
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
    std::vector<int64_t> vals;
    Row r;
    while (ex->Next(&r, nullptr)) {
      vals.push_back(r[0].AsInt64());
    }
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
    return vals;
  };
  // OptimizeGrouping: duplicate unqualified key names (n1.n_name, n2.n_name),
  // global agg on empty input, and ANY_VALUE preserving und:ci + IsUnsigned.
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tn1,
        rs_->CreateTable(
            w, Schema("n1", {Column("k", ValueType::kInt64),
                             Column("n_name", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tn2,
        rs_->CreateTable(
            w, Schema("n2", {Column("k", ValueType::kInt64),
                             Column("n_name", ValueType::kVarChar)})));
    Column u_col("u", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    u_col.SetUnsigned(true);
    Column s_col("s", ValueType::kVarChar, Constraint(Constraint::kNotNull));
    s_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    s_col.SetDefaultValue(Value("fallback"));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tt,
        rs_->CreateTable(
            w, Schema("og_t", {Column("k", ValueType::kInt64), u_col, s_col})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, te,
        rs_->CreateTable(
            w,
            Schema("og_empty", {Column("k", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey))})));
    (void)te;
    ASSERT_SUCCESS(
        tn1.Insert(w.txn_, Row({Value(1), Value("FR")})).GetStatus());
    ASSERT_SUCCESS(
        tn2.Insert(w.txn_, Row({Value(1), Value("DE")})).GetStatus());
    ASSERT_SUCCESS(
        tt.Insert(w.txn_, Row({Value(1), Value(int64_t{7}).WithUnsigned(),
                               Value("Ab")}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext gctx = rs_->BeginContext();
  QueryData gcore{
      {"n1", "n2", "og_t"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("n1", "k")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("n2", "k"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("n1", "k")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("og_t", "k")))),
      {}};
  const std::vector<Expression> gkeys{
      ColumnValueExp(ColumnName("n1", "n_name")),
      ColumnValueExp(ColumnName("n2", "n_name"))};
  const std::vector<NamedExpression> gouts{
      NamedExpression("a", gkeys[0]), NamedExpression("b", gkeys[1]),
      NamedExpression("au", AggregateExpressionExp(
                                AggregationType::kAnyValue,
                                ColumnValueExp(ColumnName("og_t", "u")))),
      NamedExpression("as_", AggregateExpressionExp(
                                 AggregationType::kAnyValue,
                                 ColumnValueExp(ColumnName("og_t", "s"))))};
  EXPECT_TRUE(Optimizer::SupportsGrouping(gkeys, gouts));
  auto gplan_or =
      Optimizer::OptimizeGrouping(gcore, nullptr, gkeys, gouts, gctx);
  ASSERT_TRUE(gplan_or.HasValue()) << gplan_or.GetStatus();
  const Plan gplan = gplan_or.MoveValue();
  EXPECT_TRUE(gplan->GetSchema().GetColumn(2).IsUnsigned());
  EXPECT_FALSE(gplan->GetSchema().GetColumn(2).IsNotNull());
  EXPECT_EQ(gplan->GetSchema().GetColumn(2).GetConstraint().ctype,
            Constraint().ctype);
  EXPECT_EQ(gplan->GetSchema().GetColumn(3).GetCollation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_FALSE(gplan->GetSchema().GetColumn(3).IsNotNull());
  EXPECT_FALSE(gplan->GetSchema().GetColumn(3).HasDefault());

  QueryData ecore{{"og_empty"}, nullptr, {}};
  const std::vector<NamedExpression> glob_outs{
      NamedExpression(
          "cnt", AggregateExpressionExp(AggregationType::kCount,
                                        ConstantValueExp(Value(int64_t{1})))),
      NamedExpression("ak", AggregateExpressionExp(
                                AggregationType::kAnyValue,
                                ColumnValueExp(ColumnName("og_empty", "k"))))};
  auto glob_or =
      Optimizer::OptimizeGrouping(ecore, nullptr, {}, glob_outs, gctx);
  ASSERT_TRUE(glob_or.HasValue()) << glob_or.GetStatus();
  EXPECT_FALSE(glob_or.Value()->GetSchema().GetColumn(1).IsNotNull());
  EXPECT_EQ(glob_or.Value()->GetSchema().GetColumn(1).GetConstraint().ctype,
            Constraint().ctype);
  {
    Executor ex = glob_or.Value()->EmitExecutor(gctx);
    ASSERT_EQ(ex->GetStatus(), Status::kSuccess);
    Row r;
    ASSERT_TRUE(ex->Next(&r, nullptr));
    EXPECT_EQ(r[0].AsInt64(), 0);
    EXPECT_TRUE(r[1].IsNull());
    EXPECT_FALSE(ex->Next(&r, nullptr));
  }
  ASSERT_SUCCESS(gctx.Abort());

  // TryDecorrelate $sub_N: push_semi_join_through_inner_join fires on
  // a JOIN b WHERE EXISTS (SELECT 1 FROM c WHERE c.e1 = a.c1).
  QueryData dq{
      {"Sc1", "Sc2"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("Sc2", "d1"))),
          BinaryOperation::kAnd,
          ExistsSubquery(
              {NamedExpression("", ConstantValueExp(Value(int64_t{1})))}, "Sc3",
              BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("Sc1", "c1"))))),
      {NamedExpression("c1", ColumnValueExp(ColumnName("Sc1", "c1")))}};
  ASSERT_SUCCESS(dq.Rewrite(ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, dplan, Optimizer::Optimize(dq, ctx));
  const std::string& applied = dplan->ExplainInfo().applied_rules;
  EXPECT_NE(applied.find("join_enumeration"), std::string::npos) << applied;
  EXPECT_EQ(collect_first(dplan).size(), 20U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, MinMaxIndexSkipsUnsignedAndHavingAndScanNarrowOrder) {
  {
    TransactionContext w = rs_->BeginContext();
    Column ucol("u", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    ucol.SetUnsigned(true);
    ASSIGN_OR_ASSERT_FAIL(Table, ut,
                          rs_->CreateTable(w, Schema("MmUint", {ucol})));
    ASSERT_SUCCESS(
        ut.Insert(w.txn_, Row({Value(int64_t{1}).WithUnsigned()})).GetStatus());
    ASSERT_SUCCESS(ut.Insert(w.txn_, Row({Value(int64_t{-1}).WithUnsigned()}))
                       .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext st = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st, "MmUint"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  const std::string mm_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT MAX(u) FROM MmUint");
  EXPECT_EQ(mm_plan.find("MinMaxIndex"), std::string::npos) << mm_plan;

  // TryNarrowScanForProjection must preserve Selection(Projection(FullScan))
  // when the Selection reads a computed alias from the inner Projection.
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, s1,
                        ctx.GetStats("Sc1"));
  const cascades::ImplementationRule* proj_rule = nullptr;
  for (const auto& r : DefaultImplementationRules().Rules()) {
    if (r.Name() == "projection") {
      proj_rule = &r;
      break;
    }
  }
  ASSERT_NE(proj_rule, nullptr);
  Plan fs = std::make_shared<FullScanPlan>(*t1, *s1);
  Plan inner_p = std::make_shared<ProjectionPlan>(
      fs,
      std::vector<NamedExpression>{
          NamedExpression("k", ColumnValueExp(ColumnName("Sc1", "c1"))),
          NamedExpression("k2", BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("Sc1", "c1")),
                                    BinaryOperation::kAdd,
                                    ConstantValueExp(Value(int64_t{10}))))});
  Plan sel = std::make_shared<SelectionPlan>(
      inner_p,
      BinaryExpressionExp(ColumnValueExp(ColumnName("", "k2")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{15}))),
      *s1);
  cascades::Memo memo;
  const cascades::GroupId g = memo.Build({"Sc1"});
  cascades::LogicalExpression ple{
      .operation = cascades::LogicalOperator::kProjection,
      .children = {g},
      .target_list = {
          NamedExpression("k", ColumnValueExp(ColumnName("", "k")))}};
  cascades::RuleContext rc;
  rc.transaction = &ctx;
  const auto alts = proj_rule->Apply(
      memo, g, ple, {cascades::BestPlan{.plan = sel, .estimated_rows = 1.0}},
      cascades::PhysicalProperties{}, rc);
  ASSERT_FALSE(alts.empty());
  Executor ex = alts.front().plan->EmitExecutor(ctx);
  ASSERT_EQ(ex->GetStatus(), Status::kSuccess);
  Row r;
  ASSERT_TRUE(ex->Next(&r, nullptr));
  EXPECT_EQ(r[0].AsInt64(), 5);
  EXPECT_FALSE(ex->Next(&r, nullptr));
  EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest,
       OptimizeGroupingResetsExplainEstimatedRowsOnNonOneToOneWrappers) {
  TransactionContext ctx = rs_->BeginContext();
  QueryData core{{"Sc1"}, nullptr, {}};
  const std::vector<Expression> keys{ColumnValueExp(ColumnName("Sc1", "c1"))};
  const std::vector<NamedExpression> agg_only_outs{NamedExpression(
      "cnt", AggregateExpressionExp(AggregationType::kCount,
                                    ConstantValueExp(Value(int64_t{1}))))};

  ASSIGN_OR_ASSERT_FAIL(
      Plan, plain_plan,
      Optimizer::OptimizeGrouping(core, nullptr, keys, agg_only_outs, ctx));
  EXPECT_EQ(plain_plan->NodeKind(), PlanKind::kProjection);
  EXPECT_TRUE(plain_plan->ExplainInfo().estimated_rows.has_value());

  GroupingTailSpec distinct_tail;
  distinct_tail.distinct = true;
  ASSIGN_OR_ASSERT_FAIL(
      Plan, distinct_plan,
      Optimizer::OptimizeGrouping(core, nullptr, keys, agg_only_outs, ctx,
                                  OptimizerOptions::Default(), nullptr,
                                  distinct_tail));
  EXPECT_EQ(distinct_plan->NodeKind(), PlanKind::kDistinct);
  EXPECT_FALSE(distinct_plan->ExplainInfo().estimated_rows.has_value());

  GroupingTailSpec zero_limit_tail;
  zero_limit_tail.has_limit = true;
  zero_limit_tail.limit_count = 0;
  ASSIGN_OR_ASSERT_FAIL(
      Plan, empty_plan,
      Optimizer::OptimizeGrouping(core, nullptr, keys, agg_only_outs, ctx,
                                  OptimizerOptions::Default(), nullptr,
                                  zero_limit_tail));
  EXPECT_EQ(empty_plan->NodeKind(), PlanKind::kEmpty);
  EXPECT_FALSE(empty_plan->ExplainInfo().estimated_rows.has_value());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, s1,
                        ctx.GetStats("Sc1"));
  Plan input = std::make_shared<FullScanPlan>(*t1, *s1);
  PlanExplainInfo input_info;
  input_info.estimated_rows = 12345.0;
  input->SetExplainInfo(input_info);
  const std::vector<NamedExpression> key_only_outs{
      NamedExpression("c1", ColumnValueExp(ColumnName("Sc1", "c1")))};
  ASSIGN_OR_ASSERT_FAIL(
      Plan, key_only_plan,
      Optimizer::OptimizeGrouping(core, input, keys, key_only_outs, ctx));
  EXPECT_EQ(key_only_plan->NodeKind(), PlanKind::kProjection);
  EXPECT_FALSE(key_only_plan->ExplainInfo().estimated_rows.has_value());

  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, NativeTemporalDomainGuardsSelfComparisonsAndMinMaxIndex) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema sc(
        "TempT",
        {Column("ts", ValueType::kTimestamp, Constraint(Constraint::kNotNull)),
         Column("dt", ValueType::kDatetime, Constraint(Constraint::kNotNull)),
         Column("tm", ValueType::kTime, Constraint(Constraint::kNotNull)),
         Column("iv", ValueType::kInterval, Constraint(Constraint::kNotNull))});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    (void)tbl;
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "TempT", IndexSchema("idx_temp_ts", {0})));
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "TempT", IndexSchema("idx_temp_dt", {1})));
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "TempT", IndexSchema("idx_temp_tm", {2})));
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "TempT", IndexSchema("idx_temp_iv", {3})));
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const auto dump_plan = [](const Plan& p) {
    std::ostringstream oss;
    p->Dump(oss, 0);
    return oss.str();
  };
  const auto has_empty_node = [&](const Plan& p) {
    return p->NodeKind() == PlanKind::kEmpty ||
           dump_plan(p).find("Empty") != std::string::npos;
  };
  const Value ts1 = Value::Timestamp(
      TimestampValue{.seconds = 100, .nanos = 0, .reserved = 0});
  const Value ts2 = Value::Timestamp(
      TimestampValue{.seconds = 100, .nanos = 1, .reserved = 0});
  const Value iv1 =
      Value::Interval(IntervalValue{.months = 0, .days = 1, .nanos = 0});
  const Value iv2 =
      Value::Interval(IntervalValue{.months = 0, .days = 2, .nanos = 0});

  TransactionContext ctx = rs_->BeginContext();
  for (const char* name : {"ts", "dt", "tm", "iv"}) {
    const Expression col = ColumnValueExp(ColumnName("TempT", name));
    const QueryData lt_q{
        {"TempT"},
        BinaryExpressionExp(col, BinaryOperation::kLessThan, col),
        {NamedExpression(name, col)}};
    ASSIGN_OR_ASSERT_FAIL(Plan, lt_plan, Optimizer::Optimize(lt_q, ctx));
    EXPECT_TRUE(has_empty_node(lt_plan)) << name << ": " << dump_plan(lt_plan);

    const QueryData eq_q{
        {"TempT"},
        BinaryExpressionExp(col, BinaryOperation::kEquals, col),
        {NamedExpression(name, col)}};
    ASSIGN_OR_ASSERT_FAIL(Plan, eq_plan, Optimizer::Optimize(eq_q, ctx));
    const std::string eq_dump = dump_plan(eq_plan);
    EXPECT_FALSE(has_empty_node(eq_plan)) << name << ": " << eq_dump;
    EXPECT_EQ(eq_dump.find(std::string(name) + " = "), std::string::npos)
        << name << ": " << eq_dump;
  }

  const Expression ts_col = ColumnValueExp(ColumnName("TempT", "ts"));
  const QueryData ts_str_q{
      {"TempT"},
      BinaryExpressionExp(
          BinaryExpressionExp(
              ts_col, BinaryOperation::kEquals,
              ConstantValueExp(Value("2020-01-01 00:00:00+00"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ts_col, BinaryOperation::kEquals,
                              ConstantValueExp(Value("2020-01-01 00:00:00Z")))),
      {NamedExpression("ts", ts_col)}};
  const QueryData ts_nat_q{
      {"TempT"},
      BinaryExpressionExp(BinaryExpressionExp(ts_col, BinaryOperation::kEquals,
                                              ConstantValueExp(ts1)),
                          BinaryOperation::kAnd,
                          BinaryExpressionExp(ts_col, BinaryOperation::kEquals,
                                              ConstantValueExp(ts2))),
      {NamedExpression("ts", ts_col)}};
  const Expression iv_col = ColumnValueExp(ColumnName("TempT", "iv"));
  const QueryData iv_str_q{
      {"TempT"},
      BinaryExpressionExp(
          BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                              ConstantValueExp(Value("0-0 1 0:0:0"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                              ConstantValueExp(Value("0-0 01 0:0:0")))),
      {NamedExpression("iv", iv_col)}};
  const QueryData iv_nat_q{
      {"TempT"},
      BinaryExpressionExp(BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                                              ConstantValueExp(iv1)),
                          BinaryOperation::kAnd,
                          BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                                              ConstantValueExp(iv2))),
      {NamedExpression("iv", iv_col)}};

  ASSIGN_OR_ASSERT_FAIL(Plan, ts_str_plan, Optimizer::Optimize(ts_str_q, ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, ts_nat_plan, Optimizer::Optimize(ts_nat_q, ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, iv_str_plan, Optimizer::Optimize(iv_str_q, ctx));
  ASSIGN_OR_ASSERT_FAIL(Plan, iv_nat_plan, Optimizer::Optimize(iv_nat_q, ctx));
  EXPECT_FALSE(has_empty_node(ts_str_plan)) << dump_plan(ts_str_plan);
  EXPECT_TRUE(has_empty_node(ts_nat_plan)) << dump_plan(ts_nat_plan);
  EXPECT_FALSE(has_empty_node(iv_str_plan)) << dump_plan(iv_str_plan);
  EXPECT_TRUE(has_empty_node(iv_nat_plan)) << dump_plan(iv_nat_plan);

  for (const auto& [name, vt] : std::vector<std::pair<const char*, ValueType>>{
           {"ts", ValueType::kTimestamp},
           {"dt", ValueType::kDatetime},
           {"tm", ValueType::kTime},
           {"iv", ValueType::kInterval}}) {
    const QueryData mm_q{
        {"TempT"},
        nullptr,
        {NamedExpression("m", AggregateExpressionExp(
                                  AggregationType::kMin,
                                  ColumnValueExp(ColumnName("TempT", name))))}};
    ASSIGN_OR_ASSERT_FAIL(Plan, mm, Optimizer::Optimize(mm_q, ctx));
    EXPECT_EQ(mm->NodeKind(), PlanKind::kMinMaxIndex);
    EXPECT_EQ(mm->GetSchema().GetColumn(0).Type(), vt);
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, Stage1aOuterJoinReduceAndOnPushdown) {
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ta,
        rs_->CreateTable(w, Schema("OjA", {Column("id", ValueType::kInt64),
                                           Column("x", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tb,
        rs_->CreateTable(w, Schema("OjB", {Column("id", ValueType::kInt64),
                                           Column("y", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tc,
        rs_->CreateTable(w, Schema("OjC", {Column("id", ValueType::kInt64),
                                           Column("z", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        ta.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        ta.Insert(w.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tb.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{5})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tb.Insert(w.txn_, Row({Value(int64_t{3}), Value(int64_t{5})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tc.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{7})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tc.Insert(w.txn_, Row({Value(int64_t{4}), Value(int64_t{7})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  const auto dump = [](const Plan& p) {
    std::ostringstream oss;
    p->Dump(oss, 0);
    return oss.str();
  };
  const auto run_rows = [](const Plan& p, TransactionContext& ctx) {
    Executor ex = p->EmitExecutor(ctx);
    std::vector<Row> rows;
    Row r;
    while (ex->Next(&r, nullptr)) {
      rows.push_back(r);
    }
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
    return rows;
  };
  const auto col = [](const char* s, const char* n) {
    return ColumnValueExp(ColumnName(s, n));
  };
  const auto eq = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BinaryOperation::kEquals,
                               std::move(r));
  };
  const auto lit = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto has_full_outer = [&](const Plan& root) {
    return dump(root).find("Full Outer") != std::string::npos;
  };
  const auto scan_has_filter = [&](const Plan& root, std::string_view tbl,
                                   std::string_view needle) {
    std::istringstream iss(dump(root));
    std::string prev, line;
    const std::string scan_tok = "FullScan: " + std::string(tbl) + "(";
    while (std::getline(iss, line)) {
      if (line.find(scan_tok) != std::string::npos &&
          prev.find("Select:") != std::string::npos &&
          prev.find(needle) != std::string::npos) {
        return true;
      }
      prev = line;
    }
    return false;
  };

  TransactionContext ctx = rs_->BeginContext();
  // FULL -> LEFT when WHERE rejects L=NULL (and preserves unmatched L row 2).
  QueryData full_to_left{{"OjA", "OjB"},
                         eq(col("OjA", "x"), lit(20)),
                         {NamedExpression("aid", col("OjA", "id")),
                          NamedExpression("bid", col("OjB", "id"))}};
  full_to_left.outer_joins_.push_back(
      {1, 2, eq(col("OjA", "id"), col("OjB", "id"))});
  ASSIGN_OR_ASSERT_FAIL(Plan, fl_plan, Optimizer::Optimize(full_to_left, ctx));
  EXPECT_FALSE(has_full_outer(fl_plan)) << dump(fl_plan);
  EXPECT_NE(
      fl_plan->ExplainInfo().applied_rules.find("rbo:outer_join_reduce_tree"),
      std::string::npos);
  const auto fl_rows = run_rows(fl_plan, ctx);
  ASSERT_EQ(fl_rows.size(), 1U);
  EXPECT_EQ(fl_rows[0][0], Value(int64_t{2}));
  EXPECT_TRUE(fl_rows[0][1].IsNull());

  // FULL -> RIGHT when WHERE rejects R=NULL (preserves unmatched R row 3).
  QueryData full_to_right{{"OjA", "OjB"},
                          eq(col("OjB", "id"), lit(3)),
                          {NamedExpression("aid", col("OjA", "id")),
                           NamedExpression("bid", col("OjB", "id"))}};
  full_to_right.outer_joins_.push_back(
      {1, 2, eq(col("OjA", "id"), col("OjB", "id"))});
  ASSIGN_OR_ASSERT_FAIL(Plan, fr_plan, Optimizer::Optimize(full_to_right, ctx));
  EXPECT_FALSE(has_full_outer(fr_plan)) << dump(fr_plan);
  const auto fr_rows = run_rows(fr_plan, ctx);
  ASSERT_EQ(fr_rows.size(), 1U);
  EXPECT_TRUE(fr_rows[0][0].IsNull());
  EXPECT_EQ(fr_rows[0][1], Value(int64_t{3}));

  // Chained: A LEFT JOIN (B FULL JOIN C) ON a.id = b.id -> inner B LEFT JOIN C.
  QueryData chained{{"OjA", "OjB", "OjC"},
                    nullptr,
                    {NamedExpression("aid", col("OjA", "id")),
                     NamedExpression("bid", col("OjB", "id")),
                     NamedExpression("cid", col("OjC", "id"))}};
  auto leaf = [](size_t idx) {
    return std::make_shared<QueryData::JoinTreeNode>(QueryData::JoinTreeNode{
        .from_index = idx, .left = nullptr, .right = nullptr});
  };
  auto bc = std::make_shared<QueryData::JoinTreeNode>(QueryData::JoinTreeNode{
      .join_kind = 2,
      .on_condition = eq(col("OjB", "id"), col("OjC", "id")),
      .left = leaf(1),
      .right = leaf(2)});
  chained.join_tree_ =
      std::make_shared<QueryData::JoinTreeNode>(QueryData::JoinTreeNode{
          .join_kind = 0,
          .on_condition = eq(col("OjA", "id"), col("OjB", "id")),
          .left = leaf(0),
          .right = bc});
  ASSIGN_OR_ASSERT_FAIL(Plan, ch_plan, Optimizer::Optimize(chained, ctx));
  EXPECT_FALSE(has_full_outer(ch_plan)) << dump(ch_plan);
  EXPECT_EQ(bc->join_kind, 2U);  // Input join_tree_ must not be mutated.
  EXPECT_EQ(run_rows(ch_plan, ctx).size(), 2U);

  // 3-table LEFT chain ON pushdown: pushes R-only (b.y=5, c.z=7), NEVER pushes
  // L-only (a.x=10) or potentially-throwing (10 / b.y = 2) into scans.
  QueryData chain3{{"OjA", "OjB", "OjC"},
                   nullptr,
                   {NamedExpression("aid", col("OjA", "id")),
                    NamedExpression("bid", col("OjB", "id")),
                    NamedExpression("cid", col("OjC", "id"))}};
  chain3.outer_joins_.push_back(
      {1, 0,
       BinaryExpressionExp(
           BinaryExpressionExp(eq(col("OjA", "id"), col("OjB", "id")),
                               BinaryOperation::kAnd,
                               eq(col("OjA", "x"), lit(10))),
           BinaryOperation::kAnd, eq(col("OjB", "y"), lit(5)))});
  chain3.outer_joins_.push_back(
      {2, 0,
       BinaryExpressionExp(eq(col("OjB", "id"), col("OjC", "id")),
                           BinaryOperation::kAnd,
                           eq(col("OjC", "z"), lit(7)))});
  ASSIGN_OR_ASSERT_FAIL(Plan, c3_plan, Optimizer::Optimize(chain3, ctx));
  EXPECT_FALSE(scan_has_filter(c3_plan, "OjA", "OjA.x = 10")) << dump(c3_plan);
  EXPECT_TRUE(scan_has_filter(c3_plan, "OjB", "OjB.y = 5")) << dump(c3_plan);
  EXPECT_TRUE(scan_has_filter(c3_plan, "OjC", "OjC.z = 7")) << dump(c3_plan);
  EXPECT_NE(
      c3_plan->ExplainInfo().applied_rules.find("rbo:outer_join_on_pushdown"),
      std::string::npos);
  EXPECT_EQ(run_rows(c3_plan, ctx).size(), 2U);

  // Throwing ON predicate must not be pushed into R (could throw on empty L).
  QueryData throw_on{{"OjA", "OjB"},
                     eq(col("OjA", "x"), lit(999)),
                     {NamedExpression("aid", col("OjA", "id"))}};
  throw_on.outer_joins_.push_back(
      {1, 0,
       BinaryExpressionExp(
           eq(col("OjA", "id"), col("OjB", "id")), BinaryOperation::kAnd,
           eq(BinaryExpressionExp(lit(10), BinaryOperation::kDivide,
                                  col("OjB", "y")),
              lit(2)))});
  ASSIGN_OR_ASSERT_FAIL(Plan, th_plan, Optimizer::Optimize(throw_on, ctx));
  EXPECT_FALSE(scan_has_filter(th_plan, "OjB", "/")) << dump(th_plan);

  // FULL ON must not push to either side.
  QueryData full_on{{"OjA", "OjB"},
                    nullptr,
                    {NamedExpression("aid", col("OjA", "id")),
                     NamedExpression("bid", col("OjB", "id"))}};
  full_on.outer_joins_.push_back(
      {1, 2,
       BinaryExpressionExp(
           BinaryExpressionExp(eq(col("OjA", "id"), col("OjB", "id")),
                               BinaryOperation::kAnd,
                               eq(col("OjA", "x"), lit(10))),
           BinaryOperation::kAnd, eq(col("OjB", "y"), lit(5)))});
  ASSIGN_OR_ASSERT_FAIL(Plan, fo_plan, Optimizer::Optimize(full_on, ctx));
  EXPECT_FALSE(scan_has_filter(fo_plan, "OjA", "OjA.x = 10")) << dump(fo_plan);
  EXPECT_FALSE(scan_has_filter(fo_plan, "OjB", "OjB.y = 5")) << dump(fo_plan);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, Stage1aOrderBySelfJoinAndFailClosedEc) {
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tp,
        rs_->CreateTable(
            w, Schema("ObP", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("u", ValueType::kInt64,
                                     Constraint(Constraint::kUnique)),
                              Column("b", ValueType::kInt64),
                              Column("s", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tc,
        rs_->CreateTable(w, Schema("ObC", {Column("pid", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, td,
        rs_->CreateTable(w, Schema("ObD", {Column("d", ValueType::kDouble)})));
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    ASSIGN_OR_ASSERT_FAIL(Table, tci,
                          rs_->CreateTable(w, Schema("ObCi", {ci_col})));
    ASSERT_SUCCESS(tp.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                          Value(int64_t{5}), Value("a")}))
                       .GetStatus());
    ASSERT_SUCCESS(tp.Insert(w.txn_, Row({Value(int64_t{2}), Value(),
                                          Value(int64_t{3}), Value("A")}))
                       .GetStatus());
    ASSERT_SUCCESS(tp.Insert(w.txn_, Row({Value(int64_t{3}), Value(),
                                          Value(int64_t{1}), Value("b")}))
                       .GetStatus());
    ASSERT_SUCCESS(
        tc.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{9})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tc.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(
        td.Insert(w.txn_, Row({Value(9007199254740992.0)})).GetStatus());
    ASSERT_SUCCESS(tci.Insert(w.txn_, Row({Value("a")})).GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  const auto dump = [](const Plan& p) {
    std::ostringstream oss;
    p->Dump(oss, 0);
    return oss.str();
  };
  const auto col = [](const char* s, const char* n) {
    return ColumnValueExp(ColumnName(s, n));
  };
  const auto eq = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BinaryOperation::kEquals,
                               std::move(r));
  };
  const auto lit = [](int64_t v) { return ConstantValueExp(Value(v)); };

  TransactionContext ctx = rs_->BeginContext();
  // PK prefix drops trailing safe key `b` and records SatisfiesOrder.
  QueryData pk_q{{"ObP"},
                 nullptr,
                 {NamedExpression("id", col("ObP", "id")),
                  NamedExpression("b", col("ObP", "b"))}};
  pk_q.order_expressions_ = {col("ObP", "id"), col("ObP", "b")};
  pk_q.order_ascending_ = {true, false};
  ASSIGN_OR_ASSERT_FAIL(Plan, pk_plan, Optimizer::Optimize(pk_q, ctx));
  EXPECT_NE(pk_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
            std::string::npos);
  EXPECT_TRUE(pk_plan->SatisfiesOrder(pk_q.order_expressions_,
                                      pk_q.order_ascending_, {}));
  EXPECT_FALSE(
      pk_plan->SatisfiesOrder(pk_q.order_expressions_, {true, true}, {}));

  // Throwing / volatile trailing key after PK must be kept.
  QueryData div_q = pk_q;
  div_q.order_expressions_ = {
      col("ObP", "id"),
      BinaryExpressionExp(lit(1), BinaryOperation::kDivide, col("ObP", "b"))};
  ASSIGN_OR_ASSERT_FAIL(Plan, div_plan, Optimizer::Optimize(div_q, ctx));
  EXPECT_EQ(
      div_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
      std::string::npos)
      << dump(div_plan);

  // Nullable UNIQUE without NOT NULL proof must keep trailing tie-breaker.
  QueryData uq_q{{"ObP"},
                 nullptr,
                 {NamedExpression("u", col("ObP", "u")),
                  NamedExpression("b", col("ObP", "b"))}};
  uq_q.order_expressions_ = {col("ObP", "u"), col("ObP", "b")};
  uq_q.order_ascending_ = {true, true};
  ASSIGN_OR_ASSERT_FAIL(Plan, uq_plan, Optimizer::Optimize(uq_q, ctx));
  EXPECT_EQ(uq_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
            std::string::npos)
      << dump(uq_plan);

  // Nullable UNIQUE WITH WHERE u IS NOT NULL drops trailing tie-breaker.
  QueryData uq_nn_q = uq_q;
  uq_nn_q.where_ =
      UnaryExpressionExp(col("ObP", "u"), UnaryOperation::kIsNotNull);
  ASSIGN_OR_ASSERT_FAIL(Plan, uq_nn_plan, Optimizer::Optimize(uq_nn_q, ctx));
  EXPECT_NE(
      uq_nn_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
      std::string::npos);

  // ORDER BY s COLLATE 'und:ci', s must keep the binary tie-breaker!
  QueryData ci_q{{"ObP"}, nullptr, {NamedExpression("s", col("ObP", "s"))}};
  ci_q.order_expressions_ = {ApplyCollationSpec(col("ObP", "s"), "und:ci"),
                             col("ObP", "s")};
  ci_q.order_ascending_ = {true, true};
  ASSIGN_OR_ASSERT_FAIL(Plan, ci_plan, Optimizer::Optimize(ci_q, ctx));
  EXPECT_EQ(ci_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
            std::string::npos)
      << dump(ci_plan);

  // 1:N join: ObP.id is PK of ObP, NOT of ObP JOIN ObC -> keep ObC.v.
  QueryData one_to_n{{"ObP", "ObC"},
                     eq(col("ObP", "id"), col("ObC", "pid")),
                     {NamedExpression("id", col("ObP", "id")),
                      NamedExpression("v", col("ObC", "v"))}};
  one_to_n.order_expressions_ = {col("ObP", "id"), col("ObC", "v")};
  one_to_n.order_ascending_ = {true, true};
  ASSIGN_OR_ASSERT_FAIL(Plan, otn_plan, Optimizer::Optimize(one_to_n, ctx));
  EXPECT_EQ(
      otn_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
      std::string::npos)
      << dump(otn_plan);

  // WITH TIES on constant-only ORDER BY keeps the key (does not drop to empty).
  QueryData ties_q{{"ObP"}, nullptr, {NamedExpression("id", col("ObP", "id"))}};
  ties_q.order_expressions_ = {lit(1)};
  ties_q.order_ascending_ = {true};
  ties_q.limit_count_ = 1;
  ties_q.with_ties_ = true;
  ASSIGN_OR_ASSERT_FAIL(Plan, ties_plan, Optimizer::Optimize(ties_q, ctx));
  EXPECT_EQ(
      ties_plan->ExplainInfo().applied_rules.find("rbo:order_by_normalize"),
      std::string::npos);

  // Physical-table self-join elimination on nullable UNIQUE preserves
  // `IS NOT NULL` and `t2.b` schema name.
  QueryData sj_q{{"t1", "t2"},
                 eq(col("t1", "u"), col("t2", "u")),
                 {NamedExpression("", col("t1", "id")),
                  NamedExpression("", col("t2", "b"))}};
  sj_q.aliases_ = {{"t1", "ObP"}, {"t2", "ObP"}};
  ASSIGN_OR_ASSERT_FAIL(Plan, sj_plan, Optimizer::Optimize(sj_q, ctx));
  EXPECT_NE(sj_plan->ExplainInfo().applied_rules.find(
                "rbo:simplify_selections_and_joins"),
            std::string::npos)
      << dump(sj_plan);
  EXPECT_EQ(dump(sj_plan).find("Join"), std::string::npos) << dump(sj_plan);
  EXPECT_EQ(sj_plan->GetSchema().GetColumn(1).Name(), ColumnName("t2", "b"));
  {
    Executor ex = sj_plan->EmitExecutor(ctx);
    Row r;
    ASSERT_TRUE(ex->Next(&r, nullptr));
    EXPECT_EQ(r[0], Value(int64_t{1}));
    EXPECT_EQ(r[1], Value(int64_t{5}));
    EXPECT_FALSE(ex->Next(&r, nullptr));
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
  }

  // Fail-closed EC: INT64 = DOUBLE = INT64 and binary = und:ci must not merge.
  QueryData ec_dbl{
      {"ObP", "ObD", "ObC"},
      BinaryExpressionExp(
          BinaryExpressionExp(eq(col("ObP", "b"), col("ObD", "d")),
                              BinaryOperation::kAnd,
                              eq(col("ObD", "d"), col("ObC", "v"))),
          BinaryOperation::kAnd, eq(col("ObP", "b"), lit(9007199254740993LL))),
      {NamedExpression("b", col("ObP", "b"))}};
  ASSIGN_OR_ASSERT_FAIL(Plan, ec_dbl_plan, Optimizer::Optimize(ec_dbl, ctx));
  EXPECT_EQ(ec_dbl_plan->ExplainInfo().applied_rules.find(
                "rbo:tree_equivalence_propagate"),
            std::string::npos);

  QueryData ec_ci{
      {"ObP", "ObCi"},
      BinaryExpressionExp(
          eq(col("ObP", "s"), col("ObCi", "s")), BinaryOperation::kAnd,
          eq(col("ObP", "s"), ConstantValueExp(Value(std::string("A"))))),
      {NamedExpression("s", col("ObP", "s"))}};
  ASSIGN_OR_ASSERT_FAIL(Plan, ec_ci_plan, Optimizer::Optimize(ec_ci, ctx));
  EXPECT_EQ(ec_ci_plan->ExplainInfo().applied_rules.find(
                "rbo:tree_equivalence_propagate"),
            std::string::npos);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, Stage1aEcKeepsSelfEqualityAheadOfThrowingConjunct) {
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ti,
        rs_->CreateTable(w,
                         Schema("EcSelfI", {Column("x", ValueType::kInt64),
                                            Column("y", ValueType::kInt64),
                                            Column("z", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, td,
        rs_->CreateTable(w,
                         Schema("EcSelfD", {Column("x", ValueType::kDouble),
                                            Column("y", ValueType::kDouble),
                                            Column("z", ValueType::kInt64)})));
    ASSERT_SUCCESS(ti.Insert(w.txn_, Row({Value(), Value(), Value(int64_t{0})}))
                       .GetStatus());
    ASSERT_SUCCESS(ti.Insert(w.txn_, Row({Value(int64_t{3}), Value(int64_t{3}),
                                          Value(int64_t{1})}))
                       .GetStatus());
    const double nan_v = std::numeric_limits<double>::quiet_NaN();
    ASSERT_SUCCESS(
        td.Insert(w.txn_, Row({Value(nan_v), Value(nan_v), Value(int64_t{0})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  const std::vector<Row> i_rows = ExecSqlRows(
      *rs_, "SELECT x FROM EcSelfI WHERE x = x AND (1 / z) = 1 AND x = y");
  const std::vector<Row> d_rows = ExecSqlRows(
      *rs_, "SELECT x FROM EcSelfD WHERE x = x AND (1 / z) = 1 AND x = y");

  ASSERT_EQ(i_rows.size(), 1U);
  EXPECT_EQ(i_rows[0][0], Value(int64_t{3}));
  EXPECT_TRUE(d_rows.empty());
}

TEST_F(OptimizerTest, Stage1bRboAntiJoinRegressions) {
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, al,
        rs_->CreateTable(w,
                         Schema("AntiL", {Column("id", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, ar,
        rs_->CreateTable(w, Schema("AntiR", {Column("id", ValueType::kInt64),
                                             Column("x", ValueType::kInt64)})));
    ASSERT_SUCCESS(al.Insert(w.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(al.Insert(w.txn_, Row({Value(int64_t{2})})).GetStatus());
    ASSERT_SUCCESS(
        ar.Insert(w.txn_, Row({Value(int64_t{2}), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  // Item 2: having_extremum_bound_pushdown must not push r.x bounds below
  // Aggregation once outer_to_anti has dropped r from the AntiJoin schema.
  const std::vector<Row> having_max_rows = ExecSqlRows(
      *rs_,
      "SELECT MAX(r.x) FROM AntiL l LEFT JOIN AntiR r ON l.id = r.id "
      "WHERE r.id IS NULL HAVING MAX(r.x) > 5");
  const std::vector<Row> having_min_rows = ExecSqlRows(
      *rs_,
      "SELECT MIN(r.x) FROM AntiL l LEFT JOIN AntiR r ON l.id = r.id "
      "WHERE r.id IS NULL HAVING MIN(r.x) < 5");

  // Item 3: simplify_selections_and_joins must not wrap kAntiJoin in kEmpty
  // beneath a Projection referencing the folded-to-NULL right side.
  const std::vector<Row> empty_join_rows =
      ExecSqlRows(*rs_,
                  "SELECT r.x FROM AntiL l1 JOIN AntiL l2 ON FALSE "
                  "LEFT JOIN AntiR r ON l1.id = r.id WHERE r.id IS NULL");
  const std::vector<Row> false_sel_rows = ExecSqlRows(
      *rs_,
      "SELECT l.id, r.x FROM AntiL l LEFT JOIN AntiR r ON l.id = r.id "
      "WHERE r.id IS NULL AND l.id = 1 AND l.id = 2");

  EXPECT_TRUE(having_max_rows.empty());
  EXPECT_TRUE(having_min_rows.empty());
  EXPECT_TRUE(empty_join_rows.empty());
  EXPECT_TRUE(false_sel_rows.empty());
}

TEST_F(OptimizerTest, DecorrelatedSelfJoinAliasKeepsOuterResidual) {
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, orders,
        rs_->CreateTable(
            w, Schema("SelfOrders", {Column("id", ValueType::kInt64),
                                     Column("k", ValueType::kInt64),
                                     Column("x", ValueType::kInt64),
                                     Column("y", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        orders
            .Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{1}),
                                 Value(int64_t{1}), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        orders
            .Insert(w.txn_, Row({Value(int64_t{2}), Value(int64_t{1}),
                                 Value(int64_t{8}), Value(int64_t{5})}))
            .GetStatus());
    ASSERT_SUCCESS(
        orders
            .Insert(w.txn_, Row({Value(int64_t{3}), Value(int64_t{2}),
                                 Value(int64_t{4}), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(
        orders
            .Insert(w.txn_, Row({Value(int64_t{4}), Value(int64_t{2}),
                                 Value(int64_t{1}), Value(int64_t{3})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  // Row 1 (k=1, y=10) must NOT match row 2 (a.x=8, a.y=5): outer
  // SelfOrders.y must stay bound to the outer table, not inner $sub_0.y.
  const std::vector<Row> rows = ExecSqlRows(
      *rs_,
      "SELECT id FROM SelfOrders WHERE EXISTS ("
      "SELECT 1 FROM SelfOrders a "
      "WHERE a.k = SelfOrders.k AND a.x > SelfOrders.y) ORDER BY id");

  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(int64_t{2})}),
                                    Row({Value(int64_t{3})}),
                                    Row({Value(int64_t{4})})}));
}

TEST_F(OptimizerTest, OptionalLimitCountPreservesZeroVsUnbounded) {
  auto find_limit = [](Plan p) -> const LimitPlan* {
    while (p != nullptr) {
      if (const auto* lim = dynamic_cast<const LimitPlan*>(p.get())) {
        return lim;
      }
      if (const auto* proj = dynamic_cast<const ProjectionPlan*>(p.get())) {
        p = proj->GetSource();
      } else {
        break;
      }
    }
    return nullptr;
  };
  {
    QueryData no_from{
        {}, {}, {NamedExpression("v", ConstantValueExp(Value(1)))}};
    no_from.limit_count_ = size_t{0};
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(no_from, ctx));
    const LimitPlan* lim = find_limit(plan);
    ASSERT_NE(lim, nullptr) << plan->ToString();
    EXPECT_EQ(lim->LimitCountOpt(), std::optional<size_t>{0});
    EXPECT_EQ(plan->EmitRowCount(), 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    QueryData zero_q{
        {"Sc1"},
        nullptr,
        {NamedExpression("c1", ColumnValueExp(ColumnName("Sc1", "c1")))}};
    zero_q.limit_count_ = size_t{0};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(zero_q.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(zero_q, ctx));
    const LimitPlan* lim = find_limit(plan);
    ASSERT_NE(lim, nullptr) << plan->ToString();
    EXPECT_EQ(lim->LimitCountOpt(), std::optional<size_t>{0});
    EXPECT_EQ(plan->EmitRowCount(), 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    QueryData unbounded_q{
        {"Sc1"},
        nullptr,
        {NamedExpression("c1", ColumnValueExp(ColumnName("Sc1", "c1")))}};
    unbounded_q.limit_count_ = std::nullopt;
    unbounded_q.limit_offset_ = 1;
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(unbounded_q.Rewrite(ctx));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(unbounded_q, ctx));
    const LimitPlan* lim = find_limit(plan);
    ASSERT_NE(lim, nullptr) << plan->ToString();
    EXPECT_EQ(lim->LimitCountOpt(), std::nullopt);
    EXPECT_GT(plan->EmitRowCount(), 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, AliasedDistinctOrderByResolvesRootOrderingRequirement) {
  QueryData q{
      {"Sc1"},
      nullptr,
      {NamedExpression("__in_k", ColumnValueExp(ColumnName("Sc1", "c1")))}};
  q.distinct_ = true;
  q.order_expressions_ = {ColumnValueExp(ColumnName("Sc1", "c1"))};
  q.order_ascending_ = {true};
  q.order_nulls_first_ = {std::nullopt};
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(q.Rewrite(ctx));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  ASSERT_EQ(plan->GetSchema().ColumnCount(), 1U);
  EXPECT_EQ(plan->GetSchema().GetColumn(0).Name().name, "__in_k");
  EXPECT_TRUE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("", "__in_k"))}, {true}));

  Executor ex = plan->EmitExecutor(ctx);
  Row row;
  std::vector<int64_t> values;
  while (ex->Next(&row, nullptr)) {
    values.push_back(row[0].value.int_value);
  }
  EXPECT_FALSE(values.empty());
  EXPECT_TRUE(std::is_sorted(values.begin(), values.end()));
  EXPECT_EQ(std::adjacent_find(values.begin(), values.end()), values.end());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, PropagateEqConstsPreservesGuardOrderAroundThrowingExpr) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(writer,
                       Schema("EqOrderT", {Column("a", ValueType::kInt64),
                                           Column("b", ValueType::kInt64)})));
  ASSERT_TRUE(
      tbl.Insert(writer.txn_, Row({Value(int64_t{2}), Value(int64_t{0})}))
          .HasValue());
  ASSERT_SUCCESS(writer.PreCommit());

  const Expression col_a = ColumnValueExp(ColumnName("EqOrderT", "a"));
  const Expression col_b = ColumnValueExp(ColumnName("EqOrderT", "b"));
  const Expression eq_a = BinaryExpressionExp(
      col_a, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression div_gt = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide, col_b),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));

  {
    QueryData q{{"EqOrderT"},
                BinaryExpressionExp(eq_a, BinaryOperation::kAnd, div_gt),
                {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const std::string text = dump.str();
    const size_t eq_pos = text.find("EqOrderT.a = 1");
    const size_t div_pos = text.find("10 / EqOrderT.b");
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    const bool has_row = exec->Next(&row, nullptr);

    ASSERT_NE(eq_pos, std::string::npos) << text;
    ASSERT_NE(div_pos, std::string::npos) << text;
    EXPECT_LT(eq_pos, div_pos) << text;
    EXPECT_FALSE(has_row);
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess) << text;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    QueryData q{{"EqOrderT"},
                BinaryExpressionExp(div_gt, BinaryOperation::kAnd, eq_a),
                {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const std::string text = dump.str();
    const size_t eq_pos = text.find("EqOrderT.a = 1");
    const size_t div_pos = text.find("10 / EqOrderT.b");

    ASSERT_NE(eq_pos, std::string::npos) << text;
    ASSERT_NE(div_pos, std::string::npos) << text;
    EXPECT_LT(div_pos, eq_pos) << text;
    EXPECT_EQ(text.find("peek:"), std::string::npos) << text;
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, SimplifyFilterGuardsThrowingSiblingsAndParameterSlots) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(writer,
                       Schema("SimpGuardT", {Column("a", ValueType::kInt64),
                                             Column("b", ValueType::kInt64)})));
  ASSERT_TRUE(
      tbl.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{0})}))
          .HasValue());
  ASSERT_SUCCESS(writer.PreCommit());

  const Expression col_a = ColumnValueExp(ColumnName("SimpGuardT", "a"));
  const Expression col_b = ColumnValueExp(ColumnName("SimpGuardT", "b"));
  const Expression div_gt = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide, col_b),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  const Expression a_gt_5 =
      BinaryExpressionExp(col_a, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  const Expression a_lt_3 = BinaryExpressionExp(
      col_a, BinaryOperation::kLessThan, ConstantValueExp(Value(int64_t{3})));

  {
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(div_gt, BinaryOperation::kAnd, a_gt_5),
        BinaryOperation::kAnd, a_lt_3);
    QueryData q{{"SimpGuardT"}, pred, {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const std::string text = dump.str();

    EXPECT_EQ(text.find("EmptyResult"), std::string::npos) << text;
    EXPECT_NE(text.find("10 / SimpGuardT.b"), std::string::npos) << text;
    EXPECT_NE(text.find("SimpGuardT.a > 5"), std::string::npos) << text;
    EXPECT_NE(text.find("SimpGuardT.a < 3"), std::string::npos) << text;
    EXPECT_EQ(text.find("peek:"), std::string::npos) << text;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    // PropagateEqConsts contradiction (a = 1 AND a = 2) must also preserve a
    // throwing sibling instead of folding to FALSE / EmptyResult.
    const Expression a_eq_1 = BinaryExpressionExp(
        col_a, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    const Expression a_eq_2 = BinaryExpressionExp(
        col_a, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{2})));
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(div_gt, BinaryOperation::kAnd, a_eq_1),
        BinaryOperation::kAnd, a_eq_2);
    QueryData q{{"SimpGuardT"}, pred, {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const std::string text = dump.str();

    EXPECT_EQ(text.find("EmptyResult"), std::string::npos) << text;
    EXPECT_NE(text.find("10 / SimpGuardT.b"), std::string::npos) << text;
    EXPECT_EQ(text.find("peek:"), std::string::npos) << text;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    // Control: without a throwing/volatile sibling, a > 5 AND a < 3 folds to
    // EmptyResult.
    QueryData q{{"SimpGuardT"},
                BinaryExpressionExp(a_gt_5, BinaryOperation::kAnd, a_lt_3),
                {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);

    EXPECT_NE(dump.str().find("EmptyResult"), std::string::npos) << dump.str();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    // Reference `a` alongside RAND() so the volatile conjunct stays on the same
    // relation's scan filter instead of separating into a 0-rel root selection.
    const Expression rand_gt = BinaryExpressionExp(
        BinaryExpressionExp(std::make_shared<FunctionCallExpression>(
                                "RAND", std::vector<Expression>{}),
                            BinaryOperation::kAdd, col_a),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(0.0)));
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(rand_gt, BinaryOperation::kAnd, a_gt_5),
        BinaryOperation::kAnd, a_lt_3);
    QueryData q{{"SimpGuardT"}, pred, {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);

    EXPECT_EQ(dump.str().find("EmptyResult"), std::string::npos) << dump.str();
    EXPECT_NE(dump.str().find("rand()"), std::string::npos) << dump.str();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    const Expression in_1 =
        InExpressionExp(col_a, {ConstantValueExp(Value(int64_t{1}))});
    const Expression div_b = BinaryExpressionExp(
        ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide, col_b);
    const Expression not_in_throw = UnaryExpressionExp(
        InExpressionExp(col_a, {div_b, ConstantValueExp(Value(int64_t{1}))}),
        UnaryOperation::kNot);
    QueryData q{{"SimpGuardT"},
                BinaryExpressionExp(in_1, BinaryOperation::kAnd, not_in_throw),
                {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    const bool has_row = exec->Next(&row, nullptr);

    EXPECT_FALSE(has_row);
    EXPECT_NE(exec->GetStatus(), Status::kSuccess) << plan->ToString();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    auto p0 = std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
    auto p1 = std::make_shared<ParameterSlot>(1, Value(int64_t{1}));
    const Expression in_p0 = InExpressionExp(col_a, {p0});
    const Expression not_in_p1 =
        UnaryExpressionExp(InExpressionExp(col_a, {p1}), UnaryOperation::kNot);
    QueryData q{{"SimpGuardT"},
                BinaryExpressionExp(in_p0, BinaryOperation::kAnd, not_in_p1),
                {NamedExpression("a", col_a)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    p1->Bind(Value(int64_t{2}));
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    const bool has_row = exec->Next(&row, nullptr);

    EXPECT_TRUE(plan->ContainsParameterSlots()) << plan->ToString();
    EXPECT_TRUE(has_row) << plan->ToString();
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, RewritePrefixLikeSkipsParameterSlotAndAsciiDel) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(
          writer, Schema("LikeGuardT", {Column("s", ValueType::kVarChar)})));
  ASSERT_TRUE(tbl.Insert(writer.txn_, Row({Value(std::string("a\x7f"
                                                             "z"))}))
                  .HasValue());
  ASSERT_TRUE(
      tbl.Insert(writer.txn_, Row({Value(std::string("xyz"))})).HasValue());
  ASSERT_SUCCESS(writer.PreCommit());

  const Expression col_s = ColumnValueExp(ColumnName("LikeGuardT", "s"));

  {
    auto pat = std::make_shared<ParameterSlot>(0, Value(std::string("ab%")));
    QueryData q{{"LikeGuardT"},
                BinaryExpressionExp(col_s, BinaryOperation::kLike, pat),
                {NamedExpression("s", col_s)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    pat->Bind(Value(std::string("xy%")));
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    const bool has_row = exec->Next(&row, nullptr);

    EXPECT_TRUE(plan->ContainsParameterSlots()) << plan->ToString();
    EXPECT_TRUE(has_row) << plan->ToString();
    if (has_row) {
      EXPECT_EQ(row[0].value.varchar_value, "xyz");
    }
    EXPECT_FALSE(exec->Next(&row, nullptr));
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    QueryData q{
        {"LikeGuardT"},
        BinaryExpressionExp(col_s, BinaryOperation::kLike,
                            ConstantValueExp(Value(std::string("a\x7f%")))),
        {NamedExpression("s", col_s)}};
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump_oss;
    plan->Dump(dump_oss, 0);
    const std::string dump = dump_oss.str();
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    const bool has_row = exec->Next(&row, nullptr);

    EXPECT_EQ(dump.find('\x80'), std::string::npos) << dump;
    EXPECT_NE(dump.find("LIKE"), std::string::npos) << dump;
    EXPECT_TRUE(has_row) << dump;
    if (has_row) {
      EXPECT_EQ(row[0].value.varchar_value, std::string("a\x7f"
                                                        "z"));
    }
    EXPECT_FALSE(exec->Next(&row, nullptr));
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, OpaqueDerivedJoinDoesNotDuplicateJoinPredicateAtRoot) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(
          writer, Schema("Q25Dim", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("v", ValueType::kInt64)})));
  for (int64_t i = 1; i <= 50; ++i) {
    ASSERT_TRUE(
        tbl.Insert(writer.txn_, Row({Value(i), Value(i * 10)})).HasValue());
  }
  ASSERT_SUCCESS(writer.PreCommit());
  TransactionContext stx = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->RefreshStatistics(stx, "Q25Dim"));
  ASSERT_SUCCESS(stx.PreCommit());

  const Schema sub_sc("__in_sub", {Column("__in_k", ValueType::kInt64),
                                   Column("tag", ValueType::kInt64)});
  std::vector<Row> sub_rows;
  for (int64_t i = 1; i <= 20; ++i) {
    sub_rows.push_back(Row({Value(i), Value(i)}));
  }
  const Plan sub_plan = std::make_shared<ValuesPlan>(sub_sc, sub_rows);
  const Expression d_id = ColumnValueExp(ColumnName("Q25Dim", "id"));
  const Expression sub_k = ColumnValueExp(ColumnName("__in_sub", "__in_k"));
  const Expression sub_tag = ColumnValueExp(ColumnName("__in_sub", "tag"));
  const Expression join_eq =
      BinaryExpressionExp(d_id, BinaryOperation::kEquals, sub_k);
  const auto collect_selections = [](const Plan& root) {
    std::vector<std::string> out;
    const PlanBase* cur = root.get();
    while (cur != nullptr) {
      if (cur->NodeKind() == PlanKind::kProjection) {
        cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
      } else if (cur->NodeKind() == PlanKind::kSelection) {
        const auto* sel = static_cast<const SelectionPlan*>(cur);
        out.push_back(sel->Predicate() ? sel->Predicate()->ToString()
                                       : std::string{});
        cur = sel->Src().get();
      } else {
        break;
      }
    }
    return out;
  };

  {
    QueryData q{{"Q25Dim", "__in_sub"}, join_eq, {NamedExpression("id", d_id)}};
    q.derived_plans_.emplace("__in_sub", sub_plan);
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const auto sels = collect_selections(plan);

    for (const std::string& s : sels) {
      EXPECT_EQ(s.find('='), std::string::npos) << dump.str();
    }
    EXPECT_GE(plan->EmitRowCount(), 10U) << dump.str();
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    size_t count = 0;
    while (exec->Next(&row, nullptr)) {
      ++count;
    }
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(count, 20U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    const Expression tag_gt =
        BinaryExpressionExp(sub_tag, BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{15})));
    QueryData q{{"Q25Dim", "__in_sub"},
                BinaryExpressionExp(join_eq, BinaryOperation::kAnd, tag_gt),
                {NamedExpression("id", d_id)}};
    q.derived_plans_.emplace("__in_sub", sub_plan);
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    std::ostringstream dump;
    plan->Dump(dump, 0);
    const auto sels = collect_selections(plan);

    bool saw_tag = false;
    for (const std::string& s : sels) {
      EXPECT_EQ(s.find('='), std::string::npos) << dump.str();
      saw_tag = saw_tag || s.find("tag > 15") != std::string::npos;
    }
    EXPECT_TRUE(saw_tag) << dump.str();
    Executor exec = plan->EmitExecutor(ctx);
    Row row;
    size_t count = 0;
    while (exec->Next(&row, nullptr)) {
      ++count;
    }
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(count, 5U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(OptimizerTest, QueryDataRewritePreservesPartialAggMode) {
  const Schema sc("PaT", {Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  auto p_agg = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("", "v")), false);
  p_agg->SetPartialMode(PartialAggMode::kPartial);
  p_agg->SetArrayElementSqlType("INT64");
  auto f_agg = std::make_shared<AggregateExpression>(
      AggregationType::kAvg, ColumnValueExp(ColumnName("", "v")), false);
  f_agg->SetPartialMode(PartialAggMode::kFinal);
  f_agg->SetArrayElementSqlType("FLOAT64");
  QueryData q{{"PaT"},
              nullptr,
              {NamedExpression("ps", p_agg), NamedExpression("fa", f_agg)}};
  TransactionContext ctx = rs_->BeginContext();

  ASSERT_SUCCESS(q.Rewrite(ctx));

  ASSERT_EQ(q.select_.size(), 2U);
  ASSERT_EQ(q.select_[0].expression->Type(), TypeTag::kAggregateExp);
  ASSERT_EQ(q.select_[1].expression->Type(), TypeTag::kAggregateExp);
  const auto& rp = q.select_[0].expression->AsAggregateExpression();
  const auto& rf = q.select_[1].expression->AsAggregateExpression();
  EXPECT_EQ(rp.GetPartialMode(), PartialAggMode::kPartial);
  EXPECT_EQ(rp.ArrayElementSqlType(), "INT64");
  EXPECT_EQ(rp.Child()->AsColumnValue().GetColumnName().schema, "PaT");
  EXPECT_EQ(rf.GetPartialMode(), PartialAggMode::kFinal);
  EXPECT_EQ(rf.ArrayElementSqlType(), "FLOAT64");
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, OptimizeLogicalUnionAllOrderingAppliesOptimizerOptions) {
  const Schema sc("u", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 64; i >= 1; --i) {
    rows.emplace_back(std::vector<Value>{Value(i)});
  }
  const auto shared_rows = std::make_shared<const std::vector<Row>>(rows);
  auto make_query = [&]() {
    LogicalQuery lq;
    lq.aux_relations.emplace("$u0", sc);
    lq.aux_relations.emplace("$u1", sc);
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kValues,
            .shared_values = shared_rows,
            .output_schema = sc},
        {}, {"$u0"}, "setop_leaf:0"));
    kids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kValues,
            .shared_values = shared_rows,
            .output_schema = sc},
        {}, {"$u1"}, "setop_leaf:1"));
    auto uall = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kUnionAll},
        std::move(kids), {"$u0", "$u1"}, "setop_union_all");
    lq.tree.root = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSort,
            .target_list = {NamedExpression(
                "", ColumnValueExp(ColumnName("", "k")))},
            .sort_ascending = {true},
            .sort_nulls_first = {std::nullopt}},
        std::move(uall), "setop_sort");
    lq.root_required.ordering = {ColumnName("", "k")};
    lq.root_required.sort_ascending = {true};
    lq.root_required.sort_nulls_first = {std::nullopt};
    lq.root_required.ordering_required = true;
    return lq;
  };
  OptimizerOptions tight = OptimizerOptions::Default();
  tight.operator_memory_budget_bytes = 64;
  tight.effective_dop = 1;
  OptimizerOptions wide = OptimizerOptions::Default();
  wide.operator_memory_budget_bytes = size_t{64} << 20;
  wide.effective_dop = 1;
  TransactionContext ctx = rs_->BeginContext();

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, tight_res,
                        Optimizer::OptimizeLogical(make_query(), ctx, tight));
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, wide_res,
                        Optimizer::OptimizeLogical(make_query(), ctx, wide));

  ASSERT_TRUE(tight_res.plan->ExplainInfo().cumulative_cost.has_value());
  ASSERT_TRUE(wide_res.plan->ExplainInfo().cumulative_cost.has_value());
  EXPECT_GT(*tight_res.plan->ExplainInfo().cumulative_cost,
            *wide_res.plan->ExplainInfo().cumulative_cost);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, RewriteTypedArithmeticAppliesToOrderByMatchingSelect) {
  const Schema sc("OrdArithT", {Column("x", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, sc));
    for (int64_t v : {int64_t{3}, int64_t{1}, int64_t{5}, int64_t{2}}) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto mul_neg1 = [] {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("OrdArithT", "x")),
                               BinaryOperation::kMultiply,
                               ConstantValueExp(Value(int64_t{-1})));
  };
  QueryData q{{"OrdArithT"}, nullptr, {NamedExpression("nx", mul_neg1())}};
  q.order_expressions_ = {mul_neg1()};
  q.order_ascending_ = {true};
  q.limit_count_ = 2;
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(q.Rewrite(ctx));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  std::ostringstream dump;
  plan->Dump(dump, 0);

  EXPECT_EQ(dump.str().find("* -1"), std::string::npos) << dump.str();
  EXPECT_TRUE(plan->EnforcesLimit(2, 0)) << dump.str();
  Executor exec = plan->EmitExecutor(ctx);
  std::vector<int64_t> got;
  Row row;
  while (exec->Next(&row, nullptr)) {
    got.push_back(row[0].value.int_value);
  }
  EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(got, (std::vector<int64_t>{-5, -3}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, DecorrelatedSingleTableScanLoadsFreshTlcsStats) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, outer,
        rs_->CreateTable(
            ctx, Schema("TlcsDecOuter", {Column("id", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, inner,
        rs_->CreateTable(
            ctx, Schema("TlcsDecInner", {Column("oid", ValueType::kInt64),
                                         Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(outer.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          inner.Insert(ctx.txn_, Row({Value(i % 40), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext stx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(stx, "TlcsDecOuter"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CompactTableToTlcs(ctx, "TlcsDecInner"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::vector<Row> rows =
      ExecSqlRows(*rs_,
                  "EXPLAIN SELECT o.id FROM TlcsDecOuter o WHERE EXISTS "
                  "(SELECT 1 FROM TlcsDecInner i WHERE i.oid = o.id)");
  std::string explain;
  for (const Row& r : rows) {
    explain.append(r[0].value.varchar_value);
    explain.push_back('\n');
  }

  EXPECT_NE(explain.find("TlcsDecInner"), std::string::npos) << explain;
  EXPECT_NE(explain.find("rows_est=200 access_rows=200"), std::string::npos)
      << explain;
}

TEST_F(OptimizerTest, TrustNotNullSimplifiesPkAndPreservesOuterJoinNulls) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, lt,
        rs_->CreateTable(
            ctx, Schema("TnnL", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, rt,
        rs_->CreateTable(
            ctx, Schema("TnnR", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("w", ValueType::kInt64,
                                        Constraint(Constraint::kNotNull))})));
    ASSERT_SUCCESS(lt.Insert(ctx.txn_, Row({Value(1), Value(10)})).GetStatus());
    ASSERT_SUCCESS(lt.Insert(ctx.txn_, Row({Value(2), Value(20)})).GetStatus());
    ASSERT_SUCCESS(rt.Insert(ctx.txn_, Row({Value(1), Value(99)})).GetStatus());
    ASSERT_SUCCESS(rt.Insert(ctx.txn_, Row({Value(3), Value(77)})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Base-table PK IS NOT NULL is eliminated.
  {
    const auto rows =
        ExecSqlRows(*rs_, "EXPLAIN SELECT id FROM TnnL WHERE id IS NOT NULL");
    std::string explain;
    for (const Row& r : rows) {
      explain.append(r[0].value.varchar_value);
      explain.push_back('\n');
    }
    EXPECT_EQ(explain.find("IS NOT NULL"), std::string::npos) << explain;
  }

  // LEFT JOIN null-supplying PK/NOT NULL must NOT be folded away.
  {
    const auto rows = ExecSqlRows(
        *rs_,
        "SELECT l.id, COALESCE(r.w, -1) FROM TnnL l LEFT JOIN TnnR r "
        "ON l.id = r.id WHERE r.id IS NULL ORDER BY l.id");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{2}));
    EXPECT_EQ(rows[0][1], Value(int64_t{-1}));
  }

  // RIGHT JOIN and FULL JOIN null-supplying PKs must also stay nullable.
  {
    const auto rrows = ExecSqlRows(
        *rs_,
        "SELECT COALESCE(l.id, -1), r.id FROM TnnL l RIGHT JOIN TnnR r "
        "ON l.id = r.id WHERE l.id IS NULL");
    ASSERT_EQ(rrows.size(), 1U);
    EXPECT_EQ(rrows[0][0], Value(int64_t{-1}));
    EXPECT_EQ(rrows[0][1], Value(int64_t{3}));

    const auto frows =
        ExecSqlRows(*rs_,
                    "SELECT COALESCE(l.id, -1), COALESCE(r.id, -2) FROM TnnL l "
                    "FULL OUTER JOIN TnnR r ON l.id = r.id "
                    "WHERE l.id IS NULL OR r.id IS NULL ORDER BY 1, 2");
    ASSERT_EQ(frows.size(), 2U);
    EXPECT_EQ(frows[0][0], Value(int64_t{-1}));
    EXPECT_EQ(frows[0][1], Value(int64_t{3}));
    EXPECT_EQ(frows[1][0], Value(int64_t{2}));
    EXPECT_EQ(frows[1][1], Value(int64_t{-2}));
  }

  // LEFT JOIN with WHERE r.id IS NOT NULL still reduces to INNER JOIN and
  // keeps only matching row id=1 (never returns unmatched id=2).
  {
    const auto rows =
        ExecSqlRows(*rs_,
                    "SELECT l.id FROM TnnL l LEFT JOIN TnnR r ON l.id = r.id "
                    "WHERE r.id IS NOT NULL");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  }

  // A wrapped ValuesPlan (e.g. Limit(Projection(Values))) carrying an
  // unvalidated NOT NULL schema bit must not fold `v.x IS NULL` away to empty.
  {
    const Schema vsc("v", {Column("x", ValueType::kInt64,
                                  Constraint(Constraint::kNotNull))});
    Plan vals = std::make_shared<ValuesPlan>(
        vsc, std::vector<Row>{Row({Value()}), Row({Value(int64_t{7})})});
    Plan wrapped = std::make_shared<LimitPlan>(
        std::make_shared<ProjectionPlan>(
            std::move(vals), std::vector<NamedExpression>{NamedExpression(
                                 "", ColumnValueExp(ColumnName("v", "x")))}),
        size_t{2}, size_t{0});
    const Expression vx = ColumnValueExp(ColumnName("v", "x"));
    QueryData q{{"v"},
                UnaryExpressionExp(vx, UnaryOperation::kIsNull),
                {NamedExpression("x", vx)}};
    q.derived_plans_.emplace("v", std::move(wrapped));
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(q.Rewrite(ctx));

    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
    EXPECT_NE(plan->NodeKind(), PlanKind::kEmpty);
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("IS NULL"), std::string::npos) << dump.str();
  }
}

TEST_F(OptimizerTest, CardinalityOracleSteersSevenTableCyclicDphyp) {
  std::vector<std::string> names;
  {
    TransactionContext ctx = rs_->BeginContext();
    for (int i = 0; i < 7; ++i) {
      std::string name = "CycT" + std::to_string(i);
      const Schema sc(name, {Column("a", ValueType::kInt64),
                             Column("b", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, sc));
      (void)tbl;
      names.push_back(std::move(name));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  std::vector<Expression> preds;
  for (size_t i = 0; i < names.size(); ++i) {
    const size_t next = (i + 1) % names.size();
    preds.push_back(BinaryExpressionExp(
        ColumnValueExp(ColumnName(names[i], "b")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(names[next], "a"))));
  }
  QueryData q{
      names,
      CombineConjuncts(preds),
      {NamedExpression("a0", ColumnValueExp(ColumnName("CycT0", "a")))}};
  OptimizerOptions opts = OptimizerOptions::Default();
  bool saw_pair_34 = false;
  opts.cardinality_oracle =
      [&](const std::vector<std::string>& rels) -> std::optional<double> {
    if (rels.size() <= 1) {
      return 1000.0;
    }
    const bool has3 = std::ranges::find(rels, "CycT3") != rels.end();
    const bool has4 = std::ranges::find(rels, "CycT4") != rels.end();
    if (has3 && has4) {
      if (rels.size() == 2) {
        saw_pair_34 = true;
      }
      return 1.0;
    }
    return 100000.0;
  };
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(q.Rewrite(ctx));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx, opts));

  bool joined_34_directly = false;
  auto collect_leaves = [&](auto& self,
                            const PlanBase* node) -> std::vector<std::string> {
    if (node == nullptr) {
      return {};
    }
    std::vector<const PlanBase*> kids;
    if (const auto* pr = dynamic_cast<const ProjectionPlan*>(node)) {
      kids.push_back(pr->GetSource().get());
    } else if (const auto* sel = dynamic_cast<const SelectionPlan*>(node)) {
      kids.push_back(sel->Src().get());
    } else if (const auto* prod = dynamic_cast<const ProductPlan*>(node)) {
      kids.push_back(prod->Left().get());
      kids.push_back(prod->Right().get());
    }
    if (kids.empty()) {
      const Table* src = node->ScanSource();
      if (src != nullptr) {
        return {std::string(src->GetSchema().Name())};
      }
      return {};
    }
    std::vector<std::string> out;
    for (const PlanBase* k : kids) {
      auto sub = self(self, k);
      out.insert(out.end(), sub.begin(), sub.end());
    }
    std::ranges::sort(out);
    if (kids.size() == 2 && out == std::vector<std::string>{"CycT3", "CycT4"}) {
      joined_34_directly = true;
    }
    return out;
  };
  (void)collect_leaves(collect_leaves, plan.get());
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_TRUE(saw_pair_34);
  EXPECT_TRUE(joined_34_directly) << dump.str();
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, SearchEngineHonorsCanceledRuleContextTransaction) {
  TransactionContext ctx = rs_->BeginContext();
  ctx.txn_.Cancel();
  cascades::Memo m;
  const cascades::GroupId root = m.Build({"t"});
  cascades::RuleSet empty_rules;
  cascades::SearchEngine eng(std::move(m), empty_rules);
  cascades::RuleContext rctx;
  rctx.transaction = &ctx;
  bool impl_called = false;

  const auto best = eng.Optimize(
      root, cascades::PhysicalProperties{},
      [&](cascades::GroupId, const cascades::Memo&,
          const cascades::LogicalExpression&,
          const std::vector<cascades::BestPlan>&,
          const cascades::PhysicalProperties&, const cascades::RuleContext&) {
        impl_called = true;
        return std::vector<cascades::PlanAlternative>{};
      },
      rctx);

  EXPECT_FALSE(best.has_value());
  EXPECT_FALSE(impl_called);
  EXPECT_TRUE(eng.ExploreLimitReached());
  EXPECT_TRUE(eng.OptimizeLimitReached());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest,
       SargRangeMergeAndArithEnvelopeSeekIndexAndPreserveOverflow) {
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE sarg_t (id INT64 PRIMARY KEY, a INT64, pad STRING);");
  (void)ExecSqlRows(*rs_, "CREATE INDEX idx_sarg_a ON sarg_t (a);");
  std::string ins = "INSERT INTO sarg_t VALUES ";
  for (int i = 0; i < 1000; ++i) {
    if (i > 0) ins += ",";
    ins += "(" + std::to_string(i) + "," + std::to_string(i) +
           ",'padding_value_for_index_cost')";
  }
  ins += ";";
  (void)ExecSqlRows(*rs_, ins);
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE sarg_t;");

  const std::string q30_plan = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT id FROM sarg_t WHERE (a >= 10 AND a <= 12) OR (a >= 11 "
      "AND a <= 14);");
  const std::vector<Row> q30_rows = ExecSqlRows(
      *rs_,
      "SELECT id FROM sarg_t WHERE (a >= 10 AND a <= 12) OR (a >= 11 AND a <= "
      "14);");
  const std::string q31_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM sarg_t WHERE a + 1 = 3;");
  const std::vector<Row> q31_rows =
      ExecSqlRows(*rs_, "SELECT id FROM sarg_t WHERE a + 1 = 3;");

  EXPECT_NE(q30_plan.find("Index"), std::string::npos) << q30_plan;
  EXPECT_EQ(q30_plan.find(" OR "), std::string::npos) << q30_plan;
  EXPECT_EQ(q30_rows.size(), 5U);
  EXPECT_NE(q31_plan.find("Index"), std::string::npos) << q31_plan;
  ASSERT_EQ(q31_rows.size(), 1U);
  EXPECT_EQ(q31_rows[0][0], Value(int64_t{2}));

  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO sarg_t VALUES (999999, 9223372036854775807, 'overflow');");
  SqlEngine engine(*rs_);
  TransactionContext ctx = rs_->BeginContext();
  auto res = engine.Execute(ctx, "SELECT id FROM sarg_t WHERE a + 1 = 3;");
  bool failed = !res.HasValue();
  if (res.HasValue()) {
    QueryResult qr = res.MoveValue();
    (void)qr.Collect();
    failed = qr.GetStatus() != Status::kSuccess;
  }
  (void)ctx.Abort();

  EXPECT_TRUE(failed) << q31_plan;
}

TEST_F(OptimizerTest,
       EnforcedCheckConstraintFoldsContradictionAndPreservesNull) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_t (id INT64 PRIMARY KEY, x INT64, "
                    "CHECK (x > 0));");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_t VALUES (1, 10), (2, NULL);");
  (void)ExecSqlRows(*rs_, "ANALYZE ck_t;");

  const std::string contra_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_t WHERE x < 0;");
  const auto contra_rows =
      ExecSqlRows(*rs_, "SELECT id FROM ck_t WHERE x < 0;");
  const std::string null_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_t WHERE x IS NULL;");
  const auto null_rows =
      ExecSqlRows(*rs_, "SELECT id FROM ck_t WHERE x IS NULL;");

  EXPECT_NE(contra_plan.find("EmptyResult"), std::string::npos) << contra_plan;
  EXPECT_TRUE(contra_rows.empty());
  EXPECT_EQ(null_plan.find("EmptyResult"), std::string::npos) << null_plan;
  ASSERT_EQ(null_rows.size(), 1U);
  EXPECT_EQ(null_rows[0][0], Value(int64_t{2}));

  // Throwing sibling must not be folded away; both conjuncts stay in Selection
  // in original order (at runtime, tolerant-WHERE suppresses sibling errors
  // when `x < 0` cleanly rejects the row; see
  // QueryTest.FilterOverflowSurfacesThroughDrainStatus).
  const std::string throw_plan = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT id FROM ck_t WHERE x < 0 AND 1 / 0 = 1;");
  EXPECT_EQ(throw_plan.find("EmptyResult"), std::string::npos) << throw_plan;
  EXPECT_NE(throw_plan.find("1 / 0"), std::string::npos) << throw_plan;
  const std::string throw_first_plan = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT id FROM ck_t WHERE 1 / (id - 1) = 1 AND x < 0;");
  EXPECT_EQ(throw_first_plan.find("EmptyResult"), std::string::npos)
      << throw_first_plan;
  EXPECT_NE(throw_first_plan.find("1 / (ck_t.id - 1)"), std::string::npos)
      << throw_first_plan;
  EXPECT_NE(throw_first_plan.find("ck_t.x < 0"), std::string::npos)
      << throw_first_plan;

  // Disjunctive CHECK (a > 0 OR b > 0) allows (NULL, -1) since NULL OR FALSE
  // is NULL; WHERE a IS NULL AND b < 0 must not fold.
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_or (id INT64 PRIMARY KEY, a INT64, "
                    "b INT64, CHECK (a > 0 OR b > 0));");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_or VALUES (1, NULL, -1);");
  const std::string or_plan = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT id FROM ck_or WHERE a IS NULL AND b < 0;");
  const auto or_rows =
      ExecSqlRows(*rs_, "SELECT id FROM ck_or WHERE a IS NULL AND b < 0;");
  EXPECT_EQ(or_plan.find("EmptyResult"), std::string::npos) << or_plan;
  ASSERT_EQ(or_rows.size(), 1U);
  EXPECT_EQ(or_rows[0][0], Value(int64_t{1}));

  // NOT ENFORCED CHECK must never fold a scan to EmptyResult.
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_ne (id INT64 PRIMARY KEY, x INT64, "
                    "CONSTRAINT c_ne CHECK (x > 0) NOT ENFORCED);");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_ne VALUES (1, -5);");
  const std::string ne_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_ne WHERE x < 0;");
  const auto ne_rows = ExecSqlRows(*rs_, "SELECT id FROM ck_ne WHERE x < 0;");
  EXPECT_EQ(ne_plan.find("EmptyResult"), std::string::npos) << ne_plan;
  ASSERT_EQ(ne_rows.size(), 1U);
  EXPECT_EQ(ne_rows[0][0], Value(int64_t{1}));

  // Non-NULL STRUCT containing a NULL field yields NULL on equality
  // (STRUCT(1, NULL) = STRUCT(1, 1)), so CHECK accepts every row and must not
  // fold WHERE x = 1 to EmptyResult.
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_struct (id INT64 PRIMARY KEY, x INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_struct VALUES (1, 1);");
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, stbl,
                          ctx.GetTable("ck_struct"));
    const Value lhs = Value::Struct({{"f1", Value(int64_t{1})}, {"f2", {}}});
    const Value rhs =
        Value::Struct({{"f1", Value(int64_t{1})}, {"f2", Value(int64_t{1})}});
    const Expression struct_eq = BinaryExpressionExp(
        ConstantValueExp(lhs), BinaryOperation::kEquals, ConstantValueExp(rhs));
    ASSIGN_OR_ASSERT_FAIL(std::string, blob,
                          EncodeCheckExpression(struct_eq, stbl->GetSchema()));
    ASSERT_SUCCESS(rs_->SetTableCheckConstraints(
        ctx, "ck_struct",
        {TableCheckConstraint{.name = "ck_s",
                              .expr_sql = "STRUCT(1, NULL) = STRUCT(1, 1)",
                              .expr_blob = std::move(blob)}}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string struct_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_struct WHERE x = 1;");
  const auto struct_rows =
      ExecSqlRows(*rs_, "SELECT id FROM ck_struct WHERE x = 1;");
  EXPECT_EQ(struct_plan.find("EmptyResult"), std::string::npos) << struct_plan;
  ASSERT_EQ(struct_rows.size(), 1U);
  EXPECT_EQ(struct_rows[0][0], Value(int64_t{1}));
}

TEST_F(OptimizerTest, CompoundCheckAndCrossJoinCheckPropagation) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_comp (id INT64 PRIMARY KEY, x INT64, "
                    "CHECK (x > 0 AND x IS NOT NULL));");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_comp VALUES (1, 1), (2, 5);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_pair (id INT64 PRIMARY KEY, x INT64, "
                    "CHECK (x >= 1), CHECK (x <= 1));");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_pair VALUES (1, 1), (2, NULL);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_hi (id INT64 PRIMARY KEY, k INT64, "
                    "CHECK (k > 100));");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_lo (id INT64 PRIMARY KEY, k INT64, "
                    "CHECK (k < 50));");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE ck_plain (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_hi VALUES (1, 150), (2, NULL);");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_lo VALUES (1, 10), (2, NULL);");
  (void)ExecSqlRows(*rs_, "INSERT INTO ck_plain VALUES (1, 10), (2, 150);");

  // Compound CHECK(x > 0 AND x IS NOT NULL) proves x > -1 is a tautology.
  const std::string taut_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_comp WHERE x > -1;");
  EXPECT_EQ(taut_plan.find("-1"), std::string::npos) << taut_plan;
  EXPECT_EQ(ExecSqlRows(*rs_, "SELECT id FROM ck_comp WHERE x > -1;").size(),
            2U);

  // Separate CHECK(x >= 1), CHECK(x <= 1) jointly contradict x <> 1 (since
  // x <> 1 rejects NULL), while keeping x IS NULL alive!
  const std::string ne_plan =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id FROM ck_pair WHERE x <> 1;");
  EXPECT_NE(ne_plan.find("EmptyResult"), std::string::npos) << ne_plan;
  const auto null_rows =
      ExecSqlRows(*rs_, "SELECT id FROM ck_pair WHERE x IS NULL;");
  ASSERT_EQ(null_rows.size(), 1U);
  EXPECT_EQ(null_rows[0][0], Value(int64_t{2}));

  // Cross-inner-equi-join CHECK contradiction folds the join to EmptyResult,
  // even when both tables contain NULL rows (inner `=` rejects NULL).
  const std::string join_dead = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT a.id FROM ck_hi a JOIN ck_lo b ON a.k = b.k;");
  EXPECT_NE(join_dead.find("EmptyResult"), std::string::npos) << join_dead;
  EXPECT_TRUE(
      ExecSqlRows(*rs_, "SELECT a.id FROM ck_hi a JOIN ck_lo b ON a.k = b.k;")
          .empty());

  // Cross-inner-equi-join CHECK contradiction against peer WHERE filter.
  const std::string join_where_dead = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT a.id FROM ck_hi a JOIN ck_plain b ON a.k = b.k "
      "WHERE b.k < 50;");
  EXPECT_NE(join_where_dead.find("EmptyResult"), std::string::npos)
      << join_where_dead;

  // Non-contradictory peer inner join propagates CHECK bound k > 100 and keeps
  // the matching row.
  const auto join_ok = ExecSqlRows(
      *rs_, "SELECT a.id, b.id FROM ck_hi a JOIN ck_plain b ON a.k = b.k;");
  ASSERT_EQ(join_ok.size(), 1U);
  EXPECT_EQ(join_ok[0][0], Value(int64_t{1}));
  EXPECT_EQ(join_ok[0][1], Value(int64_t{2}));
}

TEST_F(OptimizerTest, DphypCostFnModelsIndexJoinAndNonInnerMixedJoinsRun) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE dp_tiny (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE dp_big (id INT64 PRIMARY KEY, k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE INDEX dp_big_k ON dp_big (k);");
  (void)ExecSqlRows(*rs_, "INSERT INTO dp_tiny VALUES (1, 1), (2, 2);");
  std::string ins = "INSERT INTO dp_big VALUES ";
  for (int i = 0; i < 40; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i) + ", " +
           std::to_string(i * 10) + ")";
  }
  (void)ExecSqlRows(*rs_, ins + ";");

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_tiny,
                        ctx.GetTable("dp_tiny"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_big, ctx.GetTable("dp_big"));
  auto st_tiny = std::make_shared<TableStatistics>(t_tiny->GetSchema());
  st_tiny->Assign(10,
                  {ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {},
                                             {}, {}, {}, 0.0)},
                  0, true);
  auto st_big = std::make_shared<TableStatistics>(t_big->GetSchema());
  st_big->Assign(1000000,
                 {ColumnStats::FromRawParts(ValueType::kInt64, 1000000, 0,
                                            1000000, {}, {}, {}, {}, 0.0),
                  ColumnStats::FromRawParts(ValueType::kInt64, 1000000, 0,
                                            1000000, {}, {}, {}, {}, 0.0),
                  ColumnStats::FromRawParts(ValueType::kInt64, 1000000, 0, 100,
                                            {}, {}, {}, {}, 0.0)},
                 0, true);
  cascades::Memo m;
  m.SetTableSchemas(
      {{"dp_tiny", t_tiny->GetSchema()}, {"dp_big", t_big->GetSchema()}});
  m.SetRelationRows({{"dp_tiny", 10.0}, {"dp_big", 1000000.0}});
  const Expression eq =
      BinaryExpressionExp(ColumnValueExp("dp_tiny.k"), BinaryOperation::kEquals,
                          ColumnValueExp("dp_big.k"));
  ASSERT_TRUE(m.TryBuild({"dp_tiny", "dp_big"}, {{eq, {"dp_tiny", "dp_big"}}})
                  .HasValue());
  m.SetJoinCardinalityCallback(
      [](const join_order::JoinCardinalityInput&) { return 10.0; });
  const auto hj_only = m.SolveJoinOrder({"dp_tiny", "dp_big"});
  cascades::RuleContext rctx;
  rctx.tables = {{"dp_tiny", t_tiny}, {"dp_big", t_big}};
  rctx.statistics = {{"dp_tiny", st_tiny}, {"dp_big", st_big}};
  m.SetActiveRuleContext(&rctx);
  const auto with_idx = m.SolveJoinOrder({"dp_tiny", "dp_big"});
  m.SetActiveRuleContext(nullptr);

  ASSERT_NE(hj_only.root, nullptr);
  ASSERT_NE(with_idx.root, nullptr);
  EXPECT_LT(with_idx.root->cost * 100.0, hj_only.root->cost);
  ASSERT_SUCCESS(ctx.PreCommit());

  // Mixed LEFT/SEMI/ANTI joins with analyzed tables and upper INNER AND
  // conjuncts execute cleanly with exact results.
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE dp_tiny;");
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE dp_big;");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE dp_mid (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO dp_mid VALUES (1, 1), (3, 3);");
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE dp_mid;");
  const auto rows = ExecSqlRows(
      *rs_,
      "SELECT t.id, m.id FROM (dp_tiny t LEFT JOIN dp_mid m ON t.k = m.k) "
      "JOIN dp_big b ON t.k = b.k AND (m.k IS NULL OR m.k = b.k) "
      "ORDER BY t.id;");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[1][1].IsNull());
  const auto anti_rows =
      ExecSqlRows(*rs_,
                  "SELECT t.id FROM dp_tiny t WHERE NOT EXISTS "
                  "(SELECT 1 FROM dp_mid m WHERE m.k = t.k) ORDER BY t.id;");
  ASSERT_EQ(anti_rows.size(), 1U);
  EXPECT_EQ(anti_rows[0][0], Value(int64_t{2}));
}

TEST_F(OptimizerTest, CollatedSingletonStringNotInRetainsIn) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE coll_in_t (id INT64 PRIMARY KEY, "
                    "state STRING COLLATE 'und:ci');");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO coll_in_t VALUES (1, 'open'), (2, 'Closed');");

  const std::string plan =
      ExecSqlExplain(*rs_,
                     "EXPLAIN SELECT id FROM coll_in_t "
                     "WHERE state NOT IN (COLLATE('closed', 'und:ci'));");
  const auto rows =
      ExecSqlRows(*rs_,
                  "SELECT id FROM coll_in_t "
                  "WHERE state NOT IN (COLLATE('closed', 'und:ci'));");

  EXPECT_NE(plan.find(" IN ("), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

TEST_F(OptimizerTest, CorruptTlcsStatsBlobFailsClosed) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            ctx, Schema("tlcs_bad", {Column("id", ValueType::kInt64)})));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("tlcs_bad"));
  ASSERT_GT(tbl->LayoutGeneration(), 0U);
  auto bad_blob = std::make_shared<const std::string>("TLCSST09corrupt!");
  auto store = std::make_shared<LSTableStore>();
  store->is_persistent_tlcs = true;
  store->layout_generation = tbl->LayoutGeneration();
  store->first_pid = tbl->FirstPageId();
  store->total_rows = 1;
  store->owned_column_stats = bad_blob;
  store->serialized_column_stats = *bad_blob;
  tbl->SetLSTableStore(store);
  QueryData q;
  q.from_ = {"tlcs_bad"};
  q.select_ = {NamedExpression(ColumnName("tlcs_bad", "id"))};

  const StatusOr<Plan> res = Optimizer::Optimize(q, ctx);

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt);
  tbl->SetLSTableStore(nullptr);
  (void)ctx.Abort();
}

TEST_F(OptimizerTest, LogicalPropertiesSection32SqlEndToEnd) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE lp_pk (id INT64 PRIMARY KEY, v INT64, "
                    "tag STRING COLLATE 'und:ci');");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO lp_pk VALUES (10, 300, 'b'), (42, 100, 'A'), "
                    "(5, 200, 'a');");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE lp_cu (id INT64 PRIMARY KEY, a INT64, "
                    "b INT64);");
  (void)ExecSqlRows(*rs_, "CREATE UNIQUE INDEX lp_cu_ab ON lp_cu (a, b);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO lp_cu VALUES (1, 1, 10), (2, 1, 20), "
                    "(3, 1, NULL), (4, 1, NULL), (5, 2, 10);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE lp_nu (id INT64 PRIMARY KEY, u INT64);");
  (void)ExecSqlRows(*rs_, "CREATE UNIQUE INDEX lp_nu_u ON lp_nu (u);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO lp_nu VALUES (1, 100), (2, NULL), (3, NULL);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE lp_empty (k INT64);");

  const auto pk_rows = ExecSqlRows(
      *rs_, "SELECT DISTINCT v FROM lp_pk WHERE id = 42 ORDER BY v;");
  const auto fd_rows =
      ExecSqlRows(*rs_, "SELECT id, v FROM lp_pk ORDER BY id, v;");
  const auto cu_all = ExecSqlRows(
      *rs_, "SELECT DISTINCT b FROM lp_cu WHERE a = 1 ORDER BY b NULLS LAST;");
  const auto cu_nn = ExecSqlRows(
      *rs_,
      "SELECT DISTINCT b FROM lp_cu WHERE a = 1 AND b IS NOT NULL ORDER BY b;");
  const auto nu_all =
      ExecSqlRows(*rs_, "SELECT DISTINCT u FROM lp_nu ORDER BY u NULLS LAST;");
  const auto nu_join = ExecSqlRows(
      *rs_,
      "SELECT DISTINCT p.id FROM lp_pk p LEFT JOIN lp_nu n ON p.v = n.u "
      "ORDER BY p.id;");
  const auto nu_inner =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT p.id FROM lp_pk p JOIN lp_nu n ON p.v = n.u "
                  "WHERE p.id = 42;");
  const auto semi_rows =
      ExecSqlRows(*rs_,
                  "SELECT id FROM lp_nu l WHERE EXISTS "
                  "(SELECT 1 FROM lp_pk p WHERE p.v = l.u) ORDER BY id;");
  const auto semi_empty =
      ExecSqlRows(*rs_,
                  "SELECT id FROM lp_nu l WHERE EXISTS "
                  "(SELECT 1 FROM lp_empty e WHERE e.k = l.u);");

  ASSERT_EQ(pk_rows.size(), 1U);
  EXPECT_EQ(pk_rows[0][0], Value(int64_t{100}));
  ASSERT_EQ(fd_rows.size(), 3U);
  EXPECT_EQ(fd_rows[0][0], Value(int64_t{5}));
  EXPECT_EQ(fd_rows[1][0], Value(int64_t{10}));
  EXPECT_EQ(fd_rows[2][0], Value(int64_t{42}));
  ASSERT_EQ(cu_all.size(), 3U);
  EXPECT_EQ(cu_all[0][0], Value(int64_t{10}));
  EXPECT_EQ(cu_all[1][0], Value(int64_t{20}));
  EXPECT_TRUE(cu_all[2][0].IsNull());
  ASSERT_EQ(cu_nn.size(), 2U);
  EXPECT_EQ(cu_nn[0][0], Value(int64_t{10}));
  EXPECT_EQ(cu_nn[1][0], Value(int64_t{20}));
  ASSERT_EQ(nu_all.size(), 2U);
  EXPECT_EQ(nu_all[0][0], Value(int64_t{100}));
  EXPECT_TRUE(nu_all[1][0].IsNull());
  ASSERT_EQ(nu_join.size(), 3U);
  EXPECT_EQ(nu_join[0][0], Value(int64_t{5}));
  EXPECT_EQ(nu_join[1][0], Value(int64_t{10}));
  EXPECT_EQ(nu_join[2][0], Value(int64_t{42}));
  ASSERT_EQ(nu_inner.size(), 1U);
  EXPECT_EQ(nu_inner[0][0], Value(int64_t{42}));
  ASSERT_EQ(semi_rows.size(), 1U);
  EXPECT_EQ(semi_rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(semi_empty.empty());
}

TEST_F(OptimizerTest, MixedJoinCdcReorderingSqlEndToEnd) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE mc_a (id INT64, k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE mc_b (id INT64, k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE mc_c (id INT64, k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE mc_d (id INT64, k INT64, v INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE mc_empty (id INT64, k INT64, v INT64);");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO mc_a VALUES (1, 10, 2), (2, 20, 0), (3, 30, 5), "
      "(4, NULL, 1);");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO mc_b VALUES (1, 10, 100), (2, 10, 200), (3, 30, NULL);");
  (void)ExecSqlRows(
      *rs_, "INSERT INTO mc_c VALUES (1, 10, 100), (2, 20, 999), (3, 99, 50);");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO mc_d VALUES (1, 10, 100), (2, 30, 500), (3, 40, NULL);");

  const std::string explain_text = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT a.id, b.id, c.id FROM (mc_a a LEFT JOIN mc_b b ON "
      "a.k = b.k) JOIN mc_c c ON a.k = c.k ORDER BY a.id, b.id NULLS LAST, "
      "c.id;");
  const auto q1 = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id, c.id FROM (mc_a a LEFT JOIN mc_b b ON a.k = b.k) "
      "JOIN mc_c c ON a.k = c.k ORDER BY a.id, b.id NULLS LAST, c.id;");
  const auto q2 = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id, c.id, d.id FROM ((mc_a a JOIN mc_b b ON a.k = b.k) "
      "LEFT JOIN mc_c c ON b.k = c.k) JOIN mc_d d ON (c.v IS NULL OR "
      "c.v = d.v) ORDER BY a.id, b.id, c.id NULLS LAST, d.id;");
  const auto q3_nr = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id, c.id FROM (mc_a a LEFT JOIN mc_b b ON a.k = b.k) "
      "LEFT JOIN mc_c c ON b.k = c.k ORDER BY a.id, b.id NULLS LAST, "
      "c.id NULLS LAST;");
  const auto q3_non_nr = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id, c.id FROM (mc_a a LEFT JOIN mc_b b ON a.k = b.k) "
      "LEFT JOIN mc_c c ON (b.v IS NULL OR b.v = c.v) ORDER BY a.id, "
      "b.id NULLS LAST, c.id NULLS LAST;");
  const auto q4_full = ExecSqlRows(
      *rs_,
      "SELECT a.id, c.id, d.id FROM (mc_a a FULL OUTER JOIN mc_c c ON "
      "a.k = c.k) LEFT JOIN mc_d d ON c.k = d.k ORDER BY a.id NULLS LAST, "
      "c.id NULLS LAST, d.id NULLS LAST;");
  const auto q4_right = ExecSqlRows(
      *rs_,
      "SELECT c.id, a.id, b.id FROM mc_c c RIGHT JOIN (mc_a a JOIN mc_b b ON "
      "a.k = b.k) ON a.k = c.k ORDER BY a.id, b.id, c.id NULLS LAST;");
  const auto q5_exists = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id FROM mc_a a LEFT JOIN mc_b b ON a.k = b.k WHERE "
      "EXISTS (SELECT 1 FROM mc_c c WHERE c.k = a.k) ORDER BY a.id, "
      "b.id NULLS LAST;");
  const auto q5_not_exists = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id FROM mc_a a LEFT JOIN mc_b b ON a.k = b.k WHERE "
      "NOT EXISTS (SELECT 1 FROM mc_empty e WHERE e.k = a.k) ORDER BY a.id, "
      "b.id NULLS LAST;");
  const auto q6_guarded_div = ExecSqlRows(
      *rs_,
      "SELECT a.id, b.id, c.id FROM (mc_a a JOIN mc_b b ON a.k = b.k AND "
      "b.id = 1) LEFT JOIN mc_c c ON a.k = c.k AND 100 / a.v > 0 "
      "ORDER BY a.id, b.id, c.id NULLS LAST;");

  EXPECT_NE(explain_text.find("join_enumeration"), std::string::npos)
      << explain_text;

  ASSERT_EQ(q1.size(), 3U);
  EXPECT_EQ(q1[0][0], Value(int64_t{1}));
  EXPECT_EQ(q1[0][1], Value(int64_t{1}));
  EXPECT_EQ(q1[0][2], Value(int64_t{1}));
  EXPECT_EQ(q1[1][0], Value(int64_t{1}));
  EXPECT_EQ(q1[1][1], Value(int64_t{2}));
  EXPECT_EQ(q1[1][2], Value(int64_t{1}));
  EXPECT_EQ(q1[2][0], Value(int64_t{2}));
  EXPECT_TRUE(q1[2][1].IsNull());
  EXPECT_EQ(q1[2][2], Value(int64_t{2}));

  ASSERT_EQ(q2.size(), 5U);
  EXPECT_EQ(q2[0][0], Value(int64_t{1}));
  EXPECT_EQ(q2[0][2], Value(int64_t{1}));
  EXPECT_EQ(q2[0][3], Value(int64_t{1}));
  EXPECT_EQ(q2[2][0], Value(int64_t{3}));
  EXPECT_TRUE(q2[2][2].IsNull());
  EXPECT_EQ(q2[2][3], Value(int64_t{1}));
  EXPECT_EQ(q2[4][0], Value(int64_t{3}));
  EXPECT_TRUE(q2[4][2].IsNull());
  EXPECT_EQ(q2[4][3], Value(int64_t{3}));

  ASSERT_EQ(q3_nr.size(), 5U);
  EXPECT_EQ(q3_nr[2][0], Value(int64_t{2}));
  EXPECT_TRUE(q3_nr[2][1].IsNull());
  EXPECT_TRUE(q3_nr[2][2].IsNull());
  ASSERT_EQ(q3_non_nr.size(), 11U);

  ASSERT_EQ(q4_full.size(), 5U);
  EXPECT_EQ(q4_full[0][0], Value(int64_t{1}));
  EXPECT_EQ(q4_full[0][2], Value(int64_t{1}));
  EXPECT_TRUE(q4_full[4][0].IsNull());
  EXPECT_EQ(q4_full[4][1], Value(int64_t{3}));
  EXPECT_TRUE(q4_full[4][2].IsNull());

  ASSERT_EQ(q4_right.size(), 3U);
  EXPECT_EQ(q4_right[0][0], Value(int64_t{1}));
  EXPECT_EQ(q4_right[0][1], Value(int64_t{1}));
  EXPECT_EQ(q4_right[2][1], Value(int64_t{3}));
  EXPECT_TRUE(q4_right[2][0].IsNull());

  ASSERT_EQ(q5_exists.size(), 3U);
  EXPECT_EQ(q5_exists[2][0], Value(int64_t{2}));
  EXPECT_TRUE(q5_exists[2][1].IsNull());
  ASSERT_EQ(q5_not_exists.size(), 5U);

  ASSERT_EQ(q6_guarded_div.size(), 1U);
  EXPECT_EQ(q6_guarded_div[0][0], Value(int64_t{1}));
  EXPECT_EQ(q6_guarded_div[0][1], Value(int64_t{1}));
  EXPECT_EQ(q6_guarded_div[0][2], Value(int64_t{1}));
}

TEST_F(OptimizerTest, OrderDfsaAndColumbiaSearchSqlEndToEnd) {
  ExecSqlRows(*rs_,
              "CREATE TABLE od_t (id INT PRIMARY KEY, a INT NOT NULL, "
              "b INT NOT NULL, v INT, s VARCHAR);");
  ExecSqlRows(*rs_, "CREATE INDEX idx_od_t_ab ON od_t (a, b);");
  ExecSqlRows(*rs_, "CREATE TABLE od_u (k INT NOT NULL, v INT);");
  ExecSqlRows(*rs_, "CREATE INDEX idx_od_u_k ON od_u (k);");
  ExecSqlRows(*rs_,
              "INSERT INTO od_t VALUES "
              "(1, 1, 30, 100, 'b'), (2, 1, 10, 200, 'A'), "
              "(3, 1, 20, 50, 'a'), (4, 1, 20, 10, 'B'), "
              "(5, 2, 15, 300, 'c'), (6, 2, 5, 400, 'C');");
  ExecSqlRows(*rs_, "INSERT INTO od_u VALUES (1, 11), (2, 22), (3, 33);");
  ExecSqlRows(*rs_, "ANALYZE TABLE od_t;");
  ExecSqlRows(*rs_, "ANALYZE TABLE od_u;");

  const std::string exp_pin_asc = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT id, b FROM od_t WHERE a = 1 ORDER BY b;");
  const auto q_pin_asc =
      ExecSqlRows(*rs_, "SELECT id, b FROM od_t WHERE a = 1 ORDER BY b;");
  const auto q_pin_desc =
      ExecSqlRows(*rs_, "SELECT id, b FROM od_t WHERE a = 1 ORDER BY b DESC;");
  const std::string exp_const_ab = ExecSqlExplain(
      *rs_, "EXPLAIN SELECT id, a, b FROM od_t WHERE a = 1 ORDER BY a, b;");
  const auto q_const_ab =
      ExecSqlRows(*rs_, "SELECT id, a, b FROM od_t WHERE a = 1 ORDER BY a, b;");
  const std::string exp_pk_fd =
      ExecSqlExplain(*rs_, "EXPLAIN SELECT id, v FROM od_t ORDER BY id, v;");
  const auto q_pk_fd =
      ExecSqlRows(*rs_, "SELECT id, v FROM od_t ORDER BY id, v;");
  const auto q_join_ec =
      ExecSqlRows(*rs_,
                  "SELECT t.id, u.k, u.v FROM od_t t JOIN od_u u ON t.id = u.k "
                  "ORDER BY u.k;");
  const auto q_coll_bin = ExecSqlRows(*rs_, "SELECT s FROM od_t ORDER BY s;");
  const auto q_coll_ci =
      ExecSqlRows(*rs_, "SELECT s FROM od_t ORDER BY s COLLATE 'und:ci', id;");
  const auto q_inc_lim = ExecSqlRows(
      *rs_, "SELECT id, b, v FROM od_t WHERE a = 1 ORDER BY b, v LIMIT 3;");
  const auto q_dist_ord =
      ExecSqlRows(*rs_, "SELECT DISTINCT a FROM od_t ORDER BY a DESC;");
  const auto q_win_ord = ExecSqlRows(
      *rs_,
      "SELECT id, a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b, id) "
      "AS rn FROM od_t ORDER BY a, b, id;");
  const auto q_union_ord =
      ExecSqlRows(*rs_,
                  "SELECT a, b FROM od_t WHERE a = 1 UNION ALL "
                  "SELECT a, b FROM od_t WHERE a = 2 ORDER BY a, b;");

  EXPECT_EQ(exp_pin_asc.find("Sort"), std::string::npos) << exp_pin_asc;
  EXPECT_EQ(exp_const_ab.find("Sort"), std::string::npos) << exp_const_ab;
  EXPECT_EQ(exp_pk_fd.find("Sort"), std::string::npos) << exp_pk_fd;

  ASSERT_EQ(q_pin_asc.size(), 4U);
  EXPECT_EQ(q_pin_asc[0][1], Value(int64_t{10}));
  EXPECT_EQ(q_pin_asc[1][1], Value(int64_t{20}));
  EXPECT_EQ(q_pin_asc[2][1], Value(int64_t{20}));
  EXPECT_EQ(q_pin_asc[3][1], Value(int64_t{30}));

  ASSERT_EQ(q_pin_desc.size(), 4U);
  EXPECT_EQ(q_pin_desc[0][1], Value(int64_t{30}));
  EXPECT_EQ(q_pin_desc[3][1], Value(int64_t{10}));

  ASSERT_EQ(q_const_ab.size(), 4U);
  EXPECT_EQ(q_const_ab[0][2], Value(int64_t{10}));
  EXPECT_EQ(q_const_ab[3][2], Value(int64_t{30}));

  ASSERT_EQ(q_pk_fd.size(), 6U);
  for (size_t i = 0; i < 6; ++i) {
    EXPECT_EQ(q_pk_fd[i][0], Value(static_cast<int64_t>(i + 1)));
  }

  ASSERT_EQ(q_join_ec.size(), 3U);
  EXPECT_EQ(q_join_ec[0][1], Value(int64_t{1}));
  EXPECT_EQ(q_join_ec[1][1], Value(int64_t{2}));
  EXPECT_EQ(q_join_ec[2][1], Value(int64_t{3}));

  ASSERT_EQ(q_coll_bin.size(), 6U);
  EXPECT_EQ(q_coll_bin[0][0], Value("A"));
  EXPECT_EQ(q_coll_bin[1][0], Value("B"));
  EXPECT_EQ(q_coll_bin[2][0], Value("C"));
  EXPECT_EQ(q_coll_bin[3][0], Value("a"));
  EXPECT_EQ(q_coll_bin[4][0], Value("b"));
  EXPECT_EQ(q_coll_bin[5][0], Value("c"));

  ASSERT_EQ(q_coll_ci.size(), 6U);
  EXPECT_EQ(q_coll_ci[0][0], Value("A"));
  EXPECT_EQ(q_coll_ci[1][0], Value("a"));
  EXPECT_EQ(q_coll_ci[2][0], Value("b"));
  EXPECT_EQ(q_coll_ci[3][0], Value("B"));
  EXPECT_EQ(q_coll_ci[4][0], Value("c"));
  EXPECT_EQ(q_coll_ci[5][0], Value("C"));

  ASSERT_EQ(q_inc_lim.size(), 3U);
  EXPECT_EQ(q_inc_lim[0][0], Value(int64_t{2}));
  EXPECT_EQ(q_inc_lim[1][0], Value(int64_t{4}));
  EXPECT_EQ(q_inc_lim[2][0], Value(int64_t{3}));

  ASSERT_EQ(q_dist_ord.size(), 2U);
  EXPECT_EQ(q_dist_ord[0][0], Value(int64_t{2}));
  EXPECT_EQ(q_dist_ord[1][0], Value(int64_t{1}));

  ASSERT_EQ(q_win_ord.size(), 6U);
  EXPECT_EQ(q_win_ord[0][3], Value(int64_t{1}));
  EXPECT_EQ(q_win_ord[3][3], Value(int64_t{4}));
  EXPECT_EQ(q_win_ord[4][0], Value(int64_t{6}));
  EXPECT_EQ(q_win_ord[4][3], Value(int64_t{1}));
  EXPECT_EQ(q_win_ord[5][0], Value(int64_t{5}));
  EXPECT_EQ(q_win_ord[5][3], Value(int64_t{2}));

  ASSERT_EQ(q_union_ord.size(), 6U);
  EXPECT_EQ(q_union_ord[0][0], Value(int64_t{1}));
  EXPECT_EQ(q_union_ord[0][1], Value(int64_t{10}));
  EXPECT_EQ(q_union_ord[4][0], Value(int64_t{2}));
  EXPECT_EQ(q_union_ord[4][1], Value(int64_t{5}));
  EXPECT_EQ(q_union_ord[5][0], Value(int64_t{2}));
  EXPECT_EQ(q_union_ord[5][1], Value(int64_t{15}));
}

TEST_F(OptimizerTest, SingletonWindowFoldAndPkCountStarSqlEndToEnd) {
  ExecSqlRows(*rs_,
              "CREATE TABLE sw_ev (event_id INT PRIMARY KEY, dept_id INT, "
              "amount INT);");
  ExecSqlRows(*rs_,
              "INSERT INTO sw_ev VALUES "
              "(1, 10, 100), (2, 10, 80), (3, 20, NULL);");
  ExecSqlRows(*rs_, "ANALYZE TABLE sw_ev;");

  const std::string exp_win_ord = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT event_id, "
      "ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY amount) AS rn "
      "FROM sw_ev ORDER BY event_id;");
  const auto q_win_ord = ExecSqlRows(
      *rs_,
      "SELECT event_id, "
      "ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY amount) AS rn "
      "FROM sw_ev ORDER BY event_id;");
  const auto q_win_unaliased =
      ExecSqlRows(*rs_,
                  "SELECT event_id, ROW_NUMBER() OVER (PARTITION BY event_id) "
                  "FROM sw_ev ORDER BY event_id;");
  const auto q_win_qualify = ExecSqlRows(
      *rs_,
      "SELECT event_id, dept_id FROM sw_ev "
      "QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY amount) = 1 "
      "ORDER BY event_id;");
  const std::string exp_pk_cnt = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT event_id, dept_id, COUNT(*) AS n "
      "FROM sw_ev GROUP BY event_id, dept_id ORDER BY event_id;");
  const auto q_pk_cnt =
      ExecSqlRows(*rs_,
                  "SELECT event_id, dept_id, COUNT(*) AS n "
                  "FROM sw_ev GROUP BY event_id, dept_id ORDER BY event_id;");

  EXPECT_EQ(exp_win_ord.find("WindowExecutor"), std::string::npos)
      << exp_win_ord;
  ASSERT_EQ(q_win_ord.size(), 3U);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(q_win_ord[i][0], Value(static_cast<int64_t>(i + 1)));
    EXPECT_EQ(q_win_ord[i][1], Value(int64_t{1}));
  }
  ASSERT_EQ(q_win_unaliased.size(), 3U);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(q_win_unaliased[i][0], Value(static_cast<int64_t>(i + 1)));
    EXPECT_EQ(q_win_unaliased[i][1], Value(int64_t{1}));
  }
  ASSERT_EQ(q_win_qualify.size(), 3U);
  EXPECT_EQ(q_win_qualify[0][1], Value(int64_t{10}));
  EXPECT_EQ(q_win_qualify[2][1], Value(int64_t{20}));

  EXPECT_EQ(exp_pk_cnt.find("GroupedPipeline"), std::string::npos)
      << exp_pk_cnt;
  EXPECT_EQ(exp_pk_cnt.find("Aggregate"), std::string::npos) << exp_pk_cnt;
  ASSERT_EQ(q_pk_cnt.size(), 3U);
  EXPECT_EQ(q_pk_cnt[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{1})}));
  EXPECT_EQ(q_pk_cnt[2],
            Row({Value(int64_t{3}), Value(int64_t{20}), Value(int64_t{1})}));
}

TEST_F(OptimizerTest, OptimizeLogicalSingleMemoWindowHavingAggJoinAndDphyp) {
  auto drain_plan = [](const Plan& plan, TransactionContext& ctx) {
    Executor ex = plan->EmitExecutor(ctx);
    std::vector<Row> out;
    Row row;
    while (ex->Next(&row, nullptr)) {
      out.push_back(row);
    }
    return out;
  };
  auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = alias},
        {}, {alias});
  };
  auto make_win = [](const std::string& fn,
                     std::vector<WindowOrderTerm> order_by) {
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = fn;
    call->order_by = std::move(order_by);
    return Expression(std::move(call));
  };

  ExecSqlRows(*rs_,
              "CREATE TABLE lq_cust (id INT PRIMARY KEY, region VARCHAR NOT "
              "NULL);");
  ExecSqlRows(*rs_,
              "CREATE TABLE lq_orders (id INT PRIMARY KEY, cust_id INT NOT "
              "NULL, amt INT NOT NULL);");
  ExecSqlRows(*rs_,
              "CREATE TABLE lq_items (id INT PRIMARY KEY, order_id INT NOT "
              "NULL, qty INT NOT NULL);");
  ExecSqlRows(*rs_,
              "INSERT INTO lq_cust VALUES (1, 'east'), (2, 'west'), "
              "(3, 'north');");
  ExecSqlRows(*rs_,
              "INSERT INTO lq_orders VALUES (10, 1, 20), (11, 1, 30), "
              "(12, 2, 40), (13, 3, 10);");
  ExecSqlRows(*rs_, "INSERT INTO lq_items VALUES (100, 10, 2), (101, 12, 5);");
  ExecSqlRows(*rs_, "ANALYZE TABLE lq_cust;");
  ExecSqlRows(*rs_, "ANALYZE TABLE lq_orders;");
  ExecSqlRows(*rs_, "ANALYZE TABLE lq_items;");

  TransactionContext ctx = rs_->BeginContext();
  std::vector<std::unique_ptr<normalize::LogicalNode>> j_kids;
  j_kids.push_back(make_scan("o"));
  j_kids.push_back(make_scan("c"));
  auto join_oc = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(ColumnValueExp("o.cust_id"),
                                           BinaryOperation::kEquals,
                                           ColumnValueExp("c.id"))},
      std::move(j_kids), {"o", "c"});
  auto agg_reg = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kAggregation,
          .target_list = {NamedExpression(
              "total_amt",
              AggregateExpressionExp(AggregationType::kSum,
                                     ColumnValueExp("o.amt"), false))},
          .grouping_sets = {ColumnValueExp("c.region")}},
      std::move(join_oc));
  auto having_node = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSelection,
          .predicate = BinaryExpressionExp(
              ColumnValueExp("total_amt"), BinaryOperation::kGreaterThanEquals,
              ConstantValueExp(Value(int64_t{30})))},
      std::move(agg_reg));
  auto win_node = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kWindow,
          .target_list = {NamedExpression(
              "rn", make_win("ROW_NUMBER",
                             {{.expression = ColumnValueExp("total_amt"),
                               .ascending = false},
                              {.expression = ColumnValueExp("c.region"),
                               .ascending = true}}))}},
      std::move(having_node));
  auto proj_node = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression("region", ColumnValueExp("c.region")),
                          NamedExpression("total_amt",
                                          ColumnValueExp("total_amt")),
                          NamedExpression("rn", ColumnValueExp("rn"))}},
      std::move(win_node));
  auto sort_node = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSort,
          .target_list = {NamedExpression("", ColumnValueExp("rn"))},
          .sort_ascending = {true},
          .sort_nulls_first = {std::nullopt}},
      std::move(proj_node));

  LogicalQuery lq;
  lq.tree.root = std::move(sort_node);
  lq.base_tables = {{"o", "lq_orders"}, {"c", "lq_cust"}};
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));

  EXPECT_EQ(res.physical_tables_touched,
            (std::vector<std::string>{"lq_cust", "lq_orders"}));
  EXPECT_FALSE(res.depends_on_snapshot_proof);
  EXPECT_FALSE(res.search_incomplete);
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("Window"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("Aggregate"), std::string::npos) << dump.str();
  const auto rows = drain_plan(res.plan, ctx);
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0],
            Row({Value("east"), Value(int64_t{50}), Value(int64_t{1})}));
  EXPECT_EQ(rows[1],
            Row({Value("west"), Value(int64_t{40}), Value(int64_t{2})}));

  std::vector<std::unique_ptr<normalize::LogicalNode>> j1_kids;
  j1_kids.push_back(make_scan("o"));
  j1_kids.push_back(make_scan("c"));
  auto j1 = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(ColumnValueExp("o.cust_id"),
                                           BinaryOperation::kEquals,
                                           ColumnValueExp("c.id"))},
      std::move(j1_kids), {"o", "c"});
  std::vector<std::unique_ptr<normalize::LogicalNode>> j2_kids;
  j2_kids.push_back(std::move(j1));
  j2_kids.push_back(make_scan("i"));
  auto j2 = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(ColumnValueExp("o.id"),
                                           BinaryOperation::kEquals,
                                           ColumnValueExp("i.order_id"))},
      std::move(j2_kids), {"o", "c", "i"});
  auto j_proj = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression("region", ColumnValueExp("c.region")),
                          NamedExpression("qty", ColumnValueExp("i.qty"))}},
      std::move(j2));
  auto j_sort = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSort,
          .target_list = {NamedExpression("", ColumnValueExp("qty"))},
          .sort_ascending = {true},
          .sort_nulls_first = {std::nullopt}},
      std::move(j_proj));

  LogicalQuery lq3;
  lq3.tree.root = std::move(j_sort);
  lq3.base_tables = {{"o", "lq_orders"}, {"c", "lq_cust"}, {"i", "lq_items"}};
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res3,
                        Optimizer::OptimizeLogical(std::move(lq3), ctx));

  EXPECT_EQ(res3.physical_tables_touched,
            (std::vector<std::string>{"lq_cust", "lq_items", "lq_orders"}));
  EXPECT_NE(res3.explain_info.applied_rules.find("join_enumeration"),
            std::string::npos)
      << res3.explain_info.applied_rules;
  const auto rows3 = drain_plan(res3.plan, ctx);
  ASSERT_EQ(rows3.size(), 2U);
  EXPECT_EQ(rows3[0], Row({Value("east"), Value(int64_t{2})}));
  EXPECT_EQ(rows3[1], Row({Value("west"), Value(int64_t{5})}));

  // B1 regression: on an 11-table inner join chain over distinct tables
  // (k > 10 so DP-Hyp uses its callback to choose the emitted join tree rather
  // than emitting all cuts), each edge `t_k.k = t_{k+1}.k` must be scoped to
  // its exact 2-rel pair `{t_k, t_{k+1}}` (not the 11-rel root) so
  // CeFeedbackCache steers DP-Hyp, and post-aggregation HAVING (`t0.k >= 0`) /
  // kOuterJoin must not leak into inner-join feedback keys.
  {
    constexpr size_t kChainN = 11;
    std::vector<std::string> aliases;
    std::vector<std::string> phys_names;
    std::vector<std::pair<std::string, std::string>> base_tbls;
    aliases.reserve(kChainN);
    phys_names.reserve(kChainN);
    base_tbls.reserve(kChainN);
    {
      TransactionContext setup = rs_->BeginContext();
      for (size_t idx = 0; idx < kChainN; ++idx) {
        std::string al = "t" + std::to_string(idx);
        std::string pn = "lq_c" + std::to_string(idx);
        const Schema sc(
            pn,
            {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
             Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
        ASSERT_SUCCESS(
            tbl.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
                .GetStatus());
        ASSERT_SUCCESS(
            tbl.Insert(setup.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
                .GetStatus());
        base_tbls.emplace_back(al, pn);
        aliases.push_back(std::move(al));
        phys_names.push_back(std::move(pn));
      }
      ASSERT_SUCCESS(setup.PreCommit());
    }
    {
      TransactionContext st_ctx = rs_->BeginContext();
      for (const std::string& pn : phys_names) {
        ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, pn));
      }
      ASSERT_SUCCESS(st_ctx.PreCommit());
    }
    TransactionContext cctx = rs_->BeginContext();
    std::vector<feedback::RelationInstance> insts;
    insts.reserve(kChainN);
    for (size_t idx = 0; idx < kChainN; ++idx) {
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_ch,
                            cctx.GetTable(phys_names[idx]));
      insts.push_back(feedback::RelationInstance{
          .alias = aliases[idx],
          .physical_table = phys_names[idx],
          .layout_generation = t_ch->LayoutGeneration()});
    }
    std::vector<Expression> edge_preds;
    edge_preds.reserve(kChainN - 1);
    for (size_t idx = 0; idx + 1 < kChainN; ++idx) {
      edge_preds.push_back(BinaryExpressionExp(
          ColumnValueExp(aliases[idx] + ".k"), BinaryOperation::kEquals,
          ColumnValueExp(aliases[idx + 1] + ".k")));
    }

    // Build right-to-left (`(((t10 JOIN t9) JOIN t8) ... JOIN t0)`) so input
    // expression #0 never contains the 2-way `(t0 JOIN t1)` join; only DP-Hyp
    // matching `fb_favor_01` can introduce `(t0 JOIN t1)`.
    auto build_chain = [&]() {
      auto cur = make_scan(aliases[kChainN - 1]);
      std::vector<std::string> rels{aliases[kChainN - 1]};
      for (size_t step = 1; step < kChainN; ++step) {
        const size_t idx = kChainN - 1 - step;
        rels.push_back(aliases[idx]);
        std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
        kids.push_back(std::move(cur));
        kids.push_back(make_scan(aliases[idx]));
        cascades::LogicalExpression je{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = edge_preds[idx]};
        cur = normalize::MakeLogicalNode(std::move(je), std::move(kids), rels);
      }
      return cur;
    };

    auto has_exact_two_way_t0_t1 = [](const Plan& root) {
      std::vector<const PlanBase*> st{root.get()};
      while (!st.empty()) {
        const PlanBase* cur = st.back();
        st.pop_back();
        if (cur == nullptr) {
          continue;
        }
        const PlanKind k = cur->NodeKind();
        if (k == PlanKind::kProduct || k == PlanKind::kMergeJoin ||
            k == PlanKind::kBandJoin ||
            k == PlanKind::kLateMaterializationJoin) {
          const Schema& sc = cur->GetSchema();
          if (sc.ColumnCount() == 4U && sc.Offset(ColumnName("t0", "k")) >= 0 &&
              sc.Offset(ColumnName("t1", "k")) >= 0) {
            return true;
          }
        }
        for (const PlanBase* kid : cur->PlanChildren()) {
          st.push_back(kid);
        }
      }
      return false;
    };

    feedback::CeFeedbackCache fb_favor_01;
    feedback::CeFeedbackCache fb_penalize_01;
    for (size_t idx = 0; idx + 1 < kChainN; ++idx) {
      const std::array<feedback::RelationInstance, 2> pair_insts{
          insts[idx], insts[idx + 1]};
      const std::array<Expression, 1> pair_preds{edge_preds[idx]};
      const auto key = feedback::BuildCanonicalFeedbackKey(
          static_cast<uint8_t>(cascades::LogicalOperator::kJoin), pair_insts,
          pair_preds);
      ASSERT_TRUE(key.has_value());
      fb_favor_01.Record(*key, 4.0, idx == 0 ? 1.0 : 1000000.0);
      fb_penalize_01.Record(*key, 4.0, idx == 0 ? 1000000.0 : 1.0);
    }

    OptimizerOptions favor_opts = OptimizerOptions::Default();
    favor_opts.ce_feedback = &fb_favor_01;
    LogicalQuery lq_favor;
    lq_favor.tree.root = build_chain();
    lq_favor.base_tables = base_tbls;
    ASSIGN_OR_ASSERT_FAIL(
        LogicalOptimizeResult, favor_res,
        Optimizer::OptimizeLogical(std::move(lq_favor), cctx, favor_opts));
    EXPECT_TRUE(has_exact_two_way_t0_t1(favor_res.plan)) << *favor_res.plan;

    OptimizerOptions penalize_opts = OptimizerOptions::Default();
    penalize_opts.ce_feedback = &fb_penalize_01;
    LogicalQuery lq_penalize;
    lq_penalize.tree.root = build_chain();
    lq_penalize.base_tables = base_tbls;
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, penalize_res,
                          Optimizer::OptimizeLogical(std::move(lq_penalize),
                                                     cctx, penalize_opts));
    EXPECT_FALSE(has_exact_two_way_t0_t1(penalize_res.plan))
        << *penalize_res.plan;

    // Keep HAVING (`t0.k >= 0`) above kAggregation by disabling filter
    // pushdown; it must not leak into `{t0, t1}`'s feedback key (which still
    // matches `fb_favor_01` and forces `(t0, t1)` as the inner 2-way join).
    auto agg_h = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "sv", AggregateExpressionExp(AggregationType::kSum,
                                             ColumnValueExp("t10.v"), false))},
            .grouping_sets = {ColumnValueExp("t0.k")}},
        build_chain());
    auto sel_h = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("t0.k"), BinaryOperation::kGreaterThanEquals,
                ConstantValueExp(Value(int64_t{0})))},
        std::move(agg_h));
    OptimizerOptions hav_opts = favor_opts;
    hav_opts.disabled_rbo_passes = {"push_filter_through_ops",
                                    "push_filter_to_scan"};
    LogicalQuery hav_lq;
    hav_lq.tree.root = std::move(sel_h);
    hav_lq.base_tables = base_tbls;
    ASSIGN_OR_ASSERT_FAIL(
        LogicalOptimizeResult, hav_res,
        Optimizer::OptimizeLogical(std::move(hav_lq), cctx, hav_opts));
    EXPECT_TRUE(has_exact_two_way_t0_t1(hav_res.plan)) << *hav_res.plan;
    EXPECT_EQ(drain_plan(hav_res.plan, cctx).size(), 2U);

    // Outer join boundary skips the global inner-join CE callback and
    // preserves all 4 left-outer rows on `(o JOIN c) LEFT OUTER JOIN i`.
    std::vector<std::unique_ptr<normalize::LogicalNode>> ok1;
    ok1.push_back(make_scan("o"));
    ok1.push_back(make_scan("c"));
    auto oj_in = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("o.cust_id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c.id"))},
        std::move(ok1), {"o", "c"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> ok2;
    ok2.push_back(std::move(oj_in));
    ok2.push_back(make_scan("i"));
    auto oj = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kOuterJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("o.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("i.order_id")),
            .join_type = 0},
        std::move(ok2), {"o", "c", "i"});
    LogicalQuery oj_lq;
    oj_lq.tree.root = std::move(oj);
    oj_lq.base_tables = {
        {"o", "lq_orders"}, {"c", "lq_cust"}, {"i", "lq_items"}};
    ASSIGN_OR_ASSERT_FAIL(
        LogicalOptimizeResult, oj_res,
        Optimizer::OptimizeLogical(std::move(oj_lq), cctx, favor_opts));
    EXPECT_EQ(drain_plan(oj_res.plan, cctx).size(), 4U);
    ASSERT_SUCCESS(cctx.PreCommit());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, MinMaxIndexInImplAggregationPositiveAndGuards) {
  auto drain_plan = [](const Plan& plan, TransactionContext& ctx) {
    Executor ex = plan->EmitExecutor(ctx);
    std::vector<Row> out;
    Row row;
    while (ex->Next(&row, nullptr)) {
      out.push_back(row);
    }
    return out;
  };
  auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = alias},
        {}, {alias});
  };

  {
    TransactionContext setup = rs_->BeginContext();
    Column u_col("u_v", ValueType::kInt64, Constraint(Constraint::kNotNull));
    u_col.SetUnsigned(true);
    const Schema sc(
        "mm_tbl",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("signed_v", ValueType::kInt64,
                Constraint(Constraint::kNotNull)),
         Column("nullable_v", ValueType::kInt64), std::move(u_col),
         Column("pad", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    ASSERT_SUCCESS(
        tbl.Insert(
               setup.txn_,
               Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{5}),
                    Value(int64_t{100}).WithUnsigned(), Value(int64_t{101})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_, Row({Value(int64_t{2}), Value(int64_t{40}),
                                    Value(), Value(int64_t{200}).WithUnsigned(),
                                    Value(int64_t{102})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(
               setup.txn_,
               Row({Value(int64_t{3}), Value(int64_t{25}), Value(int64_t{9}),
                    Value(int64_t{300}).WithUnsigned(), Value(int64_t{103})}))
            .GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        setup, "mm_tbl",
        IndexSchema("idx_mm_signed", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        setup, "mm_tbl",
        IndexSchema("idx_mm_nullable", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        setup, "mm_tbl",
        IndexSchema("idx_mm_u", {3}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "mm_tbl"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();

  // Positive: aliased kProjection -> kAggregation(MAX(oa.signed_v)) ->
  // kScan(oa) survives Pass 8 proj_below_agg: and picks MinMaxIndexPlan inside
  // Cascades.
  {
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "m",
                AggregateExpressionExp(AggregationType::kMax,
                                       ColumnValueExp("oa.signed_v"), false))}},
        make_scan("oa"));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("m", ColumnValueExp("m"))}},
        std::move(agg));
    LogicalQuery lq;
    lq.tree.root = std::move(proj);
    lq.base_tables = {{"oa", "mm_tbl"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("MinMaxIndex"), std::string::npos) << dump.str();
    const auto rows = drain_plan(res.plan, ctx);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{40}));
  }

  // Negative 1: filtered scan must NOT pick MinMaxIndexPlan.
  {
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("oa.pad"), BinaryOperation::kLessThan,
                ConstantValueExp(Value(int64_t{102})))},
        make_scan("oa"));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "m",
                AggregateExpressionExp(AggregationType::kMax,
                                       ColumnValueExp("oa.signed_v"), false))}},
        std::move(sel));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"oa", "mm_tbl"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    EXPECT_EQ(dump.str().find("MinMaxIndex"), std::string::npos) << dump.str();
    const auto rows = drain_plan(res.plan, ctx);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{10}));
  }

  // Negative 2: nullable and unsigned indexed columns refuse MinMaxIndexPlan.
  for (const auto& [col_expr, expected] :
       std::vector<std::pair<std::string, Value>>{
           {"oa.nullable_v", Value(int64_t{9})},
           {"oa.u_v", Value(int64_t{300}).WithUnsigned()}}) {
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "m", AggregateExpressionExp(AggregationType::kMax,
                                            ColumnValueExp(col_expr), false))}},
        make_scan("oa"));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"oa", "mm_tbl"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    EXPECT_EQ(dump.str().find("MinMaxIndex"), std::string::npos)
        << col_expr << ":\n"
        << dump.str();
    const auto rows = drain_plan(res.plan, ctx);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], expected) << col_expr;
  }

  // Negative 3: renaming projection beneath kAggregation (pad AS id) must NOT
  // misbind MinMaxIndexPlan onto the indexed `id` column.
  {
    auto rename_proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("oa.pad"))}},
        make_scan("oa"));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "m", AggregateExpressionExp(AggregationType::kMax,
                                            ColumnValueExp("id"), false))}},
        std::move(rename_proj));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"oa", "mm_tbl"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    EXPECT_EQ(dump.str().find("MinMaxIndex"), std::string::npos) << dump.str();
    const auto rows = drain_plan(res.plan, ctx);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{103}));
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, OptimizeLogicalRegistryAuxValuesSampleAndGuards) {
  auto drain_plan = [](const Plan& plan, TransactionContext& ctx) {
    Executor ex = plan->EmitExecutor(ctx);
    std::vector<Row> out;
    Row row;
    while (ex->Next(&row, nullptr)) {
      out.push_back(row);
    }
    return out;
  };
  auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = alias},
        {}, {alias});
  };

  ExecSqlRows(*rs_,
              "CREATE TABLE lq_self (id INT PRIMARY KEY, v INT NOT NULL);");
  ExecSqlRows(*rs_, "INSERT INTO lq_self VALUES (1, 10), (2, 10), (3, 20);");
  ExecSqlRows(*rs_, "ANALYZE TABLE lq_self;");

  TransactionContext ctx = rs_->BeginContext();

  // 1. Mixed-case self-join deduplicates physical_tables_touched to one
  //    canonical catalog table name.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("s1"));
    kids.push_back(make_scan("s2"));
    auto j = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("s1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("s2.id"))},
        std::move(kids), {"s1", "s2"});
    auto p = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("s1.id"))}},
        std::move(j));
    LogicalQuery lq;
    lq.tree.root = std::move(p);
    lq.base_tables = {{"s1", "LQ_SELF"}, {"s2", "lq_self"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    EXPECT_EQ(res.physical_tables_touched,
              (std::vector<std::string>{"lq_self"}));
    EXPECT_EQ(drain_plan(res.plan, ctx).size(), 3U);
  }

  // 2. Caller ColumnRegistry reconstructs omitted kValues output_schema via
  //    ColumnMeta::ToColumn (preserving INT32 domain fidelity) for
  //    kTopN -> kUnionAll(kValues, kValues).
  {
    Column id_col("id", ValueType::kInt64, Constraint(Constraint::kNotNull));
    id_col.SetIntegerBits(32);
    Column lbl_col("lbl", ValueType::kVarChar);
    auto v1 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kValues,
            .values = {Row({Value(int64_t{1}), Value("a")}),
                       Row({Value(int64_t{5}), Value("e")})}},
        {}, {"v1"});
    auto v2 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kValues,
            .values = {Row({Value(int64_t{3}), Value("c")}),
                       Row({Value(int64_t{7}), Value("g")})}},
        {}, {"v2"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> ukids;
    ukids.push_back(std::move(v1));
    ukids.push_back(std::move(v2));
    auto un = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kUnionAll},
        std::move(ukids), {"v1", "v2"});
    auto topn = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kTopN,
            .target_list = {NamedExpression("", ColumnValueExp("id"))},
            .sort_ascending = {false},
            .sort_nulls_first = {std::nullopt},
            .limit_count = size_t{2}},
        std::move(un));

    LogicalQuery lq;
    const auto occ1 = lq.columns.RegisterTable("v1", "v1");
    (void)lq.columns.RegisterColumn(occ1, "id", "v1",
                                    plan_ir::ColumnMeta::FromColumn(id_col));
    (void)lq.columns.RegisterColumn(occ1, "lbl", "v1",
                                    plan_ir::ColumnMeta::FromColumn(lbl_col));
    const auto occ2 = lq.columns.RegisterTable("v2", "v2");
    (void)lq.columns.RegisterColumn(occ2, "id", "v2",
                                    plan_ir::ColumnMeta::FromColumn(id_col));
    (void)lq.columns.RegisterColumn(occ2, "lbl", "v2",
                                    plan_ir::ColumnMeta::FromColumn(lbl_col));
    lq.tree.root = std::move(topn);
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    size_t values_leaves_checked = 0;
    std::vector<const PlanBase*> vst{res.plan.get()};
    while (!vst.empty()) {
      const PlanBase* cur = vst.back();
      vst.pop_back();
      if (cur == nullptr) {
        continue;
      }
      if (cur->NodeKind() == PlanKind::kValues) {
        ASSERT_EQ(cur->GetSchema().ColumnCount(), 2U);
        EXPECT_EQ(cur->GetSchema().GetColumn(0).IntegerBits(), 32U);
        ++values_leaves_checked;
      }
      for (const PlanBase* kid : cur->PlanChildren()) {
        vst.push_back(kid);
      }
    }
    EXPECT_EQ(values_leaves_checked, 2U);
    const auto rows = drain_plan(res.plan, ctx);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{7}), Value("g")}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{5}), Value("e")}));
  }

  // 3. kSample preserves sample_barrier (selection stays above kSample).
  {
    auto samp = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kSample},
        make_scan("s"));
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("s.id"), BinaryOperation::kGreaterThan,
                ConstantValueExp(Value(int64_t{1})))},
        std::move(samp));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("s.id"))}},
        std::move(sel));
    LogicalQuery lq;
    lq.tree.root = std::move(proj);
    lq.base_tables = {{"s", "lq_self"}};
    TableSampleSpec sample_spec;
    sample_spec.method = TableSampleMethod::kBernoulli;
    sample_spec.unit = TableSampleUnit::kPercent;
    sample_spec.size = ConstantValueExp(Value(100.0));
    sample_spec.repeatable_seed = ConstantValueExp(Value(int64_t{42}));
    lq.samples.emplace("s", std::move(sample_spec));
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const std::string dump_str = dump.str();
    const size_t sel_pos = dump_str.find("Select:");
    const size_t samp_pos = dump_str.find("Sample:");
    EXPECT_NE(sel_pos, std::string::npos) << dump_str;
    EXPECT_NE(samp_pos, std::string::npos) << dump_str;
    EXPECT_LT(sel_pos, samp_pos) << dump_str;
    EXPECT_EQ(drain_plan(res.plan, ctx).size(), 2U);
  }

  // 4. kDistinct below kProjection on a non-unique table must not lose scan
  //    columns to scan-projection narrowing ((1,10),(2,10),(2,10) -> 2 rows).
  {
    ExecSqlRows(*rs_, "CREATE TABLE lq_dup (k INT NOT NULL, v INT NOT NULL);");
    ExecSqlRows(*rs_, "INSERT INTO lq_dup VALUES (1, 10), (2, 10), (2, 10);");
    ExecSqlRows(*rs_, "ANALYZE TABLE lq_dup;");
    TransactionContext dctx = rs_->BeginContext();
    auto dist = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        make_scan("d"));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("v", ColumnValueExp("d.v"))}},
        std::move(dist));
    LogicalQuery lq;
    lq.tree.root = std::move(proj);
    lq.base_tables = {{"d", "lq_dup"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), dctx));
    const auto rows = drain_plan(res.plan, dctx);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{10})}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{10})}));
    ASSERT_SUCCESS(dctx.PreCommit());
  }

  // 5. Snapshot-proof propagation from kDerivedPlan and error/budget guards.
  {
    const Schema dsc("d", {Column("x", ValueType::kInt64)});
    Plan dplan = std::make_shared<ValuesPlan>(
        dsc, std::vector<Row>{Row({Value(int64_t{7})})});
    dplan->MarkDependsOnSnapshotProof();
    auto dnode = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kDerivedPlan},
        {}, {"d"});
    LogicalQuery lq;
    lq.tree.root = std::move(dnode);
    lq.derived_plans.emplace("d", std::move(dplan));
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    EXPECT_TRUE(res.depends_on_snapshot_proof);
    EXPECT_TRUE(res.plan->DependsOnSnapshotProof());
  }
  {
    LogicalQuery empty_lq;
    EXPECT_EQ(Optimizer::OptimizeLogical(std::move(empty_lq), ctx).GetStatus(),
              Status::kInvalidArgument);

    LogicalQuery dup_lq;
    dup_lq.tree.root = make_scan("s");
    dup_lq.base_tables = {{"s", "lq_self"}, {"s", "lq_self"}};
    EXPECT_EQ(Optimizer::OptimizeLogical(std::move(dup_lq), ctx).GetStatus(),
              Status::kAmbiguousQuery);

    std::vector<std::unique_ptr<normalize::LogicalNode>> k1;
    k1.push_back(make_scan("a"));
    k1.push_back(make_scan("b"));
    auto jab = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b.id"))},
        std::move(k1), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> k2;
    k2.push_back(std::move(jab));
    k2.push_back(make_scan("c"));
    auto jabc = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("b.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c.id"))},
        std::move(k2), {"a", "b", "c"});
    LogicalQuery tight_lq;
    tight_lq.tree.root = std::move(jabc);
    tight_lq.base_tables = {
        {"a", "lq_self"}, {"b", "lq_self"}, {"c", "lq_self"}};
    OptimizerOptions tight_opts = OptimizerOptions::Default();
    tight_opts.search_step_budget = 1;
    ASSIGN_OR_ASSERT_FAIL(
        LogicalOptimizeResult, tight_res,
        Optimizer::OptimizeLogical(std::move(tight_lq), ctx, tight_opts));
    EXPECT_TRUE(tight_res.search_incomplete);
    EXPECT_TRUE(tight_res.plan->SearchIncomplete());
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

namespace {

std::vector<Row> DrainLogicalPlan(const Plan& plan, TransactionContext& ctx,
                                  Status* status_out = nullptr) {
  Executor ex = plan->EmitExecutor(ctx);
  std::vector<Row> out;
  Row row;
  while (ex->Next(&row, nullptr)) {
    out.push_back(row);
    row = Row();
  }
  if (status_out != nullptr) {
    *status_out = ex->GetStatus();
  } else {
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
  }
  return out;
}

std::unique_ptr<normalize::LogicalNode> MakeScanNode(const std::string& alias) {
  return normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation = cascades::LogicalOperator::kScan,
                                  .table = alias},
      {}, {alias});
}

std::unique_ptr<normalize::LogicalNode> MakeCteConsNode(
    plan_ir::CteId id, const std::string& cte_name, const std::string& alias) {
  return normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteConsumer,
          .table = alias,
          .cte_name = cte_name,
          .cte_id = id},
      {}, {alias});
}

std::unique_ptr<normalize::LogicalNode> MakeCteAnchorNode(
    plan_ir::CteId id, const std::string& cte_name,
    std::unique_ptr<normalize::LogicalNode> prod_body,
    std::unique_ptr<normalize::LogicalNode> scope) {
  auto prod = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteProducer,
          .cte_name = cte_name,
          .cte_id = id},
      std::move(prod_body));
  std::vector<std::string> rels = scope->relations;
  std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
  kids.push_back(std::move(prod));
  kids.push_back(std::move(scope));
  return normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteAnchor,
          .cte_name = cte_name,
          .cte_id = id},
      std::move(kids), std::move(rels));
}

struct SharedCtePlanStats {
  size_t shared_renames{0};
  size_t inline_renames{0};
  std::unordered_set<const PlanBase*> distinct_shared_producers{};
  size_t materialize_stages{0};
  size_t shared_state_count{0};
};

SharedCtePlanStats InspectSharedCtes(const Plan& plan,
                                     TransactionContext& ctx) {
  SharedCtePlanStats out;
  std::vector<const PlanBase*> st{plan.get()};
  std::unordered_set<const PlanBase*> visited;
  while (!st.empty()) {
    const PlanBase* cur = st.back();
    st.pop_back();
    if (cur == nullptr) {
      continue;
    }
    if (cur->NodeKind() == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(cur);
      if (rn->IsSharedCte()) {
        ++out.shared_renames;
        out.distinct_shared_producers.insert(rn->GetSource().get());
      } else if (rn->PhysicalName().empty()) {
        ++out.inline_renames;
      }
    }
    if (!visited.insert(cur).second) {
      continue;
    }
    for (const PlanBase* kid : cur->PlanChildren()) {
      st.push_back(kid);
    }
  }
  auto lowered = PipelineLowering::Lower(plan, ctx);
  EXPECT_TRUE(lowered.HasValue());
  if (lowered.HasValue()) {
    out.shared_state_count = lowered.Value().shared_cte_states.size();
    for (const auto& stage : lowered.Value().stages) {
      if (stage.name == "SharedCteMaterialize") {
        ++out.materialize_stages;
      }
    }
  }
  return out;
}

}  // namespace

TEST_F(OptimizerTest, OrcaCteStage1bRboDeadOneRefDisjAndColPrune) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema sc(
        "cte_rbo_t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("pad", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    for (int64_t i = 0; i < 60; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i % 6), Value(i * 10),
                                      Value(i == 0 ? int64_t{0} : i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cte_rbo_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();

  {
    auto dead_prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("p.k"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{1})))},
        MakeScanNode("p"));
    auto main_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("m.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{7})))},
        MakeScanNode("m"));
    auto main_proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("m.id"))}},
        std::move(main_sel));
    LogicalQuery lq;
    const plan_ir::CteId cid = lq.ctes.Register(plan_ir::CteMeta{.name = "u"});
    lq.tree.root =
        MakeCteAnchorNode(cid, "u", std::move(dead_prod), std::move(main_proj));
    lq.base_tables = {{"p", "cte_rbo_t"}, {"m", "cte_rbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_state_count, 0U);
    EXPECT_EQ(stats.materialize_stages, 0U);
    EXPECT_EQ(dump.str().find("p.k"), std::string::npos) << dump.str();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{7}));
  }

  {
    auto make_throwing_prod = [] {
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kSelection,
              .predicate = BinaryExpressionExp(
                  BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BinaryOperation::kDivide,
                                      ColumnValueExp("p.pad")),
                  BinaryOperation::kEquals,
                  ConstantValueExp(Value(int64_t{1})))},
          MakeScanNode("p"));
    };

    auto dead_main = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("m.id"))}},
        normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSelection,
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("m.id"), BinaryOperation::kEquals,
                    ConstantValueExp(Value(int64_t{7})))},
            MakeScanNode("m")));
    LogicalQuery dead_lq;
    const plan_ir::CteId dead_cid = dead_lq.ctes.Register(plan_ir::CteMeta{
        .name = "dead_throw", .may_throw_must_preserve = true});
    dead_lq.tree.root = MakeCteAnchorNode(
        dead_cid, "dead_throw", make_throwing_prod(), std::move(dead_main));
    dead_lq.base_tables = {{"p", "cte_rbo_t"}, {"m", "cte_rbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, dead_res,
                          Optimizer::OptimizeLogical(std::move(dead_lq), ctx));
    const auto dead_stats = InspectSharedCtes(dead_res.plan, ctx);
    const auto dead_rows = DrainLogicalPlan(dead_res.plan, ctx);

    EXPECT_EQ(dead_stats.shared_state_count, 0U);
    ASSERT_EQ(dead_rows.size(), 1U);
    EXPECT_EQ(dead_rows[0][0], Value(int64_t{7}));

    auto one_ref_scope = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, "keep_throw", "c"));
    LogicalQuery one_lq;
    (void)one_lq.ctes.Register(plan_ir::CteMeta{
        .id = 0, .name = "keep_throw", .may_throw_must_preserve = true});
    one_lq.tree.root = MakeCteAnchorNode(0, "keep_throw", make_throwing_prod(),
                                         std::move(one_ref_scope));
    one_lq.base_tables = {{"p", "cte_rbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, one_res,
                          Optimizer::OptimizeLogical(std::move(one_lq), ctx));
    const auto one_stats = InspectSharedCtes(one_res.plan, ctx);
    Status one_status = Status::kSuccess;
    (void)DrainLogicalPlan(one_res.plan, ctx, &one_status);

    EXPECT_EQ(one_stats.shared_renames, 1U);
    EXPECT_EQ(one_stats.inline_renames, 0U);
    EXPECT_EQ(one_stats.shared_state_count, 1U);
    EXPECT_NE(one_status, Status::kSuccess);

    std::vector<std::unique_ptr<normalize::LogicalNode>> two_kids;
    two_kids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, "keep_throw2", "c1")));
    two_kids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c2.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{6})))},
        MakeCteConsNode(0, "keep_throw2", "c2")));
    auto two_join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kLessThan,
                                             ColumnValueExp("c2.id"))},
        std::move(two_kids), {"c1", "c2"});
    LogicalQuery two_lq;
    (void)two_lq.ctes.Register(plan_ir::CteMeta{
        .id = 0, .name = "keep_throw2", .may_throw_must_preserve = true});
    two_lq.tree.root = MakeCteAnchorNode(0, "keep_throw2", make_throwing_prod(),
                                         std::move(two_join));
    two_lq.base_tables = {{"p", "cte_rbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, two_res,
                          Optimizer::OptimizeLogical(std::move(two_lq), ctx));
    Status two_status = Status::kSuccess;
    (void)DrainLogicalPlan(two_res.plan, ctx, &two_status);

    EXPECT_NE(two_status, Status::kSuccess);
  }

  {
    auto prod_proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("v", ColumnValueExp("p.v"))}},
        MakeScanNode("p"));
    auto cons_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{42})))},
        MakeCteConsNode(0, "one_ref", "c"));
    LogicalQuery lq;
    const plan_ir::CteId cid =
        lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "one_ref"});
    lq.tree.root = MakeCteAnchorNode(cid, "one_ref", std::move(prod_proj),
                                     std::move(cons_sel));
    lq.base_tables = {{"p", "cte_rbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_state_count, 0U);
    EXPECT_EQ(stats.materialize_stages, 0U);
    EXPECT_NE(dump.str().find("IndexScan"), std::string::npos) << dump.str();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{42}), Value(int64_t{420})}));
  }

  {
    auto make_nested_disj_query = [&](bool leave_b2_unfiltered,
                                      bool b1_throwing) {
      auto prod_a = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("t.id")),
                              NamedExpression("k", ColumnValueExp("t.k")),
                              NamedExpression("v", ColumnValueExp("t.v"))}},
          MakeScanNode("t"));
      auto prod_b = MakeCteConsNode(0, "a", "a1");
      auto b1_pred =
          b1_throwing
              ? BinaryExpressionExp(
                    BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                        BinaryOperation::kDivide,
                                        ColumnValueExp("b1.k")),
                    BinaryOperation::kEquals,
                    ConstantValueExp(Value(int64_t{1})))
              : BinaryExpressionExp(ColumnValueExp("b1.k"),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{1})));
      auto b1 = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kSelection,
              .predicate = b1_pred},
          MakeCteConsNode(1, "b", "b1"));
      std::unique_ptr<normalize::LogicalNode> b2 =
          MakeCteConsNode(1, "b", "b2");
      if (!leave_b2_unfiltered) {
        b2 = normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSelection,
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("b2.k"), BinaryOperation::kEquals,
                    ConstantValueExp(Value(int64_t{3})))},
            std::move(b2));
      }
      std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
      jkids.push_back(std::move(b1));
      jkids.push_back(std::move(b2));
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("b1.k"),
                                               BinaryOperation::kLessThan,
                                               ColumnValueExp("b2.k"))},
          std::move(jkids), {"b1", "b2"});
      auto a_extra = MakeCteConsNode(0, "a", "a2");
      std::vector<std::unique_ptr<normalize::LogicalNode>> akids;
      akids.push_back(std::move(join));
      akids.push_back(normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kSelection,
              .predicate = BinaryExpressionExp(
                  ColumnValueExp("a2.k"), BinaryOperation::kEquals,
                  ConstantValueExp(Value(int64_t{1})))},
          std::move(a_extra)));
      auto top_join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("b1.id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("a2.id"))},
          std::move(akids), {"b1", "b2", "a2"});
      auto top_proj = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id1", ColumnValueExp("b1.id")),
                              NamedExpression("id2", ColumnValueExp("b2.id"))}},
          std::move(top_join));

      LogicalQuery lq;
      (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "a"});
      (void)lq.ctes.Register(plan_ir::CteMeta{.id = 1, .name = "b"});
      auto anc_b =
          MakeCteAnchorNode(1, "b", std::move(prod_b), std::move(top_proj));
      lq.tree.root =
          MakeCteAnchorNode(0, "a", std::move(prod_a), std::move(anc_b));
      lq.base_tables = {{"t", "cte_rbo_t"}};
      return lq;
    };

    LogicalQuery pos_lq = make_nested_disj_query(false, false);
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, pos_res,
                          Optimizer::OptimizeLogical(std::move(pos_lq), ctx));
    std::ostringstream pos_dump;
    pos_res.plan->Dump(pos_dump, 0);
    const auto pos_rows = DrainLogicalPlan(pos_res.plan, ctx);

    EXPECT_TRUE(pos_dump.str().find("OR") != std::string::npos ||
                pos_dump.str().find("IN") != std::string::npos)
        << pos_dump.str();
    EXPECT_EQ(pos_rows.size(), 100U);

    LogicalQuery unf_lq = make_nested_disj_query(true, false);
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, unf_res,
                          Optimizer::OptimizeLogical(std::move(unf_lq), ctx));
    const auto unf_rows = DrainLogicalPlan(unf_res.plan, ctx);

    EXPECT_EQ(unf_rows.size(), 400U);

    LogicalQuery thr_lq = make_nested_disj_query(false, true);
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, thr_res,
                          Optimizer::OptimizeLogical(std::move(thr_lq), ctx));
    Status thr_status = Status::kSuccess;
    (void)DrainLogicalPlan(thr_res.plan, ctx, &thr_status);

    EXPECT_NE(thr_status, Status::kSuccess);
  }

  {
    auto make_col_prune_tree = [&](bool unused_throws) {
      std::vector<NamedExpression> ptargets{
          NamedExpression("id", ColumnValueExp("p.id")),
          NamedExpression("k", ColumnValueExp("p.k")),
          NamedExpression(
              "unused", unused_throws ? BinaryExpressionExp(
                                            ConstantValueExp(Value(int64_t{1})),
                                            BinaryOperation::kDivide,
                                            ColumnValueExp("p.pad"))
                                      : ColumnValueExp("p.pad"))};
      auto prod = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = std::move(ptargets)},
          MakeScanNode("p"));
      std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
      jkids.push_back(MakeCteConsNode(0, "cp", "c1"));
      jkids.push_back(MakeCteConsNode(0, "cp", "c2"));
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("c2.id"))},
          std::move(jkids), {"c1", "c2"});
      auto top_proj = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("c1.id")),
                              NamedExpression("k", ColumnValueExp("c2.k"))}},
          std::move(join));
      normalize::LogicalTree tree;
      tree.root =
          MakeCteAnchorNode(0, "cp", std::move(prod), std::move(top_proj));
      return tree;
    };

    cascades::Memo m1;
    (void)m1.MutableCtes().Register(plan_ir::CteMeta{.id = 0, .name = "cp"});
    normalize::LogicalTree safe_tree = make_col_prune_tree(false);
    safe_tree.context_memo = &m1;
    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(safe_tree).GetStatus());
    const auto& safe_prod = *safe_tree.root->kids[0]->kids[0];

    EXPECT_EQ(safe_prod.expr.operation, cascades::LogicalOperator::kProjection);
    EXPECT_EQ(safe_prod.expr.target_list.size(), 2U);

    cascades::Memo m2;
    (void)m2.MutableCtes().Register(plan_ir::CteMeta{.id = 0, .name = "cp"});
    normalize::LogicalTree throw_tree = make_col_prune_tree(true);
    throw_tree.context_memo = &m2;
    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(throw_tree).GetStatus());
    const auto& throw_prod = *throw_tree.root->kids[0]->kids[0];

    EXPECT_EQ(throw_prod.expr.operation,
              cascades::LogicalOperator::kProjection);
    EXPECT_EQ(throw_prod.expr.target_list.size(), 3U);

    {
      auto prod = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                              NamedExpression("k", ColumnValueExp("p.k")),
                              NamedExpression("pad", ColumnValueExp("p.pad"))}},
          MakeScanNode("p"));
      auto dist_sel = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{.operation =
                                          cascades::LogicalOperator::kDistinct},
          normalize::MakeUnaryLogicalNode(
              cascades::LogicalExpression{
                  .operation = cascades::LogicalOperator::kSelection,
                  .predicate = BinaryExpressionExp(
                      ColumnValueExp("c1.k"), BinaryOperation::kGreaterThan,
                      ConstantValueExp(Value(int64_t{0})))},
              MakeCteConsNode(0, "ind", "c1")));
      auto proj_c1 = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("k", ColumnValueExp("c1.k"))}},
          std::move(dist_sel));
      auto proj_c2 = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("k", ColumnValueExp("c2.k"))}},
          MakeCteConsNode(0, "ind", "c2"));
      std::vector<std::unique_ptr<normalize::LogicalNode>> uk;
      uk.push_back(std::move(proj_c1));
      uk.push_back(std::move(proj_c2));
      auto un = normalize::MakeLogicalNode(
          cascades::LogicalExpression{.operation =
                                          cascades::LogicalOperator::kUnionAll},
          std::move(uk), {"c1", "c2"});
      normalize::LogicalTree ind_tree;
      ind_tree.root =
          MakeCteAnchorNode(0, "ind", std::move(prod), std::move(un));
      cascades::Memo mi;
      (void)mi.MutableCtes().Register(plan_ir::CteMeta{.id = 0, .name = "ind"});
      ind_tree.context_memo = &mi;
      ASSERT_SUCCESS(normalize::NormalizeLogicalTree(ind_tree).GetStatus());
      const auto& ind_prod = *ind_tree.root->kids[0]->kids[0];

      EXPECT_EQ(ind_prod.expr.operation,
                cascades::LogicalOperator::kProjection);
      EXPECT_EQ(ind_prod.expr.target_list.size(), 3U);
    }

    {
      auto prod = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                              NamedExpression("s", ColumnValueExp("p.k")),
                              NamedExpression("pad", ColumnValueExp("p.pad"))}},
          MakeScanNode("p"));
      std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
      jk.push_back(MakeCteConsNode(0, "dot", "c1"));
      jk.push_back(MakeCteConsNode(0, "dot", "c2"));
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("c2.id"))},
          std::move(jk), {"c1", "c2"});
      auto top = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("f", ColumnValueExp(ColumnName(
                                                       "c1.s", "field"))),
                              NamedExpression("id", ColumnValueExp("c2.id"))}},
          std::move(join));
      normalize::LogicalTree dot_tree;
      dot_tree.root =
          MakeCteAnchorNode(0, "dot", std::move(prod), std::move(top));
      cascades::Memo md;
      (void)md.MutableCtes().Register(plan_ir::CteMeta{.id = 0, .name = "dot"});
      dot_tree.context_memo = &md;
      ASSERT_SUCCESS(normalize::NormalizeLogicalTree(dot_tree).GetStatus());
      const auto& dot_prod = *dot_tree.root->kids[0]->kids[0];

      EXPECT_EQ(dot_prod.expr.operation,
                cascades::LogicalOperator::kProjection);
      EXPECT_EQ(dot_prod.expr.target_list.size(), 2U);
      EXPECT_EQ(dot_prod.expr.target_list[0].name, "id");
      EXPECT_EQ(dot_prod.expr.target_list[1].name, "s");
    }

    {
      auto prod = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                              NamedExpression("s", ColumnValueExp("p.k")),
                              NamedExpression("s2", ColumnValueExp("p.v")),
                              NamedExpression("s3", ColumnValueExp("p.v")),
                              NamedExpression("pad", ColumnValueExp("p.pad"))}},
          MakeScanNode("p"));
      auto c1 = MakeCteConsNode(0, "udot", "c1");
      c1->scan_filter = BinaryExpressionExp(
          ColumnValueExp(ColumnName("s2", "field")), BinaryOperation::kEquals,
          ConstantValueExp(Value(int64_t{7})));
      std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
      jk.push_back(std::move(c1));
      jk.push_back(MakeCteConsNode(0, "udot", "c2"));
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("c2.id"))},
          std::move(jk), {"c1", "c2"});
      auto top = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("f", ColumnValueExp(ColumnName(
                                                       "s", "field"))),
                              NamedExpression("f3", ColumnValueExp(ColumnName(
                                                        "s3.a", "field"))),
                              NamedExpression("id", ColumnValueExp("c2.id"))}},
          std::move(join));
      normalize::LogicalTree udot_tree;
      udot_tree.root =
          MakeCteAnchorNode(0, "udot", std::move(prod), std::move(top));
      cascades::Memo mu;
      (void)mu.MutableCtes().Register(
          plan_ir::CteMeta{.id = 0, .name = "udot"});
      udot_tree.context_memo = &mu;

      const Status udot_st =
          normalize::NormalizeLogicalTree(udot_tree).GetStatus();

      ASSERT_SUCCESS(udot_st);
      const auto& udot_prod = *udot_tree.root->kids[0]->kids[0];
      EXPECT_EQ(udot_prod.expr.operation,
                cascades::LogicalOperator::kProjection);
      ASSERT_EQ(udot_prod.expr.target_list.size(), 4U);
      EXPECT_EQ(udot_prod.expr.target_list[0].name, "id");
      EXPECT_EQ(udot_prod.expr.target_list[1].name, "s");
      EXPECT_EQ(udot_prod.expr.target_list[2].name, "s2");
      EXPECT_EQ(udot_prod.expr.target_list[3].name, "s3");
    }

    {
      auto prod_a = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                              NamedExpression("k", ColumnValueExp("p.k")),
                              NamedExpression("pad", ColumnValueExp("p.pad"))}},
          MakeScanNode("p"));
      auto prod_b = MakeCteConsNode(0, "ia", "a1");
      std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
      jk.push_back(MakeCteConsNode(1, "ib", "b1"));
      jk.push_back(MakeCteConsNode(0, "ia", "a2"));
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin,
              .predicate = BinaryExpressionExp(ColumnValueExp("b1.id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("a2.id"))},
          std::move(jk), {"b1", "a2"});
      auto top = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("id", ColumnValueExp("b1.id"))}},
          std::move(join));
      normalize::LogicalTree inner_tree;
      auto anc_b =
          MakeCteAnchorNode(1, "ib", std::move(prod_b), std::move(top));
      inner_tree.root =
          MakeCteAnchorNode(0, "ia", std::move(prod_a), std::move(anc_b));
      cascades::Memo mia;
      (void)mia.MutableCtes().Register(plan_ir::CteMeta{.id = 0, .name = "ia"});
      (void)mia.MutableCtes().Register(
          plan_ir::CteMeta{.id = 1, .name = "ib", .is_volatile = true});
      inner_tree.context_memo = &mia;
      ASSERT_SUCCESS(normalize::NormalizeLogicalTree(inner_tree).GetStatus());
      const auto& ia_prod = *inner_tree.root->kids[0]->kids[0];

      EXPECT_EQ(ia_prod.expr.operation, cascades::LogicalOperator::kProjection);
      EXPECT_EQ(ia_prod.expr.target_list.size(), 3U);
    }

    {
      LogicalQuery prune_lq;
      (void)prune_lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "pr"});
      prune_lq.tree.root = std::move(make_col_prune_tree(false).root);
      prune_lq.base_tables = {{"p", "cte_rbo_t"}};

      ASSIGN_OR_ASSERT_FAIL(
          LogicalOptimizeResult, prune_res,
          Optimizer::OptimizeLogical(std::move(prune_lq), ctx));
      std::ostringstream dump;
      prune_res.plan->Dump(dump, 0);
      const auto rows = DrainLogicalPlan(prune_res.plan, ctx);

      EXPECT_EQ(dump.str().find("p.pad"), std::string::npos) << dump.str();
      EXPECT_EQ(rows.size(), 60U);
    }
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, OrcaCteCostBasedPartialInlineSpoolAndSoundness) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema sc(
        "cte_cbo_t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("pad", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    const std::string wide_pad(64, 'x');
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i % 20), Value(i * 3),
                                      Value(wide_pad.c_str())}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cte_cbo_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("k", ColumnValueExp("p.k")),
                            NamedExpression("v", ColumnValueExp("p.v"))}},
        normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSelection,
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("p.k"), BinaryOperation::kLessThanEquals,
                    ConstantValueExp(Value(int64_t{2})))},
            MakeScanNode("p")));
    auto c1_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{42})))},
        MakeCteConsNode(0, "c", "c1"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> j23_kids;
    j23_kids.push_back(MakeCteConsNode(0, "c", "c2"));
    j23_kids.push_back(MakeCteConsNode(0, "c", "c3"));
    auto j23 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c2.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c3.id"))},
        std::move(j23_kids), {"c2", "c3"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> j123_kids;
    j123_kids.push_back(std::move(c1_sel));
    j123_kids.push_back(std::move(j23));
    auto j123 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.k"))},
        std::move(j123_kids), {"c1", "c2", "c3"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> j1234_kids;
    j1234_kids.push_back(std::move(j123));
    j1234_kids.push_back(MakeCteConsNode(0, "c", "c4"));
    auto j1234 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c3.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c4.id"))},
        std::move(j1234_kids), {"c1", "c2", "c3", "c4"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id1", ColumnValueExp("c1.id")),
                            NamedExpression("id2", ColumnValueExp("c4.id"))}},
        std::move(j1234));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "c"});
    lq.tree.root = MakeCteAnchorNode(0, "c", std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_NE(dump.str().find("IndexScan"), std::string::npos) << dump.str();
    EXPECT_EQ(stats.inline_renames, 1U) << dump.str();
    EXPECT_EQ(stats.shared_renames, 3U) << dump.str();
    EXPECT_EQ(stats.distinct_shared_producers.size(), 1U) << dump.str();
    EXPECT_EQ(stats.shared_state_count, 1U) << dump.str();
    EXPECT_EQ(stats.materialize_stages, 1U) << dump.str();
    EXPECT_EQ(rows.size(), 20U);
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("k", ColumnValueExp("p.k")),
                            NamedExpression("pad", ColumnValueExp("p.pad"))}},
        MakeScanNode("p"));
    auto c1_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{42})))},
        MakeCteConsNode(0, "one_surv", "c1"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(c1_sel));
    jkids.push_back(MakeCteConsNode(0, "one_surv", "c2"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.k"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id1", ColumnValueExp("c1.id")),
                            NamedExpression("id2", ColumnValueExp("c2.id"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "one_surv"});
    lq.tree.root =
        MakeCteAnchorNode(0, "one_surv", std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_renames, 0U);
    EXPECT_EQ(stats.shared_state_count, 0U);
    EXPECT_EQ(stats.materialize_stages, 0U);
    EXPECT_EQ(rows.size(), 20U);
  }

  {
    auto prod_agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression("k", ColumnValueExp("p.k")),
                            NamedExpression("sv",
                                            AggregateExpressionExp(
                                                AggregationType::kSum,
                                                ColumnValueExp("p.v"), false))},
            .grouping_sets = {ColumnValueExp("p.k")}},
        MakeScanNode("p"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeCteConsNode(0, "agg_cte", "g1"));
    jkids.push_back(MakeCteConsNode(0, "agg_cte", "g2"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("g1.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("g2.k"))},
        std::move(jkids), {"g1", "g2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp("g1.k")),
                            NamedExpression("sv", ColumnValueExp("g2.sv"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "agg_cte"});
    lq.tree.root =
        MakeCteAnchorNode(0, "agg_cte", std::move(prod_agg), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_renames, 2U);
    EXPECT_EQ(stats.distinct_shared_producers.size(), 1U);
    EXPECT_EQ(stats.shared_state_count, 1U);
    EXPECT_EQ(stats.materialize_stages, 1U);
    EXPECT_EQ(rows.size(), 20U);
  }

  for (const plan_ir::CteMeta& barrier : std::vector<plan_ir::CteMeta>{
           plan_ir::CteMeta{.id = 0, .name = "vol", .is_volatile = true},
           plan_ir::CteMeta{.id = 0, .name = "smp", .has_sample = true},
           plan_ir::CteMeta{
               .id = 0, .name = "thr", .may_throw_must_preserve = true}}) {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("r",
                                            barrier.is_volatile
                                                ? FunctionCallExp("RAND", {})
                                                : ColumnValueExp("p.k"))}},
        MakeScanNode("p"));
    auto c1_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, barrier.name, "c1"));
    auto c2_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c2.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, barrier.name, "c2"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(c1_sel));
    jkids.push_back(std::move(c2_sel));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("r1", ColumnValueExp("c1.r")),
                            NamedExpression("r2", ColumnValueExp("c2.r"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(barrier);
    lq.tree.root =
        MakeCteAnchorNode(0, barrier.name, std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_renames, 2U) << barrier.name;
    EXPECT_EQ(stats.inline_renames, 0U) << barrier.name;
    EXPECT_EQ(stats.distinct_shared_producers.size(), 1U) << barrier.name;
    EXPECT_EQ(stats.shared_state_count, 1U) << barrier.name;
    ASSERT_EQ(rows.size(), 1U) << barrier.name;
    EXPECT_EQ(rows[0][0], rows[0][1]) << barrier.name;
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          ctx.GetTable("cte_cbo_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          ctx.GetStats("cte_cbo_t"));
    Plan idx_scan = std::make_shared<IndexScanPlan>(
        *tbl, tbl->GetIndex(0), *st, std::vector<Value>{}, std::vector<Value>{},
        true, nullptr, std::vector<ColumnName>{ColumnName("cte_cbo_t", "id")});
    auto shared_rn = std::make_shared<RelationRenamePlan>(idx_scan, "s", "");
    shared_rn->SetSharedCte(true);
    auto inline_rn = std::make_shared<RelationRenamePlan>(idx_scan, "i", "");
    inline_rn->SetSharedCte(false);

    EXPECT_FALSE(shared_rn->IsOrderedBy({ColumnValueExp("s.id")}, {true}));
    EXPECT_EQ(shared_rn->PinnedOrderSkip({ColumnValueExp("s.id")}), 0U);
    EXPECT_EQ(shared_rn->OrderCollation(), Collation::kNone);
    EXPECT_EQ(shared_rn->OrderCollationAt(0), Collation::kNone);
    EXPECT_FALSE(shared_rn->OrderIsMeasured());
    EXPECT_TRUE(inline_rn->IsOrderedBy({ColumnValueExp("i.id")}, {true}));
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("k", ColumnValueExp("p.k"))}},
        MakeScanNode("p"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeCteConsNode(0, "ord_shared", "c1"));
    jkids.push_back(MakeCteConsNode(0, "ord_shared", "c2"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("c1.id"))}},
        std::move(join));
    auto sort_node = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSort,
            .target_list = {NamedExpression("id", ColumnValueExp("c1.id"))},
            .sort_ascending = {true},
            .sort_nulls_first = {std::nullopt}},
        std::move(proj));
    LogicalQuery lq;
    (void)lq.ctes.Register(
        plan_ir::CteMeta{.id = 0, .name = "ord_shared", .is_volatile = true});
    lq.tree.root = MakeCteAnchorNode(0, "ord_shared", std::move(prod),
                                     std::move(sort_node));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_NE(dump.str().find("Sort"), std::string::npos) << dump.str();
    ASSERT_EQ(rows.size(), 400U);
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i][0], Value(static_cast<int64_t>(i)));
    }
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("k", ColumnValueExp("p.k"))}},
        MakeScanNode("p"));
    auto sort_node = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSort,
            .target_list = {NamedExpression("id", ColumnValueExp("c.id"))},
            .sort_ascending = {true},
            .sort_nulls_first = {std::nullopt}},
        MakeCteConsNode(0, "ord_inl", "c"));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "ord_inl"});
    lq.tree.root =
        MakeCteAnchorNode(0, "ord_inl", std::move(prod), std::move(sort_node));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(dump.str().find("Sort"), std::string::npos) << dump.str();
    EXPECT_TRUE(dump.str().find("IndexScan") != std::string::npos ||
                dump.str().find("clustered order: id ASC") != std::string::npos)
        << dump.str();
    ASSERT_EQ(rows.size(), 400U);
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i][0], Value(static_cast<int64_t>(i)));
    }
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("r", FunctionCallExp("RAND", {}))}},
        MakeScanNode("p"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, "auto_vol", "c1")));
    jkids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c2.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, "auto_vol", "c2")));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("r1", ColumnValueExp("c1.r")),
                            NamedExpression("r2", ColumnValueExp("c2.r"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "auto_vol"});
    lq.tree.root =
        MakeCteAnchorNode(0, "auto_vol", std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.shared_renames, 2U);
    EXPECT_EQ(stats.inline_renames, 0U);
    EXPECT_EQ(stats.shared_state_count, 1U);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], rows[0][1]);
  }

  {
    auto prod_a = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id")),
                            NamedExpression("r", FunctionCallExp("RAND", {}))}},
        MakeScanNode("p"));
    auto prod_b = MakeCteConsNode(0, "tv_a", "a1");
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("b1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(1, "tv_b", "b1")));
    jkids.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("b2.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(1, "tv_b", "b2")));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("b1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b2.id"))},
        std::move(jkids), {"b1", "b2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("r1", ColumnValueExp("b1.r")),
                            NamedExpression("r2", ColumnValueExp("b2.r"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "tv_a"});
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 1, .name = "tv_b"});
    auto anc_b =
        MakeCteAnchorNode(1, "tv_b", std::move(prod_b), std::move(proj));
    lq.tree.root =
        MakeCteAnchorNode(0, "tv_a", std::move(prod_a), std::move(anc_b));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(stats.inline_renames, 0U);
    EXPECT_GE(stats.shared_state_count, 1U);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], rows[0][1]);
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("P.id")),
                            NamedExpression("k", ColumnValueExp("P.k"))}},
        MakeScanNode("p"));
    auto c1_sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c1.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{42})))},
        MakeCteConsNode(0, "ci_case", "c1"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(c1_sel));
    jkids.push_back(MakeCteConsNode(0, "ci_case", "c2"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("c1.id"))}},
        std::move(join));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "ci_case"});
    lq.tree.root =
        MakeCteAnchorNode(0, "ci_case", std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_cbo_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{42}));
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, OrcaCteNestedImplicitCseScaleAndNits) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema sc(
        "cte_misc_t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i % 10), Value(i + 1)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cte_misc_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();

  {
    auto prod_a = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression("k", ColumnValueExp("t.k")),
                            NamedExpression("cnt",
                                            AggregateExpressionExp(
                                                AggregationType::kCount,
                                                ColumnValueExp("t.v"), false))},
            .grouping_sets = {ColumnValueExp("t.k")}},
        MakeScanNode("t"));
    auto prod_b = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("a1.k"), BinaryOperation::kLessThan,
                ConstantValueExp(Value(int64_t{5})))},
        MakeCteConsNode(0, "a", "a1"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> j1_kids;
    j1_kids.push_back(MakeCteConsNode(1, "b", "b1"));
    j1_kids.push_back(MakeCteConsNode(1, "b", "b2"));
    auto j1 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("b1.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b2.k"))},
        std::move(j1_kids), {"b1", "b2"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> j2_kids;
    j2_kids.push_back(std::move(j1));
    j2_kids.push_back(MakeCteConsNode(0, "a", "a2"));
    auto j2 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("b1.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("a2.k"))},
        std::move(j2_kids), {"b1", "b2", "a2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp("b1.k")),
                            NamedExpression("cnt", ColumnValueExp("a2.cnt"))}},
        std::move(j2));
    LogicalQuery lq;
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 0, .name = "a"});
    (void)lq.ctes.Register(plan_ir::CteMeta{.id = 1, .name = "b"});
    auto anc_b = MakeCteAnchorNode(1, "b", std::move(prod_b), std::move(proj));
    lq.tree.root =
        MakeCteAnchorNode(0, "a", std::move(prod_a), std::move(anc_b));
    lq.base_tables = {{"t", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto stats = InspectSharedCtes(res.plan, ctx);
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_GE(stats.shared_state_count, 1U);
    EXPECT_EQ(stats.shared_state_count, stats.materialize_stages);
    EXPECT_EQ(rows.size(), 5U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1], Value(int64_t{30}));
    }
  }

  {
    auto make_dup_agg = [](const std::string& rel, bool volatile_expr) {
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression("k", ColumnValueExp(rel + ".k")),
                              NamedExpression(
                                  "sv", AggregateExpressionExp(
                                            AggregationType::kSum,
                                            volatile_expr
                                                ? FunctionCallExp("RAND", {})
                                                : ColumnValueExp(rel + ".v"),
                                            false))},
              .grouping_sets = {ColumnValueExp(rel + ".k")}},
          MakeScanNode(rel));
    };

    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(make_dup_agg("a", false));
    jkids.push_back(make_dup_agg("b", false));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b.k"))},
        std::move(jkids), {"a", "b"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp("a.k")),
                            NamedExpression("sv", ColumnValueExp("b.sv"))}},
        std::move(join));
    LogicalQuery cse_lq;
    cse_lq.tree.root = std::move(proj);
    cse_lq.base_tables = {{"a", "cte_misc_t"}, {"b", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, cse_res,
                          Optimizer::OptimizeLogical(std::move(cse_lq), ctx));
    const auto cse_stats = InspectSharedCtes(cse_res.plan, ctx);
    const auto cse_rows = DrainLogicalPlan(cse_res.plan, ctx);

    EXPECT_EQ(cse_stats.shared_state_count, 1U);
    EXPECT_EQ(cse_stats.materialize_stages, 1U);
    EXPECT_EQ(cse_rows.size(), 10U);

    std::vector<std::unique_ptr<normalize::LogicalNode>> vkids;
    vkids.push_back(make_dup_agg("a", true));
    vkids.push_back(make_dup_agg("b", true));
    auto vjoin = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b.k"))},
        std::move(vkids), {"a", "b"});
    auto vproj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp("a.k"))}},
        std::move(vjoin));
    LogicalQuery vol_lq;
    vol_lq.tree.root = std::move(vproj);
    vol_lq.base_tables = {{"a", "cte_misc_t"}, {"b", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, vol_res,
                          Optimizer::OptimizeLogical(std::move(vol_lq), ctx));
    const auto vol_stats = InspectSharedCtes(vol_res.plan, ctx);

    EXPECT_EQ(vol_stats.shared_state_count, 0U);
  }

  {
    constexpr plan_ir::CteId kNumCtes = 18;
    LogicalQuery lq;
    lq.base_tables = {{"t0", "cte_misc_t"}};
    std::vector<std::unique_ptr<normalize::LogicalNode>> producers;
    producers.reserve(kNumCtes);
    for (plan_ir::CteId i = 0; i < kNumCtes; ++i) {
      const std::string cname = "c" + std::to_string(i);
      (void)lq.ctes.Register(plan_ir::CteMeta{.id = i, .name = cname});
      if (i == 0) {
        producers.push_back(normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSelection,
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("t0.id"), BinaryOperation::kLessThan,
                    ConstantValueExp(Value(int64_t{3})))},
            MakeScanNode("t0")));
      } else {
        const std::string prev_name = "c" + std::to_string(i - 1);
        const std::string a1 = "u" + std::to_string(i) + "_1";
        const std::string a2 = "u" + std::to_string(i) + "_2";
        std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
        jk.push_back(MakeCteConsNode(i - 1, prev_name, a1));
        jk.push_back(MakeCteConsNode(i - 1, prev_name, a2));
        auto j = normalize::MakeLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kJoin,
                .predicate = BinaryExpressionExp(ColumnValueExp(a1 + ".id"),
                                                 BinaryOperation::kEquals,
                                                 ColumnValueExp(a2 + ".id"))},
            std::move(jk), {a1, a2});
        producers.push_back(normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kProjection,
                .target_list = {NamedExpression("id",
                                                ColumnValueExp(a1 + ".id"))}},
            std::move(j)));
      }
    }
    const std::string last_name = "c" + std::to_string(kNumCtes - 1);
    std::vector<std::unique_ptr<normalize::LogicalNode>> top_jk;
    top_jk.push_back(MakeCteConsNode(kNumCtes - 1, last_name, "f1"));
    top_jk.push_back(MakeCteConsNode(kNumCtes - 1, last_name, "f2"));
    auto top_j = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("f1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("f2.id"))},
        std::move(top_jk), {"f1", "f2"});
    std::unique_ptr<normalize::LogicalNode> scope =
        normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kProjection,
                .target_list = {NamedExpression("id",
                                                ColumnValueExp("f1.id"))}},
            std::move(top_j));
    for (plan_ir::CteId i = kNumCtes; i-- > 0;) {
      scope = MakeCteAnchorNode(i, "c" + std::to_string(i),
                                std::move(producers[i]), std::move(scope));
    }
    lq.tree.root = std::move(scope);

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(rows.size(), 3U);
  }

  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeScanNode("l1"));
    jkids.push_back(MakeScanNode("l2"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("l1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("l2.id"))},
        std::move(jkids), {"l1", "l2"});
    auto lim = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kLimit, .limit_count = 4},
        std::move(join));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("l1.id"))}},
        std::move(lim));
    LogicalQuery lq;
    lq.tree.root = std::move(proj);
    lq.base_tables = {{"l1", "cte_misc_t"}, {"l2", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(rows.size(), 4U);
  }

  {
    Schema aux_sc("vx", {Column("x", ValueType::kInt64)});
    auto vnode = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kValues,
            .values = {Row({Value(int64_t{11})}), Row({Value(int64_t{22})})}},
        {}, {"vx"});
    LogicalQuery aux_lq;
    aux_lq.tree.root = std::move(vnode);
    aux_lq.aux_relations.emplace("vx", std::move(aux_sc));

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, aux_res,
                          Optimizer::OptimizeLogical(std::move(aux_lq), ctx));
    const auto aux_rows = DrainLogicalPlan(aux_res.plan, ctx);

    ASSERT_EQ(aux_rows.size(), 2U);
    EXPECT_EQ(aux_rows[0][0], Value(int64_t{11}));
    EXPECT_EQ(aux_rows[1][0], Value(int64_t{22}));
  }

  {
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("p.id"))}},
        MakeScanNode("p"));
    auto c1 = MakeCteConsNode(0, "pcol", "c1");
    auto c2 = MakeCteConsNode(0, "pcol", "c2");
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(c1));
    jkids.push_back(std::move(c2));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id"))},
        std::move(jkids), {"c1", "c2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("c1.id"))}},
        std::move(join));
    LogicalQuery lq;
    const auto occ = lq.columns.RegisterTable("pcol", "pcol");
    const auto cid_col = lq.columns.RegisterColumn(
        occ, "id", "pcol",
        plan_ir::ColumnMeta::FromColumn(
            Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull))));
    (void)lq.ctes.Register(
        plan_ir::CteMeta{.id = 0, .name = "pcol", .producer_cols = {cid_col}});
    lq.tree.root =
        MakeCteAnchorNode(0, "pcol", std::move(prod), std::move(proj));
    lq.base_tables = {{"p", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(rows.size(), 300U);
  }

  {
    auto make_filtered_agg = [](const std::string& rel) {
      auto agg_e = std::make_shared<AggregateExpression>(
          AggregationType::kCount, ColumnValueExp(rel + ".v"), false);
      agg_e->SetWhereFilter(BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                              BinaryOperation::kDivide,
                              ColumnValueExp(rel + ".id")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))));
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression("k", ColumnValueExp(rel + ".k")),
                              NamedExpression("c", std::move(agg_e))},
              .grouping_sets = {ColumnValueExp(rel + ".k")}},
          MakeScanNode(rel));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> fk;
    fk.push_back(make_filtered_agg("fa"));
    fk.push_back(make_filtered_agg("fb"));
    auto fjoin = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("fa.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("fb.k"))},
        std::move(fk), {"fa", "fb"});
    LogicalQuery flq;
    flq.tree.root = std::move(fjoin);
    flq.base_tables = {{"fa", "cte_misc_t"}, {"fb", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, fres,
                          Optimizer::OptimizeLogical(std::move(flq), ctx));
    const auto fstats = InspectSharedCtes(fres.plan, ctx);

    EXPECT_EQ(fstats.shared_state_count, 0U);
  }

  {
    auto make_arr_agg = [](const std::string& rel, const char* elem_sql_type) {
      auto agg_e = std::make_shared<AggregateExpression>(
          AggregationType::kArrayAgg, ColumnValueExp(rel + ".v"), false);
      agg_e->SetArrayElementSqlType(elem_sql_type);
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression("k", ColumnValueExp(rel + ".k")),
                              NamedExpression("arr", std::move(agg_e))},
              .grouping_sets = {ColumnValueExp(rel + ".k")}},
          MakeScanNode(rel));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> ak;
    ak.push_back(make_arr_agg("aa", "INT64"));
    ak.push_back(make_arr_agg("ab", "INT32"));
    auto ajoin = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("aa.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("ab.k"))},
        std::move(ak), {"aa", "ab"});
    LogicalQuery alq;
    alq.tree.root = std::move(ajoin);
    alq.base_tables = {{"aa", "cte_misc_t"}, {"ab", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, ares,
                          Optimizer::OptimizeLogical(std::move(alq), ctx));
    const auto astats = InspectSharedCtes(ares.plan, ctx);

    EXPECT_EQ(astats.shared_state_count, 0U);
  }

  {
    auto make_sum_agg = [](const std::string& rel) {
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression("k", ColumnValueExp(rel + ".k")),
                              NamedExpression(
                                  "sv",
                                  AggregateExpressionExp(
                                      AggregationType::kSum,
                                      ColumnValueExp(rel + ".v"), false))},
              .grouping_sets = {ColumnValueExp(rel + ".k")}},
          MakeScanNode(rel));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> ck;
    ck.push_back(make_sum_agg("a"));
    ck.push_back(make_sum_agg("b"));
    auto cjoin = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("b.k"))},
        std::move(ck), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> ck2;
    ck2.push_back(std::move(cjoin));
    ck2.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("a$cse0.id"), BinaryOperation::kEquals,
                ConstantValueExp(Value(int64_t{0})))},
        MakeScanNode("a$cse0")));
    auto cjoin2 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("a$cse0.k"))},
        std::move(ck2), {"a", "b", "a$cse0"});
    auto cproj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp("a.k")),
                            NamedExpression("sv", ColumnValueExp("b.sv"))}},
        std::move(cjoin2));
    LogicalQuery clq;
    clq.tree.root = std::move(cproj);
    clq.base_tables = {
        {"a", "cte_misc_t"}, {"b", "cte_misc_t"}, {"a$cse0", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, cres,
                          Optimizer::OptimizeLogical(std::move(clq), ctx));
    const auto cstats = InspectSharedCtes(cres.plan, ctx);
    const auto crows = DrainLogicalPlan(cres.plan, ctx);

    EXPECT_EQ(cstats.shared_state_count, 1U);
    EXPECT_EQ(crows.size(), 1U);
  }

  {
    const Schema agg_out(
        "", {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
             Column("c", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    auto make_agg_id = [&](const std::string& rel) {
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression("id", ColumnValueExp(rel + ".k")),
                              NamedExpression(
                                  "c", AggregateExpressionExp(
                                           AggregationType::kCount,
                                           ColumnValueExp(rel + ".v"), false))},
              .output_schema = agg_out,
              .grouping_sets = {ColumnValueExp(rel + ".k")}},
          MakeScanNode(rel));
    };
    auto make_id_proj = [&](const std::string& rel, const std::string& out) {
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression(out,
                                              ColumnValueExp(rel + ".id"))}},
          make_agg_id(rel));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> dk;
    dk.push_back(normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kDistinct,
            .target_list = {NamedExpression("pa_id", ColumnValueExp("pa_id"))}},
        make_id_proj("pa", "pa_id")));
    dk.push_back(make_id_proj("pb", "pb_id"));
    auto djoin = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("pa_id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("pb_id"))},
        std::move(dk), {"pa", "pb"});
    LogicalQuery dlq;
    dlq.tree.root = std::move(djoin);
    dlq.base_tables = {{"pa", "cte_misc_t"}, {"pb", "cte_misc_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, dres,
                          Optimizer::OptimizeLogical(std::move(dlq), ctx));
    const auto dstats = InspectSharedCtes(dres.plan, ctx);
    const auto drows = DrainLogicalPlan(dres.plan, ctx);

    EXPECT_EQ(dstats.shared_state_count, 1U) << dres.plan;
    EXPECT_EQ(drows.size(), 10U) << dres.plan;
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest,
       OptimizeLogicalNarrowsScansAcrossProjectedCteAndSkipsBareProducer) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema sc(
        "cte_proj_t",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
         Column("e", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(setup, sc));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i + 1), Value(i + 2),
                                      Value(i + 3), Value(i + 4)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cte_proj_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }
  auto max_scan_cols = [](const Plan& root) {
    size_t max_cols = 0;
    auto walk = [&](auto& self, const PlanBase* node) -> void {
      if (node == nullptr) {
        return;
      }
      if (const auto* fs = dynamic_cast<const FullScanPlan*>(node)) {
        max_cols = std::max(max_cols,
                            static_cast<size_t>(fs->GetSchema().ColumnCount()));
      }
      for (const PlanBase* ch : node->PlanChildren()) {
        self(self, ch);
      }
    };
    walk(walk, root.get());
    return max_cols;
  };
  TransactionContext ctx = rs_->BeginContext();

  {
    const Schema prod_sc(
        "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("a", ColumnValueExp("p.a")),
                            NamedExpression("b", ColumnValueExp("p.b"))},
            .output_schema = prod_sc},
        MakeScanNode("p"));
    LogicalQuery lq;
    const plan_ir::CteId cid = lq.ctes.Register(
        plan_ir::CteMeta{.name = "cp", .output_schema = prod_sc});
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeCteConsNode(cid, "cp", "c1"));
    jkids.push_back(MakeScanNode("u"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.a"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("u.a"))},
        std::move(jkids), {"c1", "u"});
    auto top = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("a", ColumnValueExp("c1.a")),
                            NamedExpression("d", ColumnValueExp("u.d"))}},
        std::move(join));
    lq.tree.root =
        MakeCteAnchorNode(cid, "cp", std::move(prod), std::move(top));
    lq.base_tables = {{"p", "cte_proj_t"}, {"u", "cte_proj_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));

    EXPECT_LE(max_scan_cols(res.plan), 2U);
  }

  {
    LogicalQuery lq;
    const plan_ir::CteId cid = lq.ctes.Register(plan_ir::CteMeta{.name = "cb"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeCteConsNode(cid, "cb", "c1"));
    jkids.push_back(MakeScanNode("u"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.a"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("u.a"))},
        std::move(jkids), {"c1", "u"});
    auto top = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("a", ColumnValueExp("c1.a")),
                            NamedExpression("d", ColumnValueExp("u.d"))}},
        std::move(join));
    lq.tree.root =
        MakeCteAnchorNode(cid, "cb", MakeScanNode("p"), std::move(top));
    lq.base_tables = {{"p", "cte_proj_t"}, {"u", "cte_proj_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_LE(max_scan_cols(res.plan), 2U) << *res.plan;
    EXPECT_EQ(rows.size(), 10U);
  }

  {
    // A bare DISTINCT over a scan inside a CTE producer depends on all input
    // columns of `p`, so `p` must keep all 5 columns while unrelated `u` still
    // narrows to {a, d}.
    LogicalQuery lq;
    const plan_ir::CteId cid =
        lq.ctes.Register(plan_ir::CteMeta{.name = "cb_dist"});
    auto dist_prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        MakeScanNode("p"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeCteConsNode(cid, "cb_dist", "c1"));
    jkids.push_back(MakeScanNode("u"));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c1.a"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("u.a"))},
        std::move(jkids), {"c1", "u"});
    auto top = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("a", ColumnValueExp("c1.a")),
                            NamedExpression("d", ColumnValueExp("u.d"))}},
        std::move(join));
    lq.tree.root =
        MakeCteAnchorNode(cid, "cb_dist", std::move(dist_prod), std::move(top));
    lq.base_tables = {{"p", "cte_proj_t"}, {"u", "cte_proj_t"}};

    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    size_t min_cols = std::numeric_limits<size_t>::max();
    auto scan_min = [&](auto& self, const PlanBase* node) -> void {
      if (node == nullptr) {
        return;
      }
      if (const auto* fs = dynamic_cast<const FullScanPlan*>(node)) {
        min_cols = std::min(min_cols,
                            static_cast<size_t>(fs->GetSchema().ColumnCount()));
      }
      for (const PlanBase* ch : node->PlanChildren()) {
        self(self, ch);
      }
    };
    scan_min(scan_min, res.plan.get());
    const auto rows = DrainLogicalPlan(res.plan, ctx);

    EXPECT_EQ(max_scan_cols(res.plan), 5U) << *res.plan;
    EXPECT_LE(min_cols, 2U) << *res.plan;
    EXPECT_EQ(rows.size(), 10U);
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest,
       LeftOuterFollowedByCommaJoinsAvoidsCrossJoinWithoutPullup) {
  {
    TransactionContext setup = rs_->BeginContext();
    auto make_tbl = [&](std::string name, std::vector<std::string> cols) {
      std::vector<Column> cs;
      for (auto& c : cols) {
        cs.emplace_back(std::move(c), ValueType::kInt64);
      }
      auto t = rs_->CreateTable(setup, Schema(std::move(name), std::move(cs)));
      EXPECT_TRUE(t.HasValue()) << ToString(t.GetStatus());
      return t.MoveValue();
    };
    Table cs = make_tbl("q40_cs", {"ord", "item_sk", "w_sk", "d_sk"});
    Table cr = make_tbl("q40_cr", {"ord", "item_sk"});
    Table w = make_tbl("q40_w", {"w_sk"});
    Table it = make_tbl("q40_i", {"item_sk", "price"});
    Table dd = make_tbl("q40_d", {"d_sk", "day"});
    for (int64_t i = 1; i <= 40; ++i) {
      ASSERT_SUCCESS(cs.Insert(setup.txn_, Row({Value(i), Value(i),
                                                Value(int64_t{1}), Value(i)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        cr.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(w.Insert(setup.txn_, Row({Value(int64_t{1})})).GetStatus());
    for (const auto& [sk, pr] :
         std::vector<std::pair<int64_t, int64_t>>{{1, 10}, {2, 10}, {3, 99}}) {
      ASSERT_SUCCESS(
          it.Insert(setup.txn_, Row({Value(sk), Value(pr)})).GetStatus());
    }
    for (const auto& [sk, dy] :
         std::vector<std::pair<int64_t, int64_t>>{{1, 5}, {2, 5}, {3, 50}}) {
      ASSERT_SUCCESS(
          dd.Insert(setup.txn_, Row({Value(sk), Value(dy)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    for (const char* t : {"q40_cs", "q40_cr", "q40_w", "q40_i", "q40_d"}) {
      ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, t));
    }
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();

  auto col = [](std::string_view r, std::string_view c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kEquals,
                               std::move(b));
  };
  auto land = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  QueryData q;
  q.from_ = {"q40_cs", "q40_cr", "q40_w", "q40_i", "q40_d"};
  q.outer_joins_.push_back(QueryData::OuterJoinEdge{
      .right_index = 1,
      .join_kind = 0,
      .on_condition =
          land(eq(col("q40_cs", "ord"), col("q40_cr", "ord")),
               eq(col("q40_cs", "item_sk"), col("q40_cr", "item_sk")))});
  q.where_ = land(
      land(eq(col("q40_i", "item_sk"), col("q40_cs", "item_sk")),
           eq(col("q40_cs", "w_sk"), col("q40_w", "w_sk"))),
      land(eq(col("q40_cs", "d_sk"), col("q40_d", "d_sk")),
           land(eq(col("q40_i", "price"), ConstantValueExp(Value(int64_t{10}))),
                eq(col("q40_d", "day"), ConstantValueExp(Value(int64_t{5}))))));
  q.select_ = {NamedExpression("ord", col("q40_cs", "ord")),
               NamedExpression("cr_ord", col("q40_cr", "ord"))};

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, ctx));
  std::ostringstream oss;
  plan->Dump(oss, 0);
  const std::string dump = oss.str();
  auto rows = DrainLogicalPlan(plan, ctx);
  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return a[0].value.int_value < b[0].value.int_value;
  });
  bool has_empty_key_product = false;
  auto walk_plan = [&](auto& self, const PlanBase* p) -> void {
    if (p == nullptr) {
      return;
    }
    if (p->NodeKind() == PlanKind::kProduct) {
      const auto* pp = static_cast<const ProductPlan*>(p);
      if (pp->LeftKeys().empty() && pp->RightKeys().empty() &&
          pp->Kind() == JoinKind::kInner) {
        has_empty_key_product = true;
      }
    }
    for (const PlanBase* ch : p->PlanChildren()) {
      self(self, ch);
    }
  };
  walk_plan(walk_plan, plan.get());

  EXPECT_EQ(dump.find("CrossJoin"), std::string::npos) << dump;
  EXPECT_FALSE(has_empty_key_product) << dump;
  ASSERT_EQ(rows.size(), 2U) << dump;
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{1})})) << dump;
  EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value()})) << dump;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, ConditionalAndCyclicLpBoundTightensJoinEstimate) {
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema sc_fact("lpf", {Column("k", ValueType::kInt64)});
    Schema sc_dim("lpd", {Column("k", ValueType::kInt64),
                          Column("cat", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tf, rs_->CreateTable(ctx, sc_fact));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "lpf", IndexSchema("idx_lpf_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tf2, rs_->GetTable(ctx, "lpf"));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(tf2.Insert(ctx.txn_, Row({Value(i % 10)})).GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, td, rs_->CreateTable(ctx, sc_dim));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "lpd", IndexSchema("idx_lpd_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, td2, rs_->GetTable(ctx, "lpd"));
    // cat=1 has 5 rows (unique keys 0..4), while cat=2 has 395 duplicate rows
    // on key=0. Filtered join lpf ⋈ lpd WHERE lpd.cat=1 is strictly <=
    // 5*40=200.
    for (int64_t i = 0; i < 5; ++i) {
      ASSERT_SUCCESS(
          td2.Insert(ctx.txn_, Row({Value(i), Value(int64_t{1})})).GetStatus());
    }
    for (int64_t i = 0; i < 395; ++i) {
      ASSERT_SUCCESS(
          td2.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{2})}))
              .GetStatus());
    }
    // Triangle R(a,b), S(b,c), T(a,c) with composite unique index, n=100.
    for (const char* tname : {"lpr", "lps", "lpt"}) {
      Schema sct(tname, {Column("x", ValueType::kInt64),
                         Column("y", ValueType::kInt64)});
      ASSERT_SUCCESS(rs_->CreateTable(ctx, sct).GetStatus());
      ASSERT_SUCCESS(
          rs_->CreateIndex(ctx, tname,
                           IndexSchema(std::string("ux_") + tname, {0, 1}, {},
                                       IndexMode::kUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, tt, rs_->GetTable(ctx, tname));
      for (int64_t i = 0; i < 10; ++i) {
        for (int64_t j = 0; j < 10; ++j) {
          ASSERT_SUCCESS(
              tt.Insert(ctx.txn_, Row({Value(i), Value(j)})).GetStatus());
        }
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    for (const char* tname : {"lpf", "lpd", "lpr", "lps", "lpt"}) {
      ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, tname));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginReadOnlyContext();
  // 1. Conditional LpBound tightens filtered estimate vs unfiltered/disabled.
  QueryData qf;
  qf.from_ = {"lpf", "lpd"};
  qf.select_ = {NamedExpression("k", ColumnValueExp("lpf.k"))};
  qf.where_ = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("lpf.k"), BinaryOperation::kEquals,
                          ColumnValueExp("lpd.k")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("lpd.cat"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));
  ASSIGN_OR_ASSERT_FAIL(Plan, pf, Optimizer::Optimize(qf, ctx));
  EXPECT_LE(pf->EmitRowCount(), 205U);
  EXPECT_GE(pf->EmitRowCount(), 1U);

  // Non-existent category (lpd has only 2 categories, so empty residual bucket
  // is emitted with l1 = 0) clamps the filtered join to <= 1.
  QueryData qm = qf;
  qm.where_ = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("lpf.k"), BinaryOperation::kEquals,
                          ColumnValueExp("lpd.k")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("lpd.cat"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{999}))));
  ASSIGN_OR_ASSERT_FAIL(Plan, pm, Optimizer::Optimize(qm, ctx));
  EXPECT_LE(pm->EmitRowCount(), 1U);

  // 2. Cyclic unique triangle (true size = 1000) is bounded to <= 1001 by
  // LpBound (never over-estimated above AGM bound n^1.5 = 1000).
  QueryData qt;
  qt.from_ = {"lpr", "lps", "lpt"};
  qt.select_ = {NamedExpression("a", ColumnValueExp("lpr.x"))};
  qt.where_ = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("lpr.y"), BinaryOperation::kEquals,
                              ColumnValueExp("lps.x")),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("lps.y"), BinaryOperation::kEquals,
                              ColumnValueExp("lpt.y"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("lpr.x"), BinaryOperation::kEquals,
                          ColumnValueExp("lpt.x")));
  ASSIGN_OR_ASSERT_FAIL(Plan, pt, Optimizer::Optimize(qt, ctx));
  EXPECT_LE(pt->EmitRowCount(), 1001U);
  EXPECT_GE(pt->EmitRowCount(), 1U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, OptimizeLogicalFactorsCommonAndFromOrWithSchema) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, t,
        rs_->CreateTable(
            setup,
            Schema("fac_item", {Column("i_manufact", ValueType::kVarChar),
                                Column("i_cat", ValueType::kInt64),
                                Column("i_size", ValueType::kInt64)})));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          t.Insert(setup.txn_, Row({Value("m" + std::to_string(i % 8)),
                                    Value(i % 2), Value(i % 3)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "fac_item"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_query = []() {
    auto eq = [](Expression a, Expression b) {
      return BinaryExpressionExp(std::move(a), BinaryOperation::kEquals,
                                 std::move(b));
    };
    auto land = [](Expression a, Expression b) {
      return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                                 std::move(b));
    };
    auto lor = [](Expression a, Expression b) {
      return BinaryExpressionExp(std::move(a), BinaryOperation::kOr,
                                 std::move(b));
    };
    auto make_scan = [](std::string rel) {
      return normalize::MakeLogicalNode(
          cascades::LogicalExpression{.operation =
                                          cascades::LogicalOperator::kScan},
          {}, {std::move(rel)});
    };
    Expression m_eq = eq(ColumnValueExp(ColumnName("i2", "i_manufact")),
                         ColumnValueExp(ColumnName("i1", "i_manufact")));
    Expression pred =
        lor(land(m_eq, eq(ColumnValueExp(ColumnName("i2", "i_cat")),
                          ConstantValueExp(Value(int64_t{0})))),
            land(m_eq, eq(ColumnValueExp(ColumnName("i2", "i_size")),
                          ConstantValueExp(Value(int64_t{1})))));
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = std::move(pred)},
        make_scan("i2"));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "cnt",
                AggregateExpressionExp(AggregationType::kCount,
                                       ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression(
                "sq", ColumnValueExp(ColumnName("", "cnt")))}},
        std::move(agg));
    std::vector<std::unique_ptr<normalize::LogicalNode>> akids;
    akids.push_back(make_scan("i1"));
    akids.push_back(std::move(proj));
    auto apply = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kApply,
            .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
        std::move(akids), {"i1", "i2"});
    LogicalQuery lq;
    lq.tree.root = std::move(apply);
    lq.base_tables = {{"i1", "fac_item"}, {"i2", "fac_item"}};
    return lq;
  };

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, factored,
                        Optimizer::OptimizeLogical(make_query(), ctx));
  std::ostringstream factored_dump;
  factored.plan->Dump(factored_dump, 0);
  EXPECT_NE(factored_dump.str().find("i2.i_manufact"), std::string::npos)
      << factored_dump.str();
  EXPECT_EQ(factored_dump.str().find("$djoin_"), std::string::npos)
      << factored_dump.str();
  EXPECT_EQ(factored_dump.str().find("BatchNestedLoopJoin"), std::string::npos)
      << factored_dump.str();

  OptimizerOptions no_factor = OptimizerOptions::Default();
  no_factor.expression_rules.Remove("factor_or_common_and");
  ASSIGN_OR_ASSERT_FAIL(
      LogicalOptimizeResult, unfactored,
      Optimizer::OptimizeLogical(make_query(), ctx, no_factor));
  std::ostringstream unfactored_dump;
  unfactored.plan->Dump(unfactored_dump, 0);
  EXPECT_NE(unfactored_dump.str().find("$djoin_"), std::string::npos)
      << unfactored_dump.str();
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, PushFilterThroughInnerJoinOverOuterJoinDemotesAndPushes) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ta,
        rs_->CreateTable(setup,
                         Schema("pij_a", {Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tb,
        rs_->CreateTable(setup,
                         Schema("pij_b", {Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tc,
        rs_->CreateTable(setup,
                         Schema("pij_c", {Column("k", ValueType::kInt64),
                                          Column("w", ValueType::kInt64),
                                          Column("d", ValueType::kDate)})));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          ta.Insert(setup.txn_, Row({Value(i), Value(i)})).GetStatus());
      if (i % 2 == 0) {
        ASSERT_SUCCESS(
            tb.Insert(setup.txn_, Row({Value(i), Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(
          tc.Insert(setup.txn_, Row({Value(i), Value(i % 5),
                                     Value::DateFromDays(11190 + i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pij_a"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pij_b"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pij_c"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kEquals,
                               std::move(b));
  };
  auto gt = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kGreaterThan,
                               std::move(b));
  };
  auto land = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  auto make_scan = [](std::string rel) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kScan},
        {}, {std::move(rel)});
  };
  std::vector<std::unique_ptr<normalize::LogicalNode>> oj_kids;
  oj_kids.push_back(make_scan("pij_a"));
  oj_kids.push_back(make_scan("pij_b"));
  auto oj = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kOuterJoin,
          .predicate = eq(ColumnValueExp(ColumnName("pij_a", "k")),
                          ColumnValueExp(ColumnName("pij_b", "k"))),
          .join_type = 0},
      std::move(oj_kids), {"pij_a", "pij_b"});
  std::vector<std::unique_ptr<normalize::LogicalNode>> ij_kids;
  ij_kids.push_back(std::move(oj));
  ij_kids.push_back(make_scan("pij_c"));
  auto ij = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = eq(ColumnValueExp(ColumnName("pij_a", "k")),
                          ColumnValueExp(ColumnName("pij_c", "k"))),
          .join_type = 0},
      std::move(ij_kids), {"pij_a", "pij_b", "pij_c"});
  ASSIGN_OR_ASSERT_FAIL(IntervalValue, iv30,
                        IntervalValue::TryFromInteger(30, "day"));
  Expression top_pred =
      land(land(gt(ColumnValueExp(ColumnName("pij_b", "v")),
                   ConstantValueExp(Value(int64_t{5}))),
                eq(ColumnValueExp(ColumnName("pij_c", "w")),
                   ConstantValueExp(Value(int64_t{2})))),
           BinaryExpressionExp(
               ColumnValueExp(ColumnName("pij_c", "d")),
               BinaryOperation::kLessThanEquals,
               BinaryExpressionExp(ConstantValueExp(Value::DateFromDays(11195)),
                                   BinaryOperation::kAdd,
                                   ConstantValueExp(Value::Interval(iv30)))));
  auto sel = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSelection,
          .predicate = std::move(top_pred)},
      std::move(ij));
  LogicalQuery lq;
  lq.tree.root = std::move(sel);
  lq.base_tables = {{"pij_a", "pij_a"}, {"pij_b", "pij_b"}, {"pij_c", "pij_c"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_EQ(s.find("Left Join"), std::string::npos) << s;
  EXPECT_EQ(s.find("LeftOuter"), std::string::npos) << s;
  EXPECT_NE(s.find("pij_c.w = 2"), std::string::npos) << s;
  EXPECT_NE(s.find("pij_c.d <= 2000-09-25"), std::string::npos) << s;
  EXPECT_NE(s.find("pij_b.v > 5"), std::string::npos) << s;
  EXPECT_EQ(s.find("INTERVAL"), std::string::npos) << s;
  EXPECT_EQ(s.find("((pij_b.v > 5) AND (pij_c.w = 2))"), std::string::npos)
      << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, SpecializeUnionAllCteAndPrunePkDeterminedGroupKeys) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tc,
        rs_->CreateTable(
            setup,
            Schema("su_cust", {Column("c_id", ValueType::kVarChar,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("c_first", ValueType::kVarChar),
                               Column("c_last", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, t1,
        rs_->CreateTable(setup,
                         Schema("su_s1", {Column("c_id", ValueType::kVarChar),
                                          Column("yr", ValueType::kInt64),
                                          Column("amt", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, t2,
        rs_->CreateTable(setup,
                         Schema("su_s2", {Column("c_id", ValueType::kVarChar),
                                          Column("yr", ValueType::kInt64),
                                          Column("amt", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        tc.Insert(setup.txn_, Row({Value("c1"), Value("Ada"), Value("L")}))
            .GetStatus());
    ASSERT_SUCCESS(
        tc.Insert(setup.txn_, Row({Value("c2"), Value("Grace"), Value("H")}))
            .GetStatus());
    for (int64_t yr : {int64_t{2001}, int64_t{2002}}) {
      ASSERT_SUCCESS(
          t1.Insert(setup.txn_, Row({Value("c1"), Value(yr), Value(10 * yr)}))
              .GetStatus());
      ASSERT_SUCCESS(
          t2.Insert(setup.txn_, Row({Value("c1"), Value(yr), Value(20 * yr)}))
              .GetStatus());
      ASSERT_SUCCESS(
          t1.Insert(setup.txn_, Row({Value("c2"), Value(yr), Value(5)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "su_cust"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "su_s1"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "su_s2"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kEquals,
                               std::move(b));
  };
  auto land = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  auto make_scan = [](std::string rel) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = rel},
        {}, {rel});
  };
  auto make_branch = [&](const std::string& cust_alias,
                         const std::string& sales_tbl, const char* tag) {
    auto j = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = eq(ColumnValueExp(ColumnName(cust_alias, "c_id")),
                            ColumnValueExp(ColumnName(sales_tbl, "c_id"))),
            .join_type = 0},
        {}, {cust_alias, sales_tbl});
    j->kids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "su_cust"},
        {}, {cust_alias}));
    j->kids.push_back(make_scan(sales_tbl));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list =
                {NamedExpression(
                     "c_id", ColumnValueExp(ColumnName(cust_alias, "c_id"))),
                 NamedExpression("c_first", ColumnValueExp(ColumnName(
                                                cust_alias, "c_first"))),
                 NamedExpression("c_last", ColumnValueExp(ColumnName(
                                               cust_alias, "c_last"))),
                 NamedExpression("yr",
                                 ColumnValueExp(ColumnName(sales_tbl, "yr"))),
                 NamedExpression(
                     "tot", AggregateExpressionExp(
                                AggregationType::kSum,
                                ColumnValueExp(ColumnName(sales_tbl, "amt"))))},
            .grouping_sets = {ColumnValueExp(ColumnName(cust_alias, "c_id")),
                              ColumnValueExp(ColumnName(cust_alias, "c_first")),
                              ColumnValueExp(ColumnName(cust_alias, "c_last")),
                              ColumnValueExp(ColumnName(sales_tbl, "yr"))}},
        std::move(j));
    return normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list =
                {NamedExpression("customer_id", ColumnValueExp("c_id")),
                 NamedExpression("customer_first_name",
                                 ColumnValueExp("c_first")),
                 NamedExpression("customer_last_name",
                                 ColumnValueExp("c_last")),
                 NamedExpression("dyear", ColumnValueExp("yr")),
                 NamedExpression("year_total", ColumnValueExp("tot")),
                 NamedExpression("sale_type", ConstantValueExp(Value(tag)))}},
        std::move(agg));
  };

  std::vector<std::unique_ptr<normalize::LogicalNode>> u_kids;
  u_kids.push_back(make_branch("cust_a", "su_s1", "s"));
  u_kids.push_back(make_branch("cust_b", "su_s2", "w"));
  auto uall = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(u_kids), {"cust_a", "su_s1", "cust_b", "su_s2"});
  auto prod = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteProducer,
          .cte_name = "yt",
          .cte_id = 1},
      std::move(uall));

  auto make_cons = [&](const std::string& alias, const char* tag, int64_t yr,
                       bool plus_one) {
    Expression yr_rhs =
        plus_one ? BinaryExpressionExp(ConstantValueExp(Value(yr - 1)),
                                       BinaryOperation::kAdd,
                                       ConstantValueExp(Value(int64_t{1})))
                 : ConstantValueExp(Value(yr));
    auto cn = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteConsumer,
            .cte_name = "yt",
            .cte_id = 1},
        {}, {alias});
    cn->scan_filter =
        land(eq(ColumnValueExp(ColumnName(alias, "sale_type")),
                ConstantValueExp(Value(tag))),
             eq(ColumnValueExp(ColumnName(alias, "dyear")), std::move(yr_rhs)));
    return cn;
  };

  auto outer_j = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = eq(ColumnValueExp(ColumnName("s1", "customer_id")),
                          ColumnValueExp(ColumnName("w2", "customer_id"))),
          .join_type = 0},
      {}, {"s1", "w2"});
  outer_j->kids.push_back(make_cons("s1", "s", 2001, false));
  outer_j->kids.push_back(make_cons("w2", "w", 2002, true));
  auto outer_proj = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list =
              {NamedExpression("id",
                               ColumnValueExp(ColumnName("s1", "customer_id"))),
               NamedExpression("fn", ColumnValueExp(ColumnName(
                                         "s1", "customer_first_name"))),
               NamedExpression("t1",
                               ColumnValueExp(ColumnName("s1", "year_total"))),
               NamedExpression(
                   "t2", ColumnValueExp(ColumnName("w2", "year_total")))}},
      std::move(outer_j));

  std::vector<std::unique_ptr<normalize::LogicalNode>> anc_kids;
  anc_kids.push_back(std::move(prod));
  anc_kids.push_back(std::move(outer_proj));
  auto anchor = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteAnchor,
          .cte_name = "yt",
          .cte_id = 1},
      std::move(anc_kids), {"s1", "w2"});

  LogicalQuery lq;
  lq.tree.root = std::move(anchor);
  lq.base_tables = {{"su_cust", "su_cust"},
                    {"cust_a", "su_cust"},
                    {"cust_b", "su_cust"},
                    {"su_s1", "su_s1"},
                    {"su_s2", "su_s2"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_EQ(s.find("SetOperation"), std::string::npos) << s;
  EXPECT_EQ(s.find("SharedCte"), std::string::npos) << s;
  EXPECT_NE(s.find("2001"), std::string::npos) << s;
  EXPECT_NE(s.find("2002"), std::string::npos) << s;
  EXPECT_EQ(s.find("c_last"), std::string::npos) << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, SpecializeUnionAllCteEmptyConsumerHasNoDanglingConsumer) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, t1,
        rs_->CreateTable(setup,
                         Schema("sue_t1", {Column("k", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, t2,
        rs_->CreateTable(setup,
                         Schema("sue_t2", {Column("k", ValueType::kInt64)})));
    ASSERT_SUCCESS(t1.Insert(setup.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(t2.Insert(setup.txn_, Row({Value(int64_t{2})})).GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "sue_t1"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "sue_t2"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_br = [](const std::string& tbl, const char* tag) {
    auto sc = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = tbl},
        {}, {tbl});
    return normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression(
                                "k", ColumnValueExp(ColumnName(tbl, "k"))),
                            NamedExpression("tag",
                                            ConstantValueExp(Value(tag)))}},
        std::move(sc));
  };
  std::vector<std::unique_ptr<normalize::LogicalNode>> u_kids;
  u_kids.push_back(make_br("sue_t1", "a"));
  u_kids.push_back(make_br("sue_t2", "b"));
  auto uall = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(u_kids), {"sue_t1", "sue_t2"});
  auto prod = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteProducer,
          .cte_name = "u",
          .cte_id = 1},
      std::move(uall));

  Schema cte_sc("u", {Column("k", ValueType::kInt64),
                      Column("tag", ValueType::kVarChar)});
  auto make_cons = [&](const std::string& alias, const char* tag) {
    auto cn = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteConsumer,
            .output_schema = Schema(
                alias, {Column(ColumnName(alias, "k"), ValueType::kInt64),
                        Column(ColumnName(alias, "tag"), ValueType::kVarChar)}),
            .cte_name = "u",
            .cte_id = 1},
        {}, {alias});
    cn->scan_filter = BinaryExpressionExp(
        ColumnValueExp(ColumnName(alias, "tag")), BinaryOperation::kEquals,
        ConstantValueExp(Value(tag)));
    return cn;
  };
  auto j1 = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("ca", "k")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("cb", "k"))),
          .join_type = 0},
      {}, {"ca", "cb"});
  j1->kids.push_back(make_cons("ca", "a"));
  j1->kids.push_back(make_cons("cb", "b"));
  auto j2 = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("ca", "k")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("cz", "k"))),
          .join_type = 0},
      {}, {"ca", "cb", "cz"});
  j2->kids.push_back(std::move(j1));
  j2->kids.push_back(make_cons("cz", "z"));
  auto top = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression(
              "k", ColumnValueExp(ColumnName("ca", "k")))}},
      std::move(j2));
  std::vector<std::unique_ptr<normalize::LogicalNode>> anc_kids;
  anc_kids.push_back(std::move(prod));
  anc_kids.push_back(std::move(top));
  auto anchor = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kCteAnchor,
          .cte_name = "u",
          .cte_id = 1},
      std::move(anc_kids), {"ca", "cb", "cz"});

  LogicalQuery lq;
  lq.tree.root = std::move(anchor);
  lq.ctes.Register(
      plan_ir::CteMeta{.id = 1, .name = "u", .output_schema = cte_sc});
  lq.base_tables = {{"sue_t1", "sue_t1"}, {"sue_t2", "sue_t2"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_EQ(s.find("CteConsumer"), std::string::npos) << s;
  EXPECT_NE(s.find("Empty"), std::string::npos) << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, SpecializeUnionAllCteRejectsHardThrowsInMayThrowCte) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, t1,
        rs_->CreateTable(setup,
                         Schema("sut_t", {Column("x", ValueType::kInt64)})));
    ASSERT_SUCCESS(t1.Insert(setup.txn_, Row({Value(int64_t{4})})).GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "sut_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto check_kept_unspecialized = [&](const Expression& dangerous_expr) {
    auto make_br = [&](const std::string& alias, const char* tag,
                       const Expression& val_expr) {
      auto sc = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kScan, .table = "sut_t"},
          {}, {alias});
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("v", val_expr),
                              NamedExpression("tag",
                                              ConstantValueExp(Value(tag)))}},
          std::move(sc));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> u_kids;
    u_kids.push_back(make_br("b0", "a", dangerous_expr));
    u_kids.push_back(make_br("b1", "b", ColumnValueExp(ColumnName("b1", "x"))));
    auto uall = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kUnionAll},
        std::move(u_kids), {"b0", "b1"});
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteProducer,
            .cte_name = "ut",
            .cte_id = 1},
        std::move(uall));
    auto make_cons = [&](const std::string& alias, const char* tag) {
      auto cn = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kCteConsumer,
              .cte_name = "ut",
              .cte_id = 1},
          {}, {alias});
      cn->scan_filter = BinaryExpressionExp(
          ColumnValueExp(ColumnName(alias, "tag")), BinaryOperation::kEquals,
          ConstantValueExp(Value(tag)));
      return cn;
    };
    auto j = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("c0", "v")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("c1", "v"))),
            .join_type = 0},
        {}, {"c0", "c1"});
    j->kids.push_back(make_cons("c0", "a"));
    j->kids.push_back(make_cons("c1", "b"));
    auto top = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression(
                "v", ColumnValueExp(ColumnName("c0", "v")))}},
        std::move(j));
    std::vector<std::unique_ptr<normalize::LogicalNode>> anc_kids;
    anc_kids.push_back(std::move(prod));
    anc_kids.push_back(std::move(top));
    auto anchor = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteAnchor,
            .cte_name = "ut",
            .cte_id = 1},
        std::move(anc_kids), {"c0", "c1"});
    LogicalQuery lq;
    lq.tree.root = std::move(anchor);
    lq.ctes.Register(plan_ir::CteMeta{
        .id = 1,
        .name = "ut",
        .may_throw_must_preserve = true,
        .output_schema = Schema("ut", {Column("v", ValueType::kInt64),
                                       Column("tag", ValueType::kVarChar)})});
    lq.base_tables = {{"sut_t", "sut_t"}, {"b0", "sut_t"}, {"b1", "sut_t"}};
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    std::ostringstream dump;
    res.plan->Dump(dump, 0);
    const std::string s = dump.str();
    EXPECT_NE(s.find("UnionAll"), std::string::npos) << s;
    ASSERT_SUCCESS(ctx.Abort());
  };

  check_kept_unspecialized(BinaryExpressionExp(
      ColumnValueExp(ColumnName("b0", "x")), BinaryOperation::kDivide,
      ConstantValueExp(Value(int64_t{-1}))));

  auto filtered_sum = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("b0", "x")));
  filtered_sum->SetWhereFilter(BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))));
  check_kept_unspecialized(filtered_sum);
}

TEST_F(OptimizerTest, PushProjectionThroughSingleJoinPrunesLeftSide) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tl,
        rs_->CreateTable(
            setup, Schema("psj_l", {Column("k", ValueType::kInt64),
                                    Column("keep_col", ValueType::kInt64),
                                    Column("drop_col", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tm,
        rs_->CreateTable(
            setup, Schema("psj_m", {Column("k", ValueType::kInt64),
                                    Column("drop_m", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tr,
        rs_->CreateTable(setup,
                         Schema("psj_r", {Column("v", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        tl.Insert(setup.txn_,
                  Row({Value(int64_t{1}), Value(int64_t{10}), Value("unused")}))
            .GetStatus());
    ASSERT_SUCCESS(
        tm.Insert(setup.txn_, Row({Value(int64_t{1}), Value("unused_m")}))
            .GetStatus());
    ASSERT_SUCCESS(
        tr.Insert(setup.txn_, Row({Value(int64_t{99})})).GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "psj_l"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "psj_m"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "psj_r"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_scan = [](std::string rel) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = rel},
        {}, {rel});
  };
  auto inner = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation = cascades::LogicalOperator::kJoin,
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("psj_l", "k")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("psj_m", "k"))),
                                  .join_type = 0},
      {}, {"psj_l", "psj_m"});
  inner->kids.push_back(make_scan("psj_l"));
  inner->kids.push_back(make_scan("psj_m"));
  auto single = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
      {}, {"psj_l", "psj_m", "psj_r"});
  single->kids.push_back(std::move(inner));
  single->kids.push_back(normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression(
              "__sq_0", ColumnValueExp(ColumnName("psj_r", "v")))}},
      make_scan("psj_r")));
  auto top = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression(
                              "keep_col",
                              ColumnValueExp(ColumnName("psj_l", "keep_col"))),
                          NamedExpression("__sq_0", ColumnValueExp("__sq_0"))}},
      std::move(single));

  LogicalQuery lq;
  lq.tree.root = std::move(top);
  lq.base_tables = {{"psj_l", "psj_l"}, {"psj_m", "psj_m"}, {"psj_r", "psj_r"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_NE(s.find("psj_l.keep_col"), std::string::npos) << s;
  EXPECT_NE(s.find("psj_l.k"), std::string::npos) << s;
  EXPECT_EQ(s.find("drop_col"), std::string::npos) << s;
  EXPECT_EQ(s.find("drop_m"), std::string::npos) << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, PushProjectionThroughSelectionAndSingleJoinPrunesLeft) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tl,
        rs_->CreateTable(
            setup, Schema("pss_l", {Column("k", ValueType::kInt64),
                                    Column("keep_col", ValueType::kInt64),
                                    Column("flt_col", ValueType::kInt64),
                                    Column("drop_col", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tm,
        rs_->CreateTable(
            setup, Schema("pss_m", {Column("k", ValueType::kInt64),
                                    Column("drop_m", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tr,
        rs_->CreateTable(setup,
                         Schema("pss_r", {Column("v", ValueType::kInt64)})));
    ASSERT_SUCCESS(
        tl.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                   Value(int64_t{99}), Value("unused")}))
            .GetStatus());
    ASSERT_SUCCESS(
        tm.Insert(setup.txn_, Row({Value(int64_t{1}), Value("unused_m")}))
            .GetStatus());
    ASSERT_SUCCESS(
        tr.Insert(setup.txn_, Row({Value(int64_t{99})})).GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pss_l"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pss_m"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pss_r"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_scan = [](std::string rel) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = rel},
        {}, {rel});
  };
  auto inner = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation = cascades::LogicalOperator::kJoin,
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("pss_l", "k")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("pss_m", "k"))),
                                  .join_type = 0},
      {}, {"pss_l", "pss_m"});
  inner->kids.push_back(make_scan("pss_l"));
  inner->kids.push_back(make_scan("pss_m"));
  auto single = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
      {}, {"pss_l", "pss_m", "pss_r"});
  single->kids.push_back(std::move(inner));
  single->kids.push_back(normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression(
              "__sq_0", ColumnValueExp(ColumnName("pss_r", "v")))}},
      make_scan("pss_r")));
  auto sel = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSelection,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("pss_l", "flt_col")),
              BinaryOperation::kEquals, ColumnValueExp("__sq_0"))},
      std::move(single));
  auto top = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression(
              "keep_col", ColumnValueExp(ColumnName("pss_l", "keep_col")))}},
      std::move(sel));

  LogicalQuery lq;
  lq.tree.root = std::move(top);
  lq.base_tables = {{"pss_l", "pss_l"}, {"pss_m", "pss_m"}, {"pss_r", "pss_r"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_NE(s.find("pss_l.keep_col"), std::string::npos) << s;
  EXPECT_NE(s.find("pss_l.flt_col"), std::string::npos) << s;
  EXPECT_NE(s.find("pss_l.k"), std::string::npos) << s;
  EXPECT_EQ(s.find("drop_col"), std::string::npos) << s;
  EXPECT_EQ(s.find("drop_m"), std::string::npos) << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, PruneDeadPassThroughProjectionBelowAggAndSelection) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            setup, Schema("pdp_t", {Column("grp", ValueType::kInt64),
                                    Column("flt", ValueType::kInt64),
                                    Column("drop_c", ValueType::kVarChar)})));
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_,
                   Row({Value(int64_t{1}), Value(int64_t{5}), Value("unused")}))
            .GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "pdp_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto scan = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation = cascades::LogicalOperator::kScan,
                                  .table = "pdp_t"},
      {}, {"pdp_t"});
  auto proj = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list =
              {NamedExpression("", ColumnValueExp(ColumnName("pdp_t", "grp"))),
               NamedExpression("", ColumnValueExp(ColumnName("pdp_t", "flt"))),
               NamedExpression("",
                               ColumnValueExp(ColumnName("pdp_t", "drop_c"))),
               NamedExpression("__sq_1", ConstantValueExp(Value(int64_t{3})))}},
      std::move(scan), "decorr_agg_proj");
  auto sel = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kSelection,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("pdp_t", "flt")),
              BinaryOperation::kGreaterThan, ColumnValueExp("__sq_1"))},
      std::move(proj));
  auto agg = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kAggregation,
          .predicate = BinaryExpressionExp(ColumnValueExp("__gw_agg_0"),
                                           BinaryOperation::kGreaterThanEquals,
                                           ConstantValueExp(Value(int64_t{1}))),
          .target_list = {NamedExpression(
              "__gw_agg_0",
              AggregateExpressionExp(AggregationType::kCount,
                                     ConstantValueExp(Value(int64_t{1}))))},
          .grouping_sets = {ColumnValueExp(ColumnName("pdp_t", "grp"))}},
      std::move(sel));

  LogicalQuery lq;
  lq.tree.root = std::move(agg);
  lq.base_tables = {{"pdp_t", "pdp_t"}};

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  std::ostringstream dump;
  res.plan->Dump(dump, 0);
  const std::string s = dump.str();
  EXPECT_NE(s.find("pdp_t.grp"), std::string::npos) << s;
  EXPECT_NE(s.find("pdp_t.flt"), std::string::npos) << s;
  EXPECT_EQ(s.find("drop_c"), std::string::npos) << s;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest, OptimizeLogicalScopesCeCallbackPerPureInnerBlock) {
  {
    TransactionContext setup = rs_->BeginContext();
    for (const char* name : {"sb_a", "sb_b", "sb_c", "sb_d"}) {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          rs_->CreateTable(setup,
                           Schema(name, {Column("k", ValueType::kInt64),
                                         Column("v", ValueType::kInt64)})));
      for (int64_t i = 0; i < 8; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      }
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    for (const char* name : {"sb_a", "sb_b", "sb_c", "sb_d"}) {
      ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, name));
    }
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = alias},
        {}, {alias});
  };
  auto eq_cols = [](const char* a, const char* b) {
    return BinaryExpressionExp(ColumnValueExp(a), BinaryOperation::kEquals,
                               ColumnValueExp(b));
  };

  // Query: `((a JOIN b ON a.k=b.k) JOIN c ON b.k=c.k) LEFT OUTER JOIN d ON
  // c.k=d.k`. Even though LEFT OUTER JOIN exists at the top, the pure inner
  // block `{a, b, c}` must still receive scoped cardinality_oracle / CE
  // estimates and pick the optimal inner join order without leaking `d`.
  auto build_mixed = [&]() {
    std::vector<std::unique_ptr<normalize::LogicalNode>> k1;
    k1.push_back(make_scan("a"));
    k1.push_back(make_scan("b"));
    auto ab = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = eq_cols("a.k", "b.k")},
        std::move(k1), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> k2;
    k2.push_back(std::move(ab));
    k2.push_back(make_scan("c"));
    auto abc = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = eq_cols("b.k", "c.k")},
        std::move(k2), {"a", "b", "c"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> k3;
    k3.push_back(std::move(abc));
    k3.push_back(make_scan("d"));
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kOuterJoin,
            .predicate = eq_cols("c.k", "d.k"),
            .join_type = 0},
        std::move(k3), {"a", "b", "c", "d"});
  };

  auto has_two_way_bc = [](const Plan& root) {
    std::vector<const PlanBase*> st{root.get()};
    while (!st.empty()) {
      const PlanBase* cur = st.back();
      st.pop_back();
      if (cur == nullptr) {
        continue;
      }
      const PlanKind k = cur->NodeKind();
      if (k == PlanKind::kProduct || k == PlanKind::kMergeJoin ||
          k == PlanKind::kBandJoin || k == PlanKind::kLateMaterializationJoin) {
        const Schema& sc = cur->GetSchema();
        if (sc.ColumnCount() == 4U && sc.Offset(ColumnName("b", "k")) >= 0 &&
            sc.Offset(ColumnName("c", "k")) >= 0) {
          return true;
        }
      }
      for (const PlanBase* kid : cur->PlanChildren()) {
        st.push_back(kid);
      }
    }
    return false;
  };

  TransactionContext ctx = rs_->BeginContext();
  size_t oracle_bc_hits = 0;
  bool oracle_saw_d_on_inner_cb = false;
  OptimizerOptions opts = OptimizerOptions::Default();
  opts.cardinality_oracle =
      [&](const std::vector<std::string>& rels) -> std::optional<double> {
    if (rels == std::vector<std::string>{"b", "c"}) {
      ++oracle_bc_hits;
      return 1.0;
    }
    if (rels == std::vector<std::string>{"a", "b"}) {
      return 1000000.0;
    }
    if (std::ranges::find(rels, "d") != rels.end() && rels.size() == 4U) {
      oracle_saw_d_on_inner_cb = true;
    }
    return std::nullopt;
  };
  LogicalQuery lq;
  lq.tree.root = build_mixed();
  lq.base_tables = {{"a", "sb_a"}, {"b", "sb_b"}, {"c", "sb_c"}, {"d", "sb_d"}};

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx, opts));

  EXPECT_GT(oracle_bc_hits, 0U);
  EXPECT_TRUE(has_two_way_bc(res.plan)) << *res.plan;
  // Also verify execution matches all 8 rows of the LEFT OUTER JOIN.
  Executor ex = res.plan->EmitExecutor(ctx);
  size_t rows = 0;
  Row row;
  while (ex->Next(&row, nullptr)) {
    ++rows;
  }
  EXPECT_EQ(rows, 8U);
  (void)oracle_saw_d_on_inner_cb;
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(OptimizerTest,
       OptimizeLogicalNarrowsScanRootedImplicitCseAndUnrelatedTables) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema wide_sc(
        "cse_wide_t",
        {Column("k", ValueType::kInt64), Column("flt", ValueType::kInt64),
         Column("c1", ValueType::kInt64), Column("c2", ValueType::kInt64),
         Column("p1", ValueType::kInt64), Column("p2", ValueType::kInt64),
         Column("p3", ValueType::kInt64), Column("p4", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, wt, rs_->CreateTable(setup, wide_sc));
    for (int64_t i = 0; i < 400; ++i) {
      const Value flt = (i % 10 == 0) ? Value(i) : Value();
      ASSERT_SUCCESS(
          wt.Insert(setup.txn_, Row({Value(i), flt, Value(i * 2), Value(i * 3),
                                     Value(i), Value(i), Value(i), Value(i)}))
              .GetStatus());
    }
    const Schema other_sc(
        "cse_other_t",
        {Column("k", ValueType::kInt64), Column("val", ValueType::kInt64),
         Column("q1", ValueType::kInt64), Column("q2", ValueType::kInt64),
         Column("q3", ValueType::kInt64), Column("q4", ValueType::kInt64),
         Column("q5", ValueType::kInt64), Column("q6", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, ot, rs_->CreateTable(setup, other_sc));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(ot.Insert(setup.txn_, Row({Value(i), Value(i + 100),
                                                Value(i), Value(i), Value(i),
                                                Value(i), Value(i), Value(i)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cse_wide_t"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cse_other_t"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  // Two identically filtered scans of `cse_wide_t` (>= 256 rows, non-throwing
  // IS NOT NULL filter) trigger `HoistImplicitCse` into a scan-rooted `$cse_*`
  // kCteProducer. Neither the `$cse_*` scan nor the unrelated wide table `u`
  // should lose column pruning, while preserving consumer columns (`c1` from
  // w1, `c2` from w2, join key `k`) and `scan_filter` column (`flt`).
  auto make_filtered_scan = [](const std::string& alias) {
    auto s = MakeScanNode(alias);
    s->scan_filter = UnaryExpressionExp(ColumnValueExp(alias + ".flt"),
                                        UnaryOperation::kIsNotNull);
    return s;
  };
  std::vector<std::unique_ptr<normalize::LogicalNode>> j1_kids;
  j1_kids.push_back(make_filtered_scan("w1"));
  j1_kids.push_back(make_filtered_scan("w2"));
  auto self_join = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(ColumnValueExp("w1.k"),
                                           BinaryOperation::kEquals,
                                           ColumnValueExp("w2.k"))},
      std::move(j1_kids), {"w1", "w2"});
  std::vector<std::unique_ptr<normalize::LogicalNode>> j2_kids;
  j2_kids.push_back(std::move(self_join));
  j2_kids.push_back(MakeScanNode("u"));
  auto full_join = normalize::MakeLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(ColumnValueExp("w1.k"),
                                           BinaryOperation::kEquals,
                                           ColumnValueExp("u.k"))},
      std::move(j2_kids), {"w1", "w2", "u"});
  auto top = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .target_list = {NamedExpression("k", ColumnValueExp("w1.k")),
                          NamedExpression("c1", ColumnValueExp("w1.c1")),
                          NamedExpression("c2", ColumnValueExp("w2.c2")),
                          NamedExpression("val", ColumnValueExp("u.val"))}},
      std::move(full_join));

  TransactionContext ctx = rs_->BeginContext();
  LogicalQuery lq;
  lq.tree.root = std::move(top);
  lq.base_tables = {
      {"w1", "cse_wide_t"}, {"w2", "cse_wide_t"}, {"u", "cse_other_t"}};

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  size_t wide_scan_max_cols = 0;
  size_t other_scan_max_cols = 0;
  auto inspect_scans = [&](auto& self, const PlanBase* node) -> void {
    if (node == nullptr) {
      return;
    }
    if (const auto* fs = dynamic_cast<const FullScanPlan*>(node)) {
      const size_t cols = fs->GetSchema().ColumnCount();
      if (fs->GetSchema().Name() == "cse_wide_t") {
        wide_scan_max_cols = std::max(wide_scan_max_cols, cols);
      } else if (fs->GetSchema().Name() == "cse_other_t") {
        other_scan_max_cols = std::max(other_scan_max_cols, cols);
      }
    }
    for (const PlanBase* ch : node->PlanChildren()) {
      self(self, ch);
    }
  };
  inspect_scans(inspect_scans, res.plan.get());
  const auto cse_stats = InspectSharedCtes(res.plan, ctx);
  const auto rows = DrainLogicalPlan(res.plan, ctx);

  EXPECT_EQ(cse_stats.shared_state_count, 1U) << *res.plan;
  EXPECT_EQ(cse_stats.materialize_stages, 1U) << *res.plan;
  EXPECT_GT(wide_scan_max_cols, 0U) << *res.plan;
  EXPECT_LE(wide_scan_max_cols, 4U) << *res.plan;
  EXPECT_GT(other_scan_max_cols, 0U) << *res.plan;
  EXPECT_LE(other_scan_max_cols, 2U) << *res.plan;
  ASSERT_EQ(rows.size(), 4U);
  for (const Row& r : rows) {
    const int64_t k = r[0].value.int_value;
    EXPECT_EQ(k % 10, 0);
    EXPECT_EQ(r[1], Value(k * 2));
    EXPECT_EQ(r[2], Value(k * 3));
    EXPECT_EQ(r[3], Value(k + 100));
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest,
       OptimizeLogicalPrimesJoinCeCacheAcrossDisjointUnionAllInnerBlocks) {
  {
    TransactionContext setup = rs_->BeginContext();
    auto make_t = [&](const std::string& name, int64_t rows) {
      const Schema sc(name, {Column("k", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("v", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, t, rs_->CreateTable(setup, sc));
      for (int64_t i = 0; i < rows; ++i) {
        ASSERT_SUCCESS(
            t.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      }
    };
    make_t("uce_a1", 20);
    make_t("uce_b1", 20);
    make_t("uce_a2", 20);
    make_t("uce_b2", 20);
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    for (const char* name : {"uce_a1", "uce_b1", "uce_a2", "uce_b2"}) {
      ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, name));
    }
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_branch = [](const std::string& a, const std::string& b) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeScanNode(a));
    jkids.push_back(MakeScanNode(b));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp(a + ".k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp(b + ".k"))},
        std::move(jkids), {a, b});
    return normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp(a + ".k")),
                            NamedExpression("v", ColumnValueExp(b + ".v"))}},
        std::move(join));
  };
  std::vector<std::unique_ptr<normalize::LogicalNode>> ukids;
  ukids.push_back(make_branch("a1", "b1"));
  ukids.push_back(make_branch("a2", "b2"));
  auto union_root = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(ukids), {"a1", "a2", "b1", "b2"});

  TransactionContext ctx = rs_->BeginContext();
  LogicalQuery lq;
  lq.tree.root = std::move(union_root);
  lq.base_tables = {
      {"a1", "uce_a1"}, {"b1", "uce_b1"}, {"a2", "uce_a2"}, {"b2", "uce_b2"}};

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  const auto rows = DrainLogicalPlan(res.plan, ctx);

  ASSERT_EQ(rows.size(), 40U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest,
       OptimizeLogicalNarrowsScansUnderProjectedSetOpAndSkipsBareBranch) {
  {
    TransactionContext setup = rs_->BeginContext();
    auto make_wide = [&](const std::string& name, int64_t offset) {
      const Schema sc(
          name,
          {Column("k", ValueType::kInt64), Column("flt", ValueType::kInt64),
           Column("v", ValueType::kInt64), Column("p1", ValueType::kInt64),
           Column("p2", ValueType::kInt64), Column("p3", ValueType::kInt64),
           Column("p4", ValueType::kInt64), Column("p5", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, t, rs_->CreateTable(setup, sc));
      for (int64_t i = 0; i < 30; ++i) {
        const Value flt = (i % 2 == 0) ? Value(i) : Value();
        ASSERT_SUCCESS(
            t.Insert(setup.txn_,
                     Row({Value(i + offset), flt, Value(i * 5), Value(i),
                          Value(i), Value(i), Value(i), Value(i)}))
                .GetStatus());
      }
    };
    make_wide("su_wide_a", 0);
    make_wide("su_wide_b", 10);
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "su_wide_a"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "su_wide_b"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto max_scan_cols = [](const Plan& plan) {
    size_t max_cols = 0;
    auto visit = [&](auto& self, const PlanBase* node) -> void {
      if (node == nullptr) {
        return;
      }
      if (const auto* fs = dynamic_cast<const FullScanPlan*>(node)) {
        max_cols = std::max<size_t>(max_cols, fs->GetSchema().ColumnCount());
      }
      for (const PlanBase* ch : node->PlanChildren()) {
        self(self, ch);
      }
    };
    visit(visit, plan.get());
    return max_cols;
  };

  auto make_proj_branch = [](const std::string& alias) {
    auto scan = MakeScanNode(alias);
    scan->scan_filter = UnaryExpressionExp(ColumnValueExp(alias + ".flt"),
                                           UnaryOperation::kIsNotNull);
    return normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("k", ColumnValueExp(alias + ".k")),
                            NamedExpression("v",
                                            ColumnValueExp(alias + ".v"))}},
        std::move(scan));
  };
  std::vector<std::unique_ptr<normalize::LogicalNode>> proj_ukids;
  proj_ukids.push_back(make_proj_branch("sa"));
  proj_ukids.push_back(make_proj_branch("sb"));
  auto proj_union = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(proj_ukids), {"sa", "sb"});
  auto distinct_root = normalize::MakeUnaryLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kDistinct},
      std::move(proj_union));

  std::vector<std::unique_ptr<normalize::LogicalNode>> bare_ukids;
  bare_ukids.push_back(MakeScanNode("sa"));
  bare_ukids.push_back(MakeScanNode("sb"));
  auto bare_union = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(bare_ukids), {"sa", "sb"});

  TransactionContext ctx = rs_->BeginContext();
  LogicalQuery lq_proj;
  lq_proj.tree.root = std::move(distinct_root);
  lq_proj.base_tables = {{"sa", "su_wide_a"}, {"sb", "su_wide_b"}};
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, proj_res,
                        Optimizer::OptimizeLogical(std::move(lq_proj), ctx));
  const auto proj_rows = DrainLogicalPlan(proj_res.plan, ctx);

  LogicalQuery lq_bare;
  lq_bare.tree.root = std::move(bare_union);
  lq_bare.base_tables = {{"sa", "su_wide_a"}, {"sb", "su_wide_b"}};
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, bare_res,
                        Optimizer::OptimizeLogical(std::move(lq_bare), ctx));
  const auto bare_rows = DrainLogicalPlan(bare_res.plan, ctx);

  EXPECT_LE(max_scan_cols(proj_res.plan), 3U) << *proj_res.plan;
  EXPECT_EQ(proj_rows.size(), 30U);
  EXPECT_EQ(max_scan_cols(bare_res.plan), 8U) << *bare_res.plan;
  EXPECT_EQ(bare_rows.size(), 60U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest,
       HoistImplicitCsePreStage1bMultiTableJoinPrunesColumnsAndPushesDisj) {
  {
    TransactionContext setup = rs_->BeginContext();
    const Schema fact_sc(
        "cse_mt_fact",
        {Column("id", ValueType::kInt64), Column("dk", ValueType::kInt64),
         Column("a", ValueType::kInt64), Column("p1", ValueType::kInt64),
         Column("p2", ValueType::kInt64), Column("p3", ValueType::kInt64),
         Column("p4", ValueType::kInt64)});
    const Schema dim_sc(
        "cse_mt_dim",
        {Column("id", ValueType::kInt64), Column("dk", ValueType::kInt64),
         Column("tag", ValueType::kInt64), Column("q1", ValueType::kInt64),
         Column("q2", ValueType::kInt64), Column("q3", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, ft, rs_->CreateTable(setup, fact_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, dt, rs_->CreateTable(setup, dim_sc));
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(
          ft.Insert(setup.txn_,
                    Row({Value(i), Value(i % 20), Value(i % 10), Value(i),
                         Value(i + 1), Value(i + 2), Value(i + 3)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          dt.Insert(setup.txn_, Row({Value(1000 + i), Value(i), Value(i * 10),
                                     Value(i), Value(i + 1), Value(i + 2)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cse_mt_fact"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(st_ctx, "cse_mt_dim"));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }

  auto make_branch = [](const std::string& fa, const std::string& da,
                        int64_t filter_a) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(MakeScanNode(fa));
    jkids.push_back(MakeScanNode(da));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp(fa + ".dk"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp(da + ".dk"))},
        std::move(jkids), {fa, da});
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(fa + ".a"), BinaryOperation::kEquals,
                ConstantValueExp(Value(filter_a)))},
        std::move(join));
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("fid", ColumnValueExp(fa + ".id")),
                            NamedExpression("did", ColumnValueExp(da + ".id")),
                            NamedExpression("tag",
                                            ColumnValueExp(da + ".tag"))}},
        std::move(sel));
    return normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        std::move(proj));
  };

  std::vector<std::unique_ptr<normalize::LogicalNode>> ukids;
  ukids.push_back(make_branch("f1", "d1", 1));
  ukids.push_back(make_branch("f2", "d2", 2));
  auto root = normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation =
                                      cascades::LogicalOperator::kUnionAll},
      std::move(ukids), {"d1", "d2", "f1", "f2"});

  TransactionContext ctx = rs_->BeginContext();
  LogicalQuery lq;
  lq.tree.root = std::move(root);
  lq.base_tables = {{"f1", "cse_mt_fact"},
                    {"d1", "cse_mt_dim"},
                    {"f2", "cse_mt_fact"},
                    {"d2", "cse_mt_dim"}};

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                        Optimizer::OptimizeLogical(std::move(lq), ctx));
  const auto cse_stats = InspectSharedCtes(res.plan, ctx);
  const auto rows = DrainLogicalPlan(res.plan, ctx);

  size_t fact_max_cols = 0;
  size_t dim_max_cols = 0;
  bool fact_has_disj_filter = false;
  auto inspect_scans = [&](auto& self, const PlanBase* node) -> void {
    if (node == nullptr) {
      return;
    }
    if (const auto* fs = dynamic_cast<const FullScanPlan*>(node)) {
      const size_t cols = fs->GetSchema().ColumnCount();
      if (fs->GetSchema().Name() == "cse_mt_fact") {
        fact_max_cols = std::max(fact_max_cols, cols);
      } else if (fs->GetSchema().Name() == "cse_mt_dim") {
        dim_max_cols = std::max(dim_max_cols, cols);
      }
    }
    if (const auto* sp = dynamic_cast<const SelectionPlan*>(node)) {
      std::ostringstream oss;
      sp->Dump(oss, 0);
      const std::string w = oss.str();
      if (w.find(".a") != std::string::npos &&
          w.find("1") != std::string::npos &&
          w.find("2") != std::string::npos) {
        fact_has_disj_filter = true;
      }
    }
    for (const PlanBase* ch : node->PlanChildren()) {
      self(self, ch);
    }
  };
  inspect_scans(inspect_scans, res.plan.get());

  EXPECT_EQ(cse_stats.shared_state_count, 1U) << *res.plan;
  EXPECT_EQ(cse_stats.materialize_stages, 1U) << *res.plan;
  EXPECT_GT(fact_max_cols, 0U) << *res.plan;
  EXPECT_LE(fact_max_cols, 3U) << *res.plan;
  EXPECT_GT(dim_max_cols, 0U) << *res.plan;
  EXPECT_LE(dim_max_cols, 3U) << *res.plan;
  EXPECT_TRUE(fact_has_disj_filter) << *res.plan;
  EXPECT_EQ(rows.size(), 60U);

  // Safety guards: volatile RAND() and throwing division in join predicate
  // must NOT hoist into a shared CTE.
  auto make_guarded_lq = [&](bool use_volatile, bool use_throwing,
                             bool use_sample) {
    LogicalQuery glq;
    auto mk = [&](const std::string& fa, const std::string& da) {
      std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
      auto fscan = MakeScanNode(fa);
      if (use_sample) {
        TableSampleSpec spec;
        spec.method = TableSampleMethod::kBernoulli;
        spec.unit = TableSampleUnit::kPercent;
        spec.size = ConstantValueExp(Value(100.0));
        glq.samples.emplace(fa, std::move(spec));
        fscan = normalize::MakeUnaryLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSample, .table = fa},
            std::move(fscan));
        fscan->sample_barrier = true;
      }
      jkids.push_back(std::move(fscan));
      jkids.push_back(MakeScanNode(da));
      Expression pred = BinaryExpressionExp(ColumnValueExp(fa + ".dk"),
                                            BinaryOperation::kEquals,
                                            ColumnValueExp(da + ".dk"));
      if (use_volatile) {
        pred = BinaryExpressionExp(
            std::move(pred), BinaryOperation::kAnd,
            BinaryExpressionExp(FunctionCallExp("RAND", {}),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(0.0))));
      } else if (use_throwing) {
        pred = BinaryExpressionExp(
            std::move(pred), BinaryOperation::kAnd,
            BinaryExpressionExp(
                BinaryExpressionExp(
                    ConstantValueExp(Value(int64_t{10})),
                    BinaryOperation::kDivide,
                    BinaryExpressionExp(ColumnValueExp(fa + ".dk"),
                                        BinaryOperation::kAdd,
                                        ConstantValueExp(Value(int64_t{1})))),
                BinaryOperation::kGreaterThanEquals,
                ConstantValueExp(Value(int64_t{0}))));
      }
      auto join = normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kJoin, .predicate = pred},
          std::move(jkids), {fa, da});
      return normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kProjection,
              .target_list = {NamedExpression("fid",
                                              ColumnValueExp(fa + ".id")),
                              NamedExpression("tag",
                                              ColumnValueExp(da + ".tag"))}},
          std::move(join));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(mk("f1", "d1"));
    kids.push_back(mk("f2", "d2"));
    glq.tree.root = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kUnionAll},
        std::move(kids), {"d1", "d2", "f1", "f2"});
    glq.base_tables = {{"f1", "cse_mt_fact"},
                       {"d1", "cse_mt_dim"},
                       {"f2", "cse_mt_fact"},
                       {"d2", "cse_mt_dim"}};
    return glq;
  };

  for (const auto& [v, t, s] : std::vector<std::tuple<bool, bool, bool>>{
           {true, false, false}, {false, true, false}, {false, false, true}}) {
    auto gres_or = Optimizer::OptimizeLogical(make_guarded_lq(v, t, s), ctx);
    ASSERT_TRUE(gres_or.HasValue())
        << "v=" << v << " t=" << t << " s=" << s
        << " status=" << ToString(gres_or.GetStatus()) << " "
        << gres_or.GetStatus().GetMessage();
    auto gres = gres_or.MoveValue();
    const auto gstats = InspectSharedCtes(gres.plan, ctx);
    EXPECT_EQ(gstats.shared_state_count, 0U) << *gres.plan;
    EXPECT_EQ(DrainLogicalPlan(gres.plan, ctx).size(), 600U);
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(OptimizerTest, TryDecorrelateDoesNotDowngradeNotNullCompositeNotIn) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp05_a (id INT64 PRIMARY KEY, s STRUCT<x "
                    "INT64> NOT NULL);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp05_b (id INT64 PRIMARY KEY, s STRUCT<x "
                    "INT64> NOT NULL);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp05_a VALUES (1, STRUCT(1 AS x));");
  (void)ExecSqlRows(
      *rs_, "INSERT INTO cp05_b VALUES (1, STRUCT(CAST(NULL AS INT64) AS x));");

  const auto sel =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT ON (id) id FROM cp05_a "
                  "WHERE cp05_a.s NOT IN (SELECT cp05_b.s FROM cp05_b);");
  (void)ExecSqlRows(*rs_,
                    "DELETE FROM cp05_a "
                    "WHERE cp05_a.s NOT IN (SELECT cp05_b.s FROM cp05_b);");
  const auto cnt = ExecSqlRows(*rs_, "SELECT COUNT(*) FROM cp05_a;");

  EXPECT_TRUE(sel.empty());
  ASSERT_EQ(cnt.size(), 1U);
  EXPECT_EQ(cnt[0][0], Value(int64_t{1}));

  (void)ExecSqlRows(
      *rs_,
      "CREATE TABLE cp05_aa (id INT64 PRIMARY KEY, a ARRAY<INT64> NOT NULL);");
  (void)ExecSqlRows(
      *rs_,
      "CREATE TABLE cp05_bb (id INT64 PRIMARY KEY, a ARRAY<INT64> NOT NULL);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp05_aa VALUES (1, [1, 2]);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp05_bb VALUES (1, [1, NULL]);");

  const auto arr_sel =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT ON (id) id FROM cp05_aa "
                  "WHERE cp05_aa.a NOT IN (SELECT cp05_bb.a FROM cp05_bb);");
  (void)ExecSqlRows(*rs_,
                    "DELETE FROM cp05_aa "
                    "WHERE cp05_aa.a NOT IN (SELECT cp05_bb.a FROM cp05_bb);");
  const auto arr_cnt = ExecSqlRows(*rs_, "SELECT COUNT(*) FROM cp05_aa;");

  EXPECT_TRUE(arr_sel.empty());
  ASSERT_EQ(arr_cnt.size(), 1U);
  EXPECT_EQ(arr_cnt[0][0], Value(int64_t{1}));

  // Per SQL 3VL, STRUCT(1, 2) = STRUCT(3, NULL) is FALSE (not UNKNOWN), so
  // NOT IN succeeds and deletes that row.
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp05_pa (id INT64 PRIMARY KEY, "
                    "s STRUCT<x INT64, y INT64> NOT NULL);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp05_pb (id INT64 PRIMARY KEY, "
                    "s STRUCT<x INT64, y INT64> NOT NULL);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO cp05_pa VALUES (1, STRUCT(1 AS x, 2 AS y));");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO cp05_pb VALUES (1, STRUCT(3 AS x, CAST(NULL AS INT64) AS "
      "y));");
  (void)ExecSqlRows(*rs_,
                    "DELETE FROM cp05_pa "
                    "WHERE cp05_pa.s NOT IN (SELECT cp05_pb.s FROM cp05_pb);");
  const auto pcnt = ExecSqlRows(*rs_, "SELECT COUNT(*) FROM cp05_pa;");
  ASSERT_EQ(pcnt.size(), 1U);
  EXPECT_EQ(pcnt[0][0], Value(int64_t{0}));
}

TEST_F(OptimizerTest, SamePhysicalJoinColTypeChecksNestedComposites) {
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp06_si (id INT64 PRIMARY KEY, s STRUCT<x INT64>);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp06_sd (id INT64 PRIMARY KEY, s STRUCT<x DOUBLE>);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp06_s2 (id INT64 PRIMARY KEY, "
                    "s STRUCT<x INT64, y INT64>);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp06_si VALUES (1, STRUCT(1 AS x));");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp06_sd VALUES (1, STRUCT(1.0 AS x));");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO cp06_s2 VALUES (1, STRUCT(1 AS x, 2 AS y));");

  // Mixed STRUCT<INT64> vs STRUCT<DOUBLE> must NOT be decorrelated into a
  // direct equi-key semi-join in QueryData's TryDecorrelate; nested 3VL must
  // match (1) = (1.0).
  const auto plan_sd =
      ExecSqlExplain(*rs_,
                     "EXPLAIN SELECT DISTINCT ON (a.id) a.id FROM cp06_si a "
                     "WHERE EXISTS (SELECT 1 FROM cp06_sd b WHERE a.s = b.s);");
  const auto rows_sd =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT ON (a.id) a.id FROM cp06_si a "
                  "WHERE EXISTS (SELECT 1 FROM cp06_sd b WHERE a.s = b.s);");
  EXPECT_EQ(plan_sd.find("SemiHashJoin"), std::string::npos) << plan_sd;
  ASSERT_EQ(rows_sd.size(), 1U);
  EXPECT_EQ(rows_sd[0][0], Value(int64_t{1}));

  // Direct IN subquery on mismatched STRUCT<INT64> vs STRUCT<DOUBLE> via
  // QueryData must not be decorrelated into a HashJoin by TryDecorrelate.
  {
    TransactionContext ctx = rs_->BeginContext();
    auto sub = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression("", ColumnValueExp(ColumnName("cp06_sd", "s")))},
        std::vector<std::string>{"cp06_sd"}, nullptr);
    QueryData qd{
        {"cp06_si"},
        QueryExpressionExp(std::move(sub),
                           ColumnValueExp(ColumnName("cp06_si", "s")),
                           /*exists=*/false, /*negated=*/false),
        {NamedExpression("id", ColumnValueExp(ColumnName("cp06_si", "id")))}};
    ASSERT_SUCCESS(qd.Rewrite(ctx));
    auto plan_or = Optimizer::Optimize(qd, ctx);
    ASSERT_TRUE(plan_or.HasValue()) << plan_or.GetStatus().GetMessage();
    std::ostringstream os;
    plan_or.Value()->Dump(os, 0);
    EXPECT_EQ(os.str().find("HashJoin"), std::string::npos) << os.str();
    EXPECT_EQ(os.str().find("Semi"), std::string::npos) << os.str();
    ASSERT_SUCCESS(ctx.Abort());
  }

  // Mismatched arity STRUCT must not decorrelate into a direct semi-join.
  const auto plan_s2 =
      ExecSqlExplain(*rs_,
                     "EXPLAIN SELECT DISTINCT ON (a.id) a.id FROM cp06_si a "
                     "WHERE EXISTS (SELECT 1 FROM cp06_s2 b WHERE a.s = b.s);");
  EXPECT_EQ(plan_s2.find("SemiHashJoin"), std::string::npos) << plan_s2;
  EXPECT_NE(ExecSqlStatus(*rs_,
                          "SELECT DISTINCT ON (a.id) a.id FROM cp06_si a "
                          "WHERE EXISTS (SELECT 1 FROM cp06_s2 b "
                          "WHERE a.s = b.s);"),
            Status::kSuccess);

  // Nested und:ci collation inside STRUCT must not decorrelate into a direct
  // semi-join.
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp06_ci1 (id INT64 PRIMARY KEY, "
                    "s STRUCT<c STRING COLLATE 'und:ci'>);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp06_ci2 (id INT64 PRIMARY KEY, "
                    "s STRUCT<c STRING COLLATE 'und:ci'>);");
  (void)ExecSqlRows(
      *rs_, "INSERT INTO cp06_ci1 VALUES (1, STRUCT(COLLATE('a', 'und:ci')));");
  (void)ExecSqlRows(
      *rs_, "INSERT INTO cp06_ci2 VALUES (1, STRUCT(COLLATE('A', 'und:ci')));");
  const auto plan_ci = ExecSqlExplain(
      *rs_,
      "EXPLAIN SELECT DISTINCT ON (a.id) a.id FROM cp06_ci1 a "
      "WHERE EXISTS (SELECT 1 FROM cp06_ci2 b WHERE a.s = b.s);");
  EXPECT_EQ(plan_ci.find("SemiHashJoin"), std::string::npos) << plan_ci;

  // Mismatched ARRAY element types must not decorrelate into a direct
  // semi-join.
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp06_ai (id INT64 PRIMARY KEY, a ARRAY<INT64>);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp06_ad (id INT64 PRIMARY KEY, a ARRAY<DOUBLE>);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp06_ai VALUES (1, [1]);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp06_ad VALUES (1, [1.0]);");
  const auto plan_ad =
      ExecSqlExplain(*rs_,
                     "EXPLAIN SELECT DISTINCT ON (a.id) a.id FROM cp06_ai a "
                     "WHERE EXISTS (SELECT 1 FROM cp06_ad b WHERE a.a = b.a);");
  EXPECT_EQ(plan_ad.find("SemiHashJoin"), std::string::npos) << plan_ad;
}

TEST_F(OptimizerTest, CheckJoinEmptyPreservesThrowingSiblingSubquery) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp10_a (x INT64, CHECK (x > 10));");
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp10_b (x INT64, CHECK (x < 5));");
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp10_c (z INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp10_a VALUES (20);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp10_b VALUES (1);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp10_c VALUES (1);");

  const std::string throws_sql =
      "SELECT * FROM cp10_a a JOIN cp10_b b ON a.x = b.x "
      "JOIN (SELECT 1 / 0 AS z) sub ON a.x = sub.z;";
  EXPECT_NE(ExecSqlStatus(*rs_, throws_sql), Status::kSuccess)
      << ExecSqlExplain(*rs_, "EXPLAIN " + throws_sql);

  const std::string safe_sql =
      "SELECT * FROM cp10_a a JOIN cp10_b b ON a.x = b.x "
      "JOIN cp10_c c ON a.x = c.z;";
  EXPECT_TRUE(ExecSqlRows(*rs_, safe_sql).empty());
  EXPECT_NE(ExecSqlExplain(*rs_, "EXPLAIN " + safe_sql).find("EmptyResult"),
            std::string::npos);
}

TEST_F(OptimizerTest, CheckPropagationSargDomainAndSelectionCrossJoin) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp20_hi (x INT64, CHECK (x > 10));");
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp20_lo (x INT64, CHECK (x < 5));");
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp20_u1 (x UINT64, CHECK (x > 10));");
  (void)ExecSqlRows(*rs_, "CREATE TABLE cp20_u2 (x UINT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp20_hi VALUES (20);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp20_lo VALUES (1);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp20_u1 VALUES (20);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp20_u2 VALUES (2), (20);");

  // Top-level Selection -> CrossJoin must collect eq_pairs and fold even when
  // cross_to_inner_with_predicate (simplify_selections_and_joins) is disabled.
  {
    TransactionContext ctx = rs_->BeginContext();
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "cp20_hi"},
        {}, {"a"}));
    kids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "cp20_lo"},
        {}, {"b"}));
    auto cross = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kCrossJoin},
        std::move(kids), {"a", "b"});
    LogicalQuery lq;
    lq.tree.root = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("a", "x")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("b", "x")))},
        std::move(cross));
    lq.base_tables = {{"a", "cp20_hi"}, {"b", "cp20_lo"}};
    OptimizerOptions opts = OptimizerOptions::Default();
    opts.disabled_rbo_passes.insert("simplify_selections_and_joins");
    auto res = Optimizer::OptimizeLogical(std::move(lq), ctx, opts);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus().GetMessage();
    std::ostringstream os;
    res.Value().plan->Dump(os, 0);
    EXPECT_NE(os.str().find("Empty"), std::string::npos) << os.str();
    EXPECT_TRUE(DrainLogicalPlan(res.Value().plan, ctx).empty());
    ASSERT_SUCCESS(ctx.Abort());
  }

  // Comma-join SQL also folds and UINT64 join returns exact rows without
  // invalid signed-literal propagation.
  EXPECT_TRUE(
      ExecSqlRows(*rs_, "SELECT * FROM cp20_hi a, cp20_lo b WHERE a.x = b.x;")
          .empty());
  const auto urows = ExecSqlRows(
      *rs_, "SELECT a.x FROM cp20_u1 a JOIN cp20_u2 b ON a.x = b.x;");
  ASSERT_EQ(urows.size(), 1U);
  EXPECT_EQ(urows[0][0].value.int_value, 20);
}

TEST_F(OptimizerTest, TryDecorrelateGuardsPositiveExistsResidualNoThrow) {
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp21_o (id INT64 PRIMARY KEY, k INT64, x INT64);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE cp21_i (id INT64 PRIMARY KEY, k INT64, y INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp21_o VALUES (1, 1, 5), (2, 2, 5);");
  (void)ExecSqlRows(*rs_, "INSERT INTO cp21_i VALUES (1, 1, 3), (2, 2, 5);");

  const std::string unsafe_sql =
      "SELECT DISTINCT ON (o.id) o.id FROM cp21_o o "
      "WHERE EXISTS (SELECT 1 FROM cp21_i i "
      "WHERE i.k = o.k AND 1 / (o.x - i.y) > 0);";
  const std::string unsafe_plan = ExecSqlExplain(*rs_, "EXPLAIN " + unsafe_sql);
  EXPECT_EQ(unsafe_plan.find("SemiHashJoin"), std::string::npos) << unsafe_plan;

  const std::string safe_sql =
      "SELECT DISTINCT ON (o.id) o.id FROM cp21_o o "
      "WHERE EXISTS (SELECT 1 FROM cp21_i i "
      "WHERE i.k = o.k AND o.x > i.y);";
  const auto safe_rows = ExecSqlRows(*rs_, safe_sql);
  const std::string safe_plan = ExecSqlExplain(*rs_, "EXPLAIN " + safe_sql);
  ASSERT_EQ(safe_rows.size(), 1U);
  EXPECT_EQ(safe_rows[0][0], Value(int64_t{1}));
  EXPECT_NE(safe_plan.find("SemiHashJoin"), std::string::npos) << safe_plan;
}

TEST_F(OptimizerTest, DphypCeCoversRightOuterMixedInnerEcDedupAndQueryData) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp09_a (id INT64 PRIMARY KEY, k INT64, "
                    "m INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp09_b (id INT64 PRIMARY KEY, k INT64, "
                    "m INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cp09_c (id INT64 PRIMARY KEY, k INT64, "
                    "m INT64);");
  for (int i = 1; i <= 20; ++i) {
    (void)ExecSqlRows(*rs_, "INSERT INTO cp09_a VALUES (" + std::to_string(i) +
                                ", " + std::to_string(i) + ", " +
                                std::to_string(i % 2) + ");");
  }
  for (int i = 1; i <= 20; ++i) {
    (void)ExecSqlRows(*rs_, "INSERT INTO cp09_b VALUES (" + std::to_string(i) +
                                ", " + std::to_string(i * 2) + ", " +
                                std::to_string(i % 2) + ");");
    (void)ExecSqlRows(*rs_, "INSERT INTO cp09_c VALUES (" + std::to_string(i) +
                                ", " + std::to_string(i) + ", " +
                                std::to_string(i % 2) + ");");
  }
  (void)ExecSqlRows(*rs_, "ANALYZE cp09_a;");
  (void)ExecSqlRows(*rs_, "ANALYZE cp09_b;");
  (void)ExecSqlRows(*rs_, "ANALYZE cp09_c;");

  // 1. RIGHT OUTER JOIN inside a mixed block with normalize_right_outer_join
  // disabled (and enabled) executes cleanly with matching row counts.
  {
    TransactionContext ctx = rs_->BeginContext();
    auto mk_scan = [](const char* alias, const char* tbl) {
      return normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kScan, .table = tbl},
          {}, {alias});
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> rkids;
    rkids.push_back(mk_scan("a", "cp09_a"));
    rkids.push_back(mk_scan("b", "cp09_b"));
    auto roj = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kOuterJoin,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("b", "k"))),
            .join_type = 1},
        std::move(rkids), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> tkids;
    tkids.push_back(std::move(roj));
    tkids.push_back(mk_scan("c", "cp09_c"));
    auto top = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("b", "k")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("c", "k"))),
            .join_type = 0},
        std::move(tkids), {"a", "b", "c"});
    LogicalQuery lq;
    lq.tree.root = std::move(top);
    lq.base_tables = {{"a", "cp09_a"}, {"b", "cp09_b"}, {"c", "cp09_c"}};
    OptimizerOptions opts = OptimizerOptions::Default();
    opts.disabled_rbo_passes.insert("normalize_right_outer_join");
    opts.disabled_rbo_passes.insert("outer_join_reduce_tree");
    std::set<std::vector<std::string>> seen_oracle_sets;
    opts.cardinality_oracle =
        [&](const std::vector<std::string>& rels) -> std::optional<double> {
      seen_oracle_sets.insert(rels);
      return std::nullopt;
    };
    auto res = Optimizer::OptimizeLogical(std::move(lq), ctx, opts);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus().GetMessage();
    EXPECT_EQ(DrainLogicalPlan(res.Value().plan, ctx).size(), 10U);
    EXPECT_TRUE(seen_oracle_sets.contains({"a", "b"}));
    EXPECT_TRUE(seen_oracle_sets.contains({"a", "b", "c"}) ||
                seen_oracle_sets.contains({"b", "c"}));
    ASSERT_SUCCESS(ctx.Abort());
  }

  // 2. Multi-equality redundant non-inner edge (`a.k = c.k AND b.k = c.k` and
  // duplicate `a.k = b.k AND a.k = b.k`) runs through EC dedup cleanly.
  const auto dup_rows =
      ExecSqlRows(*rs_,
                  "SELECT COUNT(*) FROM cp09_a a JOIN cp09_b b ON a.k = b.k "
                  "LEFT JOIN cp09_c c ON a.k = c.k AND b.k = c.k;");
  ASSERT_EQ(dup_rows.size(), 1U);
  EXPECT_EQ(dup_rows[0][0], Value(int64_t{10}));

  // 3. Optimize(QueryData) outer-join + EXISTS paths install DPhyp CE and
  // return exact results.
  const auto qd_right = ExecSqlRows(
      *rs_,
      "SELECT DISTINCT ON (b.id) b.id FROM cp09_a a "
      "RIGHT JOIN cp09_b b ON a.k = b.k JOIN cp09_c c ON b.k = c.k;");
  EXPECT_EQ(qd_right.size(), 10U);
  const auto qd_exists =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT ON (a.id) a.id FROM cp09_a a "
                  "WHERE EXISTS (SELECT 1 FROM cp09_b b WHERE b.k = a.k);");
  EXPECT_EQ(qd_exists.size(), 10U);
}

TEST_F(OptimizerTest, DphypCePreservesOuterMixedInnerAndApplyEdgeUnderApply) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE c2p5_a (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE c2p5_b (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE c2p5_c (id INT64 PRIMARY KEY, k INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE c2p5_d (id INT64 PRIMARY KEY, k INT64);");
  for (int i = 1; i <= 20; ++i) {
    const std::string si = std::to_string(i);
    (void)ExecSqlRows(*rs_,
                      "INSERT INTO c2p5_a VALUES (" + si + ", " + si + ");");
    (void)ExecSqlRows(*rs_, "INSERT INTO c2p5_b VALUES (" + si + ", " +
                                std::to_string(i * 2) + ");");
    (void)ExecSqlRows(*rs_,
                      "INSERT INTO c2p5_c VALUES (" + si + ", " + si + ");");
    (void)ExecSqlRows(*rs_, "INSERT INTO c2p5_d VALUES (" + si + ", " +
                                std::to_string(i * 2) + ");");
  }
  (void)ExecSqlRows(*rs_, "ANALYZE c2p5_a;");
  (void)ExecSqlRows(*rs_, "ANALYZE c2p5_b;");
  (void)ExecSqlRows(*rs_, "ANALYZE c2p5_c;");
  (void)ExecSqlRows(*rs_, "ANALYZE c2p5_d;");

  // Residual kApply(kSemi) over (a LEFT JOIN b) INNER JOIN c must NOT suppress
  // mixed_inner_conjs on the outer child `kids[0]`, and must register the
  // base-rel-closed kApply semi edge into non_inner_ce_joins.
  {
    TransactionContext ctx = rs_->BeginContext();
    auto mk_scan = [](const char* alias, const char* tbl) {
      return normalize::MakeLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kScan, .table = tbl},
          {}, {alias});
    };
    auto eq = [](const char* r1, const char* c1, const char* r2,
                 const char* c2) {
      return BinaryExpressionExp(ColumnValueExp(ColumnName(r1, c1)),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName(r2, c2)));
    };
    std::vector<std::unique_ptr<normalize::LogicalNode>> lkids;
    lkids.push_back(mk_scan("a", "c2p5_a"));
    lkids.push_back(mk_scan("b", "c2p5_b"));
    auto loj = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kOuterJoin,
            .predicate = eq("a", "k", "b", "k"),
            .join_type = 0},
        std::move(lkids), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> ikids;
    ikids.push_back(std::move(loj));
    ikids.push_back(mk_scan("c", "c2p5_c"));
    auto inner = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = eq("a", "k", "c", "k"),
            .join_type = 0},
        std::move(ikids), {"a", "b", "c"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> akids;
    akids.push_back(std::move(inner));
    akids.push_back(mk_scan("d", "c2p5_d"));
    auto apply = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kApply,
            .table = "c2p5_d",
            .predicate = eq("a", "k", "d", "k"),
            .join_type = static_cast<uint8_t>(JoinKind::kSemi),
            .correlated_columns = {ColumnName("a", "k")}},
        std::move(akids), {"a", "b", "c", "d"});

    LogicalQuery lq;
    lq.tree.root = std::move(apply);
    lq.base_tables = {
        {"a", "c2p5_a"}, {"b", "c2p5_b"}, {"c", "c2p5_c"}, {"d", "c2p5_d"}};
    OptimizerOptions opts = OptimizerOptions::Default();
    opts.disabled_rbo_passes.insert("apply_decorrelate");
    opts.disabled_rbo_passes.insert("outer_join_reduce_tree");
    std::set<std::vector<std::string>> seen_oracle;
    opts.cardinality_oracle =
        [&](const std::vector<std::string>& rels) -> std::optional<double> {
      seen_oracle.insert(rels);
      return std::nullopt;
    };

    auto res = Optimizer::OptimizeLogical(std::move(lq), ctx, opts);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus().GetMessage();
    EXPECT_TRUE(seen_oracle.contains({"a", "b", "c"}))
        << "Expected mixed inner cut {a,b,c} under kApply kids[0] to query CE";
    ASSERT_SUCCESS(ctx.Abort());
  }

  // Also check Optimize(QueryData) with LEFT+INNER join and EXISTS subquery.
  const auto qd_rows =
      ExecSqlRows(*rs_,
                  "SELECT DISTINCT ON (a.id) a.id FROM c2p5_a a "
                  "LEFT JOIN c2p5_b b ON a.k = b.k JOIN c2p5_c c ON a.k = c.k "
                  "WHERE EXISTS (SELECT 1 FROM c2p5_d d WHERE d.k = a.k);");
  EXPECT_EQ(qd_rows.size(), 10U);
}

TEST(SamePhysicalJoinColumnTest, ScalarsCollationsAndComposites) {
  Column i64("x", ValueType::kInt64);
  Column i32("x", ValueType::kInt64);
  i32.SetIntegerBits(32);
  Column u64("x", ValueType::kInt64);
  u64.SetUnsigned(true);
  Column bcol("x", ValueType::kInt64);
  bcol.SetBool(true);
  Column s_bin("s", ValueType::kVarChar);
  Column s_ci("s", ValueType::kVarChar);
  s_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  auto mk_struct = [](std::vector<Column> fields) {
    Column c("st", ValueType::kStruct);
    EXPECT_EQ(c.SetNestedColumns(std::move(fields)), Status::kSuccess);
    return c;
  };
  auto mk_array = [](Column elem) {
    Column c("ar", ValueType::kArray);
    EXPECT_EQ(c.SetNestedColumns({std::move(elem)}), Status::kSuccess);
    return c;
  };

  EXPECT_TRUE(SamePhysicalJoinColumn(i64, i64));
  EXPECT_TRUE(SamePhysicalJoinColumn(i64, i32));
  EXPECT_FALSE(SamePhysicalJoinColumn(i64, u64));
  EXPECT_FALSE(SamePhysicalJoinColumn(i64, bcol));
  EXPECT_FALSE(SamePhysicalJoinColumn(i64, i64, /*depth=*/-1));
  EXPECT_FALSE(SamePhysicalJoinColumn(
      i64, i64, /*depth=*/static_cast<int>(Column::kMaxNestingDepth) + 1));

  EXPECT_TRUE(SamePhysicalJoinColumn(s_ci, s_ci));
  EXPECT_FALSE(SamePhysicalJoinColumn(s_bin, s_ci));
  EXPECT_TRUE(SamePhysicalJoinColumn(s_bin, s_ci, /*depth=*/0, /*nested=*/false,
                                     /*require_equal_top_collation=*/false));

  EXPECT_TRUE(SamePhysicalJoinColumn(mk_struct({i64}), mk_struct({i64})));
  EXPECT_FALSE(SamePhysicalJoinColumn(mk_struct({i64}), mk_struct({i32})));
  EXPECT_FALSE(
      SamePhysicalJoinColumn(mk_struct({i64}), mk_struct({i64, s_bin})));
  EXPECT_FALSE(SamePhysicalJoinColumn(mk_struct({s_ci}), mk_struct({s_ci})));
  EXPECT_FALSE(SamePhysicalJoinColumn(mk_struct({s_bin}), mk_struct({s_ci}),
                                      /*depth=*/0, /*nested=*/false,
                                      /*require_equal_top_collation=*/false));
  Column i64_elem("", ValueType::kInt64);
  Column i32_elem("", ValueType::kInt64);
  i32_elem.SetIntegerBits(32);
  EXPECT_FALSE(SamePhysicalJoinColumn(mk_array(i32_elem), mk_array(i64_elem)));
  EXPECT_TRUE(SamePhysicalJoinColumn(mk_array(i64_elem), mk_array(i64_elem)));
}

TEST_F(OptimizerTest, UncorrelatedScalarSubqueryBetweenPushdownAndErrors) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE u14_empty (d_sk INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE u14_fact (d_sk INT64, v INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE u14_dim (d_sk INT64, m INT64, "
                    "dt INT64);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO u14_dim VALUES "
                    "(1, 10, 100), (2, 11, 200), (3, 15, 200), "
                    "(4, 12, 300), (5, NULL, 400);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO u14_fact VALUES (1, 5), (2, 7), (4, 11), "
                    "(5, 13);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE u14_ovf (m INT64, dt INT64);");
  (void)ExecSqlRows(*rs_,
                    "INSERT INTO u14_ovf VALUES (9223372036854775807, 1);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE u14_nomatch (d_sk INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO u14_nomatch VALUES (999, 1);");

  auto explain_sql = [&](const std::string& sql) -> std::string {
    std::string out;
    for (const Row& r : ExecSqlRows(*rs_, "EXPLAIN " + sql)) {
      if (r.Size() > 0 && !r[0].IsNull()) {
        out += r[0].AsString() + "\n";
      }
    }
    return out;
  };
  auto run_status = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = rs_->BeginContext();
    SqlEngine engine(*rs_);
    auto res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      std::string msg = engine.LastError().empty()
                            ? std::string(ToString(res.GetStatus().GetCode()))
                            : engine.LastError();
      (void)ctx.Abort();
      return msg;
    }
    Row r;
    while (res.Value().Next(&r)) {
    }
    const Status st = res.Value().GetStatus();
    (void)ctx.Abort();
    return st.ok() ? std::string{} : std::string(st.GetMessage());
  };

  // q58 shape: BETWEEN (SELECT m ...) AND (SELECT m + 2 ...) eliminates
  // SCALAR_SUBQUERY and returns exact grouped sum (d_sk=1,2,4 -> m=10,11,12).
  const std::string q_ok =
      "SELECT f.d_sk, SUM(f.v) FROM u14_fact f, u14_dim d "
      "WHERE f.d_sk = d.d_sk "
      "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 100) "
      "            AND (SELECT m + 2 FROM u14_dim WHERE dt = 100) "
      "GROUP BY f.d_sk ORDER BY f.d_sk;";
  const std::string plan_ok = explain_sql(q_ok);
  EXPECT_EQ(plan_ok.find("SCALAR_SUBQUERY("), std::string::npos) << plan_ok;
  const auto rows_ok = ExecSqlRows(*rs_, q_ok);
  ASSERT_EQ(rows_ok.size(), 3U);
  EXPECT_EQ(rows_ok[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows_ok[0][1], Value(int64_t{5}));
  EXPECT_EQ(rows_ok[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows_ok[1][1], Value(int64_t{7}));
  EXPECT_EQ(rows_ok[2][0], Value(int64_t{4}));
  EXPECT_EQ(rows_ok[2][1], Value(int64_t{11}));

  // 0-row scalar subquery -> empty result, no error.
  EXPECT_TRUE(
      ExecSqlRows(*rs_,
                  "SELECT f.d_sk, SUM(f.v) FROM u14_fact f, u14_dim d "
                  "WHERE f.d_sk = d.d_sk "
                  "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 999) "
                  "            AND (SELECT m + 2 FROM u14_dim WHERE dt = 999) "
                  "GROUP BY f.d_sk;")
          .empty());

  // Multi-row scalar subquery: empty fact and non-matching fact produce 0 rows
  // without raising; matching fact raises cardinality error.
  EXPECT_TRUE(
      run_status("SELECT f.d_sk, SUM(f.v) FROM u14_empty f, u14_dim d "
                 "WHERE f.d_sk = d.d_sk "
                 "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 200) "
                 "            AND (SELECT m + 2 FROM u14_dim WHERE dt = 100) "
                 "GROUP BY f.d_sk;")
          .empty());
  EXPECT_TRUE(
      run_status("SELECT f.d_sk, SUM(f.v) FROM u14_nomatch f, u14_dim d "
                 "WHERE f.d_sk = d.d_sk "
                 "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 200) "
                 "            AND (SELECT m + 2 FROM u14_dim WHERE dt = 100) "
                 "GROUP BY f.d_sk;")
          .empty());
  const std::string multi_err = run_status(
      "SELECT f.d_sk, SUM(f.v) FROM u14_fact f, u14_dim d "
      "WHERE f.d_sk = d.d_sk "
      "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 200) "
      "            AND (SELECT m + 2 FROM u14_dim WHERE dt = 100) "
      "GROUP BY f.d_sk;");
  EXPECT_NE(multi_err.find("Scalar subquery produced more than one row"),
            std::string::npos)
      << multi_err;

  // Overflowing inner projection (INT64_MAX + 2): empty/unmatched fact does
  // not raise; matching fact raises overflow.
  EXPECT_TRUE(
      run_status("SELECT f.d_sk, SUM(f.v) FROM u14_empty f, u14_dim d "
                 "WHERE f.d_sk = d.d_sk "
                 "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 100) "
                 "            AND (SELECT m + 2 FROM u14_ovf WHERE dt = 1) "
                 "GROUP BY f.d_sk;")
          .empty());
  EXPECT_TRUE(
      run_status("SELECT f.d_sk, SUM(f.v) FROM u14_nomatch f, u14_dim d "
                 "WHERE f.d_sk = d.d_sk "
                 "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 100) "
                 "            AND (SELECT m + 2 FROM u14_ovf WHERE dt = 1) "
                 "GROUP BY f.d_sk;")
          .empty());
  EXPECT_FALSE(
      run_status("SELECT f.d_sk, SUM(f.v) FROM u14_fact f, u14_dim d "
                 "WHERE f.d_sk = d.d_sk "
                 "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 100) "
                 "            AND (SELECT m + 2 FROM u14_ovf WHERE dt = 1) "
                 "GROUP BY f.d_sk;")
          .empty());

  // Throwing inner WHERE with empty fact must not be pushed/raised.
  EXPECT_TRUE(
      run_status(
          "SELECT f.d_sk, SUM(f.v) FROM u14_empty f, u14_dim d "
          "WHERE f.d_sk = d.d_sk "
          "AND d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 100) "
          "            AND (SELECT m FROM u14_dim WHERE 1 / (dt - 100) > 0) "
          "GROUP BY f.d_sk;")
          .empty());

  // LEFT JOIN null-supplying side stays sound (returns exact rows, no error on
  // unmatched).
  EXPECT_TRUE(
      run_status(
          "SELECT f.d_sk FROM u14_nomatch f LEFT JOIN u14_dim d "
          "ON f.d_sk = d.d_sk "
          "WHERE d.m BETWEEN (SELECT m FROM u14_dim WHERE dt = 200) "
          "              AND (SELECT m + 2 FROM u14_dim WHERE dt = 100);")
          .empty());
}

namespace {
std::string PlanText(const Plan& plan) {
  std::ostringstream out;
  plan->Dump(out, 0);
  return out.str();
}

Expression Compare(const char* l_rel, const char* l_col, BinaryOperation op,
                   const char* r_rel, const char* r_col) {
  return BinaryExpressionExp(ColumnValueExp(ColumnName(l_rel, l_col)), op,
                             ColumnValueExp(ColumnName(r_rel, r_col)));
}

// `<probe> >= (SELECT m FROM <table>)`
Expression AtLeastScalarSubquery(const char* rel, const char* col,
                                 const std::string& table) {
  auto sub = std::make_shared<SelectStatement>();
  sub->SetSources({SelectSource(table, "")});
  sub->SetSelectList({NamedExpression("", ColumnValueExp(ColumnName("m")))});
  return BinaryExpressionExp(
      ColumnValueExp(ColumnName(rel, col)), BinaryOperation::kGreaterThanEquals,
      std::make_shared<QueryExpression>(std::move(sub), nullptr,
                                        /*exists=*/false, /*negated=*/false));
}
}  // namespace

TEST_F(OptimizerTest, ScalarSubqueryPushdownStopsAtThrowingAncestorPredicate) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE p15_f (k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE p15_b (k INT64, y INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE p15_dim (m INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p15_f VALUES (1, 1), (2, 2);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p15_b VALUES (1, 0), (2, 5);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p15_dim VALUES (2);");
  const auto plan_with = [&](bool left_join, bool throwing) {
    TransactionContext ctx = rs_->BeginContext();
    Expression on =
        Compare("p15_f", "k", BinaryOperation::kEquals, "p15_b", "k");
    if (throwing) {
      on = BinaryExpressionExp(
          on, BinaryOperation::kAnd,
          // Both relations, so an inner join keeps it as its predicate.
          BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp(ColumnName("p15_f", "v")),
                                  BinaryOperation::kDivide,
                                  ColumnValueExp(ColumnName("p15_b", "y"))),
              BinaryOperation::kGreaterThan,
              ConstantValueExp(Value(int64_t{0}))));
    }
    Expression where = AtLeastScalarSubquery("p15_f", "k", "p15_dim");
    if (!left_join) {
      where = BinaryExpressionExp(on, BinaryOperation::kAnd, where);
    }
    QueryData q{{"p15_f", "p15_b"},
                where,
                {NamedExpression("k", ColumnName("p15_f", "k"))}};
    if (left_join) {
      q.outer_joins_.push_back(QueryData::OuterJoinEdge{
          .right_index = 1, .join_kind = 0, .on_condition = on});
    }
    EXPECT_EQ(q.Rewrite(ctx), Status::kSuccess);
    auto plan = Optimizer::Optimize(q, ctx);
    EXPECT_TRUE(plan.HasValue());
    std::string text = plan.HasValue() ? PlanText(plan.Value()) : "";
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return text;
  };

  const std::string safe_left = plan_with(true, false);
  const std::string throwing_left = plan_with(true, true);
  const std::string safe_inner = plan_with(false, false);
  const std::string throwing_inner = plan_with(false, true);

  EXPECT_NE(safe_left.find("$usq_"), std::string::npos) << safe_left;
  EXPECT_EQ(throwing_left.find("$usq_"), std::string::npos) << throwing_left;
  EXPECT_NE(safe_inner.find("$usq_"), std::string::npos) << safe_inner;
  EXPECT_EQ(throwing_inner.find("$usq_"), std::string::npos) << throwing_inner;
}

TEST_F(OptimizerTest, ShadowedCteNamesNeverResolveToBaseTables) {
  (void)ExecSqlRows(*rs_, "CREATE TABLE p03_f (k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE p03_b (k INT64, v INT64);");
  (void)ExecSqlRows(*rs_, "CREATE TABLE p03_dim (m INT64);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p03_f VALUES (1, 1), (2, 2);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p03_b VALUES (1, 1), (2, 2);");
  (void)ExecSqlRows(*rs_, "INSERT INTO p03_dim VALUES (2);");
  const auto plan_with = [&](const Expression& predicate, bool shadowed) {
    TransactionContext ctx = rs_->BeginContext();
    QueryData q{
        {"p03_f", "p03_b"},
        BinaryExpressionExp(
            Compare("p03_f", "k", BinaryOperation::kEquals, "p03_b", "k"),
            BinaryOperation::kAnd, predicate),
        {NamedExpression("k", ColumnName("p03_f", "k"))}};
    if (shadowed) {
      q.shadowed_cte_names_.insert("p03_dim");
    }
    EXPECT_EQ(q.Rewrite(ctx), Status::kSuccess);
    auto plan = Optimizer::Optimize(q, ctx);
    EXPECT_TRUE(plan.HasValue());
    std::string text = plan.HasValue() ? PlanText(plan.Value()) : "";
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return text;
  };
  const Expression scalar = AtLeastScalarSubquery("p03_f", "k", "P03_Dim");
  auto exists_sub = std::make_shared<SelectStatement>();
  exists_sub->SetSources({SelectSource("P03_Dim", "x")});
  exists_sub->SetSelectList(
      {NamedExpression("", ConstantValueExp(Value(int64_t{1})))});
  exists_sub->SetWhereClause(
      Compare("x", "m", BinaryOperation::kEquals, "p03_f", "k"));
  const Expression exists = std::make_shared<QueryExpression>(
      std::move(exists_sub), nullptr, /*exists=*/true, /*negated=*/false);

  const std::string scalar_base = plan_with(scalar, false);
  const std::string scalar_cte = plan_with(scalar, true);
  const std::string exists_base = plan_with(exists, false);
  const std::string exists_cte = plan_with(exists, true);

  EXPECT_NE(scalar_base.find("$usq_"), std::string::npos) << scalar_base;
  EXPECT_EQ(scalar_cte.find("$usq_"), std::string::npos) << scalar_cte;
  EXPECT_NE(exists_base.find("$sub_"), std::string::npos) << exists_base;
  EXPECT_EQ(exists_cte.find("$sub_"), std::string::npos) << exists_cte;
}

TEST_F(OptimizerTest, MinMaxIndexWithConstantPrefixAndGroupKeyReordering) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE cmin_t (id INT64 NOT NULL PRIMARY KEY, "
                    "st INT64 NOT NULL, d INT64 NOT NULL);");
  (void)ExecSqlRows(*rs_, "CREATE INDEX idx_cmin_st_d ON cmin_t (st, d);");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO cmin_t VALUES "
      "(1, 1, 30), (2, 1, 10), (3, 1, 50), (4, 2, 5), (5, 2, 99);");
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE cmin_t;");

  TransactionContext ctx = rs_->BeginContext();
  const auto run_mm = [&](AggregationType agg_type, int64_t st_val) {
    auto scan = std::make_unique<normalize::LogicalNode>();
    scan->expr.operation = cascades::LogicalOperator::kScan;
    scan->expr.table = "cmin_t";
    scan->relations = {"o"};
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(ColumnValueExp("o.st"),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(Value(st_val)))},
        std::move(scan));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "res", AggregateExpressionExp(agg_type, ColumnValueExp("o.d"),
                                              false))}},
        std::move(sel));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"o", "cmin_t"}};
    return Optimizer::OptimizeLogical(std::move(lq), ctx);
  };

  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, min_res,
                        run_mm(AggregationType::kMin, 1));
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, max_res,
                        run_mm(AggregationType::kMax, 1));
  ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, empty_res,
                        run_mm(AggregationType::kMin, 99));

  const std::string min_dump = PlanText(min_res.plan);
  const std::string max_dump = PlanText(max_res.plan);
  EXPECT_NE(min_dump.find("MinMaxIndex"), std::string::npos) << min_dump;
  EXPECT_NE(max_dump.find("MinMaxIndex"), std::string::npos) << max_dump;
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(OptimizerTest, RboSelfSemiDistinctUnionBranchPruneAndConstGroupKey) {
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE rbo_o (id INT64 NOT NULL PRIMARY KEY, "
                    "st INT64 NOT NULL, amt INT64 NOT NULL);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE rbo_c (id INT64 NOT NULL PRIMARY KEY, v INT64);");

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_o, ctx.GetTable("rbo_o"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_c, ctx.GetTable("rbo_c"));
  cascades::Memo memo;
  const auto alias_schema = [](const Schema& base, const std::string& alias) {
    std::vector<Column> cols;
    cols.reserve(base.ColumnCount());
    for (size_t i = 0; i < base.ColumnCount(); ++i) {
      const Column& col = base.GetColumn(i);
      cols.emplace_back(ColumnName(alias, col.Name().name), col.Type(),
                        col.GetConstraint());
    }
    return Schema(base.Name(), std::move(cols));
  };
  memo.SetTableSchemas({{"o", alias_schema(tbl_o->GetSchema(), "o")},
                        {"o2", alias_schema(tbl_o->GetSchema(), "o2")},
                        {"c", alias_schema(tbl_c->GetSchema(), "c")}});
  memo.SetTableUniqueKeys({{"o", {{"id"}}}, {"o2", {{"id"}}}, {"c", {{"id"}}}});

  // 1. Self-semijoin elimination with filter on RHS.
  {
    auto lo = std::make_unique<normalize::LogicalNode>();
    lo->expr.operation = cascades::LogicalOperator::kScan;
    lo->expr.table = "o";
    lo->relations = {"o"};
    auto ro = std::make_unique<normalize::LogicalNode>();
    ro->expr.operation = cascades::LogicalOperator::kScan;
    ro->expr.table = "o2";
    ro->relations = {"o2"};
    auto rsel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("o2.amt"), BinaryOperation::kGreaterThan,
                ConstantValueExp(Value(int64_t{100})))},
        std::move(ro));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(lo));
    kids.push_back(std::move(rsel));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kSemiJoin,
                .predicate = BinaryExpressionExp(ColumnValueExp("o.id"),
                                                 BinaryOperation::kEquals,
                                                 ColumnValueExp("o2.id"))},
            std::move(kids), {"o", "o2"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    EXPECT_EQ(tree.root->expr.operation, cascades::LogicalOperator::kScan);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"o"}));
    EXPECT_NE(tree.root->scan_filter, nullptr);
  }

  // 2. Redundant DISTINCT under UNION.
  {
    auto s1 = std::make_unique<normalize::LogicalNode>();
    s1->expr.operation = cascades::LogicalOperator::kScan;
    s1->expr.table = "rbo_o";
    s1->relations = {"o"};
    auto d1 = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        std::move(s1));
    auto s2 = std::make_unique<normalize::LogicalNode>();
    s2->expr.operation = cascades::LogicalOperator::kScan;
    s2->expr.table = "rbo_o";
    s2->relations = {"o2"};
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(d1));
    kids.push_back(std::move(s2));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            cascades::LogicalExpression{.operation =
                                            cascades::LogicalOperator::kUnion},
            std::move(kids), {"o", "o2"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    ASSERT_EQ(tree.root->expr.operation, cascades::LogicalOperator::kUnion);
    EXPECT_NE(tree.root->kids[0]->expr.operation,
              cascades::LogicalOperator::kDistinct);
  }

  // 3. UNION ALL empty-branch pruning across different base relations.
  {
    auto s1 = std::make_unique<normalize::LogicalNode>();
    s1->expr.operation = cascades::LogicalOperator::kScan;
    s1->expr.table = "rbo_o";
    s1->relations = {"o"};
    auto s2 = std::make_unique<normalize::LogicalNode>();
    s2->expr.operation = cascades::LogicalOperator::kScan;
    s2->expr.table = "rbo_c";
    s2->relations = {"c"};
    auto empty2 = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kEmpty},
        std::move(s2));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(s1));
    kids.push_back(std::move(empty2));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kUnionAll},
            std::move(kids), {"c", "o"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    EXPECT_EQ(tree.root->expr.operation, cascades::LogicalOperator::kScan);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"o"}));
  }

  // 4. Constant GROUP BY key elimination from filter.
  {
    auto scan = std::make_unique<normalize::LogicalNode>();
    scan->expr.operation = cascades::LogicalOperator::kScan;
    scan->expr.table = "rbo_o";
    scan->relations = {"o"};
    scan->scan_filter =
        BinaryExpressionExp(ColumnValueExp("o.st"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "cnt", AggregateExpressionExp(AggregationType::kCount,
                                              ColumnValueExp("o.id"), false))},
            .grouping_sets = {ColumnValueExp("o.st"), ColumnValueExp("o.amt")}},
        std::move(scan));
    normalize::LogicalTree tree{.root = std::move(agg), .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    ASSERT_EQ(tree.root->expr.operation,
              cascades::LogicalOperator::kProjection);
    ASSERT_EQ(tree.root->kids[0]->expr.operation,
              cascades::LogicalOperator::kAggregation);
    EXPECT_EQ(tree.root->kids[0]->expr.grouping_sets.size(), 1U);
  }

  // 5. DISTINCT(Projection(InnerJoin(c, o), [c.id])) -> SemiJoin (and drops
  // redundant DISTINCT because c.id is PK).
  {
    auto lc = std::make_unique<normalize::LogicalNode>();
    lc->expr.operation = cascades::LogicalOperator::kScan;
    lc->expr.table = "c";
    lc->relations = {"c"};
    auto ro = std::make_unique<normalize::LogicalNode>();
    ro->expr.operation = cascades::LogicalOperator::kScan;
    ro->expr.table = "o";
    ro->relations = {"o"};
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(lc));
    kids.push_back(std::move(ro));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("o.st"))},
        std::move(kids), {"c", "o"});
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("id", ColumnValueExp("c.id"))}},
        std::move(join));
    auto dist = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        std::move(proj));
    normalize::LogicalTree tree{.root = std::move(dist), .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    EXPECT_EQ(tree.root->expr.operation,
              cascades::LogicalOperator::kProjection);
    EXPECT_EQ(tree.root->kids[0]->expr.operation,
              cascades::LogicalOperator::kSemiJoin);
  }

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(OptimizerTest, Wave2CountToExistsSemiInPushAndMultiMinMax) {
  (void)ExecSqlRows(
      *rs_,
      "CREATE TABLE w2_c (id INT64 NOT NULL PRIMARY KEY, v INT64 NOT NULL);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE w2_o (id INT64 NOT NULL PRIMARY KEY, "
                    "cid INT64 NOT NULL, d INT64 NOT NULL);");
  (void)ExecSqlRows(*rs_, "CREATE INDEX idx_w2_o_cid_d ON w2_o (cid, d);");
  (void)ExecSqlRows(*rs_, "CREATE INDEX idx_w2_o_d ON w2_o (d);");
  (void)ExecSqlRows(
      *rs_,
      "INSERT INTO w2_o VALUES "
      "(1, 1, 30), (2, 1, 10), (3, 2, 50), (4, 2, 5), (5, 3, 99);");
  (void)ExecSqlRows(*rs_, "ANALYZE TABLE w2_o;");

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_c, ctx.GetTable("w2_c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_o, ctx.GetTable("w2_o"));
  const auto alias_schema = [](const Schema& base, const std::string& alias) {
    std::vector<Column> cols;
    cols.reserve(base.ColumnCount());
    for (size_t i = 0; i < base.ColumnCount(); ++i) {
      const Column& col = base.GetColumn(i);
      cols.emplace_back(ColumnName(alias, col.Name().name), col.Type(),
                        col.GetConstraint());
    }
    return Schema(base.Name(), std::move(cols));
  };
  cascades::Memo memo;
  memo.SetTableSchemas({{"c", alias_schema(tbl_c->GetSchema(), "c")},
                        {"o", alias_schema(tbl_o->GetSchema(), "o")}});

  // 1. COUNT(*) > 0 -> SemiJoin and COALESCE(COUNT(*), 0) = 0 -> AntiJoin.
  const auto run_count_pred = [&](const Expression& pred) {
    auto lc = std::make_unique<normalize::LogicalNode>();
    lc->expr.operation = cascades::LogicalOperator::kScan;
    lc->expr.table = "c";
    lc->relations = {"c"};
    auto ro = std::make_unique<normalize::LogicalNode>();
    ro->expr.operation = cascades::LogicalOperator::kScan;
    ro->expr.table = "o";
    ro->relations = {"o"};
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "__sq_cnt", AggregateExpressionExp(AggregationType::kCount,
                                                   nullptr, false))},
            .grouping_sets = {ColumnValueExp("o.cid")}},
        std::move(ro));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(lc));
    kids.push_back(std::move(agg));
    auto loj = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kOuterJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("c.id"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("o.cid")),
            .join_type = 0},
        std::move(kids), {"c", "o"});
    auto sel = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSelection,
            .predicate = pred},
        std::move(loj));
    normalize::LogicalTree tree{.root = std::move(sel), .context_memo = &memo};
    EXPECT_EQ(normalize::NormalizeLogicalTree(tree).GetStatus(),
              Status::kSuccess);
    return tree;
  };
  const Expression coal_cnt = FunctionCallExp(
      "coalesce",
      {ColumnValueExp("__sq_cnt"), ConstantValueExp(Value(int64_t{0}))});
  const auto semi_tree = run_count_pred(
      BinaryExpressionExp(coal_cnt, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  const auto anti_tree = run_count_pred(BinaryExpressionExp(
      coal_cnt, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0}))));
  const auto bare_eq0_tree = run_count_pred(
      BinaryExpressionExp(ColumnValueExp("__sq_cnt"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{0}))));

  EXPECT_EQ(semi_tree.root->expr.operation,
            cascades::LogicalOperator::kSemiJoin);
  EXPECT_EQ(semi_tree.root->kids[1]->expr.operation,
            cascades::LogicalOperator::kScan);
  EXPECT_EQ(anti_tree.root->expr.operation,
            cascades::LogicalOperator::kAntiJoin);
  EXPECT_EQ(anti_tree.root->kids[1]->expr.operation,
            cascades::LogicalOperator::kScan);
  EXPECT_NE(bare_eq0_tree.root->expr.operation,
            cascades::LogicalOperator::kAntiJoin);

  // 2. SemiJoin RHS predicate pushdown beneath GROUP BY (#inpush): AVG(INT64)
  // never raises and pushes; SUM(INT64) can overflow on dropped unmatched
  // groups and stays unpushed (matching LEFT/INNER joins in OPT-18).
  {
    const auto run_semi_agg = [&](AggregationType agg_type) {
      auto lc = std::make_unique<normalize::LogicalNode>();
      lc->expr.operation = cascades::LogicalOperator::kScan;
      lc->expr.table = "c";
      lc->relations = {"c"};
      lc->scan_filter = BinaryExpressionExp(
          ColumnValueExp("c.id"), BinaryOperation::kLessThan,
          ConstantValueExp(Value(int64_t{10})));
      auto ro = std::make_unique<normalize::LogicalNode>();
      ro->expr.operation = cascades::LogicalOperator::kScan;
      ro->expr.table = "o";
      ro->relations = {"o"};
      auto agg = normalize::MakeUnaryLogicalNode(
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kAggregation,
              .target_list = {NamedExpression(
                  "s", AggregateExpressionExp(agg_type, ColumnValueExp("o.d"),
                                              false))},
              .grouping_sets = {ColumnValueExp("o.cid")}},
          std::move(ro));
      std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
      kids.push_back(std::move(lc));
      kids.push_back(std::move(agg));
      normalize::LogicalTree tree{
          .root = normalize::MakeLogicalNode(
              cascades::LogicalExpression{
                  .operation = cascades::LogicalOperator::kSemiJoin,
                  .predicate = BinaryExpressionExp(ColumnValueExp("c.id"),
                                                   BinaryOperation::kEquals,
                                                   ColumnValueExp("o.cid"))},
              std::move(kids), {"c", "o"}),
          .context_memo = &memo};

      EXPECT_EQ(normalize::NormalizeLogicalTree(tree).GetStatus(),
                Status::kSuccess);
      return tree;
    };

    const auto avg_tree = run_semi_agg(AggregationType::kAvg);
    const auto sum_tree = run_semi_agg(AggregationType::kSum);

    ASSERT_EQ(avg_tree.root->expr.operation,
              cascades::LogicalOperator::kSemiJoin);
    ASSERT_EQ(avg_tree.root->kids[1]->expr.operation,
              cascades::LogicalOperator::kAggregation);
    EXPECT_NE(avg_tree.root->kids[1]->kids[0]->scan_filter, nullptr);
    ASSERT_EQ(sum_tree.root->expr.operation,
              cascades::LogicalOperator::kSemiJoin);
    ASSERT_EQ(sum_tree.root->kids[1]->expr.operation,
              cascades::LogicalOperator::kAggregation);
    EXPECT_EQ(sum_tree.root->kids[1]->kids[0]->scan_filter, nullptr);
  }

  // 3. Independent MIN(d), MAX(d) probes (#multimin).
  {
    auto scan = std::make_unique<normalize::LogicalNode>();
    scan->expr.operation = cascades::LogicalOperator::kScan;
    scan->expr.table = "w2_o";
    scan->relations = {"o"};
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression("mn",
                                            AggregateExpressionExp(
                                                AggregationType::kMin,
                                                ColumnValueExp("o.d"), false)),
                            NamedExpression(
                                "mx", AggregateExpressionExp(
                                          AggregationType::kMax,
                                          ColumnValueExp("o.d"), false))}},
        std::move(scan));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"o", "w2_o"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, mm_res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));

    const std::string dump = PlanText(mm_res.plan);
    const size_t first = dump.find("MinMaxIndex");
    ASSERT_NE(first, std::string::npos) << dump;
    EXPECT_NE(dump.find("MinMaxIndex", first + 1), std::string::npos) << dump;
  }

  // 4. Composite index (cid, d) serves GROUP BY (d, cid) via StreamAggregate
  // and DISTINCT (d, cid) via SortDistinct without extra Sort (#groupkeys,
  // #distinctkeys).
  {
    auto scan = std::make_unique<normalize::LogicalNode>();
    scan->expr.operation = cascades::LogicalOperator::kScan;
    scan->expr.table = "w2_o";
    scan->relations = {"o"};
    auto agg = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "cnt", AggregateExpressionExp(AggregationType::kCount, nullptr,
                                              false))},
            .grouping_sets = {ColumnValueExp("o.d"), ColumnValueExp("o.cid")}},
        std::move(scan));
    LogicalQuery lq;
    lq.tree.root = std::move(agg);
    lq.base_tables = {{"o", "w2_o"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, g_res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));

    const std::string gdump = PlanText(g_res.plan);
    EXPECT_NE(gdump.find("StreamAggregate"), std::string::npos) << gdump;
  }
  {
    auto scan = std::make_unique<normalize::LogicalNode>();
    scan->expr.operation = cascades::LogicalOperator::kScan;
    scan->expr.table = "w2_o";
    scan->relations = {"o"};
    auto proj = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .target_list = {NamedExpression("d", ColumnValueExp("o.d")),
                            NamedExpression("cid", ColumnValueExp("o.cid"))}},
        std::move(scan));
    auto dist = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        std::move(proj));
    LogicalQuery lq;
    lq.tree.root = std::move(dist);
    lq.base_tables = {{"o", "w2_o"}};
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, d_res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));

    const std::string ddump = PlanText(d_res.plan);
    EXPECT_NE(ddump.find("SortDistinct"), std::string::npos) << ddump;
    EXPECT_EQ(ddump.find("BufferedSort"), std::string::npos) << ddump;
  }

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(OptimizerTest, Wave4JoinImpliedNotNullDistinctMergeAndJoinFactor) {
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE w4_c (id INT64 NOT NULL PRIMARY KEY, v INT64);");
  (void)ExecSqlRows(
      *rs_, "CREATE TABLE w4_q (id INT64 NOT NULL PRIMARY KEY, cid INT64);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE w4_a (k INT64 NOT NULL, v INT64 NOT NULL);");
  (void)ExecSqlRows(*rs_,
                    "CREATE TABLE w4_b (k INT64 NOT NULL, v INT64 NOT NULL);");

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_c, ctx.GetTable("w4_c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_q, ctx.GetTable("w4_q"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_a, ctx.GetTable("w4_a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_b, ctx.GetTable("w4_b"));
  const auto alias_schema = [](const Schema& base, const std::string& alias) {
    std::vector<Column> cols;
    cols.reserve(base.ColumnCount());
    for (size_t i = 0; i < base.ColumnCount(); ++i) {
      const Column& col = base.GetColumn(i);
      cols.emplace_back(ColumnName(alias, col.Name().name), col.Type(),
                        col.GetConstraint());
    }
    return Schema(base.Name(), std::move(cols));
  };
  cascades::Memo memo;
  memo.SetTableSchemas({{"c", alias_schema(tbl_c->GetSchema(), "c")},
                        {"c2", alias_schema(tbl_c->GetSchema(), "c2")},
                        {"q", alias_schema(tbl_q->GetSchema(), "q")},
                        {"a", alias_schema(tbl_a->GetSchema(), "a")},
                        {"b", alias_schema(tbl_b->GetSchema(), "b")}});
  memo.SetTableUniqueKeys({{"c", {{"id"}}}, {"c2", {{"id"}}}, {"q", {{"id"}}}});

  // 1. Single equi-join `c.id = q.cid` infers `q.cid IS NOT NULL`
  // (#impliednull).
  {
    Schema join_sc("", {Column(ColumnName("c", "id"), ValueType::kInt64,
                               Constraint(Constraint::kNotNull)),
                        Column(ColumnName("q", "cid"), ValueType::kInt64)});
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&join_sc, /*trust_not_null=*/true);
    Expression eq =
        BinaryExpressionExp(ColumnValueExp("c.id"), BinaryOperation::kEquals,
                            ColumnValueExp("q.cid"));

    Expression rw = rewriter.Rewrite(eq, RewriteContext::kPredicate);

    EXPECT_NE(rw->ToString().find("IS NOT NULL q.cid"), std::string::npos)
        << rw->ToString();
    EXPECT_EQ(rw->ToString().find("IS NOT NULL c.id"), std::string::npos)
        << rw->ToString();
  }

  // 2. InnerJoin(Distinct(a), c, a.k = c.id) -> Distinct(InnerJoin(a, c))
  // because c.id is unique and `a` has no PK (#distinctmerge).
  {
    auto la = std::make_unique<normalize::LogicalNode>();
    la->expr.operation = cascades::LogicalOperator::kScan;
    la->expr.table = "a";
    la->relations = {"a"};
    auto da = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{.operation =
                                        cascades::LogicalOperator::kDistinct},
        std::move(la));
    auto rc = std::make_unique<normalize::LogicalNode>();
    rc->expr.operation = cascades::LogicalOperator::kScan;
    rc->expr.table = "c";
    rc->relations = {"c"};
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(da));
    kids.push_back(std::move(rc));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kJoin,
                .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                                 BinaryOperation::kEquals,
                                                 ColumnValueExp("c.id")),
                .join_type = 0},
            std::move(kids), {"a", "c"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    ASSERT_EQ(tree.root->expr.operation, cascades::LogicalOperator::kDistinct);
    EXPECT_EQ(tree.root->kids[0]->expr.operation,
              cascades::LogicalOperator::kJoin);
  }

  // 3. Join factorization over UNION ALL (#joinfactor):
  // (a ⋈ c) ∪_all (b ⋈ c2) -> (a ∪_all b) ⋈ c.
  {
    auto sa = std::make_unique<normalize::LogicalNode>();
    sa->expr.operation = cascades::LogicalOperator::kScan;
    sa->expr.table = "a";
    sa->relations = {"a"};
    auto sc1 = std::make_unique<normalize::LogicalNode>();
    sc1->expr.operation = cascades::LogicalOperator::kScan;
    sc1->expr.table = "c";
    sc1->relations = {"c"};
    std::vector<std::unique_ptr<normalize::LogicalNode>> j0k;
    j0k.push_back(std::move(sa));
    j0k.push_back(std::move(sc1));
    auto j0 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("a.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c.id")),
            .join_type = 0},
        std::move(j0k), {"a", "c"});

    auto sb = std::make_unique<normalize::LogicalNode>();
    sb->expr.operation = cascades::LogicalOperator::kScan;
    sb->expr.table = "b";
    sb->relations = {"b"};
    auto sc2 = std::make_unique<normalize::LogicalNode>();
    sc2->expr.operation = cascades::LogicalOperator::kScan;
    sc2->expr.table = "c2";
    sc2->relations = {"c2"};
    std::vector<std::unique_ptr<normalize::LogicalNode>> j1k;
    j1k.push_back(std::move(sb));
    j1k.push_back(std::move(sc2));
    auto j1 = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(ColumnValueExp("b.k"),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("c2.id")),
            .join_type = 0},
        std::move(j1k), {"b", "c2"});

    std::vector<std::unique_ptr<normalize::LogicalNode>> uk;
    uk.push_back(std::move(j0));
    uk.push_back(std::move(j1));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kUnionAll},
            std::move(uk), {"a", "b", "c", "c2"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(normalize::NormalizeLogicalTree(tree).GetStatus());

    ASSERT_EQ(tree.root->expr.operation, cascades::LogicalOperator::kJoin);
    EXPECT_EQ(tree.root->kids[0]->expr.operation,
              cascades::LogicalOperator::kUnionAll);
    EXPECT_EQ(tree.root->kids[1]->expr.operation,
              cascades::LogicalOperator::kScan);
  }

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(OptimizerTest, OptimizeLogicalUsesValueContextForThreeValuedJoins) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using UO = UnaryOperation;

  TransactionContext setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, left_tbl,
      rs_->CreateTable(setup,
                       Schema("TvlLeft", {Column("x", ValueType::kInt64)})));
  ASSERT_SUCCESS(left_tbl.Insert(setup.txn_, Row({Value()})).GetStatus());
  ASSERT_SUCCESS(
      left_tbl.Insert(setup.txn_, Row({Value(int64_t{1})})).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_tbl,
      rs_->CreateTable(
          setup,
          Schema("TvlRight", {Column("y", ValueType::kInt64),
                              Column("nn", ValueType::kInt64,
                                     Constraint(Constraint::kNotNull))})));
  ASSERT_SUCCESS(
      right_tbl.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
          .GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  const auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = alias}, {}, {alias});
  };
  const auto coalesce_eq = []() {
    return BinaryExpressionExp(
        FunctionCallExp("COALESCE", {ColumnValueExp(ColumnName("l", "x")),
                                     ConstantValueExp(Value(int64_t{1}))}),
        BO::kEquals, ConstantValueExp(Value(int64_t{2})));
  };
  const auto indf_eq = []() {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")),
                               BO::kIsNotDistinctFrom,
                               ConstantValueExp(Value(int64_t{2})));
  };
  const auto self_eq = []() {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")),
                               BO::kEquals,
                               ColumnValueExp(ColumnName("l", "x")));
  };
  const auto drain = [&](const Plan& plan, TransactionContext& ctx) {
    Executor ex = plan->EmitExecutor(ctx);
    std::vector<Row> out;
    Row row;
    while (ex->Next(&row, nullptr)) {
      out.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess)
        << ex->GetStatus().GetMessage();
    return out;
  };
  const auto run_join = [&](LO op, JoinKind jk, bool mark_na, Expression pred,
                            std::string* plan_text_out = nullptr) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("l"));
    kids.push_back(make_scan("r"));
    LE le{.operation = op,
          .predicate = std::move(pred),
          .join_type = static_cast<uint8_t>(jk),
          .mark_null_aware = mark_na};
    if (jk == JoinKind::kMark) {
      le.mark_column = ColumnName("", "__mk");
    }
    LogicalQuery lq;
    lq.tree.root =
        normalize::MakeLogicalNode(std::move(le), std::move(kids), {"l", "r"});
    lq.base_tables = {{"l", "TvlLeft"}, {"r", "TvlRight"}};
    TransactionContext ctx = rs_->BeginReadOnlyContext();
    auto res = Optimizer::OptimizeLogical(std::move(lq), ctx);
    EXPECT_TRUE(res.HasValue()) << res.GetStatus().GetMessage();
    std::vector<Row> out;
    if (res.HasValue()) {
      if (plan_text_out != nullptr) {
        *plan_text_out = PlanText(res.Value().plan);
      }
      out = drain(res.Value().plan, ctx);
    }
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return out;
  };

  // For l.x = NULL, COALESCE(l.x, 1) = 2 and l.x IS NOT DISTINCT FROM 2 are
  // FALSE (not UNKNOWN), so kNullAwareAnti keeps both rows.
  std::string naa_coal_plan;
  const std::vector<Row> naa_coal =
      run_join(LO::kAntiJoin, JoinKind::kNullAwareAnti, false, coalesce_eq(),
               &naa_coal_plan);
  EXPECT_EQ(naa_coal.size(), 2U) << naa_coal_plan;

  std::string naa_indf_plan;
  const std::vector<Row> naa_indf =
      run_join(LO::kAntiJoin, JoinKind::kNullAwareAnti, false, indf_eq(),
               &naa_indf_plan);
  EXPECT_EQ(naa_indf.size(), 2U) << naa_indf_plan;

  // For l.x = NULL, l.x = l.x is UNKNOWN (not FALSE), so kNullAwareAnti MUST
  // drop the NULL row (and also drops l.x = 1 because 1 = 1 is TRUE).
  std::string naa_self_plan;
  const std::vector<Row> naa_self =
      run_join(LO::kAntiJoin, JoinKind::kNullAwareAnti, false, self_eq(),
               &naa_self_plan);
  EXPECT_EQ(naa_self.size(), 0U) << naa_self_plan;

  // 3VL kMark keeps mark=0 (FALSE) for COALESCE(NULL, 1) = 2 and NULL for
  // NULL = NULL.
  const std::vector<Row> mk_coal =
      run_join(LO::kJoin, JoinKind::kMark, true, coalesce_eq());
  ASSERT_EQ(mk_coal.size(), 2U);
  for (const Row& row : mk_coal) {
    EXPECT_EQ(row[1], Value(int64_t{0}));
  }

  const std::vector<Row> mk_self =
      run_join(LO::kJoin, JoinKind::kMark, true, self_eq());
  ASSERT_EQ(mk_self.size(), 2U);
  bool saw_null_mark = false;
  bool saw_true_mark = false;
  for (const Row& row : mk_self) {
    if (row[0].IsNull()) {
      saw_null_mark = row[1].IsNull();
    } else if (row[0] == Value(int64_t{1})) {
      saw_true_mark = row[1] == Value(int64_t{1});
    }
  }
  EXPECT_TRUE(saw_null_mark);
  EXPECT_TRUE(saw_true_mark);

  // Aligning kid_nullable for kSingle / kMark suppresses NOT NULL folding on
  // their right child inside SimplifyLogicalTreeExpressions.
  for (const JoinKind jk : {JoinKind::kSingle, JoinKind::kMark}) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("l"));
    auto rscan = make_scan("r");
    rscan->scan_filter = UnaryExpressionExp(
        ColumnValueExp(ColumnName("r", "nn")), UO::kIsNotNull);
    kids.push_back(std::move(rscan));
    LE le{.operation = LO::kJoin,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("l", "x")), BO::kEquals,
              ColumnValueExp(ColumnName("r", "y"))),
          .join_type = static_cast<uint8_t>(jk),
          .mark_null_aware = (jk == JoinKind::kMark)};
    if (jk == JoinKind::kMark) {
      le.mark_column = ColumnName("", "__mk");
    }
    LogicalQuery lq;
    lq.tree.root =
        normalize::MakeLogicalNode(std::move(le), std::move(kids), {"l", "r"});
    lq.base_tables = {{"l", "TvlLeft"}, {"r", "TvlRight"}};
    OptimizerOptions opts = OptimizerOptions::Default();
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      opts.disabled_rbo_passes.insert(name);
    }
    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx, opts));
    const std::string ptxt = PlanText(res.plan);
    EXPECT_NE(ptxt.find("IS NOT NULL"), std::string::npos) << ptxt;
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
}

TEST_F(OptimizerTest, TopDownColumnPruningEndToEndSql) {
  ExecSqlRows(
      *rs_,
      "CREATE TABLE cp_l (id INT64, k INT64, keep_v INT64, wide_unused INT64)");
  ExecSqlRows(*rs_,
              "CREATE TABLE cp_r (k INT64, r_unused INT64, r_keep INT64)");
  ExecSqlRows(*rs_,
              "INSERT INTO cp_l VALUES "
              "(1, 10, 100, 999), (1, 10, 200, 888), (2, 20, 300, 777)");
  ExecSqlRows(*rs_, "INSERT INTO cp_r VALUES (10, 555, 5), (20, 666, 6)");
  ExecSqlRows(*rs_, "ANALYZE cp_l");
  ExecSqlRows(*rs_, "ANALYZE cp_r");

  auto exec_status = [&](const std::string& sql) {
    TransactionContext ctx = rs_->BeginReadOnlyContext();
    SqlEngine engine(*rs_);
    auto res = engine.Execute(ctx, sql);
    Status st = res.GetStatus();
    if (res.HasValue()) {
      res.Value().ForEach([](const Row&) {});
      st = res.Value().GetStatus();
    }
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return st;
  };

  // Nested derived tables and derived table over join with ORDER BY prune
  // unused columns all the way through the plan while returning exact rows.
  const std::string nested_sql =
      "SELECT id FROM ("
      "  SELECT id, keep_v, wide_unused FROM ("
      "    SELECT id, keep_v, wide_unused FROM cp_l ORDER BY keep_v LIMIT 10"
      "  ) s1 ORDER BY id LIMIT 10"
      ") s2 ORDER BY id";
  const std::string nested_plan = ExecSqlExplain(*rs_, "EXPLAIN " + nested_sql);
  const auto nested_rows = ExecSqlRows(*rs_, nested_sql);
  EXPECT_EQ(nested_plan.find("wide_unused"), std::string::npos) << nested_plan;
  ASSERT_EQ(nested_rows.size(), 3U);

  const std::string join_sql =
      "SELECT s.id FROM ("
      "  SELECT l.id, l.wide_unused, r.r_unused, r.r_keep "
      "  FROM cp_l l JOIN cp_r r ON l.k = r.k "
      "  ORDER BY r.r_keep LIMIT 10"
      ") s ORDER BY s.id";
  const std::string join_plan = ExecSqlExplain(*rs_, "EXPLAIN " + join_sql);
  const auto join_rows = ExecSqlRows(*rs_, join_sql);
  EXPECT_EQ(join_plan.find("wide_unused"), std::string::npos) << join_plan;
  EXPECT_EQ(join_plan.find("r_unused"), std::string::npos) << join_plan;
  ASSERT_EQ(join_rows.size(), 3U);

  // Unused safe window target is dropped; throwing 1/0 window is preserved.
  const std::string win_sql =
      "SELECT id FROM ("
      "  SELECT id, ROW_NUMBER() OVER (ORDER BY wide_unused) AS rn FROM cp_l"
      ") s WHERE id > 0 ORDER BY id";
  const std::string win_plan = ExecSqlExplain(*rs_, "EXPLAIN " + win_sql);
  const auto win_rows = ExecSqlRows(*rs_, win_sql);
  EXPECT_EQ(win_plan.find("Window"), std::string::npos) << win_plan;
  EXPECT_EQ(win_plan.find("wide_unused"), std::string::npos) << win_plan;
  ASSERT_EQ(win_rows.size(), 3U);

  EXPECT_NE(
      exec_status("SELECT id FROM ("
                  "  SELECT id, SUM(1 / 0) OVER (ORDER BY id) AS boom FROM cp_l"
                  ") s"),
      Status::kSuccess);

  // Unused safe aggregate target MAX(wide_unused) is dropped while HAVING and
  // throwing 1/0 projection/aggregate targets are preserved.
  const std::string agg_sql =
      "SELECT k, c FROM ("
      "  SELECT k, COUNT(*) AS c, MAX(wide_unused) AS mw "
      "  FROM cp_l GROUP BY k HAVING COUNT(*) >= 1"
      ") s ORDER BY k";
  const std::string agg_plan = ExecSqlExplain(*rs_, "EXPLAIN " + agg_sql);
  const auto agg_rows = ExecSqlRows(*rs_, agg_sql);
  EXPECT_EQ(agg_plan.find("wide_unused"), std::string::npos) << agg_plan;
  ASSERT_EQ(agg_rows.size(), 2U);
  EXPECT_EQ(agg_rows[0].values_[0].value.int_value, 10);
  EXPECT_EQ(agg_rows[0].values_[1].value.int_value, 2);

  // Ordered derived table bypasses AST-level normalizer flattening so Stage 1b
  // sees the inner projection: `wide_unused` is dropped while `1 / 0` stays
  // and raises at execution.
  const std::string throw_proj_sql =
      "SELECT id FROM ("
      "  SELECT id, wide_unused, 1 / 0 AS b FROM cp_l ORDER BY id LIMIT 10"
      ") s";
  const std::string throw_proj_plan =
      ExecSqlExplain(*rs_, "EXPLAIN " + throw_proj_sql);
  EXPECT_EQ(throw_proj_plan.find("wide_unused"), std::string::npos)
      << throw_proj_plan;
  EXPECT_NE(exec_status(throw_proj_sql), Status::kSuccess);
  EXPECT_NE(
      exec_status("WITH u AS (SELECT id, wide_unused, 1 / 0 AS b FROM cp_l) "
                  "SELECT u1.id FROM u u1 JOIN u u2 ON u1.id = u2.id"),
      Status::kSuccess);
  EXPECT_NE(
      exec_status(
          "SELECT k FROM (SELECT k, MIN(1 / 0) AS b FROM cp_l GROUP BY k) s"),
      Status::kSuccess);

  // COUNT(*) over wide derived table keeps at least 1 column and counts rows.
  const auto cnt_rows = ExecSqlRows(
      *rs_,
      "SELECT COUNT(*) FROM (SELECT id, keep_v, wide_unused FROM cp_l) s");
  ASSERT_EQ(cnt_rows.size(), 1U);
  EXPECT_EQ(cnt_rows[0].values_[0].value.int_value, 3);

  // DISTINCT preserves multiplicity of distinct (id, keep_v) pairs.
  const auto dist_rows = ExecSqlRows(
      *rs_, "SELECT id FROM (SELECT DISTINCT id, keep_v FROM cp_l) s");
  EXPECT_EQ(dist_rows.size(), 3U);

  // UNION ALL prunes unused column across both branches; UNION DISTINCT
  // preserves distinctness on unused column; throwing UNION ALL still throws.
  const std::string ua_sql =
      "SELECT id FROM ("
      "  SELECT id, wide_unused FROM cp_l "
      "  UNION ALL "
      "  SELECT k AS id, r_unused AS wide_unused FROM cp_r"
      ") s ORDER BY id";
  const std::string ua_plan = ExecSqlExplain(*rs_, "EXPLAIN " + ua_sql);
  const auto ua_rows = ExecSqlRows(*rs_, ua_sql);
  EXPECT_EQ(ua_plan.find("wide_unused"), std::string::npos) << ua_plan;
  EXPECT_EQ(ua_plan.find("r_unused"), std::string::npos) << ua_plan;
  EXPECT_NE(ua_plan.find("rbo:simplify_projections"), std::string::npos)
      << ua_plan;
  EXPECT_EQ(ua_rows.size(), 5U);

  // Direct OptimizeLogical check for Projection -> Sort -> UnionAll (prunes
  // aligned branch projections even when Sort blocks push-through-union).
  {
    using LE = cascades::LogicalExpression;
    using LO = cascades::LogicalOperator;
    auto b0 = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("id", ColumnValueExp(ColumnName("l", "id"))),
               NamedExpression("wide_unused", ColumnValueExp(ColumnName(
                                                  "l", "wide_unused")))}},
        MakeScanNode("l"));
    auto b1 = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("r", "k"))),
               NamedExpression("r_unused",
                               ColumnValueExp(ColumnName("r", "r_unused")))}},
        MakeScanNode("r"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> uk;
    uk.push_back(std::move(b0));
    uk.push_back(std::move(b1));
    auto ua = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                         std::move(uk), {"l", "r"});
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("id"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt}},
        std::move(ua));
    LogicalQuery lq;
    lq.tree.root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("id", ColumnValueExp("id"))}},
        std::move(srt));
    lq.base_tables = {{"l", "cp_l"}, {"r", "cp_r"}};
    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx));
    const std::string ptxt = PlanText(res.plan);
    EXPECT_EQ(ptxt.find("wide_unused"), std::string::npos) << ptxt;
    EXPECT_EQ(ptxt.find("r_unused"), std::string::npos) << ptxt;
    const auto rows = DrainLogicalPlan(res.plan, ctx);
    EXPECT_EQ(rows.size(), 5U);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  const auto ud_rows = ExecSqlRows(*rs_,
                                   "SELECT id FROM ("
                                   "  SELECT id, keep_v FROM cp_l "
                                   "  UNION DISTINCT "
                                   "  SELECT id, keep_v FROM cp_l"
                                   ") s");
  EXPECT_EQ(ud_rows.size(), 3U);

  EXPECT_NE(exec_status("SELECT id FROM ("
                        "  SELECT id, 1 AS x FROM cp_l "
                        "  UNION ALL "
                        "  SELECT k AS id, 1 / 0 AS x FROM cp_r"
                        ") s"),
            Status::kSuccess);

  // Multi-ref CTE with ORDER BY drops unused column while returning exact rows.
  const std::string cte_sql =
      "WITH c AS (SELECT id, k, wide_unused FROM cp_l ORDER BY k LIMIT 10) "
      "SELECT c1.id FROM c c1 JOIN c c2 ON c1.k = c2.k ORDER BY c1.id";
  const std::string cte_plan = ExecSqlExplain(*rs_, "EXPLAIN " + cte_sql);
  const auto cte_rows = ExecSqlRows(*rs_, cte_sql);
  EXPECT_EQ(cte_plan.find("wide_unused"), std::string::npos) << cte_plan;
  EXPECT_EQ(cte_rows.size(), 5U);

  EXPECT_EQ(normalize::DefaultLogicalRboPassNames().size(), 17U);
}

TEST_F(OptimizerTest, StreamingUnionAllAndVectorSearchExcludedFromBlockingOps) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(setup,
                         Schema("bo_t", {Column("id", ValueType::kInt64),
                                         Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_, Row({Value(i), Value(4 - i)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  using LE = cascades::LogicalExpression;
  using LO = cascades::LogicalOperator;
  auto make_scan = [](const std::string& alias) {
    return normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = alias}, {}, {alias});
  };
  auto make_sort = [](std::unique_ptr<normalize::LogicalNode> child,
                      const std::string& col) {
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp(col))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt}},
        std::move(child));
  };
  auto find_sort_budget = [](const Plan& root) -> std::optional<size_t> {
    std::vector<const PlanBase*> stack;
    if (root != nullptr) {
      stack.push_back(root.get());
    }
    while (!stack.empty()) {
      const PlanBase* cur = stack.back();
      stack.pop_back();
      if (cur->NodeKind() == PlanKind::kSort) {
        return static_cast<const SortPlan*>(cur)->Memory().memory_budget_bytes;
      }
      for (const PlanBase* kid : cur->PlanChildren()) {
        if (kid != nullptr) {
          stack.push_back(kid);
        }
      }
    }
    return std::nullopt;
  };

  constexpr size_t kQueryBudget = size_t{8} << 20;
  OptimizerOptions opts;
  opts.query_memory_budget_bytes = kQueryBudget;

  // Chained kUnionAll nodes are streaming: only kSort counts toward
  // blocking_ops.
  {
    auto u01 = normalize::MakeLogicalNode(
        LE{.operation = LO::kUnionAll},
        std::vector<std::unique_ptr<normalize::LogicalNode>>{}, {"a", "b"});
    u01->kids.push_back(make_scan("a"));
    u01->kids.push_back(make_scan("b"));
    auto u23 = normalize::MakeLogicalNode(
        LE{.operation = LO::kUnionAll},
        std::vector<std::unique_ptr<normalize::LogicalNode>>{}, {"c", "d"});
    u23->kids.push_back(make_scan("c"));
    u23->kids.push_back(make_scan("d"));
    auto u_all = normalize::MakeLogicalNode(
        LE{.operation = LO::kUnionAll},
        std::vector<std::unique_ptr<normalize::LogicalNode>>{},
        {"a", "b", "c", "d"});
    u_all->kids.push_back(std::move(u01));
    u_all->kids.push_back(std::move(u23));

    LogicalQuery lq;
    lq.tree.root = make_sort(std::move(u_all), "v");
    lq.base_tables = {
        {"a", "bo_t"}, {"b", "bo_t"}, {"c", "bo_t"}, {"d", "bo_t"}};

    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx, opts));
    const auto budget = find_sort_budget(res.plan);
    ASSERT_TRUE(budget.has_value());
    EXPECT_EQ(*budget, kQueryBudget);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  // kVectorSearch is a streaming index leaf: only kSort counts toward
  // blocking_ops.
  {
    const Schema base_sc("bo_t", {Column("id", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)});
    const Schema vs_sc = VectorSearchPlan::BuildOutputSchema(base_sc, "vs");
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{
            .table = "vs",
            .index_name = "idx_vs",
            .vector_column = "v",
            .vector_col_idx = 1,
            .query_vector = Value(),
            .top_k = 4,
            .ef_search = 0,
            .pushed_where = nullptr,
        });
    auto vs_node =
        normalize::MakeLogicalNode(LE{.operation = LO::kVectorSearch,
                                      .table = "vs",
                                      .vector_search = std::move(spec),
                                      .output_schema = vs_sc},
                                   {}, {"vs"});

    LogicalQuery lq;
    lq.tree.root = make_sort(std::move(vs_node), "id");
    lq.base_tables = {{"vs", "bo_t"}};

    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx, opts));
    const auto budget = find_sort_budget(res.plan);
    ASSERT_TRUE(budget.has_value());
    EXPECT_EQ(*budget, kQueryBudget);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  // kUnion (DISTINCT) remains blocking, so Sort + Union splits the budget in 2.
  {
    auto u = normalize::MakeLogicalNode(
        LE{.operation = LO::kUnion},
        std::vector<std::unique_ptr<normalize::LogicalNode>>{}, {"a", "b"});
    u->kids.push_back(make_scan("a"));
    u->kids.push_back(make_scan("b"));

    LogicalQuery lq;
    lq.tree.root = make_sort(std::move(u), "v");
    lq.base_tables = {{"a", "bo_t"}, {"b", "bo_t"}};

    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(LogicalOptimizeResult, res,
                          Optimizer::OptimizeLogical(std::move(lq), ctx, opts));
    const auto budget = find_sort_budget(res.plan);
    ASSERT_TRUE(budget.has_value());
    EXPECT_EQ(*budget, kQueryBudget / 2U);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
}

}  // namespace tinylamb
