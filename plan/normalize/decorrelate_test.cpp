/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/decorrelate.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/product_plan.hpp"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::normalize {
namespace {

using LO = cascades::LogicalOperator;
using LE = cascades::LogicalExpression;
using BO = BinaryOperation;
using UO = UnaryOperation;
using AT = AggregationType;

cascades::Memo MakeSchemaMemo() {
  cascades::Memo memo;
  const Schema osc(
      "o", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("x", ValueType::kInt64), Column("flag", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("y", ValueType::kInt64), Column("v", ValueType::kInt64)});
  memo.SetTableSchemas({{"o", osc}, {"r", rsc}});
  return memo;
}

std::unique_ptr<LogicalNode> MakeScan(const std::string& rel) {
  return MakeLogicalNode(LE{.operation = LO::kScan, .table = rel}, {}, {rel});
}

Expression EqCol(const std::string& r1, const std::string& c1,
                 const std::string& r2, const std::string& c2) {
  return BinaryExpressionExp(ColumnValueExp(ColumnName(r1, c1)), BO::kEquals,
                             ColumnValueExp(ColumnName(r2, c2)));
}

std::unique_ptr<LogicalNode> MakeApply(std::unique_ptr<LogicalNode> outer,
                                       std::unique_ptr<LogicalNode> inner,
                                       uint8_t jt, Expression pred = nullptr) {
  std::vector<std::string> rels = outer->relations;
  for (const std::string& r : inner->relations) {
    rels.push_back(r);
  }
  std::ranges::sort(rels);
  LE e{.operation = LO::kApply, .join_type = jt};
  if (pred) {
    e.predicate = std::move(pred);
  }
  std::vector<std::unique_ptr<LogicalNode>> kids;
  kids.push_back(std::move(outer));
  kids.push_back(std::move(inner));
  return MakeLogicalNode(std::move(e), std::move(kids), std::move(rels));
}

bool ContainsOp(const LogicalNode& n, LO op) {
  if (n.expr.operation == op) {
    return true;
  }
  return std::ranges::any_of(
      n.kids, [&](const auto& k) { return k && ContainsOp(*k, op); });
}

TEST(DecorrelateTest, UncorrelatedApplyLowersToJoinAndIsIdempotent) {
  auto root = MakeApply(MakeScan("o"), MakeScan("r"),
                        static_cast<uint8_t>(JoinKind::kSemi),
                        EqCol("o", "k", "r", "k"));
  LogicalTree tree{.root = std::move(root)};

  EXPECT_EQ(DecorrelateTree(tree.root), 1U);
  EXPECT_EQ(tree.root->expr.operation, LO::kSemiJoin);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_EQ(DecorrelateTree(tree.root), 0U);
}

TEST(DecorrelateTest, CorrelatedGlobalCountUsesLeftOuterAndCoalesceZero) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list =
             {NamedExpression(
                  "cnt", AggregateExpressionExp(AT::kCount,
                                                ConstantValueExp(Value(1)))),
              NamedExpression(
                  "s", AggregateExpressionExp(
                           AT::kSum, ColumnValueExp(ColumnName("r", "v"))))}},
      std::move(sel));
  LogicalTree tree{.root = MakeApply(MakeScan("o"), std::move(agg),
                                     static_cast<uint8_t>(JoinKind::kSingle))};

  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  ASSERT_EQ(tree.root->expr.operation, LO::kProjection);
  const auto& outs = tree.root->expr.target_list;
  // 4 outer columns (o.k, o.c, o.x, o.flag) + cnt (COALESCE) + s (NULL).
  ASSERT_EQ(outs.size(), 6U);
  EXPECT_EQ(outs[0].name, "");
  EXPECT_EQ(outs[0].expression->AsColumnValue().GetColumnName(),
            ColumnName("o", "k"));
  EXPECT_EQ(outs[4].expression->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(outs[4].expression->AsFunctionCallExpression().FuncName(),
            "coalesce");
  EXPECT_EQ(outs[5].expression->Type(), TypeTag::kColumnValue);
  ASSERT_EQ(tree.root->kids[0]->expr.operation, LO::kOuterJoin);
  EXPECT_EQ(tree.root->kids[0]->expr.join_type, 0U);
}

TEST(DecorrelateTest, CorrelatedGlobalHavingUsesMagicDomainPreservingEmpty) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "cnt",
             AggregateExpressionExp(AT::kCount, ConstantValueExp(Value(1))))}},
      std::move(sel));
  auto having = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection,
         .predicate = BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")),
                                          BO::kEquals,
                                          ConstantValueExp(Value(int64_t{0})))},
      std::move(agg));
  LogicalTree tree{.root =
                       MakeApply(MakeScan("o"), std::move(having),
                                 static_cast<uint8_t>(JoinKind::kLeftOuter))};

  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kDistinct));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kOuterJoin));
  ASSERT_TRUE(tree.root->expr.predicate.has_value());
  EXPECT_NE(
      (*tree.root->expr.predicate)->ToString().find("IS NOT DISTINCT FROM"),
      std::string::npos);
  // Inner D LEFT JOIN agg must use SQL '=' so NULL correlation keys keep
  // empty-group COUNT(*) = 0 instead of matching r.k IS NULL.
  ASSERT_EQ(tree.root->kids[1]->expr.operation, LO::kSelection);
  const auto& proj = *tree.root->kids[1]->kids[0];
  const auto& inner_lj = *proj.kids[0];
  ASSERT_EQ(inner_lj.expr.operation, LO::kOuterJoin);
  ASSERT_TRUE(inner_lj.expr.predicate.has_value());
  EXPECT_EQ((*inner_lj.expr.predicate)->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ((*inner_lj.expr.predicate)->AsBinaryExpression().Op(), BO::kEquals);
}

TEST(DecorrelateTest, MarkNullAwareWrapsCorrelationConjunctsInIsTrue) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
      MakeScan("r"));
  const Expression in_cmp = EqCol("o", "x", "r", "y");
  LogicalTree tree_3vl{.root = MakeApply(MakeScan("o"), std::move(sel),
                                         static_cast<uint8_t>(JoinKind::kMark),
                                         in_cmp)};
  DecorrelateOptions opts_3vl{.mark_null_aware = true};
  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree_3vl.root, &memo, opts_3vl), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree_3vl));
  // S5: correlated 3VL IN skips D-free fast paths and routes through
  // TryPushDependentJoin so null-safe D keys hash instead of falling back to
  // BNLJ.
  EXPECT_EQ(tree_3vl.root->expr.operation, LO::kJoin);
  EXPECT_EQ(tree_3vl.root->expr.join_type,
            static_cast<uint8_t>(JoinKind::kMark));
  EXPECT_TRUE(tree_3vl.root->expr.mark_null_aware);
  // Equi-bound domain elimination drops DISTINCT(o.c) while keeping the
  // null-safe kMark hash join on o.c <=> __dj_*.
  EXPECT_FALSE(ContainsOp(*tree_3vl.root, LO::kDistinct));
  ASSERT_TRUE(tree_3vl.root->expr.predicate.has_value());
  EXPECT_NE(
      (*tree_3vl.root->expr.predicate)->ToString().find("IS NOT DISTINCT FROM"),
      std::string::npos);

  auto sel_exists = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
      MakeScan("r"));
  LogicalTree tree_2vl{.root = MakeApply(MakeScan("o"), std::move(sel_exists),
                                         static_cast<uint8_t>(JoinKind::kMark),
                                         in_cmp)};
  ASSERT_EQ(DecorrelateTree(tree_2vl.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree_2vl));
  ASSERT_TRUE(tree_2vl.root->expr.predicate.has_value());
  EXPECT_EQ((*tree_2vl.root->expr.predicate)->ToString().find("IS TRUE"),
            std::string::npos);
}

TEST(DecorrelateTest, NullAwareAntiWrapsCorrelationInIsTrueAndKeepsEmptyKey) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
      MakeScan("r"));
  LogicalTree tree{.root =
                       MakeApply(MakeScan("o"), std::move(sel),
                                 static_cast<uint8_t>(JoinKind::kNullAwareAnti),
                                 EqCol("o", "x", "r", "y"))};
  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  // Correlated kNullAwareAnti bypasses TryDecorrelateSelection (5454fd54) and
  // lowers through naa_via_mark so 3VL NOT IN semantics remain exact.
  EXPECT_EQ(tree.root->expr.operation, LO::kProjection);
  ASSERT_EQ(tree.root->kids.size(), 1U);
  EXPECT_EQ(tree.root->kids[0]->expr.operation, LO::kSelection);
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));

  LogicalTree empty_key{
      .root = MakeApply(MakeScan("o"), MakeScan("r"),
                        static_cast<uint8_t>(JoinKind::kNullAwareAnti))};
  ASSERT_EQ(DecorrelateTree(empty_key.root), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(empty_key));
  EXPECT_EQ(empty_key.root->expr.operation, LO::kAntiJoin);
  EXPECT_EQ(empty_key.root->expr.join_type,
            static_cast<uint8_t>(JoinKind::kNullAwareAnti));
  EXPECT_FALSE(empty_key.root->expr.predicate.has_value());
}

TEST(DecorrelateTest, DemandGuardFiltersMagicDomainBeforeInnerEvaluation) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  const Expression guard =
      BinaryExpressionExp(ColumnValueExp(ColumnName("o", "flag")), BO::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  LogicalTree tree{.root = MakeApply(MakeScan("o"), std::move(sel),
                                     static_cast<uint8_t>(JoinKind::kSingle))};
  DecorrelateOptions opts{.demand_guard = guard};
  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree.root, &memo, opts), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kSemiJoin));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kDistinct));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kSelection));
  ASSERT_TRUE(tree.root->expr.predicate.has_value());
  EXPECT_NE((*tree.root->expr.predicate)->ToString().find("flag"),
            std::string::npos);
}

TEST(DecorrelateTest, CorrelatedLimitUsesRowNumberWindowWithRankingLimit) {
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto topn =
      MakeUnaryLogicalNode(LE{.operation = LO::kTopN,
                              .target_list = {NamedExpression(
                                  "v", ColumnValueExp(ColumnName("r", "v")))},
                              .sort_ascending = {false},
                              .limit_count = 2,
                              .limit_offset = 1},
                           std::move(sel));
  LogicalTree tree{.root = MakeApply(MakeScan("o"), std::move(topn),
                                     static_cast<uint8_t>(JoinKind::kSingle))};
  cascades::Memo memo = MakeSchemaMemo();
  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
  ASSERT_EQ(tree.root->kids[1]->expr.operation, LO::kSelection);
  ASSERT_EQ(tree.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
  EXPECT_EQ(tree.root->kids[1]->kids[0]->expr.ranking_limit,
            std::optional<size_t>{3});
  EXPECT_EQ(tree.root->kids[1]->kids[0]->expr.ranking_limit_slot,
            std::optional<size_t>{0});
  ASSERT_TRUE(tree.root->kids[1]->expr.predicate.has_value());
  EXPECT_NE((*tree.root->kids[1]->expr.predicate)->ToString().find("> 1"),
            std::string::npos);

  auto sel_exists = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto lim1 = MakeUnaryLogicalNode(
      LE{.operation = LO::kLimit, .limit_count = 1, .limit_offset = 0},
      std::move(sel_exists));
  LogicalTree exists_tree{.root =
                              MakeApply(MakeScan("o"), std::move(lim1),
                                        static_cast<uint8_t>(JoinKind::kSemi))};
  ASSERT_EQ(DecorrelateTree(exists_tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(exists_tree));
  EXPECT_EQ(exists_tree.root->expr.operation, LO::kSemiJoin);
  EXPECT_FALSE(ContainsOp(*exists_tree.root, LO::kLimit));

  auto sel_zero = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto lim0 = MakeUnaryLogicalNode(
      LE{.operation = LO::kLimit, .limit_count = size_t{0}, .limit_offset = 0},
      std::move(sel_zero));
  LogicalTree zero_tree{.root =
                            MakeApply(MakeScan("o"), std::move(lim0),
                                      static_cast<uint8_t>(JoinKind::kSemi))};
  EXPECT_EQ(DecorrelateTree(zero_tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(zero_tree));
  EXPECT_FALSE(ContainsOp(*zero_tree.root, LO::kApply));
  EXPECT_TRUE(ContainsOp(*zero_tree.root, LO::kEmpty));
}

TEST(DecorrelateTest, CostBasedMagicSetsSelectivityGate) {
  // `inner_cost` is the aggregation work over the inner rows (10000 rows at
  // hash_build_row = 1.5).
  EXPECT_TRUE(ShouldUseMagicSetDomain(10.0, 10000.0, 15000.0, false));
  EXPECT_FALSE(ShouldUseMagicSetDomain(8000.0, 10000.0, 15000.0, false));
  EXPECT_FALSE(ShouldUseMagicSetDomain(10.0, 10000.0, 15000.0, true));
  // No fixed selectivity cutoff: a 30%-selective domain still pays off when
  // the aggregation per inner row is expensive relative to one probe...
  EXPECT_TRUE(ShouldUseMagicSetDomain(30.0, 10000.0, 100000.0, false, 100.0));
  // ...but a 60%-selective domain over a plain hash insert does not.
  EXPECT_FALSE(ShouldUseMagicSetDomain(30.0, 10000.0, 15000.0, false, 50.0));
}

TEST(DecorrelateTest, Stage1bApplyDecorrelateInvokesNeumannKemperPass) {
  cascades::Memo memo = MakeSchemaMemo();
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "cnt",
             AggregateExpressionExp(AT::kCount, ConstantValueExp(Value(1))))}},
      std::move(sel));
  LogicalTree tree{.root = MakeApply(MakeScan("o"), std::move(agg),
                                     static_cast<uint8_t>(JoinKind::kSingle)),
                   .context_memo = &memo};

  ASSERT_SUCCESS(NormalizeLogicalTree(tree).GetStatus());
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
  EXPECT_TRUE(ContainsOp(*tree.root, LO::kOuterJoin));
}

TEST(DecorrelateTest, ReviewSoundnessGuardsAndNoOptionLeakage) {
  cascades::Memo memo = MakeSchemaMemo();
  // 1. Projection over Selection with demand_guard unnests via guarded D
  //    (never drops demand_guard or skips D filtering).
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "v", ColumnValueExp(ColumnName("r", "v")))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    DecorrelateOptions opts{.demand_guard = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("o", "flag")),
                                BO::kEquals,
                                ConstantValueExp(Value(int64_t{1})))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kDistinct));
    ASSERT_EQ(t.root->expr.operation, LO::kProjection);
    ASSERT_EQ(t.root->kids[0]->expr.operation, LO::kJoin);
    ASSERT_TRUE(t.root->kids[0]->expr.predicate.has_value());
    EXPECT_NE((*t.root->kids[0]->expr.predicate)->ToString().find("flag"),
              std::string::npos);
  }
  // 2. Global agg handles pure wrapped COUNT(*)+1 via empty-group CASE guard,
  //    and still fails closed on throwing/volatile wrappers or missing schema.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto wrapped_cnt = BinaryExpressionExp(
        AggregateExpressionExp(AT::kCount, ConstantValueExp(Value(1))),
        BO::kAdd, ConstantValueExp(Value(int64_t{1})));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("c1", wrapped_cnt)}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    ASSERT_EQ(t.root->expr.operation, LO::kProjection);
    ASSERT_EQ(t.root->expr.target_list.size(), 5U);
    EXPECT_EQ(t.root->expr.target_list[4].expression->Type(),
              TypeTag::kCaseExp);

    auto sel_div = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto throwing_cnt = BinaryExpressionExp(
        ConstantValueExp(Value(int64_t{1})), BO::kDivide,
        AggregateExpressionExp(AT::kCount, ConstantValueExp(Value(1))));
    auto agg_div = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("c1", throwing_cnt)}},
        std::move(sel_div));
    LogicalTree t_div{.root =
                          MakeApply(MakeScan("o"), std::move(agg_div),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    EXPECT_EQ(DecorrelateTree(t_div.root, &memo), 0U);
    EXPECT_EQ(t_div.root->expr.operation, LO::kApply);

    auto sel2 = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg2 = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(AT::kCount,
                                             ConstantValueExp(Value(1))))}},
        std::move(sel2));
    cascades::Memo empty_memo;
    LogicalTree t2{.root = MakeApply(MakeScan("o"), std::move(agg2),
                                     static_cast<uint8_t>(JoinKind::kSingle))};
    EXPECT_EQ(DecorrelateTree(t2.root, &empty_memo), 0U);
  }
  // 3. BuildMagicDomain fails closed when outer contains kSample/kDerivedPlan.
  {
    auto outer_sample =
        MakeUnaryLogicalNode(LE{.operation = LO::kSample}, MakeScan("o"));
    outer_sample->sample_barrier = true;
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(AT::kCount,
                                             ConstantValueExp(Value(1))))}},
        std::move(sel));
    auto having = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("", "cnt")), BO::kEquals,
               ConstantValueExp(Value(int64_t{0})))},
        std::move(agg));
    LogicalTree t{.root =
                      MakeApply(std::move(outer_sample), std::move(having),
                                static_cast<uint8_t>(JoinKind::kLeftOuter))};
    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
  }
  // 4. DecorrelateTree does not leak root mark_null_aware into nested kApply.
  {
    auto inner_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
        MakeScan("r"));
    auto nested_mark = MakeApply(MakeScan("o"), std::move(inner_sel),
                                 static_cast<uint8_t>(JoinKind::kMark),
                                 EqCol("o", "x", "r", "y"));
    auto wrap_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("o", "flag")), BO::kEquals,
               ConstantValueExp(Value(int64_t{1})))},
        std::move(nested_mark));
    LogicalTree t{.root = std::move(wrap_sel)};
    DecorrelateOptions opts{.mark_null_aware = true};
    ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
    ASSERT_TRUE(t.root->kids[0]->expr.predicate.has_value());
    EXPECT_EQ((*t.root->kids[0]->expr.predicate)->ToString().find("IS TRUE"),
              std::string::npos);
  }
}

size_t CountOp(const LogicalNode& n, LO op) {
  size_t c = n.expr.operation == op ? 1U : 0U;
  for (const auto& k : n.kids) {
    if (k) {
      c += CountOp(*k, op);
    }
  }
  return c;
}

cascades::Memo MakeMultiTableMemo() {
  cascades::Memo memo;
  auto mk_sc = [](const std::string& name) {
    return Schema(
        name, {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
               Column("v", ValueType::kInt64)});
  };
  memo.SetTableSchemas({{"a", mk_sc("a")},
                        {"b", mk_sc("b")},
                        {"c", mk_sc("c")},
                        {"d", mk_sc("d")}});
  return memo;
}

TEST(DecorrelateTest, TopDownMultiLevelNestedApplyUnnestsInOnePass) {
  cascades::Memo memo = MakeMultiTableMemo();

  auto inner_2 = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection,
         .predicate = BinaryExpressionExp(EqCol("c", "k", "b", "k"), BO::kAnd,
                                          EqCol("c", "c", "a", "c"))},
      MakeScan("c"));
  auto apply_2 = MakeApply(MakeScan("b"), std::move(inner_2),
                           static_cast<uint8_t>(JoinKind::kSemi));
  auto apply_1 = MakeApply(MakeScan("a"), std::move(apply_2),
                           static_cast<uint8_t>(JoinKind::kSemi));
  LogicalTree tree2{.root = std::move(apply_1)};

  const size_t rw2 = DecorrelateTree(tree2.root, &memo);

  EXPECT_EQ(rw2, 2U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree2));
  EXPECT_FALSE(ContainsOp(*tree2.root, LO::kApply));
  EXPECT_EQ(DecorrelateTree(tree2.root, &memo), 0U);

  auto d_sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection,
         .predicate = BinaryExpressionExp(
             BinaryExpressionExp(EqCol("d", "k", "c", "k"), BO::kAnd,
                                 EqCol("d", "c", "b", "c")),
             BO::kAnd, EqCol("d", "v", "a", "v"))},
      MakeScan("d"));
  auto lvl3 = MakeApply(MakeScan("c"), std::move(d_sel),
                        static_cast<uint8_t>(JoinKind::kSemi));
  auto b_sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
      MakeScan("b"));
  auto lvl2 = MakeApply(std::move(b_sel), std::move(lvl3),
                        static_cast<uint8_t>(JoinKind::kSemi));
  auto lvl1 = MakeApply(MakeScan("a"), std::move(lvl2),
                        static_cast<uint8_t>(JoinKind::kSemi));
  LogicalTree tree3{.root = std::move(lvl1)};

  const size_t rw3 = DecorrelateTree(tree3.root, &memo);

  EXPECT_EQ(rw3, 3U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree3));
  EXPECT_FALSE(ContainsOp(*tree3.root, LO::kApply));
  EXPECT_EQ(DecorrelateTree(tree3.root, &memo), 0U);
}

TEST(DecorrelateTest, PushDependentJoinCoversJoinWindowSortTopNSetOpUnnest) {
  cascades::Memo memo = MakeMultiTableMemo();

  // 1. Inner Join with left-only correlation pushes D into left arm only.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("b", "k")), BO::kLessThan,
               ColumnValueExp(ColumnName("a", "k")))},
        MakeScan("b"));
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(std::move(b_sel));
    jkids.push_back(MakeScan("c"));
    auto inner_j = MakeLogicalNode(
        LE{.operation = LO::kJoin, .predicate = EqCol("b", "c", "c", "c")},
        std::move(jkids), {"b", "c"});
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(inner_j),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_EQ(CountOp(*t.root, LO::kDistinct), 1U);
  }

  // 2. Inner Join with both-sides correlation joins dl <=> dr.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("b", "k")), BO::kLessThan,
               ColumnValueExp(ColumnName("a", "k")))},
        MakeScan("b"));
    auto c_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c", "k")), BO::kLessThan,
               ColumnValueExp(ColumnName("a", "k")))},
        MakeScan("c"));
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(std::move(b_sel));
    jkids.push_back(std::move(c_sel));
    auto inner_j = MakeLogicalNode(
        LE{.operation = LO::kJoin, .predicate = EqCol("b", "c", "c", "c")},
        std::move(jkids), {"b", "c"});
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(inner_j),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_EQ(CountOp(*t.root, LO::kDistinct), 2U);
  }

  // 3. FullOuter inside inner coalesces dl/dr cleanly.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(std::move(b_sel));
    jkids.push_back(MakeScan("c"));
    auto inner_fo = MakeLogicalNode(LE{.operation = LO::kOuterJoin,
                                       .predicate = EqCol("b", "c", "c", "c"),
                                       .join_type = 2},
                                    std::move(jkids), {"b", "c"});
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(inner_fo),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kOuterJoin));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kProjection));
  }

  // 4. Window inside inner prepends D to partition_by and keeps ranking_limit.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp(ColumnName("b", "c"))};
    wf->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp(ColumnName("b", "v")),
                        .ascending = false}};
    auto win =
        MakeUnaryLogicalNode(LE{.operation = LO::kWindow,
                                .target_list = {NamedExpression("rn", wf)},
                                .ranking_limit = 3,
                                .ranking_limit_slot = size_t{0}},
                             std::move(b_sel));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(win),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    ASSERT_EQ(t.root->kids[1]->expr.operation, LO::kWindow);
    EXPECT_EQ(t.root->kids[1]->expr.ranking_limit, std::optional<size_t>{3});
    EXPECT_EQ(t.root->kids[1]->expr.ranking_limit_slot,
              std::optional<size_t>{0});
    const auto& out_wf = t.root->kids[1]
                             ->expr.target_list[0]
                             .expression->AsWindowFunctionCallExpression();
    EXPECT_EQ(out_wf.partition_by.size(), 2U);
  }

  // 5. TopN WITH TIES uses RANK() with ranking_limit.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    auto topn =
        MakeUnaryLogicalNode(LE{.operation = LO::kTopN,
                                .target_list = {NamedExpression(
                                    "v", ColumnValueExp(ColumnName("b", "v")))},
                                .sort_ascending = {false},
                                .limit_count = 2,
                                .limit_offset = 0,
                                .with_ties = true},
                             std::move(b_sel));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(topn),
                                    static_cast<uint8_t>(JoinKind::kSingle))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    ASSERT_EQ(t.root->kids[1]->expr.operation, LO::kSelection);
    ASSERT_EQ(t.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
    const auto& out_wf = t.root->kids[1]
                             ->kids[0]
                             ->expr.target_list[0]
                             .expression->AsWindowFunctionCallExpression();
    EXPECT_EQ(out_wf.function, "RANK");
    EXPECT_EQ(t.root->kids[1]->kids[0]->expr.ranking_limit,
              std::optional<size_t>{2});
    EXPECT_EQ(t.root->kids[1]->kids[0]->expr.ranking_limit_slot,
              std::optional<size_t>{0});
  }

  // 6. SetOp (UNION ALL) aligns D columns positionally across branches.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    auto c_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("c", "k", "a", "k")},
        MakeScan("c"));
    std::vector<std::unique_ptr<LogicalNode>> skids;
    skids.push_back(std::move(b_sel));
    skids.push_back(std::move(c_sel));
    auto ua = MakeLogicalNode(LE{.operation = LO::kUnionAll}, std::move(skids),
                              {"b", "c"});
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(ua),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    ASSERT_EQ(t.root->kids[1]->expr.operation, LO::kUnionAll);
    EXPECT_EQ(t.root->kids[1]->kids[0]->expr.operation, LO::kProjection);
    EXPECT_EQ(t.root->kids[1]->kids[1]->expr.operation, LO::kProjection);
    EXPECT_EQ(t.root->kids[1]->kids[0]->expr.target_list.size(),
              t.root->kids[1]->kids[1]->expr.target_list.size());
  }

  // 7. Distinct, Sort, Unnest, and non-equi global agg + HAVING all unnest.
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("b", "v")), BO::kGreaterThan,
               ColumnValueExp(ColumnName("a", "v")))},
        MakeScan("b"));
    auto dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(b_sel));
    auto sorted =
        MakeUnaryLogicalNode(LE{.operation = LO::kSort,
                                .target_list = {NamedExpression(
                                    "v", ColumnValueExp(ColumnName("b", "v")))},
                                .sort_ascending = {true}},
                             std::move(dist));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(sorted),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kDistinct));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kSort));
  }
  {
    auto b_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("b", "v")), BO::kGreaterThan,
               ColumnValueExp(ColumnName("a", "v")))},
        MakeScan("b"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(AT::kCount,
                                             ConstantValueExp(Value(1))))}},
        std::move(b_sel));
    auto having = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("", "cnt")), BO::kEquals,
               ConstantValueExp(Value(int64_t{0})))},
        std::move(agg));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(having),
                                    static_cast<uint8_t>(JoinKind::kSingle))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kOuterJoin));
  }
  {
    auto unnest = MakeUnaryLogicalNode(
        LE{.operation = LO::kUnnest,
           .predicate = ColumnValueExp(ColumnName("a", "v")),
           .unnest_alias = "elem"},
        MakeLogicalNode(LE{.operation = LO::kDummyScan}, {}, {}));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(unnest),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kUnnest));
  }
}

TEST(DecorrelateTest, WrappedGlobalAggAndCollationVolatileSafetyGuards) {
  cascades::Memo memo;
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema osc("o", {Column("k", ValueType::kInt64), ci_col});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  memo.SetTableSchemas({{"o", osc}, {"r", rsc}});

  // COALESCE(SUM(v), -1), APPROX_COUNT_DISTINCT, LOGICAL_AND unnest cleanly.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto coal_sum = FunctionCallExp(
        "COALESCE",
        {AggregateExpressionExp(AT::kSum, ColumnValueExp(ColumnName("r", "v"))),
         ConstantValueExp(Value(int64_t{-1}))});
    auto acd = AggregateExpressionExp(AT::kApproxCountDistinct,
                                      ColumnValueExp(ColumnName("r", "v")));
    auto land = AggregateExpressionExp(AT::kLogicalAnd,
                                       ColumnValueExp(ColumnName("r", "v")));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("sum_v", coal_sum),
                           NamedExpression("d", acd),
                           NamedExpression("la", land)}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    ASSERT_EQ(t.root->expr.operation, LO::kProjection);
    ASSERT_EQ(t.root->expr.target_list.size(), 5U);
    EXPECT_EQ(t.root->expr.target_list[2].expression->Type(),
              TypeTag::kCaseExp);
    EXPECT_EQ(t.root->expr.target_list[3].expression->Type(),
              TypeTag::kFunctionCallExp);
    EXPECT_EQ(t.root->expr.target_list[4].expression->Type(),
              TypeTag::kColumnValue);
  }

  // Unqualified inner output alias colliding with outer `o.s` fails closed.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "s", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }

  // und:ci outer VARCHAR observed case-sensitively via ASCII(o.s) fails closed.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("r", "v")), BO::kEquals,
               FunctionCallExp("ASCII",
                               {ColumnValueExp(ColumnName("o", "s"))}))},
        MakeScan("r"));
    auto dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(dist),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }

  // Volatile inner (RAND()) fails closed in PushD so per-row volatility holds.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               EqCol("r", "k", "o", "k"), BO::kAnd,
               BinaryExpressionExp(FunctionCallExp("RAND", {}), BO::kLessThan,
                                   ConstantValueExp(Value(0.5))))},
        MakeScan("r"));
    auto dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(dist),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }
}

TEST(DecorrelateTest, CostBasedMagicSetsNdvAndMemoRelationRows) {
  EXPECT_TRUE(ShouldUseMagicSetDomain(10.0, 10000.0, 15000.0, false, 1000.0));
  EXPECT_FALSE(ShouldUseMagicSetDomain(10.0, 10000.0, 15000.0, false, 20.0));
  EXPECT_FALSE(ShouldUseMagicSetDomain(10.0, 10000.0, 5000.0, false, 1000.0));
  EXPECT_FALSE(ShouldUseMagicSetDomain(std::numeric_limits<double>::quiet_NaN(),
                                       10000.0, 50000.0, false));
  EXPECT_FALSE(ShouldUseMagicSetDomain(
      10.0, std::numeric_limits<double>::infinity(), 50000.0, false));

  cascades::Memo small_outer = MakeSchemaMemo();
  small_outer.SetRelationRows({{"o", 10.0}, {"r", 100000.0}});
  auto sel1 = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg1 = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "s", AggregateExpressionExp(
                      AT::kSum, ColumnValueExp(ColumnName("r", "v"))))},
         .grouping_sets = {ColumnValueExp(ColumnName("r", "c"))}},
      std::move(sel1));
  LogicalTree t_small{.root =
                          MakeApply(MakeScan("o"), std::move(agg1),
                                    static_cast<uint8_t>(JoinKind::kInner))};

  ASSERT_EQ(DecorrelateTree(t_small.root, &small_outer), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t_small));
  EXPECT_TRUE(ContainsOp(*t_small.root, LO::kSemiJoin));

  cascades::Memo big_outer = MakeSchemaMemo();
  big_outer.SetRelationRows({{"o", 80000.0}, {"r", 100000.0}});
  auto sel2 = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg2 = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "s", AggregateExpressionExp(
                      AT::kSum, ColumnValueExp(ColumnName("r", "v"))))},
         .grouping_sets = {ColumnValueExp(ColumnName("r", "c"))}},
      std::move(sel2));
  LogicalTree t_big{.root = MakeApply(MakeScan("o"), std::move(agg2),
                                      static_cast<uint8_t>(JoinKind::kInner))};

  ASSERT_EQ(DecorrelateTree(t_big.root, &big_outer), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t_big));
  EXPECT_FALSE(ContainsOp(*t_big.root, LO::kSemiJoin));

  // Multi-table inner join: outer=40 rows, fact=100k rows, dim=50 rows.
  // Correlating on dim.k infers inner_ndv=50 (the domain matches 80% of the
  // rows, so probing every inner row costs more than it saves -> no Magic
  // Set), while correlating on fact.k infers inner_ndv=100k (the domain
  // matches 0.04% -> Magic Set).
  auto build_join_inner_apply = [&](const char* corr_rel) {
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(MakeScan("fact"));
    jkids.push_back(MakeScan("dim"));
    auto inner_join = MakeLogicalNode(
        LE{.operation = LO::kJoin, .predicate = EqCol("fact", "d", "dim", "k")},
        std::move(jkids), {"dim", "fact"}, "j");
    auto sel =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = EqCol(corr_rel, "k", "o", "k")},
                             std::move(inner_join));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "s", AggregateExpressionExp(
                        AT::kSum, ColumnValueExp(ColumnName("fact", "v"))))},
           .grouping_sets = {ColumnValueExp(ColumnName("fact", "c"))}},
        std::move(sel));
    return LogicalTree{.root =
                           MakeApply(MakeScan("o"), std::move(agg),
                                     static_cast<uint8_t>(JoinKind::kInner))};
  };
  cascades::Memo join_memo;
  const Schema sc_o("o", {Column("k", ValueType::kInt64)});
  const Schema sc_fact(
      "fact", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64),
               Column("c", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema sc_dim("dim", {Column("k", ValueType::kInt64)});
  join_memo.SetTableSchemas({{"o", sc_o}, {"fact", sc_fact}, {"dim", sc_dim}});
  join_memo.SetRelationRows({{"o", 40.0}, {"fact", 100000.0}, {"dim", 50.0}});
  LogicalTree t_dim = build_join_inner_apply("dim");
  LogicalTree t_fact = build_join_inner_apply("fact");

  ASSERT_EQ(DecorrelateTree(t_dim.root, &join_memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t_dim));
  EXPECT_FALSE(ContainsOp(*t_dim.root, LO::kSemiJoin));

  ASSERT_EQ(DecorrelateTree(t_fact.root, &join_memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t_fact));
  EXPECT_TRUE(ContainsOp(*t_fact.root, LO::kSemiJoin));
}

TEST(DecorrelateTest, PostUnnestSingleNullAwareAntiAndMarkReductions) {
  cascades::Memo memo;
  Column o_k("k", ValueType::kInt64, Constraint(Constraint::kNotNull));
  Column o_n("n", ValueType::kInt64);
  Column o_s_ci("s", ValueType::kVarChar);
  o_s_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column r_pk("k", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
  Column r_n("n", ValueType::kInt64);
  Column r_s_bin("s", ValueType::kVarChar, Constraint(Constraint::kUnique));
  r_s_bin.SetNotNull(true);
  memo.SetTableSchemas({{"o", Schema("o", {o_k, o_n, o_s_ci})},
                        {"r", Schema("r", {r_pk, r_n, r_s_bin})}});

  // 1. SingleJoin -> LeftOuter when RHS equi-key is PK-unique; stays kSingle
  //    on non-unique key or und:ci vs binary collation mismatch.
  {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(MakeScan("o"));
    kids.push_back(MakeScan("r"));
    LogicalTree t{.root = MakeLogicalNode(
                      LE{.operation = LO::kJoin,
                         .predicate = EqCol("o", "k", "r", "k"),
                         .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
                      std::move(kids), {"o", "r"}),
                  .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->expr.operation, LO::kOuterJoin);
    EXPECT_EQ(t.root->expr.join_type, 0U);
  }
  {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(MakeScan("o"));
    kids.push_back(MakeScan("r"));
    LogicalTree t{.root = MakeLogicalNode(
                      LE{.operation = LO::kJoin,
                         .predicate = EqCol("o", "s", "r", "s"),
                         .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
                      std::move(kids), {"o", "r"}),
                  .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->expr.operation, LO::kJoin);
    EXPECT_EQ(t.root->expr.join_type, static_cast<uint8_t>(JoinKind::kSingle));
  }

  // 2. NullAwareAnti -> Anti when both keys NOT NULL; stays kNullAwareAnti on
  //    nullable keys.
  {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(MakeScan("o"));
    kids.push_back(MakeScan("r"));
    LogicalTree t{
        .root = MakeLogicalNode(
            LE{.operation = LO::kAntiJoin,
               .predicate = EqCol("o", "k", "r", "k"),
               .join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti)},
            std::move(kids), {"o", "r"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->expr.operation, LO::kAntiJoin);
    EXPECT_EQ(t.root->expr.join_type, 0U);
  }
  {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(MakeScan("o"));
    kids.push_back(MakeScan("r"));
    LogicalTree t{
        .root = MakeLogicalNode(
            LE{.operation = LO::kAntiJoin,
               .predicate = EqCol("o", "n", "r", "n"),
               .join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti)},
            std::move(kids), {"o", "r"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->expr.operation, LO::kAntiJoin);
    EXPECT_EQ(t.root->expr.join_type,
              static_cast<uint8_t>(JoinKind::kNullAwareAnti));
  }

  // 3. MarkJoin -> Semi / Anti / NullAwareAnti across 2VL and 3VL predicates.
  auto make_mark_proj = [&](Expression sel_pred, bool mk_na,
                            Expression join_pred, bool keep_mk_in_proj) {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(MakeScan("o"));
    kids.push_back(MakeScan("r"));
    auto mk =
        MakeLogicalNode(LE{.operation = LO::kJoin,
                           .predicate = std::move(join_pred),
                           .join_type = static_cast<uint8_t>(JoinKind::kMark),
                           .mark_column = ColumnName("", "mk"),
                           .mark_null_aware = mk_na},
                        std::move(kids), {"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(sel_pred)},
        std::move(mk));
    std::vector<NamedExpression> outs{
        NamedExpression("k", ColumnValueExp(ColumnName("o", "k")))};
    if (keep_mk_in_proj) {
      outs.emplace_back("mk", ColumnValueExp(ColumnName("", "mk")));
    }
    return LogicalTree{
        .root = MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection, .target_list = std::move(outs)},
            std::move(sel)),
        .context_memo = &memo};
  };

  const Expression mk_col = ColumnValueExp(ColumnName("", "mk"));
  {
    LogicalTree t =
        make_mark_proj(mk_col, true, EqCol("o", "n", "r", "n"), false);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kSemiJoin);
  }
  {
    LogicalTree t = make_mark_proj(UnaryExpressionExp(mk_col, UO::kNot), false,
                                   EqCol("o", "n", "r", "n"), false);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kAntiJoin);
    EXPECT_EQ(t.root->kids[0]->expr.join_type, 0U);
  }
  {
    LogicalTree t = make_mark_proj(UnaryExpressionExp(mk_col, UO::kNot), true,
                                   EqCol("o", "n", "r", "n"), false);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kAntiJoin);
    EXPECT_EQ(t.root->kids[0]->expr.join_type,
              static_cast<uint8_t>(JoinKind::kNullAwareAnti));
  }
  {
    LogicalTree t = make_mark_proj(UnaryExpressionExp(mk_col, UO::kIsNotTrue),
                                   true, EqCol("o", "n", "r", "n"), false);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kAntiJoin);
    EXPECT_EQ(t.root->kids[0]->expr.join_type, 0U);
  }
  // 3VL NOT mk with correlated null-safe key + residual must remain kMark.
  {
    const Expression corr_in = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("o", "k")),
                            BO::kIsNotDistinctFrom,
                            ColumnValueExp(ColumnName("r", "k"))),
        BO::kAnd, EqCol("o", "n", "r", "n"));
    LogicalTree t = make_mark_proj(UnaryExpressionExp(mk_col, UO::kNot), true,
                                   corr_in, false);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kSelection);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.operation, LO::kJoin);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.join_type,
              static_cast<uint8_t>(JoinKind::kMark));
  }
  // Enclosing Projection referencing mk must NOT drop mk.
  {
    LogicalTree t =
        make_mark_proj(mk_col, false, EqCol("o", "n", "r", "n"), true);
    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kSelection);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.operation, LO::kJoin);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.join_type,
              static_cast<uint8_t>(JoinKind::kMark));
  }
}

std::vector<Row> DrainPlan(const Plan& plan, TransactionContext& ctx) {
  auto exec_or = PipelineLowering::LowerToExecutor(plan, ctx);
  EXPECT_TRUE(exec_or.HasValue()) << ToString(exec_or.GetStatus());
  if (!exec_or.HasValue()) {
    return {};
  }
  Executor exec = exec_or.MoveValue();
  std::vector<Row> out;
  DataChunk chunk;
  while (exec->NextBatch(&chunk, 128)) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.push_back(chunk.RowAt(i));
    }
  }
  return out;
}

const ProductPlan* FindMarkProductPlan(const PlanBase* p) {
  if (p == nullptr) {
    return nullptr;
  }
  if (p->NodeKind() == PlanKind::kProduct) {
    const auto* pp = static_cast<const ProductPlan*>(p);
    if (pp->Kind() == JoinKind::kMark) {
      return pp;
    }
  }
  for (const PlanBase* ch : p->PlanChildren()) {
    if (const auto* hit = FindMarkProductPlan(ch)) {
      return hit;
    }
  }
  return nullptr;
}

TEST(DecorrelateTest, Correlated3VlMarkNullAwareAntiAndNestedApplyExecuteE2E) {
  const std::string db_name = "decorr_e2e_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext setup = db->BeginContext();
  const Schema sc_o(
      "o", {Column("id", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("x", ValueType::kInt64)});
  const Schema sc_r(
      "r", {Column("c", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema sc_b(
      "b", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const Schema sc_c(
      "c", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
  ASSERT_SUCCESS(db->CreateTable(setup, sc_o).GetStatus());
  ASSERT_SUCCESS(db->CreateTable(setup, sc_r).GetStatus());
  ASSERT_SUCCESS(db->CreateTable(setup, sc_b).GetStatus());
  ASSERT_SUCCESS(db->CreateTable(setup, sc_c).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_o, setup.GetTable("o"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_r, setup.GetTable("r"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_b, setup.GetTable("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_c, setup.GetTable("c"));

  // Outer o:
  //   id=1: c=10, x=1    (bucket c=10 has y in {1, NULL} -> IN is TRUE)
  //   id=2: c=10, x=2    (bucket c=10 has y in {1, NULL} -> IN is NULL)
  //   id=3: c=20, x=2    (bucket c=20 has y in {3}       -> IN is FALSE)
  //   id=4: c=20, x=NULL (bucket c=20 has y in {3}       -> IN is NULL)
  //   id=5: c=30, x=NULL (bucket c=30 is empty           -> IN is FALSE)
  for (const Row& r : std::vector<Row>{Row({Value(1), Value(10), Value(1)}),
                                       Row({Value(2), Value(10), Value(2)}),
                                       Row({Value(3), Value(20), Value(2)}),
                                       Row({Value(4), Value(20), Value()}),
                                       Row({Value(5), Value(30), Value()})}) {
    ASSERT_SUCCESS(tbl_o->Insert(setup.txn_, r).GetStatus());
  }
  for (const Row& r :
       std::vector<Row>{Row({Value(10), Value(1)}), Row({Value(10), Value()}),
                        Row({Value(20), Value(3)})}) {
    ASSERT_SUCCESS(tbl_r->Insert(setup.txn_, r).GetStatus());
  }
  for (const Row& r : std::vector<Row>{Row({Value(1), Value(10)}),
                                       Row({Value(2), Value(20)})}) {
    ASSERT_SUCCESS(tbl_b->Insert(setup.txn_, r).GetStatus());
  }
  for (const Row& r : std::vector<Row>{Row({Value(1), Value(10)}),
                                       Row({Value(2), Value(99)})}) {
    ASSERT_SUCCESS(tbl_c->Insert(setup.txn_, r).GetStatus());
  }
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext stats_tx = db->BeginContext();
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "o"));
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "r"));
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "b"));
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "c"));
  ASSERT_SUCCESS(stats_tx.PreCommit());

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_o,
                        tx.GetStats("o"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_r,
                        tx.GetStats("r"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_b,
                        tx.GetStats("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_c,
                        tx.GetStats("c"));
  cascades::RuleContext rc;
  rc.transaction = &tx;
  rc.tables = {{"o", tbl_o}, {"r", tbl_r}, {"b", tbl_b}, {"c", tbl_c}};
  rc.statistics = {{"o", st_o}, {"r", st_r}, {"b", st_b}, {"c", st_c}};

  // A. Correlated 3VL kMark (`o.x IN (SELECT DISTINCT r.y FROM r WHERE r.c =
  //    o.c)`) pushes D -> all-null-safe hash join on `o.c <=> d.c` + residual
  //    `o.x = r.y` and produces exact 3VL results.
  {
    cascades::Memo memo;
    memo.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    (void)memo.Build({"o", "r"});
    auto r_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
        MakeScan("r"));
    auto r_dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(r_sel));
    auto apply = MakeApply(MakeScan("o"), std::move(r_dist),
                           static_cast<uint8_t>(JoinKind::kMark),
                           EqCol("o", "x", "r", "y"));
    apply->expr.mark_column = ColumnName("", "in_mk");
    apply->expr.mark_null_aware = true;
    LogicalTree tree{.root = std::move(apply), .context_memo = &memo};

    ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root_gid,
                          ImportLogicalTreeIntoMemo(tree, memo));
    cascades::SearchEngine eng(std::move(memo), cascades::RuleSet::Default());
    const auto best = eng.Optimize(root_gid, cascades::PhysicalProperties{},
                                   DefaultImplementationRules(), rc);

    ASSERT_TRUE(best.has_value());
    const ProductPlan* mk_plan = FindMarkProductPlan(best->plan.get());
    ASSERT_NE(mk_plan, nullptr);
    EXPECT_TRUE(mk_plan->MarkNullAware());
    EXPECT_EQ(mk_plan->MarkColumn().name, "in_mk");
    ASSERT_EQ(mk_plan->LeftKeys().size(), 1U);
    ASSERT_EQ(mk_plan->KeyNullSafe().size(), 1U);
    EXPECT_TRUE(mk_plan->KeyNullSafe()[0]);
    EXPECT_NE(mk_plan->ResidualNote(), nullptr);

    std::vector<Row> rows = DrainPlan(best->plan, tx);
    ASSERT_EQ(rows.size(), 5U);
    std::unordered_map<int64_t, std::optional<int64_t>> by_id;
    for (const Row& row : rows) {
      const int64_t id = row[0].value.int_value;
      by_id[id] = row[3].IsNull()
                      ? std::nullopt
                      : std::optional<int64_t>(row[3].value.int_value);
    }
    EXPECT_EQ(by_id[1], std::optional<int64_t>{1});
    EXPECT_EQ(by_id[2], std::nullopt);
    EXPECT_EQ(by_id[3], std::optional<int64_t>{0});
    EXPECT_EQ(by_id[4], std::nullopt);
    EXPECT_EQ(by_id[5], std::optional<int64_t>{0});
  }

  // B. Correlated kNullAwareAnti (`o.x NOT IN (SELECT DISTINCT r.y FROM r
  //    WHERE r.c = o.c)`) lowers via 3VL kMark -> Selection(NOT mk) ->
  //    Projection(o) and keeps ONLY id=3 and id=5.
  {
    cascades::Memo memo;
    memo.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    (void)memo.Build({"o", "r"});
    auto r_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "c", "o", "c")},
        MakeScan("r"));
    auto r_dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(r_sel));
    auto apply = MakeApply(MakeScan("o"), std::move(r_dist),
                           static_cast<uint8_t>(JoinKind::kNullAwareAnti),
                           EqCol("o", "x", "r", "y"));
    LogicalTree tree{.root = std::move(apply), .context_memo = &memo};

    ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root_gid,
                          ImportLogicalTreeIntoMemo(tree, memo));
    cascades::SearchEngine eng(std::move(memo), cascades::RuleSet::Default());
    const auto best = eng.Optimize(root_gid, cascades::PhysicalProperties{},
                                   DefaultImplementationRules(), rc);

    ASSERT_TRUE(best.has_value());
    std::vector<Row> rows = DrainPlan(best->plan, tx);
    std::vector<int64_t> ids;
    for (const Row& row : rows) {
      ids.push_back(row[0].value.int_value);
    }
    std::ranges::sort(ids);
    EXPECT_EQ(ids, (std::vector<int64_t>{3, 5}));
  }

  // C. 2-level nested correlated EXISTS over real tables executes end-to-end
  //    and matches o.id in {1, 2} (c=10 -> b(1,10) -> c(1,10)).
  {
    cascades::Memo memo;
    memo.SetTableSchemas({{"o", sc_o}, {"b", sc_b}, {"c", sc_c}});
    (void)memo.Build({"o", "b", "c"});
    auto c_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(EqCol("c", "k", "b", "k"), BO::kAnd,
                                            EqCol("c", "c", "o", "c"))},
        MakeScan("c"));
    auto inner_apply = MakeApply(MakeScan("b"), std::move(c_sel),
                                 static_cast<uint8_t>(JoinKind::kSemi));
    auto outer_apply = MakeApply(MakeScan("o"), std::move(inner_apply),
                                 static_cast<uint8_t>(JoinKind::kSemi));
    LogicalTree tree{.root = std::move(outer_apply), .context_memo = &memo};

    ASSERT_EQ(DecorrelateTree(tree.root, &memo), 2U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root_gid,
                          ImportLogicalTreeIntoMemo(tree, memo));
    cascades::SearchEngine eng(std::move(memo), cascades::RuleSet::Default());
    const auto best = eng.Optimize(root_gid, cascades::PhysicalProperties{},
                                   DefaultImplementationRules(), rc);

    ASSERT_TRUE(best.has_value());
    std::vector<Row> rows = DrainPlan(best->plan, tx);
    std::vector<int64_t> ids;
    for (const Row& row : rows) {
      ids.push_back(row[0].value.int_value);
    }
    std::ranges::sort(ids);
    EXPECT_EQ(ids, (std::vector<int64_t>{1, 2}));
  }

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(DecorrelateTest, ReviewB1ThroughB6SoundnessAndEndToEndRegressions) {
  cascades::Memo memo = MakeMultiTableMemo();

  // B1: WITH TIES + OFFSET > 0 and prior_limit_offset != 0 fail closed in both
  // TryDecorrelateLimitOrTopN (equi) and PushDependentJoin (non-equi).
  {
    auto mk_topn = [&](Expression pred, size_t offset, bool with_ties,
                       size_t prior_offset) {
      auto sel = MakeUnaryLogicalNode(
          LE{.operation = LO::kSelection, .predicate = std::move(pred)},
          MakeScan("b"));
      auto topn = MakeUnaryLogicalNode(
          LE{.operation = LO::kTopN,
             .target_list = {NamedExpression(
                 "v", ColumnValueExp(ColumnName("b", "v")))},
             .sort_ascending = {true},
             .limit_count = size_t{1},
             .limit_offset = offset,
             .prior_limit_offset = prior_offset,
             .with_ties = with_ties},
          std::move(sel));
      return LogicalTree{.root =
                             MakeApply(MakeScan("a"), std::move(topn),
                                       static_cast<uint8_t>(JoinKind::kInner))};
    };
    const Expression non_equi = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "k")), BO::kGreaterThan,
        ColumnValueExp(ColumnName("a", "k")));

    LogicalTree t_ties_off_eq = mk_topn(EqCol("b", "k", "a", "k"), 1, true, 0);
    LogicalTree t_ties_off_ne = mk_topn(non_equi, 1, true, 0);
    LogicalTree t_prior_eq = mk_topn(EqCol("b", "k", "a", "k"), 0, false, 2);
    LogicalTree t_prior_ne = mk_topn(non_equi, 0, false, 2);
    LogicalTree t_ties_zero = mk_topn(EqCol("b", "k", "a", "k"), 0, true, 0);

    EXPECT_EQ(DecorrelateTree(t_ties_off_eq.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(t_ties_off_ne.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(t_prior_eq.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(t_prior_ne.root, &memo), 0U);
    ASSERT_EQ(DecorrelateTree(t_ties_zero.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t_ties_zero));
    ASSERT_EQ(t_ties_zero.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
    EXPECT_TRUE(t_ties_zero.root->kids[1]
                    ->kids[0]
                    ->expr.target_list[0]
                    .name.starts_with("__corr_rn_"));
  }

  // B3a: partition_by-grouped aggregation is NOT misclassified as global, and
  // empty aggregate alias names fail closed.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))},
           .partition_by = {ColumnValueExp(ColumnName("b", "c"))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kInner))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_EQ(t.root->expr.operation, LO::kJoin);
    EXPECT_EQ(t.root->expr.join_type, 0U);
    EXPECT_FALSE(ContainsOp(*t.root, LO::kOuterJoin));
  }
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        MakeScan("b"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "", AggregateExpressionExp(
                       AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }

  // B4: Bare user aliases must neither cause false correlation nor false
  // uncorrelation nor bypass und:ci collation guards.
  {
    auto outer = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "k", ColumnValueExp(ColumnName("a", "k")))}},
        MakeScan("a"));
    auto inner_sel =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("", "k")),
                                    BO::kEquals, ConstantValueExp(Value(5)))},
                             MakeScan("b"));
    auto inner_agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "c", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(inner_sel));
    LogicalTree t{.root = MakeApply(std::move(outer), std::move(inner_agg),
                                    static_cast<uint8_t>(JoinKind::kInner))};

    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_EQ(t.root->expr.operation, LO::kCrossJoin);
    EXPECT_EQ(CountOp(*t.root, LO::kDistinct), 0U);
  }
  {
    auto outer = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "x", ColumnValueExp(ColumnName("a", "k")))}},
        MakeScan("a"));
    auto inner_proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "x",
               BinaryExpressionExp(ColumnValueExp(ColumnName("", "x")),
                                   BO::kAdd, ConstantValueExp(Value(1))))}},
        MakeScan("b"));
    LogicalTree t{.root = MakeApply(std::move(outer), std::move(inner_proj),
                                    static_cast<uint8_t>(JoinKind::kInner))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }
  {
    cascades::Memo ci_memo;
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    ci_memo.SetTableSchemas(
        {{"o", Schema("o", {Column("k", ValueType::kInt64), ci_col})},
         {"r", Schema("r", {Column("k", ValueType::kInt64),
                            Column("s", ValueType::kVarChar)})}});
    auto outer_alias = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "x", ColumnValueExp(ColumnName("o", "s")))}},
        MakeScan("o"));
    auto inner_ascii = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               FunctionCallExp("ASCII", {ColumnValueExp(ColumnName("", "x"))}),
               BO::kEquals, ConstantValueExp(Value(65)))},
        MakeScan("r"));
    LogicalTree t_alias{
        .root = MakeApply(std::move(outer_alias), std::move(inner_ascii),
                          static_cast<uint8_t>(JoinKind::kSemi))};

    EXPECT_EQ(DecorrelateTree(t_alias.root, &ci_memo), 0U);
    EXPECT_EQ(t_alias.root->expr.operation, LO::kApply);

    // Schema-aware und:ci comparison o.s = r.s in PushD succeeds, whereas
    // explicit binary collation comparison o.s = COLLATE(r.s, 'binary') fails.
    auto ci_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("o", "s", "r", "s")},
        MakeScan("r"));
    auto ci_dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(ci_sel));
    LogicalTree t_ci_ok{.root =
                            MakeApply(MakeScan("o"), std::move(ci_dist),
                                      static_cast<uint8_t>(JoinKind::kSemi))};
    EXPECT_EQ(DecorrelateTree(t_ci_ok.root, &ci_memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t_ci_ok));

    auto bin_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("o", "s")), BO::kEquals,
               FunctionCallExp("COLLATE",
                               {ColumnValueExp(ColumnName("r", "s")),
                                ConstantValueExp(Value("binary"))}))},
        MakeScan("r"));
    auto bin_dist = MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                         std::move(bin_sel));
    LogicalTree t_bin_bad{.root =
                              MakeApply(MakeScan("o"), std::move(bin_dist),
                                        static_cast<uint8_t>(JoinKind::kSemi))};
    EXPECT_EQ(DecorrelateTree(t_bin_bad.root, &ci_memo), 0U);
    EXPECT_EQ(t_bin_bad.root->expr.operation, LO::kApply);

    // Compound expression hiding binary collation (COALESCE(COLLATE(...)))
    // and binary-collated string literal must also fail closed.
    auto coal_bin_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("o", "s")), BO::kEquals,
               FunctionCallExp(
                   "COALESCE",
                   {FunctionCallExp("COLLATE",
                                    {ColumnValueExp(ColumnName("r", "s")),
                                     ConstantValueExp(Value("binary"))}),
                    ConstantValueExp(Value("x"))}))},
        MakeScan("r"));
    auto coal_bin_dist = MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                              std::move(coal_bin_sel));
    LogicalTree t_coal_bin{
        .root = MakeApply(MakeScan("o"), std::move(coal_bin_dist),
                          static_cast<uint8_t>(JoinKind::kSemi))};
    EXPECT_EQ(DecorrelateTree(t_coal_bin.root, &ci_memo), 0U);
    EXPECT_EQ(t_coal_bin.root->expr.operation, LO::kApply);

    auto bin_lit_sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("o", "s")), BO::kEquals,
               ConstantValueExp(Value("x").WithCollation(
                   static_cast<uint8_t>(Collation::kBinary))))},
        MakeScan("r"));
    auto bin_lit_dist = MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                             std::move(bin_lit_sel));
    LogicalTree t_bin_lit{.root =
                              MakeApply(MakeScan("o"), std::move(bin_lit_dist),
                                        static_cast<uint8_t>(JoinKind::kSemi))};
    EXPECT_EQ(DecorrelateTree(t_bin_lit.root, &ci_memo), 0U);
    EXPECT_EQ(t_bin_lit.root->expr.operation, LO::kApply);
  }

  // B5: MarkJoin -> Semi/Anti clears stale Selection::output_schema and
  // refuses to drop mk under an empty passthrough Projection.
  {
    cascades::Memo m;
    const Schema sc_o("o", {Column("k", ValueType::kInt64)});
    const Schema sc_r("r", {Column("k", ValueType::kInt64)});
    m.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    const Schema stale_sel_sc(
        "", {Column("k", ValueType::kInt64), Column("mk", ValueType::kInt64)});
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(MakeScan("o"));
    jkids.push_back(MakeScan("r"));
    auto mkj =
        MakeLogicalNode(LE{.operation = LO::kJoin,
                           .predicate = EqCol("o", "k", "r", "k"),
                           .join_type = static_cast<uint8_t>(JoinKind::kMark),
                           .mark_column = ColumnName("", "mk"),
                           .mark_null_aware = false},
                        std::move(jkids), {"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = ColumnValueExp(ColumnName("", "mk")),
           .output_schema = stale_sel_sc},
        std::move(mkj));
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "k", ColumnValueExp(ColumnName("o", "k")))}},
        std::move(sel));
    LogicalTree t{.root = std::move(proj), .context_memo = &m};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    ASSERT_EQ(t.root->kids[0]->expr.operation, LO::kSemiJoin);
    EXPECT_EQ(t.root->kids[0]->expr.output_schema.ColumnCount(), 0U);
  }
  {
    cascades::Memo m;
    m.SetTableSchemas({{"o", Schema("o", {Column("k", ValueType::kInt64)})},
                       {"r", Schema("r", {Column("k", ValueType::kInt64)})}});
    std::vector<std::unique_ptr<LogicalNode>> jkids;
    jkids.push_back(MakeScan("o"));
    jkids.push_back(MakeScan("r"));
    auto mkj =
        MakeLogicalNode(LE{.operation = LO::kJoin,
                           .predicate = EqCol("o", "k", "r", "k"),
                           .join_type = static_cast<uint8_t>(JoinKind::kMark),
                           .mark_column = ColumnName("", "mk"),
                           .mark_null_aware = false},
                        std::move(jkids), {"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = ColumnValueExp(ColumnName("", "mk"))},
        std::move(mkj));
    auto passthrough_dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(sel));
    LogicalTree t{.root = std::move(passthrough_dist), .context_memo = &m};

    ASSERT_SUCCESS(NormalizeLogicalTree(t).GetStatus());
    EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kSelection);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.operation, LO::kJoin);
    EXPECT_EQ(t.root->kids[0]->kids[0]->expr.join_type,
              static_cast<uint8_t>(JoinKind::kMark));
  }

  // B6: Deeply nested expression (>64) fails closed upfront before mutating.
  {
    Expression deep = EqCol("b", "k", "a", "k");
    for (int i = 0; i < 70; ++i) {
      deep = UnaryExpressionExp(std::move(deep), UO::kNot);
    }
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(deep)},
        MakeScan("b"));
    auto dist =
        MakeUnaryLogicalNode(LE{.operation = LO::kDistinct}, std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("a"), std::move(dist),
                                    static_cast<uint8_t>(JoinKind::kSemi))};

    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }

  // B2 & B3b E2E through SearchEngine::Optimize + PipelineLowering:
  //   (1) Correlated LIMIT 0 under kSemi & kLeftOuter leaves no dangling outer
  //       refs under kEmpty and executes cleanly.
  //   (2) Correlated global COUNT(*) kLeftOuter with Apply predicate `cnt > 0`
  //       emits NULL (not 0) when rejected, and `cnt = 0` matches empty groups.
  const std::string db_name = "decorr_b2b3_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext setup = db->BeginContext();
  const Schema sc_o(
      "o", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
  const Schema sc_r(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  ASSERT_SUCCESS(db->CreateTable(setup, sc_o).GetStatus());
  ASSERT_SUCCESS(db->CreateTable(setup, sc_r).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_o, setup.GetTable("o"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_r, setup.GetTable("r"));
  for (const Row& row : std::vector<Row>{Row({Value(1), Value(10)}),
                                         Row({Value(2), Value(20)})}) {
    ASSERT_SUCCESS(tbl_o->Insert(setup.txn_, row).GetStatus());
  }
  for (const Row& row : std::vector<Row>{Row({Value(10), Value(100)}),
                                         Row({Value(10), Value(200)})}) {
    ASSERT_SUCCESS(tbl_r->Insert(setup.txn_, row).GetStatus());
  }
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext stats_tx = db->BeginContext();
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "o"));
  ASSERT_SUCCESS(db->RefreshStatistics(stats_tx, "r"));
  ASSERT_SUCCESS(stats_tx.PreCommit());

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_o,
                        tx.GetStats("o"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_r,
                        tx.GetStats("r"));
  cascades::RuleContext rc;
  rc.transaction = &tx;
  rc.tables = {{"o", tbl_o}, {"r", tbl_r}};
  rc.statistics = {{"o", st_o}, {"r", st_r}};

  // B2a: Correlated LIMIT 0 with kSemi -> 0 rows via SearchEngine+Pipeline.
  {
    cascades::Memo em;
    em.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    (void)em.Build({"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto lim0 = MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = size_t{0}}, std::move(sel));
    LogicalTree tree{.root = MakeApply(MakeScan("o"), std::move(lim0),
                                       static_cast<uint8_t>(JoinKind::kSemi)),
                     .context_memo = &em};

    ASSERT_EQ(DecorrelateTree(tree.root, &em), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    EXPECT_TRUE(ContainsOp(*tree.root, LO::kEmpty));
    ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root_gid,
                          ImportLogicalTreeIntoMemo(tree, em));
    cascades::SearchEngine eng(std::move(em), cascades::RuleSet::Default());
    const auto best = eng.Optimize(root_gid, cascades::PhysicalProperties{},
                                   DefaultImplementationRules(), rc);

    ASSERT_TRUE(best.has_value());
    EXPECT_TRUE(DrainPlan(best->plan, tx).empty());
  }

  // B2b: Correlated kEmpty with kLeftOuter -> all outer rows NULL-padded.
  {
    cascades::Memo em;
    em.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    (void)em.Build({"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto emp =
        MakeUnaryLogicalNode(LE{.operation = LO::kEmpty}, std::move(sel));
    LogicalTree tree{
        .root = MakeApply(MakeScan("o"), std::move(emp),
                          static_cast<uint8_t>(JoinKind::kLeftOuter)),
        .context_memo = &em};

    ASSERT_EQ(DecorrelateTree(tree.root, &em), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root_gid,
                          ImportLogicalTreeIntoMemo(tree, em));
    cascades::SearchEngine eng(std::move(em), cascades::RuleSet::Default());
    const auto best = eng.Optimize(root_gid, cascades::PhysicalProperties{},
                                   DefaultImplementationRules(), rc);

    ASSERT_TRUE(best.has_value());
    std::vector<Row> rows = DrainPlan(best->plan, tx);
    ASSERT_EQ(rows.size(), 2U);
    for (const Row& row : rows) {
      EXPECT_TRUE(row[2].IsNull());
      EXPECT_TRUE(row[3].IsNull());
    }
  }

  // B3b: Global COUNT(*) kLeftOuter with Apply pred `cnt > 0` must NULL-pad
  // o.id=2 (0 inner matches -> cnt=0 fails `cnt > 0` -> NULL, not 0!), while
  // `cnt = 0` must match o.id=2 (cnt=0) and NULL-pad o.id=1 (cnt=2).
  auto run_global_agg_with_pred = [&](Expression apply_pred) {
    cascades::Memo em;
    em.SetTableSchemas({{"o", sc_o}, {"r", sc_r}});
    (void)em.Build({"o", "r"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree tree{
        .root = MakeApply(MakeScan("o"), std::move(agg),
                          static_cast<uint8_t>(JoinKind::kLeftOuter),
                          std::move(apply_pred)),
        .context_memo = &em};
    EXPECT_EQ(DecorrelateTree(tree.root, &em), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    auto gid_or = ImportLogicalTreeIntoMemo(tree, em);
    EXPECT_TRUE(gid_or.HasValue()) << ToString(gid_or.GetStatus());
    cascades::SearchEngine eng(std::move(em), cascades::RuleSet::Default());
    const auto best =
        eng.Optimize(gid_or.Value(), cascades::PhysicalProperties{},
                     DefaultImplementationRules(), rc);
    EXPECT_TRUE(best.has_value());
    std::unordered_map<int64_t, std::optional<int64_t>> out;
    if (best.has_value()) {
      for (const Row& row : DrainPlan(best->plan, tx)) {
        out[row[0].value.int_value] =
            row[2].IsNull() ? std::nullopt
                            : std::optional<int64_t>(row[2].value.int_value);
      }
    }
    return out;
  };
  const auto gt_zero = run_global_agg_with_pred(BinaryExpressionExp(
      ColumnValueExp(ColumnName("", "cnt")), BO::kGreaterThan,
      ConstantValueExp(Value(int64_t{0}))));
  ASSERT_EQ(gt_zero.size(), 2U);
  EXPECT_EQ(gt_zero.at(1), std::optional<int64_t>{2});
  EXPECT_EQ(gt_zero.at(2), std::nullopt);

  const auto eq_zero = run_global_agg_with_pred(
      BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")), BO::kEquals,
                          ConstantValueExp(Value(int64_t{0}))));
  ASSERT_EQ(eq_zero.size(), 2U);
  EXPECT_EQ(eq_zero.at(1), std::nullopt);
  EXPECT_EQ(eq_zero.at(2), std::optional<int64_t>{0});

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(DecorrelateTest, ProjectionOverGlobalAggregateUsesDFreeLeftOuter) {
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})}});

  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("t1", "k", "t2", "k")},
      MakeScan("t2"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "cnt", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
      std::move(sel));
  auto proj = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression(
             "sq", BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")),
                                       BO::kAdd,
                                       ConstantValueExp(Value(int64_t{1}))))}},
      std::move(agg));
  LogicalTree tree{.root = MakeApply(MakeScan("t1"), std::move(proj),
                                     static_cast<uint8_t>(JoinKind::kSingle))};

  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kDistinct));
  ASSERT_EQ(tree.root->tag_hint, "decorr_agg_proj");
  ASSERT_EQ(tree.root->kids.size(), 1U);
  EXPECT_EQ(tree.root->kids[0]->tag_hint, "decorr_coalesce_cnt");
}

TEST(DecorrelateTest, MaterializedCteConsumerLeafDecorrelatesAndRenamesAlias) {
  auto make_cte_leaf = [](const std::string& alias) {
    const Schema sc(alias, {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
    return MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                              .table = alias,
                              .output_schema = sc,
                              .cte_name = "c",
                              .cte_id = 0},
                           {}, {alias});
  };
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})}});

  // Outer and inner are materialized kCteConsumer leaves -> decorrelates via
  // magic domain (non-equality correlation + kLimit forces
  // TryPushDependentJoin) and renames the cloned kCteConsumer.expr.table to
  // its fresh disjoint alias.
  auto make_limit_sub = [](std::unique_ptr<LogicalNode> src) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t1", "k")), BO::kLessThan,
               ColumnValueExp(ColumnName("t2", "k")))},
        std::move(src));
    auto sort = MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression(
               "v", ColumnValueExp(ColumnName("t2", "v")))}},
        std::move(sel));
    return MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = 1, .limit_offset = 0},
        std::move(sort));
  };
  LogicalTree tree{.root = MakeApply(make_cte_leaf("t1"),
                                     make_limit_sub(make_cte_leaf("t2")),
                                     static_cast<uint8_t>(JoinKind::kSingle))};
  ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(tree));
  EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));

  bool saw_renamed_cte_leaf = false;
  auto walk = [&](auto& self, const LogicalNode& n) -> void {
    if (n.expr.operation == LO::kCteConsumer && n.kids.empty()) {
      ASSERT_EQ(n.relations.size(), 1U);
      EXPECT_EQ(n.expr.table, n.relations[0]);
      if (n.relations[0] != "t1" && n.relations[0] != "t2") {
        saw_renamed_cte_leaf = true;
      }
    }
    for (const auto& k : n.kids) {
      if (k) self(self, *k);
    }
  };
  walk(walk, *tree.root);
  EXPECT_TRUE(saw_renamed_cte_leaf);

  // 1-child inlined kCteConsumer stays opaque and is not decorrelated.
  auto inlined_inner = MakeUnaryLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "t2",
                                               .cte_name = "c",
                                               .cte_id = 0},
                                            MakeScan("t2"), "inlined_cte");
  LogicalTree inlined_tree{
      .root = MakeApply(make_cte_leaf("t1"),
                        make_limit_sub(std::move(inlined_inner)),
                        static_cast<uint8_t>(JoinKind::kSingle))};
  EXPECT_EQ(DecorrelateTree(inlined_tree.root, &memo), 0U);
  EXPECT_TRUE(ContainsOp(*inlined_tree.root, LO::kApply));
}

TEST(DecorrelateTest, Wave1P0UnsafeLocalConjunctNotSplit) {
  cascades::Memo memo = MakeSchemaMemo();
  auto has_decorr_local_sel = [](const LogicalNode& root) {
    bool found = false;
    auto walk = [&](auto& self, const LogicalNode& n) -> void {
      if (n.expr.operation == LO::kSelection &&
          (n.tag_hint == "decorr_local" || n.tag_hint == "djoin_local_sel")) {
        found = true;
      }
      for (const auto& k : n.kids) {
        if (k) self(self, *k);
      }
    };
    walk(walk, root);
    return found;
  };
  const Expression unsafe_local = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})), BO::kDivide,
                          ColumnValueExp(ColumnName("r", "v"))),
      BO::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  auto make_pred = [&]() {
    return BinaryExpressionExp(EqCol("r", "k", "o", "k"), BO::kAnd,
                               unsafe_local);
  };

  // Selection (EXISTS)
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = make_pred()},
        MakeScan("r"));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(sel),
                                    static_cast<uint8_t>(JoinKind::kSemi))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_decorr_local_sel(*t.root));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
  }

  // Projection over Selection
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = make_pred()},
        MakeScan("r"));
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "v", ColumnValueExp(ColumnName("r", "v")))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                    static_cast<uint8_t>(JoinKind::kSemi))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_decorr_local_sel(*t.root));
  }

  // Global Aggregation
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = make_pred()},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_decorr_local_sel(*t.root));
  }

  // Limit
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = make_pred()},
        MakeScan("r"));
    auto lim = MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = 1, .limit_offset = 0},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(lim),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_decorr_local_sel(*t.root));
  }
}

TEST(DecorrelateTest, Wave1P0CollationTypeMismatchAndFloatZeroSign) {
  cascades::Memo memo;
  Column o_s("s", ValueType::kVarChar);
  o_s.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema osc(
      "o", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("x", ValueType::kDouble), o_s});
  Column r_s("s", ValueType::kVarChar);
  r_s.SetCollation(static_cast<uint8_t>(Collation::kNone));
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("v", ValueType::kInt64), r_s});
  memo.SetTableSchemas({{"o", osc}, {"r", rsc}});

  auto has_label = [](const LogicalNode& root, const std::string& label) {
    bool found = false;
    auto walk = [&](auto& self, const LogicalNode& n) -> void {
      if (n.tag_hint == label) found = true;
      for (const auto& k : n.kids) {
        if (k) self(self, *k);
      }
    };
    walk(walk, root);
    return found;
  };

  // S2: und:ci outer vs binary inner must NOT use D-free agg or limit window.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "s", "o", "s")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_label(*t.root, "decorr_global_agg_lj"));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kDistinct));
  }
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "s", "o", "s")},
        MakeScan("r"));
    auto topn =
        MakeUnaryLogicalNode(LE{.operation = LO::kTopN,
                                .target_list = {NamedExpression(
                                    "v", ColumnValueExp(ColumnName("r", "v")))},
                                .sort_ascending = {true},
                                .limit_count = 1,
                                .limit_offset = 0},
                             std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(topn),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_label(*t.root, "decorr_limit_win"));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kDistinct));
  }

  // S2: INT64 outer vs DOUBLE inner must NOT use D-free agg.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "d", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(has_label(*t.root, "decorr_global_agg_lj"));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kDistinct));
  }

  // S3: DOUBLE correlation col observed via IEEE_DIVIDE rejects D-join.
  {
    const Expression sign_obs = FunctionCallExp(
        "IEEE_DIVIDE",
        {ConstantValueExp(Value(1.0)), ColumnValueExp(ColumnName("o", "x"))});
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("inv", sign_obs)}},
        MakeScan("r"));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_TRUE(ContainsOp(*t.root, LO::kApply));
  }

  // S3: DOUBLE correlation col used only in sign-insensitive = still succeeds.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "d", "o", "x")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
  }
}

TEST(DecorrelateTest, Wave1P0NullAwareAntiLimitAndBareNameCollision) {
  cascades::Memo memo = MakeSchemaMemo();

  // S4: kNullAwareAnti over LIMIT 2 must NOT emit kNullAwareAnti + residual.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto lim = MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = 2, .limit_offset = 0},
        std::move(sel));
    LogicalTree t{.root =
                      MakeApply(MakeScan("o"), std::move(lim),
                                static_cast<uint8_t>(JoinKind::kNullAwareAnti),
                                EqCol("o", "x", "r", "y"))};
    ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kAntiJoin));
  }

  // S11: D-free Selection exposing RHS rejects neutral bare column collision.
  {
    cascades::Memo col_memo;
    const Schema osc(
        "o", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema rsc(
        "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    col_memo.SetTableSchemas({{"o", osc}, {"r", rsc}});
    auto inner_proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
                               "k", ColumnValueExp(ColumnName("r", "k"))),
                           NamedExpression(
                               "v", ColumnValueExp(ColumnName("r", "v")))}},
        MakeScan("r"));
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        std::move(inner_proj));
    LogicalTree t{.root =
                      MakeApply(MakeScan("o"), std::move(sel),
                                static_cast<uint8_t>(JoinKind::kLeftOuter))};
    EXPECT_EQ(DecorrelateTree(t.root, &col_memo), 0U);
    EXPECT_TRUE(ContainsOp(*t.root, LO::kApply));
  }

  // B1: D3 grouped agg exposing bare name colliding with outer rejects cleanly
  // without mutating/nulling inner kids.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "x", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))},
           .grouping_sets = {ColumnValueExp(ColumnName("r", "y"))}},
        std::move(sel));
    LogicalTree t{.root =
                      MakeApply(MakeScan("o"), std::move(agg),
                                static_cast<uint8_t>(JoinKind::kLeftOuter))};
    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kApply));
  }

  // B3: DOUBLE correlation col inside kLambdaExp fails closed (no D-join).
  {
    cascades::Memo dmemo;
    const Schema osc(
        "o", {Column("k", ValueType::kInt64), Column("x", ValueType::kDouble)});
    const Schema rsc("r", {Column("k", ValueType::kInt64)});
    dmemo.SetTableSchemas({{"o", osc}, {"r", rsc}});
    const Expression lambda_body = FunctionCallExp(
        "IEEE_DIVIDE",
        {ConstantValueExp(Value(1.0)), ColumnValueExp(ColumnName("o", "x"))});
    auto lam = std::make_shared<LambdaExpression>(
        std::vector<std::string>{"elem"}, lambda_body);
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "arr", FunctionCallExp("ARRAY_TRANSFORM",
                                      {ConstantValueExp(Value()), lam}))}},
        MakeScan("r"));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    EXPECT_EQ(DecorrelateTree(t.root, &dmemo), 0U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_TRUE(ContainsOp(*t.root, LO::kApply));
  }
}

TEST(DecorrelateTest, Wave2S10ScalarProjectionOverSelectionSkipsDJoin) {
  cascades::Memo memo = MakeSchemaMemo();
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto proj = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression(
             "__sq_0", ColumnValueExp(ColumnName("r", "v")))}},
      std::move(sel));
  LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                  static_cast<uint8_t>(JoinKind::kSingle))};
  ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t));
  EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
  EXPECT_FALSE(ContainsOp(*t.root, LO::kDistinct));
  EXPECT_EQ(t.root->expr.operation, LO::kProjection);
  EXPECT_EQ(t.root->tag_hint, "dproj_strip_corr");
  ASSERT_EQ(t.root->kids.size(), 1U);
  EXPECT_EQ(t.root->kids[0]->expr.operation, LO::kJoin);
  EXPECT_EQ(t.root->kids[0]->expr.join_type,
            static_cast<uint8_t>(JoinKind::kSingle));
}

TEST(DecorrelateTest, Wave2S6MagicSetsUsesRealColumnNdvAndChargesOuterRescan) {
  // Q20-like shape: outer dim has 200 rows, inner fact has 10000 rows, real
  // NDV(r.k) = 200 -> selectivity 200/200 = 1.0 -> must NOT emit magic_semi.
  cascades::Memo memo = MakeSchemaMemo();
  memo.SetRelationRows({{"o", 200.0}, {"r", 10000.0}});
  memo.SetColumnNdvs({{"o.k", 200.0}, {"r.k", 200.0}});
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
      MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "cnt", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
      std::move(sel));
  LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                  static_cast<uint8_t>(JoinKind::kSingle))};
  ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t));
  EXPECT_FALSE(ContainsOp(*t.root, LO::kSemiJoin));

  // Large outer scan with small distinct outer key NDV still charges scan cost.
  EXPECT_TRUE(
      ShouldUseMagicSetDomain(10.0, 100000.0, 1000000.0, false, 10000.0, 10.0));
  EXPECT_FALSE(
      ShouldUseMagicSetDomain(10.0, 100000.0, 1000000.0, false, 10000.0, 1e9));
}

TEST(DecorrelateTest, Wave2S7SharedDomainUsesSingleCteAnchorAndProducer) {
  cascades::Memo memo = MakeSchemaMemo();
  // Q21-like global agg with non-equi correlation: forces TryPushDependentJoin
  // which instantiates D twice (base selection + global aggregate empty wrap).
  const Expression pred = BinaryExpressionExp(
      EqCol("r", "k", "o", "k"), BO::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "v")), BO::kLessThan,
                          ColumnValueExp(ColumnName("o", "x"))));
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = pred}, MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "mx", AggregateExpressionExp(
                       AT::kMax, ColumnValueExp(ColumnName("r", "v"))))}},
      std::move(sel));
  LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(agg),
                                  static_cast<uint8_t>(JoinKind::kSingle))};
  DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};
  ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t));
  std::vector<const LogicalNode*> anchors;
  auto collect_anchors = [&](auto& self, const LogicalNode& cur) -> void {
    if (cur.expr.operation == LO::kCteAnchor) {
      anchors.push_back(&cur);
    }
    for (const auto& k : cur.kids) {
      if (k) self(self, *k);
    }
  };
  collect_anchors(collect_anchors, *t.root);
  ASSERT_EQ(anchors.size(), 1U);
  const LogicalNode* anchor = anchors.front();
  auto count_op = [](const LogicalNode& root, LO target) {
    size_t n = 0;
    auto walk = [&](auto& self, const LogicalNode& cur) -> void {
      if (cur.expr.operation == target) ++n;
      for (const auto& k : cur.kids) {
        if (k) self(self, *k);
      }
    };
    walk(walk, root);
    return n;
  };
  EXPECT_EQ(count_op(*t.root, LO::kCteProducer), 1U);
  EXPECT_EQ(count_op(*t.root, LO::kCteConsumer), 2U);
  EXPECT_EQ(count_op(*t.root, LO::kDistinct), 1U);
  EXPECT_NE(memo.Ctes().Find(anchor->expr.cte_id), nullptr);
}

TEST(DecorrelateTest, Wave2S7SingleConsumerInlinesWithoutDanglingCteQualifier) {
  cascades::Memo memo = MakeSchemaMemo();
  const Expression pred = BinaryExpressionExp(
      EqCol("r", "k", "o", "k"), BO::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})), BO::kDivide,
                              ColumnValueExp(ColumnName("r", "v"))),
          BO::kGreaterThan, ConstantValueExp(Value(int64_t{0}))));
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = pred}, MakeScan("r"));
  auto proj = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression(
             "__sq_0", ColumnValueExp(ColumnName("r", "v")))}},
      std::move(sel));
  LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                  static_cast<uint8_t>(JoinKind::kSingle))};
  DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};
  ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(t));
  auto walk = [&](auto& self, const LogicalNode& cur) -> void {
    EXPECT_NE(cur.expr.operation, LO::kCteAnchor);
    EXPECT_NE(cur.expr.operation, LO::kCteProducer);
    EXPECT_NE(cur.expr.operation, LO::kCteConsumer);
    for (const std::string& rel : cur.relations) {
      EXPECT_EQ(rel.find("$djoin_c_"), std::string::npos) << rel;
    }
    if (cur.expr.predicate.has_value() && *cur.expr.predicate) {
      EXPECT_EQ((*cur.expr.predicate)->ToString().find("$djoin_c_"),
                std::string::npos)
          << (*cur.expr.predicate)->ToString();
    }
    for (const NamedExpression& ne : cur.expr.target_list) {
      if (ne.expression) {
        EXPECT_EQ(ne.expression->ToString().find("$djoin_c_"),
                  std::string::npos)
            << ne.expression->ToString();
      }
    }
    for (const auto& k : cur.kids) {
      if (k) self(self, *k);
    }
  };
  walk(walk, *t.root);
}

TEST(DecorrelateTest,
     StackedDjoinCteAppliesBothDecorrelateWithDeferredAnchors) {
  cascades::Memo memo = MakeSchemaMemo();
  auto schemas = memo.GetTableSchemas();
  schemas.emplace("s", Schema("s", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)}));
  memo.SetTableSchemas(std::move(schemas));
  auto make_q21_inner = [&](const std::string& rel, const std::string& out_name,
                            BO cmp) {
    const Expression pred = BinaryExpressionExp(
        EqCol(rel, "k", "o", "k"), BO::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName(rel, "v")), cmp,
                            ColumnValueExp(ColumnName("o", "x"))));
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = pred}, MakeScan(rel));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               out_name, AggregateExpressionExp(
                             AT::kMax, ColumnValueExp(ColumnName(rel, "v"))))}},
        std::move(sel));
    return agg;
  };
  auto apply1 =
      MakeApply(MakeScan("o"), make_q21_inner("r", "__sq_0", BO::kLessThan),
                static_cast<uint8_t>(JoinKind::kSingle));
  auto apply2 = MakeApply(std::move(apply1),
                          make_q21_inner("s", "__sq_1", BO::kGreaterThan),
                          static_cast<uint8_t>(JoinKind::kSingle));
  LogicalTree t{.root = std::move(apply2)};
  DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};
  EXPECT_GE(DecorrelateTree(t.root, &memo, opts), 2U);
  EXPECT_SUCCESS(VerifyLogicalTree(t));
  size_t applies = 0;
  size_t anchors = 0;
  auto walk = [&](auto& self, const LogicalNode& cur) -> void {
    if (cur.expr.operation == LO::kApply) ++applies;
    if (cur.expr.operation == LO::kCteAnchor) ++anchors;
    for (const auto& k : cur.kids) {
      if (k) self(self, *k);
    }
  };
  walk(walk, *t.root);
  EXPECT_EQ(applies, 0U);
  EXPECT_GE(anchors, 1U);
}

TEST(DecorrelateTest,
     FailClosedApplyKeepsInnerDeferredDjoinAnchorInsideInnerScope) {
  cascades::Memo memo = MakeSchemaMemo();
  auto schemas = memo.GetTableSchemas();
  schemas.emplace("s", Schema("s", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)}));
  memo.SetTableSchemas(std::move(schemas));
  // Inner Q21-shaped apply has a non-equi correlation against `r` (forcing
  // TryPushDependentJoin with a 2-consumer shared domain CTE) and also
  // references outer `o`, while sitting inside a fail-closed outer kApply
  // (demand_guard on kAnti). Its deferred D-join CTE anchor must stay strictly
  // inside root->kids[1].
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(
          EqCol("s", "k", "r", "k"), BO::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("s", "v")),
                              BO::kLessThan,
                              ColumnValueExp(ColumnName("r", "v")))),
      BO::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("s", "v")), BO::kLessThan,
                          ColumnValueExp(ColumnName("o", "x"))));
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = pred}, MakeScan("s"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "mx", AggregateExpressionExp(
                       AT::kMax, ColumnValueExp(ColumnName("s", "v"))))}},
      std::move(sel));
  auto inner_apply = MakeApply(MakeScan("r"), std::move(agg),
                               static_cast<uint8_t>(JoinKind::kSingle));
  LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(inner_apply),
                                  static_cast<uint8_t>(JoinKind::kAnti),
                                  EqCol("r", "k", "o", "k"))};
  t.root->expr.demand_guard = BinaryExpressionExp(
      ColumnValueExp(ColumnName("o", "x")), BO::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};
  ASSERT_GE(DecorrelateTree(t.root, &memo, opts), 1U);
  auto count_anchors = [](auto& self, const LogicalNode& cur) -> size_t {
    size_t n = cur.expr.operation == LO::kCteAnchor ? 1U : 0U;
    for (const auto& k : cur.kids) {
      if (k) n += self(self, *k);
    }
    return n;
  };
  EXPECT_EQ(t.root->expr.operation, LO::kApply);
  EXPECT_EQ(count_anchors(count_anchors, *t.root->kids[0]), 0U);
  EXPECT_EQ(count_anchors(count_anchors, *t.root->kids[1]), 1U);
}

size_t CountScansOf(const LogicalNode& n, const std::string& table) {
  size_t cnt = n.expr.operation == LO::kScan && n.expr.table == table ? 1U : 0U;
  for (const auto& k : n.kids) {
    if (k) {
      cnt += CountScansOf(*k, table);
    }
  }
  return cnt;
}

// Correlated `SELECT r.v FROM r WHERE r.<key> = o.<key> ORDER BY v DESC LIMIT
// 1` with the outer rename Projection so it enters TryPushDependentJoin.
std::unique_ptr<LogicalNode> TopOnePerKeyInner(const std::string& key,
                                               Expression extra_pred = {}) {
  Expression pred = EqCol("r", key, "o", key);
  if (extra_pred) {
    pred =
        BinaryExpressionExp(std::move(pred), BO::kAnd, std::move(extra_pred));
  }
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = std::move(pred)},
      MakeScan("r"));
  auto inner_proj =
      MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                              .target_list = {NamedExpression(
                                  "v", ColumnValueExp(ColumnName("r", "v")))}},
                           std::move(sel));
  auto topn =
      MakeUnaryLogicalNode(LE{.operation = LO::kTopN,
                              .target_list = {NamedExpression(
                                  "v", ColumnValueExp(ColumnName("", "v")))},
                              .sort_ascending = {false},
                              .limit_count = 1,
                              .limit_offset = 0},
                           std::move(inner_proj));
  return MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression("__sq_0",
                                         ColumnValueExp(ColumnName("", "v")))}},
      std::move(topn));
}

TEST(DecorrelateTest, MagicDomainSkipsDistinctOnUniqueOuterKey) {
  auto build = [](cascades::Memo* memo) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    LogicalTree tree{.root =
                         MakeApply(MakeScan("o"), std::move(sel),
                                   static_cast<uint8_t>(JoinKind::kSingle))};
    DecorrelateOptions opts{.demand_guard = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("o", "flag")),
                                BO::kEquals,
                                ConstantValueExp(Value(int64_t{1})))};
    EXPECT_EQ(DecorrelateTree(tree.root, memo, opts), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(tree));
    return tree;
  };
  cascades::Memo plain_memo = MakeSchemaMemo();
  cascades::Memo pk_memo = MakeSchemaMemo();
  auto schemas = pk_memo.GetTableSchemas();
  schemas.at("o") = Schema(
      "o", {Column("k", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
            Column("c", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("flag", ValueType::kInt64)});
  pk_memo.SetTableSchemas(std::move(schemas));

  const LogicalTree plain = build(&plain_memo);
  const LogicalTree pk = build(&pk_memo);

  // The guarded domain D = pi_k(sigma_flag(o)) still feeds the semi-join, but
  // a primary-key projection needs no DISTINCT.
  EXPECT_TRUE(ContainsOp(*plain.root, LO::kDistinct));
  EXPECT_TRUE(ContainsOp(*pk.root, LO::kSemiJoin));
  EXPECT_FALSE(ContainsOp(*pk.root, LO::kDistinct));
}

TEST(DecorrelateTest, EquiBoundDomainLeafDropsMagicDomainSelfJoin) {
  cascades::Memo memo = MakeSchemaMemo();
  LogicalTree t{.root = MakeApply(MakeScan("o"), TopOnePerKeyInner("k"),
                                  static_cast<uint8_t>(JoinKind::kSingle))};

  ASSERT_EQ(DecorrelateTree(t.root, &memo), 1U);

  EXPECT_SUCCESS(VerifyLogicalTree(t));
  EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
  // The domain D = DISTINCT(o.k) is gone: `o` is scanned once (the outer
  // side) and the per-key TopN window runs directly over `r` filtered to
  // non-NULL keys.
  EXPECT_EQ(CountScansOf(*t.root, "o"), 1U);
  EXPECT_FALSE(ContainsOp(*t.root, LO::kDistinct));
  EXPECT_TRUE(ContainsOp(*t.root, LO::kWindow));
}

TEST(DecorrelateTest, EquiBoundDomainLeafKeepsDomainWhenUnsound) {
  cascades::Memo memo = MakeSchemaMemo();
  auto schemas = memo.GetTableSchemas();
  schemas.at("o") = Schema(
      "o", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("x", ValueType::kInt64), Column("flag", ValueType::kInt64),
            Column("dk", ValueType::kDouble)});
  schemas.at("r") = Schema(
      "r", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("y", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("dk", ValueType::kDouble)});
  memo.SetTableSchemas(std::move(schemas));
  // DOUBLE keys: `-0.0 = 0.0` and NaN make equality differ from identity.
  LogicalTree dbl{.root = MakeApply(MakeScan("o"), TopOnePerKeyInner("dk"),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
  // A raising filter above the leaf must not see keys outside D.
  LogicalTree raising{
      .root = MakeApply(
          MakeScan("o"),
          TopOnePerKeyInner(
              "k", BinaryExpressionExp(
                       BinaryExpressionExp(
                           ColumnValueExp(ColumnName("r", "v")), BO::kDivide,
                           ColumnValueExp(ColumnName("r", "y"))),
                       BO::kGreaterThan, ConstantValueExp(Value(int64_t{1})))),
          static_cast<uint8_t>(JoinKind::kSingle))};
  // A demand guard restricts D to the guarded outer rows.
  LogicalTree guarded{.root =
                          MakeApply(MakeScan("o"), TopOnePerKeyInner("k"),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
  guarded.root->expr.demand_guard = BinaryExpressionExp(
      ColumnValueExp(ColumnName("o", "flag")), BO::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));

  const size_t dbl_rw = DecorrelateTree(dbl.root, &memo);
  const size_t raising_rw = DecorrelateTree(raising.root, &memo);
  const size_t guarded_rw = DecorrelateTree(guarded.root, &memo);

  ASSERT_EQ(dbl_rw, 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(dbl));
  EXPECT_GE(CountScansOf(*dbl.root, "o"), 2U) << "double key";
  ASSERT_EQ(raising_rw, 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(raising));
  EXPECT_GE(CountScansOf(*raising.root, "o"), 2U) << "raising filter";
  ASSERT_EQ(guarded_rw, 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(guarded));
  EXPECT_GE(CountScansOf(*guarded.root, "o"), 2U) << "demand_guard";
}

TEST(DecorrelateTest,
     CompositeKeysBlockedFromSelfSemiAntiSingleAndNullAwareReductions) {
  cascades::Memo memo;
  Column id_col("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
  Column st_col("s", ValueType::kStruct, Constraint(Constraint::kUnique));
  st_col.SetNotNull(true);
  Column arr_col("a", ValueType::kArray, Constraint(Constraint::kUnique));
  arr_col.SetNotNull(true);
  Column null_col("n", ValueType::kNull, Constraint(Constraint::kUnique));
  null_col.SetNotNull(true);
  Column vec_col("v", ValueType::kBytes, Constraint(Constraint::kUnique));
  vec_col.SetVectorDimension(4);
  vec_col.SetNotNull(true);
  Schema sc("t", {id_col, st_col, arr_col, null_col, vec_col});
  memo.SetTableSchemas({{"a", sc}, {"b", sc}});

  auto make_scan = [&](const std::string& alias) {
    return MakeLogicalNode(LE{.operation = LO::kScan, .table = "t"}, {},
                           {alias}, "scan:" + alias);
  };

  for (const char* col_name : {"s", "a", "n", "v"}) {
    for (LO op : {LO::kSemiJoin, LO::kAntiJoin}) {
      std::vector<std::unique_ptr<LogicalNode>> kids;
      kids.push_back(make_scan("a"));
      kids.push_back(make_scan("b"));
      LogicalTree tree{.root = MakeLogicalNode(
                           LE{.operation = op,
                              .predicate = EqCol("a", col_name, "b", col_name)},
                           std::move(kids), {"a", "b"}),
                       .context_memo = &memo};

      ASSERT_SUCCESS(NormalizeLogicalTree(tree).GetStatus());

      EXPECT_EQ(tree.root->expr.operation, op) << col_name;
    }

    std::vector<std::unique_ptr<LogicalNode>> skids;
    skids.push_back(make_scan("a"));
    skids.push_back(make_scan("b"));
    LogicalTree single_tree{
        .root = MakeLogicalNode(
            LE{.operation = LO::kJoin,
               .predicate = EqCol("a", col_name, "b", col_name),
               .join_type = static_cast<uint8_t>(JoinKind::kSingle)},
            std::move(skids), {"a", "b"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(single_tree).GetStatus());

    EXPECT_EQ(single_tree.root->expr.operation, LO::kJoin) << col_name;
    EXPECT_EQ(single_tree.root->expr.join_type,
              static_cast<uint8_t>(JoinKind::kSingle))
        << col_name;
  }

  for (const char* col_name : {"s", "a", "n"}) {
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(make_scan("a"));
    kids.push_back(make_scan("b"));
    LogicalTree naa_tree{
        .root = MakeLogicalNode(
            LE{.operation = LO::kAntiJoin,
               .predicate = EqCol("a", col_name, "b", col_name),
               .join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti)},
            std::move(kids), {"a", "b"}),
        .context_memo = &memo};

    ASSERT_SUCCESS(NormalizeLogicalTree(naa_tree).GetStatus());

    EXPECT_EQ(naa_tree.root->expr.operation, LO::kAntiJoin) << col_name;
    EXPECT_EQ(naa_tree.root->expr.join_type,
              static_cast<uint8_t>(JoinKind::kNullAwareAnti))
        << col_name;
  }

  std::vector<std::unique_ptr<LogicalNode>> ikids;
  ikids.push_back(make_scan("a"));
  ikids.push_back(make_scan("b"));
  LogicalTree int_semi{
      .root = MakeLogicalNode(LE{.operation = LO::kSemiJoin,
                                 .predicate = EqCol("a", "id", "b", "id")},
                              std::move(ikids), {"a", "b"}),
      .context_memo = &memo};

  ASSERT_SUCCESS(NormalizeLogicalTree(int_semi).GetStatus());

  EXPECT_NE(int_semi.root->expr.operation, LO::kSemiJoin);
}

TEST(DecorrelateTest, RedundantLimitInExistsOverProjectionEliminatesWindow) {
  Schema c_sc("c", {Column(ColumnName("c", "id"), ValueType::kInt64)});
  Schema o_sc("o", {Column(ColumnName("o", "cid"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"c", c_sc}, {"o", o_sc}});

  auto c_scan = std::make_unique<LogicalNode>();
  c_scan->expr.operation = LO::kScan;
  c_scan->expr.table = "c";
  c_scan->relations = {"c"};

  auto o_scan = std::make_unique<LogicalNode>();
  o_scan->expr.operation = LO::kScan;
  o_scan->expr.table = "o";
  o_scan->relations = {"o"};

  auto sel = MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                     .predicate = EqCol("o", "cid", "c", "id")},
                                  std::move(o_scan));
  auto proj =
      MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                              .target_list = {NamedExpression(
                                  "", ConstantValueExp(Value(int64_t{1})))}},
                           std::move(sel));
  auto lim = MakeUnaryLogicalNode(
      LE{.operation = LO::kLimit, .limit_count = size_t{1}}, std::move(proj));
  std::vector<std::unique_ptr<LogicalNode>> kids;
  kids.push_back(std::move(c_scan));
  kids.push_back(std::move(lim));
  LogicalTree tree{.root = MakeLogicalNode(
                       LE{.operation = LO::kApply,
                          .join_type = static_cast<uint8_t>(JoinKind::kSemi)},
                       std::move(kids), {"c", "o"}),
                   .context_memo = &memo};

  ASSERT_SUCCESS(NormalizeLogicalTree(tree).GetStatus());

  std::function<bool(const LogicalNode&)> has_window =
      [&](const LogicalNode& n) {
        if (n.expr.operation == LO::kWindow) {
          return true;
        }
        return std::ranges::any_of(
            n.kids, [&](const auto& k) { return k && has_window(*k); });
      };
  EXPECT_EQ(tree.root->expr.operation, LO::kSemiJoin);
  EXPECT_FALSE(has_window(*tree.root));
}

TEST(DecorrelateTest, ExistsOverScalarAggregateEliminatesSubquery) {
  Schema c_sc("c", {Column(ColumnName("c", "id"), ValueType::kInt64)});
  Schema o_sc("o", {Column(ColumnName("o", "cid"), ValueType::kInt64),
                    Column(ColumnName("o", "amt"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"c", c_sc}, {"o", o_sc}});

  const auto make_tree = [&](JoinKind kind) {
    auto c_scan = std::make_unique<LogicalNode>();
    c_scan->expr.operation = LO::kScan;
    c_scan->expr.table = "c";
    c_scan->relations = {"c"};

    auto o_scan = std::make_unique<LogicalNode>();
    o_scan->expr.operation = LO::kScan;
    o_scan->expr.table = "o";
    o_scan->relations = {"o"};

    auto sel =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = EqCol("o", "cid", "c", "id")},
                             std::move(o_scan));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "m", AggregateExpressionExp(AggregationType::kMax,
                                           ColumnValueExp("o.amt"), false))}},
        std::move(sel));
    std::vector<std::unique_ptr<LogicalNode>> kids;
    kids.push_back(std::move(c_scan));
    kids.push_back(std::move(agg));
    return LogicalTree{
        .root = MakeLogicalNode(LE{.operation = LO::kApply,
                                   .join_type = static_cast<uint8_t>(kind)},
                                std::move(kids), {"c", "o"}),
        .context_memo = &memo};
  };

  LogicalTree exists_tree = make_tree(JoinKind::kSemi);
  LogicalTree not_exists_tree = make_tree(JoinKind::kAnti);
  ASSERT_SUCCESS(NormalizeLogicalTree(exists_tree).GetStatus());
  ASSERT_SUCCESS(NormalizeLogicalTree(not_exists_tree).GetStatus());

  EXPECT_EQ(exists_tree.root->expr.operation, LO::kScan);
  EXPECT_EQ(exists_tree.root->expr.table, "c");
  EXPECT_EQ(not_exists_tree.root->expr.operation, LO::kEmpty);
}

TEST(DecorrelateTest, UncorrelatedDemandGuardLogicalShape) {
  cascades::Memo memo = MakeSchemaMemo();
  const Expression guard = BinaryExpressionExp(
      ColumnValueExp(ColumnName("o", "x")), BO::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  auto count_op = [](const LogicalNode& root, LO target) {
    size_t n = 0;
    auto walk = [&](auto& self, const LogicalNode& cur) -> void {
      if (cur.expr.operation == target) {
        ++n;
      }
      for (const auto& k : cur.kids) {
        if (k) {
          self(self, *k);
        }
      }
    };
    walk(walk, root);
    return n;
  };

  for (const JoinKind jk : {JoinKind::kSingle, JoinKind::kLeftOuter,
                            JoinKind::kSemi, JoinKind::kMark}) {
    LogicalTree t{.root = MakeApply(MakeScan("o"), MakeScan("r"),
                                    static_cast<uint8_t>(jk)),
                  .context_memo = &memo};
    if (jk == JoinKind::kMark) {
      t.root->expr.mark_column = ColumnName("", "__mk");
    }
    DecorrelateOptions opts{.demand_guard = guard};

    ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U) << static_cast<int>(jk);

    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
    EXPECT_EQ(count_op(*t.root, LO::kLimit), 1U);
    EXPECT_EQ(DecorrelateTree(t.root, &memo, opts), 0U);
  }

  for (const JoinKind jk :
       {JoinKind::kInner, JoinKind::kAnti, JoinKind::kNullAwareAnti}) {
    LogicalTree t{.root = MakeApply(MakeScan("o"), MakeScan("r"),
                                    static_cast<uint8_t>(jk)),
                  .context_memo = &memo};
    DecorrelateOptions opts{.demand_guard = guard};

    EXPECT_EQ(DecorrelateTree(t.root, &memo, opts), 0U) << static_cast<int>(jk);
    EXPECT_TRUE(ContainsOp(*t.root, LO::kApply));
  }

  // Throwing projection over kDummyScan replaces DummyScan with the sentinel
  // domain directly (no cross join).
  auto div0 =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ConstantValueExp(Value(int64_t{0})));
  auto dummy =
      MakeLogicalNode(LE{.operation = LO::kDummyScan}, {}, {}, "dummy");
  auto proj_dummy =
      MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                              .target_list = {NamedExpression("__sq_0", div0)}},
                           std::move(dummy));
  LogicalTree dummy_tree{
      .root = MakeApply(MakeScan("o"), std::move(proj_dummy),
                        static_cast<uint8_t>(JoinKind::kSingle)),
      .context_memo = &memo};
  ASSERT_EQ(DecorrelateTree(dummy_tree.root, &memo,
                            DecorrelateOptions{.demand_guard = guard}),
            1U);
  EXPECT_SUCCESS(VerifyLogicalTree(dummy_tree));
  EXPECT_FALSE(ContainsOp(*dummy_tree.root, LO::kApply));
  EXPECT_FALSE(ContainsOp(*dummy_tree.root, LO::kCrossJoin));

  // Uncorrelated global COUNT(*) shares the sentinel domain via one CTE.
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "cnt", AggregateExpressionExp(
                        AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
      MakeScan("r"));
  LogicalTree agg_tree{
      .root = MakeApply(MakeScan("o"), std::move(agg),
                        static_cast<uint8_t>(JoinKind::kSingle)),
      .context_memo = &memo};
  DecorrelateOptions cte_opts{.demand_guard = guard,
                              .cte_registry = &memo.MutableCtes()};
  ASSERT_EQ(DecorrelateTree(agg_tree.root, &memo, cte_opts), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(agg_tree));
  EXPECT_FALSE(ContainsOp(*agg_tree.root, LO::kApply));
  EXPECT_EQ(count_op(*agg_tree.root, LO::kCteAnchor), 1U);
  EXPECT_EQ(count_op(*agg_tree.root, LO::kCteProducer), 1U);
  EXPECT_EQ(count_op(*agg_tree.root, LO::kCteConsumer), 2U);
  EXPECT_EQ(count_op(*agg_tree.root, LO::kLimit), 1U);

  // Uncorrelated UNION ALL with throwing branch aligns sentinel arity == 1.
  std::vector<std::unique_ptr<LogicalNode>> ukids;
  ukids.push_back(MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression(
             "v", BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BO::kDivide,
                                      ColumnValueExp(ColumnName("r", "v"))))}},
      MakeScan("r")));
  ukids.push_back(
      MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                              .target_list = {NamedExpression(
                                  "v", ColumnValueExp(ColumnName("r", "v")))}},
                           MakeScan("r")));
  ukids[1]->relations = {"r2"};
  ukids[1]->kids[0]->relations = {"r2"};
  ukids[1]->expr.target_list[0].expression =
      ColumnValueExp(ColumnName("r2", "v"));
  auto uall = MakeLogicalNode(LE{.operation = LO::kUnionAll}, std::move(ukids),
                              {"r", "r2"});
  LogicalTree uall_tree{
      .root = MakeApply(MakeScan("o"), std::move(uall),
                        static_cast<uint8_t>(JoinKind::kMark)),
      .context_memo = &memo};
  uall_tree.root->expr.mark_column = ColumnName("", "__mk_u");
  ASSERT_EQ(DecorrelateTree(uall_tree.root, &memo, cte_opts), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(uall_tree));
  EXPECT_FALSE(ContainsOp(*uall_tree.root, LO::kApply));
  EXPECT_EQ(count_op(*uall_tree.root, LO::kCteAnchor), 1U);
}

TEST(DecorrelateTest, SyntheticCorrelatedColumnDomainTemplateSharesCte) {
  cascades::Memo memo = MakeSchemaMemo();
  auto outer = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {
             NamedExpression("__dj_0", ColumnValueExp(ColumnName("o", "k"))),
             NamedExpression(
                 "__djfo_0",
                 FunctionCallExp("COALESCE",
                                 {ColumnValueExp(ColumnName("o", "k")),
                                  ColumnValueExp(ColumnName("o", "c"))}))}},
      MakeScan("o"));
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "k")), BO::kEquals,
                          ColumnValueExp(ColumnName("", "__dj_0"))),
      BO::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "v")), BO::kLessThan,
                          ColumnValueExp(ColumnName("", "__djfo_0"))));
  auto sel = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = pred}, MakeScan("r"));
  auto agg = MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = {NamedExpression(
             "mx", AggregateExpressionExp(
                       AT::kMax, ColumnValueExp(ColumnName("r", "v"))))}},
      std::move(sel));
  LogicalTree t{.root = MakeApply(std::move(outer), std::move(agg),
                                  static_cast<uint8_t>(JoinKind::kSingle)),
                .context_memo = &memo};
  DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};

  ASSERT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);

  EXPECT_SUCCESS(VerifyLogicalTree(t));
  EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));
  size_t anchors = 0;
  size_t producers = 0;
  size_t consumers = 0;
  auto walk = [&](auto& self, const LogicalNode& cur) -> void {
    anchors += cur.expr.operation == LO::kCteAnchor ? 1U : 0U;
    producers += cur.expr.operation == LO::kCteProducer ? 1U : 0U;
    consumers += cur.expr.operation == LO::kCteConsumer ? 1U : 0U;
    for (const auto& k : cur.kids) {
      if (k) {
        self(self, *k);
      }
    }
  };
  walk(walk, *t.root);
  EXPECT_EQ(anchors, 1U);
  EXPECT_EQ(producers, 1U);
  EXPECT_EQ(consumers, 2U);
}

TEST(DecorrelateTest, SetOpDomainTemplateUsesOutputSchemaAndFailsClosed) {
  auto make_setop_memo = []() {
    cascades::Memo memo;
    memo.SetTableSchemas(
        {{"o", Schema("o", {Column("k", ValueType::kInt64)})},
         {"d", Schema("d", {Column("dv", ValueType::kDouble)})},
         {"r", Schema("r", {Column("v", ValueType::kDouble)})}});
    return memo;
  };
  auto run_case = [&](Schema setop_out_schema) {
    cascades::Memo memo = make_setop_memo();
    std::vector<std::unique_ptr<LogicalNode>> ukids;
    ukids.push_back(MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "__djset_0", ColumnValueExp(ColumnName("o", "k")))}},
        MakeScan("o")));
    ukids.push_back(MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "__djset_0", ColumnValueExp(ColumnName("d", "dv")))}},
        MakeScan("d")));
    LE ule{.operation = LO::kUnionAll,
           .output_schema = std::move(setop_out_schema)};
    auto uall = MakeLogicalNode(std::move(ule), std::move(ukids), {"o", "d"});
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("r", "v")), BO::kLessThan,
               ColumnValueExp(ColumnName("", "__djset_0")))},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "mx", AggregateExpressionExp(
                         AT::kMax, ColumnValueExp(ColumnName("r", "v"))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(std::move(uall), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle)),
                  .context_memo = &memo};
    DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};

    EXPECT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));

    size_t anchors = 0;
    size_t consumers = 0;
    std::optional<ValueType> cte_col_type;
    auto walk = [&](auto& self, const LogicalNode& cur) -> void {
      if (cur.expr.operation == LO::kCteAnchor) {
        ++anchors;
        if (const auto* meta = memo.Ctes().Find(cur.expr.cte_id);
            meta != nullptr && meta->output_schema.ColumnCount() == 1U) {
          cte_col_type = meta->output_schema.GetColumn(0).Type();
        }
      } else if (cur.expr.operation == LO::kCteConsumer) {
        ++consumers;
      }
      for (const auto& k : cur.kids) {
        if (k) {
          self(self, *k);
        }
      }
    };
    walk(walk, *t.root);
    return std::tuple{anchors, consumers, cte_col_type};
  };

  // Empty output_schema on multi-branch UNION ALL (INT64 vs DOUBLE) must fail
  // closed instead of sharing a narrowed INT64 CTE from branch 0.
  {
    const auto [anchors, consumers, col_type] = run_case(Schema{});
    EXPECT_EQ(anchors, 0U);
    EXPECT_EQ(consumers, 0U);
    EXPECT_FALSE(col_type.has_value());
  }

  // Explicit unique widened output_schema shares one DOUBLE CTE.
  {
    const auto [anchors, consumers, col_type] = run_case(
        Schema("", {Column(ColumnName("", "__djset_0"), ValueType::kDouble)}));
    EXPECT_EQ(anchors, 1U);
    EXPECT_EQ(consumers, 2U);
    EXPECT_EQ(col_type, std::optional<ValueType>{ValueType::kDouble});
  }

  // Ambiguous duplicate output_schema name fails closed.
  {
    const auto [anchors, consumers, col_type] = run_case(
        Schema("", {Column(ColumnName("", "__djset_0"), ValueType::kDouble),
                    Column(ColumnName("", "__djset_0"), ValueType::kInt64)}));
    EXPECT_EQ(anchors, 0U);
    EXPECT_EQ(consumers, 0U);
    EXPECT_FALSE(col_type.has_value());
  }
}

TEST(DecorrelateTest, UncorrelatedDemandGuardExecutesEndToEnd) {
  const std::string db_name = "decorr_uncorr_dg_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);
  auto exec = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  };
  auto query_rows = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    if (!r.HasValue()) {
      (void)ctx.txn_.Abort();
      return "ERR:" + engine.LastError();
    }
    std::string out;
    bool first = true;
    r.Value().ForEach([&](const Row& row) {
      if (!first) {
        out += ";";
      }
      first = false;
      for (size_t i = 0; i < row.Count(); ++i) {
        if (i > 0) {
          out += "|";
        }
        if (row[i].IsNull()) {
          out += "NULL";
        } else {
          std::ostringstream os;
          os << row[i];
          out += os.str();
        }
      }
    });
    const Status st = r.Value().GetStatus();
    EXPECT_EQ(st, Status::kSuccess) << sql << " -> " << st.GetMessage();
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return out;
  };
  auto query_error = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    if (!r.HasValue()) {
      (void)ctx.txn_.Abort();
      return engine.LastError().empty()
                 ? std::string(r.GetStatus().GetMessage())
                 : engine.LastError();
    }
    r.Value().Drain();
    const Status st = r.Value().GetStatus();
    (void)ctx.txn_.Abort();
    return st == Status::kSuccess ? std::string{}
                                  : std::string(st.GetMessage());
  };

  for (const char* ddl : {
           "CREATE TABLE o_mix (id INT64, x INT64, k INT64);",
           "INSERT INTO o_mix VALUES (1, -1, 1), (2, NULL, 2), (3, 5, 2);",
           "CREATE TABLE o_neg (id INT64, x INT64);",
           "INSERT INTO o_neg VALUES (1, -1), (2, NULL);",
           "CREATE TABLE o_empty (id INT64, x INT64);",
           "CREATE TABLE o_pos (id INT64, x INT64);",
           "INSERT INTO o_pos VALUES (1, 10);",
           "CREATE TABLE r_empty (v INT64);",
           "CREATE TABLE r_one (v INT64);",
           "INSERT INTO r_one VALUES (42);",
           "CREATE TABLE r_null (v INT64);",
           "INSERT INTO r_null VALUES (NULL);",
           "CREATE TABLE r_two (v INT64);",
           "INSERT INTO r_two VALUES (1), (2);",
           "CREATE TABLE r_zero (v INT64);",
           "INSERT INTO r_zero VALUES (0);",
           "CREATE TABLE r_ovf (v INT64);",
           "INSERT INTO r_ovf VALUES (9223372036854775807), (1);",
           "CREATE TABLE r_in (v INT64);",
           "INSERT INTO r_in VALUES (1), (NULL);",
       }) {
    exec(ddl);
  }

  // Empty, single-row, NULL, and COUNT-bug results.
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN (SELECT v FROM r_one) "
                       "END FROM o_mix ORDER BY id"),
            "1|NULL;2|NULL;3|42");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT v FROM r_empty) END FROM o_mix ORDER BY id"),
            "1|NULL;2|NULL;3|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN (SELECT v FROM r_null) "
                       "END FROM o_mix ORDER BY id"),
            "1|NULL;2|NULL;3|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT COUNT(*) FROM r_empty) END FROM o_mix "
                       "ORDER BY id"),
            "1|NULL;2|NULL;3|0");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT COUNT(*) FROM r_one) END FROM o_mix "
                       "ORDER BY id"),
            "1|NULL;2|NULL;3|1");

  // Guard FALSE/NULL and 0-row outer suppress 1/0, overflow, and >1-row errors.
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT 1 / v FROM r_zero) END FROM o_neg ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT v FROM r_zero WHERE 1 / v = 1) END FROM o_neg "
                       "ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN FALSE THEN "
                       "(SELECT 1 / v FROM r_zero) END FROM o_pos ORDER BY id"),
            "1|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT 9223372036854775807 + v FROM r_one) END "
                       "FROM o_neg ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT COUNT(1 / v) FROM r_zero) END FROM o_neg "
                       "ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT SUM(v) FROM r_ovf) END FROM o_neg ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN (SELECT v FROM r_two) "
                       "END FROM o_neg ORDER BY id"),
            "1|NULL;2|NULL");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN "
                       "(SELECT 1 / v FROM r_zero) END FROM o_empty"),
            "");
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN x > 0 THEN (SELECT v FROM r_two) "
                       "END FROM o_empty"),
            "");

  // Guard TRUE surfaces real errors.
  EXPECT_NE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                        "(SELECT 1 / v FROM r_zero) END FROM o_pos")
                .find("division by zero"),
            std::string::npos);
  EXPECT_NE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                        "(SELECT v FROM r_zero WHERE 1 / v = 1) END FROM o_pos")
                .find("division by zero"),
            std::string::npos);
  EXPECT_NE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                        "(SELECT 9223372036854775807 + v FROM r_one) END "
                        "FROM o_pos")
                .find("overflow"),
            std::string::npos);
  EXPECT_NE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                        "(SELECT SUM(v) FROM r_ovf) END FROM o_pos")
                .find("overflow"),
            std::string::npos);
  EXPECT_FALSE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                           "(SELECT v FROM r_two) END FROM o_pos")
                   .empty());
  EXPECT_FALSE(query_error("SELECT id, CASE WHEN x > 0 THEN "
                           "(SELECT v FROM r_two) END FROM o_mix")
                   .empty());
  EXPECT_EQ(query_rows("SELECT id, CASE WHEN FALSE THEN "
                       "(SELECT 1 / 0) END FROM o_pos ORDER BY id"),
            "1|NULL");

  // p OR EXISTS / p OR IN short-circuit and 3VL semantics.
  EXPECT_EQ(query_rows("SELECT id FROM o_pos WHERE x > 0 OR "
                       "EXISTS (SELECT 1 FROM r_zero WHERE 1 / v = 1)"),
            "1");
  EXPECT_EQ(query_rows("SELECT id FROM o_mix WHERE x > 0 OR "
                       "k IN (SELECT v FROM r_in) ORDER BY id"),
            "1;3");
  EXPECT_EQ(query_rows("SELECT id FROM o_pos WHERE x > 0 OR "
                       "id IN (SELECT 1 / v FROM r_zero)"),
            "1");

  // Verify ApplyPlan is eliminated in EXPLAIN.
  const std::string explain_one = query_rows(
      "EXPLAIN SELECT id, CASE WHEN x > 0 THEN "
      "(SELECT v FROM r_one) END FROM o_mix");
  EXPECT_EQ(explain_one.find("Apply"), std::string::npos) << explain_one;
  const std::string explain_err = query_rows(
      "EXPLAIN SELECT id, CASE WHEN x > 0 THEN "
      "(SELECT 1 / v FROM r_zero) END FROM o_neg");
  EXPECT_EQ(explain_err.find("Apply"), std::string::npos) << explain_err;
}

TEST(DecorrelateTest, UncorrelatedMarkGuardChecksResolvedPredicateThrowSafety) {
  cascades::Memo memo = MakeSchemaMemo();
  auto schemas = memo.GetTableSchemas();
  schemas["rs"] = Schema("rs", {Column("s", ValueType::kVarChar)});
  memo.SetTableSchemas(std::move(schemas));
  const Expression guard = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("o", "x")), BO::kEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      UO::kIsNotTrue);
  auto make_mark_apply = [&](std::unique_ptr<LogicalNode> inner,
                             Expression pred) {
    auto apply =
        MakeApply(MakeScan("o"), std::move(inner),
                  static_cast<uint8_t>(JoinKind::kMark), std::move(pred));
    apply->expr.mark_column = ColumnName("", "__mk");
    apply->expr.mark_null_aware = true;
    apply->expr.demand_guard = guard;
    return apply;
  };
  const Expression safe_pred =
      BinaryExpressionExp(ColumnValueExp(ColumnName("o", "k")), BO::kEquals,
                          ColumnValueExp(ColumnName("", "__sq_0")));
  const Expression div_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ColumnValueExp(ColumnName("o", "x"))),
      BO::kEquals, ColumnValueExp(ColumnName("", "__sq_0")));

  auto safe_inner = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {
             NamedExpression("__sq_0", ColumnValueExp(ColumnName("r", "v")))}},
      MakeScan("r"));
  LogicalTree throwing_lhs{
      .root =
          make_mark_apply(CloneRenamedLogicalNode(*safe_inner, {}), div_pred),
      .context_memo = &memo};
  EXPECT_EQ(DecorrelateTree(throwing_lhs.root, &memo), 0U);
  EXPECT_TRUE(ContainsOp(*throwing_lhs.root, LO::kApply));

  LogicalTree safe_resolved{
      .root = make_mark_apply(std::move(safe_inner), safe_pred),
      .context_memo = &memo};
  EXPECT_EQ(DecorrelateTree(safe_resolved.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(safe_resolved));
  EXPECT_FALSE(ContainsOp(*safe_resolved.root, LO::kApply));

  auto mismatch_inner = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {
             NamedExpression("__sq_0", ColumnValueExp(ColumnName("rs", "s")))}},
      MakeScan("rs"));
  LogicalTree mismatch{
      .root = make_mark_apply(std::move(mismatch_inner), safe_pred),
      .context_memo = &memo};
  EXPECT_EQ(DecorrelateTree(mismatch.root, &memo), 0U);
  EXPECT_TRUE(ContainsOp(*mismatch.root, LO::kApply));

  const Expression inner_div =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ColumnValueExp(ColumnName("r", "v")));
  auto untyped_inner = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression("__sq_0", inner_div)}},
      MakeScan("r"));
  LogicalTree untyped{
      .root = make_mark_apply(std::move(untyped_inner), safe_pred),
      .context_memo = &memo};
  EXPECT_EQ(DecorrelateTree(untyped.root, &memo), 0U);
  EXPECT_TRUE(ContainsOp(*untyped.root, LO::kApply));

  auto typed_inner = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection,
         .target_list = {NamedExpression("__sq_0", inner_div)},
         .output_schema = Schema(
             "", {Column(ColumnName("", "__sq_0"), ValueType::kDouble)})},
      MakeScan("r"));
  LogicalTree typed{.root = make_mark_apply(std::move(typed_inner), safe_pred),
                    .context_memo = &memo};
  EXPECT_EQ(DecorrelateTree(typed.root, &memo), 1U);
  EXPECT_SUCCESS(VerifyLogicalTree(typed));
  EXPECT_FALSE(ContainsOp(*typed.root, LO::kApply));
}

TEST(DecorrelateTest, CloneRenamedLogicalNodePreservesRboFlagsAndFingerprint) {
  auto leaf = MakeScan("o");
  leaf->rbo_flags = kRboCteColPruned | kRboCteDisjPushed;
  leaf->rbo_input_fingerprint = 0x123456789ABCDEF0ULL;
  auto limit = MakeUnaryLogicalNode(
      LE{.operation = LO::kLimit, .limit_count = size_t{10}}, std::move(leaf));
  limit->rbo_flags = kRboUnionLimitPushed;
  limit->rbo_input_fingerprint = 10U;

  auto same_clone = CloneRenamedLogicalNode(*limit, {});
  auto renamed_clone = CloneRenamedLogicalNode(*limit, {{"o", "o_copy"}});

  ASSERT_NE(same_clone, nullptr);
  ASSERT_EQ(same_clone->kids.size(), 1U);
  EXPECT_EQ(same_clone->rbo_flags, kRboUnionLimitPushed);
  EXPECT_EQ(same_clone->rbo_input_fingerprint, 10U);
  EXPECT_EQ(same_clone->kids[0]->rbo_flags,
            kRboCteColPruned | kRboCteDisjPushed);
  EXPECT_EQ(same_clone->kids[0]->rbo_input_fingerprint, 0x123456789ABCDEF0ULL);

  ASSERT_NE(renamed_clone, nullptr);
  ASSERT_EQ(renamed_clone->kids.size(), 1U);
  EXPECT_EQ(renamed_clone->rbo_flags, kRboUnionLimitPushed);
  EXPECT_EQ(renamed_clone->rbo_input_fingerprint, 10U);
  EXPECT_EQ(renamed_clone->kids[0]->rbo_flags,
            kRboCteColPruned | kRboCteDisjPushed);
  EXPECT_EQ(renamed_clone->kids[0]->rbo_input_fingerprint,
            0x123456789ABCDEF0ULL);
}

TEST(DecorrelateTest, SameSimpleColumnTypeRejectsDeclaredWidthAndNumericKind) {
  auto make_f32 = [](const char* name) {
    Column c(name, ValueType::kDouble);
    c.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
    return c;
  };
  auto make_f64 = [](const char* name) {
    return Column(name, ValueType::kDouble);
  };
  auto make_vc = [](const char* name, uint64_t len) {
    Column c(name, ValueType::kVarChar);
    c.SetMaxLength(len);
    return c;
  };
  auto make_vec = [](const char* name, uint16_t dim) {
    Column c(name, ValueType::kBytes);
    c.SetVectorDimension(dim);
    return c;
  };
  auto make_num_dbl = [](const char* name, uint8_t p, uint8_t s) {
    Column c(name, ValueType::kDouble);
    c.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
    c.SetNumericParameters(p, s);
    return c;
  };

  auto run_coalesce_share = [&](const Column& a, const Column& b) {
    cascades::Memo memo;
    memo.SetTableSchemas({{"o", Schema("o", {a, b})},
                          {"r", Schema("r", {Column("v", a.Type())})}});
    auto outer = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression(
               "__djfo_0",
               FunctionCallExp("COALESCE",
                               {ColumnValueExp(ColumnName("o", "a")),
                                ColumnValueExp(ColumnName("o", "b"))}))}},
        MakeScan("o"));
    const Expression pred = UnaryExpressionExp(
        ColumnValueExp(ColumnName("", "__djfo_0")), UO::kIsNotNull);
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = pred}, MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ColumnValueExp(ColumnName("r", "v"))))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(std::move(outer), std::move(agg),
                                    static_cast<uint8_t>(JoinKind::kSingle)),
                  .context_memo = &memo};
    DecorrelateOptions opts{.cte_registry = &memo.MutableCtes()};
    EXPECT_EQ(DecorrelateTree(t.root, &memo, opts), 1U);
    EXPECT_SUCCESS(VerifyLogicalTree(t));
    EXPECT_FALSE(ContainsOp(*t.root, LO::kApply));

    size_t anchors = 0;
    size_t consumers = 0;
    std::optional<Column> cte_col;
    auto walk = [&](auto& self, const LogicalNode& cur) -> void {
      if (cur.expr.operation == LO::kCteAnchor) {
        ++anchors;
        if (const auto* meta = memo.Ctes().Find(cur.expr.cte_id);
            meta != nullptr && meta->output_schema.ColumnCount() == 1U) {
          cte_col = meta->output_schema.GetColumn(0);
        }
      } else if (cur.expr.operation == LO::kCteConsumer) {
        ++consumers;
      }
      for (const auto& k : cur.kids) {
        if (k) {
          self(self, *k);
        }
      }
    };
    walk(walk, *t.root);
    return std::tuple{anchors, consumers, cte_col};
  };

  {
    const auto [a, c, col] = run_coalesce_share(make_f32("a"), make_f64("b"));
    EXPECT_EQ(a, 0U);
    EXPECT_EQ(c, 0U);
    EXPECT_FALSE(col.has_value());
  }
  {
    const auto [a, c, col] = run_coalesce_share(make_f32("a"), make_f32("b"));
    EXPECT_EQ(a, 1U);
    EXPECT_EQ(c, 2U);
    ASSERT_TRUE(col.has_value());
    EXPECT_EQ(col->GetDeclaredNumericKind(), DeclaredNumericKind::kFloat32);
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_vc("a", 4), make_vc("b", 100));
    EXPECT_EQ(a, 0U);
    EXPECT_EQ(c, 0U);
    EXPECT_FALSE(col.has_value());
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_vc("a", 4), make_vc("b", 4));
    EXPECT_EQ(a, 1U);
    EXPECT_EQ(c, 2U);
    ASSERT_TRUE(col.has_value());
    EXPECT_EQ(col->MaxLength(), 4U);
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_vec("a", 4), make_vec("b", 8));
    EXPECT_EQ(a, 0U);
    EXPECT_EQ(c, 0U);
    EXPECT_FALSE(col.has_value());
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_vec("a", 4), make_vec("b", 4));
    EXPECT_EQ(a, 1U);
    EXPECT_EQ(c, 2U);
    ASSERT_TRUE(col.has_value());
    EXPECT_TRUE(col->IsVector());
    EXPECT_EQ(col->VectorDimension(), 4U);
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_num_dbl("a", 10, 2), make_num_dbl("b", 20, 2));
    EXPECT_EQ(a, 0U);
    EXPECT_EQ(c, 0U);
    EXPECT_FALSE(col.has_value());
  }
  {
    const auto [a, c, col] =
        run_coalesce_share(make_num_dbl("a", 10, 2), make_num_dbl("b", 10, 2));
    EXPECT_EQ(a, 1U);
    EXPECT_EQ(c, 2U);
    ASSERT_TRUE(col.has_value());
    EXPECT_EQ(col->NumericPrecision(), 10U);
    EXPECT_EQ(col->NumericScale(), 2U);
  }
}

TEST(DecorrelateTest, ThrowingDemandGuardBlocksDuplicationAndSentinelDomain) {
  cascades::Memo memo = MakeSchemaMemo();
  const Expression bad_guard = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ColumnValueExp(ColumnName("o", "x"))),
      BO::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const Expression good_guard = BinaryExpressionExp(
      ColumnValueExp(ColumnName("o", "x")), BO::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));

  // Uncorrelated sentinel domain (Limit(1)) must reject throwing or untyped
  // demand_guard, while allowing a provably non-throwing guard.
  {
    LogicalTree bad{.root = MakeApply(MakeScan("o"), MakeScan("r"),
                                      static_cast<uint8_t>(JoinKind::kSingle)),
                    .context_memo = &memo};
    EXPECT_EQ(DecorrelateTree(bad.root, &memo,
                              DecorrelateOptions{.demand_guard = bad_guard}),
              0U);
    EXPECT_TRUE(ContainsOp(*bad.root, LO::kApply));

    LogicalTree no_memo{.root =
                            MakeApply(MakeScan("o"), MakeScan("r"),
                                      static_cast<uint8_t>(JoinKind::kSingle))};
    EXPECT_EQ(DecorrelateTree(no_memo.root, nullptr,
                              DecorrelateOptions{.demand_guard = good_guard}),
              0U);
    EXPECT_TRUE(ContainsOp(*no_memo.root, LO::kApply));

    LogicalTree good{.root = MakeApply(MakeScan("o"), MakeScan("r"),
                                       static_cast<uint8_t>(JoinKind::kSingle)),
                     .context_memo = &memo};
    EXPECT_EQ(DecorrelateTree(good.root, &memo,
                              DecorrelateOptions{.demand_guard = good_guard}),
              1U);
    EXPECT_SUCCESS(VerifyLogicalTree(good));
    EXPECT_FALSE(ContainsOp(*good.root, LO::kApply));
  }

  // Correlated simple selection, global aggregate, and general D-join paths
  // must also reject a throwing demand_guard.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    LogicalTree simple{
        .root = MakeApply(MakeScan("o"), std::move(sel),
                          static_cast<uint8_t>(JoinKind::kSingle)),
        .context_memo = &memo};
    EXPECT_EQ(DecorrelateTree(simple.root, &memo,
                              DecorrelateOptions{.demand_guard = bad_guard}),
              0U);
    EXPECT_TRUE(ContainsOp(*simple.root, LO::kApply));
  }
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto agg = MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(
                          AT::kCount, ConstantValueExp(Value(int64_t{1}))))}},
        std::move(sel));
    LogicalTree grouped{
        .root = MakeApply(MakeScan("o"), std::move(agg),
                          static_cast<uint8_t>(JoinKind::kSingle)),
        .context_memo = &memo};
    EXPECT_EQ(DecorrelateTree(grouped.root, &memo,
                              DecorrelateOptions{.demand_guard = bad_guard}),
              0U);
    EXPECT_TRUE(ContainsOp(*grouped.root, LO::kApply));
  }
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("r", "v")), BO::kLessThan,
               ColumnValueExp(ColumnName("o", "x")))},
        MakeScan("r"));
    LogicalTree djoin{
        .root = MakeApply(MakeScan("o"), std::move(sel),
                          static_cast<uint8_t>(JoinKind::kSingle)),
        .context_memo = &memo};
    EXPECT_EQ(DecorrelateTree(djoin.root, &memo,
                              DecorrelateOptions{.demand_guard = bad_guard}),
              0U);
    EXPECT_TRUE(ContainsOp(*djoin.root, LO::kApply));
  }
}

TEST(DecorrelateTest, UnboundedOffsetDecorrelatesAndPreservesSemantics) {
  cascades::Memo memo = MakeMultiTableMemo();
  constexpr size_t kMaxInt64 =
      static_cast<size_t>(std::numeric_limits<int64_t>::max());
  const Expression non_equi = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b", "k")), BO::kGreaterThan,
      ColumnValueExp(ColumnName("a", "k")));

  auto mk_unbounded_offset =
      [&](Expression pred, size_t offset, JoinKind kind, bool with_sort,
          bool asc = true, std::optional<bool> nulls_first = std::nullopt,
          bool with_ties = false, size_t prior_offset = 0) {
        std::unique_ptr<LogicalNode> base = MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = std::move(pred)},
            MakeScan("b"));
        if (with_sort) {
          LE sort_le{.operation = LO::kSort,
                     .target_list = {NamedExpression(
                         "v", ColumnValueExp(ColumnName("b", "v")))},
                     .sort_ascending = {asc}};
          if (nulls_first.has_value()) {
            sort_le.sort_nulls_first = {nulls_first};
          }
          base = MakeUnaryLogicalNode(std::move(sort_le), std::move(base));
        }
        auto lim = MakeUnaryLogicalNode(LE{.operation = LO::kLimit,
                                           .limit_count = std::nullopt,
                                           .limit_offset = offset,
                                           .prior_limit_offset = prior_offset,
                                           .with_ties = with_ties},
                                        std::move(base));
        return LogicalTree{.root = MakeApply(MakeScan("a"), std::move(lim),
                                             static_cast<uint8_t>(kind))};
      };

  for (const JoinKind kind :
       {JoinKind::kSingle, JoinKind::kLeftOuter, JoinKind::kInner,
        JoinKind::kSemi, JoinKind::kAnti, JoinKind::kMark}) {
    LogicalTree equi =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), 2, kind, true,
                            /*asc=*/false, /*nulls_first=*/false);

    ASSERT_EQ(DecorrelateTree(equi.root, &memo), 1U);

    EXPECT_SUCCESS(VerifyLogicalTree(equi));
    EXPECT_FALSE(ContainsOp(*equi.root, LO::kApply));
    ASSERT_EQ(equi.root->kids[1]->expr.operation, LO::kSelection);
    ASSERT_EQ(equi.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
    const LE& win_le = equi.root->kids[1]->kids[0]->expr;
    EXPECT_FALSE(win_le.ranking_limit.has_value());
    EXPECT_FALSE(win_le.ranking_limit_slot.has_value());
    ASSERT_EQ(win_le.target_list.size(), 1U);
    const auto& win_fn =
        win_le.target_list[0].expression->AsWindowFunctionCallExpression();
    EXPECT_EQ(win_fn.function, "ROW_NUMBER");
    ASSERT_EQ(win_fn.order_by.size(), 1U);
    EXPECT_FALSE(win_fn.order_by[0].ascending);
    EXPECT_EQ(win_fn.order_by[0].nulls_first, std::optional<bool>{false});
    ASSERT_TRUE(equi.root->kids[1]->expr.predicate.has_value());
    const std::string pred_str =
        (*equi.root->kids[1]->expr.predicate)->ToString();
    EXPECT_NE(pred_str.find("> 2"), std::string::npos);
    EXPECT_EQ(pred_str.find("<="), std::string::npos);
    if (kind == JoinKind::kSingle) {
      EXPECT_EQ(equi.root->expr.operation, LO::kJoin);
      EXPECT_EQ(equi.root->expr.join_type,
                static_cast<uint8_t>(JoinKind::kSingle));
    }
  }

  {
    LogicalTree no_order =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), 2, JoinKind::kSingle,
                            /*with_sort=*/false);

    ASSERT_EQ(DecorrelateTree(no_order.root, &memo), 1U);

    EXPECT_SUCCESS(VerifyLogicalTree(no_order));
    ASSERT_EQ(no_order.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
    const auto& win_fn = no_order.root->kids[1]
                             ->kids[0]
                             ->expr.target_list[0]
                             .expression->AsWindowFunctionCallExpression();
    EXPECT_EQ(win_fn.function, "ROW_NUMBER");
    EXPECT_TRUE(win_fn.order_by.empty());
    EXPECT_FALSE(
        no_order.root->kids[1]->kids[0]->expr.ranking_limit.has_value());
  }

  {
    LogicalTree ne_single =
        mk_unbounded_offset(non_equi, 2, JoinKind::kSingle, /*with_sort=*/true,
                            /*asc=*/false, /*nulls_first=*/true);

    ASSERT_EQ(DecorrelateTree(ne_single.root, &memo), 1U);

    EXPECT_SUCCESS(VerifyLogicalTree(ne_single));
    EXPECT_FALSE(ContainsOp(*ne_single.root, LO::kApply));
    ASSERT_EQ(ne_single.root->expr.operation, LO::kProjection);
    ASSERT_EQ(ne_single.root->kids[0]->expr.operation, LO::kJoin);
    EXPECT_EQ(ne_single.root->kids[0]->expr.join_type,
              static_cast<uint8_t>(JoinKind::kSingle));
    const LogicalNode* sel = ne_single.root->kids[0]->kids[1].get();
    ASSERT_EQ(sel->expr.operation, LO::kSelection);
    ASSERT_EQ(sel->kids[0]->expr.operation, LO::kWindow);
    const LE& win_le = sel->kids[0]->expr;
    EXPECT_FALSE(win_le.ranking_limit.has_value());
    EXPECT_FALSE(win_le.ranking_limit_slot.has_value());
    const auto& win_fn =
        win_le.target_list[0].expression->AsWindowFunctionCallExpression();
    EXPECT_EQ(win_fn.function, "ROW_NUMBER");
    ASSERT_EQ(win_fn.order_by.size(), 1U);
    EXPECT_FALSE(win_fn.order_by[0].ascending);
    EXPECT_EQ(win_fn.order_by[0].nulls_first, std::optional<bool>{true});
    const std::string pred_str = (*sel->expr.predicate)->ToString();
    EXPECT_NE(pred_str.find("> 2"), std::string::npos);
    EXPECT_EQ(pred_str.find("<="), std::string::npos);
  }

  {
    LogicalTree off0_ne =
        mk_unbounded_offset(non_equi, 0, JoinKind::kSingle, /*with_sort=*/true);
    LogicalTree off0_semi = mk_unbounded_offset(
        EqCol("b", "k", "a", "k"), 0, JoinKind::kSemi, /*with_sort=*/true);

    ASSERT_EQ(DecorrelateTree(off0_ne.root, &memo), 1U);
    ASSERT_EQ(DecorrelateTree(off0_semi.root, &memo), 1U);

    EXPECT_SUCCESS(VerifyLogicalTree(off0_ne));
    EXPECT_FALSE(ContainsOp(*off0_ne.root, LO::kApply));
    EXPECT_FALSE(ContainsOp(*off0_ne.root, LO::kWindow));
    EXPECT_TRUE(ContainsOp(*off0_ne.root, LO::kSort));
    EXPECT_SUCCESS(VerifyLogicalTree(off0_semi));
    EXPECT_EQ(off0_semi.root->expr.operation, LO::kSemiJoin);
    EXPECT_FALSE(ContainsOp(*off0_semi.root, LO::kLimit));
  }

  {
    LogicalTree max_ok =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), kMaxInt64,
                            JoinKind::kSingle, /*with_sort=*/true);
    LogicalTree max_ok_ne =
        mk_unbounded_offset(non_equi, kMaxInt64, JoinKind::kSingle, true);

    ASSERT_EQ(DecorrelateTree(max_ok.root, &memo), 1U);
    ASSERT_EQ(DecorrelateTree(max_ok_ne.root, &memo), 1U);

    EXPECT_SUCCESS(VerifyLogicalTree(max_ok));
    EXPECT_SUCCESS(VerifyLogicalTree(max_ok_ne));
  }

  {
    LogicalTree overflow_eq =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), kMaxInt64 + 1,
                            JoinKind::kSingle, /*with_sort=*/true);
    LogicalTree overflow_ne =
        mk_unbounded_offset(non_equi, kMaxInt64 + 1, JoinKind::kSingle, true);
    LogicalTree ties_eq =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), 2, JoinKind::kSingle,
                            /*with_sort=*/true, true, std::nullopt, true);
    LogicalTree ties_ne = mk_unbounded_offset(non_equi, 2, JoinKind::kSingle,
                                              true, true, std::nullopt, true);
    LogicalTree prior_eq =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), 2, JoinKind::kSingle,
                            true, true, std::nullopt, false, 1);
    LogicalTree prior_ne = mk_unbounded_offset(
        non_equi, 2, JoinKind::kSingle, true, true, std::nullopt, false, 1);
    LogicalTree mark_na =
        mk_unbounded_offset(EqCol("b", "k", "a", "k"), 2, JoinKind::kMark,
                            /*with_sort=*/true);
    auto topn_unbounded_zero = MakeApply(
        MakeScan("a"),
        MakeUnaryLogicalNode(
            LE{.operation = LO::kTopN,
               .target_list = {
                   NamedExpression("v", ColumnValueExp(ColumnName("b", "v")))},
               .limit_count = std::nullopt,
               .limit_offset = 0},
            MakeUnaryLogicalNode(
                LE{.operation = LO::kSelection, .predicate = non_equi},
                MakeScan("b"))),
        static_cast<uint8_t>(JoinKind::kSingle));

    EXPECT_EQ(DecorrelateTree(overflow_eq.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(overflow_ne.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(ties_eq.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(ties_ne.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(prior_eq.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(prior_ne.root, &memo), 0U);
    EXPECT_EQ(DecorrelateTree(topn_unbounded_zero, &memo), 0U);

    // mark_null_aware kMark bypasses TryDecorrelateLimitOrTopN and lowers
    // soundly via PushDependentJoin while keeping mark_null_aware intact.
    ASSERT_EQ(DecorrelateTree(mark_na.root, &memo,
                              DecorrelateOptions{.mark_null_aware = true}),
              1U);
    EXPECT_SUCCESS(VerifyLogicalTree(mark_na));
    EXPECT_EQ(mark_na.root->expr.operation, LO::kJoin);
    EXPECT_EQ(mark_na.root->expr.join_type,
              static_cast<uint8_t>(JoinKind::kMark));
    EXPECT_TRUE(mark_na.root->expr.mark_null_aware);
    ASSERT_EQ(mark_na.root->kids[1]->expr.operation, LO::kSelection);
    ASSERT_EQ(mark_na.root->kids[1]->kids[0]->expr.operation, LO::kWindow);
    EXPECT_FALSE(
        mark_na.root->kids[1]->kids[0]->expr.ranking_limit.has_value());
  }
}

TEST(DecorrelateTest, CorrelatedUnboundedOffsetExecutesEndToEnd) {
  const std::string db_name = "decorr_unbounded_off_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);
  auto exec = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  };
  auto query_rows = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    if (!r.HasValue()) {
      (void)ctx.txn_.Abort();
      return "ERR:" + engine.LastError();
    }
    std::string out;
    bool first = true;
    r.Value().ForEach([&](const Row& row) {
      if (!first) {
        out += ";";
      }
      first = false;
      for (size_t i = 0; i < row.Count(); ++i) {
        if (i > 0) {
          out += "|";
        }
        if (row[i].IsNull()) {
          out += "NULL";
        } else {
          std::ostringstream os;
          os << row[i];
          out += os.str();
        }
      }
    });
    const Status st = r.Value().GetStatus();
    EXPECT_EQ(st, Status::kSuccess) << sql << " -> " << st.GetMessage();
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return out;
  };
  auto query_error = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    if (!r.HasValue()) {
      (void)ctx.txn_.Abort();
      return engine.LastError().empty()
                 ? std::string(r.GetStatus().GetMessage())
                 : engine.LastError();
    }
    r.Value().Drain();
    const Status st = r.Value().GetStatus();
    (void)ctx.txn_.Abort();
    return st == Status::kSuccess ? std::string{}
                                  : std::string(st.GetMessage());
  };

  for (const char* ddl : {
           "CREATE TABLE o (id INT64, k INT64, flag BOOL);",
           "INSERT INTO o VALUES (1, 0, FALSE), (2, 1, FALSE), (3, 2, FALSE), "
           "(4, 3, TRUE), (5, 3, FALSE), (6, NULL, TRUE);",
           "CREATE TABLE o_four (id INT64, k INT64, flag BOOL);",
           "INSERT INTO o_four VALUES (1, 4, FALSE), (2, 4, TRUE);",
           "CREATE TABLE r (k INT64, v INT64);",
           "INSERT INTO r VALUES (1, 10), (2, 20), (2, 21), "
           "(3, NULL), (3, 30), (3, 31), "
           "(4, 40), (4, 41), (4, 42), (4, 43);",
       }) {
    exec(ddl);
  }

  EXPECT_EQ(query_rows("SELECT o.id, "
                       "(SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v NULLS FIRST LIMIT ALL OFFSET 2) "
                       "FROM o ORDER BY o.id"),
            "1|NULL;2|NULL;3|NULL;4|31;5|31;6|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, "
                       "(SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v DESC NULLS FIRST LIMIT ALL OFFSET 2) "
                       "FROM o ORDER BY o.id"),
            "1|NULL;2|NULL;3|NULL;4|30;5|30;6|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, "
                       "(SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v DESC NULLS LAST LIMIT ALL OFFSET 2) "
                       "FROM o ORDER BY o.id"),
            "1|NULL;2|NULL;3|NULL;4|NULL;5|NULL;6|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, EXISTS("
                       "SELECT 1 FROM r WHERE r.k = o.k "
                       "ORDER BY r.v NULLS FIRST LIMIT ALL OFFSET 2) "
                       "FROM o ORDER BY o.id"),
            "1|0;2|0;3|0;4|1;5|1;6|0");
  EXPECT_EQ(query_rows("SELECT o.id, r2.v FROM o JOIN LATERAL ("
                       "SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v DESC NULLS LAST LIMIT ALL OFFSET 1) r2 "
                       "ON TRUE ORDER BY o.id, r2.v NULLS FIRST"),
            "3|20;4|NULL;4|30;5|NULL;5|30");
  EXPECT_EQ(query_rows("SELECT o.id, "
                       "(SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v NULLS FIRST LIMIT ALL OFFSET 3) "
                       "FROM o ORDER BY o.id"),
            "1|NULL;2|NULL;3|NULL;4|NULL;5|NULL;6|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, "
                       "(SELECT r.v FROM r WHERE r.k = o.k LIMIT ALL OFFSET 2) "
                       "FROM o WHERE o.id IN (1, 2, 3, 6) ORDER BY o.id"),
            "1|NULL;2|NULL;3|NULL;6|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, "
                       "CASE WHEN o.flag THEN "
                       "(SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v LIMIT ALL OFFSET 2) END "
                       "FROM o_four o WHERE o.id = 1 ORDER BY o.id"),
            "1|NULL");
  EXPECT_EQ(query_rows("SELECT o.id, r2.v FROM o_four o JOIN LATERAL ("
                       "SELECT r.v FROM r WHERE r.k <= o.k "
                       "ORDER BY r.k DESC, r.v DESC NULLS LAST "
                       "LIMIT ALL OFFSET 8) r2 "
                       "ON TRUE WHERE o.id = 1 ORDER BY o.id, r2.v"),
            "1|10;1|20");
  EXPECT_EQ(query_rows("SELECT o.id, r2.v FROM o JOIN LATERAL ("
                       "SELECT r.v FROM r WHERE r.k = o.k "
                       "ORDER BY r.v NULLS FIRST LIMIT ALL OFFSET 0) r2 "
                       "ON TRUE WHERE o.id = 3 ORDER BY r2.v"),
            "3|20;3|21");

  const std::string err_equi = query_error(
      "SELECT o.id, "
      "(SELECT r.v FROM r WHERE r.k = o.k "
      "ORDER BY r.v LIMIT ALL OFFSET 2) "
      "FROM o_four o WHERE o.id = 2");
  const std::string err_ne = query_error(
      "SELECT o.id, "
      "(SELECT r.v FROM r WHERE r.k <= o.k "
      "ORDER BY r.v LIMIT ALL OFFSET 2) "
      "FROM o_four o WHERE o.id = 2");
  const std::string err_guard = query_error(
      "SELECT o.id, "
      "CASE WHEN o.flag THEN "
      "(SELECT r.v FROM r WHERE r.k = o.k "
      "ORDER BY r.v LIMIT ALL OFFSET 2) END "
      "FROM o_four o ORDER BY o.id");

  EXPECT_NE(err_equi.find("more than one row"), std::string::npos) << err_equi;
  EXPECT_NE(err_ne.find("more than one row"), std::string::npos) << err_ne;
  EXPECT_NE(err_guard.find("more than one row"), std::string::npos)
      << err_guard;
}

TEST(DecorrelateTest, LimitOrTopNRankingWindowGuardsUnsafeSubtrees) {
  cascades::Memo memo = MakeMultiTableMemo();

  auto mk_limit_tree = [&](std::unique_ptr<LogicalNode> base,
                           std::optional<size_t> count, size_t offset,
                           Expression order_expr,
                           JoinKind kind = JoinKind::kSingle) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        std::move(base));
    std::unique_ptr<LogicalNode> inner;
    if (order_expr != nullptr) {
      LE sort_le{.operation = LO::kSort,
                 .target_list = {NamedExpression("ord", std::move(order_expr))},
                 .sort_ascending = {true}};
      sel = MakeUnaryLogicalNode(std::move(sort_le), std::move(sel));
    }
    inner = MakeUnaryLogicalNode(LE{.operation = LO::kLimit,
                                    .limit_count = count,
                                    .limit_offset = offset},
                                 std::move(sel));
    return LogicalTree{.root = MakeApply(MakeScan("a"), std::move(inner),
                                         static_cast<uint8_t>(kind))};
  };

  auto has_ranking_window = [](const LogicalNode& root) {
    return ContainsOp(root, LO::kWindow) && !ContainsOp(root, LO::kApply);
  };
  auto find_tag = [](auto& self, const LogicalNode& n,
                     const char* tag) -> const LogicalNode* {
    if (n.tag_hint == tag) {
      return &n;
    }
    for (const auto& k : n.kids) {
      if (k != nullptr) {
        if (const LogicalNode* hit = self(self, *k, tag)) {
          return hit;
        }
      }
    }
    return nullptr;
  };

  for (const std::optional<size_t> count :
       {std::optional<size_t>{1}, std::optional<size_t>{std::nullopt}}) {
    // 1. Throwing ORDER BY expression (1 / b.v) must bypass
    //    TryDecorrelateLimitOrTopN (never emitting decorr_limit_win above raw
    //    scan b); if TryPushDependentJoin handles it, it must wrap the D-join
    //    (djoin_limit_win) over a domain-filtered join.
    {
      const Expression div_expr =
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                              ColumnValueExp(ColumnName("b", "v")));
      LogicalTree tree = mk_limit_tree(MakeScan("b"), count, 2, div_expr);
      const size_t rewrites = DecorrelateTree(tree.root, &memo);
      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
      if (rewrites > 0) {
        const LogicalNode* djoin_win =
            find_tag(find_tag, *tree.root, "djoin_limit_win");
        ASSERT_NE(djoin_win, nullptr);
        EXPECT_TRUE(ContainsOp(*djoin_win, LO::kJoin));
      } else {
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
    }

    // 2. Throwing expression beneath kSelection.
    {
      const Expression div_expr =
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                              ColumnValueExp(ColumnName("b", "v")));
      std::unique_ptr<LogicalNode> throwing_proj = MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("b", "k"))),
                 NamedExpression("v", ColumnValueExp(ColumnName("b", "v"))),
                 NamedExpression("inv", div_expr)}},
          MakeScan("b"));
      LogicalTree tree = mk_limit_tree(std::move(throwing_proj), count, 2,
                                       ColumnValueExp(ColumnName("b", "v")));
      EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);
      EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      EXPECT_FALSE(has_ranking_window(*tree.root));
    }

    // 3a. Volatile ORDER BY expression (RAND()).
    {
      LogicalTree tree =
          mk_limit_tree(MakeScan("b"), count, 2, FunctionCallExp("RAND", {}));
      EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);
      EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      EXPECT_FALSE(has_ranking_window(*tree.root));
    }

    // 3b. Inner kSample beneath kSelection.
    {
      std::unique_ptr<LogicalNode> sampled = MakeUnaryLogicalNode(
          LE{.operation = LO::kSample,
             .sample_size = ConstantValueExp(Value(int64_t{1}))},
          MakeScan("b"));
      LogicalTree tree = mk_limit_tree(std::move(sampled), count, 2,
                                       ColumnValueExp(ColumnName("b", "v")));
      EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);
      EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      EXPECT_FALSE(has_ranking_window(*tree.root));
    }

    // 4. Parameter slot inside ORDER BY expression.
    {
      LogicalTree tree = mk_limit_tree(
          MakeScan("b"), count, 2,
          BinaryExpressionExp(
              ColumnValueExp(ColumnName("b", "v")), BO::kAdd,
              std::make_shared<ParameterSlot>(0, Value(int64_t{1}))));
      EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);
      EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      EXPECT_FALSE(has_ranking_window(*tree.root));
    }
  }
}

TEST(DecorrelateTest, SemiAntiLimitOrTopNPreservesPredicateAndGuardsUnsafe) {
  cascades::Memo memo = MakeMultiTableMemo();

  auto find_tag = [](auto& self, const LogicalNode& n,
                     const char* tag) -> const LogicalNode* {
    if (n.tag_hint == tag) {
      return &n;
    }
    for (const auto& k : n.kids) {
      if (k != nullptr) {
        if (const LogicalNode* hit = self(self, *k, tag)) {
          return hit;
        }
      }
    }
    return nullptr;
  };
  auto mk_limit_tree = [&](std::unique_ptr<LogicalNode> base,
                           std::optional<size_t> count, Expression order_expr,
                           JoinKind kind, Expression apply_pred = nullptr,
                           bool use_topn = false) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        std::move(base));
    std::unique_ptr<LogicalNode> inner;
    if (use_topn) {
      inner = MakeUnaryLogicalNode(
          LE{.operation = LO::kTopN,
             .target_list = {NamedExpression("ord", std::move(order_expr))},
             .sort_ascending = {true},
             .limit_count = count,
             .limit_offset = 0},
          std::move(sel));
    } else {
      if (order_expr != nullptr) {
        sel = MakeUnaryLogicalNode(
            LE{.operation = LO::kSort,
               .target_list = {NamedExpression("ord", std::move(order_expr))},
               .sort_ascending = {true}},
            std::move(sel));
      }
      inner = MakeUnaryLogicalNode(
          LE{.operation = LO::kLimit, .limit_count = count, .limit_offset = 0},
          std::move(sel));
    }
    return LogicalTree{.root = MakeApply(MakeScan("a"), std::move(inner),
                                         static_cast<uint8_t>(kind),
                                         std::move(apply_pred))};
  };

  for (const JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti}) {
    for (const bool use_topn : {false, true}) {
      // Predicated kSemi/kAnti with LIMIT 1 / TopN(1) must fall through to
      // the ranking-window branch rather than dropping LIMIT.
      {
        LogicalTree tree = mk_limit_tree(
            MakeScan("b"), size_t{1}, ColumnValueExp(ColumnName("b", "v")),
            kind, EqCol("a", "v", "b", "v"), use_topn);

        ASSERT_EQ(DecorrelateTree(tree.root, &memo), 1U);

        EXPECT_SUCCESS(VerifyLogicalTree(tree));
        EXPECT_FALSE(ContainsOp(*tree.root, LO::kApply));
        EXPECT_NE(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kWindow));
        ASSERT_TRUE(tree.root->expr.predicate.has_value());
      }

      // Unpredicated kSemi/kAnti must reject throwing expressions beneath
      // kSelection, volatile RAND(), kSample, kQueryExp, and ParameterSlot.
      {
        const Expression div_expr = BinaryExpressionExp(
            ConstantValueExp(Value(int64_t{1})), BO::kDivide,
            ColumnValueExp(ColumnName("b", "v")));
        std::unique_ptr<LogicalNode> throwing_proj = MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("k", ColumnValueExp(ColumnName("b", "k"))),
                   NamedExpression("v", ColumnValueExp(ColumnName("b", "v"))),
                   NamedExpression("inv", div_expr)}},
            MakeScan("b"));
        LogicalTree tree = mk_limit_tree(std::move(throwing_proj), size_t{1},
                                         ColumnValueExp(ColumnName("b", "v")),
                                         kind, nullptr, use_topn);

        const size_t rewrites = DecorrelateTree(tree.root, &memo);

        EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
        EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_local"), nullptr);
        if (rewrites > 0) {
          ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_limit_win"), nullptr);
          ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_sel_join"), nullptr);
          EXPECT_TRUE(ContainsOp(*tree.root, LO::kCrossJoin) ||
                      ContainsOp(*tree.root, LO::kJoin));
        } else {
          EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
        }
      }
      {
        LogicalTree tree =
            mk_limit_tree(MakeScan("b"), size_t{1}, FunctionCallExp("RAND", {}),
                          kind, nullptr, use_topn);

        EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
      {
        std::unique_ptr<LogicalNode> sampled = MakeUnaryLogicalNode(
            LE{.operation = LO::kSample,
               .sample_size = ConstantValueExp(Value(int64_t{1}))},
            MakeScan("b"));
        LogicalTree tree = mk_limit_tree(std::move(sampled), size_t{1},
                                         ColumnValueExp(ColumnName("b", "v")),
                                         kind, nullptr, use_topn);

        EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
      {
        const Expression qexp =
            QueryExpressionExp(std::make_shared<SelectStatement>(),
                               ColumnValueExp(ColumnName("b", "v")),
                               /*exists=*/true, /*negated=*/false);
        LogicalTree tree = mk_limit_tree(MakeScan("b"), size_t{1}, qexp, kind,
                                         nullptr, use_topn);

        EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
      {
        LogicalTree tree = mk_limit_tree(
            MakeScan("b"), size_t{1},
            BinaryExpressionExp(
                ColumnValueExp(ColumnName("b", "v")), BO::kAdd,
                std::make_shared<ParameterSlot>(0, Value(int64_t{1}))),
            kind, nullptr, use_topn);

        EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
    }

    // Predicated kSemi/kAnti with LIMIT ALL OFFSET 0 must not take the
    // kSemi/kAnti drop-LIMIT fast path or lose its predicate.
    {
      LogicalTree tree = mk_limit_tree(
          MakeScan("b"), std::nullopt, ColumnValueExp(ColumnName("b", "v")),
          kind, EqCol("a", "v", "b", "v"), /*use_topn=*/false);

      const size_t rewrites = DecorrelateTree(tree.root, &memo);

      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_local"), nullptr);
      if (rewrites > 0) {
        ASSERT_TRUE(tree.root->expr.predicate.has_value());
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kSort));
      } else {
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
    }

    // Unpredicated kSemi/kAnti with LIMIT ALL OFFSET 0 must also guard unsafe
    // inner subtrees in TryDecorrelateLimitOrTopN.
    {
      const Expression div_expr =
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                              ColumnValueExp(ColumnName("b", "v")));
      std::unique_ptr<LogicalNode> throwing_proj = MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("b", "k"))),
                 NamedExpression("inv", div_expr)}},
          MakeScan("b"));
      LogicalTree tree = mk_limit_tree(std::move(throwing_proj), std::nullopt,
                                       ColumnValueExp(ColumnName("b", "k")),
                                       kind, nullptr, /*use_topn=*/false);

      const size_t rewrites = DecorrelateTree(tree.root, &memo);

      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_local"), nullptr);
      if (rewrites > 0) {
        ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_sel_join"), nullptr);
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kCrossJoin) ||
                    ContainsOp(*tree.root, LO::kJoin));
      } else {
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
    }
  }
}

TEST(DecorrelateTest, SemiAntiLimitSqlPreservesLimitAndAvoidsSpuriousThrow) {
  const std::string db_name = "decorr_semi_anti_r2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);

  auto exec = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  };
  auto query_rows = [&](const std::string& sql) -> std::string {
    TransactionContext ctx = db->BeginContext();
    auto r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << engine.LastError();
    if (!r.HasValue()) {
      (void)ctx.txn_.Abort();
      return "<ERR>";
    }
    std::string out;
    bool first = true;
    r.Value().ForEach([&](const Row& row) {
      if (!first) {
        out += ";";
      }
      first = false;
      for (size_t i = 0; i < row.Count(); ++i) {
        if (i > 0) {
          out += "|";
        }
        if (row[i].IsNull()) {
          out += "NULL";
        } else {
          std::ostringstream os;
          os << row[i];
          out += os.str();
        }
      }
    });
    const Status st = r.Value().GetStatus();
    EXPECT_EQ(st, Status::kSuccess) << sql << " -> " << st.GetMessage();
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return out;
  };

  for (const char* ddl : {
           "CREATE TABLE a (k INT64, x INT64);",
           "CREATE TABLE a_empty (k INT64, x INT64);",
           "CREATE TABLE b (k INT64, y INT64, v INT64);",
           "INSERT INTO a VALUES (1, 20), (2, 10), (3, 99), (NULL, 10);",
           "INSERT INTO b VALUES (1, 10, 1), (1, 20, 2), (2, 10, 1), "
           "(9, 0, 0);",
       }) {
    exec(ddl);
  }

  EXPECT_EQ(query_rows("SELECT a.k FROM a "
                       "WHERE a.x IN (SELECT b.y FROM b WHERE b.k = a.k "
                       "ORDER BY b.v LIMIT 1) "
                       "ORDER BY a.k"),
            "2");
  EXPECT_EQ(query_rows("SELECT a_empty.k FROM a_empty "
                       "WHERE EXISTS (SELECT * FROM "
                       "(SELECT b.k, 1 / b.v AS inv FROM b) s "
                       "WHERE s.k = a_empty.k ORDER BY s.k LIMIT 1)"),
            "");
  EXPECT_EQ(query_rows("SELECT a.k FROM a WHERE a.k = 3 "
                       "AND EXISTS (SELECT 1 / b.v FROM b "
                       "WHERE b.k = a.k ORDER BY b.k LIMIT 1)"),
            "");
  EXPECT_EQ(query_rows("SELECT a.k FROM a WHERE a.k IS NULL "
                       "AND a.x IN (SELECT 1 / b.v FROM b "
                       "WHERE b.k = a.k ORDER BY b.v LIMIT 1)"),
            "");
}

TEST(DecorrelateTest, LimitOrTopNRejectsThrowingPredAndOpaqueInnerOps) {
  cascades::Memo memo = MakeMultiTableMemo();

  auto find_tag = [](auto& self, const LogicalNode& n,
                     const char* tag) -> const LogicalNode* {
    if (n.tag_hint == tag) {
      return &n;
    }
    for (const auto& k : n.kids) {
      if (k != nullptr) {
        if (const LogicalNode* hit = self(self, *k, tag)) {
          return hit;
        }
      }
    }
    return nullptr;
  };
  auto mk_limit_tree = [&](std::unique_ptr<LogicalNode> base, JoinKind kind,
                           Expression apply_pred = nullptr) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        std::move(base));
    auto sort = MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {
               NamedExpression("ord", ColumnValueExp(ColumnName("b", "v")))},
           .sort_ascending = {true}},
        std::move(sel));
    auto lim = MakeUnaryLogicalNode(LE{.operation = LO::kLimit,
                                       .limit_count = size_t{1},
                                       .limit_offset = 0},
                                    std::move(sort));
    return LogicalTree{.root = MakeApply(MakeScan("a"), std::move(lim),
                                         static_cast<uint8_t>(kind),
                                         std::move(apply_pred))};
  };

  // Throwing / volatile / subquery / parameter residual predicates on kApply
  // must not be folded into TryDecorrelateLimitOrTopN's ranking-window join.
  const Expression div_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ColumnValueExp(ColumnName("b", "v"))),
      BO::kEquals, ColumnValueExp(ColumnName("a", "v")));
  const Expression vol_pred =
      BinaryExpressionExp(FunctionCallExp("RAND", {}), BO::kEquals,
                          ColumnValueExp(ColumnName("a", "v")));
  const Expression query_pred = QueryExpressionExp(
      std::make_shared<SelectStatement>(), ColumnValueExp(ColumnName("a", "v")),
      /*exists=*/true, /*negated=*/false);
  const Expression param_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b", "v")), BO::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));

  for (const Expression& bad_pred :
       {div_pred, vol_pred, query_pred, param_pred}) {
    for (const JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti,
                                JoinKind::kLeftOuter, JoinKind::kSingle}) {
      LogicalTree tree = mk_limit_tree(MakeScan("b"), kind, bad_pred);

      const size_t rewrites = DecorrelateTree(tree.root, &memo);

      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
      EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_local"), nullptr);
      if (rewrites > 0) {
        ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_limit_win"), nullptr);
        const LogicalNode* rejoin =
            find_tag(find_tag, *tree.root, "djoin_rejoin");
        ASSERT_NE(rejoin, nullptr);
        ASSERT_TRUE(rejoin->expr.predicate.has_value());
      } else {
        EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
      }
    }
  }

  // SubtreeCannotThrow must conservatively reject kUnnest, kRecursiveCte, and
  // kVectorSearch (and any node carrying vector_search metadata).
  {
    auto unnest = MakeUnaryLogicalNode(
        LE{.operation = LO::kUnnest,
           .predicate = ColumnValueExp(ColumnName("b", "v")),
           .unnest_alias = "u"},
        MakeScan("b"));
    LogicalTree tree = mk_limit_tree(std::move(unnest), JoinKind::kSingle);

    const size_t rewrites = DecorrelateTree(tree.root, &memo);

    EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
    EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_local"), nullptr);
    if (rewrites > 0) {
      ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_limit_win"), nullptr);
      ASSERT_NE(find_tag(find_tag, *tree.root, "djoin_sel_join"), nullptr);
    } else {
      EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
    }
  }
  {
    std::vector<std::unique_ptr<LogicalNode>> rkids;
    rkids.push_back(MakeScan("b"));
    rkids.push_back(MakeScan("b"));
    auto rcte = MakeLogicalNode(LE{.operation = LO::kRecursiveCte},
                                std::move(rkids), {"b"});
    LogicalTree tree = mk_limit_tree(std::move(rcte), JoinKind::kSingle);

    EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

    EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
    EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
  }
  auto make_vsearch = [&](Expression pushed_where) {
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>();
    spec->table = "b";
    spec->pushed_where = std::move(pushed_where);
    return MakeLogicalNode(LE{.operation = LO::kVectorSearch,
                              .table = "b",
                              .vector_search = std::move(spec)},
                           {}, {"b"});
  };
  {
    LogicalTree tree = mk_limit_tree(make_vsearch(nullptr), JoinKind::kSingle);

    EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

    EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
    EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
  }
  {
    LogicalTree tree = mk_limit_tree(
        make_vsearch(std::make_shared<ParameterSlot>(0, Value(int64_t{1}))),
        JoinKind::kSingle);

    EXPECT_EQ(DecorrelateTree(tree.root, &memo), 0U);

    EXPECT_TRUE(ContainsOp(*tree.root, LO::kApply));
    EXPECT_EQ(find_tag(find_tag, *tree.root, "decorr_limit_win"), nullptr);
  }

  // SubtreeHasVolatileOrSample must inspect VectorSearchLogicalSpec::
  // pushed_where (exercised via TryDecorrelateProjectionOverSelection).
  auto mk_proj_sel_vsearch = [&](Expression pushed_where) {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("b", "k", "a", "k")},
        make_vsearch(std::move(pushed_where)));
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("b", "k")))}},
        std::move(sel));
    return LogicalTree{.root =
                           MakeApply(MakeScan("a"), std::move(proj),
                                     static_cast<uint8_t>(JoinKind::kSemi))};
  };
  {
    LogicalTree clean = mk_proj_sel_vsearch(nullptr);

    EXPECT_EQ(DecorrelateTree(clean.root, &memo), 1U);

    EXPECT_FALSE(ContainsOp(*clean.root, LO::kApply));
  }
  {
    LogicalTree volatile_vs = mk_proj_sel_vsearch(FunctionCallExp("RAND", {}));

    EXPECT_EQ(DecorrelateTree(volatile_vs.root, &memo), 0U);

    EXPECT_TRUE(ContainsOp(*volatile_vs.root, LO::kApply));
  }
}

}  // namespace
}  // namespace tinylamb::normalize
