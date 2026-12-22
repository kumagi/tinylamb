/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/decorrelate.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/search/cte_dag.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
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
         .target_list = {
             NamedExpression(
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
  EXPECT_EQ(outs[0].name, "k");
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
  EXPECT_EQ(tree_3vl.root->expr.operation, LO::kJoin);
  EXPECT_EQ(tree_3vl.root->expr.join_type,
            static_cast<uint8_t>(JoinKind::kMark));
  ASSERT_TRUE(tree_3vl.root->expr.predicate.has_value());
  EXPECT_NE((*tree_3vl.root->expr.predicate)->ToString().find("IS TRUE"),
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
  EXPECT_EQ(tree.root->expr.operation, LO::kAntiJoin);
  EXPECT_EQ(tree.root->expr.join_type,
            static_cast<uint8_t>(JoinKind::kNullAwareAnti));
  ASSERT_TRUE(tree.root->expr.predicate.has_value());
  EXPECT_NE((*tree.root->expr.predicate)->ToString().find("IS TRUE"),
            std::string::npos);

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
  EXPECT_EQ(DecorrelateTree(zero_tree.root, &memo), 0U);
  EXPECT_TRUE(ContainsOp(*zero_tree.root, LO::kLimit));
}

TEST(DecorrelateTest, CostBasedMagicSetsSelectivityGate) {
  EXPECT_TRUE(ShouldUseMagicSetDomain(10.0, 10000.0, 50000.0, false));
  EXPECT_FALSE(ShouldUseMagicSetDomain(8000.0, 10000.0, 50000.0, false));
  EXPECT_FALSE(ShouldUseMagicSetDomain(10.0, 10000.0, 50000.0, true));

  cascades::CteCostProfile volatile_cte{
      .name = "vol_cte",
      .ref_count = 1,
      .is_volatile = true,
      .base_compute_cost = 100.0,
      .output_rows = 100.0,
  };
  EXPECT_TRUE(cascades::DecideCteMaterialization(volatile_cte).materialize);
  cascades::CteCostProfile selective_cte{
      .name = "sel_cte",
      .ref_count = 2,
      .base_compute_cost = 100.0,
      .output_rows = 100.0,
      .per_ref_pushdown_sel = {0.1, 0.1},
  };
  EXPECT_FALSE(cascades::DecideCteMaterialization(selective_cte).materialize);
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
  // 1. Projection over Selection fails closed when demand_guard is set.
  {
    auto sel = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = EqCol("r", "k", "o", "k")},
        MakeScan("r"));
    auto proj = MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("v", ColumnValueExp(ColumnName("r", "v")))}},
        std::move(sel));
    LogicalTree t{.root = MakeApply(MakeScan("o"), std::move(proj),
                                    static_cast<uint8_t>(JoinKind::kSingle))};
    DecorrelateOptions opts{.demand_guard = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("o", "flag")),
                                BO::kEquals,
                                ConstantValueExp(Value(int64_t{1})))};
    EXPECT_EQ(DecorrelateTree(t.root, &memo, opts), 0U);
    EXPECT_EQ(t.root->expr.operation, LO::kApply);
  }
  // 2. Global agg fails closed on wrapped COUNT/COALESCE and when D2 lacks
  // outer columns.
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
    EXPECT_EQ(DecorrelateTree(t.root, &memo), 0U);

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

}  // namespace
}  // namespace tinylamb::normalize
