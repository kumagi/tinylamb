/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/rewrite.hpp"

#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/random_string.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(RewriteTest, IfMixedNumericBranchesKeepDoublePromotion) {
  const Schema schema(
      "s", {Column("flag", ValueType::kInt64), Column("i", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  const auto expression = FunctionCallExp(
      "if", {ColumnValueExp("flag"), ColumnValueExp("i"), ColumnValueExp("d")});
  const auto rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  for (const Row& row : {Row({Value(1), Value(7), Value(2.5)}),
                         Row({Value(0), Value(7), Value(2.5)})}) {
    const auto expected = expression->TryEvaluate(row, schema);
    const auto actual = rewritten->TryEvaluate(row, schema);
    ASSERT_TRUE(expected.HasValue());
    ASSERT_TRUE(actual.HasValue());
    EXPECT_EQ(actual.Value().type, ValueType::kDouble);
    EXPECT_EQ(actual.Value(), expected.Value());
  }
}

// P186: the rewriter's per-child "changed" gate is pointer identity — cheap,
// but only sound while a rule that does not fire returns its input pointer
// and an unchanged node is returned as-is.  Pin that contract so a future
// rule that structurally copies on every pass (which would silently rebuild
// whole trees per iteration) fails here instead.
TEST(ExpressionRewriteTest, NoOpRewritePreservesPointerIdentity) {
  const ExpressionRuleSet& rules = ExpressionRuleSet::Default();
  Expression column = ColumnValueExp("a");
  Expression simple_cmp = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kGreaterThan, ColumnValueExp("b"));
  Expression in_exp = InExpressionExp(
      ColumnValueExp("a"), std::vector<Expression>{ColumnValueExp("b")});

  EXPECT_EQ(ExpressionRewriter(rules).Rewrite(column).get(), column.get());
  EXPECT_EQ(ExpressionRewriter(rules).Rewrite(simple_cmp).get(),
            simple_cmp.get());
  EXPECT_EQ(ExpressionRewriter(rules).Rewrite(in_exp).get(), in_exp.get());
}

TEST(ExpressionRewriteTest, DefaultRulesFoldAndNormalizeRecursively) {
  Expression expression = BinaryExpressionExp(
      ConstantValueExp(Value(10)), BinaryOperation::kLessThan,
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2))));

  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);

  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(rewritten->AsConstantValue().GetValue().Truthy());
}

TEST(ExpressionRewriteTest, RuleCanBeRemovedWithoutChangingOtherRules) {
  ExpressionRuleSet rules = ExpressionRuleSet::Default();
  ASSERT_TRUE(rules.Remove("fold_constant_op"));
  EXPECT_TRUE(rules.Contains("canonicalize_comparison"));
  Expression expression =
      BinaryExpressionExp(ConstantValueExp(Value(10)),
                          BinaryOperation::kLessThan, ColumnValueExp("value"));

  Expression rewritten = ExpressionRewriter(rules).Rewrite(expression);

  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThan);
  EXPECT_EQ(rewritten->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, CustomDslRuleIsIndependent) {
  using namespace expression_dsl;
  ExpressionRuleSet rules;
  rules.Add(ExpressionRule(
      "replace_named_column", Is(TypeTag::kColumnValue, "column"),
      [](const Expression&, const ExpressionBindings& bindings) {
        if (bindings.at("column")->AsColumnValue().GetName() != "old") {
          return Expression{};
        }
        return ColumnValueExp("new");
      }));

  Expression rewritten = ExpressionRewriter(rules).Rewrite(
      BinaryExpressionExp(ColumnValueExp("old"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))));

  EXPECT_EQ(rewritten->AsBinaryExpression().Left()->AsColumnValue().GetName(),
            "new");
}

TEST(ExpressionRewriteTest, SplitAndCombineConjuncts) {
  Expression expression = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))));

  const std::vector<Expression> conjuncts = SplitConjuncts(expression);

  ASSERT_EQ(conjuncts.size(), 2);
  EXPECT_EQ(SplitConjuncts(CombineConjuncts(conjuncts)).size(), 2);
}

TEST(ExpressionRewriteTest, FoldsInAndSimplifiesCase) {
  Expression in =
      InExpressionExp(ConstantValueExp(Value(2)),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  Expression folded =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(in);
  ASSERT_EQ(folded->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(folded->AsConstantValue().GetValue().Truthy());

  Expression case_expression = CaseExpressionExp(
      {{ConstantValueExp(Value(0)), ConstantValueExp(Value(1))},
       {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))}},
      ConstantValueExp(Value(3)));
  Expression simplified =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(case_expression);
  ASSERT_EQ(simplified->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(simplified->AsConstantValue().GetValue(), Value(2));
}

TEST(ExpressionRewriteTest, PatternMatchAndBindings) {
  using namespace expression_dsl;
  Expression expression = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  ExpressionBindings bindings;
  ExpressionPattern pattern =
      AnyBinary(Any("left"), Is(TypeTag::kConstantValue, "right"), "binary");
  ASSERT_TRUE(pattern.Match(expression, &bindings));
  EXPECT_EQ(bindings.size(), 3);
  EXPECT_EQ(bindings.at("left")->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(bindings.at("right")->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(bindings.at("binary")->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, PatternMatchFailures) {
  using namespace expression_dsl;
  Expression expression = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  ExpressionBindings bindings;
  EXPECT_FALSE(Binary(BinaryOperation::kSubtract, Any(), Any())
                   .Match(expression, &bindings));
  EXPECT_FALSE(Is(TypeTag::kInExp).Match(expression, &bindings));
  EXPECT_FALSE(Any().Match(nullptr, &bindings));
  EXPECT_FALSE(Unary(UnaryOperation::kNot, Any()).Match(expression, &bindings));
}

TEST(ExpressionRewriteTest, PatternCaptureConflictRejects) {
  using namespace expression_dsl;
  Expression a = ColumnValueExp("a");
  Expression b = ColumnValueExp("b");
  Expression same = BinaryExpressionExp(a, BinaryOperation::kEquals, a);
  Expression different = BinaryExpressionExp(a, BinaryOperation::kEquals, b);
  ExpressionBindings bindings;
  ExpressionPattern pattern = AnyBinary(Any("x"), Any("x"));
  EXPECT_TRUE(pattern.Match(same, &bindings));
  bindings.clear();
  EXPECT_FALSE(pattern.Match(different, &bindings));
}

TEST(ExpressionRewriteTest, LeafPatternCaptureMaintainsBindings) {
  using namespace expression_dsl;
  const Expression first = ColumnValueExp("a");
  const Expression second = ColumnValueExp("b");
  ExpressionBindings bindings;
  const ExpressionPattern pattern = Is(TypeTag::kColumnValue, "column");

  ASSERT_TRUE(pattern.Match(first, &bindings));
  ASSERT_EQ(bindings.size(), 1U);
  EXPECT_EQ(bindings.at("column").get(), first.get());
  EXPECT_FALSE(pattern.Match(second, &bindings));
  EXPECT_EQ(bindings.at("column").get(), first.get());
}

TEST(ExpressionRewriteTest, RuleApplyWithoutMatchReturnsNull) {
  using namespace expression_dsl;
  ExpressionRule rule("only_in", Is(TypeTag::kInExp),
                      [](const Expression&, const ExpressionBindings&) {
                        return ConstantValueExp(Value(1));
                      });
  EXPECT_EQ(rule.Apply(ConstantValueExp(Value(2))).get(), nullptr);
  EXPECT_NE(rule.Apply(InExpressionExp(ConstantValueExp(Value(1)),
                                       {ConstantValueExp(Value(1))}))
                .get(),
            nullptr);
}

TEST(ExpressionRewriteTest, RuleSetAddRemoveContains) {
  using namespace expression_dsl;
  ExpressionRuleSet rules;
  EXPECT_FALSE(rules.Contains("x"));
  rules.Add(ExpressionRule("x", Any(),
                           [](const Expression&, const ExpressionBindings&) {
                             return Expression{};
                           }));
  EXPECT_TRUE(rules.Contains("x"));
  EXPECT_TRUE(rules.Remove("x"));
  EXPECT_FALSE(rules.Remove("x"));
  EXPECT_FALSE(rules.Contains("x"));
}

TEST(ExpressionRewriteTest, FoldUnaryAndFoldIn) {
  Expression unary =
      UnaryExpressionExp(ConstantValueExp(Value(5)), UnaryOperation::kMinus);
  Expression rewritten_unary =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(unary);
  ASSERT_EQ(rewritten_unary->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_unary->AsConstantValue().GetValue(), Value(-5));

  Expression in =
      InExpressionExp(ConstantValueExp(Value(1)),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  Expression rewritten_in =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(in);
  ASSERT_EQ(rewritten_in->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_in->AsConstantValue().GetValue(), Value(true));

  // Singleton IN is rewritten to an equality, not folded (column child).
  Expression in_nonconst =
      InExpressionExp(ColumnValueExp("x"), {ConstantValueExp(Value(1))});
  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(in_nonconst);
  EXPECT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, CanonicalizeComparison) {
  // Constant on the right is already canonical.
  Expression expr =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(3)));
  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kLessThan);

  // Constant on the left is moved to the right with the operator flipped.
  Expression reversed =
      BinaryExpressionExp(ConstantValueExp(Value(3)),
                          BinaryOperation::kLessThan, ColumnValueExp("v"));
  Expression rewritten_reversed =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(reversed);
  ASSERT_EQ(rewritten_reversed->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_reversed->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThan);
  EXPECT_EQ(rewritten_reversed->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewritten_reversed->AsBinaryExpression().Right()->Type(),
            TypeTag::kConstantValue);
}

namespace {
Column BooleanColumn(const char* name) {
  Column column(name, ValueType::kInt64);
  column.SetBool(true);
  return column;
}
}  // namespace

TEST(ExpressionRewriteTest, BooleanIdentity) {
  const Schema schema("t", {BooleanColumn("x"), BooleanColumn("y")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  Expression x = ColumnValueExp("x");
  EXPECT_EQ(rewriter
                .Rewrite(BinaryExpressionExp(x, BinaryOperation::kAnd,
                                             ConstantValueExp(Value(true))),
                         RewriteContext::kPredicate)
                ->Type(),
            TypeTag::kColumnValue);
  Expression rewritten_or = rewriter.Rewrite(
      BinaryExpressionExp(x, BinaryOperation::kOr, ConstantValueExp(Value(1))),
      RewriteContext::kPredicate);
  ASSERT_EQ(rewritten_or->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_or->AsConstantValue().GetValue(), Value(true));
  Expression rewritten_and = rewriter.Rewrite(
      BinaryExpressionExp(x, BinaryOperation::kAnd, ConstantValueExp(Value(0))),
      RewriteContext::kPredicate);
  ASSERT_EQ(rewritten_and->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_and->AsConstantValue().GetValue(), Value(false));
  EXPECT_EQ(rewriter
                .Rewrite(BinaryExpressionExp(x, BinaryOperation::kOr,
                                             ConstantValueExp(Value(false))),
                         RewriteContext::kPredicate)
                ->Type(),
            TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, DistinctSelfComparisonKeepsOperandErrors) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const Row row({Value(0)});
  const auto rem =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kModulo,
                          ColumnValueExp("k"));
  for (auto op : {BinaryOperation::kIsDistinctFrom,
                  BinaryOperation::kIsNotDistinctFrom}) {
    const auto expression = BinaryExpressionExp(rem, op, rem);
    for (bool bound : {false, true}) {
      ExpressionRewriter rewriter(ExpressionRuleSet::DefaultValueContext());
      if (bound) rewriter.set_schema(&schema);

      const auto rewritten = rewriter.Rewrite(expression);
      const auto expected = expression->TryEvaluate(row, schema);
      const auto actual = rewritten->TryEvaluate(row, schema);

      ASSERT_FALSE(expected.HasValue());
      EXPECT_EQ(actual.GetStatus().GetCode(), expected.GetStatus().GetCode())
          << rewritten->ToString();
    }
  }
}

TEST(ExpressionRewriteTest, LogicalRewritePreservesInvalidNestedOperand) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const auto nil = ConstantValueExp(Value());
  const auto bad = ConstantValueExp(Value(0.0));
  const auto invalid = BinaryExpressionExp(nil, BinaryOperation::kOr, bad);
  const auto lhs = BinaryExpressionExp(nil, BinaryOperation::kAnd, invalid);
  const auto condition = BinaryExpressionExp(lhs, BinaryOperation::kOr,
                                             ConstantValueExp(Value(true)));

  for (const auto& expr : {invalid, lhs, condition}) {
    const auto rewritten = rewriter.Rewrite(expr);

    ASSERT_FALSE(expr->TryEvaluate(Row{}, Schema{}).HasValue());
    EXPECT_FALSE(rewritten->TryEvaluate(Row{}, Schema{}).HasValue())
        << expr->ToString() << " became " << rewritten->ToString();
  }
}

TEST(ExpressionRewriteTest, BooleanIdentityRefusesNonBoolean) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  auto rewrite = [&](const Expression& e) { return rewriter.Rewrite(e); };

  const Expression foo = ConstantValueExp(Value("foo"));
  const Expression s = FunctionCallExp("lower", {ColumnValueExp("name")});
  const Expression x = ColumnValueExp("x");
  const Expression t = ConstantValueExp(Value(true));
  const Expression f = ConstantValueExp(Value(false));

  // "foo" is not a boolean constant, so "foo" AND x must not be simplified to
  // x.
  Expression and_foo_x = BinaryExpressionExp(foo, BinaryOperation::kAnd, x);
  EXPECT_EQ(rewrite(and_foo_x)->Type(), TypeTag::kBinaryExp);

  // true AND lower(name) must not simplify to lower(name) (preserving boolean
  // return type).
  Expression and_t_s = BinaryExpressionExp(t, BinaryOperation::kAnd, s);
  EXPECT_EQ(rewrite(and_t_s)->Type(), TypeTag::kBinaryExp);

  // false OR lower(name) must not simplify to lower(name).
  Expression or_f_s = BinaryExpressionExp(f, BinaryOperation::kOr, s);
  EXPECT_EQ(rewrite(or_f_s)->Type(), TypeTag::kBinaryExp);

  // NOT NOT lower(name) must not simplify to lower(name).
  Expression double_not_s = UnaryExpressionExp(
      UnaryExpressionExp(s, UnaryOperation::kNot), UnaryOperation::kNot);
  EXPECT_EQ(rewrite(double_not_s)->Type(), TypeTag::kUnaryExp);

  // lower(name) XOR false must not simplify to lower(name).
  Expression xor_s_f = BinaryExpressionExp(s, BinaryOperation::kXor, f);
  EXPECT_EQ(rewrite(xor_s_f)->Type(), TypeTag::kBinaryExp);

  // sqrt(x) is double-typed; boolean identity must not change return type from
  // boolean to double.
  const Expression sqrt_x = FunctionCallExp("sqrt", {ColumnValueExp("x")});
  Expression and_t_sqrt = BinaryExpressionExp(t, BinaryOperation::kAnd, sqrt_x);
  EXPECT_EQ(rewrite(and_t_sqrt)->Type(), TypeTag::kBinaryExp);

  Expression or_f_sqrt = BinaryExpressionExp(f, BinaryOperation::kOr, sqrt_x);
  EXPECT_EQ(rewrite(or_f_sqrt)->Type(), TypeTag::kBinaryExp);

  Expression double_not_sqrt = UnaryExpressionExp(
      UnaryExpressionExp(sqrt_x, UnaryOperation::kNot), UnaryOperation::kNot);
  EXPECT_EQ(rewrite(double_not_sqrt)->Type(), TypeTag::kUnaryExp);

  Expression xor_sqrt_f = BinaryExpressionExp(sqrt_x, BinaryOperation::kXor, f);
  EXPECT_EQ(rewrite(xor_sqrt_f)->Type(), TypeTag::kBinaryExp);

  // Arithmetic (x + 1) is non-boolean; boolean rules must not return arithmetic
  // expressions directly.
  const Expression arith =
      BinaryExpressionExp(x, BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  Expression and_t_arith = BinaryExpressionExp(t, BinaryOperation::kAnd, arith);
  EXPECT_EQ(rewrite(and_t_arith)->Type(), TypeTag::kBinaryExp);

  Expression or_f_arith = BinaryExpressionExp(f, BinaryOperation::kOr, arith);
  EXPECT_EQ(rewrite(or_f_arith)->Type(), TypeTag::kBinaryExp);

  Expression double_not_arith = UnaryExpressionExp(
      UnaryExpressionExp(arith, UnaryOperation::kNot), UnaryOperation::kNot);
  EXPECT_EQ(rewrite(double_not_arith)->Type(), TypeTag::kUnaryExp);

  Expression xor_arith_f = BinaryExpressionExp(arith, BinaryOperation::kXor, f);
  EXPECT_EQ(rewrite(xor_arith_f)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, DoubleNegationAndDeMorgan) {
  const Schema schema("t", {BooleanColumn("x"), BooleanColumn("y")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression double_not = UnaryExpressionExp(
      UnaryExpressionExp(x, UnaryOperation::kNot), UnaryOperation::kNot);
  EXPECT_EQ(rewriter.Rewrite(double_not, RewriteContext::kPredicate)->Type(),
            TypeTag::kColumnValue);

  Expression not_and = UnaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kAnd, y), UnaryOperation::kNot);
  Expression rewritten = rewriter.Rewrite(not_and, RewriteContext::kPredicate);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kOr);
  EXPECT_EQ(rewritten->AsBinaryExpression().Left()->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Right()->Type(),
            TypeTag::kUnaryExp);
}

TEST(ExpressionRewriteTest, SimplifyCaseVariants) {
  // All-false conditions leave the else clause.
  Expression case_all_false = CaseExpressionExp(
      {{ConstantValueExp(Value(0)), ConstantValueExp(Value(1))}},
      ConstantValueExp(Value(9)));
  Expression simplified2 =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(case_all_false);
  ASSERT_EQ(simplified2->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(simplified2->AsConstantValue().GetValue(), Value(9));

  // Non-constant conditions are preserved.
  Expression case_keep =
      CaseExpressionExp({{ColumnValueExp("v"), ConstantValueExp(Value(1))}},
                        ConstantValueExp(Value(9)));
  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(case_keep);
  EXPECT_EQ(rewritten->Type(), TypeTag::kCaseExp);
}

TEST(ExpressionRewriteTest, ExpressionChildrenAndWithChildren) {
  Expression binary = BinaryExpressionExp(
      ConstantValueExp(Value(1)), BinaryOperation::kAdd, ColumnValueExp("x"));
  std::vector<Expression> bin_children = ExpressionChildren(binary);
  ASSERT_EQ(bin_children.size(), 2);
  EXPECT_EQ(WithExpressionChildren(binary, bin_children)->Type(),
            TypeTag::kBinaryExp);

  Expression unary =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kNot);
  std::vector<Expression> unary_children = ExpressionChildren(unary);
  ASSERT_EQ(unary_children.size(), 1);
  EXPECT_EQ(WithExpressionChildren(unary, unary_children)->Type(),
            TypeTag::kUnaryExp);

  Expression aggregate =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("x"));
  std::vector<Expression> agg_children = ExpressionChildren(aggregate);
  ASSERT_EQ(agg_children.size(), 1);
  EXPECT_EQ(WithExpressionChildren(aggregate, agg_children)->Type(),
            TypeTag::kAggregateExp);

  Expression case_exp =
      CaseExpressionExp({{ColumnValueExp("a"), ColumnValueExp("b")},
                         {ColumnValueExp("c"), ColumnValueExp("d")}},
                        ColumnValueExp("e"));
  std::vector<Expression> case_children = ExpressionChildren(case_exp);
  ASSERT_EQ(case_children.size(), 5);
  EXPECT_EQ(WithExpressionChildren(case_exp, case_children)->Type(),
            TypeTag::kCaseExp);

  Expression in =
      InExpressionExp(ColumnValueExp("x"),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  std::vector<Expression> in_children = ExpressionChildren(in);
  ASSERT_EQ(in_children.size(), 3);
  EXPECT_EQ(WithExpressionChildren(in, in_children)->Type(), TypeTag::kInExp);

  Expression func =
      FunctionCallExp("coalesce", {ColumnValueExp("x"), ColumnValueExp("y")});
  std::vector<Expression> func_children = ExpressionChildren(func);
  ASSERT_EQ(func_children.size(), 2);
  EXPECT_EQ(WithExpressionChildren(func, func_children)->Type(),
            TypeTag::kFunctionCallExp);

  Expression query = QueryExpressionExp(std::shared_ptr<SelectStatement>(),
                                        ColumnValueExp("x"));
  std::vector<Expression> query_children = ExpressionChildren(query);
  ASSERT_EQ(query_children.size(), 1);
  EXPECT_EQ(WithExpressionChildren(query, query_children)->Type(),
            TypeTag::kQueryExp);

  EXPECT_TRUE(ExpressionChildren(ConstantValueExp(Value(1))).empty());
  EXPECT_TRUE(ExpressionChildren(ColumnValueExp("x")).empty());
  EXPECT_TRUE(ExpressionChildren(nullptr).empty());

  // Arity violations are broken rewriter plumbing: the no-exception
  // contract turns them into CHECK aborts.
  EXPECT_DEATH(std::ignore = WithExpressionChildren(
                   ConstantValueExp(Value(1)), {ConstantValueExp(Value(2))}),
               "leaf has children");
  EXPECT_DEATH(
      std::ignore = WithExpressionChildren(binary, {ColumnValueExp("x")}),
      "binary arity");
  EXPECT_DEATH(std::ignore = WithExpressionChildren(in, {}), "in arity");
  EXPECT_DEATH(std::ignore = WithExpressionChildren(
                   query, {ColumnValueExp("x"), ColumnValueExp("y")}),
               "query arity");
}

TEST(ExpressionRewriteTest, SplitCombineEdgeCases) {
  Expression single =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  EXPECT_EQ(SplitConjuncts(single).size(), 1);
  EXPECT_TRUE(SplitConjuncts(nullptr).empty());
  Expression deep = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAnd,
                              ColumnValueExp("a")),
          BinaryOperation::kAnd, ColumnValueExp("b")),
      BinaryOperation::kAnd, ColumnValueExp("c"));
  EXPECT_EQ(SplitConjuncts(deep).size(), 4);
  Expression combined_empty = CombineConjuncts({});
  ASSERT_EQ(combined_empty->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(combined_empty->AsConstantValue().GetValue().Truthy());
  EXPECT_EQ(CombineConjuncts({ColumnValueExp("a")})->Type(),
            TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, ReferencesOnly) {
  EXPECT_TRUE(ReferencesOnly(nullptr, {}));
  Expression unqualified =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  EXPECT_FALSE(ReferencesOnly(unqualified, {}));
  ColumnName qualified("s", "x");
  Expression qualified_expr =
      BinaryExpressionExp(ColumnValueExp(qualified), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  EXPECT_TRUE(ReferencesOnly(qualified_expr, {"s"}));
  EXPECT_FALSE(ReferencesOnly(qualified_expr, {"other"}));
}

TEST(ExpressionRewriteTest, NonConvergingRewriteReturnsLastStableForm) {
  // D6 (docs/design.md): the pass cap is a safety net, not a rejection
  // mechanism.  A pathological rule set must not turn "no fixed point" into
  // a runtime failure: Rewrite returns the last stable form instead.
  using namespace expression_dsl;
  ExpressionRuleSet rules;
  // Toggle the constant between 0 and 1 forever: the expression never
  // stabilizes, so the 32-pass budget is exhausted and Rewrite returns the
  // final form without throwing.
  rules.Add(ExpressionRule(
      "toggle", Is(TypeTag::kConstantValue),
      [](const Expression& expression, const ExpressionBindings&) {
        if (expression->AsConstantValue().GetValue().Truthy()) {
          return ConstantValueExp(Value(0));
        }
        return ConstantValueExp(Value(1));
      }));
  Expression result;
  EXPECT_NO_THROW(
      result = ExpressionRewriter(rules).Rewrite(ConstantValueExp(Value(1))));
  ASSERT_TRUE(result);
  EXPECT_EQ(result->Type(), TypeTag::kConstantValue);
}

TEST(ExpressionRewriteTest, DeeplyNestedExpressionThrowsInsteadOfCrashing) {
  // Attacker-controlled SQL such as ((((((...1...)))))) must surface as an
  // exception instead of overflowing the stack and killing the process.
  Expression expression = ColumnValueExp("v");
  for (int i = 0; i < 1024; ++i) {
    expression = UnaryExpressionExp(expression, UnaryOperation::kMinus);
  }
  EXPECT_THROW((void)ExpressionRewriter(ExpressionRuleSet::Default())
                   .Rewrite(expression),
               std::runtime_error);
}

TEST(ExpressionRewriteTest, NestedExpressionWithinDepthLimitStillRewrites) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  Expression expression = ColumnValueExp("v");
  for (int i = 0; i < 400; ++i) {
    expression = BinaryExpressionExp(expression, BinaryOperation::kMultiply,
                                     ConstantValueExp(Value(1)));
  }
  Expression rewritten = rewriter.Rewrite(expression);
  // The nested identities collapse back to the bare column.
  EXPECT_EQ(rewritten->Type(), TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, RewriteAppliesSingleRule) {
  using namespace expression_dsl;
  ExpressionRuleSet rules;
  rules.Add(ExpressionRule("fold_one",
                           AnyBinary(Is(TypeTag::kConstantValue, "left"),
                                     Is(TypeTag::kConstantValue, "right")),
                           [](const Expression&, const ExpressionBindings&) {
                             return ConstantValueExp(Value(42));
                           }));
  Expression expr =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2)));
  Expression once = ExpressionRewriter(rules).Rewrite(expr);
  ASSERT_EQ(once->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(once->AsConstantValue().GetValue(), Value(42));
}

TEST(ExpressionRewriteTest, NotPushdownRewritesComparisons) {
  const Schema schema("t", {BooleanColumn("x"), BooleanColumn("y")});
  auto rewrite = [&schema](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&schema);
    return rewriter.Rewrite(expression, RewriteContext::kPredicate);
  };
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");

  Expression not_less =
      UnaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kLessThan, y),
                         UnaryOperation::kNot);
  Expression rewritten = rewrite(not_less);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);

  Expression not_equals =
      UnaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kEquals, y),
                         UnaryOperation::kNot);
  rewritten = rewrite(not_equals);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kNotEquals);

  // NOT over AND stays under De Morgan control, not comparison negation.
  Expression not_and = UnaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kAnd, y), UnaryOperation::kNot);
  rewritten = rewrite(not_and);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kOr);
}

TEST(ExpressionRewriteTest,
     NotPushdownPreservesOrderedComparisonWithoutSchema) {
  Expression expression = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ColumnValueExp("y")),
      UnaryOperation::kNot);
  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kNot);
}

TEST(ExpressionRewriteTest, NotPushdownRefusesTypedDoubleComparison) {
  const Schema schema(
      "t", {Column("x", ValueType::kDouble), Column("y", ValueType::kInt64)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  Expression expression = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ColumnValueExp("y")),
      UnaryOperation::kNot);
  Expression rewritten = rewriter.Rewrite(expression);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kNot);

  Expression mixed = BinaryExpressionExp(
      UnaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{5}))),
          UnaryOperation::kNot),
      BinaryOperation::kAnd,
      UnaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{5}))),
          UnaryOperation::kNot));
  Expression mixed_rw = rewriter.Rewrite(mixed, RewriteContext::kPredicate);
  ASSERT_EQ(mixed_rw->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(mixed_rw->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  const Expression& lhs = mixed_rw->AsBinaryExpression().Left();
  const Expression& rhs = mixed_rw->AsBinaryExpression().Right();
  ASSERT_EQ(lhs->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(lhs->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);
  ASSERT_EQ(rhs->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rhs->AsUnaryExpression().Op(), UnaryOperation::kNot);

  Row nan_row(
      {Value(std::numeric_limits<double>::quiet_NaN()), Value(int64_t{10})});
  EXPECT_EQ(mixed_rw->TryEvaluate(nan_row, schema).Value(),
            mixed->TryEvaluate(nan_row, schema).Value());

  Expression not_dbl_eq = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5.0))),
      UnaryOperation::kNot);
  Expression not_dbl_eq_rw =
      rewriter.Rewrite(not_dbl_eq, RewriteContext::kPredicate);
  ASSERT_EQ(not_dbl_eq_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_dbl_eq_rw->AsBinaryExpression().Op(),
            BinaryOperation::kNotEquals);
  EXPECT_EQ(not_dbl_eq_rw->TryEvaluate(nan_row, schema).Value(),
            not_dbl_eq->TryEvaluate(nan_row, schema).Value());
}

TEST(ExpressionRewriteTest, NotPushdownRewritesLikeAndNullChecks) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  Expression name = ColumnValueExp("name");

  Expression not_like =
      UnaryExpressionExp(BinaryExpressionExp(name, BinaryOperation::kLike,
                                             ConstantValueExp(Value("a%"))),
                         UnaryOperation::kNot);
  Expression rewritten = rewrite(not_like);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kNotLike);

  Expression not_not_like =
      UnaryExpressionExp(BinaryExpressionExp(name, BinaryOperation::kNotLike,
                                             ConstantValueExp(Value("a%"))),
                         UnaryOperation::kNot);
  rewritten = rewrite(not_not_like);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kLike);

  Expression not_is_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNull),
      UnaryOperation::kNot);
  rewritten = rewrite(not_is_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  Expression not_is_not_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNotNull),
      UnaryOperation::kNot);
  rewritten = rewrite(not_is_not_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kIsNull);
}

TEST(ExpressionRewriteTest, XorBooleanIdentity) {
  const Schema schema("t", {BooleanColumn("x"), BooleanColumn("y")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  auto rewrite = [&](const Expression& expression) {
    return rewriter.Rewrite(expression, RewriteContext::kPredicate);
  };
  Expression x = ColumnValueExp("x");

  Expression xor_true =
      BinaryExpressionExp(x, BinaryOperation::kXor, ConstantValueExp(Value(1)));
  Expression rewritten = rewrite(xor_true);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kNot);

  Expression false_xor =
      BinaryExpressionExp(ConstantValueExp(Value(0)), BinaryOperation::kXor, x);
  rewritten = rewrite(false_xor);
  EXPECT_EQ(rewritten->Type(), TypeTag::kColumnValue);

  Expression xor_columns =
      BinaryExpressionExp(x, BinaryOperation::kXor, ColumnValueExp("y"));
  EXPECT_EQ(rewrite(xor_columns)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, XorBooleanIdentityRefusesNonBooleanSurvivor) {
  // `(x + y) XOR FALSE` must not collapse to `x + y`: the survivor is
  // statically non-boolean, so the raw value (e.g. 7) would replace the
  // truthy result (1).  Constant operands never reach the guard — a
  // constant-only XOR is folded first — so use a non-constant arithmetic
  // expression (StaticallyNonBoolean via its operator) on both sides.
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default())
        .Rewrite(expression, RewriteContext::kPredicate);
  };
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression sum = BinaryExpressionExp(x, BinaryOperation::kAdd, y);

  Expression non_bool_xor_false = BinaryExpressionExp(
      sum, BinaryOperation::kXor, ConstantValueExp(Value(false)));
  Expression rewritten = rewrite(non_bool_xor_false);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kXor);

  Expression false_xor_non_bool =
      BinaryExpressionExp(ConstantValueExp(Value(false)), BinaryOperation::kXor,
                          BinaryExpressionExp(x, BinaryOperation::kAdd, y));
  rewritten = rewrite(false_xor_non_bool);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kXor);
}

TEST(ExpressionRewriteTest, IdempotenceAndAbsorption) {
  Column cx("x", ValueType::kInt64);
  cx.SetBool(true);
  Column cy("y", ValueType::kInt64);
  cy.SetBool(true);
  Column cz("z", ValueType::kInt64);
  cz.SetBool(true);
  const Schema bool_schema("t", {cx, cy, cz});
  auto rewrite = [&](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&bool_schema);
    return rewriter.Rewrite(expression, RewriteContext::kPredicate);
  };
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");

  Expression and_idempotent =
      BinaryExpressionExp(x, BinaryOperation::kAnd, ColumnValueExp("x"));
  EXPECT_EQ(rewrite(and_idempotent)->Type(), TypeTag::kColumnValue);

  Expression or_idempotent =
      BinaryExpressionExp(y, BinaryOperation::kOr, ColumnValueExp("y"));
  EXPECT_EQ(rewrite(or_idempotent)->Type(), TypeTag::kColumnValue);

  Expression absorption =
      BinaryExpressionExp(x, BinaryOperation::kAnd,
                          BinaryExpressionExp(x, BinaryOperation::kOr, y));
  EXPECT_EQ(rewrite(absorption)->Type(), TypeTag::kColumnValue);

  Expression absorption_reversed =
      BinaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kOr, y),
                          BinaryOperation::kAnd, x);
  EXPECT_EQ(rewrite(absorption_reversed)->Type(), TypeTag::kColumnValue);

  Expression absorption_or =
      BinaryExpressionExp(x, BinaryOperation::kOr,
                          BinaryExpressionExp(x, BinaryOperation::kAnd, y));
  EXPECT_EQ(rewrite(absorption_or)->Type(), TypeTag::kColumnValue);

  // Non-absorption shapes survive unchanged.
  Expression kept = BinaryExpressionExp(
      x, BinaryOperation::kAnd,
      BinaryExpressionExp(y, BinaryOperation::kOr, ColumnValueExp("z")));
  EXPECT_EQ(rewrite(kept)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest,
     IdempotenceAndAbsorptionRefuseNonBooleanAndVolatile) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  const Expression s = FunctionCallExp("lower", {ColumnValueExp("name")});
  const Expression sqrt_x = FunctionCallExp("sqrt", {ColumnValueExp("x")});
  const Expression arith = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const Expression rand_fn = FunctionCallExp("rand", {});
  const Expression y = ColumnValueExp("y");

  // and_idempotent: must not rewrite non-boolean or volatile operands to child
  EXPECT_EQ(rewrite(BinaryExpressionExp(s, BinaryOperation::kAnd, s))->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(sqrt_x, BinaryOperation::kAnd, sqrt_x))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewrite(BinaryExpressionExp(arith, BinaryOperation::kAnd, arith))->Type(),
      TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewrite(BinaryExpressionExp(rand_fn, BinaryOperation::kAnd, rand_fn))
          ->Type(),
      TypeTag::kBinaryExp);

  // or_idempotent: must not rewrite non-boolean or volatile operands to child
  EXPECT_EQ(rewrite(BinaryExpressionExp(s, BinaryOperation::kOr, s))->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(sqrt_x, BinaryOperation::kOr, sqrt_x))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewrite(BinaryExpressionExp(arith, BinaryOperation::kOr, arith))->Type(),
      TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(rand_fn, BinaryOperation::kOr, rand_fn))
                ->Type(),
            TypeTag::kBinaryExp);

  // absorption_and / absorption_or: must not drop volatile or non-boolean
  // operands
  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        s, BinaryOperation::kAnd,
                        BinaryExpressionExp(s, BinaryOperation::kOr, y)))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        sqrt_x, BinaryOperation::kAnd,
                        BinaryExpressionExp(sqrt_x, BinaryOperation::kOr, y)))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        rand_fn, BinaryOperation::kAnd,
                        BinaryExpressionExp(rand_fn, BinaryOperation::kOr, y)))
                ->Type(),
            TypeTag::kBinaryExp);

  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        s, BinaryOperation::kOr,
                        BinaryExpressionExp(s, BinaryOperation::kAnd, y)))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        sqrt_x, BinaryOperation::kOr,
                        BinaryExpressionExp(sqrt_x, BinaryOperation::kAnd, y)))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rewrite(BinaryExpressionExp(
                        rand_fn, BinaryOperation::kOr,
                        BinaryExpressionExp(rand_fn, BinaryOperation::kAnd, y)))
                ->Type(),
            TypeTag::kBinaryExp);

  // FactorCommonAnd / boolean_filter_pullup: must not collapse OR into a single
  // non-boolean expression
  Expression factor_s =
      BinaryExpressionExp(BinaryExpressionExp(s, BinaryOperation::kAnd, y),
                          BinaryOperation::kOr, s);
  EXPECT_EQ(rewrite(factor_s)->Type(), TypeTag::kBinaryExp);

  Expression factor_sqrt =
      BinaryExpressionExp(BinaryExpressionExp(sqrt_x, BinaryOperation::kAnd, y),
                          BinaryOperation::kOr, sqrt_x);
  EXPECT_EQ(rewrite(factor_sqrt)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, FloatingIdentitiesKeepResultTypeAndSignedZero) {
  const Schema schema(
      "", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const Row row({Value(0), Value(-0.0)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  for (const auto operation :
       {BinaryOperation::kAdd, BinaryOperation::kSubtract,
        BinaryOperation::kMultiply}) {
    const auto literal = operation == BinaryOperation::kMultiply ? 1.0 : 0.0;
    const Expression simplified = rewriter.Rewrite(BinaryExpressionExp(
        ColumnValueExp("i"), operation, ConstantValueExp(Value(literal))));
    EXPECT_EQ(simplified->Type(), TypeTag::kCastExp);
    EXPECT_EQ(simplified->Evaluate(row, schema).type, ValueType::kDouble);
  }

  const auto with_double = [&](BinaryOperation operation, double literal) {
    return rewriter.Rewrite(BinaryExpressionExp(
        ColumnValueExp("d"), operation, ConstantValueExp(Value(literal))));
  };
  const Expression add = with_double(BinaryOperation::kAdd, 0.0);
  EXPECT_EQ(add->Type(), TypeTag::kBinaryExp);
  EXPECT_FALSE(std::signbit(add->Evaluate(row, schema).AsDouble()));
  const Expression multiply = with_double(BinaryOperation::kMultiply, 1.0);
  EXPECT_EQ(multiply->Type(), TypeTag::kColumnValue);
  EXPECT_TRUE(std::signbit(multiply->Evaluate(row, schema).AsDouble()));
}

TEST(ExpressionRewriteTest, ArithmeticIdentitiesAndDoubleNegation) {
  const Schema int_schema("t", {Column("x", ValueType::kInt64)});
  auto rewrite = [&](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&int_schema);
    return rewriter.Rewrite(expression);
  };
  Expression x = ColumnValueExp("x");

  EXPECT_EQ(rewrite(BinaryExpressionExp(x, BinaryOperation::kAdd,
                                        ConstantValueExp(Value(0))))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewrite(BinaryExpressionExp(ConstantValueExp(Value(0)),
                                        BinaryOperation::kAdd, x))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewrite(BinaryExpressionExp(x, BinaryOperation::kSubtract,
                                        ConstantValueExp(Value(0))))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewrite(BinaryExpressionExp(x, BinaryOperation::kMultiply,
                                        ConstantValueExp(Value(1))))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewrite(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                        BinaryOperation::kMultiply, x))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rewrite(BinaryExpressionExp(x, BinaryOperation::kDivide,
                                        ConstantValueExp(Value(1))))
                ->Type(),
            TypeTag::kBinaryExp);

  // A dynamic INT64 child may hold INT64_MIN, where `-(-x)` throws while the
  // folded `x` would not: the double negation must remain unfolded.
  Expression double_minus = UnaryExpressionExp(
      UnaryExpressionExp(x, UnaryOperation::kMinus), UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus)->Type(), TypeTag::kUnaryExp);

  // Double negation on exact doubles folds away.
  Expression double_minus_d = UnaryExpressionExp(
      UnaryExpressionExp(ConstantValueExp(Value(2.5)), UnaryOperation::kMinus),
      UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_d)->Type(), TypeTag::kConstantValue);

  // Non-identity operands stay untouched.
  Expression kept =
      BinaryExpressionExp(x, BinaryOperation::kAdd, ConstantValueExp(Value(2)));
  EXPECT_EQ(rewrite(kept)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, ArithmeticIdentitiesRefuseNonNumeric) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  auto rewrite = [&](const Expression& expression) {
    return rewriter.Rewrite(expression);
  };

  const Expression s = ConstantValueExp(Value("foo"));
  const Expression d = ConstantValueExp(Value::Date("2023-01-01"));
  const Expression zero = ConstantValueExp(Value(0));
  const Expression one = ConstantValueExp(Value(1));

  // -(-"foo") must NOT simplify to "foo" (unary minus on string throws).
  Expression double_minus_s = UnaryExpressionExp(
      UnaryExpressionExp(s, UnaryOperation::kMinus), UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_s)->Type(), TypeTag::kUnaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(double_minus_s)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // -(-date) must NOT simplify to date.
  Expression double_minus_d = UnaryExpressionExp(
      UnaryExpressionExp(d, UnaryOperation::kMinus), UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_d)->Type(), TypeTag::kUnaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(double_minus_d)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // -(-5_u64) must NOT simplify to 5_u64 (unary minus on uint64 > 0 throws
  // overflow).
  const Expression u5 =
      ConstantValueExp(Value(static_cast<uint64_t>(5)).WithUnsigned());
  Expression double_minus_u5 = UnaryExpressionExp(
      UnaryExpressionExp(u5, UnaryOperation::kMinus), UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_u5)->Type(), TypeTag::kUnaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(double_minus_u5)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // -(-0_u64) CAN simplify to 0_u64.
  const Expression u0 =
      ConstantValueExp(Value(static_cast<uint64_t>(0)).WithUnsigned());
  Expression double_minus_u0 = UnaryExpressionExp(
      UnaryExpressionExp(u0, UnaryOperation::kMinus), UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_u0)->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewrite(double_minus_u0)->Evaluate(Row(), Schema()),
            Value(static_cast<uint64_t>(0)).WithUnsigned());

  // -(-INT64_MIN) must NOT simplify to INT64_MIN.
  const Expression min_int =
      ConstantValueExp(Value(std::numeric_limits<int64_t>::min()));
  Expression double_minus_min =
      UnaryExpressionExp(UnaryExpressionExp(min_int, UnaryOperation::kMinus),
                         UnaryOperation::kMinus);
  EXPECT_EQ(rewrite(double_minus_min)->Type(), TypeTag::kUnaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(double_minus_min)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // "foo" + 0, 0 + "foo", "foo" - 0 must NOT simplify to "foo" (type mismatch).
  Expression add_zero_s1 = BinaryExpressionExp(s, BinaryOperation::kAdd, zero);
  EXPECT_EQ(rewrite(add_zero_s1)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(add_zero_s1)->Evaluate(Row(), Schema())),
      std::runtime_error);

  Expression add_zero_s2 = BinaryExpressionExp(zero, BinaryOperation::kAdd, s);
  EXPECT_EQ(rewrite(add_zero_s2)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(add_zero_s2)->Evaluate(Row(), Schema())),
      std::runtime_error);

  Expression sub_zero_s =
      BinaryExpressionExp(s, BinaryOperation::kSubtract, zero);
  EXPECT_EQ(rewrite(sub_zero_s)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(sub_zero_s)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // "foo" * 1, 1 * "foo" must NOT simplify to "foo" (type mismatch).
  Expression mul_one_s1 =
      BinaryExpressionExp(s, BinaryOperation::kMultiply, one);
  EXPECT_EQ(rewrite(mul_one_s1)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(mul_one_s1)->Evaluate(Row(), Schema())),
      std::runtime_error);

  Expression mul_one_s2 =
      BinaryExpressionExp(one, BinaryOperation::kMultiply, s);
  EXPECT_EQ(rewrite(mul_one_s2)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(
      static_cast<void>(rewrite(mul_one_s2)->Evaluate(Row(), Schema())),
      std::runtime_error);

  // "foo" / 1 must NOT simplify to "foo" (type mismatch).
  Expression div_one_s = BinaryExpressionExp(s, BinaryOperation::kDivide, one);
  EXPECT_EQ(rewrite(div_one_s)->Type(), TypeTag::kBinaryExp);
  EXPECT_THROW(static_cast<void>(rewrite(div_one_s)->Evaluate(Row(), Schema())),
               std::runtime_error);

  // "foo" + (-5) must NOT canonicalize to "foo" - 5.
  Expression add_neg_s = BinaryExpressionExp(s, BinaryOperation::kAdd,
                                             ConstantValueExp(Value(-5)));
  EXPECT_EQ(rewrite(add_neg_s)->AsBinaryExpression().Op(),
            BinaryOperation::kAdd);
}

TEST(ExpressionRewriteTest, CanonicalizesSimpleArithmeticShapes) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Expression integer =
      FunctionCallExp("extract_year", {ColumnValueExp("event_date")});

  Expression add_negative = rewriter.Rewrite(BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(-7))));
  ASSERT_EQ(add_negative->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(add_negative->AsBinaryExpression().Op(),
            BinaryOperation::kSubtract);
  EXPECT_EQ(
      add_negative->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(7));

  Expression subtract_negative = rewriter.Rewrite(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kSubtract,
                          ConstantValueExp(Value(-9))));
  ASSERT_EQ(subtract_negative->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(subtract_negative->AsBinaryExpression().Op(),
            BinaryOperation::kAdd);
  EXPECT_EQ(subtract_negative->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value(9));

  Expression negative_one = rewriter.Rewrite(BinaryExpressionExp(
      integer, BinaryOperation::kMultiply, ConstantValueExp(Value(-1))));
  ASSERT_EQ(negative_one->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(negative_one->AsUnaryExpression().Op(), UnaryOperation::kMinus);

  // A DYNAMIC INT64 addend must stay: `x + x` wraps into UINT64 at the
  // overflow boundary while `x * 2` raises, so the collapse is unsound
  // (INT64_MIN). Exact doubles still fold.
  Expression repeated = rewriter.Rewrite(
      BinaryExpressionExp(integer, BinaryOperation::kAdd, integer));
  ASSERT_EQ(repeated->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(repeated->AsBinaryExpression().Op(), BinaryOperation::kAdd);

  const Expression dbl = FunctionCallExp("sqrt", {ColumnValueExp("x")});
  Expression repeated_dbl =
      rewriter.Rewrite(BinaryExpressionExp(dbl, BinaryOperation::kAdd, dbl));
  ASSERT_EQ(repeated_dbl->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(repeated_dbl->AsBinaryExpression().Op(),
            BinaryOperation::kMultiply);
  EXPECT_EQ(
      repeated_dbl->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(2));
}

TEST(ExpressionRewriteTest, DoesNotCombineVolatileOrUntypedRepeatedAddends) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression volatile_add =
      BinaryExpressionExp(FunctionCallExp("rand", {}), BinaryOperation::kAdd,
                          FunctionCallExp("rand", {}));
  Expression rewritten = rewriter.Rewrite(volatile_add);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAdd);

  Expression string_add =
      BinaryExpressionExp(ColumnValueExp("unknown"), BinaryOperation::kAdd,
                          ColumnValueExp("unknown"));
  rewritten = rewriter.Rewrite(string_add);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAdd);
}

TEST(ExpressionRewriteTest, ParameterSlotsSurviveDefaultRewrite) {
  const auto first = std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
  const auto second = std::make_shared<ParameterSlot>(1, Value(int64_t{2}));
  const Expression expression = BinaryExpressionExp(
      BinaryExpressionExp(first, BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd,
      BinaryExpressionExp(second, BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{4}))));

  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  std::vector<Expression> slots;
  AppendParameterSlots(rewritten, &slots);

  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(slots.size(), 2U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot*>(slots[0].get())->Index(), 0U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot*>(slots[1].get())->Index(), 1U);
}

TEST(ExpressionRewriteTest, ParameterSlotsSurviveTypedArithmetic) {
  const Schema schema("stock", {Column("s", ValueType::kInt64)});
  const Expression stock = ColumnValueExp(ColumnName("stock", "s"));
  const auto received = std::make_shared<ParameterSlot>(0, Value(int64_t{91}));
  const auto shipped = std::make_shared<ParameterSlot>(1, Value(int64_t{10}));
  const Expression expression = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(stock, BinaryOperation::kAdd, received),
          BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAdd,
      BinaryExpressionExp(
          BinaryExpressionExp(stock, BinaryOperation::kSubtract, shipped),
          BinaryOperation::kSubtract, ConstantValueExp(Value(int64_t{2}))));

  const Expression rewritten = RewriteTypedArithmetic(expression, schema);
  std::vector<Expression> slots;
  AppendParameterSlots(rewritten, &slots);

  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(slots.size(), 2U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot*>(slots[0].get())->Index(), 0U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot*>(slots[1].get())->Index(), 1U);
}

TEST(ExpressionRewriteTest, TypedIntegerMultiplyZeroPreservesNullsAndType) {
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("d", ValueType::kDouble)});
  const Expression integer_multiply =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(0)));

  const Expression rewritten = RewriteTypedArithmetic(integer_multiply, schema);
  EXPECT_EQ(rewritten->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(rewritten->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(rewritten->Evaluate(Row({Value(9), Value(1.5)}), schema), Value(0));
  EXPECT_TRUE(rewritten->Evaluate(Row({Value(), Value(1.5)}), schema).IsNull());
  EXPECT_EQ(rewritten->ToString().find("* 0"), std::string::npos);

  // IEEE NaN and infinity make the corresponding DOUBLE rewrite unsafe.
  const Expression double_multiply =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(0)));
  EXPECT_EQ(RewriteTypedArithmetic(double_multiply, schema)->Type(),
            TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, SchemaFreeSelfComparisonKeepsThreeValuedResult) {
  const Expression comparison = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kLessThan, ColumnValueExp("x"));
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(comparison);

  // x < x is FALSE for a non-NULL x and UNKNOWN for NULL. A scalar rewrite
  // to either one constant would therefore be incorrect outside WHERE.
  EXPECT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kLessThan);
}

TEST(ExpressionRewriteTest, TypedSignAbsorptionAndRepeatedAddend) {
  const Schema schema(
      "input", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
                Column("s", ValueType::kVarChar)});
  auto rewritten = [&schema](const Expression& expression) {
    return RewriteTypedArithmetic(expression, schema);
  };

  // (-1 * i) and (i * -1) fold to unary minus; NULLs propagate unchanged.
  constexpr BinaryOperation op = BinaryOperation::kMultiply;
  const Expression left_constant =
      BinaryExpressionExp(ConstantValueExp(Value(-1)), op,
                          ColumnValueExp(ColumnName("input", "i")));
  const Expression folded = rewritten(left_constant);
  ASSERT_EQ(folded->Type(), TypeTag::kUnaryExp) << folded->ToString();
  EXPECT_EQ(folded->AsUnaryExpression().Op(), UnaryOperation::kMinus);
  EXPECT_EQ(folded->Evaluate(Row({Value(7), Value(2.5), Value("s")}), schema),
            Value(-7));
  EXPECT_TRUE(folded->Evaluate(Row({Value(), Value(2.5), Value("s")}), schema)
                  .IsNull());

  const Expression right_constant =
      BinaryExpressionExp(ColumnValueExp(ColumnName("input", "i")), op,
                          ConstantValueExp(Value(-1)));
  EXPECT_EQ(rewritten(right_constant)->Type(), TypeTag::kUnaryExp);

  // Doubles absorb the sign exactly as well.
  const Expression double_sign = BinaryExpressionExp(
      ColumnValueExp(ColumnName("input", "d")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(-1.0)));
  EXPECT_EQ(rewritten(double_sign)->Type(), TypeTag::kUnaryExp);

  // Non-numeric operands never fold.
  const Expression text = BinaryExpressionExp(
      ColumnValueExp(ColumnName("input", "s")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(-1)));
  EXPECT_EQ(rewritten(text)->Type(), TypeTag::kBinaryExp);

  // Repeated addend doubles the operand for both numeric types.
  const Expression int_add = BinaryExpressionExp(
      ColumnValueExp(ColumnName("input", "i")), BinaryOperation::kAdd,
      ColumnValueExp(ColumnName("input", "i")));
  const Expression doubled = rewritten(int_add);
  ASSERT_EQ(doubled->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(doubled->AsBinaryExpression().Op(), BinaryOperation::kMultiply);
  EXPECT_EQ(doubled->Evaluate(Row({Value(21), Value(2.5), Value("s")}), schema),
            Value(42));

  const Expression double_add = BinaryExpressionExp(
      ColumnValueExp(ColumnName("input", "d")), BinaryOperation::kAdd,
      ColumnValueExp(ColumnName("input", "d")));
  EXPECT_EQ(rewritten(double_add)
                ->Evaluate(Row({Value(1), Value(2.5), Value("s")}), schema),
            Value(5.0));

  // Volatile calls and untyped columns stay untouched.
  const Expression volatile_add =
      BinaryExpressionExp(FunctionCallExp("rand", {}), BinaryOperation::kAdd,
                          FunctionCallExp("rand", {}));
  EXPECT_EQ(rewritten(volatile_add)->Type(), TypeTag::kBinaryExp);
  const Expression unknown = BinaryExpressionExp(
      ColumnValueExp("nope"), BinaryOperation::kAdd, ColumnValueExp("nope"));
  EXPECT_EQ(rewritten(unknown)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, TypedConstantReassociationStaysExact) {
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("d", ValueType::kDouble)});
  const Expression a = ColumnValueExp(ColumnName("input", "i"));
  auto rewritten = [&schema](const Expression& expression) {
    return RewriteTypedArithmetic(expression, schema);
  };
  auto expect_form = [&](const Expression& tree, const BinaryOperation op,
                         const int64_t constant) {
    const Expression folded = rewritten(tree);
    EXPECT_EQ(folded->Type(), TypeTag::kBinaryExp) << folded->ToString();
    if (folded->Type() == TypeTag::kBinaryExp) {
      EXPECT_EQ(folded->AsBinaryExpression().Op(), op);
      EXPECT_EQ(
          folded->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
          Value(constant))
          << folded->ToString();
    }
  };

  expect_form(
      BinaryExpressionExp(BinaryExpressionExp(a, BinaryOperation::kAdd,
                                              ConstantValueExp(Value(5))),
                          BinaryOperation::kAdd, ConstantValueExp(Value(3))),
      BinaryOperation::kAdd, 8);
  expect_form(BinaryExpressionExp(
                  BinaryExpressionExp(a, BinaryOperation::kSubtract,
                                      ConstantValueExp(Value(5))),
                  BinaryOperation::kSubtract, ConstantValueExp(Value(3))),
              BinaryOperation::kSubtract, 8);
  // Opposite-sign steps must NOT be reassociated: the original intermediate
  // can overflow (x = INT64_MAX in `(x + 5) - 8` raises on `x + 5`) while the
  // folded `x - 3` would not, eliding an AST-evaluator error (invariant 3).
  const Expression mixed_add_sub = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kAdd, ConstantValueExp(Value(5))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(8)));
  EXPECT_EQ(rewritten(mixed_add_sub)->ToString(), mixed_add_sub->ToString());
  const Expression mixed_sub_add =
      BinaryExpressionExp(BinaryExpressionExp(a, BinaryOperation::kSubtract,
                                              ConstantValueExp(Value(5))),
                          BinaryOperation::kAdd, ConstantValueExp(Value(3)));
  EXPECT_EQ(rewritten(mixed_sub_add)->ToString(), mixed_sub_add->ToString());

  // A mixed-sign pair anywhere in a longer chain blocks the whole collapse:
  // `((i - 5) + 3) - 2` underflows on its `i - 5` intermediate for
  // x = INT64_MIN + 4, where the collapsed `i - 4` would return INT64_MIN.
  const Expression mixed_chain = BinaryExpressionExp(
      BinaryExpressionExp(BinaryExpressionExp(a, BinaryOperation::kSubtract,
                                              ConstantValueExp(Value(5))),
                          BinaryOperation::kAdd, ConstantValueExp(Value(3))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(2)));
  EXPECT_EQ(rewritten(mixed_chain)->ToString(), mixed_chain->ToString());
  EXPECT_THROW(
      static_cast<void>(mixed_chain->Evaluate(
          Row({Value(std::numeric_limits<int64_t>::min() + 4), Value(0.0)}),
          schema)),
      std::runtime_error);

  // Chains collapse through the rewritten inner form.
  expect_form(BinaryExpressionExp(
                  BinaryExpressionExp(
                      BinaryExpressionExp(a, BinaryOperation::kAdd,
                                          ConstantValueExp(Value(5))),
                      BinaryOperation::kAdd, ConstantValueExp(Value(3))),
                  BinaryOperation::kAdd, ConstantValueExp(Value(2))),
              BinaryOperation::kAdd, 10);

  // Results must be identical on every input, NULLs included.
  const Expression folded = rewritten(BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kSubtract,
                          ConstantValueExp(Value(5))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(3))));
  ASSERT_EQ(folded->Type(), TypeTag::kBinaryExp);
  for (const int64_t probe : {12, 5, 0, -4}) {
    EXPECT_EQ(folded->Evaluate(Row({Value(probe), Value(0.0)}), schema),
              Value(probe - 8));
  }
  EXPECT_TRUE(folded->Evaluate(Row({Value(), Value(0.0)}), schema).IsNull());

  // Multiply reassociation folds non-negative constants only.
  expect_form(BinaryExpressionExp(
                  BinaryExpressionExp(a, BinaryOperation::kMultiply,
                                      ConstantValueExp(Value(2))),
                  BinaryOperation::kMultiply, ConstantValueExp(Value(3))),
              BinaryOperation::kMultiply, 6);

  // Constant combines that would overflow are skipped, not folded.
  const int64_t max_int = std::numeric_limits<int64_t>::max();
  const Expression overflowing = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kAdd,
                          ConstantValueExp(Value(max_int))),
      BinaryOperation::kAdd, ConstantValueExp(Value(max_int)));
  const Expression unchanged = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kAdd,
                          ConstantValueExp(Value(max_int))),
      BinaryOperation::kAdd, ConstantValueExp(Value(max_int)));
  EXPECT_EQ(rewritten(overflowing)->ToString(), unchanged->ToString());

  const int64_t min_int = std::numeric_limits<int64_t>::min();
  const Expression min_overflow = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kSubtract,
                          ConstantValueExp(Value(min_int))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(min_int)));
  EXPECT_EQ(rewritten(min_overflow)->ToString(), min_overflow->ToString());

  // Floating-point trees never reassociate: rounding is not associative.
  const Expression d = ColumnValueExp(ColumnName("input", "d"));
  const Expression double_tree =
      BinaryExpressionExp(BinaryExpressionExp(d, BinaryOperation::kAdd,
                                              ConstantValueExp(Value(0.5))),
                          BinaryOperation::kAdd, ConstantValueExp(Value(2)));
  EXPECT_EQ(rewritten(double_tree)->ToString(), double_tree->ToString());
}

TEST(ExpressionRewriteTest, ReassociateConstantArithmetic) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  // A statically int64 inner expression that no rule can constant-fold.
  const auto int64_inner = [] {
    return FunctionCallExp("extract_year", {ColumnValueExp("event_date")});
  };

  Expression nested_add = BinaryExpressionExp(
      BinaryExpressionExp(int64_inner(), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))),
      BinaryOperation::kAdd, ConstantValueExp(Value(2)));
  Expression rewritten = rewrite(nested_add);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(3));
  Expression nested_subtract = BinaryExpressionExp(
      BinaryExpressionExp(int64_inner(), BinaryOperation::kSubtract,
                          ConstantValueExp(Value(5))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(3)));
  rewritten = rewrite(nested_subtract);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(8));
  EXPECT_EQ(rewritten->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);
}

TEST(ExpressionRewriteTest, ReassociationRestrictedToIntegerExpressions) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };

  // Reassociating floating point arithmetic changes the IEEE rounding order,
  // so statically double-typed inners must be left alone.
  Expression avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("amount"));
  Expression fp_nested =
      BinaryExpressionExp(BinaryExpressionExp(avg, BinaryOperation::kAdd,
                                              ConstantValueExp(Value(1))),
                          BinaryOperation::kAdd, ConstantValueExp(Value(2)));
  Expression rewritten = rewrite(fp_nested);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(2));
  ASSERT_EQ(rewritten->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);

  // The type of a bare column is unknown without a schema; keep the shape.
  Expression column_nested = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))),
      BinaryOperation::kAdd, ConstantValueExp(Value(2)));
  rewritten = rewrite(column_nested);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, DedupeInListAndUniformCaseResult) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };

  Expression duplicated =
      InExpressionExp(ColumnValueExp("x"),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(1)),
                       ConstantValueExp(Value(2))});
  Expression rewritten = rewrite(duplicated);
  ASSERT_EQ(rewritten->Type(), TypeTag::kInExp);
  EXPECT_EQ(rewritten->AsInExpression().list_.size(), 2U);

  Expression unique =
      InExpressionExp(ColumnValueExp("x"),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  EXPECT_EQ(rewrite(unique)->AsInExpression().list_.size(), 2U);

  Expression uniform =
      CaseExpressionExp({{ColumnValueExp("a"), ConstantValueExp(Value(7))},
                         {ColumnValueExp("b"), ConstantValueExp(Value(7))}},
                        ConstantValueExp(Value(7)));
  rewritten = rewrite(uniform);
  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten->AsConstantValue().GetValue(), Value(7));

  Expression mixed =
      CaseExpressionExp({{ColumnValueExp("a"), ConstantValueExp(Value(7))},
                         {ColumnValueExp("b"), ConstantValueExp(Value(8))}},
                        ConstantValueExp(Value(7)));
  EXPECT_EQ(rewrite(mixed)->Type(), TypeTag::kCaseExp);
}

TEST(ExpressionRewriteTest, WildcardFreeLikeBecomesEquality) {
  Schema schema("t", {Column("name", ValueType::kVarChar)});
  auto rewrite = [&schema](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&schema);
    return rewriter.Rewrite(expression);
  };

  Expression like_exact =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kLike,
                          ConstantValueExp(Value("abc")));
  Expression rewritten = rewrite(like_exact);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value("abc"));

  // Without a schema (or when the column carries an INTERVAL tag), LIKE on a
  // column must stay LIKE so it cannot introduce an INTERVAL/STRING mismatch.
  EXPECT_EQ(ExpressionRewriter(ExpressionRuleSet::Default())
                .Rewrite(like_exact)
                ->AsBinaryExpression()
                .Op(),
            BinaryOperation::kLike);

  Expression not_like_exact =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kNotLike,
                          ConstantValueExp(Value("abc")));
  rewritten = rewrite(not_like_exact);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kNotEquals);
  EXPECT_EQ(ExpressionRewriter(ExpressionRuleSet::Default())
                .Rewrite(not_like_exact)
                ->AsBinaryExpression()
                .Op(),
            BinaryOperation::kNotLike);

  // Wildcards keep the LIKE operator.
  Expression like_percent =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kLike,
                          ConstantValueExp(Value("a%")));
  EXPECT_EQ(rewrite(like_percent)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);

  Expression like_underscore =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kLike,
                          ConstantValueExp(Value("a_c")));
  EXPECT_EQ(rewrite(like_underscore)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);
}

// Issue 5038: `x LIKE INTERVAL 'pat'` must keep the LIKE. The LIKE-to-`=`
// fold is only sound for plain VARCHAR operands; with an INTERVAL operand
// the `=` would become an INTERVAL/STRING comparison that raises
// "INTERVAL/STRING type mismatch".
TEST(ExpressionRewriteTest, LikeOfIntervalConstantDoesNotFoldToEquality) {
  Schema schema("t", {Column("col_s", ValueType::kVarChar),
                      Column("iv", ValueType::kInterval)});
  auto rewrite = [&schema](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&schema);
    return rewriter.Rewrite(expression);
  };
  const Value interval_pattern =
      Value::Interval(IntervalValue::Parse("-0-1 -1 0:0:0"));

  Expression like_interval =
      BinaryExpressionExp(ColumnValueExp("col_s"), BinaryOperation::kLike,
                          ConstantValueExp(interval_pattern));
  EXPECT_EQ(rewrite(like_interval)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);

  Expression like_interval_col =
      BinaryExpressionExp(ColumnValueExp("iv"), BinaryOperation::kLike,
                          ConstantValueExp(Value("abc")));
  EXPECT_EQ(rewrite(like_interval_col)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);

  Expression not_like_interval =
      BinaryExpressionExp(ColumnValueExp("col_s"), BinaryOperation::kNotLike,
                          ConstantValueExp(interval_pattern));
  EXPECT_EQ(rewrite(not_like_interval)->AsBinaryExpression().Op(),
            BinaryOperation::kNotLike);

  // Plain varchar patterns still fold -- the rule's whole purpose.
  Expression like_plain =
      BinaryExpressionExp(ColumnValueExp("col_s"), BinaryOperation::kLike,
                          ConstantValueExp(Value("abc")));
  EXPECT_EQ(rewrite(like_plain)->AsBinaryExpression().Op(),
            BinaryOperation::kEquals);
}

TEST(ExpressionRewriteTest, NullCheckCompositionCollapsesToConstant) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };

  Expression is_null_of_is_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNull),
      UnaryOperation::kIsNull);
  Expression rewritten = rewrite(is_null_of_is_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(rewritten->AsConstantValue().GetValue().Truthy());

  Expression is_not_null_of_is_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNull),
      UnaryOperation::kIsNotNull);
  rewritten = rewrite(is_not_null_of_is_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(rewritten->AsConstantValue().GetValue().Truthy());

  Expression is_null_of_is_not_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNotNull),
      UnaryOperation::kIsNull);
  rewritten = rewrite(is_null_of_is_not_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(rewritten->AsConstantValue().GetValue().Truthy());

  // NOT over a null check uses the pushdown rules instead of collapsing.
  Expression not_is_null = UnaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNull),
      UnaryOperation::kNot);
  rewritten = rewrite(not_is_null);
  ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rewritten->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);
}

TEST(ExpressionRewriteTest, MixedReassociationOfConstants) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  // A statically int64 inner expression that no rule can constant-fold.
  const auto int64_inner = [] {
    return FunctionCallExp("extract_year", {ColumnValueExp("event_date")});
  };

  // INT64 add/sub is not associative around overflow, so the reassociation
  // rules fire only when both addends applied to the inner operand share a
  // sign (monotone overflow). Mixed signs like `(x - 5) + 3` are NOT folded:
  // the intermediate `x - 5` underflows near INT64_MIN where `x - 2` does not.
  //
  // (x - 5) - 3 -> x - 8 (both subtracted: same sign).
  Expression subtract_then_subtract = BinaryExpressionExp(
      BinaryExpressionExp(int64_inner(), BinaryOperation::kSubtract,
                          ConstantValueExp(Value(5))),
      BinaryOperation::kSubtract, ConstantValueExp(Value(3)));
  Expression rewritten = rewrite(subtract_then_subtract);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kSubtract);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(8));

  // (x + 5) + 3 -> x + 8 (both added: same sign).
  Expression add_then_add = BinaryExpressionExp(
      BinaryExpressionExp(int64_inner(), BinaryOperation::kAdd,
                          ConstantValueExp(Value(5))),
      BinaryOperation::kAdd, ConstantValueExp(Value(3)));
  rewritten = rewrite(add_then_add);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAdd);
  EXPECT_EQ(
      rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(8));
}

// Oracle-found: Kleene-3VL Boolean algebra (absorption, and the absorption
// branch of the factor/pullup rules) is value-identical but DROPS an operand
// the AST still evaluates (and which may raise). `(NULL AND raising) OR NULL`
// must keep the raise, not collapse to NULL.
TEST(ExpressionRewriteTest, AbsorptionPreservesRaisingOperand) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  Expression raise = CastExpressionExp(
      ConstantValueExp(Value(-std::numeric_limits<double>::infinity())),
      "INT64");  // raises when evaluated
  Expression null_c = ConstantValueExp(Value());
  // (NULL AND raising) OR NULL  -- x = NULL, y = raising.
  Expression t = BinaryExpressionExp(
      BinaryExpressionExp(null_c, BinaryOperation::kAnd, raise),
      BinaryOperation::kOr, null_c);
  Expression rewritten = rewrite(t);
  // Must still contain the raising CAST (not collapsed to a NULL constant).
  EXPECT_NE(rewritten->ToString().find("CAST"), std::string::npos)
      << rewritten->ToString();
}

// Oracle-found: `(x IS NULL) IS NOT NULL -> TRUE` (and the IS NULL twin)
// drops x, so it must not erase a raising x.
TEST(ExpressionRewriteTest, NullCheckOfNullCheckPreservesRaise) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  Expression raise = CastExpressionExp(
      ConstantValueExp(Value(-std::numeric_limits<double>::infinity())),
      "INT64");  // raises when evaluated
  Expression t =
      UnaryExpressionExp(UnaryExpressionExp(raise, UnaryOperation::kIsNotNull),
                         UnaryOperation::kIsNotNull);
  Expression rewritten = rewrite(t);
  EXPECT_NE(rewritten->ToString().find("CAST"), std::string::npos)
      << rewritten->ToString();
}

TEST(ExpressionRewriteTest, ComplementaryAbsorptionDisabled) {
  auto rewrite = [](const Expression& expression) {
    return ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  };
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");

  // x AND (NOT x OR y) must NOT be rewritten to x AND y: the identity fails
  // under SQL three-valued logic (x = NULL, y = FALSE yields UNKNOWN on the
  // left side but FALSE on the right). The rule was therefore removed.
  Expression complement = BinaryExpressionExp(
      x, BinaryOperation::kAnd,
      BinaryExpressionExp(UnaryExpressionExp(x, UnaryOperation::kNot),
                          BinaryOperation::kOr, y));
  Expression rewritten = rewrite(complement);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  const Expression& or_clause = rewritten->AsBinaryExpression().Right();
  ASSERT_EQ(or_clause->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(or_clause->AsBinaryExpression().Op(), BinaryOperation::kOr);

  Expression complement_reversed = BinaryExpressionExp(
      BinaryExpressionExp(UnaryExpressionExp(x, UnaryOperation::kNot),
                          BinaryOperation::kOr, y),
      BinaryOperation::kAnd, x);
  rewritten = rewrite(complement_reversed);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  EXPECT_EQ(rewritten->AsBinaryExpression().Right()->Type(),
            TypeTag::kColumnValue);

  // The negation inside must reference the same operand; otherwise keep.
  Expression unrelated = BinaryExpressionExp(
      x, BinaryOperation::kAnd,
      BinaryExpressionExp(UnaryExpressionExp(y, UnaryOperation::kNot),
                          BinaryOperation::kOr, ColumnValueExp("z")));
  EXPECT_EQ(rewrite(unrelated)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, CollapseNestedIdenticalCast) {
  Expression nested = CastExpressionExp(
      CastExpressionExp(ColumnValueExp("x"), "INT64"), "INT64");
  Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(nested);
  ASSERT_EQ(rewritten->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten->AsCastExpression().Child()->Type(),
            TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, FactorCommonAndFromOr) {
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression z = ColumnValueExp("z");
  Expression expression = BinaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kAnd, y), BinaryOperation::kOr,
      BinaryExpressionExp(x, BinaryOperation::kAnd, z));
  Expression rewritten = ExpressionRewriter(ExpressionRuleSet::Default())
                             .Rewrite(expression, RewriteContext::kPredicate);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAnd);
}

TEST(ExpressionRewriteTest, FactoringPreservesInvalidBooleanOperand) {
  const auto invalid = ConstantValueExp(Value(int64_t{-1}));
  const auto yes = ConstantValueExp(Value(true));
  const auto original = BinaryExpressionExp(
      BinaryExpressionExp(invalid, BinaryOperation::kAnd, yes),
      BinaryOperation::kOr, yes);

  const auto result = ExpressionRewriter(ExpressionRuleSet::Default())
                          .Rewrite(original, RewriteContext::kPredicate);

  EXPECT_FALSE(result->TryEvaluate(Row{}, Schema{}).HasValue());
}

TEST(ExpressionRewriteTest, FactorCommonAndShortCircuitThrow) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression x = ColumnValueExp("x");
  Expression x_eq_1 = BinaryExpressionExp(x, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{1})));
  Expression raise = BinaryExpressionExp(
      CastExpressionExp(ConstantValueExp(Value("NaN")), "INT64"),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));

  // (raise AND x = 1) OR (y = 2 AND x = 1)
  // When evaluated on x = 0, y = 2:
  // Original evaluates left operand: (raise AND x = 1).
  // Left-to-right evaluation evaluates `raise` first -> THROWS!
  Expression y = ColumnValueExp("y");
  Expression y_eq_2 = BinaryExpressionExp(y, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{2})));
  Expression left = BinaryExpressionExp(raise, BinaryOperation::kAnd, x_eq_1);
  Expression right = BinaryExpressionExp(y_eq_2, BinaryOperation::kAnd, x_eq_1);
  Expression expr = BinaryExpressionExp(left, BinaryOperation::kOr, right);

  Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  Row row({Value(int64_t{0}), Value(int64_t{2})});

  EXPECT_THROW(static_cast<void>((void)expr->Evaluate(row, schema)),
               std::runtime_error);

  Expression rewritten = rewriter.Rewrite(expr);
  // Rewritten MUST also throw on row x = 0, y = 2!
  EXPECT_THROW(static_cast<void>((void)rewritten->Evaluate(row, schema)),
               std::runtime_error);

  // Common conjunct with volatile call (rand()) must NOT be factored out.
  Expression rand_call = FunctionCallExp("rand", {});
  Expression rand_gt = BinaryExpressionExp(
      rand_call, BinaryOperation::kGreaterThan, ConstantValueExp(Value(0.5)));
  Expression volatile_or = BinaryExpressionExp(
      BinaryExpressionExp(rand_gt, BinaryOperation::kAnd, y_eq_2),
      BinaryOperation::kOr,
      BinaryExpressionExp(rand_gt, BinaryOperation::kAnd, x_eq_1));
  Expression rewritten_rand = rewriter.Rewrite(volatile_or);
  ASSERT_EQ(rewritten_rand->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_rand->AsBinaryExpression().Op(), BinaryOperation::kOr);
}

TEST(ExpressionRewriteTest, ExpressionChildrenRewritesCast) {
  Expression cast = CastExpressionExp(ColumnValueExp("x"), "INT64");
  std::vector<Expression> children = ExpressionChildren(cast);
  ASSERT_EQ(children.size(), 1);
  EXPECT_EQ(WithExpressionChildren(cast, children)->Type(), TypeTag::kCastExp);
}

TEST(ExpressionRewriteTest, JsonPathConstantFold) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  // JSON_EXTRACT with constant json and path
  Expression extract = FunctionCallExp(
      "json_extract", {ConstantValueExp(Value(R"({"a": 1, "b": "hello"})")),
                       ConstantValueExp(Value("$.a"))});
  Expression rewritten_extract = rewriter.Rewrite(extract);
  ASSERT_EQ(rewritten_extract->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_extract->AsConstantValue().GetValue(), Value("1"));

  // JSON_VALUE extracting scalar string
  Expression val_call = FunctionCallExp(
      "json_value", {ConstantValueExp(Value(R"({"name": "Alice"})")),
                     ConstantValueExp(Value("$.name"))});
  Expression rewritten_val = rewriter.Rewrite(val_call);
  ASSERT_EQ(rewritten_val->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_val->AsConstantValue().GetValue(), Value("Alice"));

  // JSON_QUERY extracting object/array
  Expression query_call = FunctionCallExp(
      "json_query", {ConstantValueExp(Value("{\"items\": [10, 20]}")),
                     ConstantValueExp(Value("$.items"))});
  Expression rewritten_query = rewriter.Rewrite(query_call);
  ASSERT_EQ(rewritten_query->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_query->AsConstantValue().GetValue(), Value("[10,20]"));

  // Default path $ when omitted
  Expression extract_root =
      FunctionCallExp("json_extract", {ConstantValueExp(Value("{\"x\": 42}"))});
  Expression rewritten_root = rewriter.Rewrite(extract_root);
  ASSERT_EQ(rewritten_root->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_root->AsConstantValue().GetValue(), Value("{\"x\":42}"));
}

// The JSON document family folds all-constant calls at rewrite time through
// the same json_doc implementation both evaluators execute.
TEST(ExpressionRewriteTest, JsonFamilyConstantFold) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression type_call =
      FunctionCallExp("json_type", {ConstantValueExp(Value(R"({"a": [1]})")),
                                    ConstantValueExp(Value("$.a"))});
  Expression rewritten_type = rewriter.Rewrite(type_call);
  ASSERT_EQ(rewritten_type->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_type->AsConstantValue().GetValue(), Value("array"));

  Expression keys_call =
      FunctionCallExp("json_keys", {ConstantValueExp(Value(R"({"z": 0})"))});
  Expression rewritten_keys = rewriter.Rewrite(keys_call);
  ASSERT_EQ(rewritten_keys->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_keys->AsConstantValue().GetValue(),
            Value::Array({Value("z")}, "STRING"));

  Expression set_call = FunctionCallExp(
      "json_set", {ConstantValueExp(Value(R"({"a": 1})")),
                   ConstantValueExp(Value("$.b")), ConstantValueExp(Value(2))});
  Expression rewritten_set = rewriter.Rewrite(set_call);
  ASSERT_EQ(rewritten_set->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_set->AsConstantValue().GetValue(),
            Value(R"({"a":1,"b":2})"));

  Expression lax_call =
      FunctionCallExp("lax_int64", {ConstantValueExp(Value("5.9"))});
  Expression rewritten_lax = rewriter.Rewrite(lax_call);
  ASSERT_EQ(rewritten_lax->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_lax->AsConstantValue().GetValue(), Value(int64_t{5}));

  // Column input stays row-wise: the fold must not fire.
  Expression row_call = FunctionCallExp(
      "json_type", {ColumnValueExp("doc"), ConstantValueExp(Value("$"))});
  Expression rewritten_row = rewriter.Rewrite(row_call);
  EXPECT_EQ(rewritten_row->Type(), TypeTag::kFunctionCallExp);

  // Errors are not folded into constants; the call keeps evaluating per row
  // so the error surfaces at execution with the standard message.
  Expression error_call =
      FunctionCallExp("json_set", {ConstantValueExp(Value("[1]")),
                                   ConstantValueExp(Value("$[7]")),
                                   ConstantValueExp(Value(9))});
  Expression rewritten_error = rewriter.Rewrite(error_call);
  EXPECT_EQ(rewritten_error->Type(), TypeTag::kFunctionCallExp);
}

TEST(ExpressionRewriteTest, NumericWideningCast) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");

  // Redundant same-target nesting CAST(CAST(x AS INT64) AS INT64)
  // -> CAST(x AS INT64): the dropped cast can neither throw nor lose bits.
  Expression doubled =
      CastExpressionExp(CastExpressionExp(x, "INT64"), "INT64");
  Expression rewritten_doubled = rewriter.Rewrite(doubled);
  ASSERT_EQ(rewritten_doubled->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten_doubled->AsCastExpression().TargetTypeName(), "INT64");
  EXPECT_EQ(rewritten_doubled->AsCastExpression().Child()->Type(),
            TypeTag::kColumnValue);

  // Cross-domain nesting must NOT collapse: the inner cast is partial or
  // lossy (oracle-found: CAST(CAST(-inf AS INT64) AS FLOAT64) threw in the
  // AST but the folded CAST(-inf AS FLOAT64) silently returned -inf).
  Expression nested_float_to_int =
      CastExpressionExp(CastExpressionExp(x, "INT64"), "FLOAT64");
  Expression rewritten_f2i = rewriter.Rewrite(nested_float_to_int);
  ASSERT_EQ(rewritten_f2i->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten_f2i->AsCastExpression().Child()->Type(),
            TypeTag::kCastExp);

  Expression nested_int =
      CastExpressionExp(CastExpressionExp(x, "INT32"), "INT64");
  Expression rewritten_int = rewriter.Rewrite(nested_int);
  ASSERT_EQ(rewritten_int->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten_int->AsCastExpression().Child()->Type(),
            TypeTag::kCastExp);

  // SAFE_CAST semantics are not mergeable with a plain inner cast.
  Expression safe_nested =
      CastExpressionExp(CastExpressionExp(x, "INT64", true), "INT64", false);
  Expression rewritten_safe = rewriter.Rewrite(safe_nested);
  ASSERT_EQ(rewritten_safe->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten_safe->AsCastExpression().Child()->Type(),
            TypeTag::kCastExp);

  // Narrowing cast CAST(CAST(x AS INT64) AS INT32) should NOT be collapsed
  Expression narrowing =
      CastExpressionExp(CastExpressionExp(x, "INT64"), "INT32");
  Expression rewritten_narrowing = rewriter.Rewrite(narrowing);
  ASSERT_EQ(rewritten_narrowing->Type(), TypeTag::kCastExp);
  EXPECT_EQ(rewritten_narrowing->AsCastExpression().Child()->Type(),
            TypeTag::kCastExp);

  // Constant cast folding CAST(123 AS DOUBLE)
  Expression constant_cast =
      CastExpressionExp(ConstantValueExp(Value(int64_t{123})), "DOUBLE");
  Expression rewritten_const = rewriter.Rewrite(constant_cast);
  ASSERT_EQ(rewritten_const->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_const->AsConstantValue().GetValue(), Value(123.0));
}

TEST(ExpressionRewriteTest, OrOfRangesToIn) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");

  // (x = 1 OR x = 2 OR x = 3) -> x IN (1, 2, 3)
  Expression or_chain = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(x, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kOr,
          BinaryExpressionExp(x, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{2})))),
      BinaryOperation::kOr,
      BinaryExpressionExp(x, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3}))));

  Expression rewritten = rewriter.Rewrite(or_chain);
  ASSERT_EQ(rewritten->Type(), TypeTag::kInExp);
  const auto& in_exp = rewritten->AsInExpression();
  EXPECT_EQ(in_exp.child_->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(in_exp.list_.size(), 3);

  // (1 = x OR 2 = x) -> x IN (1, 2)
  Expression reversed_eq = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kEquals, x),
      BinaryOperation::kOr,
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{2})),
                          BinaryOperation::kEquals, x));
  Expression rewritten_rev = rewriter.Rewrite(reversed_eq);
  ASSERT_EQ(rewritten_rev->Type(), TypeTag::kInExp);
  EXPECT_EQ(rewritten_rev->AsInExpression().list_.size(), 2);

  // (x IN (1, 2) OR x = 3) -> x IN (1, 2, 3)
  Expression in_or_eq = BinaryExpressionExp(
      InExpressionExp(x, {ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{2}))}),
      BinaryOperation::kOr,
      BinaryExpressionExp(x, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3}))));
  Expression rewritten_in_or = rewriter.Rewrite(in_or_eq);
  ASSERT_EQ(rewritten_in_or->Type(), TypeTag::kInExp);
  EXPECT_EQ(rewritten_in_or->AsInExpression().list_.size(), 3);

  // Order/throw safety (oracle-found): `(CAST(NaN AS INT64) + 1 IN (...) OR
  // 1)`. Grouping must keep the disjunct order so the raising left operand
  // stays before the trailing TRUE; otherwise a reordering lets boolean
  // identity short-circuit `1 OR x` and erase the AST's throw.
  Expression raise = BinaryExpressionExp(
      CastExpressionExp(ConstantValueExp(Value(std::nan(""))), "INT64"),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  Expression in_or_true = BinaryExpressionExp(
      InExpressionExp(raise, {ConstantValueExp(Value(int64_t{5})),
                              ConstantValueExp(Value(int64_t{6}))}),
      BinaryOperation::kOr, ConstantValueExp(Value(int64_t{1})));
  Expression rewritten_order = rewriter.Rewrite(in_or_true);
  ASSERT_EQ(rewritten_order->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_order->AsBinaryExpression().Op(), BinaryOperation::kOr);
  // Left stays the IN (raising), right stays the constant TRUE.
  EXPECT_EQ(rewritten_order->AsBinaryExpression().Left()->Type(),
            TypeTag::kInExp);
}

TEST(ExpressionRewriteTest, OrOfRangesEmptyInCrash) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  // (x IN ()) OR (y = 1 OR y = 2)
  Expression expr = BinaryExpressionExp(
      InExpressionExp(x, {}), BinaryOperation::kOr,
      BinaryExpressionExp(
          BinaryExpressionExp(y, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kOr,
          BinaryExpressionExp(y, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{2})))));
  Expression rewritten = rewriter.Rewrite(expr);
  ASSERT_TRUE(rewritten);
}

TEST(ExpressionRewriteTest, OrOfRangesInterveningThrow) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression x = ColumnValueExp("x");
  Expression raise = BinaryExpressionExp(
      CastExpressionExp(ConstantValueExp(Value(std::nan(""))), "INT64"),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  // (x = 1) OR (CAST('NaN' AS INT64) = 0) OR (x = 2)
  Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(
          raise, BinaryOperation::kOr,
          BinaryExpressionExp(x, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{2})))));

  Schema schema("t", {Column("x", ValueType::kInt64)});
  Row row({Value(int64_t{2})});

  // Original throws because x = 1 is false, so it evaluates the second disjunct
  // which raises.
  EXPECT_THROW(static_cast<void>((void)expr->Evaluate(row, schema)),
               std::runtime_error);

  Expression rewritten = rewriter.Rewrite(expr);
  // Rewritten MUST also throw on row x = 2!
  EXPECT_THROW(static_cast<void>((void)rewritten->Evaluate(row, schema)),
               std::runtime_error);
}

TEST(ExpressionRewriteTest, IntervalNormalize) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression iv1 = IntervalExpressionExp(1, "day");
  Expression iv2 = IntervalExpressionExp(2, "day");
  Expression iv5 = IntervalExpressionExp(5, "day");

  // INTERVAL '1' DAY + INTERVAL '2' DAY -> INTERVAL '3' DAY
  Expression add_iv = BinaryExpressionExp(iv1, BinaryOperation::kAdd, iv2);
  Expression rewritten_add = rewriter.Rewrite(add_iv);
  ASSERT_EQ(rewritten_add->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_add->AsIntervalExpression().GetIntervalValue().days, 3);

  // INTERVAL '5' DAY - INTERVAL '2' DAY -> INTERVAL '3' DAY
  Expression sub_iv = BinaryExpressionExp(iv5, BinaryOperation::kSubtract, iv2);
  Expression rewritten_sub = rewriter.Rewrite(sub_iv);
  ASSERT_EQ(rewritten_sub->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_sub->AsIntervalExpression().GetIntervalValue().days, 3);

  // INTERVAL '2' DAY * 3 -> INTERVAL '6' DAY
  Expression mul_iv = BinaryExpressionExp(iv2, BinaryOperation::kMultiply,
                                          ConstantValueExp(Value(int64_t{3})));
  Expression rewritten_mul = rewriter.Rewrite(mul_iv);
  ASSERT_EQ(rewritten_mul->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_mul->AsIntervalExpression().GetIntervalValue().days, 6);

  // 3 * INTERVAL '2' DAY -> INTERVAL '6' DAY
  Expression mul_iv2 = BinaryExpressionExp(ConstantValueExp(Value(int64_t{3})),
                                           BinaryOperation::kMultiply, iv2);
  Expression rewritten_mul2 = rewriter.Rewrite(mul_iv2);
  ASSERT_EQ(rewritten_mul2->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_mul2->AsIntervalExpression().GetIntervalValue().days, 6);

  // T637: 768614336404564650 YEAR * 2 -> amount 1.54e18 fits INT64 but the
  // YEAR->months conversion (x12) overflows, so the product is not a valid
  // interval. The raw fast path must bail out unfolded instead of throwing
  // from the eager IntervalValue::Parse inside the IntervalExpression ctor.
  Expression huge_year =
      IntervalExpressionExp(int64_t{768614336404564650}, "year");
  Expression mul_huge =
      BinaryExpressionExp(huge_year, BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{2})));
  Expression rewritten_mul_huge = rewriter.Rewrite(mul_huge);
  EXPECT_EQ(rewritten_mul_huge->Type(), TypeTag::kBinaryExp);
  Expression mul_huge2 =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{2})),
                          BinaryOperation::kMultiply, huge_year);
  Expression rewritten_mul_huge2 = rewriter.Rewrite(mul_huge2);
  EXPECT_EQ(rewritten_mul_huge2->Type(), TypeTag::kBinaryExp);

  // - INTERVAL '5' DAY stays unfolded: the AST evaluator rejects unary minus
  // on an interval, and folding it would hide that error.
  Expression neg_iv = UnaryExpressionExp(iv5, UnaryOperation::kMinus);
  Expression rewritten_neg = rewriter.Rewrite(neg_iv);
  EXPECT_EQ(rewritten_neg->Type(), TypeTag::kUnaryExp);

  // JUSTIFY_HOURS(INTERVAL '30' HOUR)
  Expression iv30h = IntervalExpressionExp(30, "hour");
  Expression justify_h = FunctionCallExp("justify_hours", {iv30h});
  Expression rewritten_jh = rewriter.Rewrite(justify_h);
  ASSERT_EQ(rewritten_jh->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_jh->AsIntervalExpression().GetIntervalValue().days, 1);
  EXPECT_EQ(rewritten_jh->AsIntervalExpression().GetIntervalValue().nanos,
            6LL * 3600LL * 1000000000LL);

  // JUSTIFY_DAYS(INTERVAL '35' DAY)
  Expression iv35d = IntervalExpressionExp(35, "day");
  Expression justify_d = FunctionCallExp("justify_days", {iv35d});
  Expression rewritten_jd = rewriter.Rewrite(justify_d);
  ASSERT_EQ(rewritten_jd->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_jd->AsIntervalExpression().GetIntervalValue().months, 1);
  EXPECT_EQ(rewritten_jd->AsIntervalExpression().GetIntervalValue().days, 5);

  // JUSTIFY_INTERVAL(INTERVAL '35' DAY + INTERVAL '30' HOUR)
  Expression iv_combined =
      BinaryExpressionExp(iv35d, BinaryOperation::kAdd, iv30h);
  Expression justify_all = FunctionCallExp("justify_interval", {iv_combined});
  Expression rewritten_ja = rewriter.Rewrite(justify_all);
  ASSERT_EQ(rewritten_ja->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(rewritten_ja->AsIntervalExpression().GetIntervalValue().months, 1);
  EXPECT_EQ(rewritten_ja->AsIntervalExpression().GetIntervalValue().days, 6);
  EXPECT_EQ(rewritten_ja->AsIntervalExpression().GetIntervalValue().nanos,
            6LL * 3600LL * 1000000000LL);

  // Overflowing fast paths must refuse the rewrite (leaving the runtime
  // arithmetic to throw like the AST ground truth) instead of silently
  // wrapping through int64 arithmetic.
  constexpr int64_t kHalfMax = std::numeric_limits<int64_t>::max() / 2;
  Expression huge1 = IntervalExpressionExp(kHalfMax, "day");
  Expression huge2 = IntervalExpressionExp(kHalfMax, "day");
  Expression overflow_add =
      BinaryExpressionExp(huge1, BinaryOperation::kAdd, huge2);
  Expression rewritten_overflow = rewriter.Rewrite(overflow_add);
  // Unfolded: the fast path refused, so the rewritten tree must not carry
  // the silently wrapped amount (-2).  The parse path now preserves large
  // day amounts exactly, and the runtime addition is the authority.
  EXPECT_EQ(rewritten_overflow->ToString().find("-2"), std::string::npos)
      << *rewritten_overflow;

  Expression huge_scaled = IntervalExpressionExp(kHalfMax, "day");
  Expression overflow_mul =
      BinaryExpressionExp(huge_scaled, BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{4})));
  EXPECT_EQ(rewriter.Rewrite(overflow_mul)->Type(), TypeTag::kBinaryExp);

  // Negating INT64_MIN is UB on int64; the rule must refuse it.
  Expression min_iv =
      IntervalExpressionExp(std::numeric_limits<int64_t>::min(), "day");
  Expression neg_min = UnaryExpressionExp(min_iv, UnaryOperation::kMinus);
  EXPECT_EQ(rewriter.Rewrite(neg_min)->Type(), TypeTag::kUnaryExp);
}

TEST(ExpressionRewriteTest, PredicatePushdownCase) {
  const Schema schema("t",
                      {BooleanColumn("c1"), Column("v1", ValueType::kInt64),
                       Column("v2", ValueType::kInt64), BooleanColumn("x")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const ExpressionRewriter schemaless(ExpressionRuleSet::Default());

  Expression c1 = ColumnValueExp("c1");
  Expression v1 = ColumnValueExp("v1");
  Expression v2 = ColumnValueExp("v2");
  Expression case_exp = CaseExpressionExp({{c1, v1}}, v2);

  // Without a schema, v1/v2 could be DATE+VARCHAR or NUMERIC+DOUBLE, so
  // pushdown must fail closed to preserve CASE branch coercion.
  EXPECT_EQ(
      schemaless.Rewrite(UnaryExpressionExp(case_exp, UnaryOperation::kIsNull))
          ->Type(),
      TypeTag::kUnaryExp);
  EXPECT_EQ(
      schemaless
          .Rewrite(BinaryExpressionExp(case_exp, BinaryOperation::kEquals,
                                       ConstantValueExp(Value(int64_t{10}))))
          ->Type(),
      TypeTag::kBinaryExp);

  // Unary IS NULL pushdown
  Expression is_null = UnaryExpressionExp(case_exp, UnaryOperation::kIsNull);
  Expression rewritten_unary = rewriter.Rewrite(is_null);
  ASSERT_EQ(rewritten_unary->Type(), TypeTag::kCaseExp);
  const auto& case_unary = rewritten_unary->AsCaseExpression();
  ASSERT_EQ(case_unary.when_clauses_.size(), 1);
  EXPECT_EQ(case_unary.when_clauses_[0].second->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(case_unary.when_clauses_[0].second->AsUnaryExpression().Op(),
            UnaryOperation::kIsNull);
  EXPECT_EQ(case_unary.else_clause_->Type(), TypeTag::kUnaryExp);

  // Binary = pushdown
  Expression eq = BinaryExpressionExp(case_exp, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{10})));
  Expression rewritten_binary = rewriter.Rewrite(eq);
  ASSERT_EQ(rewritten_binary->Type(), TypeTag::kCaseExp);
  const auto& case_bin = rewritten_binary->AsCaseExpression();
  ASSERT_EQ(case_bin.when_clauses_.size(), 1);
  EXPECT_EQ(case_bin.when_clauses_[0].second->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(case_bin.when_clauses_[0].second->AsBinaryExpression().Op(),
            BinaryOperation::kEquals);

  // IN list pushdown
  Expression in =
      InExpressionExp(case_exp, {ConstantValueExp(Value(int64_t{1})),
                                 ConstantValueExp(Value(int64_t{2}))});
  Expression rewritten_in = rewriter.Rewrite(in);
  ASSERT_EQ(rewritten_in->Type(), TypeTag::kCaseExp);
  const auto& case_in = rewritten_in->AsCaseExpression();
  ASSERT_EQ(case_in.when_clauses_.size(), 1);
  EXPECT_EQ(case_in.when_clauses_[0].second->Type(), TypeTag::kInExp);

  // CAST pushdown: DOUBLE/FLOAT64 is invariant under CASE's INT64 -> DOUBLE
  // CoerceCaseBranch promotion, whereas CAST(... AS INT64) without a schema
  // must stay outside CASE so mixed INT64/DOUBLE branches preserve overflow
  // semantics (see CastPushdownCaseDoesNotBypassInt64ToDoubleCoercion).
  Expression cast_double = CastExpressionExp(case_exp, "DOUBLE");
  Expression rewritten_cast = rewriter.Rewrite(cast_double);
  ASSERT_EQ(rewritten_cast->Type(), TypeTag::kCaseExp);
  const auto& case_cast = rewritten_cast->AsCaseExpression();
  ASSERT_EQ(case_cast.when_clauses_.size(), 1);
  EXPECT_EQ(case_cast.when_clauses_[0].second->Type(), TypeTag::kCastExp);

  Expression cast_int = CastExpressionExp(case_exp, "INT64");
  Expression rewritten_cast_int = rewriter.Rewrite(cast_int);
  EXPECT_EQ(rewritten_cast_int->Type(), TypeTag::kCastExp);

  // Logical AND / OR must NOT be pushed into CASE to preserve short-circuiting
  // semantics.
  Expression and_exp =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAnd, case_exp);
  Expression rewritten_and = rewriter.Rewrite(and_exp);
  EXPECT_EQ(rewritten_and->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_and->AsBinaryExpression().Op(), BinaryOperation::kAnd);

  Expression or_exp =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kOr, case_exp);
  Expression rewritten_or = rewriter.Rewrite(or_exp);
  EXPECT_EQ(rewritten_or->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_or->AsBinaryExpression().Op(), BinaryOperation::kOr);
}

TEST(ExpressionRewriteTest, InnerJoinNotNullInference) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression a = ColumnValueExp("a");

  // (x = y AND a > 10) -> ((x = y AND a > 10) AND x IS NOT NULL) AND y IS NOT
  // NULL
  Expression eq = BinaryExpressionExp(
      BinaryExpressionExp(x, BinaryOperation::kEquals, y),
      BinaryOperation::kAnd,
      BinaryExpressionExp(a, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))));
  Expression rewritten = rewriter.Rewrite(eq, RewriteContext::kPredicate);
  std::vector<Expression> conjuncts = SplitConjuncts(rewritten);
  EXPECT_GE(conjuncts.size(), 4);

  bool has_eq = false;
  bool has_x_not_null = false;
  bool has_y_not_null = false;
  for (const auto& c : conjuncts) {
    if (c->Type() == TypeTag::kBinaryExp &&
        c->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      has_eq = true;
    }
    if (c->Type() == TypeTag::kUnaryExp &&
        c->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull) {
      if (c->AsUnaryExpression().Child()->ToString() == x->ToString()) {
        has_x_not_null = true;
      }
      if (c->AsUnaryExpression().Child()->ToString() == y->ToString()) {
        has_y_not_null = true;
      }
    }
  }
  EXPECT_TRUE(has_eq);
  EXPECT_TRUE(has_x_not_null);
  EXPECT_TRUE(has_y_not_null);
}

TEST(ExpressionRewriteTest, InnerJoinNotNullInferenceRefusesVolatileOperands) {
  Expression volatile_left = FunctionCallExp("rand", {});
  Expression volatile_right = FunctionCallExp("rand", {});
  Expression expression = BinaryExpressionExp(
      BinaryExpressionExp(volatile_left, BinaryOperation::kEquals,
                          volatile_right),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))));
  Expression rewritten = ExpressionRewriter(ExpressionRuleSet::Default())
                             .Rewrite(expression, RewriteContext::kPredicate);
  for (const Expression& conjunct : SplitConjuncts(rewritten)) {
    EXPECT_FALSE(conjunct->Type() == TypeTag::kUnaryExp &&
                 conjunct->AsUnaryExpression().Op() ==
                     UnaryOperation::kIsNotNull);
  }
}

TEST(ExpressionRewriteTest, NotNullInferenceIdempotentAndRootScoped) {
  // D6 (docs/design.md) acceptance 1: rewriting the same expression twice
  // must not change its fingerprint, and inferred predicates must appear
  // exactly once (deduplicated by content), never re-appended from within a
  // nested AND.
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression z = ColumnValueExp("z");
  Expression k = ColumnValueExp("k");
  // ((x = y AND y = z) AND k > 5): the equalities live in a NESTED conjunct.
  Expression inner =
      BinaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kEquals, y),
                          BinaryOperation::kAnd,
                          BinaryExpressionExp(y, BinaryOperation::kEquals, z));
  Expression input = BinaryExpressionExp(
      std::move(inner), BinaryOperation::kAnd,
      BinaryExpressionExp(k, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5}))));

  Expression once = rewriter.Rewrite(input, RewriteContext::kPredicate);
  Expression twice = rewriter.Rewrite(once, RewriteContext::kPredicate);
  EXPECT_EQ(once->ToString(), twice->ToString());

  int not_null_count = 0;
  for (const auto& c : SplitConjuncts(once)) {
    if (c->Type() == TypeTag::kUnaryExp &&
        c->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull) {
      ++not_null_count;
    }
  }
  // Exactly one IS NOT NULL per distinct equality operand: x, y, z.
  EXPECT_EQ(not_null_count, 3);
}

TEST(ExpressionRewriteTest, ShortPassCapReturnsLastFormWithoutThrowing) {
  // D6 (docs/design.md) acceptance 3: a deliberately short cap returns the
  // last expression (semantics-preserving) instead of rejecting the query.
  using namespace expression_dsl;
  ExpressionRuleSet rules;
  std::atomic<int> applications{0};
  rules.Add(ExpressionRule(
      "slow_chain", Is(TypeTag::kBinaryExp),
      [&](const Expression& /*expression*/, const ExpressionBindings&) {
        ++applications;
        return Expression{};  // never changes anything
      }));
  ExpressionRewriter rewriter(rules);
  rewriter.set_pass_limit(1);
  Expression input =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Expression result;
  ASSERT_NO_THROW(result = rewriter.Rewrite(input));
  ASSERT_TRUE(result);
  EXPECT_EQ(result->ToString(), input->ToString());
}

TEST(ExpressionRewriteTest, RegexpPrefixExtraction) {
  Schema schema("t", {Column("str", ValueType::kVarChar)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  Expression str = ColumnValueExp("str");

  // REGEXP_CONTAINS(str, '^abc') -> str LIKE 'abc%'
  Expression fn1 = FunctionCallExp("regexp_contains",
                                   {str, ConstantValueExp(Value("^abc"))});
  Expression rewritten1 = rewriter.Rewrite(fn1);
  ASSERT_EQ(rewritten1->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten1->AsBinaryExpression().Op(), BinaryOperation::kLike);
  EXPECT_EQ(
      rewritten1->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value("abc%"));

  // REGEXP_LIKE(str, '^hello$') -> str = 'hello'
  Expression fn2 =
      FunctionCallExp("regexp_like", {str, ConstantValueExp(Value("^hello$"))});
  Expression rewritten2 = rewriter.Rewrite(fn2);
  ASSERT_EQ(rewritten2->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten2->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(
      rewritten2->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value("hello"));

  // REGEXP_MATCH(str, '^test') -> str = 'test': regex_match anchors both
  // ends, so an empty remainder is literal equality, not a prefix.
  Expression fn3 =
      FunctionCallExp("regexp_match", {str, ConstantValueExp(Value("^test"))});
  Expression rewritten3 = rewriter.Rewrite(fn3);
  ASSERT_EQ(rewritten3->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten3->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(
      rewritten3->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value("test"));

  // Patterns with `.*` (`^test.*`, `^abc.*$`) must stay untouched because `.`
  // refuses '\n' while SQL LIKE `%` matches newlines.
  Expression fn4 = FunctionCallExp("regexp_match",
                                   {str, ConstantValueExp(Value("^test.*"))});
  EXPECT_EQ(rewriter.Rewrite(fn4)->ToString(), fn4->ToString());
  Expression fn5 = FunctionCallExp("regexp_contains",
                                   {str, ConstantValueExp(Value("^abc.*$"))});
  EXPECT_EQ(rewriter.Rewrite(fn5)->ToString(), fn5->ToString());
}

TEST(ExpressionRewriteTest, RegexpPrefixExtractionRefusesUnsafeRewrites) {
  Schema str_schema("t", {Column("str", ValueType::kVarChar)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&str_schema);
  ExpressionRewriter schemaless_rewriter(ExpressionRuleSet::Default());
  Expression str = ColumnValueExp("str");

  auto assert_untouched = [&](const Expression& input) {
    Expression rewritten = rewriter.Rewrite(input);
    EXPECT_EQ(rewritten->ToString(), input->ToString())
        << "regexp call must not be rewritten: " << *rewritten;
  };

  // Without an active schema, column inputs must stay untouched.
  Expression no_schema_call = FunctionCallExp(
      "regexp_contains", {str, ConstantValueExp(Value("^abc"))});
  EXPECT_EQ(schemaless_rewriter.Rewrite(no_schema_call)->ToString(),
            no_schema_call->ToString());

  // Plain brace-wrapped strings compare as raw bytes under `=`, matching
  // REGEXP_MATCH / REGEXP_CONTAINS.
  EXPECT_EQ(
      rewriter
          .Rewrite(FunctionCallExp(
              "regexp_match", {str, ConstantValueExp(Value(R"(^\{"a":1\}$)"))}))
          ->ToString(),
      BinaryExpressionExp(str, BinaryOperation::kEquals,
                          ConstantValueExp(Value(R"({"a":1})")))
          ->ToString());
  EXPECT_EQ(rewriter
                .Rewrite(FunctionCallExp(
                    "regexp_contains",
                    {str, ConstantValueExp(Value(R"(^\{"a":1\}$)"))}))
                ->ToString(),
            BinaryExpressionExp(str, BinaryOperation::kEquals,
                                ConstantValueExp(Value(R"({"a":1})")))
                ->ToString());

  // '%' is literal in the regex but a wildcard in LIKE: '50%' + '%' would
  // match "50abc" where ^50%.* does not.
  assert_untouched(FunctionCallExp("regexp_contains",
                                   {str, ConstantValueExp(Value("^50%"))}));
  // '_' is literal in the regex but a single-char wildcard in LIKE.
  assert_untouched(FunctionCallExp("regexp_contains",
                                   {str, ConstantValueExp(Value("^a_b"))}));
  assert_untouched(FunctionCallExp("regexp_match",
                                   {str, ConstantValueExp(Value("^a_b.*"))}));
  // '\' is literal in the regex (written as \\) but an escape char in LIKE.
  assert_untouched(FunctionCallExp("regexp_contains",
                                   {str, ConstantValueExp(Value("^a\\\\b"))}));

  // With a schema, non-VARCHAR columns must not be rewritten to LIKE (LIKE
  // rejects non-VARCHAR operands while REGEXP_CONTAINS stringifies them).
  Schema typed_schema(
      "t", {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  ExpressionRewriter typed_rewriter(ExpressionRuleSet::Default());
  typed_rewriter.set_schema(&typed_schema);
  Expression int_regexp = FunctionCallExp(
      "regexp_contains", {ColumnValueExp("id"), ConstantValueExp(Value("^1"))});
  EXPECT_EQ(typed_rewriter.Rewrite(int_regexp)->ToString(),
            int_regexp->ToString());
  Expression str_regexp =
      FunctionCallExp("regexp_contains",
                      {ColumnValueExp("s"), ConstantValueExp(Value("^abc"))});
  Expression str_rewritten = typed_rewriter.Rewrite(str_regexp);
  ASSERT_EQ(str_rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(str_rewritten->AsBinaryExpression().Op(), BinaryOperation::kLike);

  // '=' compares literally, so a literal '%' in the prefix is safe there.
  Expression eq = FunctionCallExp("regexp_contains",
                                  {str, ConstantValueExp(Value("^50%$"))});
  Expression eq_rewritten = rewriter.Rewrite(eq);
  ASSERT_EQ(eq_rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(eq_rewritten->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(
      eq_rewritten->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value("50%"));

  // LIKE/`=` fold under a case-insensitive collation; REGEXP_* compares
  // raw bytes.  A COLLATE() argument must not be rewritten.
  assert_untouched(FunctionCallExp(
      "regexp_contains",
      {FunctionCallExp("collate",
                       {str, ConstantValueExp(Value(std::string("und:ci")))}),
       ConstantValueExp(Value("^abc.*"))}));

  // The invalid integer input must still raise a type error. Rewriting
  // it as equality could silently coerce '01' to 1.
  Expression match_int = FunctionCallExp(
      "regexp_match",
      {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value("^01$"))});
  assert_untouched(match_int);

  // regex on the CI-tagged input is still byte-wise: 'ABC' does not match
  // '^abc.*' (FALSE); a LIKE replacement would fold under the tag and
  // answer TRUE.
  Value ci_tagged = Value("ABC").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive));
  Expression ci_call = FunctionCallExp(
      "regexp_contains",
      {ConstantValueExp(ci_tagged), ConstantValueExp(Value("^abc.*"))});
  Expression rewritten_ci = rewriter.Rewrite(ci_call);
  ASSERT_EQ(rewritten_ci->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_ci->AsConstantValue().GetValue(), Value(false));

  // AsString(12)='12' matches '^1' (TRUE); `12 LIKE '1%'` would error on
  // non-varchar operands and stay unfolded.
  Expression contains_int = FunctionCallExp(
      "regexp_contains",
      {ConstantValueExp(Value(int64_t{12})), ConstantValueExp(Value("^1"))});
  Expression rewritten_contains = rewriter.Rewrite(contains_int);
  ASSERT_EQ(rewritten_contains->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_contains->AsConstantValue().GetValue(), Value(true));
}

TEST(ExpressionRewriteTest, CastPushdownComparison) {
  // The cast_pushdown rule was removed: pushing a comparison through CAST
  // without knowing the child's type changes observable behavior (DOUBLE
  // truncation, VARCHAR parse semantics, DATE channel; a fractional
  // equality folded to FALSE would also lose the UNKNOWN result for a NULL
  // child).  Every shape must stay untouched.
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  Expression col = ColumnValueExp("col");

  auto assert_untouched = [&](const Expression& input) {
    Expression rewritten = rewriter.Rewrite(input);
    EXPECT_EQ(rewritten->ToString(), input->ToString())
        << "cast comparison must not be rewritten: " << *rewritten;
  };

  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "DOUBLE"),
                                       BinaryOperation::kEquals,
                                       ConstantValueExp(Value(10.0))));
  // A fractional constant must not fold to FALSE: CAST(NULL AS DOUBLE) = 3.5
  // is UNKNOWN, not FALSE.
  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "DOUBLE"),
                                       BinaryOperation::kEquals,
                                       ConstantValueExp(Value(3.5))));
  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "DOUBLE"),
                                       BinaryOperation::kNotEquals,
                                       ConstantValueExp(Value(3.5))));
  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "DOUBLE"),
                                       BinaryOperation::kLessThan,
                                       ConstantValueExp(Value(3.5))));
  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "DOUBLE"),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(3.5))));
  assert_untouched(BinaryExpressionExp(CastExpressionExp(col, "INT64"),
                                       BinaryOperation::kEquals,
                                       ConstantValueExp(Value(int64_t{42}))));
  // A constant on the left is still canonicalized (operands swapped) but the
  // cast must survive: no pushdown onto the bare column.
  Expression swapped = rewriter.Rewrite(BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{42})), BinaryOperation::kEquals,
      CastExpressionExp(col, "INT64")));
  EXPECT_NE(swapped->ToString().find("CAST("), std::string::npos) << *swapped;
}

TEST(ExpressionRewriteTest,
     CastPushdownCaseDoesNotBypassInt64ToDoubleCoercion) {
  // CAST(CASE WHEN NULL THEN (col_i + col_d) WHEN col_i THEN col_i END AS
  // INT64) promotes col_i = INT64_MAX to DOUBLE 9223372036854775808.0 via
  // CoerceCaseBranch, which overflows CAST(... AS INT64). Pushing CAST AS INT64
  // inside CASE would bypass that promotion and silently return INT64_MAX.
  const Schema schema("t", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble)});
  const Row row({Value(std::numeric_limits<int64_t>::max()), Value(0.0)});
  Expression case_expr = CaseExpressionExp(
      {{ConstantValueExp(Value()),
        BinaryExpressionExp(ColumnValueExp("col_i"), BinaryOperation::kAdd,
                            ColumnValueExp("col_d"))},
       {ColumnValueExp("col_i"), ColumnValueExp("col_i")}},
      Expression{});
  Expression cast_expr = CastExpressionExp(case_expr, "INT64");

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  Expression rewritten = rewriter.Rewrite(cast_expr);

  auto orig_res = cast_expr->TryEvaluate(row, schema);
  auto rew_res = rewritten->TryEvaluate(row, schema);
  EXPECT_FALSE(orig_res.HasValue());
  EXPECT_FALSE(rew_res.HasValue());
}

TEST(ExpressionRewriteTest, SimplifyCaseRefusesIntroducingDoublePromotion) {
  // CASE WHEN NULL THEN 0 WHEN '' THEN col_d ELSE col_s END is NOT DOUBLE
  // (it mixes INT64, DOUBLE, and VARCHAR), so collapsing it to bare `col_d`
  // would promote an enclosing CASE's INT64 result to DOUBLE.
  const Schema schema("t", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble),
                            Column("col_s", ValueType::kVarChar)});
  const Row row({Value(int64_t{0}), Value(), Value("")});
  Expression inner = CaseExpressionExp(
      {{ConstantValueExp(Value()), ConstantValueExp(Value(int64_t{0}))},
       {ConstantValueExp(Value("")), ColumnValueExp("col_d")}},
      ColumnValueExp("col_s"));
  Expression outer =
      CaseExpressionExp({{ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{1}))},
                         {ConstantValueExp(Value(int64_t{0})), inner}},
                        Expression{});

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  Expression rewritten = rewriter.Rewrite(outer);

  auto orig_res = outer->TryEvaluate(row, schema);
  auto rew_res = rewritten->TryEvaluate(row, schema);
  ASSERT_TRUE(orig_res.HasValue());
  ASSERT_TRUE(rew_res.HasValue());
  EXPECT_EQ(orig_res.Value().type, ValueType::kInt64);
  EXPECT_EQ(rew_res.Value().type, ValueType::kInt64);
  EXPECT_EQ(rew_res.Value(), orig_res.Value());
}

TEST(ExpressionRewriteTest, DeterministicFunctionCse) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");
  Expression abs_x = FunctionCallExp("abs", {x});
  Expression upper_x = FunctionCallExp("upper", {x});
  Expression sqrt_x = FunctionCallExp("sqrt", {x});

  // PRODUCTION FIX: f(x) may return NULL, so f - f is UNKNOWN (not 0),
  // f = f is UNKNOWN (not IS NOT NULL) and f / f is UNKNOWN (not 1; it is
  // even a division-by-zero error when f(x) == 0).  The unsafe identities
  // must leave the expression untouched.
  Expression sub_self =
      BinaryExpressionExp(abs_x, BinaryOperation::kSubtract, abs_x);
  Expression rewritten_sub = rewriter.Rewrite(sub_self);
  ASSERT_EQ(rewritten_sub->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_sub->AsBinaryExpression().Op(),
            BinaryOperation::kSubtract);

  Expression eq_self =
      BinaryExpressionExp(upper_x, BinaryOperation::kEquals, upper_x);
  Expression rewritten_eq = rewriter.Rewrite(eq_self);
  ASSERT_EQ(rewritten_eq->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_eq->AsBinaryExpression().Op(), BinaryOperation::kEquals);

  Expression div_self =
      BinaryExpressionExp(sqrt_x, BinaryOperation::kDivide, sqrt_x);
  Expression rewritten_div = rewriter.Rewrite(div_self);
  ASSERT_EQ(rewritten_div->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_div->AsBinaryExpression().Op(), BinaryOperation::kDivide);

  // COALESCE(upper(x), upper(x)) -> upper(x)
  Expression coalesce_dup = FunctionCallExp("coalesce", {upper_x, upper_x});
  Expression rewritten_coalesce = rewriter.Rewrite(coalesce_dup);
  ASSERT_EQ(rewritten_coalesce->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_coalesce->AsFunctionCallExpression().FuncName(), "upper");

  // NULLIF(upper(x), upper(x)): value-NULL, but upper(x) is a function call
  // the rewriter cannot prove infallible, so it is kept (folding would drop
  // the evaluation; oracle-found: nullif(CAST(-inf AS INT64), ...) erased a
  // throw). Only provably-total args may collapse to the NULL constant.
  Expression nullif_dup = FunctionCallExp("nullif", {upper_x, upper_x});
  Expression rewritten_nullif = rewriter.Rewrite(nullif_dup);
  ASSERT_EQ(rewritten_nullif->Type(), TypeTag::kFunctionCallExp);
  // A column's DOUBLE-ness cannot be proven without a schema, so NULLIF(x, x)
  // must stay as a call: folding it would turn a NaN column row into NULL.
  Expression nullif_col = FunctionCallExp("nullif", {x, ColumnValueExp("x")});
  Expression rewritten_nullif_col = rewriter.Rewrite(nullif_col);
  EXPECT_EQ(rewritten_nullif_col->Type(), TypeTag::kFunctionCallExp);

  // CASE WHEN c THEN upper(x) ELSE upper(x) END -> upper(x)
  Expression case_dup =
      CaseExpressionExp({{ColumnValueExp("c"), upper_x}}, upper_x);
  Expression rewritten_case = rewriter.Rewrite(case_dup);
  ASSERT_EQ(rewritten_case->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_case->AsFunctionCallExpression().FuncName(), "upper");

  // Volatile GoogleSQL RAND() - RAND() must NOT be eliminated to 0
  // (these are FunctionCallExp("rand", {}) nodes, not a C library RNG call.)
  Expression rand_call = FunctionCallExp("rand", {});
  Expression sub_rand =
      BinaryExpressionExp(rand_call, BinaryOperation::kSubtract, rand_call);
  Expression rewritten_rand = rewriter.Rewrite(sub_rand);
  ASSERT_EQ(rewritten_rand->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_rand->AsBinaryExpression().Op(),
            BinaryOperation::kSubtract);
}

TEST(ExpressionRewriteTest, FunctionVolatilityClassification) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  EXPECT_EQ(GetFunctionVolatility("rand"), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("random"), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("uuid"), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("generate_uuid"), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("now"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("current_timestamp"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("current_date"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("upper"), Volatility::kImmutable);
  EXPECT_EQ(GetFunctionVolatility("abs"), Volatility::kImmutable);
  EXPECT_EQ(GetFunctionVolatility("sqrt"), Volatility::kImmutable);

  // Volatile / stable functions with 0 args are NOT constant folded at compile
  // time
  Expression rand_exp = FunctionCallExp("rand", {});
  Expression rewritten_rand = rewriter.Rewrite(rand_exp);
  ASSERT_EQ(rewritten_rand->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_rand->AsFunctionCallExpression().FuncName(), "rand");

  Expression now_exp = FunctionCallExp("now", {});
  Expression rewritten_now = rewriter.Rewrite(now_exp);
  ASSERT_EQ(rewritten_now->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_now->AsFunctionCallExpression().FuncName(), "now");

  // Immutable functions with constant args ARE constant folded
  Expression upper_const =
      FunctionCallExp("upper", {ConstantValueExp(Value("abc"))});
  Expression rewritten_upper = rewriter.Rewrite(upper_const);
  ASSERT_EQ(rewritten_upper->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_upper->AsConstantValue().GetValue(), Value("ABC"));
}

TEST(ExpressionRewriteTest, BooleanFilterPullup) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression a = ColumnValueExp("a");
  Expression b = ColumnValueExp("b");
  Expression c = ColumnValueExp("c");

  // (a = 1 AND b = 2) OR (a = 1 AND c = 3) -> (a = 1) AND ((b = 2) OR (c = 3))
  Expression a_eq_1 = BinaryExpressionExp(a, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{1})));
  Expression b_eq_2 = BinaryExpressionExp(b, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{2})));
  Expression c_eq_3 = BinaryExpressionExp(c, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{3})));

  Expression disj = BinaryExpressionExp(
      BinaryExpressionExp(a_eq_1, BinaryOperation::kAnd, b_eq_2),
      BinaryOperation::kOr,
      BinaryExpressionExp(a_eq_1, BinaryOperation::kAnd, c_eq_3));

  const Schema int_schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  ExpressionRewriter typed_rewriter(ExpressionRuleSet::Default());
  typed_rewriter.set_schema(&int_schema);
  Expression rewritten =
      typed_rewriter.Rewrite(disj, RewriteContext::kPredicate);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  // Without a schema, a = 1 cannot be proven non-throwing (fail-closed).
  EXPECT_EQ(rewriter.Rewrite(disj, RewriteContext::kPredicate)
                ->AsBinaryExpression()
                .Op(),
            BinaryOperation::kOr);

  // Absorption: (a = 1 AND b = 2) OR (a = 1) -> a = 1
  Expression absorb = BinaryExpressionExp(
      BinaryExpressionExp(a_eq_1, BinaryOperation::kAnd, b_eq_2),
      BinaryOperation::kOr, a_eq_1);
  Expression rewritten_absorb =
      rewriter.Rewrite(absorb, RewriteContext::kPredicate);
  ASSERT_EQ(rewritten_absorb->Type(), TypeTag::kBinaryExp);
  // The discarded b comparison can raise for an untyped STRING column.
  const Schema mixed(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  const Row bad({Value(1), Value("not a number")});
  EXPECT_FALSE(absorb->TryEvaluate(bad, mixed).HasValue());
  EXPECT_FALSE(rewritten_absorb->TryEvaluate(bad, mixed).HasValue());
}

TEST(ExpressionRewriteTest, NotInNullSemantics) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");
  Expression null_val = ConstantValueExp(Value());
  Expression val_1 = ConstantValueExp(Value(int64_t{1}));
  Expression val_2 = ConstantValueExp(Value(int64_t{2}));

  // x NOT IN (1, NULL) -> CASE WHEN x = 1 THEN false ELSE NULL END
  Expression not_in_1_null = UnaryExpressionExp(
      InExpressionExp(x, {val_1, null_val}), UnaryOperation::kNot);
  Expression rewritten_not_in = rewriter.Rewrite(not_in_1_null);
  ASSERT_EQ(rewritten_not_in->Type(), TypeTag::kCaseExp);

  // Evaluate x=1 -> false
  Row row1({Value(int64_t{1})});
  Schema schema("t", {Column("x", ValueType::kInt64)});
  EXPECT_EQ(rewritten_not_in->Evaluate(row1, schema), Value(false));

  // Evaluate x=2 -> NULL
  Row row2({Value(int64_t{2})});
  EXPECT_TRUE(rewritten_not_in->Evaluate(row2, schema).IsNull());

  // Evaluate x=NULL -> NULL
  Row row_null({Value()});
  EXPECT_TRUE(rewritten_not_in->Evaluate(row_null, schema).IsNull());

  // x NOT IN (1, 2, NULL) -> CASE WHEN x IN (1, 2) THEN false ELSE NULL END
  Expression not_in_multi_null = UnaryExpressionExp(
      InExpressionExp(x, {val_1, val_2, null_val}), UnaryOperation::kNot);
  Expression rewritten_multi = rewriter.Rewrite(not_in_multi_null);
  ASSERT_EQ(rewritten_multi->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(rewritten_multi->Evaluate(row1, schema), Value(false));
  EXPECT_EQ(rewritten_multi->Evaluate(row2, schema), Value(false));
  Row row3({Value(int64_t{3})});
  EXPECT_TRUE(rewritten_multi->Evaluate(row3, schema).IsNull());

  // x NOT IN (NULL) -> NULL (preserving INT64 static type via CAST(NULL AS
  // INT64) so enclosing CASE/NULLIF expressions do not change result type)
  Expression not_in_only_null =
      UnaryExpressionExp(InExpressionExp(x, {null_val}), UnaryOperation::kNot);
  Expression rewritten_only_null = rewriter.Rewrite(not_in_only_null);
  EXPECT_TRUE(rewritten_only_null->Evaluate(row1, schema).IsNull());
  EXPECT_EQ(rewritten_only_null->ResultType(schema).GetType(),
            TypeTag::kBigInt);
}

TEST(ExpressionRewriteTest, ArrayFlattenOptimization) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression a = ColumnValueExp("a");
  Expression b = ColumnValueExp("b");
  Expression c = ColumnValueExp("c");

  // array_concat(array_concat(a, b), c) -> array_concat(a, b, c)
  Expression nested_concat = FunctionCallExp(
      "array_concat", {FunctionCallExp("array_concat", {a, b}), c});
  Expression rewritten_concat = rewriter.Rewrite(nested_concat);
  ASSERT_EQ(rewritten_concat->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_concat->AsFunctionCallExpression().FuncName(),
            "array_concat");
  EXPECT_EQ(rewritten_concat->AsFunctionCallExpression().Args().size(), 3);

  // array_concat([1, 2], [3, 4]) -> [1, 2, 3, 4]
  Expression arr1 = ArrayExpressionExp({ConstantValueExp(Value(int64_t{1})),
                                        ConstantValueExp(Value(int64_t{2}))},
                                       "INT64");
  Expression arr2 = ArrayExpressionExp({ConstantValueExp(Value(int64_t{3})),
                                        ConstantValueExp(Value(int64_t{4}))},
                                       "INT64");
  Expression concat_arrays = FunctionCallExp("array_concat", {arr1, arr2});
  Expression rewritten_arrays = rewriter.Rewrite(concat_arrays);
  ASSERT_EQ(rewritten_arrays->Type(), TypeTag::kArrayExp);
  EXPECT_EQ(rewritten_arrays->AsArrayExpression().Elements().size(), 4);

  // array_concat(a, []) and array_concat([], a) keep the call for unknown-
  // element ARRAY columns because bare [] evaluates to Value::Array({},
  // "INT64") in TryBuildArray (R2-P0-3).
  Expression untyped_empty_arr = ArrayExpressionExp({}, "");
  Expression empty_arr = ArrayExpressionExp({}, "INT64");
  Expression empty_str_arr = ArrayExpressionExp({}, "STRING");
  Expression concat_untyped_empty =
      FunctionCallExp("array_concat", {a, untyped_empty_arr});
  Expression concat_empty = FunctionCallExp("array_concat", {a, empty_arr});
  EXPECT_EQ(rewriter.Rewrite(concat_untyped_empty)->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewriter.Rewrite(concat_empty)->Type(), TypeTag::kFunctionCallExp);
  Schema arr_schema(
      "t", {Column("a", ValueType::kArray), Column("n", ValueType::kInt64)});
  ExpressionRewriter typed_rewriter(ExpressionRuleSet::Default());
  typed_rewriter.set_schema(&arr_schema);
  EXPECT_EQ(typed_rewriter.Rewrite(concat_untyped_empty)->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(typed_rewriter.Rewrite(concat_empty)->Type(),
            TypeTag::kFunctionCallExp);
  Expression concat_non_array =
      FunctionCallExp("array_concat", {ColumnValueExp("n"), empty_arr});
  EXPECT_EQ(typed_rewriter.Rewrite(concat_non_array)->Type(),
            TypeTag::kFunctionCallExp);

  // Empty array element type preservation on CAST arms (R1-P1-8):
  // ARRAY_CONCAT(ARRAY<STRING>[], CAST(a AS ARRAY<INT64>)) = ARRAY<STRING>[]
  // evaluates to TRUE when `a` is empty and must NOT drop ARRAY<STRING>[].
  const Expression cast_i64_arr = CastExpressionExp(a, "ARRAY<INT64>");
  const Expression cast_str_arr = CastExpressionExp(a, "ARRAY<STRING>");
  const Expression mismatch_concat_eq = BinaryExpressionExp(
      FunctionCallExp("array_concat", {empty_str_arr, cast_i64_arr}),
      BinaryOperation::kEquals, empty_str_arr);
  const Expression mismatch_rw = typed_rewriter.Rewrite(mismatch_concat_eq);
  const Row empty_i64_row({Value::Array({}, "INT64"), Value(int64_t{0})});
  const StatusOr<Value> mismatch_before =
      mismatch_concat_eq->TryEvaluate(empty_i64_row, arr_schema);
  const StatusOr<Value> mismatch_after =
      mismatch_rw->TryEvaluate(empty_i64_row, arr_schema);
  ASSERT_TRUE(mismatch_before.HasValue());
  ASSERT_TRUE(mismatch_after.HasValue());
  EXPECT_EQ(mismatch_before.Value(), Value(true));
  EXPECT_EQ(mismatch_after.Value(), mismatch_before.Value());
  // Matching element type (and trailing typed empty after CAST) still folds.
  const Expression match_concat =
      FunctionCallExp("array_concat", {empty_arr, cast_i64_arr});
  EXPECT_EQ(typed_rewriter.Rewrite(match_concat)->Type(), TypeTag::kCastExp);
  const Expression bare_match_concat =
      FunctionCallExp("array_concat", {untyped_empty_arr, cast_i64_arr});
  EXPECT_EQ(typed_rewriter.Rewrite(bare_match_concat)->Type(),
            TypeTag::kCastExp);
  const Expression trailing_diff_concat =
      FunctionCallExp("array_concat", {cast_i64_arr, empty_str_arr});
  EXPECT_EQ(typed_rewriter.Rewrite(trailing_diff_concat)->Type(),
            TypeTag::kCastExp);
  const Expression trailing_bare_concat =
      FunctionCallExp("array_concat", {cast_str_arr, untyped_empty_arr});
  EXPECT_EQ(typed_rewriter.Rewrite(trailing_bare_concat)->Type(),
            TypeTag::kCastExp);

  // R2-P0-3: bare [] defaults to INT64 at runtime, so ARRAY_CONCAT([], a) and
  // ARRAY_CONCAT([], CAST(a AS ARRAY<STRING>)) must keep [] when a is empty
  // ARRAY<STRING>[].
  auto expect_eval_parity = [&](const Expression& expr, const Row& row,
                                const Schema& schema) {
    const Expression rw = typed_rewriter.Rewrite(expr);
    const StatusOr<Value> before = expr->TryEvaluate(row, schema);
    const StatusOr<Value> after = rw->TryEvaluate(row, schema);
    EXPECT_EQ(after.HasValue(), before.HasValue()) << expr->ToString();
    if (before.HasValue() && after.HasValue()) {
      EXPECT_EQ(after.Value(), before.Value()) << expr->ToString();
      if (before.Value().IsArray() && after.Value().IsArray()) {
        EXPECT_EQ(after.Value().ArrayElementSqlType(),
                  before.Value().ArrayElementSqlType())
            << expr->ToString();
      }
    }
    return rw;
  };
  const Row empty_str_row({Value::Array({}, "STRING"), Value(int64_t{0})});
  const Row empty_untyped_row({Value::Array({}, ""), Value(int64_t{0})});
  const Row nonempty_str_row(
      {Value::Array({Value(std::string("x"))}, "STRING"), Value(int64_t{0})});
  const Row nonempty_i64_row(
      {Value::Array({Value(int64_t{7})}, "INT64"), Value(int64_t{0})});
  const Row null_arr_row({Value(), Value(int64_t{0})});

  const Expression bare_concat_col_eq = BinaryExpressionExp(
      FunctionCallExp("array_concat", {untyped_empty_arr, a}),
      BinaryOperation::kEquals, empty_arr);
  const Expression bare_concat_cast_str_eq = BinaryExpressionExp(
      FunctionCallExp("array_concat", {untyped_empty_arr, cast_str_arr}),
      BinaryOperation::kEquals, empty_str_arr);
  const Expression bare_concat_cast_str_i64_eq = BinaryExpressionExp(
      FunctionCallExp("array_concat", {untyped_empty_arr, cast_str_arr}),
      BinaryOperation::kEquals, empty_arr);
  ASSERT_EQ(bare_concat_col_eq->TryEvaluate(empty_str_row, arr_schema).Value(),
            Value(true));
  ASSERT_EQ(bare_concat_cast_str_i64_eq->TryEvaluate(empty_str_row, arr_schema)
                .Value(),
            Value(true));
  expect_eval_parity(bare_concat_col_eq, empty_str_row, arr_schema);
  expect_eval_parity(bare_concat_cast_str_eq, empty_str_row, arr_schema);
  expect_eval_parity(bare_concat_cast_str_i64_eq, empty_str_row, arr_schema);
  expect_eval_parity(concat_untyped_empty, empty_untyped_row, arr_schema);
  expect_eval_parity(concat_untyped_empty, empty_str_row, arr_schema);

  // R2-P0-3 / R2-P1-1: MergeArrays and bare [] vs typed empty arrays, NULL,
  // [1, 2], non-empty typed arrays, and nested ARRAY_CONCAT.
  const Expression str_empty_then_bare =
      FunctionCallExp("array_concat", {empty_str_arr, untyped_empty_arr});
  EXPECT_EQ(expect_eval_parity(str_empty_then_bare, empty_str_row, arr_schema)
                ->Type(),
            TypeTag::kFunctionCallExp);
  const Expression bare_then_str_empty =
      FunctionCallExp("array_concat", {untyped_empty_arr, empty_str_arr});
  EXPECT_EQ(expect_eval_parity(bare_then_str_empty, empty_str_row, arr_schema)
                ->Type(),
            TypeTag::kFunctionCallExp);
  expect_eval_parity(
      BinaryExpressionExp(str_empty_then_bare, BinaryOperation::kEquals,
                          empty_str_arr),
      empty_str_row, arr_schema);
  expect_eval_parity(BinaryExpressionExp(bare_then_str_empty,
                                         BinaryOperation::kEquals, empty_arr),
                     empty_str_row, arr_schema);
  const Expression bare_then_i64_empty =
      FunctionCallExp("array_concat", {untyped_empty_arr, empty_arr});
  const Expression bare_then_i64_rw =
      expect_eval_parity(bare_then_i64_empty, empty_str_row, arr_schema);
  ASSERT_EQ(bare_then_i64_rw->Type(), TypeTag::kArrayExp);
  EXPECT_EQ(bare_then_i64_rw->AsArrayExpression().ElementSqlType(), "INT64");
  const Expression i64_then_bare_rw = expect_eval_parity(
      FunctionCallExp("array_concat", {arr1, untyped_empty_arr}), empty_str_row,
      arr_schema);
  ASSERT_EQ(i64_then_bare_rw->Type(), TypeTag::kArrayExp);
  EXPECT_EQ(i64_then_bare_rw->AsArrayExpression().Elements().size(), 2);
  EXPECT_EQ(i64_then_bare_rw->AsArrayExpression().ElementSqlType(), "INT64");
  expect_eval_parity(FunctionCallExp("array_concat", {arr1, empty_str_arr}),
                     empty_str_row, arr_schema);
  expect_eval_parity(FunctionCallExp("array_concat", {ConstantValueExp(Value()),
                                                      untyped_empty_arr}),
                     empty_str_row, arr_schema);
  expect_eval_parity(
      FunctionCallExp("array_concat",
                      {untyped_empty_arr, ConstantValueExp(Value())}),
      empty_str_row, arr_schema);

  // R2-P1-1: non-empty ArrayExpression with empty ElementSqlType().
  const Schema mixed_schema(
      "m", {Column("i", ValueType::kInt64), Column("j", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  const ExpressionRewriter mixed_rewriter(ExpressionRuleSet::Default());
  const Row mixed_row(
      {Value(int64_t{42}), Value(1.5), Value(std::string("hi"))});
  const Expression untyped_col_i =
      ArrayExpressionExp({ColumnValueExp("i")}, "");
  const Expression untyped_col_j =
      ArrayExpressionExp({ColumnValueExp("j")}, "");
  const Expression untyped_col_s =
      ArrayExpressionExp({ColumnValueExp("s")}, "");
  const Expression empty_f64_arr = ArrayExpressionExp({}, "FLOAT64");
  for (const Expression& expr : {
           FunctionCallExp("array_concat", {untyped_col_i, empty_str_arr}),
           FunctionCallExp("array_concat", {untyped_col_i, empty_f64_arr}),
           FunctionCallExp("array_concat", {empty_str_arr, untyped_col_i}),
           FunctionCallExp("array_concat", {untyped_col_s, untyped_empty_arr}),
           FunctionCallExp("array_concat", {untyped_empty_arr, untyped_col_s}),
           FunctionCallExp("array_concat", {untyped_col_i, untyped_col_j}),
           FunctionCallExp("array_concat", {untyped_col_i, untyped_col_i}),
       }) {
    const Expression rw = mixed_rewriter.Rewrite(expr);
    const StatusOr<Value> before = expr->TryEvaluate(mixed_row, mixed_schema);
    const StatusOr<Value> after = rw->TryEvaluate(mixed_row, mixed_schema);
    ASSERT_EQ(after.HasValue(), before.HasValue()) << expr->ToString();
    if (before.HasValue()) {
      EXPECT_EQ(after.Value(), before.Value()) << expr->ToString();
      EXPECT_EQ(after.Value().ArrayElementSqlType(),
                before.Value().ArrayElementSqlType())
          << expr->ToString();
    }
  }

  // Nested ARRAY_CONCAT with bare [] and typed empty arrays.
  for (const Expression& expr : {
           FunctionCallExp(
               "array_concat",
               {FunctionCallExp("array_concat", {untyped_empty_arr, a}),
                empty_str_arr}),
           FunctionCallExp("array_concat",
                           {FunctionCallExp("array_concat",
                                            {empty_str_arr, untyped_empty_arr}),
                            a}),
           FunctionCallExp(
               "array_concat",
               {untyped_empty_arr,
                FunctionCallExp("array_concat", {empty_str_arr, a})}),
       }) {
    for (const Row& row : {empty_str_row, empty_i64_row, nonempty_str_row,
                           nonempty_i64_row, null_arr_row}) {
      expect_eval_parity(expr, row, arr_schema);
    }
  }

  // R2-P2-13: leading/trailing whitespace in CastExpression::TargetTypeName()
  // does not match CastExpression::ParseType / TryCastValueCore.
  const Expression ws_leading_cast = CastExpressionExp(a, " ARRAY<STRING>");
  const Expression ws_trailing_cast = CastExpressionExp(a, "ARRAY<STRING> ");
  EXPECT_EQ(typed_rewriter
                .Rewrite(FunctionCallExp("array_concat",
                                         {empty_str_arr, ws_leading_cast}))
                ->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(typed_rewriter
                .Rewrite(FunctionCallExp("array_concat",
                                         {empty_str_arr, ws_trailing_cast}))
                ->Type(),
            TypeTag::kFunctionCallExp);

  // array_flatten([[1, 2], [3, 4]]) -> [1, 2, 3, 4]
  Expression nested_array = ArrayExpressionExp({arr1, arr2}, "ARRAY<INT64>");
  Expression flatten = FunctionCallExp("array_flatten", {nested_array});
  Expression rewritten_flatten = rewriter.Rewrite(flatten);
  ASSERT_EQ(rewritten_flatten->Type(), TypeTag::kArrayExp);
  EXPECT_EQ(rewritten_flatten->AsArrayExpression().Elements().size(), 4);

  // array_flatten([]) -> []
  Expression flatten_empty = FunctionCallExp("array_flatten", {empty_arr});
  Expression rewritten_flatten_empty = rewriter.Rewrite(flatten_empty);
  ASSERT_EQ(rewritten_flatten_empty->Type(), TypeTag::kArrayExp);
  EXPECT_TRUE(rewritten_flatten_empty->AsArrayExpression().Elements().empty());
}

TEST(ExpressionRewriteTest, DatetimeAndStringFoldExtent) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  // DATE_ADD(DATE '2026-08-27', INTERVAL 3 DAY) -> DATE '2026-08-30'
  Expression date_val = ConstantValueExp(Value(std::string("2026-08-27")));
  Expression interval_3d = IntervalExpressionExp(3, "DAY");
  Expression date_add = FunctionCallExp("date_add", {date_val, interval_3d});
  Expression rewritten_date_add = rewriter.Rewrite(date_add);
  ASSERT_EQ(rewritten_date_add->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_date_add->AsConstantValue().GetValue(),
            Value(std::string("2026-08-30")));

  // DATE_SUB(DATE '2026-08-27', INTERVAL 2 DAY) -> DATE '2026-08-25'
  Expression interval_2d = IntervalExpressionExp(2, "DAY");
  Expression date_sub = FunctionCallExp("date_sub", {date_val, interval_2d});
  Expression rewritten_date_sub = rewriter.Rewrite(date_sub);
  ASSERT_EQ(rewritten_date_sub->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_date_sub->AsConstantValue().GetValue(),
            Value(std::string("2026-08-25")));

  // SUBSTRING('Hello World', 1, 5) -> 'Hello'
  Expression str_hello_world =
      ConstantValueExp(Value(std::string("Hello World")));
  Expression substr = FunctionCallExp(
      "substring", {str_hello_world, ConstantValueExp(Value(int64_t{1})),
                    ConstantValueExp(Value(int64_t{5}))});
  Expression rewritten_substr = rewriter.Rewrite(substr);
  ASSERT_EQ(rewritten_substr->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_substr->AsConstantValue().GetValue(),
            Value(std::string("Hello")));

  // INSTR('abcdef', 'cd') -> 3
  Expression instr =
      FunctionCallExp("instr", {ConstantValueExp(Value(std::string("abcdef"))),
                                ConstantValueExp(Value(std::string("cd")))});
  Expression rewritten_instr = rewriter.Rewrite(instr);
  ASSERT_EQ(rewritten_instr->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_instr->AsConstantValue().GetValue(), Value(int64_t{3}));

  // LPAD('42', 5, '0') -> '00042'
  Expression lpad =
      FunctionCallExp("lpad", {ConstantValueExp(Value(std::string("42"))),
                               ConstantValueExp(Value(int64_t{5})),
                               ConstantValueExp(Value(std::string("0")))});
  Expression rewritten_lpad = rewriter.Rewrite(lpad);
  ASSERT_EQ(rewritten_lpad->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_lpad->AsConstantValue().GetValue(),
            Value(std::string("00042")));

  // RPAD('hi', 5, '!') -> 'hi!!!'
  Expression rpad =
      FunctionCallExp("rpad", {ConstantValueExp(Value(std::string("hi"))),
                               ConstantValueExp(Value(int64_t{5})),
                               ConstantValueExp(Value(std::string("!")))});
  Expression rewritten_rpad = rewriter.Rewrite(rpad);
  ASSERT_EQ(rewritten_rpad->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_rpad->AsConstantValue().GetValue(),
            Value(std::string("hi!!!")));

  // CONCAT('foo', 'bar', 'baz') -> 'foobarbaz'
  Expression concat =
      FunctionCallExp("concat", {ConstantValueExp(Value(std::string("foo"))),
                                 ConstantValueExp(Value(std::string("bar"))),
                                 ConstantValueExp(Value(std::string("baz")))});
  Expression rewritten_concat = rewriter.Rewrite(concat);
  ASSERT_EQ(rewritten_concat->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_concat->AsConstantValue().GetValue(),
            Value(std::string("foobarbaz")));

  // LENGTH('tinylamb') -> 8
  Expression len = FunctionCallExp(
      "length", {ConstantValueExp(Value(std::string("tinylamb")))});
  Expression rewritten_len = rewriter.Rewrite(len);
  ASSERT_EQ(rewritten_len->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_len->AsConstantValue().GetValue(), Value(int64_t{8}));
}

TEST(ExpressionRewriteTest, CoalesceAndNullifSimplification) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  Expression x = ColumnValueExp("x");
  Expression y = ColumnValueExp("y");
  Expression null_val = ConstantValueExp(Value());
  Expression const_42 = ConstantValueExp(Value(int64_t{42}));
  Expression const_99 = ConstantValueExp(Value(int64_t{99}));

  // An unbound trailing column can determine the common type.
  Expression c1 = FunctionCallExp("coalesce", {null_val, const_42, x});
  Expression rewritten_c1 = rewriter.Rewrite(c1);
  ASSERT_EQ(rewritten_c1->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_c1->AsFunctionCallExpression().Args(),
            (std::vector<Expression>{const_42, x}));

  Expression c2 = FunctionCallExp("coalesce", {x, const_42, y});
  EXPECT_EQ(rewriter.Rewrite(c2)->AsFunctionCallExpression().Args(),
            c2->AsFunctionCallExpression().Args());

  // COALESCE(x, y, NULL) -> COALESCE(x, y) (trailing NULL eliminated)
  Expression c3 = FunctionCallExp("coalesce", {x, y, null_val});
  Expression rewritten_c3 = rewriter.Rewrite(c3);
  ASSERT_EQ(rewritten_c3->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_c3->AsFunctionCallExpression().Args().size(), 2);

  // COALESCE(x, NULL) -> x (single non-null arg remaining)
  Expression c4 = FunctionCallExp("coalesce", {x, null_val});
  Expression rewritten_c4 = rewriter.Rewrite(c4);
  EXPECT_EQ(rewritten_c4->Type(), TypeTag::kColumnValue);

  // COALESCE(NULL, NULL) -> NULL
  Expression c5 = FunctionCallExp("coalesce", {null_val, null_val});
  Expression rewritten_c5 = rewriter.Rewrite(c5);
  ASSERT_EQ(rewritten_c5->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(rewritten_c5->AsConstantValue().GetValue().IsNull());

  // NULLIF(x, x) stays a call for an unresolved column: without a schema the
  // rewriter cannot prove x is not DOUBLE, and NaN = NaN is false in SQL.
  Expression n1 = FunctionCallExp("nullif", {x, x});
  Expression rewritten_n1 = rewriter.Rewrite(n1);
  EXPECT_EQ(rewritten_n1->Type(), TypeTag::kFunctionCallExp);

  // NULLIF(42, 42) -> NULL (preserving INT64 static type)
  Expression n2 = FunctionCallExp("nullif", {const_42, const_42});
  Expression rewritten_n2 = rewriter.Rewrite(n2);
  EXPECT_TRUE(rewritten_n2->Evaluate(Row(), Schema()).IsNull());
  EXPECT_EQ(rewritten_n2->ResultType(Schema()).GetType(), TypeTag::kBigInt);

  // NULLIF(42, 99) -> 42
  Expression n3 = FunctionCallExp("nullif", {const_42, const_99});
  Expression rewritten_n3 = rewriter.Rewrite(n3);
  ASSERT_EQ(rewritten_n3->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten_n3->AsConstantValue().GetValue(), Value(int64_t{42}));

  // NULLIF(x, NULL) -> x
  Expression n4 = FunctionCallExp("nullif", {x, null_val});
  Expression rewritten_n4 = rewriter.Rewrite(n4);
  EXPECT_EQ(rewritten_n4->Type(), TypeTag::kColumnValue);

  // NULLIF with != 2 arguments must not be rewritten to NULL or collapsed
  Expression n5 = FunctionCallExp("nullif", {x, x, x});
  Expression rewritten_n5 = rewriter.Rewrite(n5);
  EXPECT_EQ(rewritten_n5->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_n5->AsFunctionCallExpression().Args().size(), 3U);

  // NULLIF(1, 1.0) -> NULL (preserving INT64 static type)
  Expression n_mixed = FunctionCallExp(
      "nullif",
      {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value(1.0))});
  Expression rewritten_n_mixed = rewriter.Rewrite(n_mixed);
  EXPECT_TRUE(rewritten_n_mixed->Evaluate(Row(), Schema()).IsNull());
  EXPECT_EQ(rewritten_n_mixed->ResultType(Schema()).GetType(),
            TypeTag::kBigInt);

  // NULLIF(NaN, NaN) -> NaN (not NULL because NaN = NaN is false)
  Expression const_nan =
      ConstantValueExp(Value(std::numeric_limits<double>::quiet_NaN()));
  Expression n_nan = FunctionCallExp("nullif", {const_nan, const_nan});
  Expression rewritten_n_nan = rewriter.Rewrite(n_nan);
  ASSERT_EQ(rewritten_n_nan->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(std::isnan(
      rewritten_n_nan->AsConstantValue().GetValue().value.double_value));

  // NULLIF(CAST(x AS FLOAT64), CAST(x AS FLOAT64)) must NOT fold to NULL
  Expression cast_x = CastExpressionExp(x, "FLOAT64");
  Expression n_cast = FunctionCallExp("nullif", {cast_x, cast_x});
  Expression rewritten_n_cast = rewriter.Rewrite(n_cast);
  EXPECT_NE(rewritten_n_cast->Type(), TypeTag::kConstantValue);
  // Volatile first argument to NULLIF must not be lowered to CASE (duplicating
  // evaluations)
  Expression rand_fn = FunctionCallExp("rand", {});
  Expression n_rand =
      FunctionCallExp("nullif", {rand_fn, ConstantValueExp(Value(0.5))});
  Expression rewritten_n_rand = rewriter.Rewrite(n_rand);
  EXPECT_EQ(rewritten_n_rand->Type(), TypeTag::kFunctionCallExp);

  // Statically non-double, non-throwing expressions fold to NULL (preserving
  // INT64 static type)
  Expression len_s =
      FunctionCallExp("length", {ConstantValueExp(Value("hello"))});
  Expression n_len = FunctionCallExp("nullif", {len_s, len_s});
  Expression rewritten_n_len = rewriter.Rewrite(n_len);
  EXPECT_TRUE(rewritten_n_len->Evaluate(Row(), Schema()).IsNull());
  EXPECT_EQ(rewritten_n_len->ResultType(Schema()).GetType(), TypeTag::kBigInt);
}

TEST(ExpressionRewriteTest, NullComparisonFoldsToUnknownNotIsNull) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  // PRODUCTION BUG (fixed): `x = NULL` was rewritten to `x IS NULL`, which
  // turned three-valued logic into two-valued: WHERE x = NULL returned the
  // rows whose x IS NULL instead of no rows at all.
  const Row row_i5({Value(int64_t{5})});
  const Row row_null({Value()});
  const Schema schema("s", {Column("i", ValueType::kInt64)});

  const Expression eq_null = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kEquals, ConstantValueExp(Value()));
  const Expression rewritten_eq = rewriter.Rewrite(eq_null);
  // The rewritten tree must agree with the raw AST for every input.
  EXPECT_EQ(rewritten_eq->Evaluate(row_i5, schema),
            eq_null->Evaluate(row_i5, schema));
  EXPECT_EQ(rewritten_eq->Evaluate(row_null, schema),
            eq_null->Evaluate(row_null, schema));
  EXPECT_TRUE(rewritten_eq->Evaluate(row_i5, schema).IsNull());
  EXPECT_TRUE(rewritten_eq->Evaluate(row_null, schema).IsNull());

  const Expression ne_null =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value()));
  const Expression rewritten_ne = rewriter.Rewrite(ne_null);
  EXPECT_TRUE(rewritten_ne->Evaluate(row_i5, schema).IsNull());
  EXPECT_TRUE(rewritten_ne->Evaluate(row_null, schema).IsNull());
}

TEST(ExpressionRewriteTest, DivisionByZeroConstantStaysRuntimeError) {
  // PRODUCTION BUG (fixed): `5 / 0` folded to NULL, silently swallowing the
  // "division by zero" error the AST evaluation raises.
  const Expression div_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{5})), BinaryOperation::kDivide,
      ConstantValueExp(Value(int64_t{0})));
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(div_zero);
  const Row row({});
  const Schema schema;
  EXPECT_THROW(
      static_cast<void>(std::ignore = rewritten->Evaluate(row, schema)),
      std::runtime_error);
}

TEST(ExpressionRewriteTest, BooleanPredicateEqualityInvertsExactComplement) {
  // PRODUCTION BUG (fixed): `(i IS FALSE) = 0` was rewritten to
  // `i IS NOT TRUE` (the wrong complement) and non-0/1 constants (e.g. 5)
  // also inverted the predicate.
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Schema schema("s", {Column("i", ValueType::kInt64)});
  const Row zero({Value(int64_t{0})});
  const Row one({Value(int64_t{1})});

  struct Case {
    UnaryOperation pred;
    int64_t constant;
    bool truthy_zero_i;
    bool truthy_one_i;
  };
  // For i = 0: IS TRUE=0, IS NOT TRUE=1, IS FALSE=1, IS NOT FALSE=0.
  // After `pred = 0` the result must be the negation of pred.
  const std::vector<std::pair<UnaryOperation, UnaryOperation>> complements = {
      {UnaryOperation::kIsTrue, UnaryOperation::kIsNotTrue},
      {UnaryOperation::kIsNotTrue, UnaryOperation::kIsTrue},
      {UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse},
      {UnaryOperation::kIsNotFalse, UnaryOperation::kIsFalse}};
  for (const auto& [pred, complement] : complements) {
    const Expression eq_zero = BinaryExpressionExp(
        UnaryExpressionExp(ColumnValueExp("i"), pred), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{0})));
    const Expression rewritten = rewriter.Rewrite(eq_zero);
    ASSERT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
    EXPECT_EQ(rewritten->AsUnaryExpression().Op(), complement);
    // The rewritten tree must evaluate identically to the original.
    EXPECT_EQ(rewritten->Evaluate(zero, schema),
              eq_zero->Evaluate(zero, schema));
    EXPECT_EQ(rewritten->Evaluate(one, schema), eq_zero->Evaluate(one, schema));
  }

  // Non-boolean constants must not rewrite at all.
  const Expression eq_five = BinaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kIsTrue),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{5})));
  Expression rewritten_five = rewriter.Rewrite(eq_five);
  // Rewriting to a NULL constant is fine (x = 5 with IS TRUE -> UNKNOWN);
  // it must merely agree with the original evaluation.
  EXPECT_EQ(rewritten_five->Evaluate(zero, schema),
            eq_five->Evaluate(zero, schema));
  EXPECT_EQ(rewritten_five->Evaluate(one, schema),
            eq_five->Evaluate(one, schema));
}

TEST(ExpressionRewriteTest, IsNullOfIsNotFalsePreservesBoolDomainError) {
  // Fuzz-found (expression_fuzzer): TryResolveSchemaBoundNonThrowingType
  // previously treated any INT64 column as non-throwing for IS [NOT]
  // TRUE/FALSE, letting IS NULL(IS NULL(IS NOT FALSE col_i)) fold away the
  // "IS FALSE requires a BOOL operand" error when col_i is outside {0, 1}.
  const Schema schema("s", {Column("i", ValueType::kInt64)});
  const Expression expr = UnaryExpressionExp(
      UnaryExpressionExp(
          UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kIsNotFalse),
          UnaryOperation::kIsNull),
      UnaryOperation::kIsNull);
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);
  const Row non_bool({Value(int64_t{42})});
  EXPECT_FALSE(expr->TryEvaluate(non_bool, schema).HasValue());
  EXPECT_FALSE(rewritten->TryEvaluate(non_bool, schema).HasValue());
}

TEST(ExpressionRewriteTest, PredicatePushdownCaseRefusesTypeSensitiveUnaryOps) {
  // Fuzz-found (expression_fuzzer): pushing unary `-` or `IS NOT FALSE` inside
  // a mixed INT64/DOUBLE CASE bypassed CoerceCaseBranch's INT64 -> DOUBLE
  // promotion, turning a throwing DOUBLE operand into a valid BOOL INT64 `1`.
  const Schema schema(
      "s", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const Expression case_expr = CaseExpressionExp(
      {{ColumnValueExp("i"), ColumnValueExp("i")}}, ColumnValueExp("d"));
  const Expression expr =
      UnaryExpressionExp(UnaryExpressionExp(case_expr, UnaryOperation::kMinus),
                         UnaryOperation::kIsNotFalse);
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);
  const Row row({Value(int64_t{-1}), Value(1.5)});
  EXPECT_FALSE(expr->TryEvaluate(row, schema).HasValue());
  EXPECT_FALSE(rewritten->TryEvaluate(row, schema).HasValue());
}

TEST(ExpressionRewriteTest, LikeEqualityRefusesTimestampShapedPattern) {
  // With native temporal types (U3), `=` on plain VARCHAR uses pure byte
  // order matching LIKE, so timestamp-shaped plain VARCHAR patterns rewrite
  // to `=`.
  Schema schema("t", {Column("note", ValueType::kVarChar)});
  auto rewrite = [&schema](const Expression& expression) {
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&schema);
    return rewriter.Rewrite(expression);
  };
  Expression note = ColumnValueExp("note");

  Expression like_plain = BinaryExpressionExp(note, BinaryOperation::kLike,
                                              ConstantValueExp(Value("abc")));
  Expression rewritten_plain = rewrite(like_plain);
  ASSERT_EQ(rewritten_plain->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_plain->AsBinaryExpression().Op(),
            BinaryOperation::kEquals);

  Expression like_timestamp =
      BinaryExpressionExp(note, BinaryOperation::kLike,
                          ConstantValueExp(Value("2020-01-01T12:00:00")));
  Expression rewritten_ts = rewrite(like_timestamp);
  ASSERT_EQ(rewritten_ts->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_ts->AsBinaryExpression().Op(), BinaryOperation::kEquals);
}

TEST(ExpressionRewriteTest, ChildRewritePreservesAggregateMetadata) {
  // SUM(x * -1 WHERE c): a rule that rewrites the child must not drop the
  // row filter (nor any other aggregate metadata).
  auto agg = std::make_shared<AggregateExpression>(
      AggregationType::kSum,
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(-1))),
      false);
  agg->SetWhereFilter(BinaryExpressionExp(ColumnValueExp("c"),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value(1))));
  agg->SetInnerLimit(7);
  agg->SetSecondaryArg(ConstantValueExp(Value("delim")));
  agg->SetIgnoreNulls(true);
  Expression aggregate(agg);

  std::vector<Expression> children = ExpressionChildren(aggregate);
  ASSERT_EQ(children.size(), 3U);
  children[0] = ColumnValueExp("y");
  Expression rebuilt = WithExpressionChildren(aggregate, children);
  ASSERT_EQ(rebuilt->Type(), TypeTag::kAggregateExp);
  const auto& rebuilt_agg = rebuilt->AsAggregateExpression();
  EXPECT_EQ(rebuilt_agg.GetType(), AggregationType::kSum);
  EXPECT_TRUE(rebuilt_agg.WhereFilter());
  EXPECT_EQ(rebuilt_agg.WhereFilter()->ToString(),
            agg->WhereFilter()->ToString());
  EXPECT_TRUE(rebuilt_agg.InnerLimit().has_value());
  EXPECT_EQ(rebuilt_agg.InnerLimit().value_or(size_t{0}), 7U);
  EXPECT_TRUE(rebuilt_agg.SecondaryArg());
  EXPECT_TRUE(rebuilt_agg.IgnoreNulls());
}

TEST(ExpressionRewriteTest, CanonicalizeBooleanKeepsBooleanExpression) {
  const Expression and_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAnd, ColumnValueExp("b"));
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default())
          .Rewrite(BinaryExpressionExp(and_expr, BinaryOperation::kEquals,
                                       ConstantValueExp(Value(1))));
  EXPECT_EQ(rewritten->ToString(), and_expr->ToString());
}

TEST(ExpressionRewriteTest, CanonicalizeBooleanComplementsFalseComparison) {
  const Schema schema("t", {BooleanColumn("a"), BooleanColumn("b")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const Expression or_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kOr, ColumnValueExp("b"));
  const Expression rewritten =
      rewriter.Rewrite(BinaryExpressionExp(or_expr, BinaryOperation::kEquals,
                                           ConstantValueExp(Value(0))),
                       RewriteContext::kPredicate);
  // = FALSE complements (NOT (a OR b)), and De Morgan then pushes the NOT
  // to (NOT a) AND (NOT b). Either shape proves the comparison folded.
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kAnd);
}

TEST(ExpressionRewriteTest, CanonicalizeBooleanRejectsNonBooleanColumn) {
  const Expression expression =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
  // An integer column is not boolean-valued: `x = 1` keeps its comparison
  // semantics (x = 5 must stay FALSE, not truthy).
  EXPECT_EQ(rewritten->ToString(), expression->ToString());
}

TEST(ExpressionRewriteTest, DistributeOrOverAndBudgeted) {
  const Schema schema(
      "t", {BooleanColumn("x"), BooleanColumn("y"), BooleanColumn("z")});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const Expression distributed = rewriter.Rewrite(BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAnd,
                          ColumnValueExp("y")),
      BinaryOperation::kOr, ColumnValueExp("z")));
  // (x AND y) OR z -> (x OR z) AND (y OR z).
  ASSERT_EQ(distributed->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(distributed->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  EXPECT_EQ(distributed->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(distributed->AsBinaryExpression().Right()->Type(),
            TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest,
     DistributeOrOverAndRejectsOrOperandAndAstNodeBlowup) {
  const Schema schema(
      "t", {BooleanColumn("a"), BooleanColumn("b"), BooleanColumn("c"),
            BooleanColumn("d"), BooleanColumn("e"), BooleanColumn("f"),
            Column("k", ValueType::kInt64)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  auto col = [](const char* n) { return ColumnValueExp(n); };
  auto land = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BinaryOperation::kAnd,
                               std::move(r));
  };
  auto lor = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BinaryOperation::kOr,
                               std::move(r));
  };
  auto eq = [&](const char* n, int64_t v) {
    return BinaryExpressionExp(col(n), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };

  // Multi-arm OR operand must not be distributed across AND (R2-P0-1).
  const Expression simple_or_arm =
      lor(land(col("a"), col("b")), lor(col("c"), col("d")));
  const Expression dnf3_left =
      lor(lor(land(col("a"), col("b")), land(col("c"), col("d"))),
          land(col("e"), col("f")));
  const Expression dnf3_right =
      lor(land(col("a"), col("b")),
          lor(land(col("c"), col("d")), land(col("e"), col("f"))));

  // Oversized single non-OR operand (IN list > operand node cap).
  std::vector<Expression> big_in_items;
  for (int64_t i = 0; i < 15; ++i) {
    big_in_items.push_back(ConstantValueExp(Value(i)));
  }
  const Expression big_in = InExpressionExp(col("k"), std::move(big_in_items));
  const Expression big_in_or_and = lor(land(col("a"), col("b")), big_in);

  // Result AST cap: 4-conjunct AND with 8-node IN operand (32 + 3 * 9 = 59 >
  // 48).
  std::vector<Expression> mid_in_items;
  for (int64_t i = 0; i < 6; ++i) {
    mid_in_items.push_back(ConstantValueExp(Value(i)));
  }
  const Expression mid_in = InExpressionExp(col("k"), std::move(mid_in_items));
  const Expression wide_and =
      land(land(lor(col("a"), eq("k", 10)), lor(col("b"), eq("k", 20))),
           land(lor(col("c"), eq("k", 30)), lor(col("d"), eq("k", 40))));
  const Expression wide_or_mid = lor(wide_and, mid_in);

  for (const Expression& expr :
       {simple_or_arm, dnf3_left, dnf3_right, big_in_or_and, wide_or_mid}) {
    const Expression out = rewriter.Rewrite(expr, RewriteContext::kValue);
    ASSERT_EQ(out->Type(), TypeTag::kBinaryExp) << out->ToString();
    EXPECT_EQ(out->AsBinaryExpression().Op(), BinaryOperation::kOr)
        << out->ToString();
  }

  // Verify 3VL parity across representative rows.
  const std::vector<Row> rows = {
      Row({Value(), Value(int64_t{0}), Value(int64_t{0}), Value(int64_t{1}),
           Value(int64_t{1}), Value(), Value(int64_t{5})}),
      Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{0}),
           Value(int64_t{0}), Value(int64_t{0}), Value(int64_t{0}),
           Value(int64_t{100})}),
      Row({Value(int64_t{0}), Value(int64_t{0}), Value(int64_t{0}),
           Value(int64_t{0}), Value(int64_t{0}), Value(int64_t{0}),
           Value(int64_t{999})}),
  };
  for (const Expression& expr :
       {simple_or_arm, dnf3_left, dnf3_right, big_in_or_and, wide_or_mid}) {
    const Expression out = rewriter.Rewrite(expr, RewriteContext::kPredicate);
    for (const Row& row : rows) {
      const auto expected = expr->TryEvaluate(row, schema);
      const auto actual = out->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue());
      ASSERT_TRUE(actual.HasValue());
      EXPECT_EQ(!expected.Value().IsNull() && expected.Value().Truthy(),
                !actual.Value().IsNull() && actual.Value().Truthy());
    }
  }
}
TEST(ExpressionRewriteTest, PowIdentitiesFold) {
  // pow(x, 1) -> CAST(x AS FLOAT64): value-preserving for every x including
  // NULL, and it keeps pow's declared DOUBLE result type (a bare column
  // rewrite turned `pow(int_col, 1) / 2` into integer division).
  // The base must be provably numeric, so the rewrite needs the schema.
  const Schema numeric_schema("", {Column("x", ValueType::kInt64)});
  ExpressionRewriter typed(ExpressionRuleSet::Default());
  typed.set_schema(&numeric_schema);
  const Expression to_first = typed.Rewrite(FunctionCallExp(
      "pow", {ColumnValueExp("x"), ConstantValueExp(Value(1))}));
  ASSERT_EQ(to_first->Type(), TypeTag::kCastExp);
  EXPECT_EQ(to_first->AsCastExpression().Child()->ToString(),
            ColumnValueExp("x")->ToString());
  // pow(x, 0) is NOT folded: the evaluator returns NULL for a NULL base
  // (any NULL argument propagates), which the constant 1 would erase.
  const Expression to_one =
      ExpressionRewriter(ExpressionRuleSet::Default())
          .Rewrite(FunctionCallExp(
              "pow", {ColumnValueExp("x"), ConstantValueExp(Value(0))}));
  ASSERT_EQ(to_one->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(to_one->AsFunctionCallExpression().FuncName(), "pow");
  // Without a schema the base type is unproven (it could be a string, which
  // POW rejects but CAST would accept), so pow(x, 1) is left intact.
  const Expression untyped =
      ExpressionRewriter(ExpressionRuleSet::Default())
          .Rewrite(FunctionCallExp(
              "pow", {ColumnValueExp("x"), ConstantValueExp(Value(1))}));
  EXPECT_EQ(untyped->Type(), TypeTag::kFunctionCallExp);
}

// BitAndOrIdentities (x&x -> x, x&-1 -> x) was removed: after constant
// folding of the arguments it let __bit_and(0, 0) -> 0 erase a throw
// the original mixed-type call would raise (expr_simplify_oracle find).

TEST(ExpressionRewriteTest, BitwiseAndSafeArithmeticPreserveSemantics) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kDouble)});
  auto rewriter = ExpressionRewriter(ExpressionRuleSet::Default());

  // __bit_and(x, 0) must not collapse to 0 unconditionally because x could be
  // NULL or throwing.
  Expression bit_and_zero = FunctionCallExp(
      "__bit_and", {ColumnValueExp("x"), ConstantValueExp(Value(int64_t{0}))});
  Expression rewritten_bit = rewriter.Rewrite(bit_and_zero);
  EXPECT_EQ(rewritten_bit->Type(), TypeTag::kFunctionCallExp);
  EXPECT_TRUE(
      rewritten_bit->Evaluate(Row({Value(), Value(1.0)}), schema).IsNull());
  EXPECT_EQ(rewritten_bit->Evaluate(Row({Value(42), Value(1.0)}), schema),
            Value(int64_t{0}));

  // safe_multiply(NULL, 0) must evaluate to NULL, not 0.
  Expression safe_mul_null = FunctionCallExp(
      "safe_multiply",
      {ConstantValueExp(Value()), ConstantValueExp(Value(int64_t{0}))});
  Expression rewritten_mul = rewriter.Rewrite(safe_mul_null);
  EXPECT_TRUE(rewritten_mul->Evaluate(Row(), Schema()).IsNull());

  // Non-integer arguments to bitwise ops must return error.
  Expression invalid_bit = FunctionCallExp(
      "__bit_and",
      {ConstantValueExp(Value("foo")), ConstantValueExp(Value(int64_t{0}))});
  EXPECT_FALSE(invalid_bit->TryEvaluate(Row(), Schema()).HasValue());

  // SAFE_* suppresses only finite-input overflow; a NaN/Inf already present
  // in an input propagates through IEEE arithmetic (SAFE_ADD(NaN, 1) is NaN),
  // so constant folding must preserve it rather than collapse it to NULL.
  const double nan_val = std::numeric_limits<double>::quiet_NaN();
  const double inf_val = std::numeric_limits<double>::infinity();

  Expression safe_add_nan = FunctionCallExp(
      "safe_add",
      {ConstantValueExp(Value(nan_val)), ConstantValueExp(Value(0.0))});
  Expression rewritten_add_nan = rewriter.Rewrite(safe_add_nan);
  const Value add_nan = rewritten_add_nan->Evaluate(Row(), Schema());
  ASSERT_EQ(add_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(add_nan.value.double_value));

  Expression safe_add_inf = FunctionCallExp(
      "safe_add",
      {ConstantValueExp(Value(inf_val)), ConstantValueExp(Value(0.0))});
  Expression rewritten_add_inf = rewriter.Rewrite(safe_add_inf);
  const Value add_inf = rewritten_add_inf->Evaluate(Row(), Schema());
  ASSERT_EQ(add_inf.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(add_inf.value.double_value));
  EXPECT_GT(add_inf.value.double_value, 0);

  Expression safe_sub_nan = FunctionCallExp(
      "safe_subtract",
      {ConstantValueExp(Value(nan_val)), ConstantValueExp(Value(0.0))});
  Expression rewritten_sub_nan = rewriter.Rewrite(safe_sub_nan);
  const Value sub_nan = rewritten_sub_nan->Evaluate(Row(), Schema());
  ASSERT_EQ(sub_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(sub_nan.value.double_value));

  Expression safe_mul_nan = FunctionCallExp(
      "safe_multiply",
      {ConstantValueExp(Value(nan_val)), ConstantValueExp(Value(1.0))});
  Expression rewritten_mul_nan = rewriter.Rewrite(safe_mul_nan);
  const Value mul_nan = rewritten_mul_nan->Evaluate(Row(), Schema());
  ASSERT_EQ(mul_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(mul_nan.value.double_value));

  Expression safe_mul_inf = FunctionCallExp(
      "safe_multiply",
      {ConstantValueExp(Value(inf_val)), ConstantValueExp(Value(1.0))});
  Expression rewritten_mul_inf = rewriter.Rewrite(safe_mul_inf);
  const Value mul_inf = rewritten_mul_inf->Evaluate(Row(), Schema());
  ASSERT_EQ(mul_inf.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(mul_inf.value.double_value));
  EXPECT_GT(mul_inf.value.double_value, 0);

  // Column mixed with 0.0 must not collapse to INT64 column.
  Expression safe_add_col = FunctionCallExp(
      "safe_add", {ColumnValueExp("x"), ConstantValueExp(Value(0.0))});
  Expression rewritten_add_col = rewriter.Rewrite(safe_add_col);
  EXPECT_EQ(rewritten_add_col->ResultType(schema).GetType(), TypeTag::kDouble);

  // __bit_or with non-integer must not be rewritten.
  Expression invalid_bit_or = FunctionCallExp(
      "__bit_or",
      {ConstantValueExp(Value("foo")), ConstantValueExp(Value(int64_t{0}))});
  Expression rewritten_bit_or = rewriter.Rewrite(invalid_bit_or);
  EXPECT_FALSE(rewritten_bit_or->TryEvaluate(Row(), Schema()).HasValue());
}

TEST(ExpressionRewriteTest, VolatileExpressionsNotCollapsed) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  // greatest(GoogleSQL RAND(), RAND()) must not fold to RAND()
  Expression rand1 = FunctionCallExp("rand", {});
  Expression rand2 = FunctionCallExp("rand", {});
  Expression greatest_rand = FunctionCallExp("greatest", {rand1, rand2});
  Expression rewritten_greatest = rewriter.Rewrite(greatest_rand);
  EXPECT_EQ(rewritten_greatest->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_greatest->AsFunctionCallExpression().FuncName(),
            "greatest");

  // least(GoogleSQL RAND(), RAND()) must not fold to RAND()
  Expression least_rand = FunctionCallExp("least", {rand1, rand2});
  Expression rewritten_least = rewriter.Rewrite(least_rand);
  EXPECT_EQ(rewritten_least->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_least->AsFunctionCallExpression().FuncName(), "least");

  // coalesce(GoogleSQL RAND(), RAND()) must not fold to RAND()
  Expression coalesce_rand = FunctionCallExp("coalesce", {rand1, rand2});
  Expression rewritten_coalesce = rewriter.Rewrite(coalesce_rand);
  EXPECT_EQ(rewritten_coalesce->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_coalesce->AsFunctionCallExpression().FuncName(),
            "coalesce");

  // ifnull(GoogleSQL RAND(), RAND()) must not fold to RAND()
  Expression ifnull_rand = FunctionCallExp("ifnull", {rand1, rand2});
  Expression rewritten_ifnull = rewriter.Rewrite(ifnull_rand);
  EXPECT_EQ(rewritten_ifnull->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rewritten_ifnull->AsFunctionCallExpression().FuncName(), "ifnull");

  // nullif(uuid(), uuid()) must not fold to NULL
  Expression uuid1 = FunctionCallExp("uuid", {});
  Expression uuid2 = FunctionCallExp("uuid", {});
  Expression nullif_uuid = FunctionCallExp("nullif", {uuid1, uuid2});
  Expression rewritten_nullif = rewriter.Rewrite(nullif_uuid);
  EXPECT_NE(rewritten_nullif->Type(), TypeTag::kConstantValue);

  // uniform_case_result: CASE WHEN RAND() > 0.5 THEN 1 ELSE 1 END must preserve
  // condition
  Expression cond = BinaryExpressionExp(rand1, BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(0.5)));
  Expression case_expr =
      CaseExpressionExp({{cond, ConstantValueExp(Value(int64_t{1}))}},
                        ConstantValueExp(Value(int64_t{1})));
  Expression rewritten_case = rewriter.Rewrite(case_expr);
  EXPECT_EQ(rewritten_case->Type(), TypeTag::kCaseExp);
}

TEST(ExpressionRewriteTest, IsDistinctFromFoldConstant) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const double nan_val = std::numeric_limits<double>::quiet_NaN();

  auto fold = [&](const Value& left, BinaryOperation op, const Value& right) {
    Expression exp = BinaryExpressionExp(ConstantValueExp(left), op,
                                         ConstantValueExp(right));
    Expression rewritten = rewriter.Rewrite(exp);
    EXPECT_EQ(rewritten->Type(), TypeTag::kConstantValue);
    return rewritten->AsConstantValue().GetValue();
  };

  // 5 IS DISTINCT FROM 5.0 -> false
  EXPECT_EQ(
      fold(Value(int64_t{5}), BinaryOperation::kIsDistinctFrom, Value(5.0)),
      Value(false));
  // 5 IS NOT DISTINCT FROM 5.0 -> true
  EXPECT_EQ(
      fold(Value(int64_t{5}), BinaryOperation::kIsNotDistinctFrom, Value(5.0)),
      Value(true));

  // nan IS NOT DISTINCT FROM nan -> true
  EXPECT_EQ(
      fold(Value(nan_val), BinaryOperation::kIsNotDistinctFrom, Value(nan_val)),
      Value(true));
  // nan IS DISTINCT FROM nan -> false
  EXPECT_EQ(
      fold(Value(nan_val), BinaryOperation::kIsDistinctFrom, Value(nan_val)),
      Value(false));

  // NULL IS NOT DISTINCT FROM NULL -> true
  EXPECT_EQ(fold(Value(), BinaryOperation::kIsNotDistinctFrom, Value()),
            Value(true));
  // NULL IS DISTINCT FROM NULL -> false
  EXPECT_EQ(fold(Value(), BinaryOperation::kIsDistinctFrom, Value()),
            Value(false));

  // 1 IS DISTINCT FROM NULL -> true
  EXPECT_EQ(fold(Value(int64_t{1}), BinaryOperation::kIsDistinctFrom, Value()),
            Value(true));
}

TEST(ExpressionRewriteTest, DoubleBitwiseNegation) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  // ~(~42) -> 42
  Expression expr = UnaryExpressionExp(
      UnaryExpressionExp(ConstantValueExp(Value(int64_t{42})),
                         UnaryOperation::kBitwiseNot),
      UnaryOperation::kBitwiseNot);
  Expression rewritten = rewriter.Rewrite(expr);
  ASSERT_TRUE(rewritten);
  EXPECT_EQ(rewritten->ToString(), "42");

  // Non-numeric operand like ~(~"str") should not be reduced.
  Expression str_expr =
      UnaryExpressionExp(UnaryExpressionExp(ConstantValueExp(Value("str")),
                                            UnaryOperation::kBitwiseNot),
                         UnaryOperation::kBitwiseNot);
  Expression str_rewritten = rewriter.Rewrite(str_expr);
  ASSERT_TRUE(str_rewritten);
  EXPECT_NE(str_rewritten->ToString(), "'str'");
}

TEST(ExpressionRewriteTest, IsNullStrictWhereAndExpressionRejectsNullsWhere) {
  auto match_x = [](const ColumnName& col) { return col.name == "x"; };

  Expression col_x = ColumnValueExp("x");
  Expression col_y = ColumnValueExp("y");
  Expression add_x = BinaryExpressionExp(col_x, BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
  Expression add_y = BinaryExpressionExp(col_y, BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
  Expression func_abs = FunctionCallExp("abs", {col_x});
  Expression func_coalesce =
      FunctionCallExp("coalesce", {col_x, ConstantValueExp(Value(int64_t{0}))});

  EXPECT_TRUE(IsNullStrictWhere(col_x, match_x));
  EXPECT_FALSE(IsNullStrictWhere(col_y, match_x));
  EXPECT_TRUE(IsNullStrictWhere(add_x, match_x));
  EXPECT_FALSE(IsNullStrictWhere(add_y, match_x));
  EXPECT_TRUE(IsNullStrictWhere(func_abs, match_x));
  EXPECT_FALSE(IsNullStrictWhere(func_coalesce, match_x));

  Expression eq_x = BinaryExpressionExp(col_x, BinaryOperation::kEquals,
                                        ConstantValueExp(Value(int64_t{5})));
  Expression is_null_x = UnaryExpressionExp(col_x, UnaryOperation::kIsNull);
  Expression is_not_null_x =
      UnaryExpressionExp(col_x, UnaryOperation::kIsNotNull);
  Expression or_both =
      BinaryExpressionExp(eq_x, BinaryOperation::kOr, is_not_null_x);
  Expression or_one = BinaryExpressionExp(
      eq_x, BinaryOperation::kOr,
      BinaryExpressionExp(col_y, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));

  EXPECT_TRUE(ExpressionRejectsNullsWhere(eq_x, match_x));
  EXPECT_FALSE(ExpressionRejectsNullsWhere(is_null_x, match_x));
  EXPECT_TRUE(ExpressionRejectsNullsWhere(is_not_null_x, match_x));
  EXPECT_TRUE(ExpressionRejectsNullsWhere(or_both, match_x));
  EXPECT_FALSE(ExpressionRejectsNullsWhere(or_one, match_x));
  EXPECT_FALSE(ExpressionRejectsNullsWhere(col_x, match_x, false));
  EXPECT_TRUE(ExpressionRejectsNullsWhere(col_x, match_x, true));
}

TEST(ExpressionAuditTest, RewriteKeepsUnknownColumnTypeErrors) {
  const Schema schema(
      "s", {Column("n", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Row row({Value(1), Value("text")});
  const Expression membership =
      InExpressionExp(ColumnValueExp("n"), {ConstantValueExp(Value("abc"))});
  const Expression null_value = ConstantValueExp(Value());
  const Expression bad_boolean = BinaryExpressionExp(
      null_value, BinaryOperation::kAnd,
      BinaryExpressionExp(null_value, BinaryOperation::kOr, membership));
  const Expression division =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kDivide,
                          ConstantValueExp(Value(1)));
  for (const Expression& expression : {bad_boolean, division}) {
    SCOPED_TRACE(expression->ToString());
    const auto original = expression->TryEvaluate(row, schema);
    ASSERT_FALSE(original.HasValue());
    const auto rewritten =
        ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expression);
    EXPECT_FALSE(rewritten->TryEvaluate(row, schema).HasValue())
        << rewritten->ToString();
  }
}

TEST(ExpressionAuditTest, SyntheticJsonNodesOwnRawText) {
  auto scalar_or = json_doc::family::TryJValFromSqlValue(
      Value(int64_t{1234567890123456789}));
  ASSERT_TRUE(scalar_or.HasValue()) << scalar_or.GetStatus();
  const auto& scalar = scalar_or.Value();
  EXPECT_EQ(scalar.raw, "1234567890123456789");
  EXPECT_EQ(json_doc::LaxToString(scalar), Value("1234567890123456789"));
  std::shared_ptr<json_doc::JVal> child;
  {
    auto array_or = json_doc::family::TryJValFromSqlValue(
        Value::Array({Value(int64_t{1234567890123456789})}, "INT64"));
    ASSERT_TRUE(array_or.HasValue()) << array_or.GetStatus();
    const auto& array = array_or.Value();
    ASSERT_EQ(array.arr.size(), 1U);
    child = array.arr[0];
  }
  ASSERT_NE(child, nullptr);
  EXPECT_EQ(json_doc::LaxToString(*child), Value("1234567890123456789"));
}

TEST(ExpressionAuditTest, LaxStringPreservesBorrowedJsonNumberSpelling) {
  const char* const number = "1234567890123456789012345678901234567890.10000";
  const auto result = json_doc::family::Evaluate("lax_string", {Value(number)});
  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(), Value(number));
}

TEST(ExpressionAuditTest, JsonStringTokensRetainOnlyTheirOwnStorage) {
  constexpr size_t count = 1024;
  std::string document = "[\"x\"";
  for (size_t i = 1; i < count; ++i) {
    document += ",\"x\"";
  }
  document += ']';
  const auto root = json_doc::ParseDocument(document);
  if (!root.has_value()) {
    ADD_FAILURE() << "parsed JSON document is empty";
    return;
  }
  ASSERT_EQ(root->arr.size(), count);
  for (const auto& item : root->arr) {
    ASSERT_NE(item, nullptr);
    ASSERT_EQ(item->str, "x");
    ASSERT_LT(item->str.capacity(), 64U);
  }
}

TEST(ExpressionAuditTest, JsonPathQuotedMembersAndInvalidSuffixes) {
  const auto root = json_doc::ParseDocument(R"({"a b":[10,20]})");
  if (!root.has_value()) {
    ADD_FAILURE() << "expected valid JSON document";
    return;
  }
  for (const char* path : {"$[\"a b\"][1]", "$['a b'][1]", "$.\"a b\"[1]"}) {
    const auto* selected = json_doc::NavigateJsonPath(*root, path);
    ASSERT_NE(selected, nullptr) << path;
    EXPECT_EQ(selected->raw, "20");
  }
  for (const char* path :
       {"$['a b'][1junk]", "$['a b'][1", "$['a b'][]", "$.\"a b"}) {
    EXPECT_EQ(json_doc::NavigateJsonPath(*root, path), nullptr) << path;
  }
}

TEST(ExpressionAuditTest, JsonPathIndexesNeverWrap) {
  auto document = json_doc::ParseDocument("[1,2,3]");
  if (!document.has_value()) {
    ADD_FAILURE() << "expected valid JSON document";
    return;
  }
  for (const std::string path : {"$[4294967297]", "$[18446744073709551617]",
                                 "$[9999999999999999999999999]"}) {
    EXPECT_EQ(json_doc::NavigateJsonPath(*document, path), nullptr) << path;
  }
  EXPECT_FALSE(
      json_doc::ParsePathSegments("$[18446744073709551617]").has_value());
  EXPECT_TRUE(
      json_doc::ParsePathSegments("$[9223372036854775807]").has_value());
}

class AuditEvaluationContext final : public EvaluationContext {
 public:
  StatusOr<std::vector<Value>> RunSubquery(const SelectStatement& /*statement*/,
                                           const Row* /*outer*/) override {
    return Status::kNotExists;
  }
  [[nodiscard]] const AggregateResultMap* CurrentAggregates() const override {
    return nullptr;
  }
  Status GetOrAddFunction(std::string_view /*name*/, int /*arity*/) override {
    return Status::kSuccess;
  }
};

TEST(ExpressionAuditTest, IfErrorContextMatchesPlainPromotion) {
  AuditEvaluationContext context;
  const Schema schema("s", {Column("v", ValueType::kInt64)});
  const Row row({Value(2)});
  const auto expression = FunctionCallExp(
      "iferror", {ColumnValueExp("v"), ConstantValueExp(Value(0.5))});
  const auto plain = expression->TryEvaluate(row, schema);
  const auto scoped = expression->TryEvaluate(row, schema, context);
  ASSERT_TRUE(plain.HasValue());
  ASSERT_TRUE(scoped.HasValue());
  EXPECT_EQ(scoped.Value().type, plain.Value().type);
  EXPECT_EQ(scoped.Value(), plain.Value());
}

// T2407: the lenient parser (json_doc.hpp kMaxJsonDepth) and the strict
// validator (json_text.hpp kMaxDepth) must stop at the SAME nesting
// budget.  The parser previously descended to 512 -- twice the depth the
// validator documents as stack-safe -- so a 300-level document parsed fine
// here yet was invalid everywhere else.
TEST(JsonLenientDepthTest, ParserStopsAtValidatorBudget) {
  const std::string over_budget =
      std::string(300, '[') + "1" + std::string(300, ']');
  std::string_view in(over_budget);
  (void)json_doc::ParseJsonSimple(in);
  EXPECT_FALSE(in.empty()) << "300 > 256: parse must stop before the end";

  const std::string within_budget =
      std::string(200, '[') + "1" + std::string(200, ']');
  std::string_view in_ok(within_budget);
  (void)json_doc::ParseJsonSimple(in_ok);
  EXPECT_TRUE(in_ok.empty()) << "200 < 256: still fully parsed";
}

TEST(ExpressionRewriteTest, NotComparisonDoesNotRewriteArrayOrderedComparison) {
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const Row row({Value(int64_t{1})});
  const Expression lhs = ConstantValueExp(Value::Array({Value("l")}, ""));
  const Expression rhs =
      ConstantValueExp(Value::Array({Value(int64_t{1})}, ""));
  const Expression expr = UnaryExpressionExp(
      BinaryExpressionExp(lhs, BinaryOperation::kLessThan, rhs),
      UnaryOperation::kNot);

  const ScopedActiveRewriteSchema schema_scope(&schema);
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);

  EXPECT_EQ(rewritten->Type(), TypeTag::kUnaryExp);
  EXPECT_FALSE(expr->TryEvaluate(row, schema).HasValue());
  EXPECT_FALSE(rewritten->TryEvaluate(row, schema).HasValue());
}

TEST(ExpressionRewriteTest, CaseConstantWhenDoesNotCastMixedBranchToInt64) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble),
                            Column("col_s", ValueType::kVarChar)});
  const Row row({Value(), Value(1.0), Value("")});
  const Expression inner =
      CaseExpressionExp({{ColumnValueExp("col_d"), ColumnValueExp("col_s")},
                         {ColumnValueExp("col_i"), ColumnValueExp("col_i")}},
                        nullptr);
  const Expression outer =
      CaseExpressionExp({{ConstantValueExp(Value(int64_t{1})), inner},
                         {ColumnValueExp("col_i"), ColumnValueExp("col_i")}},
                        nullptr);

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(outer);

  EXPECT_NE(rewritten->Type(), TypeTag::kCastExp);
  ASSIGN_OR_ASSERT_FAIL(Value, expected, outer->TryEvaluate(row, schema));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(row, schema));
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest,
     UniformCaseResultDoesNotFoldSignedAndUnsignedConstants) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64)});
  const Row row({Value(std::numeric_limits<int64_t>::min())});
  const Expression signed_zero = ConstantValueExp(Value(int64_t{0}));
  const Expression unsigned_zero =
      ConstantValueExp(Value(int64_t{0}).WithUnsigned());
  const Expression case_expr = CaseExpressionExp(
      {{ColumnValueExp("col_i"), signed_zero}}, unsigned_zero);
  const Expression mod_expr = BinaryExpressionExp(
      case_expr, BinaryOperation::kModulo, ColumnValueExp("col_i"));

  const ScopedActiveRewriteSchema schema_scope(&schema);
  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(mod_expr);

  ASSIGN_OR_ASSERT_FAIL(Value, expected, mod_expr->TryEvaluate(row, schema));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(row, schema));
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest, SimplifyCasePreservesDateAndVarcharNullType) {
  const Schema schema("s", {Column("col_s", ValueType::kVarChar),
                            Column("col_t", ValueType::kDate)});
  const Row row({Value(), Value::DateFromDays(10)});
  const Expression inner_date =
      CaseExpressionExp({{ConstantValueExp(Value()), ColumnValueExp("col_t")}},
                        ConstantValueExp(Value()));
  const Expression inner_else = CaseExpressionExp(
      {{ConstantValueExp(Value()),
        ConstantValueExp(Value(std::numeric_limits<double>::infinity()))}},
      inner_date);
  const Expression outer =
      CaseExpressionExp({{ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{1}))}},
                        inner_else);

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(outer);

  ASSIGN_OR_ASSERT_FAIL(Value, expected, outer->TryEvaluate(row, schema));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(row, schema));
  EXPECT_EQ(actual.type, expected.type);
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest, XorFalseDoesNotDropCastToInt64) {
  const Expression expr = BinaryExpressionExp(
      CastExpressionExp(ConstantValueExp(Value(3.0)), "INT64"),
      BinaryOperation::kXor, ConstantValueExp(Value(false)));

  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);

  const StatusOr<Value> expected = expr->TryEvaluate(Row(), Schema());
  const StatusOr<Value> actual = rewritten->TryEvaluate(Row(), Schema());
  EXPECT_FALSE(expected.HasValue());
  EXPECT_FALSE(actual.HasValue());
  EXPECT_EQ(actual.GetStatus().GetCode(), expected.GetStatus().GetCode());
  EXPECT_EQ(actual.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(ExpressionRewriteTest,
     FoldedConstantPreservesInt64NullTypeInsideNullifAndCase) {
  const Expression expr = CaseExpressionExp(
      {{ConstantValueExp(Value(false)),
        FunctionCallExp("nullif",
                        {FunctionCallExp("least", {ConstantValueExp(Value()),
                                                   ConstantValueExp(Value(0))}),
                         ConstantValueExp(Value(2.5))})}},
      ConstantValueExp(Value(int64_t{1})));

  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);

  ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(Row(), Schema()));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(Row(), Schema()));
  EXPECT_EQ(actual.type, ValueType::kInt64);
  EXPECT_EQ(actual.type, expected.type);
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest, FoldedConstantPreservesDateNullTypeInsideCase) {
  const Schema schema("s", {Column("col_s", ValueType::kVarChar)});
  const Row row({Value()});
  const Expression is_null_s =
      UnaryExpressionExp(ColumnValueExp("col_s"), UnaryOperation::kIsNull);
  const Expression date_minus_null = BinaryExpressionExp(
      ConstantValueExp(Value::DateFromDays(10)), BinaryOperation::kSubtract,
      ConstantValueExp(Value()));
  const Expression expr = UnaryExpressionExp(
      CaseExpressionExp(
          {{is_null_s, is_null_s},
           {is_null_s,
            CastExpressionExp(ConstantValueExp(Value(0)), "DOUBLE")}},
          date_minus_null),
      UnaryOperation::kIsNotTrue);

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(expr);

  ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(row, schema));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(row, schema));
  EXPECT_EQ(actual.type, expected.type);
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest, SimplifyCasePreservesMixedInvalidType) {
  const Schema schema("s", {Column("col_t", ValueType::kDate)});
  const Expression inner = CaseExpressionExp(
      {{ConstantValueExp(Value(true)), ColumnValueExp("col_t")}},
      ConstantValueExp(Value(int64_t{42})));

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(inner);

  EXPECT_EQ(inner->ResultType(schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(rewritten->ResultType(schema).GetType(), TypeTag::kInvalid);
}

TEST(ExpressionRewriteTest,
     NotOverCaseWithDoubleBranchDoesNotPushNotIntoBranches) {
  const Schema schema("s", {Column("cond", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble)});
  const Row row({Value(int64_t{1}), Value(1.5)});
  const Expression expr = UnaryExpressionExp(
      CaseExpressionExp(
          {{ColumnValueExp("cond"), ConstantValueExp(Value(int64_t{1}))}},
          ColumnValueExp("col_d")),
      UnaryOperation::kNot);

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(expr);

  EXPECT_FALSE(expr->TryEvaluate(row, schema).HasValue());
  EXPECT_FALSE(rewritten->TryEvaluate(row, schema).HasValue());
}

TEST(ExpressionRewriteTest,
     InOverMixedDoubleIntCaseDoesNotBypassDoubleCoercion) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64),
                            Column("col_s", ValueType::kVarChar)});
  const Row row({Value(std::numeric_limits<int64_t>::max()), Value()});
  const Value u64_half =
      Value(std::numeric_limits<int64_t>::min()).WithUnsigned();
  const Expression expr = InExpressionExp(
      CaseExpressionExp(
          {{ColumnValueExp("col_s"), ConstantValueExp(Value(-1.5))},
           {ColumnValueExp("col_i"), ConstantValueExp(u64_half)}},
          nullptr),
      {ColumnValueExp("col_i")});

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression rewritten = rewriter.Rewrite(expr);

  ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(row, schema));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(row, schema));
  EXPECT_EQ(actual, expected);
  EXPECT_EQ(actual, Value(int64_t{1}));
}

TEST(ExpressionRewriteTest, CaseInAndNotCaseAndExtractWindowAndUnsignedGuards) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "s", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate),
            u_col});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const int64_t kMaxI64 = std::numeric_limits<int64_t>::max();
  const Expression mixed_case = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        ConstantValueExp(Value(kMaxI64))}},
      ConstantValueExp(Value(1.0)));
  const Expression case_in =
      InExpressionExp(mixed_case, {ConstantValueExp(Value(kMaxI64 - 1))});
  const Row r({Value(int64_t{1}), Value(1.0), Value("2024-01-01"),
               Value::Date("2024-01-01"), Value(int64_t{0}).WithUnsigned()});
  EXPECT_EQ(rewriter.Rewrite(case_in)->TryEvaluate(r, schema).MoveValue(),
            case_in->TryEvaluate(r, schema).MoveValue());

  const Expression not_case = UnaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("i"), ConstantValueExp(Value(2))}},
                        ConstantValueExp(Value(0))),
      UnaryOperation::kNot);
  EXPECT_EQ(rewriter.Rewrite(not_case)->Type(), TypeTag::kUnaryExp);

  const Expression cast_date_like = BinaryExpressionExp(
      CastExpressionExp(ColumnValueExp("s"), "DATE"), BinaryOperation::kLike,
      ConstantValueExp(Value("2024-01-01")));
  EXPECT_EQ(rewriter.Rewrite(cast_date_like)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);

  const Expression u_mul_zero =
      BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{0})));
  const auto typed_rewritten = RewriteTypedArithmetic(u_mul_zero, schema);
  EXPECT_EQ(typed_rewritten->Type(), TypeTag::kBinaryExp);

  auto make_win = [](bool ignore_nulls, const Expression& filter) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = "FIRST_VALUE";
    w->args = {ColumnValueExp("i")};
    w->respect_nulls = !ignore_nulls;
    w->ignore_nulls = ignore_nulls;
    w->where_filter = filter;
    return Expression(std::move(w));
  };
  size_t counter = 0;
  std::unordered_map<std::string, size_t> dedup;
  const Expression two_wins = BinaryExpressionExp(
      make_win(true, ConstantValueExp(Value(true))), BinaryOperation::kAdd,
      make_win(false, ConstantValueExp(Value(false))));
  const auto extracted = ExtractWindowCalls(two_wins, &counter, &dedup);
  if (!extracted.has_value()) {
    FAIL() << "expected extracted window calls";
  }
  EXPECT_EQ(extracted->second.size(), 2U);

  auto nested = std::make_shared<WindowFunctionCallExpression>();
  nested->function = "SUM";
  nested->args = {FunctionCallExp("abs", {make_win(true, nullptr)})};
  EXPECT_FALSE(ExtractWindowCalls(nested, &counter, &dedup).has_value());
}

TEST(ExpressionRewriteTest, SchemaBoundTypeAndTypedArithmeticCoverBranches) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "s", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate),
            u_col});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const std::vector<Expression> exprs = {
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kMinus),
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                          ColumnValueExp("d")),
      InExpressionExp(ColumnValueExp("i"),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))}),
      CaseExpressionExp(
          {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                                ConstantValueExp(Value(1))),
            ColumnValueExp("d")}},
          ColumnValueExp("i")),
      CastExpressionExp(ConstantValueExp(Value(int64_t{42})), "DOUBLE"),
      FunctionCallExp("extract_year", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_month",
                      {ConstantValueExp(Value::Date("2026-05-01"))}),
      FunctionCallExp("extract_day", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_quarter", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_dayofweek", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_dayofyear", {ColumnValueExp("dt")}),
      IntervalExpressionExp(int64_t{2}, "DAY"),
  };
  for (const Expression& expr : exprs) {
    EXPECT_TRUE(rewriter.Rewrite(expr) != nullptr);
  }

  for (const Expression& arith : {
           BinaryExpressionExp(
               BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                                   ConstantValueExp(Value(int64_t{5}))),
               BinaryOperation::kSubtract, ConstantValueExp(Value(int64_t{5}))),
           BinaryExpressionExp(
               BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kMultiply,
                                   ConstantValueExp(Value(int64_t{1}))),
               BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{0}))),
           BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kSubtract,
                               ColumnValueExp("i")),
       }) {
    EXPECT_TRUE(RewriteTypedArithmetic(arith, schema) != nullptr);
  }
}

TEST(ExpressionRewriteTest, DoubleNegationDoesNotDropUnsignedInt64Constant) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Schema schema("s", {Column("i", ValueType::kInt64)});
  const Row row({Value(int64_t{0})});

  Expression not_not_u4 = UnaryExpressionExp(
      UnaryExpressionExp(ConstantValueExp(Value(int64_t{4}).WithUnsigned()),
                         UnaryOperation::kNot),
      UnaryOperation::kNot);
  Expression rewritten = rewriter.Rewrite(not_not_u4);

  EXPECT_ANY_THROW((void)not_not_u4->Evaluate(row, schema));
  EXPECT_ANY_THROW((void)rewritten->Evaluate(row, schema));

  Expression not_not_u1 = UnaryExpressionExp(
      UnaryExpressionExp(ConstantValueExp(Value(int64_t{1}).WithUnsigned()),
                         UnaryOperation::kNot),
      UnaryOperation::kNot);
  Expression rewritten_u1 = rewriter.Rewrite(not_not_u1);
  const Value orig_u1 = not_not_u1->Evaluate(row, schema);
  const Value rewr_u1 = rewritten_u1->Evaluate(row, schema);
  EXPECT_EQ(orig_u1.IsUnsigned(), rewr_u1.IsUnsigned());
  EXPECT_EQ(orig_u1, rewr_u1);
}

TEST(ExpressionRewriteTest, MultiplyByDoubleNegativeOnePreservesPromotion) {
  const Schema schema(
      "s", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});

  Expression int_mul_neg_one_dbl =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(-1.0)));
  Expression rewritten_int =
      RewriteTypedArithmetic(int_mul_neg_one_dbl, schema);
  ASSERT_TRUE(rewritten_int != nullptr);
  EXPECT_EQ(rewritten_int->Type(), TypeTag::kBinaryExp);

  const Row min_row({Value(std::numeric_limits<int64_t>::min()), Value(3.5)});
  const Value orig_res = int_mul_neg_one_dbl->Evaluate(min_row, schema);
  const Value rewr_res = rewritten_int->Evaluate(min_row, schema);
  EXPECT_EQ(rewr_res.type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(rewr_res.AsDouble(), orig_res.AsDouble());

  Expression dbl_mul_neg_one_dbl =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(-1.0)));
  Expression rewritten_dbl =
      RewriteTypedArithmetic(dbl_mul_neg_one_dbl, schema);
  ASSERT_TRUE(rewritten_dbl != nullptr);
  EXPECT_EQ(rewritten_dbl->Type(), TypeTag::kUnaryExp);
}

TEST(ExpressionRewriteTest, SimplifyCaseDoesNotCastNestedDateBranchToDouble) {
  const Schema schema("s", {Column("col_d", ValueType::kDouble),
                            Column("col_t", ValueType::kDate)});
  const Row row({Value(0.0), Value::DateFromDays(1000)});

  Expression mixed_inner =
      CaseExpressionExp({{ConstantValueExp(Value::DateFromDays(-960039)),
                          ConstantValueExp(Value::DateFromDays(-826393))}},
                        ConstantValueExp(Value(int64_t{1})));
  Expression outer = CaseExpressionExp(
      {{ConstantValueExp(Value::DateFromDays(-960039)), mixed_inner},
       {ConstantValueExp(Value(int64_t{1})),
        ConstantValueExp(Value(int64_t{1}))}},
      CaseExpressionExp(
          {{ConstantValueExp(Value(int64_t{0})), ColumnValueExp("col_d")}},
          nullptr));

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  Expression rewritten = rewriter.Rewrite(outer);

  const Value orig_val = outer->Evaluate(row, schema);
  const Value rewr_val = rewritten->Evaluate(row, schema);
  EXPECT_EQ(orig_val.type, ValueType::kDate);
  EXPECT_EQ(rewr_val.type, ValueType::kDate);
  EXPECT_EQ(rewr_val, orig_val);
}

TEST(ExpressionRewriteTest, SimplifyCaseDoesNotLoseArrayTypeToInvalid) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64)});
  const Row row({Value(std::numeric_limits<int64_t>::max())});

  Expression null_case = CaseExpressionExp(
      {{ConstantValueExp(Value()), ConstantValueExp(Value())}},
      ConstantValueExp(Value()));
  Expression array_case = CaseExpressionExp(
      {{ConstantValueExp(Value()),
        ConstantValueExp(Value::Array({Value(int64_t{1})}, "INT64"))}},
      ConstantValueExp(Value()));
  Expression mid = CaseExpressionExp(
      {{null_case, array_case}},
      CaseExpressionExp(
          {{ConstantValueExp(Value()),
            ConstantValueExp(Value(std::numeric_limits<double>::infinity()))}},
          ConstantValueExp(Value())));
  Expression outer = CaseExpressionExp({{ConstantValueExp(Value()), mid}},
                                       ColumnValueExp("col_i"));

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  Expression rewritten = rewriter.Rewrite(outer);

  const Value orig_val = outer->Evaluate(row, schema);
  const Value rewr_val = rewritten->Evaluate(row, schema);
  EXPECT_EQ(orig_val.type, ValueType::kInt64);
  EXPECT_EQ(rewr_val.type, ValueType::kInt64);
  EXPECT_EQ(rewr_val.AsInt64(), std::numeric_limits<int64_t>::max());
}

TEST(ExpressionRewriteTest, DoubleNegationRefusesNonBooleanCoalesce) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Schema schema("s", {Column("i", ValueType::kInt64)});
  const Row row({Value(int64_t{0})});

  Expression coal = FunctionCallExp(
      "coalesce", {CastExpressionExp(ConstantValueExp(Value()), "INT64"),
                   ConstantValueExp(Value(int64_t{2}))});
  Expression expr = UnaryExpressionExp(
      UnaryExpressionExp(coal, UnaryOperation::kNot), UnaryOperation::kNot);
  Expression rewritten = rewriter.Rewrite(expr);

  EXPECT_ANY_THROW((void)expr->Evaluate(row, schema));
  EXPECT_ANY_THROW((void)rewritten->Evaluate(row, schema));
}

TEST(ExpressionRewriteTest, FoldFunctionFoldsCastVectorFromTextAndArray) {
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());

  const Expression from_text =
      FunctionCallExp("__cast_vector", {ConstantValueExp(Value("[42.0,1.0]")),
                                        ConstantValueExp(Value(int64_t{2}))});
  const Expression from_array = FunctionCallExp(
      "__cast_vector", {ArrayExpressionExp({ConstantValueExp(Value(42.0)),
                                            ConstantValueExp(Value(1.0))},
                                           "FLOAT64"),
                        ConstantValueExp(Value(int64_t{2}))});
  const Expression invalid_cast = FunctionCallExp(
      "__cast_vector",
      {ConstantValueExp(Value("[1.0]")), ConstantValueExp(Value(int64_t{2}))});

  const Expression folded_text = rewriter.Rewrite(from_text);
  const Expression folded_array = rewriter.Rewrite(from_array);
  const Expression unfolded_invalid = rewriter.Rewrite(invalid_cast);

  ASSERT_EQ(folded_text->Type(), TypeTag::kConstantValue);
  ASSERT_EQ(folded_array->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(folded_text->AsConstantValue().GetValue().IsVector());
  EXPECT_EQ(folded_text->AsConstantValue().GetValue(),
            folded_array->AsConstantValue().GetValue());
  EXPECT_EQ(unfolded_invalid->Type(), TypeTag::kFunctionCallExp);
}

TEST(ExpressionRewriteTest, SchemaBoundMatchingUsesAsciiCaseFolding) {
  const Schema schema("LIMIT", {Column("INSERT", ValueType::kInt64)});
  const Expression cmp = BinaryExpressionExp(
      ColumnValueExp(ColumnName("limit", "insert")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const Expression expr = BinaryExpressionExp(cmp, BinaryOperation::kAnd,
                                              ConstantValueExp(Value(false)));
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const Expression rewritten =
      rewriter.Rewrite(expr, RewriteContext::kPredicate);

  ASSERT_EQ(rewritten->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rewritten->AsConstantValue().GetValue(), Value(false));
}

TEST(ExpressionRewriteTest,
     SafeToReduceEvaluationCountMarksInLikeStartsWithAsBoolean) {
  const Schema schema("t",
                      {Column(ColumnName("t", "id"), ValueType::kInt64),
                       Column(ColumnName("t", "st"), ValueType::kVarChar)});
  const Expression id_eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "id")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const Expression in_pred = InExpressionExp(
      ColumnValueExp(ColumnName("t", "st")),
      {ConstantValueExp(Value("TN")), ConstantValueExp(Value("TX"))});
  const Expression like_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "st")), BinaryOperation::kLike,
      ConstantValueExp(Value("T%")));
  const Expression starts_pred = FunctionCallExp(
      "starts_with",
      {ColumnValueExp(ColumnName("t", "st")), ConstantValueExp(Value("T"))});

  const Expression and_in =
      BinaryExpressionExp(id_eq, BinaryOperation::kAnd, in_pred);
  const Expression and_like =
      BinaryExpressionExp(id_eq, BinaryOperation::kAnd, like_pred);
  const Expression and_starts =
      BinaryExpressionExp(id_eq, BinaryOperation::kAnd, starts_pred);
  const Expression not_in = UnaryExpressionExp(in_pred, UnaryOperation::kNot);

  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(and_in, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(and_like, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(and_starts, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(not_in, schema));
}

TEST(ExpressionRewriteTest, StaticallyNonBooleanRejectsNonBoolInt64Columns) {
  Column bool_col("b", ValueType::kInt64);
  bool_col.SetBool(true);
  const Schema schema("t", {Column("i", ValueType::kInt64), bool_col});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const Expression i = ColumnValueExp("i");
  const Expression b = ColumnValueExp("b");

  const Expression i_and_i =
      rewriter.Rewrite(BinaryExpressionExp(i, BinaryOperation::kAnd, i),
                       RewriteContext::kPredicate);
  const Expression not_not_i = rewriter.Rewrite(
      UnaryExpressionExp(UnaryExpressionExp(i, UnaryOperation::kNot),
                         UnaryOperation::kNot),
      RewriteContext::kPredicate);
  const Expression i_and_true = rewriter.Rewrite(
      BinaryExpressionExp(i, BinaryOperation::kAnd, ConstantValueExp(Value(1))),
      RewriteContext::kPredicate);
  const Expression i_xor_false = rewriter.Rewrite(
      BinaryExpressionExp(i, BinaryOperation::kXor, ConstantValueExp(Value(0))),
      RewriteContext::kPredicate);
  const Expression coal = FunctionCallExp("coalesce", {i, i});
  const Expression coal_and_coal =
      rewriter.Rewrite(BinaryExpressionExp(coal, BinaryOperation::kAnd, coal),
                       RewriteContext::kPredicate);
  const Expression b_and_b =
      rewriter.Rewrite(BinaryExpressionExp(b, BinaryOperation::kAnd, b),
                       RewriteContext::kPredicate);

  EXPECT_EQ(i_and_i->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_not_i->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(i_and_true->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(i_xor_false->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(coal_and_coal->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(b_and_b->Type(), TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, PreserveNumericIdentityFailsClosedWithoutSchema) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Expression x = ColumnValueExp("x");

  const Expression add_zero = rewriter.Rewrite(BinaryExpressionExp(
      x, BinaryOperation::kAdd, ConstantValueExp(Value(0))));
  const Expression sub_zero = rewriter.Rewrite(BinaryExpressionExp(
      x, BinaryOperation::kSubtract, ConstantValueExp(Value(0))));
  const Expression mul_one = rewriter.Rewrite(BinaryExpressionExp(
      x, BinaryOperation::kMultiply, ConstantValueExp(Value(1))));

  EXPECT_EQ(add_zero->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(sub_zero->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(mul_one->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, CanonicalizeNegativeConstantSkipsConstantLeft) {
  const ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  const Expression sub_ovf = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())),
      BinaryOperation::kSubtract, ConstantValueExp(Value(int64_t{-1})));
  const Expression add_ovf = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::min())),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{-1})));

  const Expression rewritten_sub = rewriter.Rewrite(sub_ovf);
  const Expression rewritten_add = rewriter.Rewrite(add_ovf);

  ASSERT_EQ(rewritten_sub->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_sub->AsBinaryExpression().Op(),
            BinaryOperation::kSubtract);
  ASSERT_EQ(rewritten_add->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten_add->AsBinaryExpression().Op(), BinaryOperation::kAdd);
}

TEST(ExpressionRewriteTest, FoldedConstantPreservesBytesNullType) {
  const Expression expr =
      FunctionCallExp("nullif", {ConstantValueExp(Value::Bytes("abc")),
                                 ConstantValueExp(Value::Bytes("abc"))});

  const Expression rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(expr);

  EXPECT_EQ(rewritten->ResultType(Schema()).GetType(), TypeTag::kBytes);
  ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(Row(), Schema()));
  ASSIGN_OR_ASSERT_FAIL(Value, actual, rewritten->TryEvaluate(Row(), Schema()));
  EXPECT_TRUE(actual.IsNull());
  EXPECT_EQ(actual, expected);
}

TEST(ExpressionRewriteTest, PredicateOnlyAndStartsWithToLikeAndTypeIndex) {
  EXPECT_TRUE(
      ExpressionRuleSet::Default().Contains("inner_join_not_null_inference"));
  EXPECT_FALSE(ExpressionRuleSet::DefaultValueContext().Contains(
      "inner_join_not_null_inference"));
  EXPECT_FALSE(ExpressionRuleSet::Default()
                   .CandidateIndices(TypeTag::kBinaryExp)
                   .empty());
  EXPECT_LT(ExpressionRuleSet::Default()
                .CandidateIndices(TypeTag::kFunctionCallExp)
                .size(),
            ExpressionRuleSet::Default().Rules().size());

  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {Column("s", ValueType::kVarChar), ci_col});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);

  const Expression sw = FunctionCallExp(
      "starts_with", {ColumnValueExp(ColumnName("t", "s")),
                      ConstantValueExp(Value(std::string("abc")))});
  const Expression rewritten = rewriter.Rewrite(sw);
  ASSERT_EQ(rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rewritten->AsBinaryExpression().Op(), BinaryOperation::kLike);

  const Expression sw_ci = FunctionCallExp(
      "starts_with", {ColumnValueExp(ColumnName("t", "ci")),
                      ConstantValueExp(Value(std::string("abc")))});
  const Expression rewritten_ci = rewriter.Rewrite(sw_ci);
  EXPECT_EQ(rewritten_ci->Type(), TypeTag::kFunctionCallExp);

  const Expression sw_wild = FunctionCallExp(
      "starts_with", {ColumnValueExp(ColumnName("t", "s")),
                      ConstantValueExp(Value(std::string("a%b")))});
  const Expression rewritten_wild = rewriter.Rewrite(sw_wild);
  EXPECT_EQ(rewritten_wild->Type(), TypeTag::kFunctionCallExp);

  // Predicate-only: col LIKE '%' -> col IS NOT NULL in predicate context,
  // but preserved in value context (3VL NULL != FALSE).
  const Expression like_all = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "s")), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("%"))));
  const Expression pred_rw =
      rewriter.Rewrite(like_all, RewriteContext::kPredicate);
  ASSERT_EQ(pred_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(pred_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  ExpressionRewriter val_rewriter(ExpressionRuleSet::DefaultValueContext());
  val_rewriter.set_schema(&schema);
  const Expression val_rw = val_rewriter.Rewrite(like_all);
  ASSERT_EQ(val_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(val_rw->AsBinaryExpression().Op(), BinaryOperation::kLike);

  // IS [NOT] DISTINCT FROM NULL -> IS [NOT] NULL; x IS NOT DISTINCT FROM x
  // -> 1.
  const Expression col_s = ColumnValueExp(ColumnName("t", "s"));
  const Expression ndf_null = BinaryExpressionExp(
      col_s, BinaryOperation::kIsNotDistinctFrom, ConstantValueExp(Value()));
  const Expression ndf_rw = val_rewriter.Rewrite(ndf_null);
  ASSERT_EQ(ndf_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(ndf_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNull);

  const Expression df_null = BinaryExpressionExp(
      ConstantValueExp(Value()), BinaryOperation::kIsDistinctFrom, col_s);
  const Expression df_rw = val_rewriter.Rewrite(df_null);
  ASSERT_EQ(df_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(df_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  const Expression ndf_self =
      BinaryExpressionExp(col_s, BinaryOperation::kIsNotDistinctFrom, col_s);
  const Expression ndf_self_rw = val_rewriter.Rewrite(ndf_self);
  ASSERT_EQ(ndf_self_rw->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(ndf_self_rw->AsConstantValue().GetValue(), Value(int64_t{1}));

  // LEFT(s, 3) = 'abc' and SUBSTR(s, 1, 3) = 'abc' -> s LIKE 'abc%'.
  const Expression left_eq = BinaryExpressionExp(
      FunctionCallExp("left", {col_s, ConstantValueExp(Value(int64_t{3}))}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("abc"))));
  const Expression left_rw = rewriter.Rewrite(left_eq);
  ASSERT_EQ(left_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(left_rw->AsBinaryExpression().Op(), BinaryOperation::kLike);
  EXPECT_EQ(left_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
            Value(std::string("abc%")));

  const Expression substr_eq = BinaryExpressionExp(
      ConstantValueExp(Value(std::string("xyz"))), BinaryOperation::kEquals,
      FunctionCallExp("substr", {col_s, ConstantValueExp(Value(int64_t{1})),
                                 ConstantValueExp(Value(int64_t{3}))}));
  const Expression substr_rw = rewriter.Rewrite(substr_eq);
  ASSERT_EQ(substr_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(substr_rw->AsBinaryExpression().Op(), BinaryOperation::kLike);
  EXPECT_EQ(
      substr_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("xyz%")));

  // Shorter ASCII literal (len < n) is 3VL-equivalent to s = lit; wildcard
  // literal of length n must not rewrite to LIKE.
  const Expression short_len = BinaryExpressionExp(
      FunctionCallExp("left", {col_s, ConstantValueExp(Value(int64_t{4}))}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("abc"))));
  const Expression short_len_rw = rewriter.Rewrite(short_len);
  ASSERT_EQ(short_len_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(short_len_rw->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(short_len_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);
  const Expression wild_len = BinaryExpressionExp(
      FunctionCallExp("left", {col_s, ConstantValueExp(Value(int64_t{3}))}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("a%c"))));
  const Expression wild_len_rw = rewriter.Rewrite(wild_len);
  ASSERT_EQ(wild_len_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(wild_len_rw->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(wild_len_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);

  // EXTRACT(YEAR FROM d) = 2024 -> d >= DATE '2024-01-01' AND d < DATE
  // '2025-01-01' when d is a DATE column.
  const Schema date_schema(
      "dt", {Column("d", ValueType::kDate), Column("s", ValueType::kVarChar)});
  ExpressionRewriter date_rw(ExpressionRuleSet::Default());
  date_rw.set_schema(&date_schema);
  const Expression col_d = ColumnValueExp(ColumnName("dt", "d"));
  const Expression yr_eq = BinaryExpressionExp(
      FunctionCallExp("extract_year", {col_d}), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{2024})));
  const Expression yr_eq_rw = date_rw.Rewrite(yr_eq);
  ASSERT_EQ(yr_eq_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(yr_eq_rw->AsBinaryExpression().Op(), BinaryOperation::kAnd);

  const Expression yr_gt = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{2024})), BinaryOperation::kLessThan,
      FunctionCallExp("extract_year", {col_d}));
  const Expression yr_gt_rw = date_rw.Rewrite(yr_gt);
  ASSERT_EQ(yr_gt_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(yr_gt_rw->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);
  EXPECT_EQ(
      yr_gt_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2025-01-01"));

  // Non-DATE VARCHAR column must NOT rewrite (invalid string could throw).
  const Expression str_yr = BinaryExpressionExp(
      FunctionCallExp("extract_year", {ColumnValueExp(ColumnName("dt", "s"))}),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{2024})));
  const Expression str_yr_rw = date_rw.Rewrite(str_yr);
  ASSERT_EQ(str_yr_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(str_yr_rw->AsBinaryExpression().Op(), BinaryOperation::kEquals);

  // DATE_TRUNC(d, 'MONTH') = DATE '2024-12-01' -> d >= '2024-12-01' AND d <
  // '2025-01-01'.
  const Expression dt_eq = BinaryExpressionExp(
      FunctionCallExp("date_trunc",
                      {col_d, ConstantValueExp(Value(std::string("MONTH")))}),
      BinaryOperation::kEquals, ConstantValueExp(Value::Date("2024-12-01")));
  const Expression dt_eq_rw = date_rw.Rewrite(dt_eq);
  ASSERT_EQ(dt_eq_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dt_eq_rw->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  EXPECT_EQ(dt_eq_rw->AsBinaryExpression()
                .Right()
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value::Date("2025-01-01"));

  // Non-adjacent OR equalities on same column merge across safe disjuncts.
  const Schema ab_schema(
      "ab", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  ExpressionRewriter ab_rw(ExpressionRuleSet::Default());
  ab_rw.set_schema(&ab_schema);
  const Expression col_a = ColumnValueExp(ColumnName("ab", "a"));
  const Expression col_b = ColumnValueExp(ColumnName("ab", "b"));
  const Expression non_adj = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(col_a, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kOr,
          BinaryExpressionExp(col_b, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{2})))),
      BinaryOperation::kOr,
      BinaryExpressionExp(col_a, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3}))));
  const Expression non_adj_rw = ab_rw.Rewrite(non_adj);
  ASSERT_EQ(non_adj_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(non_adj_rw->AsBinaryExpression().Op(), BinaryOperation::kOr);
  EXPECT_EQ(non_adj_rw->AsBinaryExpression().Left()->Type(), TypeTag::kInExp);

  // IN ∩ range and IN - != pruning: a IN (1, 2, 3) AND a >= 3 -> a = 3 AND ...
  const Expression in_and_ge = BinaryExpressionExp(
      InExpressionExp(col_a, {ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{2})),
                              ConstantValueExp(Value(int64_t{3}))}),
      BinaryOperation::kAnd,
      BinaryExpressionExp(col_a, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{3}))));
  const Expression in_and_ge_rw = ab_rw.Rewrite(in_and_ge);
  ASSERT_EQ(in_and_ge_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(in_and_ge_rw->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  ASSERT_EQ(in_and_ge_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(
      in_and_ge_rw->AsBinaryExpression().Left()->AsBinaryExpression().Op(),
      BinaryOperation::kEquals);
  EXPECT_EQ(in_and_ge_rw->AsBinaryExpression()
                .Left()
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value(int64_t{3}));

  const Expression in_and_neq = BinaryExpressionExp(
      InExpressionExp(col_a, {ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{2})),
                              ConstantValueExp(Value(int64_t{3}))}),
      BinaryOperation::kAnd,
      BinaryExpressionExp(col_a, BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  const Expression in_and_neq_rw = ab_rw.Rewrite(in_and_neq);
  ASSERT_EQ(in_and_neq_rw->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(in_and_neq_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kInExp);
  EXPECT_EQ(in_and_neq_rw->AsBinaryExpression()
                .Left()
                ->AsInExpression()
                .List()
                .size(),
            2U);

  // IN ∩ IN intersection: a IN (1, 2, 3) AND a IN (2, 3, 4) -> a IN (2, 3).
  const Expression in_inter = BinaryExpressionExp(
      InExpressionExp(col_a, {ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{2})),
                              ConstantValueExp(Value(int64_t{3}))}),
      BinaryOperation::kAnd,
      InExpressionExp(col_a, {ConstantValueExp(Value(int64_t{2})),
                              ConstantValueExp(Value(int64_t{3})),
                              ConstantValueExp(Value(int64_t{4}))}));
  const Expression in_inter_rw = ab_rw.Rewrite(in_inter);
  ASSERT_EQ(in_inter_rw->Type(), TypeTag::kInExp);
  EXPECT_EQ(in_inter_rw->AsInExpression().List().size(), 2U);
}

TEST(ExpressionRewriteTest, PruneInWithCompareFailsClosedOnUnsafeDomains) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("dt", ValueType::kDate), Column("s", ValueType::kVarChar),
            ci_col, Column("ts", ValueType::kTimestamp), u_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression ci = ColumnValueExp(ColumnName("t", "i"));
  const Expression cd = ColumnValueExp(ColumnName("t", "d"));
  const Expression cdt = ColumnValueExp(ColumnName("t", "dt"));
  const Expression cs = ColumnValueExp(ColumnName("t", "s"));
  const Expression cci = ColumnValueExp(ColumnName("t", "ci"));
  const Expression cts = ColumnValueExp(ColumnName("t", "ts"));
  const Expression cu = ColumnValueExp(ColumnName("t", "u"));

  const Expression mixed_in = BinaryExpressionExp(
      InExpressionExp(ci, {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{2}))}),
      BinaryOperation::kAnd,
      InExpressionExp(ci, {ConstantValueExp(Value(1.0)),
                           ConstantValueExp(Value(int64_t{2}))}));
  constexpr int64_t kTwo53 = int64_t{1} << 53;
  const Expression dbl_prec_in = BinaryExpressionExp(
      InExpressionExp(cd, {ConstantValueExp(Value(kTwo53 + 1)),
                           ConstantValueExp(Value(int64_t{5}))}),
      BinaryOperation::kAnd,
      InExpressionExp(cd, {ConstantValueExp(Value(kTwo53)),
                           ConstantValueExp(Value(int64_t{5}))}));
  const Expression dbl_prec_cmp = BinaryExpressionExp(
      InExpressionExp(cd, {ConstantValueExp(Value(kTwo53)),
                           ConstantValueExp(Value(int64_t{5}))}),
      BinaryOperation::kAnd,
      BinaryExpressionExp(cd, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(kTwo53 + 1))));
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const Expression dbl_nan_in = BinaryExpressionExp(
      InExpressionExp(
          cd, {ConstantValueExp(Value(qnan)), ConstantValueExp(Value(1.0))}),
      BinaryOperation::kAnd,
      InExpressionExp(
          cd, {ConstantValueExp(Value(qnan)), ConstantValueExp(Value(2.0))}));
  const Expression dbl_neg_zero = BinaryExpressionExp(
      InExpressionExp(
          cd, {ConstantValueExp(Value(-0.0)), ConstantValueExp(Value(1.0))}),
      BinaryOperation::kAnd,
      InExpressionExp(
          cd, {ConstantValueExp(Value(0.0)), ConstantValueExp(Value(2.0))}));
  const Expression date_vs_str = BinaryExpressionExp(
      InExpressionExp(cdt, {ConstantValueExp(Value::Date("2024-01-01")),
                            ConstantValueExp(Value::Date("2024-01-02"))}),
      BinaryOperation::kAnd,
      InExpressionExp(cdt, {ConstantValueExp(Value(std::string("2024-01-01"))),
                            ConstantValueExp(Value::Date("2024-01-02"))}));
  const Expression ts_text_in = BinaryExpressionExp(
      InExpressionExp(
          cs, {ConstantValueExp(Value(std::string("2024-01-01 00:00:00+00"))),
               ConstantValueExp(Value(std::string("b")))}),
      BinaryOperation::kAnd,
      InExpressionExp(
          cs, {ConstantValueExp(Value(std::string("2024-01-01T00:00:00Z"))),
               ConstantValueExp(Value(std::string("b")))}));
  const Expression ts_dom_in = BinaryExpressionExp(
      InExpressionExp(cts, {ConstantValueExp(Value(std::string("a"))),
                            ConstantValueExp(Value(std::string("b")))}),
      BinaryOperation::kAnd,
      InExpressionExp(cts, {ConstantValueExp(Value(std::string("b"))),
                            ConstantValueExp(Value(std::string("c")))}));
  const Expression ci_wrapped_in = BinaryExpressionExp(
      InExpressionExp(FunctionCallExp("trim", {cci}),
                      {ConstantValueExp(Value(std::string("a"))),
                       ConstantValueExp(Value(std::string("b")))}),
      BinaryOperation::kAnd,
      InExpressionExp(FunctionCallExp("trim", {cci}),
                      {ConstantValueExp(Value(std::string("A"))),
                       ConstantValueExp(Value(std::string("b")))}));
  const Expression null_in = BinaryExpressionExp(
      InExpressionExp(
          ci, {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value())}),
      BinaryOperation::kAnd,
      InExpressionExp(ci, {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{2}))}));
  const Expression uint_in = BinaryExpressionExp(
      InExpressionExp(cu, {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{2}))}),
      BinaryOperation::kAnd,
      InExpressionExp(cu, {ConstantValueExp(Value(int64_t{2})),
                           ConstantValueExp(Value(int64_t{3}))}));
  const Expression plain_str_in = BinaryExpressionExp(
      InExpressionExp(cs, {ConstantValueExp(Value(std::string("a"))),
                           ConstantValueExp(Value(std::string("b")))}),
      BinaryOperation::kAnd,
      InExpressionExp(cs, {ConstantValueExp(Value(std::string("b"))),
                           ConstantValueExp(Value(std::string("c")))}));
  const Expression plain_date_in = BinaryExpressionExp(
      InExpressionExp(cdt, {ConstantValueExp(Value::Date("2024-01-01")),
                            ConstantValueExp(Value::Date("2024-01-02"))}),
      BinaryOperation::kAnd,
      InExpressionExp(cdt, {ConstantValueExp(Value::Date("2024-01-02")),
                            ConstantValueExp(Value::Date("2024-01-03"))}));

  const Expression mixed_rw = rw.Rewrite(mixed_in);
  const Expression dbl_prec_in_rw = rw.Rewrite(dbl_prec_in);
  const Expression dbl_prec_cmp_rw = rw.Rewrite(dbl_prec_cmp);
  const Expression date_vs_str_rw = rw.Rewrite(date_vs_str);
  const Expression ts_text_rw = rw.Rewrite(ts_text_in);
  const Row row(
      {Value(int64_t{1}), Value(static_cast<double>(kTwo53)),
       Value::Date("2024-01-01"), Value(std::string("2024-01-01 00:00:00+00")),
       Value(std::string("a"))
           .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
       Value(std::string("a")), Value(int64_t{1}).WithUnsigned()});

  EXPECT_EQ(mixed_rw->ToString(), mixed_in->ToString());
  EXPECT_EQ(dbl_prec_in_rw->ToString(), dbl_prec_in->ToString());
  EXPECT_EQ(dbl_prec_cmp_rw->ToString(), dbl_prec_cmp->ToString());
  EXPECT_EQ(rw.Rewrite(dbl_nan_in)->ToString(), dbl_nan_in->ToString());
  EXPECT_EQ(rw.Rewrite(dbl_neg_zero)->ToString(), dbl_neg_zero->ToString());
  EXPECT_EQ(date_vs_str_rw->ToString(), date_vs_str->ToString());
  EXPECT_EQ(ts_text_rw->ToString(), "(t.s = \"b\")");
  EXPECT_EQ(rw.Rewrite(ts_dom_in)->ToString(), ts_dom_in->ToString());
  EXPECT_EQ(rw.Rewrite(ci_wrapped_in)->ToString(), ci_wrapped_in->ToString());
  EXPECT_EQ(rw.Rewrite(null_in)->ToString(), null_in->ToString());
  EXPECT_EQ(rw.Rewrite(uint_in)->ToString(), uint_in->ToString());
  for (const auto& [orig, after] :
       std::vector<std::pair<Expression, Expression>>{
           {mixed_in, mixed_rw},
           {dbl_prec_in, dbl_prec_in_rw},
           {dbl_prec_cmp, dbl_prec_cmp_rw},
           {date_vs_str, date_vs_str_rw}}) {
    ASSIGN_OR_ASSERT_FAIL(Value, expected, orig->TryEvaluate(row, schema));
    ASSIGN_OR_ASSERT_FAIL(Value, actual, after->TryEvaluate(row, schema));
    EXPECT_EQ(actual, expected);
    EXPECT_TRUE(actual.Truthy());
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Value, expected,
                          ts_text_in->TryEvaluate(row, schema));
    ASSIGN_OR_ASSERT_FAIL(Value, actual, ts_text_rw->TryEvaluate(row, schema));
    EXPECT_EQ(actual, expected);
    EXPECT_FALSE(actual.Truthy());
  }
  const Expression plain_str_rw = rw.Rewrite(plain_str_in);
  ASSERT_EQ(plain_str_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(plain_str_rw->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  const Expression plain_date_rw = rw.Rewrite(plain_date_in);
  ASSERT_EQ(plain_date_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(plain_date_rw->AsBinaryExpression().Op(), BinaryOperation::kEquals);
}

TEST(ExpressionRewriteTest, ExpressionChildrenCoversAllAggregateSlots) {
  auto agg = std::make_shared<AggregateExpression>(AggregationType::kStringAgg,
                                                   ColumnValueExp("x"), true);
  agg->SetSecondaryArg(ColumnValueExp("sep"));
  agg->SetTrailingArgs({ColumnValueExp("t1"), ColumnValueExp("t2")});
  agg->SetWhereFilter(BinaryExpressionExp(ColumnValueExp("f"),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{1}))));
  agg->SetHaving(AggregateHavingModifier::kMax, ColumnValueExp("h"));
  WindowOrderTerm ord;
  ord.expression = ColumnValueExp("o");
  ord.ascending = false;
  agg->SetInnerOrderBy({ord});
  agg->SetInnerGroupBy({ColumnValueExp("g")});
  agg->SetInnerLimit(5);
  agg->SetArrayElementSqlType("STRING");
  agg->SetIgnoreNulls(true);
  const Expression expr(agg);

  std::vector<Expression> kids = ExpressionChildren(expr);
  ASSERT_EQ(kids.size(), 8U);
  kids[0] = ColumnValueExp("x2");
  kids[1] = ColumnValueExp("sep2");
  kids[2] = ColumnValueExp("t1_2");
  kids[3] = ColumnValueExp("t2_2");
  kids[4] = ColumnValueExp("f2");
  kids[5] = ColumnValueExp("h2");
  kids[6] = ColumnValueExp("o2");
  kids[7] = ColumnValueExp("g2");
  const Expression rebuilt = WithExpressionChildren(expr, std::move(kids));

  ASSERT_EQ(rebuilt->Type(), TypeTag::kAggregateExp);
  const auto& ra = rebuilt->AsAggregateExpression();
  EXPECT_TRUE(ra.Distinct());
  EXPECT_TRUE(ra.IgnoreNulls());
  EXPECT_EQ(ra.InnerLimit(), std::optional<size_t>(5));
  EXPECT_EQ(ra.ArrayElementSqlType(), "STRING");
  EXPECT_EQ(ra.Having(), AggregateHavingModifier::kMax);
  EXPECT_EQ(ra.Child()->ToString(), ColumnValueExp("x2")->ToString());
  EXPECT_EQ(ra.SecondaryArg()->ToString(), ColumnValueExp("sep2")->ToString());
  ASSERT_EQ(ra.TrailingArgs().size(), 2U);
  EXPECT_EQ(ra.TrailingArgs()[0]->ToString(),
            ColumnValueExp("t1_2")->ToString());
  EXPECT_EQ(ra.TrailingArgs()[1]->ToString(),
            ColumnValueExp("t2_2")->ToString());
  EXPECT_EQ(ra.WhereFilter()->ToString(), ColumnValueExp("f2")->ToString());
  EXPECT_EQ(ra.HavingCondition()->ToString(), ColumnValueExp("h2")->ToString());
  ASSERT_EQ(ra.InnerOrderBy().size(), 1U);
  EXPECT_FALSE(ra.InnerOrderBy()[0].ascending);
  EXPECT_EQ(ra.InnerOrderBy()[0].expression->ToString(),
            ColumnValueExp("o2")->ToString());
  ASSERT_EQ(ra.InnerGroupBy().size(), 1U);
  EXPECT_EQ(ra.InnerGroupBy()[0]->ToString(), ColumnValueExp("g2")->ToString());
}

TEST(ExpressionRewriteTest,
     SafeToReduceAndResolveSBTypeFailClosedAndPreserveMetadata) {
  const Expression div_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
      ConstantValueExp(Value(int64_t{0})));
  const Expression add_ok = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{2})));
  const Expression arr_div_zero = ArrayExpressionExp({div_zero}, "");
  const Expression arr_ok =
      ArrayExpressionExp({ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{2}))},
                         "");
  const Expression arr_bad_typed = ArrayExpressionExp(
      {ConstantValueExp(Value(std::string("not_int")))}, "INT64");
  const Expression col_eq =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));

  Column bool_col("b", ValueType::kInt64);
  bool_col.SetBool(true);
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("t", {Column("i", ValueType::kInt64), bool_col, ci_col,
                            bin_col, Column("ts", ValueType::kTimestamp)});
  const Expression not_bool_col =
      UnaryExpressionExp(ColumnValueExp("b"), UnaryOperation::kNot);
  const Expression coll_conflict = BinaryExpressionExp(
      ColumnValueExp("ci"), BinaryOperation::kEquals, ColumnValueExp("bin"));
  const Expression json_eq = BinaryExpressionExp(
      ColumnValueExp("bin"), BinaryOperation::kEquals,
      ConstantValueExp(Value(std::string(R"({"a":1})")).WithJson()));
  const Expression ci_like =
      BinaryExpressionExp(ColumnValueExp("ci"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string("a%"))));
  const Expression arr_col_date =
      ArrayExpressionExp({ColumnValueExp("bin")}, "DATE");

  EXPECT_FALSE(SafeToReduceEvaluationCount(div_zero));
  EXPECT_FALSE(ExpressionCannotThrowForPlanner(div_zero));
  EXPECT_FALSE(SafeToReduceEvaluationCount(arr_div_zero));
  EXPECT_FALSE(SafeToReduceEvaluationCount(arr_bad_typed));
  EXPECT_FALSE(SafeToReduceEvaluationCount(col_eq));
  EXPECT_TRUE(SafeToReduceEvaluationCount(add_ok));
  EXPECT_TRUE(SafeToReduceEvaluationCount(arr_ok));
  EXPECT_TRUE(SafeToReduceEvaluationCount(ColumnValueExp("i")));

  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(div_zero, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(arr_div_zero, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(arr_bad_typed, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(arr_col_date, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(col_eq, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(not_bool_col, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(coll_conflict, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(json_eq, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(ci_like, schema));

  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression ts_like =
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string("abc"))));
  EXPECT_EQ(rw.Rewrite(ts_like)->AsBinaryExpression().Op(),
            BinaryOperation::kLike);
  const Expression ci_trim_re = FunctionCallExp(
      "regexp_contains", {FunctionCallExp("trim", {ColumnValueExp("ci")}),
                          ConstantValueExp(Value(std::string("^abc$")))});
  EXPECT_EQ(rw.Rewrite(ci_trim_re)->Type(), TypeTag::kFunctionCallExp);
  const Expression ci_like_conflict = BinaryExpressionExp(
      ColumnValueExp("ci"), BinaryOperation::kLike,
      ConstantValueExp(
          Value(std::string("%"))
              .WithCollation(static_cast<uint8_t>(Collation::kBinary))));
  EXPECT_EQ(rw.Rewrite(ci_like_conflict)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest,
     StaticTypeResolutionUnlocksRewritesWithoutWeakeningTotality) {
  using BO = BinaryOperation;
  Column nn_i("nn_i", ValueType::kInt64);
  nn_i.SetNotNull(true);
  Column nn_s("nn_s", ValueType::kVarChar);
  nn_s.SetNotNull(true);
  Column nn_d("nn_d", ValueType::kDouble);
  nn_d.SetNotNull(true);
  Column nn_dt("nn_dt", ValueType::kDate);
  nn_dt.SetNotNull(true);
  const Schema schema(
      "t",
      {nn_i, nn_s, nn_d, nn_dt, Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("s", ValueType::kVarChar),
       Column("d", ValueType::kDate), Column("ts", ValueType::kTimestamp),
       Column("x", ValueType::kDouble), Column("flag", ValueType::kInt64)});

  const Expression add_ab =
      BinaryExpressionExp(ColumnValueExp("a"), BO::kAdd, ColumnValueExp("b"));
  const Expression mul_ab = BinaryExpressionExp(
      ColumnValueExp("a"), BO::kMultiply, ColumnValueExp("b"));
  const Expression concat_sb = FunctionCallExp(
      "concat",
      {ColumnValueExp("s"), ConstantValueExp(Value(std::string("!")))});
  const Expression date_add_expr = FunctionCallExp(
      "date_add", {ColumnValueExp("d"), IntervalExpressionExp(1, "DAY")});
  const Expression date_trunc_expr = FunctionCallExp(
      "date_trunc",
      {date_add_expr, ConstantValueExp(Value(std::string("MONTH")))});
  const Expression round_x = FunctionCallExp(
      "round", {ColumnValueExp("x"), ConstantValueExp(Value(int64_t{2}))});
  const Expression if_ab = FunctionCallExp(
      "if", {ColumnValueExp("flag"), ColumnValueExp("a"), ColumnValueExp("b")});
  const Expression date_diff_expr = FunctionCallExp(
      "date_diff",
      {ColumnValueExp("d"), ConstantValueExp(Value::Date("2024-01-01")),
       ConstantValueExp(Value(std::string("DAY")))});
  const Expression extract_ts =
      FunctionCallExp("extract_year", {ColumnValueExp("ts")});
  const Expression int64_max_plus_1 = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())), BO::kAdd,
      ConstantValueExp(Value(int64_t{1})));
  const Expression div_zero =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression false_lit = ConstantValueExp(Value(false));

  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema, /*trust_not_null=*/true);

  const Expression concat_like_all =
      rw.Rewrite(BinaryExpressionExp(concat_sb, BO::kLike,
                                     ConstantValueExp(Value(std::string("%")))),
                 RewriteContext::kPredicate);
  const Expression concat_in_one = rw.Rewrite(
      InExpressionExp(concat_sb, {ConstantValueExp(Value(std::string("hi")))}),
      RewriteContext::kPredicate);
  const Expression add_is_ndf =
      rw.Rewrite(BinaryExpressionExp(add_ab, BO::kIsNotDistinctFrom,
                                     ConstantValueExp(Value(int64_t{5}))),
                 RewriteContext::kPredicate);
  // Test IF static type directly before simplify_if lowers IF to CASE (and
  // push_case pushes IS NOT DISTINCT FROM into kValue THEN/ELSE branches).
  ExpressionRuleSet no_if_rules = ExpressionRuleSet::Default();
  no_if_rules.Remove("simplify_if");
  ExpressionRewriter no_if_rw(no_if_rules);
  no_if_rw.set_schema(&schema, /*trust_not_null=*/true);
  const Expression if_is_ndf =
      no_if_rw.Rewrite(BinaryExpressionExp(if_ab, BO::kIsNotDistinctFrom,
                                           ConstantValueExp(Value(int64_t{5}))),
                       RewriteContext::kPredicate);
  const Expression coal_if = no_if_rw.Rewrite(
      FunctionCallExp("coalesce", {ColumnValueExp("nn_i"), if_ab}));
  const Expression diff_is_ndf =
      rw.Rewrite(BinaryExpressionExp(date_diff_expr, BO::kIsNotDistinctFrom,
                                     ConstantValueExp(Value(int64_t{3}))),
                 RewriteContext::kPredicate);
  const Expression extract_ts_is_ndf =
      rw.Rewrite(BinaryExpressionExp(extract_ts, BO::kIsNotDistinctFrom,
                                     ConstantValueExp(Value(int64_t{2024}))),
                 RewriteContext::kPredicate);
  const Expression coal_add =
      rw.Rewrite(FunctionCallExp("coalesce", {ColumnValueExp("nn_i"), add_ab}));
  const Expression coal_mul =
      rw.Rewrite(FunctionCallExp("coalesce", {ColumnValueExp("nn_i"), mul_ab}));
  const Expression coal_concat = rw.Rewrite(
      FunctionCallExp("coalesce", {ColumnValueExp("nn_s"), concat_sb}));
  const Expression coal_round = rw.Rewrite(
      FunctionCallExp("coalesce", {ColumnValueExp("nn_d"), round_x}));
  const Expression coal_date_add = rw.Rewrite(
      FunctionCallExp("coalesce", {ColumnValueExp("nn_dt"), date_add_expr}));
  const Expression trunc_ge = rw.Rewrite(
      BinaryExpressionExp(date_trunc_expr, BO::kGreaterThanEquals,
                          ConstantValueExp(Value::Date("2024-03-01"))),
      RewriteContext::kPredicate);
  const Expression extract_year_ge = rw.Rewrite(
      BinaryExpressionExp(FunctionCallExp("extract_year", {date_add_expr}),
                          BO::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{2024}))),
      RewriteContext::kPredicate);
  // Duplicating DATE_ADD for `=` still requires SafeDup (totality).
  const Expression extract_year_eq = rw.Rewrite(
      BinaryExpressionExp(FunctionCallExp("extract_year", {date_add_expr}),
                          BO::kEquals, ConstantValueExp(Value(int64_t{2024}))),
      RewriteContext::kPredicate);
  // Negative tests: potentially throwing expressions stay non-total and are
  // never silently dropped under AND FALSE.
  const Expression overflow_and_false =
      rw.Rewrite(BinaryExpressionExp(
                     BinaryExpressionExp(int64_max_plus_1, BO::kEquals,
                                         ConstantValueExp(Value(int64_t{0}))),
                     BO::kAnd, false_lit),
                 RewriteContext::kPredicate);
  const Expression divzero_and_false = rw.Rewrite(
      BinaryExpressionExp(BinaryExpressionExp(div_zero, BO::kEquals,
                                              ConstantValueExp(Value(0.0))),
                          BO::kAnd, false_lit),
      RewriteContext::kPredicate);
  const Expression add_and_false =
      rw.Rewrite(BinaryExpressionExp(
                     BinaryExpressionExp(add_ab, BO::kEquals,
                                         ConstantValueExp(Value(int64_t{0}))),
                     BO::kAnd, false_lit),
                 RewriteContext::kPredicate);
  const Expression typed_neg =
      RewriteTypedArithmetic(BinaryExpressionExp(ConstantValueExp(Value(-1.0)),
                                                 BO::kMultiply, round_x),
                             schema);

  ASSERT_EQ(concat_like_all->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(concat_like_all->AsUnaryExpression().Op(),
            UnaryOperation::kIsNotNull);
  ASSERT_EQ(concat_in_one->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(concat_in_one->AsBinaryExpression().Op(), BO::kEquals);
  ASSERT_EQ(add_is_ndf->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(add_is_ndf->AsBinaryExpression().Op(), BO::kEquals);
  ASSERT_EQ(if_is_ndf->Type(), TypeTag::kBinaryExp) << if_is_ndf->ToString();
  EXPECT_EQ(if_is_ndf->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(coal_if->ToString(), ColumnValueExp("nn_i")->ToString());
  ASSERT_EQ(diff_is_ndf->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(diff_is_ndf->AsBinaryExpression().Op(), BO::kEquals);
  ASSERT_EQ(extract_ts_is_ndf->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(extract_ts_is_ndf->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(coal_add->ToString(), ColumnValueExp("nn_i")->ToString());
  EXPECT_EQ(coal_mul->ToString(), ColumnValueExp("nn_i")->ToString());
  EXPECT_EQ(coal_concat->ToString(), ColumnValueExp("nn_s")->ToString());
  EXPECT_EQ(coal_round->ToString(), ColumnValueExp("nn_d")->ToString());
  EXPECT_EQ(coal_date_add->ToString(), ColumnValueExp("nn_dt")->ToString());
  ASSERT_EQ(trunc_ge->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(trunc_ge->AsBinaryExpression().Left()->ToString(),
            date_add_expr->ToString());
  ASSERT_EQ(extract_year_ge->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(extract_year_ge->AsBinaryExpression().Left()->ToString(),
            date_add_expr->ToString());
  ASSERT_EQ(extract_year_eq->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(extract_year_eq->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(typed_neg->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(typed_neg->AsUnaryExpression().Op(), UnaryOperation::kMinus);

  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(add_ab, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(mul_ab, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(concat_sb, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(date_add_expr, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(date_trunc_expr, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(date_diff_expr, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(extract_ts, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(round_x, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(if_ab, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(int64_max_plus_1, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(div_zero, schema));
  EXPECT_EQ(overflow_and_false->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(overflow_and_false->AsBinaryExpression().Op(), BO::kAnd);
  EXPECT_EQ(divzero_and_false->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(divzero_and_false->AsBinaryExpression().Op(), BO::kAnd);
  EXPECT_EQ(add_and_false->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(add_and_false->AsBinaryExpression().Op(), BO::kAnd);
}

TEST(ExpressionRewriteTest, InternalBitwiseOpsAreSafeToReduceOnInt64AndNull) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema("t", {Column("i", ValueType::kInt64), u_col,
                            Column("s", ValueType::kVarChar)});
  const Expression c1 = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))),
        ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{0})));
  const Expression c2 = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{20}))),
        ConstantValueExp(Value(int64_t{2}))}},
      ConstantValueExp(Value(int64_t{0})));

  const Expression mask_or = FunctionCallExp("__bit_or", {c1, c2});
  const Expression mask_and = FunctionCallExp(
      "__bit_and", {ColumnValueExp("i"), ConstantValueExp(Value(int64_t{3}))});
  const Expression mask_xor_u =
      FunctionCallExp("__bit_xor", {ColumnValueExp("u"), ColumnValueExp("i")});
  const Expression with_null = FunctionCallExp(
      "__bit_or", {ColumnValueExp("i"), ConstantValueExp(Value{})});
  const Expression const_or =
      FunctionCallExp("__bit_or", {ConstantValueExp(Value(int64_t{1})),
                                   ConstantValueExp(Value(int64_t{2}))});
  const Expression bad_str = FunctionCallExp(
      "__bit_or", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{1}))});
  const Expression bad_arity =
      FunctionCallExp("__bit_and", {ColumnValueExp("i")});
  const Expression bad_shift = FunctionCallExp(
      "__shift_left", {ColumnValueExp("i"), ColumnValueExp("i")});
  const Expression substr_u_pos =
      FunctionCallExp("substr", {ColumnValueExp("s"), mask_xor_u});
  const Expression substr_s_pos = FunctionCallExp(
      "substr", {ColumnValueExp("s"),
                 FunctionCallExp("__bit_xor",
                                 {ColumnValueExp("i"), ColumnValueExp("u")})});
  const Expression not_bool = UnaryExpressionExp(mask_or, UnaryOperation::kNot);
  const Expression not_null_bit =
      UnaryExpressionExp(with_null, UnaryOperation::kNot);
  const Expression throwing_arg = FunctionCallExp(
      "__bit_or", {ColumnValueExp("i"),
                   BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                       BinaryOperation::kDivide,
                                       ConstantValueExp(Value(int64_t{0})))});

  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(mask_or, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(mask_and, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(mask_xor_u, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(with_null, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(const_or, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(not_null_bit, schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(substr_s_pos, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(substr_u_pos, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(not_bool, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(bad_str, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(bad_arity, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(bad_shift, schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(throwing_arg, schema));
}

TEST(ExpressionRewriteTest,
     NotComparisonVolatilityCasePromotionAndUintReassociateFailClosed) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column b_col("p", ValueType::kInt64);
  b_col.SetBool(true);
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("arr", ValueType::kArray),
            Column("dt", ValueType::kDate), Column("s", ValueType::kVarChar),
            Column("n", ValueType::kNumeric), u_col, b_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  ExpressionRewriter no_schema_rw(ExpressionRuleSet::Default());

  const Expression subq =
      std::make_shared<QueryExpression>(nullptr, nullptr, false, false);
  const Expression not_subq_lt = UnaryExpressionExp(
      BinaryExpressionExp(subq, BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{1}))),
      UnaryOperation::kNot);
  const Expression not_unknown_lt = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("missing_alias"),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{1}))),
      UnaryOperation::kNot);
  const Expression not_arr_off_lt = UnaryExpressionExp(
      BinaryExpressionExp(
          FunctionCallExp(
              "array_element_offset",
              {ColumnValueExp("arr"), ConstantValueExp(Value(int64_t{0}))}),
          BinaryOperation::kLessThan, ConstantValueExp(Value(int64_t{1}))),
      UnaryOperation::kNot);
  const Expression not_int_lt = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{1}))),
      UnaryOperation::kNot);

  ASSERT_EQ(rw.Rewrite(not_subq_lt)->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rw.Rewrite(not_subq_lt)->AsUnaryExpression().Op(),
            UnaryOperation::kNot);
  ASSERT_EQ(rw.Rewrite(not_unknown_lt)->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rw.Rewrite(not_unknown_lt)->AsUnaryExpression().Op(),
            UnaryOperation::kNot);
  ASSERT_EQ(rw.Rewrite(not_arr_off_lt)->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(rw.Rewrite(not_arr_off_lt)->AsUnaryExpression().Op(),
            UnaryOperation::kNot);
  const Expression not_int_rw = rw.Rewrite(not_int_lt);
  ASSERT_EQ(not_int_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_int_rw->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);

  EXPECT_EQ(GetFunctionVolatility("error"), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("definitely_unknown_udf"),
            Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility(std::string(80, 'x')), Volatility::kVolatile);
  EXPECT_EQ(GetFunctionVolatility("current_user"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("session_user"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("user"), Volatility::kStable);
  EXPECT_EQ(GetFunctionVolatility("ROW_NUMBER"), Volatility::kImmutable);
  EXPECT_EQ(GetFunctionVolatility("SUM"), Volatility::kImmutable);

  const Expression true_and_cnt = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAnd,
      std::make_shared<AggregateExpression>(AggregationType::kCount,
                                            ColumnValueExp("i")));
  EXPECT_EQ(rw.Rewrite(true_and_cnt)->Type(), TypeTag::kBinaryExp);

  const Expression case_date_str = CaseExpressionExp(
      {{ConstantValueExp(Value(int64_t{0})), ColumnValueExp("dt")}},
      ConstantValueExp(Value(std::string("not-a-date"))));
  EXPECT_EQ(rw.Rewrite(case_date_str)->Type(), TypeTag::kCaseExp);

  const Expression push_date_str = BinaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("p"),
                          ConstantValueExp(Value(std::string("not-a-date")))}},
                        ColumnValueExp("dt")),
      BinaryOperation::kEquals,
      ConstantValueExp(Value(std::string("not-a-date"))));
  EXPECT_EQ(rw.Rewrite(push_date_str)->Type(), TypeTag::kBinaryExp);

  const Expression push_date_is_null = UnaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("p"),
                          ConstantValueExp(Value(std::string("not-a-date")))}},
                        ColumnValueExp("dt")),
      UnaryOperation::kIsNull);
  EXPECT_EQ(rw.Rewrite(push_date_is_null)->Type(), TypeTag::kUnaryExp);

  const Expression push_num_dbl = BinaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("p"), ColumnValueExp("n")}},
                        ConstantValueExp(Value(0.0))),
      BinaryOperation::kEquals, ConstantValueExp(Value(0.1)));
  EXPECT_EQ(rw.Rewrite(push_num_dbl)->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(no_schema_rw.Rewrite(push_num_dbl)->Type(), TypeTag::kBinaryExp);

  const Expression uint_reassoc = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{2})));
  EXPECT_EQ(rw.Rewrite(uint_reassoc)->ToString(), uint_reassoc->ToString());

  const Expression like_lower_t = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("\v2024-01-01t00:00:00Z"))));
  EXPECT_EQ(rw.Rewrite(like_lower_t)->AsBinaryExpression().Op(),
            BinaryOperation::kEquals);
}

TEST(ExpressionRewriteTest, NativeTemporalRulesAndIntervalFolding) {
  const Schema schema(
      "t",
      {Column("ts", ValueType::kTimestamp),
       Column("ts2", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("p", ValueType::kInt64)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Row empty_row;
  const Schema empty_schema;

  const Expression iv_add = BinaryExpressionExp(
      ConstantValueExp(Value::Interval(
          IntervalValue{.months = 1, .days = 2, .nanos = 123'456'789})),
      BinaryOperation::kAdd,
      ConstantValueExp(Value::Interval(IntervalValue{.days = 3})));
  const Expression iv_folded = rw.Rewrite(iv_add);
  const auto iv_res = iv_folded->TryEvaluate(empty_row, empty_schema);
  ASSERT_TRUE(iv_res.HasValue()) << iv_res.GetStatus();
  EXPECT_EQ(iv_res.Value(), Value::Interval(IntervalValue{
                                .months = 1, .days = 5, .nanos = 123'456'789}));

  for (const auto& [col, target] :
       std::vector<std::pair<const char*, const char*>>{{"ts", "TIMESTAMP"},
                                                        {"dt", "DATETIME"},
                                                        {"tm", "TIME"},
                                                        {"iv", "INTERVAL"}}) {
    const Expression case_null = CaseExpressionExp(
        {{ConstantValueExp(Value(false)), ColumnValueExp(col)}},
        ConstantValueExp(Value()));
    const Expression case_rw = rw.Rewrite(case_null);
    ASSERT_EQ(case_rw->Type(), TypeTag::kCastExp)
        << col << ": " << case_rw->ToString();
    EXPECT_EQ(case_rw->AsCastExpression().TargetTypeName(), target);

    const Expression df = BinaryExpressionExp(ColumnValueExp(col),
                                              BinaryOperation::kIsDistinctFrom,
                                              ColumnValueExp(col));
    const Expression ndf = BinaryExpressionExp(
        ColumnValueExp(col), BinaryOperation::kIsNotDistinctFrom,
        ColumnValueExp(col));
    EXPECT_EQ(rw.Rewrite(df)->ToString(), "0") << col;
    EXPECT_EQ(rw.Rewrite(ndf)->ToString(), "1") << col;
  }

  const Expression not_lt = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kLessThan,
                          ColumnValueExp("ts2")),
      UnaryOperation::kNot);
  const Expression not_lt_rw = rw.Rewrite(not_lt);
  ASSERT_EQ(not_lt_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_lt_rw->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);

  const auto check_in_prune = [&](const char* col, const Value& v1,
                                  const Value& v2, const Value& v3) {
    const Expression in_and = BinaryExpressionExp(
        InExpressionExp(ColumnValueExp(col),
                        {ConstantValueExp(v1), ConstantValueExp(v2)}),
        BinaryOperation::kAnd,
        InExpressionExp(ColumnValueExp(col),
                        {ConstantValueExp(v2), ConstantValueExp(v3)}));
    const Expression pruned = rw.Rewrite(in_and);
    ASSERT_EQ(pruned->Type(), TypeTag::kBinaryExp) << col;
    EXPECT_EQ(pruned->AsBinaryExpression().Op(), BinaryOperation::kEquals)
        << col << ": " << pruned->ToString();
  };
  check_in_prune("ts", Value::Timestamp({.seconds = 1}),
                 Value::Timestamp({.seconds = 2}),
                 Value::Timestamp({.seconds = 3}));
  check_in_prune("dt", Value::Datetime({.seconds = 1}),
                 Value::Datetime({.seconds = 2}),
                 Value::Datetime({.seconds = 3}));
  check_in_prune("tm", Value::TimeFromNanos(1), Value::TimeFromNanos(2),
                 Value::TimeFromNanos(3));

  const Expression ts_vs_str_in = BinaryExpressionExp(
      InExpressionExp(ColumnValueExp("ts"),
                      {ConstantValueExp(Value::Timestamp({.seconds = 0})),
                       ConstantValueExp(Value::Timestamp({.seconds = 1}))}),
      BinaryOperation::kAnd,
      InExpressionExp(
          ColumnValueExp("ts"),
          {ConstantValueExp(Value(std::string("1970-01-01T00:00:00Z"))),
           ConstantValueExp(Value::Timestamp({.seconds = 1}))}));
  EXPECT_EQ(rw.Rewrite(ts_vs_str_in)->ToString(), ts_vs_str_in->ToString());

  const Expression push_ts_case = BinaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("p"), ColumnValueExp("ts")}},
                        ConstantValueExp(Value("1970-01-01 00:00:00+00"))),
      BinaryOperation::kEquals,
      ConstantValueExp(Value("1970-01-01T00:00:00Z")));
  EXPECT_EQ(rw.Rewrite(push_ts_case)->Type(), TypeTag::kBinaryExp);
}

TEST(ExpressionRewriteTest, RuleSetOpSubIndexAndZeroAllocBindings) {
  using namespace expression_dsl;
  const ExpressionRuleSet& rules = ExpressionRuleSet::Default();
  const Expression col = ColumnValueExp("a");
  const Expression one = ConstantValueExp(Value(int64_t{1}));
  const Expression add = BinaryExpressionExp(col, BinaryOperation::kAdd, one);
  const Expression mod =
      BinaryExpressionExp(col, BinaryOperation::kModulo, one);
  const Expression neg = UnaryExpressionExp(col, UnaryOperation::kMinus);

  EXPECT_TRUE(rules.CandidateIndices(TypeTag::kColumnValue).empty());
  EXPECT_TRUE(rules.CandidateIndices(TypeTag::kConstantValue).empty());
  EXPECT_TRUE(rules.CandidateIndices(TypeTag::kIntervalExp).empty());
  EXPECT_TRUE(rules.CandidateIndices(TypeTag::kAggregateExp).empty());
  EXPECT_LT(rules.CandidateIndices(add).size(),
            rules.CandidateIndices(TypeTag::kBinaryExp).size());
  EXPECT_EQ(rules.CandidateIndices(mod).size(), 1U);
  EXPECT_LT(rules.CandidateIndices(neg).size(),
            rules.CandidateIndices(TypeTag::kUnaryExp).size());
  for (const ExpressionRule& r : rules.Rules()) {
    EXPECT_NE(r.RootTypeMask(), 0U) << r.Name();
  }

  ExpressionBindings bindings;
  ASSERT_TRUE(Any("keep").Match(col, &bindings));
  const ExpressionPattern fail_pat = Binary(
      BinaryOperation::kAdd, Any("l"), Is(TypeTag::kColumnValue, "r"), "root");
  EXPECT_FALSE(fail_pat.Match(add, &bindings));
  EXPECT_EQ(bindings.size(), 1U);
  EXPECT_TRUE(bindings.contains("keep"));
  EXPECT_FALSE(bindings.contains("root"));
  EXPECT_FALSE(bindings.contains("l"));
  EXPECT_EQ(bindings.at("keep").get(), col.get());
  EXPECT_THROW(static_cast<void>(bindings.at("missing")), std::out_of_range);

  // Temporary pattern with capture and nullptr bindings path.
  EXPECT_TRUE(Is(TypeTag::kConstantValue, "tmp_cap").Match(one, &bindings));
  EXPECT_EQ(bindings.at("tmp_cap").get(), one.get());
  EXPECT_TRUE(Binary(BinaryOperation::kAdd, Any(), Is(TypeTag::kConstantValue))
                  .Match(add, nullptr));
  EXPECT_FALSE(Binary(BinaryOperation::kAdd, Any(), Is(TypeTag::kConstantValue))
                   .HasCaptures());

  // Overflow past kInlineCapacity and rollback back into inline storage.
  bindings.clear();
  for (size_t i = 0; i < ExpressionBindings::kInlineCapacity + 4; ++i) {
    const auto [ptr, inserted] =
        bindings.TryInsert("k" + std::to_string(i), i % 2 == 0 ? col : one);
    ASSERT_TRUE(inserted);
    EXPECT_EQ(ptr->get(), (i % 2 == 0 ? col : one).get());
  }
  EXPECT_EQ(bindings.size(), ExpressionBindings::kInlineCapacity + 4);
  EXPECT_EQ(bindings.at("k11").get(), one.get());
  bindings.Truncate(2);
  EXPECT_EQ(bindings.size(), 2U);
  EXPECT_FALSE(bindings.contains("k2"));
  EXPECT_FALSE(bindings.contains("k11"));
  EXPECT_TRUE(bindings.contains("k1"));
}

TEST(ExpressionRewriteTest, RewriteContextPolarityTracking) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kInt64),
            Column("x", ValueType::kInt64)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression like_all =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value("%")));
  const Expression b_eq_1 =
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  const Expression div_eq = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("x")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));

  // Default kValue preserves 3VL NULL on LIKE '%'.
  EXPECT_EQ(rw.Rewrite(like_all)->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw.Rewrite(like_all, RewriteContext::kPredicate)->Type(),
            TypeTag::kUnaryExp);

  // Nested inside AND (safe RHS) and OR in kPredicate -> fires.
  const Expression and_safe =
      rw.Rewrite(BinaryExpressionExp(like_all, BinaryOperation::kAnd, b_eq_1),
                 RewriteContext::kPredicate);
  ASSERT_EQ(and_safe->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(and_safe->AsBinaryExpression().Left()->Type(), TypeTag::kUnaryExp);
  const Expression or_safe =
      rw.Rewrite(BinaryExpressionExp(like_all, BinaryOperation::kOr, div_eq),
                 RewriteContext::kPredicate);
  ASSERT_EQ(or_safe->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(or_safe->AsBinaryExpression().Left()->Type(), TypeTag::kUnaryExp);

  // Left of AND with throwing RHS stays kValue (NULL AND 1/0 must still throw).
  const Expression and_throw =
      BinaryExpressionExp(like_all, BinaryOperation::kAnd, div_eq);
  const Expression and_throw_rw =
      rw.Rewrite(and_throw, RewriteContext::kPredicate);
  ASSERT_EQ(and_throw_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(and_throw_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
  const Row null_zero({Value(), Value(int64_t{1}), Value(int64_t{0})});
  EXPECT_FALSE(and_throw->TryEvaluate(null_zero, schema).HasValue());
  EXPECT_FALSE(and_throw_rw->TryEvaluate(null_zero, schema).HasValue());

  // Right of AND keeps kPredicate even if LHS can throw.
  const Expression and_rhs =
      rw.Rewrite(BinaryExpressionExp(div_eq, BinaryOperation::kAnd, like_all),
                 RewriteContext::kPredicate);
  EXPECT_EQ(and_rhs->AsBinaryExpression().Right()->Type(), TypeTag::kUnaryExp);

  // NOT, IS NULL, IS FALSE, XOR, comparison, and CASE THEN/ELSE reset to
  // kValue; IS TRUE preserves kPredicate (observes only TRUE vs {FALSE, NULL}).
  const Expression not_like =
      rw.Rewrite(UnaryExpressionExp(like_all, UnaryOperation::kNot),
                 RewriteContext::kPredicate);
  const auto not_like_null = not_like->TryEvaluate(null_zero, schema);
  ASSERT_TRUE(not_like_null.HasValue());
  EXPECT_TRUE(not_like_null.Value().IsNull());

  const Expression is_null =
      rw.Rewrite(UnaryExpressionExp(like_all, UnaryOperation::kIsNull),
                 RewriteContext::kPredicate);
  ASSERT_EQ(is_null->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(is_null->AsUnaryExpression().Child()->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(is_null->TryEvaluate(null_zero, schema).Value(), Value(true));

  const Expression is_true =
      rw.Rewrite(UnaryExpressionExp(like_all, UnaryOperation::kIsTrue),
                 RewriteContext::kPredicate);
  ASSERT_EQ(is_true->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(is_true->AsUnaryExpression().Child()->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(is_true->TryEvaluate(null_zero, schema).Value(), Value(false));

  const Expression is_false =
      rw.Rewrite(UnaryExpressionExp(like_all, UnaryOperation::kIsFalse),
                 RewriteContext::kPredicate);
  ASSERT_EQ(is_false->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(is_false->AsUnaryExpression().Child()->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(is_false->TryEvaluate(null_zero, schema).Value(), Value(false));

  const Expression xor_expr =
      rw.Rewrite(BinaryExpressionExp(like_all, BinaryOperation::kXor, b_eq_1),
                 RewriteContext::kPredicate);
  EXPECT_TRUE(xor_expr->TryEvaluate(null_zero, schema).Value().IsNull());

  const Expression cmp_expr = rw.Rewrite(
      BinaryExpressionExp(like_all, BinaryOperation::kEquals, b_eq_1),
      RewriteContext::kPredicate);
  EXPECT_EQ(cmp_expr->AsBinaryExpression().Left()->Type(), TypeTag::kBinaryExp);

  // CASE WHEN is kPredicate; THEN and ELSE are kValue.
  const Expression case_expr =
      rw.Rewrite(CaseExpressionExp({{like_all, like_all}}, like_all),
                 RewriteContext::kValue);
  ASSERT_EQ(case_expr->Type(), TypeTag::kBinaryExp);
  const Expression case_diff =
      rw.Rewrite(CaseExpressionExp({{like_all, like_all}},
                                   ConstantValueExp(Value(int64_t{0}))),
                 RewriteContext::kValue);
  ASSERT_EQ(case_diff->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(case_diff->AsCaseExpression().when_clauses_[0].first->Type(),
            TypeTag::kUnaryExp);
  EXPECT_EQ(case_diff->AsCaseExpression().when_clauses_[0].second->Type(),
            TypeTag::kBinaryExp);

  // Aggregate WHERE filter is kPredicate; HAVING MAX/MIN expression is kValue.
  auto agg = std::make_shared<AggregateExpression>(AggregationType::kStringAgg,
                                                   ColumnValueExp("s"), false);
  agg->SetSecondaryArg(ConstantValueExp(Value(",")));
  agg->SetWhereFilter(like_all);
  agg->SetHaving(AggregateHavingModifier::kMax, like_all);
  const Expression agg_rw = rw.Rewrite(agg, RewriteContext::kValue);
  ASSERT_EQ(agg_rw->Type(), TypeTag::kAggregateExp);
  EXPECT_EQ(agg_rw->AsAggregateExpression().WhereFilter()->Type(),
            TypeTag::kUnaryExp);
  EXPECT_EQ(agg_rw->AsAggregateExpression().HavingCondition()->Type(),
            TypeTag::kBinaryExp);

  // Window where_filter is kPredicate; args stay kValue.
  auto win = std::make_shared<WindowFunctionCallExpression>();
  win->function = "count";
  win->args = {like_all};
  win->where_filter = like_all;
  const Expression win_rw = rw.Rewrite(win, RewriteContext::kValue);
  ASSERT_EQ(win_rw->Type(), TypeTag::kWindowFunctionExp);
  EXPECT_EQ(win_rw->AsWindowFunctionCallExpression().args[0]->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(win_rw->AsWindowFunctionCallExpression().where_filter->Type(),
            TypeTag::kUnaryExp);

  // DefaultValueContext excludes all predicate_only rules.
  for (const ExpressionRule& r :
       ExpressionRuleSet::DefaultValueContext().Rules()) {
    EXPECT_FALSE(r.predicate_only()) << r.Name();
  }
}

TEST(ExpressionRewriteTest, StructuralRulesAllowParameterSlotsSafely) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const auto p0 = std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
  const auto p1 = std::make_shared<ParameterSlot>(1, Value(int64_t{1}));
  const auto ps = std::make_shared<ParameterSlot>(2, Value("abc"));
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");
  const Expression x_eq_p0 =
      BinaryExpressionExp(x, BinaryOperation::kEquals, p0);
  const Expression x_eq_p1 =
      BinaryExpressionExp(x, BinaryOperation::kEquals, p1);
  const Expression y_eq_p1 =
      BinaryExpressionExp(y, BinaryOperation::kEquals, p1);

  // ?0 < x -> x > ?0; ?0 < ?1 and 1 < ?0 stay unchanged.
  const Expression flipped =
      rw.Rewrite(BinaryExpressionExp(p0, BinaryOperation::kLessThan, x));
  ASSERT_EQ(flipped->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(flipped->AsBinaryExpression().Op(), BinaryOperation::kGreaterThan);
  EXPECT_EQ(flipped->AsBinaryExpression().Right().get(), p0.get());
  const Expression p_lt_p =
      BinaryExpressionExp(p0, BinaryOperation::kLessThan, p1);
  EXPECT_EQ(rw.Rewrite(p_lt_p).get(), p_lt_p.get());
  const Expression c_lt_p = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kLessThan, p0);
  EXPECT_EQ(rw.Rewrite(c_lt_p).get(), c_lt_p.get());

  // TRUE AND (x = ?0) -> x = ?0; FALSE AND (x = ?0) -> FALSE;
  // (x = ?0) AND FALSE kept (may throw on mismatched bound type);
  // ?0 AND TRUE kept (never treat ParameterSlot as boolean/constant).
  const Expression t_and =
      rw.Rewrite(BinaryExpressionExp(ConstantValueExp(Value(true)),
                                     BinaryOperation::kAnd, x_eq_p0),
                 RewriteContext::kPredicate);
  EXPECT_EQ(t_and.get(), x_eq_p0.get());
  const Expression f_and =
      rw.Rewrite(BinaryExpressionExp(ConstantValueExp(Value(false)),
                                     BinaryOperation::kAnd, x_eq_p0),
                 RewriteContext::kPredicate);
  ASSERT_EQ(f_and->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(f_and->AsConstantValue().GetValue(), Value(false));
  const Expression p_and_f = BinaryExpressionExp(
      x_eq_p0, BinaryOperation::kAnd, ConstantValueExp(Value(false)));
  EXPECT_EQ(rw.Rewrite(p_and_f, RewriteContext::kPredicate)->Type(),
            TypeTag::kBinaryExp);
  const Expression raw_p_and_t = BinaryExpressionExp(
      p0, BinaryOperation::kAnd, ConstantValueExp(Value(true)));
  EXPECT_EQ(rw.Rewrite(raw_p_and_t, RewriteContext::kPredicate).get(),
            raw_p_and_t.get());

  // NOT NOT (x < ?0) -> x < ?0 (double_negation); NOT NOT (x = ?0) -> x = ?0;
  // NOT NOT ?0 kept.
  const Expression x_lt_p0 =
      BinaryExpressionExp(x, BinaryOperation::kLessThan, p0);
  EXPECT_EQ(rw.Rewrite(UnaryExpressionExp(
                           UnaryExpressionExp(x_lt_p0, UnaryOperation::kNot),
                           UnaryOperation::kNot),
                       RewriteContext::kPredicate)
                .get(),
            x_lt_p0.get());
  const Expression nn_eq = rw.Rewrite(
      UnaryExpressionExp(UnaryExpressionExp(x_eq_p0, UnaryOperation::kNot),
                         UnaryOperation::kNot),
      RewriteContext::kPredicate);
  ASSERT_EQ(nn_eq->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(nn_eq->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(nn_eq->AsBinaryExpression().Right().get(), p0.get());
  const Expression nn_p0 = UnaryExpressionExp(
      UnaryExpressionExp(p0, UnaryOperation::kNot), UnaryOperation::kNot);
  EXPECT_EQ(rw.Rewrite(nn_p0, RewriteContext::kPredicate).get(), nn_p0.get());

  // De Morgan + NOT (=) -> !=; NOT (x < ?0) kept for NaN safety.
  const Expression dm = rw.Rewrite(
      UnaryExpressionExp(
          BinaryExpressionExp(x_eq_p0, BinaryOperation::kAnd, y_eq_p1),
          UnaryOperation::kNot),
      RewriteContext::kPredicate);
  ASSERT_EQ(dm->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dm->AsBinaryExpression().Op(), BinaryOperation::kOr);
  EXPECT_EQ(dm->AsBinaryExpression().Left()->AsBinaryExpression().Op(),
            BinaryOperation::kNotEquals);
  EXPECT_EQ(dm->AsBinaryExpression().Right()->AsBinaryExpression().Op(),
            BinaryOperation::kNotEquals);
  const Expression not_lt_p =
      UnaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kLessThan, p0),
                         UnaryOperation::kNot);
  EXPECT_EQ(rw.Rewrite(not_lt_p, RewriteContext::kPredicate)->Type(),
            TypeTag::kUnaryExp);

  // NOT (s LIKE ?2) -> s NOT LIKE ?2; NOT (?0 IS NULL) -> ?0 IS NOT NULL.
  const Expression not_like_p = rw.Rewrite(UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike, ps),
      UnaryOperation::kNot));
  ASSERT_EQ(not_like_p->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_like_p->AsBinaryExpression().Op(), BinaryOperation::kNotLike);
  const Expression not_null_p = rw.Rewrite(UnaryExpressionExp(
      UnaryExpressionExp(p0, UnaryOperation::kIsNull), UnaryOperation::kNot));
  ASSERT_EQ(not_null_p->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(not_null_p->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  // Idempotence matches same slot index only, never distinct slots with equal
  // initial value.
  const Expression same_slot =
      rw.Rewrite(BinaryExpressionExp(x_eq_p0, BinaryOperation::kAnd, x_eq_p0),
                 RewriteContext::kPredicate);
  EXPECT_EQ(same_slot.get(), x_eq_p0.get());
  const Expression diff_slot =
      BinaryExpressionExp(x_eq_p0, BinaryOperation::kAnd, x_eq_p1);
  EXPECT_EQ(rw.Rewrite(diff_slot, RewriteContext::kPredicate).get(),
            diff_slot.get());

  // Constant-dependent rules never fold or prune ParameterSlot.
  const Expression in_param = BinaryExpressionExp(
      InExpressionExp(x, {p0, ConstantValueExp(Value(int64_t{10}))}),
      BinaryOperation::kAnd,
      BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5}))));
  EXPECT_EQ(rw.Rewrite(in_param, RewriteContext::kPredicate).get(),
            in_param.get());
}

TEST(ExpressionRewriteTest,
     ConsolidatedRulesAbsorptionNotPredAndJsonArrayNull) {
  Column bx("x", ValueType::kInt64);
  bx.SetBool(true);
  Column by("y", ValueType::kInt64);
  by.SetBool(true);
  const Schema schema("t", {bx, by, Column("i", ValueType::kInt64),
                            Column("d", ValueType::kDouble)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");

  // All 8 absorption orientations (including inner-reversed y OP' x).
  for (const auto [oop, iop] :
       std::vector<std::pair<BinaryOperation, BinaryOperation>>{
           {BinaryOperation::kAnd, BinaryOperation::kOr},
           {BinaryOperation::kOr, BinaryOperation::kAnd}}) {
    for (const Expression& inner :
         {BinaryExpressionExp(x, iop, y), BinaryExpressionExp(y, iop, x)}) {
      for (const Expression& outer : {BinaryExpressionExp(x, oop, inner),
                                      BinaryExpressionExp(inner, oop, x)}) {
        const Expression out = rw.Rewrite(outer, RewriteContext::kPredicate);
        EXPECT_EQ(out->ToString(), "x") << outer->ToString();
      }
    }
  }

  // NOT (x IS [NOT] NULL/TRUE/FALSE) folds to exact complement (incl. params).
  const auto p0 = std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
  for (const auto [in_op, want_op] :
       std::vector<std::pair<UnaryOperation, UnaryOperation>>{
           {UnaryOperation::kIsNull, UnaryOperation::kIsNotNull},
           {UnaryOperation::kIsNotNull, UnaryOperation::kIsNull},
           {UnaryOperation::kIsTrue, UnaryOperation::kIsNotTrue},
           {UnaryOperation::kIsNotTrue, UnaryOperation::kIsTrue},
           {UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse},
           {UnaryOperation::kIsNotFalse, UnaryOperation::kIsFalse}}) {
    const Expression e =
        UnaryExpressionExp(UnaryExpressionExp(x, in_op), UnaryOperation::kNot);
    const Expression out = rw.Rewrite(e);
    ASSERT_EQ(out->Type(), TypeTag::kUnaryExp);
    EXPECT_EQ(out->AsUnaryExpression().Op(), want_op);
    const Expression ep =
        UnaryExpressionExp(UnaryExpressionExp(p0, in_op), UnaryOperation::kNot);
    const Expression out_p = rw.Rewrite(ep);
    ASSERT_EQ(out_p->Type(), TypeTag::kUnaryExp);
    EXPECT_EQ(out_p->AsUnaryExpression().Op(), want_op);
  }

  // Single-pass simplify_in_list: i IN (1, 1) -> i = 1; i IN (NULL, NULL) ->
  // NULL.
  const Expression i = ColumnValueExp("i");
  const auto in_dup = rw.TryRewriteOnce(
      InExpressionExp(i, {ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{1}))}),
      0);
  ASSERT_TRUE(in_dup.HasValue());
  ASSERT_EQ(in_dup.Value()->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(in_dup.Value()->AsBinaryExpression().Op(),
            BinaryOperation::kEquals);
  const auto in_nulls = rw.TryRewriteOnce(
      InExpressionExp(i,
                      {ConstantValueExp(Value()), ConstantValueExp(Value())}),
      0);
  ASSERT_TRUE(in_nulls.HasValue());
  ASSERT_EQ(in_nulls.Value()->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(in_nulls.Value()->AsConstantValue().GetValue().IsNull());

  // Removing json_path/json_family duplicate rules preserves kArray static type
  // on NULL results via fold_function's FoldedConstant guard.
  const Expression json_arr_null = FunctionCallExp(
      "json_extract_array",
      {ConstantValueExp(Value(R"({"a": 1})")), ConstantValueExp(Value("$.a"))});
  const Expression json_arr_rw = rw.Rewrite(json_arr_null);
  EXPECT_EQ(json_arr_rw->ResultType(schema).GetType(), TypeTag::kArray);
  EXPECT_TRUE(json_arr_rw->TryEvaluate(Row(), schema).Value().IsNull());

  // numeric_identity preserves -0.0 on DOUBLE + 0 while folding DOUBLE - 0,
  // DOUBLE * 1, DOUBLE / 1, and promoting INT64 * 1.0 -> CAST(i AS FLOAT64).
  const Expression d = ColumnValueExp("d");
  EXPECT_EQ(rw.Rewrite(BinaryExpressionExp(d, BinaryOperation::kAdd,
                                           ConstantValueExp(Value(0.0))))
                ->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rw.Rewrite(BinaryExpressionExp(d, BinaryOperation::kSubtract,
                                           ConstantValueExp(Value(0.0))))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rw.Rewrite(BinaryExpressionExp(d, BinaryOperation::kMultiply,
                                           ConstantValueExp(Value(1.0))))
                ->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(rw.Rewrite(BinaryExpressionExp(i, BinaryOperation::kMultiply,
                                           ConstantValueExp(Value(1.0))))
                ->Type(),
            TypeTag::kCastExp);

  // Subsumed rule names are gone.
  const ExpressionRuleSet& def = ExpressionRuleSet::Default();
  for (const char* gone :
       {"collapse_nested_identical_cast", "datetime_and_string_fold_extent",
        "empty_in_list", "json_path_constant_fold", "json_family_constant_fold",
        "absorption_and", "reassociate_add_constants", "identity_add_zero",
        "singleton_in", "nullif_to_case", "boolean_eq_true_false_three_valued",
        "not_like"}) {
    EXPECT_FALSE(def.Contains(gone)) << gone;
  }
}

namespace {

bool PredMatches(const StatusOr<Value>& r) {
  return r.HasValue() && !r.Value().IsNull() && r.Value().Truthy();
}

void ExpectPredParity(const Expression& orig, const Expression& rw,
                      const Schema& schema, const std::vector<Row>& rows) {
  for (const Row& row : rows) {
    const auto eo = orig->TryEvaluate(row, schema);
    const auto er = rw->TryEvaluate(row, schema);
    ASSERT_EQ(eo.HasValue(), er.HasValue())
        << "orig=" << orig->ToString() << " rw=" << rw->ToString();
    if (eo.HasValue()) {
      EXPECT_EQ(PredMatches(eo), PredMatches(er))
          << "orig=" << orig->ToString() << " rw=" << rw->ToString();
    }
  }
}

void ExpectValueParity(const Expression& orig, const Expression& rw,
                       const Schema& schema, const std::vector<Row>& rows) {
  for (const Row& row : rows) {
    const auto eo = orig->TryEvaluate(row, schema);
    const auto er = rw->TryEvaluate(row, schema);
    ASSERT_EQ(eo.HasValue(), er.HasValue())
        << "orig=" << orig->ToString() << " rw=" << rw->ToString();
    if (eo.HasValue()) {
      EXPECT_EQ(eo.Value().IsNull(), er.Value().IsNull())
          << "orig=" << orig->ToString() << " rw=" << rw->ToString();
      if (!eo.Value().IsNull() && !er.Value().IsNull()) {
        EXPECT_EQ(eo.Value(), er.Value())
            << "orig=" << orig->ToString() << " rw=" << rw->ToString();
      }
    }
  }
}

}  // namespace

TEST(ExpressionRewriteTest, ArithInverseSargablePreservesOverflowAndSafeOps) {
  using BO = BinaryOperation;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("d", ValueType::kDate)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression a = ColumnValueExp("a");
  const Expression y = ColumnValueExp("y");
  const Expression d = ColumnValueExp("d");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };

  // Unbounded signed INT64 arithmetic must NOT rewrite (would mask overflow).
  const Expression unb_add = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kAdd, i64(1)), BO::kLessThan, i64(10));
  const Expression unb_neg = BinaryExpressionExp(
      UnaryExpressionExp(a, UnaryOperation::kMinus), BO::kLessThan, i64(0));
  const Expression unb_mul = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kMultiply, i64(2)), BO::kLessThan, i64(10));
  EXPECT_EQ(rw.Rewrite(unb_add, RewriteContext::kPredicate)->ToString(),
            unb_add->ToString());
  EXPECT_EQ(rw.Rewrite(unb_neg, RewriteContext::kPredicate)->ToString(),
            unb_neg->ToString());
  EXPECT_EQ(rw.Rewrite(unb_mul, RewriteContext::kPredicate)->ToString(),
            unb_mul->ToString());

  // Right-side bound does not guard earlier evaluation of a + 1.
  const Expression right_bound = BinaryExpressionExp(
      unb_add, BO::kAnd, BinaryExpressionExp(a, BO::kLessThanEquals, i64(100)));
  EXPECT_EQ(rw.Rewrite(right_bound, RewriteContext::kPredicate)->ToString(),
            right_bound->ToString());

  // Left-side bound proves no overflow: a <= 100 AND a + 1 < 10 -> a <= 8
  // (sarg_simplify then drops the redundant a <= 100 bound).
  const Expression left_bound = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kLessThanEquals, i64(100)), BO::kAnd, unb_add);
  const Expression left_rw = rw.Rewrite(left_bound, RewriteContext::kPredicate);
  ASSERT_EQ(left_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(left_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);
  EXPECT_EQ(left_rw->AsBinaryExpression().Op(), BO::kLessThanEquals);
  EXPECT_EQ(left_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
            Value(int64_t{8}));
  // kValue must keep predicate-only rule disabled.
  EXPECT_EQ(rw.Rewrite(left_bound, RewriteContext::kValue)->ToString(),
            left_bound->ToString());

  // Negative multiplier flips op and uses exact ceil/floor division;
  // non-divisible equality folds to FALSE; a * 0 = 0 folds to a IS NOT NULL.
  const Expression box = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kGreaterThanEquals, i64(-100)), BO::kAnd,
      BinaryExpressionExp(a, BO::kLessThanEquals, i64(100)));
  const Expression neg_mul = BinaryExpressionExp(
      box, BO::kAnd,
      BinaryExpressionExp(BinaryExpressionExp(a, BO::kMultiply, i64(-3)),
                          BO::kLessThan, i64(10)));
  const Expression neg_mul_rw = rw.Rewrite(neg_mul, RewriteContext::kPredicate);
  const Expression odd_eq = BinaryExpressionExp(
      box, BO::kAnd,
      BinaryExpressionExp(BinaryExpressionExp(a, BO::kMultiply, i64(2)),
                          BO::kEquals, i64(5)));
  const Expression odd_eq_rw = rw.Rewrite(odd_eq, RewriteContext::kPredicate);
  ASSERT_EQ(odd_eq_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(odd_eq_rw->AsConstantValue().GetValue().Truthy());

  // Trailing throwing conjunct blocks NULL -> FALSE collapse of a * 2 = 5.
  const Expression trailing_err = BinaryExpressionExp(
      odd_eq, BO::kAnd,
      BinaryExpressionExp(BinaryExpressionExp(i64(1), BO::kDivide, y),
                          BO::kEquals, i64(1)));
  const Expression trailing_rw =
      rw.Rewrite(trailing_err, RewriteContext::kPredicate);
  ExpectPredParity(trailing_err, trailing_rw, schema,
                   {Row({Value(), Value(int64_t{0}), Value()}),
                    Row({Value(int64_t{2}), Value(int64_t{0}), Value()}),
                    Row({Value(int64_t{2}), Value(int64_t{1}), Value()})});

  const Expression mul_zero = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kMultiply, i64(0)), BO::kEquals, i64(0));
  const Expression mul_zero_rw =
      rw.Rewrite(mul_zero, RewriteContext::kPredicate);
  ASSERT_EQ(mul_zero_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(mul_zero_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  // Static EXTRACT(MONTH) range [1, 12] proves extract_month(d) + 1 = 5 safe.
  const Expression mon_add = BinaryExpressionExp(
      BinaryExpressionExp(FunctionCallExp("extract_month", {d}), BO::kAdd,
                          i64(1)),
      BO::kEquals, i64(5));
  const Expression mon_add_rw = rw.Rewrite(mon_add, RewriteContext::kPredicate);
  ASSERT_EQ(mon_add_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(mon_add_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(
      mon_add_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(int64_t{4}));

  // ParameterSlot is refused.
  const Expression param =
      std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
  const Expression param_expr = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kLessThanEquals, i64(100)), BO::kAnd,
      BinaryExpressionExp(BinaryExpressionExp(a, BO::kAdd, param),
                          BO::kLessThan, i64(10)));
  EXPECT_EQ(rw.Rewrite(param_expr, RewriteContext::kPredicate)->ToString(),
            param_expr->ToString());

  // SAFE_* rewrite on unbounded signed INT64 with exact overflow-to-NULL
  // intersection.
  const std::vector<Row> rows = {
      Row({Value(), Value(int64_t{1}), Value()}),
      Row({Value(kMin), Value(int64_t{1}), Value()}),
      Row({Value(kMin + 1), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{-4}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{-3}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{-1}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{0}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{4}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{8}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{9}), Value(int64_t{1}), Value()}),
      Row({Value(int64_t{10}), Value(int64_t{1}), Value()}),
      Row({Value(kMax - 1), Value(int64_t{1}), Value()}),
      Row({Value(kMax), Value(int64_t{1}), Value()}),
  };
  ExpectPredParity(left_bound, left_rw, schema, rows);
  ExpectPredParity(neg_mul, neg_mul_rw, schema, rows);
  ExpectPredParity(odd_eq, odd_eq_rw, schema, rows);
  ExpectPredParity(mul_zero, mul_zero_rw, schema, rows);

  const std::vector<Expression> safe_exprs = {
      BinaryExpressionExp(FunctionCallExp("safe_add", {a, i64(1)}),
                          BO::kGreaterThan, i64(10)),
      BinaryExpressionExp(FunctionCallExp("safe_add", {a, i64(1)}),
                          BO::kNotEquals, i64(5)),
      BinaryExpressionExp(FunctionCallExp("safe_subtract", {a, i64(5)}),
                          BO::kLessThan, i64(0)),
      BinaryExpressionExp(FunctionCallExp("safe_subtract", {i64(0), a}),
                          BO::kGreaterThan, i64(0)),
      BinaryExpressionExp(FunctionCallExp("safe_multiply", {a, i64(-2)}),
                          BO::kLessThanEquals, i64(6)),
      BinaryExpressionExp(FunctionCallExp("safe_multiply", {a, i64(3)}),
                          BO::kEquals, i64(12)),
      BinaryExpressionExp(FunctionCallExp("safe_negate", {a}), BO::kGreaterThan,
                          i64(0)),
      BinaryExpressionExp(FunctionCallExp("safe_negate", {a}), BO::kEquals,
                          i64(kMax)),
  };
  for (const Expression& se : safe_exprs) {
    const Expression srw = rw.Rewrite(se, RewriteContext::kPredicate);
    EXPECT_EQ(srw->ToString().find("safe_"), std::string::npos)
        << srw->ToString();
    ExpectPredParity(se, srw, schema, rows);
  }
}

TEST(ExpressionRewriteTest, CastInverseSargableExactFloatNumericAndIdentity) {
  using BO = BinaryOperation;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  constexpr int64_t kP53 = int64_t{1} << 53;
  const Schema schema(
      "t",
      {Column("i", ValueType::kInt64), Column("f", ValueType::kDouble),
       Column("s", ValueType::kVarChar), Column("d", ValueType::kDate),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression i = ColumnValueExp("i");
  const auto mk_row = [](const Value& iv) {
    return Row(
        {iv, Value(), Value(), Value(), Value(), Value(), Value(), Value()});
  };
  const std::vector<Row> rows = {
      mk_row(Value()),
      mk_row(Value(kMin)),
      mk_row(Value(kMin + 1)),
      mk_row(Value(int64_t{-2})),
      mk_row(Value(int64_t{-1})),
      mk_row(Value(int64_t{0})),
      mk_row(Value(int64_t{1})),
      mk_row(Value(int64_t{2})),
      mk_row(Value(kP53 - 1)),
      mk_row(Value(kP53)),
      mk_row(Value(kP53 + 1)),
      mk_row(Value(kP53 + 2)),
      mk_row(Value(kMax - 1024)),
      mk_row(Value(kMax - 1023)),
      mk_row(Value(kMax - 1)),
      mk_row(Value(kMax)),
  };
  const std::vector<double> d_lits = {
      -0.0,
      0.0,
      1.5,
      -1.5,
      static_cast<double>(kP53),
      9223372036854775808.0,   // 2^63
      -9223372036854775808.0,  // -2^63
      std::numeric_limits<double>::quiet_NaN(),
      std::numeric_limits<double>::infinity(),
      -std::numeric_limits<double>::infinity(),
  };
  const std::vector<BO> ops = {BO::kEquals,      BO::kNotEquals,
                               BO::kLessThan,    BO::kLessThanEquals,
                               BO::kGreaterThan, BO::kGreaterThanEquals};
  for (double dv : d_lits) {
    for (BO op : ops) {
      const Expression orig = BinaryExpressionExp(
          CastExpressionExp(i, "FLOAT64"), op, ConstantValueExp(Value(dv)));
      const Expression out = rw.Rewrite(orig, RewriteContext::kPredicate);
      EXPECT_EQ(out->ToString().find("CAST"), std::string::npos)
          << out->ToString();
      ExpectPredParity(orig, out, schema, rows);
    }
  }

  // Bare NUMERIC / DECIMAL exactness across fractional, huge, and INT64_MAX.
  const std::vector<std::string> n_strs = {"1.5",
                                           "-1.5",
                                           "0",
                                           "9223372036854775807",
                                           "-9223372036854775808",
                                           "1000000000000000000000000000000",
                                           "-1000000000000000000000000000000"};
  for (const std::string& ns : n_strs) {
    const auto parsed = Numeric128::Parse(ns, 38, ns.size() > 25 ? 0 : 9);
    ASSERT_TRUE(parsed.HasValue()) << ns;
    for (BO op : ops) {
      const Expression orig =
          BinaryExpressionExp(CastExpressionExp(i, "NUMERIC"), op,
                              ConstantValueExp(Value::Numeric(parsed.Value())));
      const Expression out = rw.Rewrite(orig, RewriteContext::kPredicate);
      EXPECT_EQ(out->ToString().find("CAST"), std::string::npos)
          << out->ToString();
      ExpectPredParity(orig, out, schema, rows);
    }
  }

  // INT64 and UINT64 literals compared against CAST(i AS FLOAT64).
  for (const Value& ilit :
       {Value(kP53), Value(kMax).WithUnsigned(),
        Value(static_cast<int64_t>(uint64_t{1} << 63)).WithUnsigned()}) {
    for (BO op : ops) {
      const Expression orig = BinaryExpressionExp(
          CastExpressionExp(i, "FLOAT64"), op, ConstantValueExp(ilit));
      const Expression out = rw.Rewrite(orig, RewriteContext::kPredicate);
      EXPECT_EQ(out->ToString().find("CAST"), std::string::npos)
          << out->ToString();
      ExpectPredParity(orig, out, schema, rows);
    }
  }

  // Parameterized NUMERIC(5,2), INT32, and STRING(2) must NOT be stripped.
  const auto n15 = Numeric128::Parse("1.5", 5, 2);
  ASSERT_TRUE(n15.HasValue());
  const Expression narrow_num =
      BinaryExpressionExp(CastExpressionExp(i, "NUMERIC(5,2)"), BO::kEquals,
                          ConstantValueExp(Value::Numeric(n15.Value())));
  EXPECT_EQ(rw.Rewrite(narrow_num, RewriteContext::kPredicate)->ToString(),
            narrow_num->ToString());
  const Expression narrow_i32 =
      BinaryExpressionExp(CastExpressionExp(i, "INT32"), BO::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  EXPECT_EQ(rw.Rewrite(narrow_i32, RewriteContext::kPredicate)->ToString(),
            narrow_i32->ToString());
  const Expression narrow_str = BinaryExpressionExp(
      CastExpressionExp(ColumnValueExp("s"), "STRING(2)"), BO::kEquals,
      ConstantValueExp(Value(std::string("ab"))));
  EXPECT_EQ(rw.Rewrite(narrow_str, RewriteContext::kPredicate)->ToString(),
            narrow_str->ToString());

  // Identity casts including all 4 U3 native temporal types.
  const std::vector<std::tuple<const char*, const char*, Value>> ids = {
      {"i", "INT64", Value(int64_t{7})},
      {"i", "INT", Value(int64_t{7})},
      {"f", "DOUBLE", Value(2.5)},
      {"s", "STRING", Value(std::string("hi"))},
      {"d", "DATE", Value::Date("2024-03-01")},
      {"ts", "TIMESTAMP", Value::Timestamp(TimestampValue{1000, 0, 0})},
      {"dt", "DATETIME", Value::Datetime(TimestampValue{1000, 0, 0})},
      {"tm", "TIME", Value::TimeFromNanos(12345)},
      {"iv", "INTERVAL", Value::Interval(IntervalValue{0, 1, 0})},
  };
  for (const auto& [col, ty, val] : ids) {
    const Expression orig =
        BinaryExpressionExp(CastExpressionExp(ColumnValueExp(col), ty),
                            BO::kEquals, ConstantValueExp(val));
    const Expression out = rw.Rewrite(orig, RewriteContext::kPredicate);
    ASSERT_EQ(out->Type(), TypeTag::kBinaryExp) << ty;
    EXPECT_EQ(out->AsBinaryExpression().Left()->Type(), TypeTag::kColumnValue)
        << ty;
  }
}

TEST(ExpressionRewriteTest, DateArithExtractAndTruncSargable) {
  using BO = BinaryOperation;
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("dt", ValueType::kDatetime),
            Column("ts", ValueType::kTimestamp)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression d = ColumnValueExp("d");
  const Expression dt = ColumnValueExp("dt");
  const Expression ts = ColumnValueExp("ts");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto str = [](const char* s) {
    return ConstantValueExp(Value(std::string(s)));
  };
  const auto mk_dt = [](const char* date_s, int64_t sod, int32_t ns = 0) {
    return Value::Datetime(
        TimestampValue{ParseDateDays(date_s) * kSecondsPerDay + sod, ns, 0});
  };
  const auto mk_ts = [](const char* date_s, int64_t sod, int32_t ns = 0) {
    return Value::Timestamp(
        TimestampValue{ParseDateDays(date_s) * kSecondsPerDay + sod, ns, 0});
  };

  // EXTRACT(YEAR) != and IN with contiguous merge, plus kDatetime.
  const Expression yr_ne = BinaryExpressionExp(
      FunctionCallExp("extract_year", {d}), BO::kNotEquals, i64(2024));
  const Expression yr_ne_rw = rw.Rewrite(yr_ne, RewriteContext::kValue);
  ASSERT_EQ(yr_ne_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(yr_ne_rw->AsBinaryExpression().Op(), BO::kOr);

  const Expression yr_in = InExpressionExp(FunctionCallExp("extract_year", {d}),
                                           {i64(2021), i64(2020), i64(2023)});
  const Expression yr_in_rw = rw.Rewrite(yr_in, RewriteContext::kValue);
  ASSERT_EQ(yr_in_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(yr_in_rw->AsBinaryExpression().Op(), BO::kOr);
  EXPECT_EQ(yr_in_rw->AsBinaryExpression().Left()->AsBinaryExpression().Op(),
            BO::kAnd);
  EXPECT_EQ(yr_in_rw->AsBinaryExpression().Right()->AsBinaryExpression().Op(),
            BO::kAnd);

  const Expression dt_yr = BinaryExpressionExp(
      FunctionCallExp("extract_year", {dt}), BO::kEquals, i64(2024));
  const Expression dt_yr_rw = rw.Rewrite(dt_yr, RewriteContext::kValue);
  ASSERT_EQ(dt_yr_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dt_yr_rw->AsBinaryExpression().Op(), BO::kAnd);

  // YEAR + MONTH -> single month range (including December -> next January).
  const Expression dec = BinaryExpressionExp(
      BinaryExpressionExp(FunctionCallExp("extract_year", {d}), BO::kEquals,
                          i64(2024)),
      BO::kAnd,
      BinaryExpressionExp(FunctionCallExp("extract_month", {d}), BO::kEquals,
                          i64(12)));
  const Expression dec_rw = rw.Rewrite(dec, RewriteContext::kPredicate);
  const auto dec_parts = SplitConjuncts(dec_rw);
  ASSERT_EQ(dec_parts.size(), 2U) << dec_rw->ToString();
  EXPECT_EQ(
      dec_parts[0]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2024-12-01"));
  EXPECT_EQ(
      dec_parts[1]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2025-01-01"));

  // Out-of-range EXTRACT(MONTH).
  const Expression m13 = BinaryExpressionExp(
      FunctionCallExp("extract_month", {d}), BO::kEquals, i64(13));
  const Expression m13_rw = rw.Rewrite(m13, RewriteContext::kPredicate);
  ASSERT_EQ(m13_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(m13_rw->AsConstantValue().GetValue().Truthy());
  EXPECT_EQ(rw.Rewrite(m13, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);

  const Expression m_ge1 = BinaryExpressionExp(
      FunctionCallExp("extract_month", {d}), BO::kGreaterThanEquals, i64(1));
  const Expression m_ge1_rw = rw.Rewrite(m_ge1, RewriteContext::kPredicate);
  ASSERT_EQ(m_ge1_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(m_ge1_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  // DATE_TRUNC DAY, WEEK, ISOWEEK, and non-boundary (=, !=, <, >=).
  const Expression tr_day = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("DAY")}), BO::kEquals,
      ConstantValueExp(Value::Date("2024-03-15")));
  const Expression tr_day_rw = rw.Rewrite(tr_day, RewriteContext::kValue);
  ASSERT_EQ(tr_day_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(tr_day_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(tr_day_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);

  const Expression tr_wk = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("WEEK")}), BO::kEquals,
      ConstantValueExp(Value::Date("2024-03-10")));  // Sunday
  const Expression tr_wk_rw = rw.Rewrite(tr_wk, RewriteContext::kValue);
  const Expression tr_isowk = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("ISOWEEK")}), BO::kEquals,
      ConstantValueExp(Value::Date("2024-03-11")));  // Monday
  const Expression tr_isowk_rw = rw.Rewrite(tr_isowk, RewriteContext::kValue);
  EXPECT_EQ(tr_wk_rw->AsBinaryExpression().Op(), BO::kAnd);
  EXPECT_EQ(tr_isowk_rw->AsBinaryExpression().Op(), BO::kAnd);

  const Expression tr_nb_eq = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("MONTH")}), BO::kEquals,
      ConstantValueExp(Value::Date("2024-03-15")));
  EXPECT_EQ(rw.Rewrite(tr_nb_eq, RewriteContext::kPredicate)->Type(),
            TypeTag::kConstantValue);
  EXPECT_EQ(rw.Rewrite(tr_nb_eq, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);
  const Expression tr_nb_ne = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("MONTH")}), BO::kNotEquals,
      ConstantValueExp(Value::Date("2024-03-15")));
  const Expression tr_nb_lt = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("MONTH")}), BO::kLessThan,
      ConstantValueExp(Value::Date("2024-03-15")));
  const Expression tr_nb_ge = BinaryExpressionExp(
      FunctionCallExp("date_trunc", {d, str("MONTH")}), BO::kGreaterThanEquals,
      ConstantValueExp(Value::Date("2024-03-15")));

  // DATETIME_TRUNC and TIMESTAMP_TRUNC(..., 'UTC') (2-arg & WEEK refused).
  const Expression dt_tr = BinaryExpressionExp(
      FunctionCallExp("datetime_trunc", {dt, str("HOUR")}), BO::kEquals,
      ConstantValueExp(mk_dt("2024-03-15", 3 * 3600)));
  const Expression dt_tr_rw = rw.Rewrite(dt_tr, RewriteContext::kValue);
  EXPECT_EQ(dt_tr_rw->AsBinaryExpression().Op(), BO::kAnd);

  const Expression dt_wk = BinaryExpressionExp(
      FunctionCallExp("datetime_trunc", {dt, str("WEEK")}), BO::kEquals,
      ConstantValueExp(mk_dt("2024-03-10", 0)));
  EXPECT_EQ(rw.Rewrite(dt_wk, RewriteContext::kPredicate)->ToString(),
            dt_wk->ToString());

  const Expression ts_utc = BinaryExpressionExp(
      FunctionCallExp("timestamp_trunc", {ts, str("DAY"), str("UTC")}),
      BO::kEquals, ConstantValueExp(mk_ts("2024-03-15", 0)));
  const Expression ts_utc_rw = rw.Rewrite(ts_utc, RewriteContext::kValue);
  EXPECT_EQ(ts_utc_rw->AsBinaryExpression().Op(), BO::kAnd);
  const Expression ts_utc_lo = BinaryExpressionExp(
      FunctionCallExp("timestamp_trunc", {ts, str("DAY"), str("utc")}),
      BO::kEquals, ConstantValueExp(mk_ts("2024-03-15", 0)));
  EXPECT_EQ(
      rw.Rewrite(ts_utc_lo, RewriteContext::kValue)->AsBinaryExpression().Op(),
      BO::kAnd);

  // Mixed-case "Utc" raises invalid timezone in AST; must NOT rewrite in
  // either temporal_sargable (boundary / ordered) or
  // date_arith_and_extract_sargable (non-boundary = / !=).
  for (const Expression& bad_tz : {
           BinaryExpressionExp(FunctionCallExp("timestamp_trunc",
                                               {ts, str("MONTH"), str("Utc")}),
                               BO::kEquals,
                               ConstantValueExp(mk_ts("2024-03-01", 0))),
           BinaryExpressionExp(FunctionCallExp("timestamp_trunc",
                                               {ts, str("MONTH"), str("Utc")}),
                               BO::kLessThan,
                               ConstantValueExp(mk_ts("2024-03-15", 0))),
           BinaryExpressionExp(FunctionCallExp("timestamp_trunc",
                                               {ts, str("MONTH"), str("Utc")}),
                               BO::kEquals,
                               ConstantValueExp(mk_ts("2024-03-15", 0))),
           BinaryExpressionExp(FunctionCallExp("timestamp_trunc",
                                               {ts, str("MONTH"), str("Utc")}),
                               BO::kNotEquals,
                               ConstantValueExp(mk_ts("2024-03-15", 0))),
       }) {
    EXPECT_EQ(rw.Rewrite(bad_tz, RewriteContext::kValue)->ToString(),
              bad_tz->ToString());
    EXPECT_EQ(rw.Rewrite(bad_tz, RewriteContext::kPredicate)->ToString(),
              bad_tz->ToString());
  }

  // Out-of-range EXTRACT != folds to IS NOT NULL; bounded DATE_SUB WEEK works.
  const Expression m13_ne = BinaryExpressionExp(
      FunctionCallExp("extract_month", {d}), BO::kNotEquals, i64(13));
  const Expression m13_ne_rw = rw.Rewrite(m13_ne, RewriteContext::kPredicate);
  ASSERT_EQ(m13_ne_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(m13_ne_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  const Expression dsub_wk = BinaryExpressionExp(
      BinaryExpressionExp(d, BO::kGreaterThanEquals,
                          ConstantValueExp(Value::Date("2020-01-01"))),
      BO::kAnd,
      BinaryExpressionExp(
          FunctionCallExp("date_sub", {d, IntervalExpressionExp(2, "week")}),
          BO::kEquals, ConstantValueExp(Value::Date("2024-03-01"))));
  const Expression dsub_wk_rw = rw.Rewrite(dsub_wk, RewriteContext::kPredicate);
  ASSERT_EQ(dsub_wk_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dsub_wk_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(
      dsub_wk_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2024-03-15"));

  // Trailing throwing conjunct blocks non-boundary trunc NULL->FALSE collapse,
  // and an unsafe middle conjunct blocks YEAR+MONTH fusion.
  {
    const Schema err_schema(
        "t", {Column("d", ValueType::kDate), Column("y", ValueType::kInt64)});
    ExpressionRewriter erw(ExpressionRuleSet::Default());
    erw.set_schema(&err_schema);
    const Expression div1 = BinaryExpressionExp(
        BinaryExpressionExp(i64(1), BO::kDivide, ColumnValueExp("y")),
        BO::kEquals, i64(1));
    const Expression trail = BinaryExpressionExp(tr_nb_eq, BO::kAnd, div1);
    EXPECT_FALSE(
        erw.Rewrite(trail, RewriteContext::kPredicate)
            ->TryEvaluate(Row({Value(), Value(int64_t{0})}), err_schema)
            .HasValue());
    const Expression mid_unsafe = BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(d, BO::kGreaterThanEquals,
                                ConstantValueExp(Value::Date("2024-01-01"))),
            BO::kAnd, div1),
        BO::kAnd,
        BinaryExpressionExp(
            BinaryExpressionExp(d, BO::kLessThan,
                                ConstantValueExp(Value::Date("2025-01-01"))),
            BO::kAnd,
            BinaryExpressionExp(FunctionCallExp("extract_month", {d}),
                                BO::kEquals, i64(3))));
    EXPECT_NE(erw.Rewrite(mid_unsafe, RewriteContext::kPredicate)
                  ->ToString()
                  .find("extract_month"),
              std::string::npos);
  }

  const Expression ts_2arg = BinaryExpressionExp(
      FunctionCallExp("timestamp_trunc", {ts, str("DAY")}), BO::kEquals,
      ConstantValueExp(mk_ts("2024-03-15", 0)));
  EXPECT_EQ(rw.Rewrite(ts_2arg, RewriteContext::kPredicate)->ToString(),
            ts_2arg->ToString());

  // DATE_ADD/DATE_SUB: unbounded refused, 0 DAY & bounded DAY/MONTH ok.
  const Expression da_unb = BinaryExpressionExp(
      FunctionCallExp("date_add", {d, IntervalExpressionExp(7, "day")}),
      BO::kEquals, ConstantValueExp(Value::Date("2024-03-15")));
  EXPECT_EQ(rw.Rewrite(da_unb, RewriteContext::kPredicate)->ToString(),
            da_unb->ToString());

  const Expression da_zero = BinaryExpressionExp(
      FunctionCallExp("date_add", {d, IntervalExpressionExp(0, "day")}),
      BO::kEquals, ConstantValueExp(Value::Date("2024-03-15")));
  const Expression da_zero_rw = rw.Rewrite(da_zero, RewriteContext::kPredicate);
  EXPECT_EQ(da_zero_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);

  const Expression da_bnd = BinaryExpressionExp(
      BinaryExpressionExp(d, BO::kLessThanEquals,
                          ConstantValueExp(Value::Date("2025-01-01"))),
      BO::kAnd, da_unb);
  const Expression da_bnd_rw = rw.Rewrite(da_bnd, RewriteContext::kPredicate);
  ASSERT_EQ(da_bnd_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(da_bnd_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(
      da_bnd_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2024-03-08"));

  // No date adds 1 clamped month to yield 2024-03-31 (Feb ends on 2024-02-29),
  // so the bounded predicate folds to FALSE; unbounded MONTH stays refused.
  const Expression da_mon_unb = BinaryExpressionExp(
      FunctionCallExp("date_add", {d, IntervalExpressionExp(1, "month")}),
      BO::kEquals, ConstantValueExp(Value::Date("2024-03-31")));
  const Expression da_mon = BinaryExpressionExp(
      BinaryExpressionExp(d, BO::kLessThanEquals,
                          ConstantValueExp(Value::Date("2025-01-01"))),
      BO::kAnd, da_mon_unb);
  const Expression da_mon_rw = rw.Rewrite(da_mon, RewriteContext::kPredicate);
  EXPECT_EQ(rw.Rewrite(da_mon_unb, RewriteContext::kPredicate)->ToString(),
            da_mon_unb->ToString());
  ASSERT_EQ(da_mon_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(da_mon_rw->AsConstantValue().GetValue().Truthy());

  const std::vector<Row> rows = {
      Row({Value(), Value(), Value()}),
      Row({Value::Date("2019-12-31"), mk_dt("2023-12-31", 86399, 999),
           mk_ts("2024-03-14", 86399, 999)}),
      Row({Value::Date("2020-01-01"), mk_dt("2024-01-01", 0),
           mk_ts("2024-03-15", 0)}),
      Row({Value::Date("2021-12-31"), mk_dt("2024-03-15", 3 * 3600),
           mk_ts("2024-03-15", 86399, 500)}),
      Row({Value::Date("2022-01-01"), mk_dt("2024-03-15", 4 * 3600),
           mk_ts("2024-03-16", 0)}),
      Row({Value::Date("2024-03-08"), mk_dt("2024-12-31", 86399),
           mk_ts("2024-03-15", 1234)}),
      Row({Value::Date("2024-03-10"), mk_dt("2025-01-01", 0), Value()}),
      Row({Value::Date("2024-03-11"), Value(), Value()}),
      Row({Value::Date("2024-03-16"), Value(), Value()}),
      Row({Value::Date("2024-03-17"), Value(), Value()}),
      Row({Value::Date("2024-03-31"), Value(), Value()}),
      Row({Value::Date("2024-04-01"), Value(), Value()}),
      Row({Value::Date("2024-12-15"), Value(), Value()}),
      Row({Value::Date("2025-01-01"), Value(), Value()}),
  };
  ExpectValueParity(yr_ne, yr_ne_rw, schema, rows);
  ExpectValueParity(yr_in, yr_in_rw, schema, rows);
  ExpectValueParity(dt_yr, dt_yr_rw, schema, rows);
  ExpectValueParity(tr_day, tr_day_rw, schema, rows);
  ExpectValueParity(tr_wk, tr_wk_rw, schema, rows);
  ExpectValueParity(tr_isowk, tr_isowk_rw, schema, rows);
  ExpectValueParity(tr_nb_lt, rw.Rewrite(tr_nb_lt, RewriteContext::kValue),
                    schema, rows);
  ExpectValueParity(tr_nb_ge, rw.Rewrite(tr_nb_ge, RewriteContext::kValue),
                    schema, rows);
  ExpectValueParity(dt_tr, dt_tr_rw, schema, rows);
  ExpectValueParity(ts_utc, ts_utc_rw, schema, rows);
  ExpectPredParity(dec, dec_rw, schema, rows);
  ExpectPredParity(tr_nb_eq, rw.Rewrite(tr_nb_eq, RewriteContext::kPredicate),
                   schema, rows);
  ExpectPredParity(tr_nb_ne, rw.Rewrite(tr_nb_ne, RewriteContext::kPredicate),
                   schema, rows);
  ExpectPredParity(da_bnd, da_bnd_rw, schema, rows);
  ExpectPredParity(da_mon, da_mon_rw, schema, rows);
}

TEST(ExpressionRewriteTest, LikeRegexPrefixEnvelopeAndStringCaseSimplify) {
  using BO = BinaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {Column("s", ValueType::kVarChar), ci_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  rw.set_pass_limit(4);
  const Expression s = ColumnValueExp("s");
  const Expression ci = ColumnValueExp("ci");
  const auto str = [](std::string v) {
    return ConstantValueExp(Value(std::move(v)));
  };

  // abc%def -> s >= 'abc' AND s < 'abd' AND s LIKE 'abc%def' (idempotent).
  const Expression lk = BinaryExpressionExp(s, BO::kLike, str("abc%def"));
  const Expression lk_rw = rw.Rewrite(lk, RewriteContext::kPredicate);
  const auto lk_parts = SplitConjuncts(lk_rw);
  ASSERT_EQ(lk_parts.size(), 3U) << lk_rw->ToString();
  EXPECT_EQ(
      lk_parts[0]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("abc")));
  EXPECT_EQ(
      lk_parts[1]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("abd")));
  EXPECT_EQ(rw.Rewrite(lk_rw, RewriteContext::kPredicate)->ToString(),
            lk_rw->ToString());

  // Escaped wildcard a\%b% -> [a%b, a%c).
  const Expression esc = BinaryExpressionExp(s, BO::kLike, str(R"(a\%b%)"));
  const auto esc_parts =
      SplitConjuncts(rw.Rewrite(esc, RewriteContext::kPredicate));
  ASSERT_EQ(esc_parts.size(), 3U);
  EXPECT_EQ(
      esc_parts[0]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("a%b")));
  EXPECT_EQ(
      esc_parts[1]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("a%c")));

  // Trailing 0xFF strips cleanly; all-0xFF emits lower bound only.
  const Expression ff1 =
      BinaryExpressionExp(s, BO::kLike, str(std::string("ab\xFF%c", 5)));
  const auto ff1_parts =
      SplitConjuncts(rw.Rewrite(ff1, RewriteContext::kPredicate));
  ASSERT_EQ(ff1_parts.size(), 3U);
  EXPECT_EQ(
      ff1_parts[1]->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value(std::string("ac")));

  const Expression ff_all =
      BinaryExpressionExp(s, BO::kLike, str(std::string("\xFF%c", 3)));
  const auto ff_all_parts =
      SplitConjuncts(rw.Rewrite(ff_all, RewriteContext::kPredicate));
  ASSERT_EQ(ff_all_parts.size(), 2U);

  // Trailing backslash, und:ci, and pure-ASCII abc% are left untouched.
  const Expression bad_bs = BinaryExpressionExp(s, BO::kLike, str("abc%\\"));
  EXPECT_EQ(rw.Rewrite(bad_bs, RewriteContext::kPredicate)->ToString(),
            bad_bs->ToString());
  const Expression ci_lk = BinaryExpressionExp(ci, BO::kLike, str("abc%def"));
  EXPECT_EQ(rw.Rewrite(ci_lk, RewriteContext::kPredicate)->ToString(),
            ci_lk->ToString());
  const Expression pure = BinaryExpressionExp(s, BO::kLike, str("abc%"));
  EXPECT_EQ(rw.Rewrite(pure, RewriteContext::kPredicate)->ToString(),
            pure->ToString());

  // REGEXP_CONTAINS: ^abc[0-9]+, ^abc? -> ab, ^abc|def & invalid ^abc[ refused.
  const Expression re_ok =
      FunctionCallExp("regexp_contains", {s, str("^abc[0-9]+")});
  const Expression re_ok_rw = rw.Rewrite(re_ok, RewriteContext::kPredicate);
  EXPECT_EQ(SplitConjuncts(re_ok_rw).size(), 3U) << re_ok_rw->ToString();
  EXPECT_EQ(rw.Rewrite(re_ok_rw, RewriteContext::kPredicate)->ToString(),
            re_ok_rw->ToString());

  const Expression re_opt =
      FunctionCallExp("regexp_contains", {s, str("^abc?")});
  const auto re_opt_parts =
      SplitConjuncts(rw.Rewrite(re_opt, RewriteContext::kPredicate));
  ASSERT_EQ(re_opt_parts.size(), 3U);
  EXPECT_EQ(re_opt_parts[0]
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value(std::string("ab")));

  const Expression re_alt =
      FunctionCallExp("regexp_contains", {s, str("^abc|def")});
  EXPECT_EQ(rw.Rewrite(re_alt, RewriteContext::kPredicate)->ToString(),
            re_alt->ToString());
  const Expression re_posix =
      FunctionCallExp("regexp_contains", {s, str("^abc[[:alpha:](]|def")});
  EXPECT_EQ(rw.Rewrite(re_posix, RewriteContext::kPredicate)->ToString(),
            re_posix->ToString());
  const Expression re_bad =
      FunctionCallExp("regexp_contains", {s, str("^abc[")});
  EXPECT_EQ(rw.Rewrite(re_bad, RewriteContext::kPredicate)->ToString(),
            re_bad->ToString());

  // LOWER/UPPER impossible ASCII case and LEFT/SUBSTR length contradictions.
  const Expression lo_eq = BinaryExpressionExp(FunctionCallExp("lower", {s}),
                                               BO::kEquals, str("Abc"));
  const Expression lo_eq_rw = rw.Rewrite(lo_eq, RewriteContext::kPredicate);
  ASSERT_EQ(lo_eq_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(lo_eq_rw->AsConstantValue().GetValue().Truthy());
  EXPECT_EQ(rw.Rewrite(lo_eq, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);
  const Expression lo_ci = BinaryExpressionExp(FunctionCallExp("lower", {ci}),
                                               BO::kEquals, str("Abc"));
  EXPECT_EQ(rw.Rewrite(lo_ci, RewriteContext::kPredicate)->Type(),
            TypeTag::kBinaryExp);

  const Expression up_ne = BinaryExpressionExp(FunctionCallExp("upper", {s}),
                                               BO::kNotEquals, str("aBC"));
  EXPECT_EQ(rw.Rewrite(up_ne, RewriteContext::kPredicate)->Type(),
            TypeTag::kUnaryExp);

  const Expression left_long = BinaryExpressionExp(
      FunctionCallExp("left", {s, ConstantValueExp(Value(int64_t{2}))}),
      BO::kEquals, str("abc"));
  const Expression left_long_rw =
      rw.Rewrite(left_long, RewriteContext::kPredicate);
  ASSERT_EQ(left_long_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(left_long_rw->AsConstantValue().GetValue().Truthy());

  const Expression left_zero = BinaryExpressionExp(
      FunctionCallExp("left", {s, ConstantValueExp(Value(int64_t{0}))}),
      BO::kEquals, str(""));
  const Expression left_zero_rw =
      rw.Rewrite(left_zero, RewriteContext::kPredicate);
  ASSERT_EQ(left_zero_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(left_zero_rw->AsUnaryExpression().Op(), UnaryOperation::kIsNotNull);

  const std::vector<Row> rows = {
      Row({Value(), Value()}),
      Row({Value(std::string("")), Value()}),
      Row({Value(std::string("ab")), Value()}),
      Row({Value(std::string("abc")), Value()}),
      Row({Value(std::string("abc123")), Value()}),
      Row({Value(std::string("abcXdef")), Value()}),
      Row({Value(std::string("abd")), Value()}),
  };
  ExpectPredParity(lk, lk_rw, schema, rows);
  ExpectPredParity(re_ok, re_ok_rw, schema, rows);
  ExpectPredParity(re_opt, rw.Rewrite(re_opt, RewriteContext::kPredicate),
                   schema, rows);
  ExpectPredParity(left_zero, left_zero_rw, schema, rows);
}

TEST(ExpressionRewriteTest, CoalesceCaseNullCheckAndSelfComparisonSimplify) {
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  Column pk("pk", ValueType::kInt64);
  pk.SetNotNull(true);
  Column d_nn("d_nn", ValueType::kDouble);
  d_nn.SetNotNull(true);
  const Schema schema(
      "t",
      {pk, Column("x", ValueType::kInt64), Column("y", ValueType::kInt64), d_nn,
       Column("s", ValueType::kVarChar), Column("ts", ValueType::kTimestamp),
       Column("dt", ValueType::kDatetime), Column("tm", ValueType::kTime),
       Column("iv", ValueType::kInterval),
       Column("iv2", ValueType::kInterval)});
  ExpressionRewriter rw_untrusted(ExpressionRuleSet::Default());
  rw_untrusted.set_schema(&schema);
  ExpressionRewriter rw_trusted(ExpressionRuleSet::Default());
  rw_trusted.set_schema(&schema, /*trust_not_null=*/true);

  const Expression pk_e = ColumnValueExp("pk");
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");
  const Expression d = ColumnValueExp("d_nn");
  const Expression s = ColumnValueExp("s");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };

  // Outer-join safety: trust_not_null defaults to false.
  const Expression pk_null = UnaryExpressionExp(pk_e, UO::kIsNull);
  EXPECT_EQ(rw_untrusted.Rewrite(pk_null)->Type(), TypeTag::kUnaryExp);
  const Expression pk_null_t = rw_trusted.Rewrite(pk_null);
  ASSERT_EQ(pk_null_t->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(pk_null_t->AsConstantValue().GetValue().Truthy());
  const Expression pk_nn_t =
      rw_trusted.Rewrite(UnaryExpressionExp(pk_e, UO::kIsNotNull));
  ASSERT_EQ(pk_nn_t->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(pk_nn_t->AsConstantValue().GetValue().Truthy());

  // COALESCE truncation respects trust_not_null and refuses mixed INT64/DOUBLE.
  const Expression coal_pk = FunctionCallExp("coalesce", {pk_e, i64(-1)});
  EXPECT_EQ(rw_untrusted.Rewrite(coal_pk)->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(rw_trusted.Rewrite(coal_pk)->Type(), TypeTag::kColumnValue);
  const Expression coal_mix =
      FunctionCallExp("coalesce", {pk_e, ConstantValueExp(Value(1.5))});
  EXPECT_EQ(rw_trusted.Rewrite(coal_mix)->Type(), TypeTag::kFunctionCallExp);

  // COALESCE(x, y) IS [NOT] NULL expands to AND / OR.
  const Expression coal_is_null =
      UnaryExpressionExp(FunctionCallExp("coalesce", {x, y}), UO::kIsNull);
  EXPECT_EQ(rw_untrusted.Rewrite(coal_is_null)->AsBinaryExpression().Op(),
            BO::kAnd);
  const Expression coal_is_nn =
      UnaryExpressionExp(FunctionCallExp("coalesce", {x, y}), UO::kIsNotNull);
  EXPECT_EQ(rw_untrusted.Rewrite(coal_is_nn)->AsBinaryExpression().Op(),
            BO::kOr);

  // COALESCE(x, 0) = 5 -> x = 5; COALESCE(x, 0) = 0 -> x IS NULL OR x = 0.
  const Expression c_eq5 = BinaryExpressionExp(
      FunctionCallExp("coalesce", {x, i64(0)}), BO::kEquals, i64(5));
  const Expression c_eq5_rw =
      rw_untrusted.Rewrite(c_eq5, RewriteContext::kPredicate);
  ASSERT_EQ(c_eq5_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(c_eq5_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(c_eq5_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);

  const Expression c_eq0 = BinaryExpressionExp(
      FunctionCallExp("coalesce", {x, i64(0)}), BO::kEquals, i64(0));
  const Expression c_eq0_rw =
      rw_untrusted.Rewrite(c_eq0, RewriteContext::kPredicate);
  ASSERT_EQ(c_eq0_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(c_eq0_rw->AsBinaryExpression().Op(), BO::kOr);

  // COALESCE(d, NaN) != NaN -> d IS NULL OR d != NaN (parity on NULL/1.0/NaN).
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Expression c_nan = BinaryExpressionExp(
      FunctionCallExp("coalesce", {d, ConstantValueExp(Value(nan))}),
      BO::kNotEquals, ConstantValueExp(Value(nan)));
  const Expression c_nan_rw =
      rw_untrusted.Rewrite(c_nan, RewriteContext::kPredicate);
  const auto mk_drow = [](const Value& dv) {
    return Row({Value(int64_t{1}), Value(), Value(), dv, Value(), Value(),
                Value(), Value(), Value(), Value()});
  };
  ExpectPredParity(
      c_nan, c_nan_rw, schema,
      {mk_drow(Value()), mk_drow(Value(1.0)), mk_drow(Value(nan))});

  // CASE WHEN c THEN TRUE ELSE FALSE END -> c IS TRUE; duplicate WHEN; nested
  // CASE in ELSE flattened.
  const Expression cond1 = BinaryExpressionExp(x, BO::kEquals, i64(1));
  const Expression cond2 = BinaryExpressionExp(x, BO::kEquals, i64(2));
  const Expression case_tf = CaseExpressionExp({{cond1, i64(1)}}, i64(0));
  const Expression case_tf_rw = rw_untrusted.Rewrite(case_tf);
  ASSERT_EQ(case_tf_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(case_tf_rw->AsUnaryExpression().Op(), UO::kIsTrue);
  const Expression case_ft = CaseExpressionExp({{cond1, i64(0)}}, i64(1));
  const Expression case_ft_rw = rw_untrusted.Rewrite(case_ft);
  ASSERT_EQ(case_ft_rw->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(case_ft_rw->AsUnaryExpression().Op(), UO::kIsNotTrue);

  const Expression case_dup =
      CaseExpressionExp({{cond1, i64(10)}, {cond1, i64(20)}}, i64(30));
  const Expression case_dup_rw = rw_untrusted.Rewrite(case_dup);
  ASSERT_EQ(case_dup_rw->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(case_dup_rw->AsCaseExpression().when_clauses_.size(), 1U);

  const Expression case_nest = CaseExpressionExp(
      {{cond1, i64(10)}}, CaseExpressionExp({{cond2, i64(20)}}, i64(30)));
  const Expression case_nest_rw = rw_untrusted.Rewrite(case_nest);
  ASSERT_EQ(case_nest_rw->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(case_nest_rw->AsCaseExpression().when_clauses_.size(), 2U);

  // IS DISTINCT FROM: NOT NULL INT64 reduces to !=, NOT NULL DOUBLE does NOT.
  const Expression pk_idf =
      BinaryExpressionExp(pk_e, BO::kIsDistinctFrom, i64(1));
  EXPECT_EQ(rw_untrusted.Rewrite(pk_idf)->AsBinaryExpression().Op(),
            BO::kIsDistinctFrom);
  EXPECT_EQ(rw_trusted.Rewrite(pk_idf)->AsBinaryExpression().Op(),
            BO::kNotEquals);
  const Expression d_idf =
      BinaryExpressionExp(d, BO::kIsDistinctFrom, ConstantValueExp(Value(1.0)));
  EXPECT_EQ(rw_trusted.Rewrite(d_idf)->AsBinaryExpression().Op(),
            BO::kIsDistinctFrom);

  // R_InnerJoinNN skips injecting pk IS NOT NULL when trust_not_null=true.
  const Expression join_eq =
      BinaryExpressionExp(BinaryExpressionExp(pk_e, BO::kEquals, x), BO::kAnd,
                          BinaryExpressionExp(y, BO::kEquals, i64(1)));
  const Expression join_rw =
      rw_trusted.Rewrite(join_eq, RewriteContext::kPredicate);
  EXPECT_EQ(join_rw->ToString().find("IS NOT NULL pk"), std::string::npos)
      << join_rw->ToString();
  EXPECT_NE(join_rw->ToString().find("IS NOT NULL x"), std::string::npos)
      << join_rw->ToString();

  // contradiction_from_null_eq covers ordered comparisons and LIKE; keeps
  // throwing operands.
  EXPECT_TRUE(rw_untrusted
                  .Rewrite(BinaryExpressionExp(x, BO::kLessThan,
                                               ConstantValueExp(Value())))
                  ->AsConstantValue()
                  .GetValue()
                  .IsNull());
  EXPECT_TRUE(
      rw_untrusted
          .Rewrite(BinaryExpressionExp(s, BO::kLike, ConstantValueExp(Value())))
          ->AsConstantValue()
          .GetValue()
          .IsNull());
  const Expression div_null =
      BinaryExpressionExp(BinaryExpressionExp(i64(1), BO::kDivide, x),
                          BO::kLessThan, ConstantValueExp(Value()));
  EXPECT_EQ(rw_untrusted.Rewrite(div_null)->Type(), TypeTag::kBinaryExp);

  // comparison_self_simplify: INT64 + 4 U3 native temporals, excludes DOUBLE.
  for (const char* cname : {"x", "ts", "dt", "tm", "iv"}) {
    const Expression c = ColumnValueExp(cname);
    const Expression eq = BinaryExpressionExp(c, BO::kEquals, c);
    EXPECT_EQ(rw_untrusted.Rewrite(eq, RewriteContext::kValue)->Type(),
              TypeTag::kBinaryExp)
        << cname;
    const Expression eq_p =
        rw_untrusted.Rewrite(eq, RewriteContext::kPredicate);
    ASSERT_EQ(eq_p->Type(), TypeTag::kUnaryExp) << cname;
    EXPECT_EQ(eq_p->AsUnaryExpression().Op(), UO::kIsNotNull) << cname;
    const Expression lt_p = rw_untrusted.Rewrite(
        BinaryExpressionExp(c, BO::kLessThan, c), RewriteContext::kPredicate);
    ASSERT_EQ(lt_p->Type(), TypeTag::kConstantValue) << cname;
    EXPECT_FALSE(lt_p->AsConstantValue().GetValue().Truthy()) << cname;
  }
  const Expression pk_self = rw_trusted.Rewrite(
      BinaryExpressionExp(pk_e, BO::kEquals, pk_e), RewriteContext::kPredicate);
  ASSERT_EQ(pk_self->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(pk_self->AsConstantValue().GetValue().Truthy());

  const Expression d_self = BinaryExpressionExp(d, BO::kEquals, d);
  EXPECT_EQ(rw_trusted.Rewrite(d_self, RewriteContext::kPredicate)->Type(),
            TypeTag::kBinaryExp);

  // Native kInterval participates in ResolveSBType / NoThrow.
  {
    const ScopedActiveRewriteSchema scope(&schema);
    EXPECT_TRUE(ExpressionCannotThrowForPlanner(BinaryExpressionExp(
        ColumnValueExp("iv"), BO::kLessThan, ColumnValueExp("iv2"))));
  }
}

TEST(ExpressionRewriteTest, OrVarcharInEnvelopeConvergesWithPruneIn) {
  using BO = BinaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "t", {Column("x", ValueType::kVarChar), Column("p", ValueType::kInt64),
            Column("q", ValueType::kInt64), ci_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  rw.set_pass_limit(6);
  const Expression x = ColumnValueExp("x");
  const Expression p = ColumnValueExp("p");
  const Expression q = ColumnValueExp("q");
  const auto str = [](const char* s) {
    return ConstantValueExp(Value(std::string(s)));
  };
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };

  const Expression p1 = BinaryExpressionExp(p, BO::kEquals, i64(1));
  const Expression q2 = BinaryExpressionExp(q, BO::kEquals, i64(2));
  const Expression or_expr = BinaryExpressionExp(
      BinaryExpressionExp(BinaryExpressionExp(x, BO::kEquals, str("a")),
                          BO::kAnd, p1),
      BO::kOr,
      BinaryExpressionExp(BinaryExpressionExp(x, BO::kEquals, str("b")),
                          BO::kAnd, q2));

  const Expression out = rw.Rewrite(or_expr, RewriteContext::kPredicate);
  const auto parts = SplitConjuncts(out);
  ASSERT_EQ(parts.size(), 2U) << out->ToString();
  ASSERT_EQ(parts[0]->Type(), TypeTag::kInExp);
  EXPECT_EQ(parts[0]->AsInExpression().list_.size(), 2U);
  EXPECT_EQ(rw.Rewrite(out, RewriteContext::kPredicate)->ToString(),
            out->ToString());

  // Interaction with prune_in_with_compare: x != 'a' shrinks x IN ('a','b') to
  // x = 'b' without re-adding x IN ('a','b') in a loop.
  const Expression with_ne = BinaryExpressionExp(
      or_expr, BO::kAnd, BinaryExpressionExp(x, BO::kNotEquals, str("a")));
  const Expression with_ne_rw = rw.Rewrite(with_ne, RewriteContext::kPredicate);
  EXPECT_EQ(rw.Rewrite(with_ne_rw, RewriteContext::kPredicate)->ToString(),
            with_ne_rw->ToString());

  // Throwing disjunct is refused so prepending x IN (...) cannot mask errors.
  const Expression throwing_or = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(x, BO::kEquals, str("a")), BO::kAnd,
          BinaryExpressionExp(BinaryExpressionExp(i64(1), BO::kDivide, p),
                              BO::kEquals, i64(1))),
      BO::kOr,
      BinaryExpressionExp(BinaryExpressionExp(x, BO::kEquals, str("b")),
                          BO::kAnd, q2));
  EXPECT_EQ(rw.Rewrite(throwing_or, RewriteContext::kPredicate)->ToString(),
            throwing_or->ToString());

  // und:ci is refused.
  const Expression ci = ColumnValueExp("ci");
  const Expression ci_or = BinaryExpressionExp(
      BinaryExpressionExp(BinaryExpressionExp(ci, BO::kEquals, str("a")),
                          BO::kAnd, p1),
      BO::kOr,
      BinaryExpressionExp(BinaryExpressionExp(ci, BO::kEquals, str("b")),
                          BO::kAnd, q2));
  EXPECT_EQ(rw.Rewrite(ci_or, RewriteContext::kPredicate)->ToString(),
            ci_or->ToString());

  const std::vector<Row> rows = {
      Row({Value(), Value(int64_t{1}), Value(int64_t{2}), Value()}),
      Row({Value(std::string("a")), Value(int64_t{1}), Value(int64_t{0}),
           Value()}),
      Row({Value(std::string("a")), Value(int64_t{0}), Value(int64_t{2}),
           Value()}),
      Row({Value(std::string("b")), Value(int64_t{0}), Value(int64_t{2}),
           Value()}),
      Row({Value(std::string("c")), Value(int64_t{1}), Value(int64_t{2}),
           Value()}),
  };
  ExpectPredParity(or_expr, out, schema, rows);
  ExpectPredParity(with_ne, with_ne_rw, schema, rows);

  // Confirm Default() rule-set counts (60 total) and zero untyped Any() roots.
  const ExpressionRuleSet& def = ExpressionRuleSet::Default();
  EXPECT_EQ(def.Rules().size(), 60U);
  EXPECT_FALSE(def.Contains("is_null_of_null_check"));
  EXPECT_FALSE(def.Contains("is_not_null_of_null_check"));
  for (const ExpressionRule& r : def.Rules()) {
    EXPECT_NE(r.RootTypeMask(), 0U) << r.Name();
  }
}

TEST(ExpressionRewriteTest, DatePlusIntervalLiteralIsPlannerPushdownSafe) {
  const Schema schema("date_dim", {Column("d_date", ValueType::kDate)});
  const Expression base_date =
      CastExpressionExp(ConstantValueExp(Value(std::string("2000-08-26"))),
                        "DATE", /*return_null_on_error=*/false);
  const Expression upper = BinaryExpressionExp(
      base_date, BinaryOperation::kAdd,
      ConstantValueExp(
          Value::Interval(IntervalValue{.months = 0, .days = 30})));
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp(ColumnName("date_dim", "d_date")),
                          BinaryOperation::kLessThanEquals, upper);

  const ScopedActiveRewriteSchema scope(&schema);
  EXPECT_TRUE(ExpressionCannotThrowForPlanner(pred));
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression folded = rw.Rewrite(pred, RewriteContext::kPredicate);
  ASSERT_EQ(folded->Type(), TypeTag::kBinaryExp);
  const Expression& rhs = folded->AsBinaryExpression().Right();
  ASSERT_EQ(rhs->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rhs->AsConstantValue().GetValue(), Value::Date("2000-09-25"));
}

TEST(ExpressionRewriteTest, FalseOrCastNullPreservesNullInValueContext) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Expression cast_null = CastExpressionExp(
      ConstantValueExp(Value()), "BOOL", /*return_null_on_error=*/false);
  const Expression false_or_null = BinaryExpressionExp(
      ConstantValueExp(Value(false)), BinaryOperation::kOr, cast_null);
  const Expression not_false_or_null =
      UnaryExpressionExp(false_or_null, UnaryOperation::kNot);
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);

  const Expression val_rw = rw.Rewrite(false_or_null, RewriteContext::kValue);
  const Expression not_rw =
      rw.Rewrite(not_false_or_null, RewriteContext::kValue);
  const Row empty_row;
  const StatusOr<Value> val_eval = val_rw->TryEvaluate(empty_row, schema);
  const StatusOr<Value> not_eval = not_rw->TryEvaluate(empty_row, schema);

  ASSERT_TRUE(val_eval.HasValue());
  EXPECT_TRUE(val_eval.Value().IsNull());
  ASSERT_TRUE(not_eval.HasValue());
  EXPECT_TRUE(not_eval.Value().IsNull());
}

TEST(ExpressionRewriteTest, SameDoesNotCollapseUnsignedJsonOrFromIfBranches) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const Expression cond =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression inner_cond =
      BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression signed_vs_unsigned =
      CaseExpressionExp({{cond, ConstantValueExp(Value(int64_t{1}))}},
                        ConstantValueExp(Value(int64_t{1}).WithUnsigned()));
  const Expression str_vs_json =
      CaseExpressionExp({{cond, ConstantValueExp(Value(std::string("1")))}},
                        ConstantValueExp(Value(std::string("1")).WithJson()));
  const Expression inner_case(std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {inner_cond, ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{2})), /*from_if=*/false));
  const Expression inner_if(std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {inner_cond, ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{2})), /*from_if=*/true));
  const Expression inner_if_copy(std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {inner_cond, ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{2})), /*from_if=*/true));
  const Expression in_u =
      InExpressionExp(ColumnValueExp("x"),
                      {ConstantValueExp(Value(int64_t{1})),
                       ConstantValueExp(Value(int64_t{1}).WithUnsigned())});
  const Expression in_j =
      InExpressionExp(ColumnValueExp("s"),
                      {ConstantValueExp(Value(std::string("1"))),
                       ConstantValueExp(Value(std::string("1")).WithJson())});
  const Expression in_case_vs_if =
      InExpressionExp(ColumnValueExp("x"), {inner_case, inner_if});
  const Expression in_if_dup =
      InExpressionExp(ColumnValueExp("x"), {inner_if, inner_if_copy});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);

  const Expression rw_u =
      rw.Rewrite(signed_vs_unsigned, RewriteContext::kValue);
  const Expression rw_j = rw.Rewrite(str_vs_json, RewriteContext::kValue);
  const Expression rw_in_u = rw.Rewrite(in_u, RewriteContext::kValue);
  const Expression rw_in_j = rw.Rewrite(in_j, RewriteContext::kValue);
  const Expression rw_in_if = rw.Rewrite(in_case_vs_if, RewriteContext::kValue);
  const Expression rw_in_dup = rw.Rewrite(in_if_dup, RewriteContext::kValue);

  EXPECT_EQ(rw_u->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(rw_j->Type(), TypeTag::kCaseExp);
  ASSERT_EQ(rw_in_u->Type(), TypeTag::kInExp);
  EXPECT_EQ(rw_in_u->AsInExpression().list_.size(), 2U);
  ASSERT_EQ(rw_in_j->Type(), TypeTag::kInExp);
  EXPECT_EQ(rw_in_j->AsInExpression().list_.size(), 2U);
  ASSERT_EQ(rw_in_if->Type(), TypeTag::kInExp);
  EXPECT_EQ(rw_in_if->AsInExpression().list_.size(), 2U);
  ASSERT_EQ(rw_in_dup->Type(), TypeTag::kInExp);
  EXPECT_EQ(rw_in_dup->AsInExpression().list_.size(), 1U);
}

TEST(ExpressionRewriteTest, OpTraitsAndComparisonHelpersAreConsistent) {
  static_assert(FlipComparison(BinaryOperation::kLessThan) ==
                BinaryOperation::kGreaterThan);
  static_assert(FlipComparison(BinaryOperation::kLessThanEquals) ==
                BinaryOperation::kGreaterThanEquals);
  static_assert(FlipComparison(BinaryOperation::kEquals) ==
                BinaryOperation::kEquals);
  static_assert(NegateComparison(BinaryOperation::kLessThan) ==
                BinaryOperation::kGreaterThanEquals);
  static_assert(IsRelationalComparison(BinaryOperation::kGreaterThan));
  static_assert(!IsRelationalComparison(BinaryOperation::kIsDistinctFrom));

  const OpTraits rev = GetScalarFunctionTraits(ScalarFunctionId::kByteReverse);
  const OpTraits flr = GetScalarFunctionTraits(ScalarFunctionId::kFloor);
  const OpTraits safe_add = GetScalarFunctionTraits(ScalarFunctionId::kSafeAdd);
  const OpTraits nullif = GetScalarFunctionTraits(ScalarFunctionId::kNullif);
  const OpTraits rand_tr = GetScalarFunctionTraits(ScalarFunctionId::kRand);
  const OpTraits cur_dt =
      GetScalarFunctionTraits(ScalarFunctionId::kCurrentDate);
  const OpTraits unk = GetScalarFunctionTraits(ScalarFunctionId::kUnknown);
  const OpTraits is_err = GetScalarFunctionTraits(ScalarFunctionId::kIserror);

  EXPECT_TRUE(rev.injective);
  EXPECT_EQ(rev.monotonicity, Monotonicity::kNone);
  EXPECT_FALSE(flr.injective);
  EXPECT_EQ(flr.monotonicity, Monotonicity::kAsc);
  EXPECT_TRUE(safe_add.null_strict);
  EXPECT_FALSE(safe_add.non_null_on_non_null);
  EXPECT_FALSE(is_err.null_strict);
  EXPECT_TRUE(is_err.non_null_on_non_null);
  for (ScalarFunctionId id :
       {ScalarFunctionId::kBitCastToInt64, ScalarFunctionId::kBitCastToUint64,
        ScalarFunctionId::kUnixDate}) {
    const OpTraits tr = GetScalarFunctionTraits(id);
    EXPECT_FALSE(tr.injective);
    EXPECT_EQ(tr.monotonicity, Monotonicity::kNone);
  }
  EXPECT_FALSE(nullif.null_strict);
  EXPECT_FALSE(nullif.non_null_on_non_null);
  EXPECT_EQ(rand_tr.volatility, Volatility::kVolatile);
  EXPECT_EQ(cur_dt.volatility, Volatility::kStable);
  EXPECT_EQ(unk.volatility, Volatility::kVolatile);
  EXPECT_FALSE(unk.null_strict);
  EXPECT_FALSE(unk.non_null_on_non_null);
  EXPECT_TRUE(GetAggregateTraits(AggregationType::kSum).supports_partial_mode);
  EXPECT_TRUE(GetAggregateTraits(AggregationType::kAvg).supports_partial_mode);
  EXPECT_TRUE(GetAggregateTraits(AggregationType::kMin).idempotent_distinct);
  EXPECT_TRUE(GetAggregateTraits(AggregationType::kCount).empty_is_zero);
  EXPECT_FALSE(
      GetAggregateTraits(AggregationType::kArrayAgg).ignores_nulls_default);
  EXPECT_FALSE(GetAggregateTraits(AggregationType::kAnyValue).is_deterministic);
}

TEST(ExpressionRewriteTest, SummarizeEffectsNumericBytesLookupAndSoundness) {
  using BO = BinaryOperation;
  Column cb("flag", ValueType::kInt64);
  cb.SetBool(true);
  Column cu("u", ValueType::kInt64);
  cu.SetUnsigned(true);
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), cu, cb,
            Column("d", ValueType::kDouble), Column("n", ValueType::kNumeric),
            Column("b", ValueType::kBytes), Column("s", ValueType::kVarChar)});
  const ColumnLookupFn lookup = [&](const ColumnName& cn) -> const Column* {
    const int off = schema.Offset(cn);
    return off >= 0 ? &schema.GetColumn(static_cast<size_t>(off)) : nullptr;
  };
  const Expression i = ColumnValueExp("i");
  const Expression u = ColumnValueExp("u");
  const Expression d = ColumnValueExp("d");
  const Expression n = ColumnValueExp("n");
  const Expression b = ColumnValueExp("b");
  const Expression s = ColumnValueExp("s");
  const Expression p0 = std::make_shared<ParameterSlot>(0, Value(int64_t{7}));
  const Expression q =
      std::make_shared<QueryExpression>(nullptr, nullptr, false, false);

  const auto n_eq_i =
      SummarizeEffects(BinaryExpressionExp(n, BO::kEquals, i), &schema);
  const auto n_lt_u =
      SummarizeEffects(BinaryExpressionExp(n, BO::kLessThan, u), lookup);
  const auto n_df_d =
      SummarizeEffects(BinaryExpressionExp(n, BO::kIsDistinctFrom, d), &schema);
  const auto b_lt_b =
      SummarizeEffects(BinaryExpressionExp(b, BO::kLessThan, b), lookup);
  const auto b_eq_s =
      SummarizeEffects(BinaryExpressionExp(b, BO::kEquals, s), &schema);
  const auto d_add_d =
      SummarizeEffects(BinaryExpressionExp(d, BO::kAdd, d), &schema);
  const auto s_add_s =
      SummarizeEffects(BinaryExpressionExp(s, BO::kAdd, s), &schema);
  const auto i_and_i =
      SummarizeEffects(BinaryExpressionExp(i, BO::kAnd, i), &schema);
  const auto i_add_0 = SummarizeEffects(
      BinaryExpressionExp(i, BO::kAdd, ConstantValueExp(Value(int64_t{0}))),
      &schema);
  const auto zero_sub_i =
      SummarizeEffects(BinaryExpressionExp(ConstantValueExp(Value(int64_t{0})),
                                           BO::kSubtract, i),
                       &schema);
  const auto abs_d = SummarizeEffects(FunctionCallExp("abs", {d}), &schema);
  const auto abs_i = SummarizeEffects(FunctionCallExp("abs", {i}), &schema);
  const auto trim2 = SummarizeEffects(
      FunctionCallExp("trim", {s, ConstantValueExp(Value(std::string("x")))}),
      &schema);
  const auto blen =
      SummarizeEffects(FunctionCallExp("byte_length", {b}), &schema);
  const auto bcnt_i =
      SummarizeEffects(FunctionCallExp("bit_count", {i}), &schema);
  const auto bcnt_b =
      SummarizeEffects(FunctionCallExp("bit_count", {b}), &schema);
  const auto ieee =
      SummarizeEffects(FunctionCallExp("ieee_divide", {d, i}), &schema);
  const auto param_eq =
      SummarizeEffects(BinaryExpressionExp(i, BO::kEquals, p0), &schema);
  const auto rand_s = SummarizeEffects(FunctionCallExp("rand", {}), &schema);
  const auto qry_s =
      SummarizeEffects(BinaryExpressionExp(i, BO::kEquals, q), &schema);
  const auto agg_s = SummarizeEffects(
      AggregateExpressionExp(AggregationType::kSum, i), &schema);
  const auto null_s = SummarizeEffects(Expression{}, &schema);

  EXPECT_TRUE(n_eq_i.SafeToPushDown());
  EXPECT_EQ(n_eq_i.error_class, ErrorClass::kTotal);
  EXPECT_TRUE(n_lt_u.SafeToPushDown());
  EXPECT_TRUE(n_df_d.SafeToPushDown());
  EXPECT_TRUE(b_lt_b.SafeToPushDown());
  EXPECT_TRUE(b_eq_s.may_throw);
  EXPECT_TRUE(d_add_d.may_throw);
  EXPECT_TRUE(s_add_s.may_throw);
  EXPECT_TRUE(i_and_i.may_throw);
  EXPECT_FALSE(i_add_0.may_throw);
  EXPECT_TRUE(zero_sub_i.may_throw);
  EXPECT_FALSE(abs_d.may_throw);
  EXPECT_TRUE(abs_i.may_throw);
  EXPECT_FALSE(trim2.may_throw);
  EXPECT_FALSE(blen.may_throw);
  EXPECT_FALSE(bcnt_i.may_throw);
  EXPECT_TRUE(bcnt_b.may_throw);
  EXPECT_FALSE(ieee.may_throw);
  EXPECT_TRUE(param_eq.has_param_slot);
  EXPECT_TRUE(param_eq.may_throw);
  EXPECT_TRUE(rand_s.IsVolatile());
  EXPECT_FALSE(rand_s.IsPure());
  EXPECT_TRUE(qry_s.has_query);
  EXPECT_FALSE(qry_s.is_deterministic);
  EXPECT_TRUE(ExpressionContainsQuery(BinaryExpressionExp(i, BO::kEquals, q)));
  EXPECT_FALSE(ExpressionContainsQuery(i));
  EXPECT_TRUE(IsPureScalarExpression(d));
  EXPECT_FALSE(IsPureScalarExpression(q));
  EXPECT_TRUE(agg_s.has_aggregate);
  EXPECT_FALSE(agg_s.is_deterministic);
  EXPECT_TRUE(null_s.may_throw);
  EXPECT_FALSE(null_s.is_deterministic);

  const auto d_div_2 = SummarizeEffects(
      BinaryExpressionExp(d, BO::kDivide, ConstantValueExp(Value(2.0))),
      &schema);
  const auto i_div_2 = SummarizeEffects(
      BinaryExpressionExp(i, BO::kDivide, ConstantValueExp(Value(int64_t{2}))),
      &schema);
  const auto u_div_2 = SummarizeEffects(
      BinaryExpressionExp(u, BO::kDivide,
                          ConstantValueExp(Value(int64_t{2}).WithUnsigned())),
      &schema);
  const auto i_div_neg2 = SummarizeEffects(
      BinaryExpressionExp(i, BO::kDivide, ConstantValueExp(Value(int64_t{-2}))),
      &schema);
  const auto d_div_half = SummarizeEffects(
      BinaryExpressionExp(d, BO::kDivide, ConstantValueExp(Value(0.5))),
      &schema);
  const auto d_div_0 = SummarizeEffects(
      BinaryExpressionExp(d, BO::kDivide, ConstantValueExp(Value(0.0))),
      &schema);
  const auto d_div_d =
      SummarizeEffects(BinaryExpressionExp(d, BO::kDivide, d), &schema);
  const auto i_div_0 = SummarizeEffects(
      BinaryExpressionExp(i, BO::kDivide, ConstantValueExp(Value(int64_t{0}))),
      &schema);
  const auto i_div_neg1 = SummarizeEffects(
      BinaryExpressionExp(i, BO::kDivide, ConstantValueExp(Value(int64_t{-1}))),
      &schema);
  const auto flag_div_2 =
      SummarizeEffects(BinaryExpressionExp(ColumnValueExp("flag"), BO::kDivide,
                                           ConstantValueExp(Value(int64_t{2}))),
                       &schema);
  EXPECT_FALSE(d_div_2.may_throw);
  EXPECT_FALSE(i_div_2.may_throw);
  EXPECT_FALSE(u_div_2.may_throw);
  EXPECT_FALSE(i_div_neg2.may_throw);
  EXPECT_TRUE(d_div_half.may_throw);
  EXPECT_TRUE(d_div_0.may_throw);
  EXPECT_TRUE(d_div_d.may_throw);
  EXPECT_TRUE(i_div_0.may_throw);
  EXPECT_TRUE(i_div_neg1.may_throw);
  EXPECT_TRUE(flag_div_2.may_throw);

  const Expression or_chain =
      BinaryExpressionExp(BinaryExpressionExp(i, BO::kOr, d), BO::kOr, s);
  const auto parts = SplitDisjuncts(or_chain);
  ASSERT_EQ(parts.size(), 3U);
  const Expression empty_or = CombineDisjuncts({});
  ASSERT_EQ(empty_or->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(empty_or->AsConstantValue().GetValue().Truthy());
}

TEST(ExpressionRewriteTest, PartialAggModeCombineBigNumericAndWithChildren) {
  const Schema schema("t", {Column("x", ValueType::kBytes)});
  auto comb = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                    ColumnValueExp("x"), false);
  comb->SetPartialMode(PartialAggMode::kCombine);
  comb->SetArrayElementSqlType("BIGNUMERIC");
  auto fin_sum = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("x"), false);
  fin_sum->SetPartialMode(PartialAggMode::kFinal);
  fin_sum->SetArrayElementSqlType("BIGNUMERIC");
  auto fin_avg = std::make_shared<AggregateExpression>(
      AggregationType::kAvg, ColumnValueExp("x"), false);
  fin_avg->SetPartialMode(PartialAggMode::kFinal);
  fin_avg->SetArrayElementSqlType("BIGNUMERIC");

  const Expression rebuilt =
      WithExpressionChildren(comb, {ColumnValueExp("y")});

  EXPECT_EQ(comb->ResultType(schema).GetType(), TypeTag::kBytes);
  EXPECT_NE(comb->ToString().find(" COMBINE"), std::string::npos);
  EXPECT_EQ(fin_sum->ResultType(schema).GetType(), TypeTag::kNumeric);
  EXPECT_EQ(fin_avg->ResultType(schema).GetType(), TypeTag::kNumeric);
  ASSERT_EQ(rebuilt->Type(), TypeTag::kAggregateExp);
  EXPECT_EQ(rebuilt->AsAggregateExpression().GetPartialMode(),
            PartialAggMode::kCombine);
  EXPECT_EQ(rebuilt->AsAggregateExpression().ArrayElementSqlType(),
            "BIGNUMERIC");
}

TEST(ExpressionRewriteTest, SargSimplifyMergesIntersectsAndPreservesErrors) {
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bool_col("flag", ValueType::kInt64);
  bool_col.SetBool(true);
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("s", ValueType::kVarChar), Column("x", ValueType::kDouble),
            Column("d", ValueType::kDate), ci_col, bool_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression a = ColumnValueExp("a");
  const Expression b = ColumnValueExp("b");
  const Expression x = ColumnValueExp("x");
  const Expression ci = ColumnValueExp("ci");
  const Expression flag = ColumnValueExp("flag");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto str = [](const char* v) {
    return ConstantValueExp(Value(std::string(v)));
  };
  const auto bin = [](Expression l, BO op, Expression r) {
    return BinaryExpressionExp(std::move(l), op, std::move(r));
  };

  const Expression q30 =
      bin(bin(bin(a, BO::kGreaterThanEquals, i64(1)), BO::kAnd,
              bin(a, BO::kLessThanEquals, i64(3))),
          BO::kOr,
          bin(bin(a, BO::kGreaterThanEquals, i64(2)), BO::kAnd,
              bin(a, BO::kLessThanEquals, i64(4))));
  const Expression adj =
      bin(bin(bin(a, BO::kGreaterThanEquals, i64(1)), BO::kAnd,
              bin(a, BO::kLessThanEquals, i64(2))),
          BO::kOr,
          bin(bin(a, BO::kGreaterThanEquals, i64(3)), BO::kAnd,
              bin(a, BO::kLessThanEquals, i64(4))));
  const Expression empty_gap = bin(bin(a, BO::kGreaterThan, i64(5)), BO::kAnd,
                                   bin(a, BO::kLessThan, i64(6)));
  const Expression singleton =
      bin(bin(a, BO::kGreaterThanEquals, i64(5)), BO::kAnd,
          bin(a, BO::kLessThanEquals, i64(5)));
  const Expression in_empty = bin(InExpressionExp(a, {i64(1), i64(2)}),
                                  BO::kAnd, bin(a, BO::kGreaterThan, i64(5)));
  const Expression in_prune =
      bin(InExpressionExp(a, {i64(1), i64(5), i64(10)}), BO::kAnd,
          bin(a, BO::kGreaterThanEquals, i64(3)));
  const Expression ne_fold = bin(bin(a, BO::kNotEquals, i64(1)), BO::kAnd,
                                 bin(a, BO::kNotEquals, i64(2)));
  const Expression not_in_null = UnaryExpressionExp(
      InExpressionExp(a, {i64(1), ConstantValueExp(Value())}), UO::kNot);
  const Expression dbl_gap =
      bin(bin(x, BO::kGreaterThan, ConstantValueExp(Value(1.0))), BO::kAnd,
          bin(x, BO::kLessThan, ConstantValueExp(Value(2.0))));
  const Expression err_tail =
      bin(empty_gap, BO::kAnd,
          bin(bin(i64(1), BO::kDivide, b), BO::kEquals, i64(1)));
  const Expression ci_single =
      bin(bin(ci, BO::kGreaterThanEquals, str("A")), BO::kAnd,
          bin(ci, BO::kLessThanEquals, str("a")));
  const Expression bool_range =
      bin(bin(flag, BO::kGreaterThan, ConstantValueExp(Value(false))), BO::kAnd,
          bin(flag, BO::kLessThanEquals, ConstantValueExp(Value(true))));

  const Expression q30_rw = rw.Rewrite(q30, RewriteContext::kPredicate);
  const Expression adj_rw = rw.Rewrite(adj, RewriteContext::kPredicate);
  const Expression empty_rw = rw.Rewrite(empty_gap, RewriteContext::kPredicate);
  const Expression single_rw =
      rw.Rewrite(singleton, RewriteContext::kPredicate);
  const Expression in_empty_rw =
      rw.Rewrite(in_empty, RewriteContext::kPredicate);
  const Expression in_prune_rw =
      rw.Rewrite(in_prune, RewriteContext::kPredicate);
  const Expression ne_rw = rw.Rewrite(ne_fold, RewriteContext::kPredicate);
  const Expression nin_rw = rw.Rewrite(not_in_null, RewriteContext::kPredicate);
  const Expression nin_val = rw.Rewrite(not_in_null, RewriteContext::kValue);
  const Expression dbl_rw = rw.Rewrite(dbl_gap, RewriteContext::kPredicate);
  const Expression err_rw = rw.Rewrite(err_tail, RewriteContext::kPredicate);
  const Expression ci_rw = rw.Rewrite(ci_single, RewriteContext::kPredicate);

  EXPECT_EQ(SplitConjuncts(q30_rw).size(), 2U) << q30_rw->ToString();
  EXPECT_EQ(q30_rw->ToString(), adj_rw->ToString());
  EXPECT_EQ(rw.Rewrite(q30_rw, RewriteContext::kPredicate)->ToString(),
            q30_rw->ToString());
  ASSERT_EQ(empty_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(empty_rw->AsConstantValue().GetValue().Truthy());
  ASSERT_EQ(single_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(single_rw->AsBinaryExpression().Op(), BO::kEquals);
  ASSERT_EQ(in_empty_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(in_empty_rw->AsConstantValue().GetValue().Truthy());
  ASSERT_EQ(in_prune_rw->Type(), TypeTag::kInExp) << in_prune_rw->ToString();
  EXPECT_EQ(in_prune_rw->AsInExpression().list_.size(), 2U);
  ASSERT_EQ(ne_rw->Type(), TypeTag::kUnaryExp) << ne_rw->ToString();
  EXPECT_EQ(ne_rw->AsUnaryExpression().Op(), UO::kNot);
  ASSERT_EQ(ne_rw->AsUnaryExpression().Child()->Type(), TypeTag::kInExp);
  ASSERT_EQ(nin_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(nin_rw->AsConstantValue().GetValue().Truthy());
  EXPECT_NE(nin_val->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(dbl_rw->ToString(), dbl_gap->ToString());
  EXPECT_EQ(err_rw->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(ci_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(ci_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(rw.Rewrite(bool_range, RewriteContext::kPredicate)->ToString(),
            bool_range->ToString());
}

TEST(ExpressionRewriteTest, IntegerBitsAndOverflowSafeArithEnvelope) {
  using BO = BinaryOperation;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  Column i32_col("i32", ValueType::kInt64);
  i32_col.SetIntegerBits(32);
  const Schema schema("t", {Column("a", ValueType::kInt64), i32_col});
  ExpressionRewriter rw_untrusted(ExpressionRuleSet::Default());
  rw_untrusted.set_schema(&schema, false);
  ExpressionRewriter rw_trusted(ExpressionRuleSet::Default());
  rw_trusted.set_schema(&schema, true);
  const Expression a = ColumnValueExp("a");
  const Expression i32 = ColumnValueExp("i32");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto bin = [](Expression l, BO op, Expression r) {
    return BinaryExpressionExp(std::move(l), op, std::move(r));
  };

  const Expression i32_cmp =
      bin(bin(i32, BO::kAdd, i64(1)), BO::kEquals, i64(3));
  const Expression i64_eq = bin(bin(a, BO::kAdd, i64(1)), BO::kEquals, i64(3));
  const Expression i64_ge =
      bin(bin(a, BO::kAdd, i64(1)), BO::kGreaterThanEquals, i64(10));
  const Expression abs_eq =
      bin(FunctionCallExp("abs", {a}), BO::kEquals, i64(5));

  const Expression i32_rw =
      rw_trusted.Rewrite(i32_cmp, RewriteContext::kPredicate);
  const Expression i32_untr =
      rw_untrusted.Rewrite(i32_cmp, RewriteContext::kPredicate);
  const Expression eq_rw =
      rw_untrusted.Rewrite(i64_eq, RewriteContext::kPredicate);
  const Expression ge_rw =
      rw_untrusted.Rewrite(i64_ge, RewriteContext::kPredicate);
  const Expression abs_rw =
      rw_untrusted.Rewrite(abs_eq, RewriteContext::kPredicate);

  ASSERT_EQ(i32_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(i32_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(i32_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
            Value(int64_t{2}));
  EXPECT_EQ(SplitConjuncts(i32_untr).size(), 2U);
  const auto eq_parts = SplitConjuncts(eq_rw);
  ASSERT_EQ(eq_parts.size(), 2U) << eq_rw->ToString();
  ASSERT_EQ(eq_parts[0]->Type(), TypeTag::kInExp);
  EXPECT_EQ(eq_parts[0]->AsInExpression().list_.size(), 2U);
  EXPECT_EQ(rw_untrusted.Rewrite(eq_rw, RewriteContext::kPredicate)->ToString(),
            eq_rw->ToString());
  EXPECT_EQ(SplitConjuncts(ge_rw).size(), 2U) << ge_rw->ToString();
  const auto abs_parts = SplitConjuncts(abs_rw);
  ASSERT_EQ(abs_parts.size(), 2U) << abs_rw->ToString();
  ASSERT_EQ(abs_parts[0]->Type(), TypeTag::kInExp);
  EXPECT_EQ(abs_parts[0]->AsInExpression().list_.size(), 3U);

  const std::vector<Row> rows = {
      Row({Value(int64_t{2}), Value(int64_t{0})}),
      Row({Value(int64_t{5}), Value(int64_t{0})}),
      Row({Value(int64_t{-5}), Value(int64_t{0})}),
      Row({Value(), Value(int64_t{0})}),
  };
  for (const Row& r : rows) {
    EXPECT_EQ(eq_rw->TryEvaluate(r, schema).MoveValue(),
              i64_eq->TryEvaluate(r, schema).MoveValue());
    EXPECT_EQ(ge_rw->TryEvaluate(r, schema).MoveValue(),
              i64_ge->TryEvaluate(r, schema).MoveValue());
    EXPECT_EQ(abs_rw->TryEvaluate(r, schema).MoveValue(),
              abs_eq->TryEvaluate(r, schema).MoveValue());
  }
  const Row ov_max({Value(kMax), Value(int64_t{0})});
  const Row ov_min({Value(kMin), Value(int64_t{0})});
  EXPECT_FALSE(eq_rw->TryEvaluate(ov_max, schema).HasValue());
  EXPECT_FALSE(ge_rw->TryEvaluate(ov_max, schema).HasValue());
  EXPECT_FALSE(abs_rw->TryEvaluate(ov_min, schema).HasValue());
}

TEST(ExpressionRewriteTest, IsTruePredicateContextAndSargabilityRewrites) {
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  Column i32_col("i32", ValueType::kInt64);
  i32_col.SetIntegerBits(32);
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "t",
      {Column("s", ValueType::kVarChar), Column("d", ValueType::kDate),
       Column("dt", ValueType::kDatetime), Column("ts", ValueType::kTimestamp),
       Column("a", ValueType::kInt64), Column("x", ValueType::kDouble),
       Column("n", ValueType::kNumeric), i32_col, ci_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema, true);
  const Expression s = ColumnValueExp("s");
  const Expression d = ColumnValueExp("d");
  const Expression dt = ColumnValueExp("dt");
  const Expression ts = ColumnValueExp("ts");
  const Expression a = ColumnValueExp("a");
  const Expression x = ColumnValueExp("x");
  const Expression n = ColumnValueExp("n");
  const Expression i32 = ColumnValueExp("i32");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto dbl = [](double v) { return ConstantValueExp(Value(v)); };
  const auto str = [](const char* v) {
    return ConstantValueExp(Value(std::string(v)));
  };
  const auto bin = [](Expression l, BO op, Expression r) {
    return BinaryExpressionExp(std::move(l), op, std::move(r));
  };

  const Expression not_in_null = UnaryExpressionExp(
      InExpressionExp(a, {i64(1), ConstantValueExp(Value())}), UO::kNot);
  const Expression is_true_nin = UnaryExpressionExp(not_in_null, UO::kIsTrue);
  const Expression is_not_true_nin =
      UnaryExpressionExp(not_in_null, UO::kIsNotTrue);
  const Expression is_false_nin = UnaryExpressionExp(not_in_null, UO::kIsFalse);
  const Expression str_in1 = InExpressionExp(s, {str("abc")});
  const Expression date_str_in1 = InExpressionExp(d, {str("2024-01-01")});
  const Expression esc_like = bin(s, BO::kLike, str("a\\_b"));
  const Expression trail_like = bin(s, BO::kLike, str("a\\"));
  const Expression len0 =
      bin(FunctionCallExp("length", {s}), BO::kEquals, i64(0));
  const Expression len_gt0 =
      bin(FunctionCallExp("char_length", {s}), BO::kGreaterThan, i64(0));
  const Expression len_neg =
      bin(FunctionCallExp("length", {s}), BO::kLessThan, i64(0));
  const Expression indf_x = bin(x, BO::kIsNotDistinctFrom, dbl(2.5));
  const Expression indf_nan = bin(
      x, BO::kIsNotDistinctFrom, dbl(std::numeric_limits<double>::quiet_NaN()));
  const Expression idf_a = bin(a, BO::kIsDistinctFrom, i64(5));
  const Expression date_dt = bin(FunctionCallExp("date", {dt}), BO::kEquals,
                                 ConstantValueExp(Value::Date("2024-02-29")));
  const Expression date_ts_utc =
      bin(FunctionCallExp("date", {ts, str("UTC")}), BO::kEquals,
          ConstantValueExp(Value::Date("2024-02-29")));
  const Expression date_ts_def =
      bin(FunctionCallExp("date", {ts}), BO::kEquals,
          ConstantValueExp(Value::Date("2024-02-29")));
  const Expression ddiff =
      bin(FunctionCallExp(
              "date_diff",
              {d, ConstantValueExp(Value::Date("2024-01-10")), str("DAY")}),
          BO::kEquals, i64(5));
  const Expression dadd_m = bin(
      bin(bin(d, BO::kGreaterThanEquals,
              ConstantValueExp(Value::Date("2024-01-01"))),
          BO::kAnd,
          bin(d, BO::kLessThanEquals,
              ConstantValueExp(Value::Date("2024-12-31")))),
      BO::kAnd,
      bin(FunctionCallExp("date_add", {d, IntervalExpressionExp(1, "MONTH")}),
          BO::kEquals, ConstantValueExp(Value::Date("2024-02-29"))));
  const Expression ymd_feb30 = bin(
      bin(bin(FunctionCallExp("extract_year", {d}), BO::kEquals, i64(2024)),
          BO::kAnd,
          bin(FunctionCallExp("extract_month", {d}), BO::kEquals, i64(2))),
      BO::kAnd, bin(FunctionCallExp("extract_day", {d}), BO::kEquals, i64(30)));
  const Expression ymd_ok = bin(
      bin(bin(FunctionCallExp("extract_year", {d}), BO::kEquals, i64(2024)),
          BO::kAnd,
          bin(FunctionCallExp("extract_month", {d}), BO::kEquals, i64(2))),
      BO::kAnd, bin(FunctionCallExp("extract_day", {d}), BO::kEquals, i64(29)));
  const Expression abs_i32 =
      bin(FunctionCallExp("abs", {i32}), BO::kLessThan, i64(5));
  const Expression rnd0 =
      bin(FunctionCallExp("round", {x}), BO::kEquals, dbl(0.0));
  const Expression rnd_neg =
      bin(FunctionCallExp("round", {x}), BO::kEquals, dbl(-1.0));
  const Expression flr_n =
      bin(FunctionCallExp("floor", {n}), BO::kEquals,
          ConstantValueExp(Value::Numeric(Numeric128::FromInt64(3))));
  const Expression ceil_d =
      bin(FunctionCallExp("ceil", {x}), BO::kEquals, dbl(2.5));
  const Expression or_int = bin(
      bin(bin(a, BO::kEquals, i64(1)), BO::kAnd, bin(s, BO::kEquals, str("x"))),
      BO::kOr,
      bin(bin(a, BO::kEquals, i64(2)), BO::kAnd,
          bin(s, BO::kEquals, str("y"))));

  const Expression it_rw = rw.Rewrite(is_true_nin, RewriteContext::kValue);
  const Expression int_rw = rw.Rewrite(is_not_true_nin, RewriteContext::kValue);
  const Expression if_rw = rw.Rewrite(is_false_nin, RewriteContext::kValue);
  const Expression esc_rw = rw.Rewrite(esc_like, RewriteContext::kValue);
  const Expression dadd_rw = rw.Rewrite(dadd_m, RewriteContext::kPredicate);
  const Expression ymd_ok_rw = rw.Rewrite(ymd_ok, RewriteContext::kPredicate);
  const Expression ymd_bad_rw =
      rw.Rewrite(ymd_feb30, RewriteContext::kPredicate);
  const Expression rnd0_rw = rw.Rewrite(rnd0, RewriteContext::kPredicate);
  const Expression rnd_neg_rw = rw.Rewrite(rnd_neg, RewriteContext::kPredicate);

  ASSERT_EQ(it_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(it_rw->AsConstantValue().GetValue().Truthy());
  ASSERT_EQ(int_rw->Type(), TypeTag::kConstantValue);
  EXPECT_TRUE(int_rw->AsConstantValue().GetValue().Truthy());
  EXPECT_NE(if_rw->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rw.Rewrite(str_in1, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rw.Rewrite(date_str_in1, RewriteContext::kValue)->Type(),
            TypeTag::kInExp);
  ASSERT_EQ(esc_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(esc_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(esc_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
            Value(std::string("a_b")));
  EXPECT_EQ(rw.Rewrite(trail_like, RewriteContext::kValue)->ToString(),
            trail_like->ToString());
  EXPECT_EQ(
      rw.Rewrite(len0, RewriteContext::kPredicate)->AsBinaryExpression().Op(),
      BO::kEquals);
  EXPECT_EQ(rw.Rewrite(len_gt0, RewriteContext::kPredicate)
                ->AsBinaryExpression()
                .Op(),
            BO::kNotEquals);
  EXPECT_FALSE(rw.Rewrite(len_neg, RewriteContext::kPredicate)
                   ->AsConstantValue()
                   .GetValue()
                   .Truthy());
  EXPECT_EQ(
      rw.Rewrite(indf_x, RewriteContext::kPredicate)->AsBinaryExpression().Op(),
      BO::kEquals);
  EXPECT_EQ(
      rw.Rewrite(indf_x, RewriteContext::kValue)->AsBinaryExpression().Op(),
      BO::kIsNotDistinctFrom);
  EXPECT_EQ(rw.Rewrite(indf_nan, RewriteContext::kPredicate)
                ->AsBinaryExpression()
                .Op(),
            BO::kIsNotDistinctFrom);
  EXPECT_EQ(
      rw.Rewrite(idf_a, RewriteContext::kPredicate)->AsBinaryExpression().Op(),
      BO::kIsDistinctFrom);
  EXPECT_EQ(SplitConjuncts(rw.Rewrite(date_dt, RewriteContext::kValue)).size(),
            2U);
  EXPECT_EQ(
      SplitConjuncts(rw.Rewrite(date_ts_utc, RewriteContext::kValue)).size(),
      2U);
  EXPECT_EQ(rw.Rewrite(date_ts_def, RewriteContext::kValue)->ToString(),
            date_ts_def->ToString());
  EXPECT_EQ(rw.Rewrite(ddiff, RewriteContext::kPredicate)
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value::Date("2024-01-15"));
  ASSERT_EQ(SplitConjuncts(dadd_rw).size(), 2U) << dadd_rw->ToString();
  EXPECT_EQ(SplitConjuncts(dadd_rw)[0]
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value::Date("2024-01-29"));
  EXPECT_EQ(SplitConjuncts(dadd_rw)[1]
                ->AsBinaryExpression()
                .Right()
                ->AsConstantValue()
                .GetValue(),
            Value::Date("2024-01-31"));
  ASSERT_EQ(ymd_ok_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(ymd_ok_rw->AsBinaryExpression().Op(), BO::kEquals);
  EXPECT_EQ(
      ymd_ok_rw->AsBinaryExpression().Right()->AsConstantValue().GetValue(),
      Value::Date("2024-02-29"));
  ASSERT_EQ(ymd_bad_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(ymd_bad_rw->AsConstantValue().GetValue().Truthy());
  EXPECT_EQ(
      SplitConjuncts(rw.Rewrite(abs_i32, RewriteContext::kPredicate)).size(),
      2U);
  EXPECT_EQ(
      SplitConjuncts(rw.Rewrite(flr_n, RewriteContext::kPredicate)).size(), 2U);
  EXPECT_FALSE(rw.Rewrite(ceil_d, RewriteContext::kPredicate)
                   ->AsConstantValue()
                   .GetValue()
                   .Truthy());
  EXPECT_EQ(
      SplitConjuncts(rw.Rewrite(or_int, RewriteContext::kPredicate))[0]->Type(),
      TypeTag::kInExp);

  for (const double probe : {-1.5, -1.4, -0.5, -0.4, -0.0, 0.0, 0.4, 0.5, 1.5,
                             std::numeric_limits<double>::quiet_NaN()}) {
    const Row r({Value(), Value(), Value(), Value(), Value(), Value(probe),
                 Value(), Value(), Value()});
    EXPECT_EQ(rnd0_rw->TryEvaluate(r, schema).MoveValue().Truthy(),
              rnd0->TryEvaluate(r, schema).MoveValue().Truthy())
        << probe;
    EXPECT_EQ(rnd_neg_rw->TryEvaluate(r, schema).MoveValue().Truthy(),
              rnd_neg->TryEvaluate(r, schema).MoveValue().Truthy())
        << probe;
  }
}

TEST(ExpressionRewriteTest, StreamingJsonFunctionCallParityAndEdgeCases) {
  // Trailing malformed sibling after matched key MUST fail validation -> NULL.
  auto trailing_bad = EvaluateJsonFunctionCall(
      "json_value", R"({"a": "ok", "b": [1, 2, invalid]})", "$.a", false);
  ASSERT_TRUE(trailing_bad.HasValue());
  EXPECT_TRUE(trailing_bad.Value().IsNull());

  // RFC 8259 §8.1 UTF-8 validation parity with json_text::IsValid: invalid
  // UTF-8 in either the matched value or an unvisited sibling MUST return NULL.
  const std::string bad_utf8_matched = "{\"a\": \"\xFF\"}";
  const std::string bad_utf8_sibling_overlong =
      "{\"a\": \"ok\", \"b\": \"\xC0\xAF\"}";
  const std::string bad_utf8_sibling_surrogate =
      "{\"a\": \"ok\", \"b\": \"\xED\xA0\x80\"}";
  const std::string bad_utf8_sibling_trunc =
      "{\"a\": \"ok\", \"b\": \"\xE2\x82\"}";
  for (const std::string& bad :
       {bad_utf8_matched, bad_utf8_sibling_overlong, bad_utf8_sibling_surrogate,
        bad_utf8_sibling_trunc}) {
    for (const char* fn : {"json_value", "json_extract", "json_exists"}) {
      auto res = EvaluateJsonFunctionCall(fn, bad, "$.a", false);
      ASSERT_TRUE(res.HasValue()) << fn;
      EXPECT_TRUE(res.Value().IsNull()) << fn;
    }
  }

  // Valid multi-byte UTF-8 in matched value and skipped sibling succeeds.
  const std::string valid_utf8 =
      "{\"a\": \"caf\xC3\xA9\", \"b\": "
      "\"\xE6\x97\xA5\xE6\x9C\xAC\xE8\xAA\x9E\"}";
  EXPECT_EQ(EvaluateJsonFunctionCall("json_value", valid_utf8, "$.a", false)
                .MoveValue(),
            Value("caf\xC3\xA9"));
  EXPECT_EQ(EvaluateJsonFunctionCall("json_exists", valid_utf8, "$.b", false)
                .MoveValue(),
            Value(true));

  // Duplicate keys (including unicode escape matching bare key): first wins!
  auto dup_esc = EvaluateJsonFunctionCall(
      "json_value", R"({"\u0061": {"c": 1}, "a": {"b": 2}})", "$.a.b", false);
  ASSERT_TRUE(dup_esc.HasValue());
  EXPECT_TRUE(dup_esc.Value().IsNull());

  auto dup_first = EvaluateJsonFunctionCall(
      "json_value", R"({"\u0061": "first\nline", "a": "second"})", "$.a",
      false);
  ASSERT_TRUE(dup_first.HasValue());
  EXPECT_EQ(dup_first.Value(), Value("first\nline"));

  // Deep sibling skipping + array / exists / scalar / JSON input modes.
  const std::string doc =
      R"({"skip": {"x": [1,2,3,{"y":"ignored"}]}, "hit": {"arr": [10, null, "hi"], "n": 123456789012345678901234567890, "b": true, "z": null}})";
  EXPECT_EQ(EvaluateJsonFunctionCall("json_exists", doc, "$.hit.z", false)
                .MoveValue(),
            Value(true));
  EXPECT_EQ(EvaluateJsonFunctionCall("json_exists", doc, "$.hit.missing", false)
                .MoveValue(),
            Value(false));
  EXPECT_EQ(
      EvaluateJsonFunctionCall("json_value", doc, "$.hit.n", false).MoveValue(),
      Value("123456789012345678901234567890"));
  EXPECT_EQ(
      EvaluateJsonFunctionCall("json_value", doc, "$.hit.b", false).MoveValue(),
      Value("true"));
  EXPECT_TRUE(EvaluateJsonFunctionCall("json_extract", doc, "$.hit.z", false)
                  .MoveValue()
                  .IsNull());
  auto json_null =
      EvaluateJsonFunctionCall("json_extract", doc, "$.hit.z", true)
          .MoveValue();
  EXPECT_EQ(json_null, Value("null").WithJson());
  EXPECT_TRUE(json_null.IsJson());
  EXPECT_EQ(EvaluateJsonFunctionCall("json_value", doc, "$.hit.arr[2]", false)
                .MoveValue(),
            Value("hi"));
  auto arr_res =
      EvaluateJsonFunctionCall("json_value_array", doc, "$.hit.arr", false)
          .MoveValue();
  ASSERT_EQ(arr_res.type, ValueType::kArray);
  ASSERT_EQ(arr_res.ArrayElements().size(), 3U);
  EXPECT_EQ(arr_res.ArrayElements()[0], Value("10"));
  EXPECT_TRUE(arr_res.ArrayElements()[1].IsNull());
  EXPECT_EQ(arr_res.ArrayElements()[2], Value("hi"));
}

TEST(ExpressionRewriteTest, ConsolidatedRuleNamesAndContextFlags) {
  const ExpressionRuleSet& def = ExpressionRuleSet::Default();
  const ExpressionRuleSet& val = ExpressionRuleSet::DefaultValueContext();
  size_t pred_only = 0;
  size_t root_only = 0;
  size_t allows_param = 0;
  for (const ExpressionRule& r : def.Rules()) {
    pred_only += r.predicate_only() ? 1U : 0U;
    root_only += r.root_only() ? 1U : 0U;
    allows_param += r.allows_param() ? 1U : 0U;
    EXPECT_NE(r.RootTypeMask(), 0U) << r.Name();
  }

  EXPECT_EQ(def.Rules().size(), 60U);
  EXPECT_EQ(pred_only, 25U);
  EXPECT_EQ(val.Rules().size(), 35U);
  EXPECT_EQ(root_only, 5U);
  EXPECT_EQ(allows_param, 7U);
  for (const char* present : {
           "fold_constant_op",
           "expand_between",
           "boolean_idempotent",
           "canonicalize_add_sub_negative_constant",
           "simplify_if",
           "simplify_case",
           "like_literal_equality",
           "simplify_xor",
           "flatten_associative_call",
           "coalesce_and_nullif_simplification",
           "prefix_predicate_to_like",
           "temporal_sargable",
           "date_arith_and_extract_sargable",
           "double_unary_involution",
           "simplify_cast",
           "or_equalities_to_in",
           "or_scalar_in_envelope",
       }) {
    EXPECT_TRUE(def.Contains(present)) << present;
  }
  for (const char* retired : {
           "fold_binary",
           "fold_unary",
           "and_idempotent",
           "or_idempotent",
           "canonicalize_add_negative_constant",
           "canonicalize_subtract_negative_constant",
           "uniform_case_result",
           "like_equality",
           "not_like_equality",
           "xor_boolean_identity",
           "xor_to_or_and_not",
           "greatest_least_fold",
           "concat_flatten",
           "deterministic_function_cse",
           "starts_with_to_like_prefix",
           "left_or_substr_prefix_to_like",
           "regexp_prefix_extraction",
           "extract_year_to_date_range",
           "date_trunc_to_date_range",
           "double_negation_arithmetic",
           "double_bitwise_negation",
           "numeric_widening_cast",
           "or_of_ranges_to_in",
           "or_varchar_in_envelope",
       }) {
    EXPECT_FALSE(def.Contains(retired)) << retired;
  }
  EXPECT_TRUE(val.Contains("temporal_sargable"));
  EXPECT_FALSE(val.Contains("date_arith_and_extract_sargable"));
  EXPECT_FALSE(val.Contains("boolean_idempotent"));
  EXPECT_FALSE(val.Contains("simplify_xor"));

  const Schema schema("t", {Column("d", ValueType::kDate)});
  const Expression non_boundary = BinaryExpressionExp(
      FunctionCallExp("date_trunc",
                      {ColumnValueExp(ColumnName("t", "d")),
                       ConstantValueExp(Value(std::string("MONTH")))}),
      BinaryOperation::kEquals, ConstantValueExp(Value::Date("2020-01-02")));
  ExpressionRewriter rw(def);
  rw.set_schema(&schema);
  const Expression in_value = rw.Rewrite(non_boundary, RewriteContext::kValue);
  const Expression in_pred =
      rw.Rewrite(non_boundary, RewriteContext::kPredicate);
  const Expression slot_sum = BinaryExpressionExp(
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{2})));
  const Expression folded_slot = rw.Rewrite(slot_sum, RewriteContext::kValue);
  const Expression overflow_sum = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  const Expression folded_ovf =
      rw.Rewrite(overflow_sum, RewriteContext::kValue);
  const Expression lit_sum = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{2})));
  const Expression lit_neg = UnaryExpressionExp(
      ConstantValueExp(Value(int64_t{3})), UnaryOperation::kMinus);
  const Expression col_x = ColumnValueExp(ColumnName("t", "d"));
  const Expression same_coal = FunctionCallExp("coalesce", {col_x, col_x});
  const Expression same_great = FunctionCallExp("greatest", {col_x, col_x});
  const Expression boundary_trunc = BinaryExpressionExp(
      FunctionCallExp("date_trunc",
                      {col_x, ConstantValueExp(Value(std::string("MONTH")))}),
      BinaryOperation::kEquals, ConstantValueExp(Value::Date("2020-01-01")));

  EXPECT_EQ(in_value.get(), non_boundary.get());
  EXPECT_EQ(in_pred->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(rw.Rewrite(boundary_trunc, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(rw.Rewrite(boundary_trunc, RewriteContext::kValue)
                ->AsBinaryExpression()
                .Op(),
            BinaryOperation::kAnd);
  EXPECT_EQ(folded_slot.get(), slot_sum.get());
  EXPECT_EQ(folded_ovf.get(), overflow_sum.get());
  EXPECT_EQ(rw.Rewrite(lit_sum)->AsConstantValue().GetValue(),
            Value(int64_t{3}));
  EXPECT_EQ(rw.Rewrite(lit_neg)->AsConstantValue().GetValue(),
            Value(int64_t{-3}));
  EXPECT_EQ(rw.Rewrite(same_coal)->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(rw.Rewrite(same_great)->Type(), TypeTag::kColumnValue);
}

TEST(ExpressionRewriteTest, ScopedExpressionRuleTraceNestsAndRestoresCleanly) {
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  const Expression col_x = ColumnValueExp(ColumnName("t", "x"));
  const Expression outer_e1 = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{2})));
  const Expression inner_e = FunctionCallExp("coalesce", {col_x, col_x});
  const Expression cmp_x = BinaryExpressionExp(
      col_x, BinaryOperation::kLessThan, ConstantValueExp(Value(int64_t{5})));
  const Expression outer_e2 = UnaryExpressionExp(
      UnaryExpressionExp(cmp_x, UnaryOperation::kNot), UnaryOperation::kNot);
  std::unordered_set<std::string> outer_trace;
  std::unordered_set<std::string> inner_trace;

  {
    ScopedExpressionRuleTrace outer_guard(&outer_trace);
    EXPECT_EQ(rw.Rewrite(outer_e1)->AsConstantValue().GetValue(),
              Value(int64_t{3}));
    {
      ScopedExpressionRuleTrace inner_guard(&inner_trace);
      EXPECT_EQ(rw.Rewrite(inner_e)->Type(), TypeTag::kColumnValue);
    }
    EXPECT_EQ(rw.Rewrite(outer_e2, RewriteContext::kPredicate)->Type(),
              TypeTag::kBinaryExp);
  }
  const size_t outer_after = outer_trace.size();
  EXPECT_EQ(rw.Rewrite(inner_e)->Type(), TypeTag::kColumnValue);

  EXPECT_TRUE(outer_trace.contains("fold_constant_op"));
  EXPECT_TRUE(outer_trace.contains("double_negation"));
  EXPECT_TRUE(inner_trace.contains("coalesce_and_nullif_simplification"));
  EXPECT_FALSE(outer_trace.contains("coalesce_and_nullif_simplification"));
  EXPECT_FALSE(inner_trace.contains("fold_constant_op"));
  EXPECT_FALSE(inner_trace.contains("double_negation"));
  EXPECT_EQ(outer_trace.size(), outer_after);
}

namespace {

// Minimal SqlEngine harness: one throwaway database per test.
class RewriteSql {
 public:
  RewriteSql() {
    auto db = Database::Create("rewrite_test_sql-" + RandomString());
    EXPECT_TRUE(db.HasValue());
    if (db.HasValue()) {
      db_ = db.MoveValue();
    }
  }

  void Exec(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    r.Value().ForEach([](const Row&) {});
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  }

  std::vector<Row> Query(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    std::vector<Row> rows;
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    if (r.HasValue()) {
      r.Value().ForEach([&](const Row& row) { rows.push_back(row); });
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return rows;
  }

  // True iff `sql` executes and drains without error.
  bool Succeeds(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    bool ok = r.HasValue();
    if (ok) {
      r.Value().ForEach([](const Row&) {});
      ok = r.Value().GetStatus() == Status::kSuccess;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return ok;
  }

  int64_t Count(const std::string& where) {
    const std::vector<Row> rows =
        Query("SELECT COUNT(*) FROM t WHERE " + where);
    if (rows.size() != 1 || rows[0].values_.empty()) {
      ADD_FAILURE() << where;
      return -1;
    }
    return rows[0].values_[0].value.int_value;
  }

  std::string Explain(const std::string& where) {
    std::string text;
    for (const Row& row : Query("EXPLAIN SELECT * FROM t WHERE " + where)) {
      for (const Value& v : row.values_) {
        text += v.AsString();
        text += "\n";
      }
    }
    return text;
  }

 private:
  std::unique_ptr<Database> db_;
};

}  // namespace

TEST(ExpressionRewriteTest, SargSimplifyMergesIntervalBoundsFieldWise) {
  using BO = BinaryOperation;
  const Schema schema("t", {Column("iv", ValueType::kInterval)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression iv = ColumnValueExp("iv");
  const auto ivv = [](int64_t months, int64_t days, int64_t nanos) {
    return Value::Interval(
        IntervalValue{.months = months, .days = days, .nanos = nanos});
  };
  const auto ivl = [&](int64_t months, int64_t days, int64_t nanos) {
    return ConstantValueExp(ivv(months, days, nanos));
  };
  const auto both = [](const Expression& l, const Expression& r) {
    return BinaryExpressionExp(l, BO::kAnd, r);
  };
  const Expression two_lo =
      both(BinaryExpressionExp(iv, BO::kGreaterThanEquals, ivl(0, 1, 0)),
           BinaryExpressionExp(iv, BO::kGreaterThanEquals, ivl(0, 2, 0)));
  // Field-wise order: 1 MONTH > 30 DAY, so this conjunction is empty.
  const Expression empty =
      both(BinaryExpressionExp(iv, BO::kGreaterThan, ivl(1, 0, 0)),
           BinaryExpressionExp(iv, BO::kLessThan, ivl(0, 30, 0)));
  const Expression pruned_in =
      both(InExpressionExp(iv, {ivl(0, 1, 0), ivl(0, 45, 0), ivl(2, 0, 0)}),
           BinaryExpressionExp(iv, BO::kLessThan, ivl(1, 0, 0)));
  // SQL `INTERVAL n unit` literals arrive as constant IntervalExp nodes.
  const Expression lit_empty = both(
      BinaryExpressionExp(IntervalExpressionExp(1, "month"), BO::kLessThan, iv),
      BinaryExpressionExp(iv, BO::kLessThan, IntervalExpressionExp(30, "day")));
  const Expression lit_in_prune =
      both(InExpressionExp(iv, {IntervalExpressionExp(1, "day"),
                                IntervalExpressionExp(45, "day"),
                                IntervalExpressionExp(2, "month")}),
           BinaryExpressionExp(iv, BO::kLessThan,
                               IntervalExpressionExp(1, "month")));
  const Expression lit_in_single = both(
      InExpressionExp(iv, {IntervalExpressionExp(1, "day"),
                           IntervalExpressionExp(30, "day"),
                           IntervalExpressionExp(1, "month")}),
      BinaryExpressionExp(iv, BO::kLessThan, IntervalExpressionExp(30, "day")));
  const Expression lit_in_empty = both(
      InExpressionExp(iv, {IntervalExpressionExp(1, "month"),
                           IntervalExpressionExp(2, "month")}),
      BinaryExpressionExp(iv, BO::kLessThan, IntervalExpressionExp(30, "day")));
  const Expression lit_in_dedup =
      both(InExpressionExp(iv, {IntervalExpressionExp(1, "day"),
                                IntervalExpressionExp(1, "day")}),
           BinaryExpressionExp(iv, BO::kGreaterThanEquals,
                               IntervalExpressionExp(1, "day")));
  std::vector<Row> rows = {Row({Value()})};
  for (const Value& v :
       {ivv(0, 0, 0), ivv(0, 1, 0), ivv(0, 2, 0), ivv(0, 30, 0), ivv(0, 45, 0),
        ivv(1, 0, 0), ivv(1, -40, 0), ivv(2, 0, 0), ivv(0, 1, -1)}) {
    rows.push_back(Row({v}));
  }

  const Expression two_lo_rw = rw.Rewrite(two_lo, RewriteContext::kPredicate);
  const Expression empty_rw = rw.Rewrite(empty, RewriteContext::kPredicate);
  const Expression pruned_rw =
      rw.Rewrite(pruned_in, RewriteContext::kPredicate);
  const Expression lit_empty_rw =
      rw.Rewrite(lit_empty, RewriteContext::kPredicate);
  const Expression lit_in_prune_rw =
      rw.Rewrite(lit_in_prune, RewriteContext::kPredicate);
  const Expression lit_in_single_rw =
      rw.Rewrite(lit_in_single, RewriteContext::kPredicate);
  const Expression lit_in_empty_rw =
      rw.Rewrite(lit_in_empty, RewriteContext::kPredicate);
  const Expression lit_in_dedup_rw =
      rw.Rewrite(lit_in_dedup, RewriteContext::kPredicate);

  EXPECT_EQ(two_lo_rw->ToString(),
            BinaryExpressionExp(iv, BO::kGreaterThanEquals, ivl(0, 2, 0))
                ->ToString());
  ASSERT_EQ(empty_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(empty_rw->AsConstantValue().GetValue().Truthy());
  ASSERT_EQ(pruned_rw->Type(), TypeTag::kInExp);
  EXPECT_EQ(pruned_rw->AsInExpression().list_.size(), 2U);
  ExpectPredParity(two_lo, two_lo_rw, schema, rows);
  ExpectPredParity(empty, empty_rw, schema, rows);
  ExpectPredParity(pruned_in, pruned_rw, schema, rows);
  ASSERT_EQ(lit_empty_rw->Type(), TypeTag::kConstantValue);
  ExpectPredParity(lit_empty, lit_empty_rw, schema, rows);
  ASSERT_EQ(lit_in_prune_rw->Type(), TypeTag::kInExp);
  EXPECT_EQ(lit_in_prune_rw->AsInExpression().list_.size(), 2U);
  ASSERT_EQ(lit_in_single_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(lit_in_single_rw->AsBinaryExpression().Op(), BO::kEquals);
  ASSERT_EQ(lit_in_empty_rw->Type(), TypeTag::kConstantValue);
  EXPECT_FALSE(lit_in_empty_rw->AsConstantValue().GetValue().Truthy());
  ASSERT_EQ(lit_in_dedup_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(lit_in_dedup_rw->AsBinaryExpression().Op(), BO::kEquals);
  ExpectPredParity(lit_in_prune, lit_in_prune_rw, schema, rows);
  ExpectPredParity(lit_in_single, lit_in_single_rw, schema, rows);
  ExpectPredParity(lit_in_empty, lit_in_empty_rw, schema, rows);
  ExpectPredParity(lit_in_dedup, lit_in_dedup_rw, schema, rows);
  EXPECT_EQ(rw.Rewrite(two_lo, RewriteContext::kValue)->ToString(),
            two_lo->ToString());
  EXPECT_EQ(rw.Rewrite(lit_in_prune, RewriteContext::kValue)->ToString(),
            lit_in_prune->ToString());
  const Expression lit_in_null = both(
      InExpressionExp(
          iv, {IntervalExpressionExp(1, "day"), ConstantValueExp(Value())}),
      BinaryExpressionExp(iv, BO::kLessThan, IntervalExpressionExp(2, "day")));
  EXPECT_EQ(rw.Rewrite(lit_in_null, RewriteContext::kPredicate)->ToString(),
            lit_in_null->ToString());
  const Expression lit_in_mixed = both(
      InExpressionExp(
          iv, {IntervalExpressionExp(1, "day"), ConstantValueExp(Value(1))}),
      BinaryExpressionExp(iv, BO::kLessThan, IntervalExpressionExp(2, "day")));
  EXPECT_EQ(rw.Rewrite(lit_in_mixed, RewriteContext::kPredicate)->ToString(),
            lit_in_mixed->ToString());
}

TEST(ExpressionRewriteTest, SargIntervalOverSqlEngine) {
  RewriteSql sql;
  sql.Exec("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, iv INTERVAL);");
  sql.Exec(
      "INSERT INTO t VALUES (1, INTERVAL 1 DAY), (2, INTERVAL 2 DAY), "
      "(3, INTERVAL 30 DAY), (4, INTERVAL 1 MONTH), (5, INTERVAL 40 DAY), "
      "(6, NULL);");

  EXPECT_EQ(sql.Count("iv >= INTERVAL 1 DAY AND iv >= INTERVAL 2 DAY"), 4);
  EXPECT_EQ(sql.Count("iv > INTERVAL 1 MONTH AND iv < INTERVAL 30 DAY"), 0);
  EXPECT_EQ(sql.Count("iv > INTERVAL 1 DAY AND iv <= INTERVAL 40 DAY"), 3);
  EXPECT_EQ(sql.Count("iv IN (INTERVAL 1 DAY, INTERVAL 30 DAY, INTERVAL 1 "
                      "MONTH) AND iv < INTERVAL 1 MONTH"),
            2);
  EXPECT_EQ(sql.Count("iv IN (INTERVAL 1 MONTH, INTERVAL 40 DAY) AND iv < "
                      "INTERVAL 30 DAY"),
            0);
  const std::string plan =
      sql.Explain("iv > INTERVAL 1 MONTH AND iv < INTERVAL 30 DAY AND id > 0");
  EXPECT_EQ(plan.find("INTERVAL"), std::string::npos) << plan;
  const std::string in_plan = sql.Explain(
      "iv IN (INTERVAL 1 MONTH, INTERVAL 40 DAY) AND iv < INTERVAL 30 DAY AND "
      "id > 0");
  EXPECT_EQ(in_plan.find("INTERVAL"), std::string::npos) << in_plan;
}

TEST(ExpressionRewriteTest, ArrayConcatEmptyTypeParityOverSqlEngine) {
  RewriteSql sql;
  sql.Exec("CREATE TABLE t (a ARRAY<STRING>, i INT64);");
  sql.Exec("INSERT INTO t VALUES (ARRAY<STRING>[], 1);");

  const std::vector<Row> rows = sql.Query(
      "SELECT "
      "ARRAY_CONCAT([], a) = ARRAY<INT64>[], "
      "ARRAY_CONCAT([], CAST(a AS ARRAY<STRING>)) = ARRAY<INT64>[], "
      "ARRAY_CONCAT([], ARRAY<STRING>[]) = ARRAY<INT64>[], "
      "ARRAY_CONCAT(ARRAY<STRING>[], []) = ARRAY<STRING>[], "
      "ARRAY_CONCAT([i], ARRAY<STRING>[]) = ARRAY<INT64>[1], "
      "ARRAY_CONCAT([i], ARRAY<FLOAT64>[]) = ARRAY<INT64>[1] "
      "FROM t;");

  ASSERT_EQ(rows.size(), 1U);
  for (size_t col = 0; col < 6U; ++col) {
    EXPECT_EQ(rows[0][col], Value(true)) << "col " << col;
  }
}

TEST(ExpressionRewriteTest, DivSargableTruncatesTowardZeroAndKeepsErrors) {
  using BO = BinaryOperation;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema("t", {Column("a", ValueType::kInt64), u_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression a = ColumnValueExp("a");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto div_cmp = [&](const Expression& x, int64_t c, BO op, int64_t k) {
    return BinaryExpressionExp(FunctionCallExp("div", {x, i64(c)}), op, i64(k));
  };
  std::vector<Row> rows = {Row({Value(), Value()})};
  for (const int64_t v :
       {kMin,         kMin + 1,     kMin + 9,     int64_t{-61}, int64_t{-60},
        int64_t{-59}, int64_t{-50}, int64_t{-49}, int64_t{-10}, int64_t{-9},
        int64_t{-3},  int64_t{-1},  int64_t{0},   int64_t{1},   int64_t{3},
        int64_t{9},   int64_t{10},  int64_t{49},  int64_t{50},  int64_t{59},
        int64_t{60},  kMax - 9,     kMax - 1,     kMax}) {
    rows.push_back(Row({Value(v), Value(int64_t{0}).WithUnsigned()}));
  }

  const Expression eq5 =
      rw.Rewrite(div_cmp(a, 10, BO::kEquals, 5), RewriteContext::kPredicate);
  const Expression eq_m5 =
      rw.Rewrite(div_cmp(a, 10, BO::kEquals, -5), RewriteContext::kPredicate);
  const Expression eq0 =
      rw.Rewrite(div_cmp(a, 10, BO::kEquals, 0), RewriteContext::kPredicate);
  const Expression neg_c = rw.Rewrite(div_cmp(a, -10, BO::kGreaterThan, 4),
                                      RewriteContext::kPredicate);

  const auto range = [&](int64_t lo, int64_t hi) {
    return BinaryExpressionExp(
               BinaryExpressionExp(a, BO::kGreaterThanEquals, i64(lo)),
               BO::kAnd, BinaryExpressionExp(a, BO::kLessThanEquals, i64(hi)))
        ->ToString();
  };
  EXPECT_EQ(eq5->ToString(), range(50, 59));
  EXPECT_EQ(eq_m5->ToString(), range(-59, -50));
  EXPECT_EQ(eq0->ToString(), range(-9, 9));
  // DIV(a, -10) > 4 <=> DIV(a, 10) < -4 <=> a <= -50.
  EXPECT_EQ(neg_c->ToString(),
            BinaryExpressionExp(a, BO::kLessThanEquals, i64(-50))->ToString());
  for (const int64_t c : {int64_t{10}, int64_t{-10}, int64_t{3}, int64_t{-3},
                          int64_t{1}, int64_t{2}, kMin, kMax}) {
    for (const int64_t k : {kMin, int64_t{-6}, int64_t{-5}, int64_t{-1},
                            int64_t{0}, int64_t{1}, int64_t{5}, kMax}) {
      for (const BO op :
           {BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
            BO::kGreaterThan, BO::kGreaterThanEquals}) {
        const Expression orig = div_cmp(a, c, op, k);
        const Expression got = rw.Rewrite(orig, RewriteContext::kPredicate);
        EXPECT_EQ(got->ToString().find("div"), std::string::npos)
            << orig->ToString() << " -> " << got->ToString();
        ExpectPredParity(orig, got, schema, rows);
      }
    }
  }
  // DIV(INT64_MIN, -1) raises: refuse c = -1 unless a lower bound excludes it.
  const Expression neg1 = div_cmp(a, -1, BO::kEquals, 5);
  EXPECT_EQ(rw.Rewrite(neg1, RewriteContext::kPredicate)->ToString(),
            neg1->ToString());
  const Expression guarded = BinaryExpressionExp(
      BinaryExpressionExp(a, BO::kGreaterThanEquals, i64(-100)), BO::kAnd,
      div_cmp(a, -1, BO::kLessThan, 5));
  const Expression guarded_rw = rw.Rewrite(guarded, RewriteContext::kPredicate);
  EXPECT_EQ(guarded_rw->ToString().find("div"), std::string::npos)
      << guarded_rw->ToString();
  ExpectPredParity(guarded, guarded_rw, schema, rows);
  // Division by zero / NULL divisor, non-constant divisor, unsigned operand,
  // and value context stay untouched.
  const Expression by_zero = div_cmp(a, 0, BO::kEquals, 1);
  const Expression null_div = BinaryExpressionExp(
      FunctionCallExp("div", {a, ConstantValueExp(Value())}), BO::kEquals,
      i64(1));
  const Expression var_div = BinaryExpressionExp(
      FunctionCallExp("div", {i64(100), a}), BO::kEquals, i64(1));
  const Expression unsigned_div = BinaryExpressionExp(
      FunctionCallExp("div", {ColumnValueExp("u"), i64(10)}), BO::kEquals,
      i64(1));
  for (const Expression& e : {by_zero, null_div, var_div, unsigned_div}) {
    EXPECT_NE(rw.Rewrite(e, RewriteContext::kPredicate)->ToString().find("div"),
              std::string::npos)
        << e->ToString();
  }
  EXPECT_EQ(rw.Rewrite(div_cmp(a, 10, BO::kEquals, 5), RewriteContext::kValue)
                ->ToString(),
            div_cmp(a, 10, BO::kEquals, 5)->ToString());
}

TEST(ExpressionRewriteTest, DivSargableOverSqlEngine) {
  RewriteSql sql;
  sql.Exec("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, x INT64);");
  std::vector<std::optional<int64_t>> xs;
  std::string insert = "INSERT INTO t VALUES ";
  for (int64_t i = 0; i <= 160; ++i) {
    const std::optional<int64_t> x =
        i == 160 ? std::nullopt : std::optional<int64_t>(i - 80);
    xs.push_back(x);
    insert += (i == 0 ? "(" : ", (") + std::to_string(i) + ", " +
              (x ? std::to_string(*x) : std::string("NULL")) + ")";
  }
  sql.Exec(insert + ";");
  const auto expect = [&](const std::string& where, auto pred) {
    int64_t want = 0;
    for (const auto& x : xs) {
      want += (x && pred(*x)) ? 1 : 0;
    }
    EXPECT_EQ(sql.Count(where), want) << where;
  };

  expect("DIV(x, 10) = 5", [](int64_t x) { return x / 10 == 5; });
  expect("DIV(x, 10) = -5", [](int64_t x) { return x / 10 == -5; });
  expect("DIV(x, 10) = 0", [](int64_t x) { return x / 10 == 0; });
  expect("DIV(x, -7) >= 3", [](int64_t x) { return x / -7 >= 3; });
  expect("DIV(x, 7) < -2", [](int64_t x) { return x / 7 < -2; });
  expect("DIV(x, 10) <> 1", [](int64_t x) { return x / 10 != 1; });

  const std::string plan = sql.Explain("DIV(x, 10) = -5");
  EXPECT_EQ(plan.find("div"), std::string::npos) << plan;
  EXPECT_NE(plan.find("-59"), std::string::npos) << plan;
  // A constant zero divisor still raises.
  EXPECT_FALSE(sql.Succeeds("SELECT COUNT(*) FROM t WHERE DIV(x, 0) = 1"));
}

TEST(ExpressionRewriteTest, InequalityClosureDerivesBoundsEqualitiesFalse) {
  using BO = BinaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column cj_col("cj", ValueType::kVarChar);
  cj_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "t",
      {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
       Column("z", ValueType::kInt64), Column("d", ValueType::kDouble),
       Column("e", ValueType::kDouble), ci_col, cj_col, u_col,
       Column("s", ValueType::kVarChar), Column("w", ValueType::kVarChar)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");
  const Expression z = ColumnValueExp("z");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto cmp = [](const Expression& l, BO op, const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto all = [](std::vector<Expression> parts) {
    Expression acc = parts.front();
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(acc, BinaryOperation::kAnd, parts[i]);
    }
    return acc;
  };
  const auto pred = [&](const Expression& e) {
    return rw.Rewrite(e, RewriteContext::kPredicate);
  };
  const auto is_false = [](const Expression& e) {
    return e->Type() == TypeTag::kConstantValue &&
           !e->AsConstantValue().GetValue().IsNull() &&
           !e->AsConstantValue().GetValue().Truthy();
  };
  const auto has = [](const Expression& e, const Expression& part) {
    return e->ToString().find(part->ToString()) != std::string::npos;
  };
  std::vector<Row> rows;
  const std::vector<Value> grid = {
      Value(),           Value(int64_t{4}),  Value(int64_t{5}),
      Value(int64_t{9}), Value(int64_t{10}), Value(int64_t{11})};
  for (const Value& xv : grid) {
    for (const Value& yv : grid) {
      for (const Value& zv : grid) {
        rows.push_back(Row({xv, yv, zv, Value(), Value(), Value(), Value(),
                            Value(), Value(), Value()}));
      }
    }
  }

  const Expression chain =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10))});
  const Expression chain3 =
      all({cmp(x, BO::kLessThanEquals, y), cmp(z, BO::kGreaterThan, y),
           cmp(z, BO::kLessThanEquals, i64(10)),
           cmp(x, BO::kGreaterThanEquals, i64(5))});
  const Expression antisym =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, x)});
  const Expression cycle =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x)});
  const Expression bounds =
      all({cmp(x, BO::kLessThan, y), cmp(x, BO::kGreaterThanEquals, i64(10)),
           cmp(y, BO::kLessThanEquals, i64(5))});
  const Expression eq_const =
      all({cmp(x, BO::kEquals, y), cmp(y, BO::kEquals, i64(5))});

  const Expression chain_rw = pred(chain);
  const Expression chain3_rw = pred(chain3);
  const Expression antisym_rw = pred(antisym);
  const Expression cycle_rw = pred(cycle);
  const Expression bounds_rw = pred(bounds);
  const Expression eq_const_rw = pred(eq_const);

  EXPECT_TRUE(has(chain_rw, cmp(x, BO::kLessThan, i64(10))))
      << chain_rw->ToString();
  EXPECT_TRUE(has(chain3_rw, cmp(x, BO::kLessThan, i64(10))))
      << chain3_rw->ToString();
  EXPECT_TRUE(has(chain3_rw, cmp(z, BO::kGreaterThan, i64(5))))
      << chain3_rw->ToString();
  EXPECT_EQ(antisym_rw->ToString(), cmp(x, BO::kEquals, y)->ToString());
  EXPECT_TRUE(is_false(cycle_rw)) << cycle_rw->ToString();
  EXPECT_TRUE(is_false(bounds_rw)) << bounds_rw->ToString();
  EXPECT_TRUE(has(eq_const_rw, cmp(x, BO::kEquals, i64(5))))
      << eq_const_rw->ToString();
  for (const Expression& e :
       {chain, chain3, antisym, cycle, bounds, eq_const}) {
    const Expression once = pred(e);
    ExpectPredParity(e, once, schema, rows);
    EXPECT_EQ(pred(once)->ToString(), once->ToString()) << e->ToString();
  }
  // Value context, DOUBLE (NaN), case-insensitive collation, and mixed
  // signedness are left alone; a possibly-throwing sibling still allows
  // appending the derived non-throwing bound after all original conjuncts.
  const Expression dbl =
      all({cmp(ColumnValueExp("d"), BO::kLessThan, ColumnValueExp("e")),
           cmp(ColumnValueExp("e"), BO::kLessThanEquals,
               ConstantValueExp(Value(1.0)))});
  const Expression ci =
      all({cmp(ColumnValueExp("ci"), BO::kLessThan, ColumnValueExp("cj")),
           cmp(ColumnValueExp("cj"), BO::kLessThanEquals,
               ConstantValueExp(Value(std::string("m"))))});
  const Expression mixed =
      all({cmp(x, BO::kLessThan, ColumnValueExp("u")),
           cmp(ColumnValueExp("u"), BO::kLessThanEquals,
               ConstantValueExp(Value(int64_t{10}).WithUnsigned()))});
  for (const Expression& e : {dbl, ci, mixed}) {
    EXPECT_EQ(pred(e)->ToString(), e->ToString());
  }
  const Expression throwing =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(FunctionCallExp("div", {i64(1), z}), BO::kEquals, i64(1))});
  const Expression throwing_rw = pred(throwing);
  EXPECT_TRUE(has(throwing_rw, cmp(x, BO::kLessThan, i64(10))))
      << throwing_rw->ToString();
  EXPECT_EQ(pred(throwing_rw)->ToString(), throwing_rw->ToString());
  EXPECT_EQ(rw.Rewrite(chain, RewriteContext::kValue)->ToString(),
            chain->ToString());
  // Plain VARCHAR chains are byte-ordered and do derive.
  const Expression str_chain =
      all({cmp(ColumnValueExp("s"), BO::kLessThan, ColumnValueExp("w")),
           cmp(ColumnValueExp("w"), BO::kLessThanEquals,
               ConstantValueExp(Value(std::string("m"))))});
  EXPECT_TRUE(
      has(pred(str_chain), cmp(ColumnValueExp("s"), BO::kLessThan,
                               ConstantValueExp(Value(std::string("m"))))))
      << pred(str_chain)->ToString();
}

TEST(ExpressionRewriteTest, InequalityClosureFoldsWeakCyclesToEquality) {
  using BO = BinaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column cj_col("cj", ValueType::kVarChar);
  cj_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column ck_col("ck", ValueType::kVarChar);
  ck_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("z", ValueType::kInt64), Column("w", ValueType::kInt64),
            Column("d", ValueType::kDouble), Column("e", ValueType::kDouble),
            Column("f", ValueType::kDouble), ci_col, cj_col, ck_col, u_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");
  const Expression z = ColumnValueExp("z");
  const Expression w = ColumnValueExp("w");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto cmp = [](const Expression& l, BO op, const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto all = [](std::vector<Expression> parts) {
    Expression acc = parts.front();
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(acc, BinaryOperation::kAnd, parts[i]);
    }
    return acc;
  };
  const auto pred = [&](const Expression& e) {
    return rw.Rewrite(e, RewriteContext::kPredicate);
  };
  const auto has = [](const Expression& e, const Expression& part) {
    return e->ToString().find(part->ToString()) != std::string::npos;
  };
  std::vector<Row> rows;
  const std::vector<Value> grid = {Value(), Value(int64_t{4}),
                                   Value(int64_t{5}), Value(int64_t{9})};
  for (const Value& xv : grid) {
    for (const Value& yv : grid) {
      for (const Value& zv : grid) {
        for (const Value& wv : grid) {
          rows.push_back(Row({xv, yv, zv, wv, Value(), Value(), Value(),
                              Value(), Value(), Value(), Value()}));
        }
      }
    }
  }
  const Expression cycle3 =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x)});
  const Expression cycle4 =
      all({cmp(x, BO::kLessThanEquals, y), cmp(z, BO::kGreaterThanEquals, y),
           cmp(z, BO::kLessThanEquals, w), cmp(w, BO::kLessThanEquals, x)});
  const Expression mixed_eq =
      all({cmp(x, BO::kEquals, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x), cmp(w, BO::kGreaterThan, i64(4))});
  const Expression with_bound = all(
      {cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, z),
       cmp(z, BO::kLessThanEquals, x), cmp(z, BO::kLessThanEquals, i64(5))});
  // Only x, y form a cycle; z hangs off it and stays an inequality.
  const Expression partial =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, x),
           cmp(y, BO::kLessThanEquals, z)});
  const Expression eq_only =
      all({cmp(x, BO::kEquals, y), cmp(y, BO::kEquals, z)});

  const Expression cycle3_rw = pred(cycle3);
  const Expression cycle4_rw = pred(cycle4);
  const Expression mixed_eq_rw = pred(mixed_eq);
  const Expression with_bound_rw = pred(with_bound);
  const Expression partial_rw = pred(partial);

  const auto no_ineq = [](const Expression& e) {
    const std::string s = e->ToString();
    return s.find('<') == std::string::npos && s.find('>') == std::string::npos;
  };
  EXPECT_TRUE(has(cycle3_rw, cmp(x, BO::kEquals, y))) << cycle3_rw->ToString();
  EXPECT_TRUE(has(cycle3_rw, cmp(x, BO::kEquals, z))) << cycle3_rw->ToString();
  EXPECT_TRUE(no_ineq(cycle3_rw)) << cycle3_rw->ToString();
  EXPECT_TRUE(has(cycle4_rw, cmp(x, BO::kEquals, y))) << cycle4_rw->ToString();
  EXPECT_TRUE(has(cycle4_rw, cmp(x, BO::kEquals, z))) << cycle4_rw->ToString();
  EXPECT_TRUE(has(cycle4_rw, cmp(x, BO::kEquals, w))) << cycle4_rw->ToString();
  EXPECT_TRUE(no_ineq(cycle4_rw)) << cycle4_rw->ToString();
  EXPECT_TRUE(has(mixed_eq_rw, cmp(x, BO::kEquals, z)))
      << mixed_eq_rw->ToString();
  EXPECT_FALSE(has(mixed_eq_rw, cmp(y, BO::kLessThanEquals, z)))
      << mixed_eq_rw->ToString();
  EXPECT_TRUE(has(mixed_eq_rw, cmp(w, BO::kGreaterThan, i64(4))))
      << mixed_eq_rw->ToString();
  EXPECT_FALSE(has(with_bound_rw, cmp(z, BO::kLessThanEquals, x)))
      << with_bound_rw->ToString();
  EXPECT_TRUE(has(with_bound_rw, cmp(x, BO::kLessThanEquals, i64(5))))
      << with_bound_rw->ToString();
  EXPECT_TRUE(has(partial_rw, cmp(x, BO::kEquals, y)))
      << partial_rw->ToString();
  EXPECT_TRUE(has(partial_rw, cmp(y, BO::kLessThanEquals, z)))
      << partial_rw->ToString();
  EXPECT_TRUE(has(pred(eq_only), cmp(y, BO::kEquals, z)))
      << pred(eq_only)->ToString();
  for (const Expression& e :
       {cycle3, cycle4, mixed_eq, with_bound, partial, eq_only}) {
    const Expression once = pred(e);
    ExpectPredParity(e, once, schema, rows);
    EXPECT_EQ(pred(once)->ToString(), once->ToString()) << e->ToString();
  }
  // DOUBLE (NaN / -0.0), case-insensitive collation, mixed signedness and a
  // possibly-throwing conjunct keep every cycle edge.
  const Expression dbl =
      all({cmp(ColumnValueExp("d"), BO::kLessThanEquals, ColumnValueExp("e")),
           cmp(ColumnValueExp("e"), BO::kLessThanEquals, ColumnValueExp("f")),
           cmp(ColumnValueExp("f"), BO::kLessThanEquals, ColumnValueExp("d"))});
  const Expression ci = all(
      {cmp(ColumnValueExp("ci"), BO::kLessThanEquals, ColumnValueExp("cj")),
       cmp(ColumnValueExp("cj"), BO::kLessThanEquals, ColumnValueExp("ck")),
       cmp(ColumnValueExp("ck"), BO::kLessThanEquals, ColumnValueExp("ci"))});
  const Expression mixed =
      all({cmp(x, BO::kLessThanEquals, y),
           cmp(y, BO::kLessThanEquals, ColumnValueExp("u")),
           cmp(ColumnValueExp("u"), BO::kLessThanEquals, x)});
  const Expression throwing =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x),
           cmp(FunctionCallExp("div", {i64(1), w}), BO::kEquals, i64(1))});
  for (const Expression& e : {dbl, ci, mixed, throwing}) {
    EXPECT_EQ(pred(e)->ToString(), e->ToString());
  }
  EXPECT_EQ(rw.Rewrite(cycle3, RewriteContext::kValue)->ToString(),
            cycle3->ToString());
}

TEST(ExpressionRewriteTest, InequalityClosureOverSqlEngine) {
  RewriteSql sql;
  sql.Exec("CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, x INT64, y INT64);");
  std::vector<std::pair<std::optional<int64_t>, std::optional<int64_t>>> xy;
  std::string insert = "INSERT INTO t VALUES ";
  int64_t id = 0;
  for (int64_t xv = 0; xv <= 15; ++xv) {
    for (int64_t yv = 0; yv <= 15; ++yv) {
      const std::optional<int64_t> xo =
          xv == 15 ? std::nullopt : std::optional<int64_t>(xv);
      const std::optional<int64_t> yo =
          yv == 15 ? std::nullopt : std::optional<int64_t>(yv);
      xy.emplace_back(xo, yo);
      insert += (id == 0 ? "(" : ", (") + std::to_string(id) + ", " +
                (xo ? std::to_string(*xo) : std::string("NULL")) + ", " +
                (yo ? std::to_string(*yo) : std::string("NULL")) + ")";
      ++id;
    }
  }
  sql.Exec(insert + ";");
  const auto expect = [&](const std::string& where, auto p) {
    int64_t want = 0;
    for (const auto& [xo, yo] : xy) {
      want += (xo && yo && p(*xo, *yo)) ? 1 : 0;
    }
    EXPECT_EQ(sql.Count(where), want) << where;
  };

  expect("x < y AND y <= 10",
         [](int64_t a, int64_t b) { return a < b && b <= 10; });
  expect("x <= y AND y <= x", [](int64_t a, int64_t b) { return a == b; });
  expect("x < y AND x >= 10 AND y <= 5",
         [](int64_t, int64_t) { return false; });
  expect("x > y AND y >= 12",
         [](int64_t a, int64_t b) { return a > b && b >= 12; });

  const std::string plan = sql.Explain("x < y AND y <= 10");
  EXPECT_NE(plan.find("x < 10"), std::string::npos) << plan;
}

TEST(ExpressionRewriteTest, WeakCycleEqualityOverSqlEngine) {
  RewriteSql sql;
  sql.Exec(
      "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, x INT64, y INT64, "
      "z INT64);");
  struct Xyz {
    std::optional<int64_t> x, y, z;
  };
  std::vector<Xyz> rows;
  std::string insert = "INSERT INTO t VALUES ";
  const auto lit = [](const std::optional<int64_t>& v) {
    return v ? std::to_string(*v) : std::string("NULL");
  };
  int64_t id = 0;
  for (int64_t xv = 0; xv <= 4; ++xv) {
    for (int64_t yv = 0; yv <= 4; ++yv) {
      for (int64_t zv = 0; zv <= 4; ++zv) {
        const auto opt = [](int64_t v) {
          return v == 4 ? std::nullopt : std::optional<int64_t>(v);
        };
        rows.push_back({opt(xv), opt(yv), opt(zv)});
        insert += (id == 0 ? "(" : ", (") + std::to_string(id) + ", " +
                  lit(rows.back().x) + ", " + lit(rows.back().y) + ", " +
                  lit(rows.back().z) + ")";
        ++id;
      }
    }
  }
  sql.Exec(insert + ";");
  const auto expect = [&](const std::string& where, auto p) {
    int64_t want = 0;
    for (const Xyz& r : rows) {
      want += (r.x && r.y && r.z && p(*r.x, *r.y, *r.z)) ? 1 : 0;
    }
    EXPECT_EQ(sql.Count(where), want) << where;
  };

  expect("x <= y AND y <= z AND z <= x",
         [](int64_t a, int64_t b, int64_t c) { return a == b && b == c; });
  expect("x = y AND y >= z AND z >= x",
         [](int64_t a, int64_t b, int64_t c) { return a == b && b == c; });
  expect("x <= y AND y <= z AND z <= x AND z >= 2",
         [](int64_t a, int64_t b, int64_t c) {
           return a == b && b == c && a >= 2;
         });
  expect("x <= y AND y <= z AND z < x",
         [](int64_t, int64_t, int64_t) { return false; });

  const std::string plan = sql.Explain("x <= y AND y <= z AND z <= x");
  EXPECT_NE(plan.find("t.x = t.y"), std::string::npos) << plan;
  EXPECT_NE(plan.find("t.x = t.z"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("<="), std::string::npos) << plan;
}

TEST(ExpressionRewriteTest, OrNullSafeEqualityRecognition) {
  Schema schema("t", {Column(ColumnName("t", "a"), ValueType::kInt64),
                      Column(ColumnName("t", "b"), ValueType::kInt64),
                      Column(ColumnName("t", "d1"), ValueType::kDouble),
                      Column(ColumnName("t", "d2"), ValueType::kDouble)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema, /*trust_not_null=*/false);
  Expression a = ColumnValueExp("t.a");
  Expression b = ColumnValueExp("t.b");
  Expression d1 = ColumnValueExp("t.d1");
  Expression d2 = ColumnValueExp("t.d2");
  Expression int_or = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kEquals, b), BinaryOperation::kOr,
      BinaryExpressionExp(UnaryExpressionExp(a, UnaryOperation::kIsNull),
                          BinaryOperation::kAnd,
                          UnaryExpressionExp(b, UnaryOperation::kIsNull)));
  Expression dbl_or = BinaryExpressionExp(
      BinaryExpressionExp(d1, BinaryOperation::kEquals, d2),
      BinaryOperation::kOr,
      BinaryExpressionExp(UnaryExpressionExp(d1, UnaryOperation::kIsNull),
                          BinaryOperation::kAnd,
                          UnaryExpressionExp(d2, UnaryOperation::kIsNull)));

  Expression pred_rw = rewriter.Rewrite(int_or, RewriteContext::kPredicate);
  Expression val_rw = rewriter.Rewrite(int_or, RewriteContext::kValue);
  Expression dbl_rw = rewriter.Rewrite(dbl_or, RewriteContext::kPredicate);

  ASSERT_EQ(pred_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(pred_rw->AsBinaryExpression().Op(),
            BinaryOperation::kIsNotDistinctFrom);
  EXPECT_EQ(val_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_NE(val_rw->AsBinaryExpression().Op(),
            BinaryOperation::kIsNotDistinctFrom);
  EXPECT_EQ(dbl_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_NE(dbl_rw->AsBinaryExpression().Op(),
            BinaryOperation::kIsNotDistinctFrom);
}

TEST(ExpressionRewriteTest, UpperLowerUndCiSargableAndAbsNotNullRange) {
  Column ci_col(ColumnName("c", "ci_name"), ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col(ColumnName("c", "bin_name"), ValueType::kVarChar);
  Column nullable_score(ColumnName("c", "score"), ValueType::kInt64);
  Column notnull_score(ColumnName("c", "nn_score"), ValueType::kInt64,
                       Constraint(Constraint::kNotNull));
  Schema schema("c", {ci_col, bin_col, nullable_score, notnull_score});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema, /*trust_not_null=*/true);

  Expression upper_ci = BinaryExpressionExp(
      FunctionCallExp("upper", {ColumnValueExp("c.ci_name")}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("N42"))));
  Expression upper_ci_impossible = BinaryExpressionExp(
      FunctionCallExp("upper", {ColumnValueExp("c.ci_name")}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("n42"))));
  Expression upper_bin = BinaryExpressionExp(
      FunctionCallExp("upper", {ColumnValueExp("c.bin_name")}),
      BinaryOperation::kEquals, ConstantValueExp(Value(std::string("N42"))));
  Expression abs_nullable = BinaryExpressionExp(
      FunctionCallExp("abs", {ColumnValueExp("c.score")}),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{60})));
  Expression abs_notnull = BinaryExpressionExp(
      FunctionCallExp("abs", {ColumnValueExp("c.nn_score")}),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{60})));

  Expression rw_upper_ci =
      rewriter.Rewrite(upper_ci, RewriteContext::kPredicate);
  Expression rw_upper_imp =
      rewriter.Rewrite(upper_ci_impossible, RewriteContext::kPredicate);
  Expression rw_upper_bin =
      rewriter.Rewrite(upper_bin, RewriteContext::kPredicate);
  Expression rw_abs_null =
      rewriter.Rewrite(abs_nullable, RewriteContext::kPredicate);
  Expression rw_abs_null_again =
      rewriter.Rewrite(rw_abs_null, RewriteContext::kPredicate);
  Expression rw_abs_nn =
      rewriter.Rewrite(abs_notnull, RewriteContext::kPredicate);

  ASSERT_EQ(rw_upper_ci->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw_upper_ci->AsBinaryExpression().Op(), BinaryOperation::kEquals);
  EXPECT_EQ(rw_upper_ci->AsBinaryExpression().Left()->Type(),
            TypeTag::kColumnValue);
  ASSERT_EQ(rw_upper_imp->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw_upper_imp->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);
  ASSERT_EQ(rw_upper_bin->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw_upper_bin->AsBinaryExpression().Left()->Type(),
            TypeTag::kFunctionCallExp);
  ASSERT_EQ(rw_abs_null->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw_abs_null->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  EXPECT_EQ(rw_abs_null->ToString(), rw_abs_null_again->ToString());
  ASSERT_EQ(rw_abs_nn->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(rw_abs_nn->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThan);
}

TEST(ExpressionRewriteTest, RowConstructorRangeAndInExpand) {
  Schema schema("o", {Column(ColumnName("o", "a"), ValueType::kInt64),
                      Column(ColumnName("o", "b"), ValueType::kInt64)});
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema, /*trust_not_null=*/false);
  const Expression row_ab = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value(std::string("f1"))), ColumnValueExp("o.a"),
       ConstantValueExp(Value(int64_t{1})),
       ConstantValueExp(Value(std::string("f2"))), ColumnValueExp("o.b"),
       ConstantValueExp(Value(int64_t{1}))});
  const Value tup1 =
      Value::Struct({{"f1", Value(int64_t{10})}, {"f2", Value(int64_t{20})}});
  const Value tup2 =
      Value::Struct({{"f1", Value(int64_t{30})}, {"f2", Value(int64_t{40})}});

  Expression gt_expr = BinaryExpressionExp(
      row_ab, BinaryOperation::kGreaterThan, ConstantValueExp(tup1));
  Expression eq_expr = BinaryExpressionExp(row_ab, BinaryOperation::kEquals,
                                           ConstantValueExp(tup1));
  Expression in_expr =
      InExpressionExp(row_ab, {ConstantValueExp(tup1), ConstantValueExp(tup2)});

  Expression rw_gt = rewriter.Rewrite(gt_expr, RewriteContext::kPredicate);
  Expression rw_eq = rewriter.Rewrite(eq_expr, RewriteContext::kPredicate);
  Expression rw_in = rewriter.Rewrite(in_expr, RewriteContext::kPredicate);

  EXPECT_EQ(rw_gt->ToString().find("__struct_json__"), std::string::npos)
      << rw_gt->ToString();
  EXPECT_NE(rw_gt->ToString().find("o.a >= 10"), std::string::npos)
      << rw_gt->ToString();
  EXPECT_EQ(rw_eq->ToString().find("__struct_json__"), std::string::npos)
      << rw_eq->ToString();
  EXPECT_NE(rw_eq->ToString().find("o.a = 10"), std::string::npos)
      << rw_eq->ToString();
  EXPECT_NE(rw_eq->ToString().find("o.b = 20"), std::string::npos)
      << rw_eq->ToString();
  EXPECT_EQ(rw_in->ToString().find("__struct_json__"), std::string::npos)
      << rw_in->ToString();
  EXPECT_NE(rw_in->ToString().find("o.a = 10"), std::string::npos)
      << rw_in->ToString();
  EXPECT_NE(rw_in->ToString().find("o.a = 30"), std::string::npos)
      << rw_in->ToString();
}

TEST(ExpressionRewriteTest,
     InequalityClosureWithUnsafeSiblingsPreservesSemantics) {
  using BO = BinaryOperation;
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("z", ValueType::kInt64), Column("w", ValueType::kInt64),
            Column("s", ValueType::kVarChar),
            Column("pat", ValueType::kVarChar), ci_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  const Expression x = ColumnValueExp("x");
  const Expression y = ColumnValueExp("y");
  const Expression z = ColumnValueExp("z");
  const Expression w = ColumnValueExp("w");
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto cmp = [](const Expression& l, BO op, const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto all = [](std::vector<Expression> parts) {
    Expression acc = parts.front();
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(acc, BO::kAnd, parts[i]);
    }
    return acc;
  };
  const auto pred = [&](const Expression& e) {
    return rw.Rewrite(e, RewriteContext::kPredicate);
  };
  const auto derived = cmp(x, BO::kLessThan, i64(10));
  const auto has_derived = [&](const Expression& e) {
    return e->ToString().find(derived->ToString()) != std::string::npos;
  };
  const auto last_conj_is = [](const Expression& e, const Expression& want) {
    const std::vector<Expression> parts = SplitConjuncts(e);
    return !parts.empty() && parts.back()->ToString() == want->ToString();
  };

  // Non-throwing derived bound is appended after unsafe siblings: throwing
  // division (both trailing and in the middle), dynamic/CI LIKE, non-total OR,
  // volatile RAND(), and ParameterSlot.
  const Expression div_tail =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(FunctionCallExp("div", {i64(1), z}), BO::kEquals, i64(1))});
  const Expression div_mid =
      all({cmp(x, BO::kLessThan, y),
           cmp(FunctionCallExp("div", {i64(1), z}), BO::kEquals, i64(1)),
           cmp(y, BO::kLessThanEquals, i64(10))});
  const Expression dyn_like =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(ColumnValueExp("s"), BO::kLike, ColumnValueExp("pat"))});
  const Expression ci_like =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(ColumnValueExp("ci"), BO::kLike,
               ConstantValueExp(Value(std::string("%foo%"))))});
  const Expression unsafe_or =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           BinaryExpressionExp(cmp(BinaryExpressionExp(z, BO::kAdd, w),
                                   BO::kGreaterThan, i64(0)),
                               BO::kOr, cmp(w, BO::kEquals, i64(1)))});
  const Expression volatile_rand =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(FunctionCallExp("rand", {}), BO::kGreaterThan,
               ConstantValueExp(Value(0.5)))});
  const Expression with_param =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThanEquals, i64(10)),
           cmp(z, BO::kEquals,
               std::make_shared<ParameterSlot>(0, Value(int64_t{1})))});
  for (const Expression& e :
       {div_tail, div_mid, dyn_like, ci_like, unsafe_or, volatile_rand}) {
    const Expression got = pred(e);
    EXPECT_TRUE(has_derived(got)) << e->ToString() << " -> " << got->ToString();
    EXPECT_TRUE(last_conj_is(got, derived))
        << e->ToString() << " -> " << got->ToString();
    EXPECT_EQ(pred(got)->ToString(), got->ToString()) << e->ToString();
    EXPECT_EQ(rw.Rewrite(e, RewriteContext::kValue)->ToString(), e->ToString())
        << e->ToString();
  }
  // sarg_simplify has allows_param=false, so ParameterSlot stays untouched.
  EXPECT_EQ(pred(with_param)->ToString(), with_param->ToString());

  // Exact 3VL and error parity (including z = 0 div-by-zero) for throwing
  // siblings in both trailing and middle positions.
  std::vector<Row> rows;
  for (const Value& xv : {Value(), Value(int64_t{5}), Value(int64_t{12})}) {
    for (const Value& yv : {Value(), Value(int64_t{9}), Value(int64_t{15})}) {
      for (const Value& zv : {Value(), Value(int64_t{0}), Value(int64_t{1})}) {
        rows.push_back(
            Row({xv, yv, zv, Value(int64_t{0}), Value(), Value(), Value()}));
      }
    }
  }
  for (const Expression& e : {div_tail, div_mid}) {
    const Expression got = pred(e);
    ExpectPredParity(e, got, schema, rows);
    for (const Row& row : rows) {
      const auto orig = e->TryEvaluate(row, schema);
      const auto rew = got->TryEvaluate(row, schema);
      EXPECT_EQ(orig.HasValue(), rew.HasValue()) << e->ToString();
    }
  }

  // Destructive actions (FALSE folding on strict cycles or emptied bounds, and
  // weak-cycle replacement) remain blocked when any sibling is unsafe.
  const Expression strict_cycle_throw =
      all({cmp(x, BO::kLessThan, y), cmp(y, BO::kLessThan, x),
           cmp(FunctionCallExp("div", {i64(1), z}), BO::kEquals, i64(1))});
  const Expression empty_bound_throw =
      all({cmp(x, BO::kLessThan, y), cmp(x, BO::kGreaterThanEquals, i64(10)),
           cmp(y, BO::kLessThanEquals, i64(5)),
           cmp(FunctionCallExp("div", {i64(1), z}), BO::kEquals, i64(1))});
  const Expression weak_cycle_param =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x),
           cmp(w, BO::kEquals,
               std::make_shared<ParameterSlot>(0, Value(int64_t{1})))});
  const Expression weak_cycle_rand =
      all({cmp(x, BO::kLessThanEquals, y), cmp(y, BO::kLessThanEquals, z),
           cmp(z, BO::kLessThanEquals, x),
           cmp(FunctionCallExp("rand", {}), BO::kGreaterThan,
               ConstantValueExp(Value(0.5)))});
  for (const Expression& e : {strict_cycle_throw, empty_bound_throw,
                              weak_cycle_param, weak_cycle_rand}) {
    EXPECT_EQ(pred(e)->ToString(), e->ToString());
  }

  // End-to-end SQL check: derived bound appears while z = 0 still raises when
  // safe conjuncts pass; contradictory cycle does not fold away DIV(1, z).
  RewriteSql sql;
  sql.Exec(
      "CREATE TABLE t (id INT64 NOT NULL PRIMARY KEY, x INT64, y INT64, "
      "z INT64);");
  sql.Exec("INSERT INTO t VALUES (1, 1, 5, 1), (2, 12, 15, 0);");
  const std::string plan = sql.Explain("x < y AND y <= 10 AND DIV(1, z) = 1");
  EXPECT_NE(plan.find("x < 10"), std::string::npos) << plan;
  EXPECT_EQ(sql.Count("x < y AND y <= 10 AND DIV(1, z) = 1"), 1);
  const std::string cycle_plan =
      sql.Explain("x < y AND DIV(1, z) = 1 AND y < x");
  EXPECT_NE(cycle_plan.find("div"), std::string::npos) << cycle_plan;
  sql.Exec("INSERT INTO t VALUES (3, 1, 5, 0);");
  EXPECT_FALSE(sql.Succeeds(
      "SELECT COUNT(*) FROM t WHERE x < y AND y <= 10 AND DIV(1, z) = 1"));
}

TEST(ExpressionRewriteTest, ResolveFnSBRecognizesSafeArithmetic) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "t",
      {Column("i", ValueType::kInt64), u_col, Column("d", ValueType::kDouble),
       Column("n", ValueType::kNumeric), Column("s", ValueType::kVarChar)});
  const Expression i = ColumnValueExp("i");
  const Expression u = ColumnValueExp("u");
  const Expression d = ColumnValueExp("d");
  const Expression n = ColumnValueExp("n");
  const Expression s = ColumnValueExp("s");
  const Expression null_v = ConstantValueExp(Value{});

  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {i, i}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_subtract", {u, u}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_multiply", {i, d}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_multiply", {n, u}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {null_v, i}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {i, i}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {i, u}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {n, i}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {n, d}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {null_v, d}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {i}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {u}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {d}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {n}), schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {null_v}), schema));
  // Unsignedness must be preserved for safe_add(u, u) and safe_negate(u) so
  // substr(s, ...) still rejects unsigned position arguments.
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("substr", {s, FunctionCallExp("safe_add", {u, u})}),
      schema));
  EXPECT_TRUE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("substr", {s, FunctionCallExp("safe_add", {i, i})}),
      schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("substr", {s, FunctionCallExp("safe_negate", {u})}),
      schema));

  // Mixed signed/unsigned sign depends on the runtime value for add/sub/mul.
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {i, u}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_subtract", {u, i}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_multiply", {i, u}), schema));

  // Non-numeric operands, wrong arity, and throwing children stay rejected.
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {s, i}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {null_v, s}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_divide", {s, d}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {s}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_add", {i}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp("safe_negate", {i, i}), schema));
  EXPECT_FALSE(SafeToReduceEvaluationCountWithSchema(
      FunctionCallExp(
          "safe_add",
          {i, BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                  BinaryOperation::kDivide,
                                  ConstantValueExp(Value(int64_t{0})))}),
      schema));
}

TEST(ExpressionRewriteTest,
     SimplifyIfFoldsAndCanonicalizesPreservingSemantics) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "t",
      {BooleanColumn("b"), BooleanColumn("b2"), Column("i", ValueType::kInt64),
       u_col, Column("d", ValueType::kDouble), Column("n", ValueType::kNumeric),
       Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  ExpressionRewriter untyped(ExpressionRuleSet::Default());
  auto col = [](const char* name) { return ColumnValueExp(name); };
  auto lit = [](const Value& v) { return ConstantValueExp(v); };
  auto iff = [](Expression c, Expression a, Expression b) {
    return FunctionCallExp("if", {std::move(c), std::move(a), std::move(b)});
  };
  const Expression div0_dbl = BinaryExpressionExp(
      lit(Value(int64_t{1})), BinaryOperation::kDivide, lit(Value(int64_t{0})));
  const Expression div0_int =
      FunctionCallExp("div", {lit(Value(int64_t{1})), lit(Value(int64_t{0}))});
  const Expression one = lit(Value(int64_t{1}));
  const Expression two = lit(Value(int64_t{2}));
  const Expression nan_lit =
      lit(Value(std::numeric_limits<double>::quiet_NaN()));
  const Row sample_row({Value(true), Value(false), Value(int64_t{7}),
                        Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned(),
                        Value(2.5), Value::Numeric(Numeric128::FromInt64(3, 0)),
                        Value(std::string("hi")), Value::Date("2025-01-01")});
  auto expect_exact_eval = [&](const Expression& orig, const Expression& out,
                               const Row& row) {
    const auto expected = orig->TryEvaluate(row, schema);
    const auto actual = out->TryEvaluate(row, schema);
    ASSERT_EQ(expected.HasValue(), actual.HasValue())
        << orig->ToString() << " -> " << out->ToString();
    if (!expected.HasValue()) {
      return;
    }
    EXPECT_EQ(actual.Value().type, expected.Value().type)
        << orig->ToString() << " -> " << out->ToString();
    EXPECT_EQ(actual.Value().IsUnsigned(), expected.Value().IsUnsigned())
        << orig->ToString() << " -> " << out->ToString();
    EXPECT_EQ(actual.Value().IsJson(), expected.Value().IsJson())
        << orig->ToString() << " -> " << out->ToString();
    EXPECT_EQ(actual.Value().Collation(), expected.Value().Collation())
        << orig->ToString() << " -> " << out->ToString();
    if (expected.Value().type == ValueType::kDouble) {
      if (std::isnan(expected.Value().value.double_value)) {
        EXPECT_TRUE(std::isnan(actual.Value().value.double_value));
      } else {
        EXPECT_EQ(actual.Value().value.double_value,
                  expected.Value().value.double_value);
        EXPECT_EQ(std::signbit(actual.Value().value.double_value),
                  std::signbit(expected.Value().value.double_value));
      }
    } else if (!expected.Value().IsNull()) {
      EXPECT_EQ(actual.Value(), expected.Value())
          << orig->ToString() << " -> " << out->ToString();
    }
  };

  // Constant-condition folding & short-circuit error suppression.
  std::unordered_set<std::string> fired;
  Expression true_div0_dbl;
  Expression false_div0_dbl;
  Expression null_div0_dbl;
  Expression true_div0_int;
  Expression false_div0_int;
  Expression null_div0_int;
  {
    ScopedExpressionRuleTrace trace(&fired);
    true_div0_dbl = rw.Rewrite(iff(lit(Value(true)), one, div0_dbl));
    false_div0_dbl = rw.Rewrite(iff(lit(Value(false)), div0_dbl, two));
    null_div0_dbl = rw.Rewrite(iff(lit(Value()), div0_dbl, two));
    true_div0_int = rw.Rewrite(iff(lit(Value(true)), one, div0_int));
    false_div0_int = rw.Rewrite(iff(lit(Value(false)), div0_int, two));
    null_div0_int = rw.Rewrite(iff(lit(Value()), div0_int, two));
  }

  EXPECT_TRUE(fired.contains("simplify_if"));
  for (const Expression& folded :
       {true_div0_dbl, false_div0_dbl, null_div0_dbl, true_div0_int,
        false_div0_int, null_div0_int}) {
    EXPECT_EQ(folded->Type(), TypeTag::kConstantValue) << folded->ToString();
  }
  expect_exact_eval(iff(lit(Value(true)), one, div0_dbl), true_div0_dbl,
                    sample_row);
  expect_exact_eval(iff(lit(Value(false)), div0_dbl, two), false_div0_dbl,
                    sample_row);
  expect_exact_eval(iff(lit(Value()), div0_dbl, two), null_div0_dbl,
                    sample_row);
  expect_exact_eval(iff(lit(Value(true)), one, div0_int), true_div0_int,
                    sample_row);
  expect_exact_eval(iff(lit(Value(false)), div0_int, two), false_div0_int,
                    sample_row);
  expect_exact_eval(iff(lit(Value()), div0_int, two), null_div0_int,
                    sample_row);

  // Taken error branch still throws; non-boolean truthiness (NaN/-0.0/0.0/"").
  const Expression taken_err = iff(lit(Value(false)), one, div0_dbl);
  EXPECT_FALSE(
      rw.Rewrite(taken_err)->TryEvaluate(sample_row, schema).HasValue());
  const Expression nan_cond = iff(nan_lit, one, div0_int);
  const Expression neg0_cond = iff(lit(Value(-0.0)), div0_int, two);
  const Expression empty_str_cond =
      iff(lit(Value(std::string(""))), one, div0_int);
  expect_exact_eval(nan_cond, rw.Rewrite(nan_cond), sample_row);
  expect_exact_eval(neg0_cond, rw.Rewrite(neg0_cond), sample_row);
  expect_exact_eval(empty_str_cond, rw.Rewrite(empty_str_cond), sample_row);

  // Numeric coercion, unsigned preservation, typed NULL, and no-schema safety.
  for (const Expression& expr :
       {iff(lit(Value(true)), col("i"), col("d")),
        iff(lit(Value(true)), col("i"), col("n")),
        iff(lit(Value(true)), col("u"), col("d")),
        iff(lit(Value(true)), col("u"), col("n")),
        iff(lit(Value(true)), lit(Value()), col("i")),
        iff(lit(Value(true)), lit(Value()), col("d")),
        iff(lit(Value(true)), lit(Value()), lit(Value()))}) {
    const Expression out = rw.Rewrite(expr);
    EXPECT_NE(out->Type(), TypeTag::kFunctionCallExp) << out->ToString();
    EXPECT_EQ(out->ResultType(schema).GetType(),
              expr->ResultType(schema).GetType())
        << expr->ToString() << " -> " << out->ToString();
    expect_exact_eval(expr, out, sample_row);
  }
  const Expression untyped_const_mixed =
      iff(lit(Value(true)), col("i"), col("d"));
  const Expression untyped_out = untyped.Rewrite(untyped_const_mixed);
  EXPECT_EQ(untyped_out->Type(), TypeTag::kFunctionCallExp);
  expect_exact_eval(untyped_const_mixed, untyped_out, sample_row);

  // Identical-branch folding: preserves NULL, NaN, -0.0, unsigned, JSON,
  // collation, and refuses to drop throwing or volatile conditions.
  const Expression same_null = iff(col("b"), lit(Value()), lit(Value()));
  const Expression same_nan = iff(col("d"), nan_lit, nan_lit);
  const Expression same_col_untyped = iff(lit(Value(true)), col("i"), col("i"));
  const Expression same_col_cmp =
      iff(BinaryExpressionExp(col("i"), BinaryOperation::kEquals, one),
          col("s"), col("s"));
  const Expression same_throw_branch = iff(col("b"), div0_int, div0_int);
  const Expression same_volatile_branch =
      iff(col("b"), FunctionCallExp("rand", {}), FunctionCallExp("rand", {}));
  EXPECT_EQ(rw.Rewrite(same_null)->Type(), TypeTag::kConstantValue);
  expect_exact_eval(same_nan, rw.Rewrite(same_nan),
                    Row({Value(), Value(), Value(int64_t{0}), Value(int64_t{0}),
                         Value(std::numeric_limits<double>::quiet_NaN()),
                         Value(), Value(), Value()}));
  EXPECT_EQ(untyped.Rewrite(same_col_untyped)->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(rw.Rewrite(same_col_cmp)->Type(), TypeTag::kColumnValue);
  EXPECT_FALSE(rw.Rewrite(same_throw_branch)
                   ->TryEvaluate(sample_row, schema)
                   .HasValue());
  EXPECT_EQ(rw.Rewrite(same_volatile_branch)->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(
      rw.Rewrite(same_volatile_branch)->AsFunctionCallExpression().FuncName(),
      "rand");

  const Expression throw_cond_same =
      iff(BinaryExpressionExp(div0_dbl, BinaryOperation::kEquals,
                              lit(Value(int64_t{0}))),
          one, one);
  const Expression volatile_cond_same =
      iff(BinaryExpressionExp(FunctionCallExp("rand", {}),
                              BinaryOperation::kGreaterThan, lit(Value(0.5))),
          one, one);
  const Expression pos_neg_zero =
      iff(col("b"), lit(Value(0.0)), lit(Value(-0.0)));
  const Expression signed_vs_unsigned =
      iff(col("b"), one, lit(Value(int64_t{1}).WithUnsigned()));
  const Expression str_vs_json = iff(col("b"), lit(Value(std::string("1"))),
                                     lit(Value(std::string("1")).WithJson()));
  const Expression ci_vs_plain = iff(
      col("b"),
      lit(ApplyCollation(Value(std::string("a")), Collation::kCaseInsensitive)),
      lit(Value(std::string("a"))));
  const Expression rw_throw_cond = rw.Rewrite(throw_cond_same);
  EXPECT_FALSE(rw_throw_cond->TryEvaluate(sample_row, schema).HasValue());
  EXPECT_NE(rw.Rewrite(volatile_cond_same)->Type(), TypeTag::kConstantValue);
  const Row false_row({Value(false), Value(true), Value(int64_t{7}),
                       Value(static_cast<int64_t>(1)).WithUnsigned(),
                       Value(2.5), Value::Numeric(Numeric128::FromInt64(3, 0)),
                       Value(std::string("hi")), Value::Date("2025-01-01")});
  for (const Expression& distinct :
       {pos_neg_zero, signed_vs_unsigned, str_vs_json, ci_vs_plain}) {
    const Expression out = rw.Rewrite(distinct);
    EXPECT_EQ(out->Type(), TypeTag::kCaseExp) << out->ToString();
    expect_exact_eval(distinct, out, sample_row);
    expect_exact_eval(distinct, out, false_row);
  }

  // Canonicalization to CASE unlocks simplify_case and predicate_pushdown_case.
  const Expression canon_case = iff(col("b"), one, two);
  EXPECT_EQ(rw.Rewrite(canon_case)->Type(), TypeTag::kCaseExp);
  const Expression pushed = BinaryExpressionExp(iff(col("b"), one, two),
                                                BinaryOperation::kEquals, one);
  const Expression pushed_out = rw.Rewrite(pushed);
  EXPECT_EQ(pushed_out->Type(), TypeTag::kUnaryExp) << pushed_out->ToString();
  EXPECT_EQ(pushed_out->AsUnaryExpression().Op(), UnaryOperation::kIsTrue);
  const Expression bool_if = iff(col("b"), lit(Value(true)), lit(Value(false)));
  const Expression bool_if_out = rw.Rewrite(bool_if);
  EXPECT_EQ(bool_if_out->Type(), TypeTag::kUnaryExp) << bool_if_out->ToString();
  EXPECT_EQ(bool_if_out->AsUnaryExpression().Op(), UnaryOperation::kIsTrue);
  const Expression mixed_num_case = iff(col("b"), col("i"), col("d"));
  const Expression mixed_num_out = rw.Rewrite(mixed_num_case);
  EXPECT_EQ(mixed_num_out->Type(), TypeTag::kCaseExp);
  expect_exact_eval(mixed_num_case, mixed_num_out, sample_row);
  expect_exact_eval(mixed_num_case, mixed_num_out, false_row);

  // Mixed non-numeric types are NOT lowered to CASE (CASE coerces VARCHAR to
  // DATE/temporal and changes ResultType for mismatched branches).
  const Expression date_bad_str =
      iff(col("b"), col("dt"), lit(Value(std::string("not-a-date"))));
  const Expression date_good_str =
      iff(col("b"), col("dt"), lit(Value(std::string("2025-02-03"))));
  const Expression int_and_str =
      iff(col("b"), one, lit(Value(std::string("abc"))));
  for (const Expression& expr : {date_bad_str, date_good_str, int_and_str}) {
    const Expression out = rw.Rewrite(expr);
    EXPECT_EQ(out->Type(), TypeTag::kFunctionCallExp) << out->ToString();
    expect_exact_eval(expr, out, sample_row);
    expect_exact_eval(expr, out, false_row);
  }
  const Expression true_date_str =
      iff(lit(Value(true)), col("dt"), lit(Value(std::string("not-a-date"))));
  expect_exact_eval(true_date_str, rw.Rewrite(true_date_str), sample_row);

  // Nested IF/IFERROR/wrapper with a temporal static ResultType and a VARCHAR
  // leaf must also stay IF (both typed and untyped), so CASE does not coerce
  // or fail parsing the VARCHAR branch at runtime.
  const Expression nested_if_bad_null =
      iff(col("b"),
          iff(col("b2"), col("dt"), lit(Value(std::string("not-a-date")))),
          lit(Value()));
  const Expression nested_if_good_dt =
      iff(col("b"),
          iff(col("b2"), col("dt"), lit(Value(std::string("2025-02-03")))),
          col("dt"));
  const Expression nested_if_bad_str =
      iff(col("b"),
          iff(col("b2"), col("dt"), lit(Value(std::string("not-a-date")))),
          lit(Value(std::string("foo"))));
  const Expression nested_iferror_bad_null = iff(
      col("b"),
      FunctionCallExp("iferror",
                      {CastExpressionExp(lit(Value(std::string("bad"))), "DATE",
                                         /*return_null_on_error=*/false),
                       lit(Value(std::string("not-a-date")))}),
      lit(Value()));
  const Expression nested_coalesce_if_bad_null = iff(
      col("b"),
      FunctionCallExp("coalesce", {iff(col("b2"), col("dt"),
                                       lit(Value(std::string("not-a-date")))),
                                   col("dt")}),
      lit(Value()));
  for (const Expression& expr :
       {nested_if_bad_null, nested_if_good_dt, nested_if_bad_str,
        nested_iferror_bad_null, nested_coalesce_if_bad_null}) {
    const Expression typed_out = rw.Rewrite(expr);
    const Expression untyped_nested_out = untyped.Rewrite(expr);
    EXPECT_EQ(typed_out->Type(), TypeTag::kFunctionCallExp)
        << typed_out->ToString();
    EXPECT_EQ(untyped_nested_out->Type(), TypeTag::kFunctionCallExp)
        << untyped_nested_out->ToString();
    expect_exact_eval(expr, typed_out, sample_row);
    expect_exact_eval(expr, typed_out, false_row);
    expect_exact_eval(expr, untyped_nested_out, sample_row);
    expect_exact_eval(expr, untyped_nested_out, false_row);
  }
  const Expression nested_all_date =
      iff(col("b"), iff(col("b2"), col("dt"), lit(Value::Date("2025-02-03"))),
          lit(Value()));
  const Expression nested_all_date_out = rw.Rewrite(nested_all_date);
  EXPECT_EQ(nested_all_date_out->Type(), TypeTag::kCaseExp)
      << nested_all_date_out->ToString();
  expect_exact_eval(nested_all_date, nested_all_date_out, sample_row);

  // Wrong arity and ParameterSlot stay untouched.
  const Expression bad_arity = FunctionCallExp("if", {col("b"), one});
  EXPECT_EQ(rw.Rewrite(bad_arity).get(), bad_arity.get());
  const Expression with_param =
      iff(std::make_shared<ParameterSlot>(0, Value(true)), one, two);
  EXPECT_EQ(rw.Rewrite(with_param).get(), with_param.get());
}

TEST(ExpressionRewriteTest, ExpandBetweenPureProbeMatchesAstSemantics) {
  Column ci_col("s_ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {Column("i", ValueType::kInt64),
                            Column("d", ValueType::kDouble), ci_col});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema);
  ExpressionRewriter untyped(ExpressionRuleSet::Default());

  const auto between = [](Expression x, Expression lo, Expression hi) {
    return FunctionCallExp("__between",
                           {std::move(x), std::move(lo), std::move(hi)});
  };
  const auto lit = [](Value v) { return ConstantValueExp(std::move(v)); };
  const auto col = [](const char* name) { return ColumnValueExp(name); };
  const auto expect_same_eval = [&](const Expression& before,
                                    const Expression& after, const Row& row) {
    const StatusOr<Value> lhs = before->TryEvaluate(row, schema);
    const StatusOr<Value> rhs = after->TryEvaluate(row, schema);
    ASSERT_EQ(lhs.HasValue(), rhs.HasValue())
        << before->ToString() << " vs " << after->ToString();
    if (lhs.HasValue()) {
      EXPECT_EQ(lhs.Value(), rhs.Value())
          << before->ToString() << " vs " << after->ToString();
    }
  };

  // Normal kColumnValue expansion in both kValue and kPredicate contexts.
  const Expression normal =
      between(col("i"), lit(Value(int64_t{1})), lit(Value(int64_t{10})));
  const Expression normal_val = rw.Rewrite(normal, RewriteContext::kValue);
  ASSERT_EQ(normal_val->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(normal_val->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  ASSERT_EQ(normal_val->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(normal_val->AsBinaryExpression().Left()->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThanEquals);
  ASSERT_EQ(normal_val->AsBinaryExpression().Right()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(normal_val->AsBinaryExpression().Right()->AsBinaryExpression().Op(),
            BinaryOperation::kLessThanEquals);
  for (const Value& v :
       {Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{5}),
        Value(int64_t{10}), Value(int64_t{11}), Value()}) {
    Row row({v, Value(0.0), Value("a")});
    expect_same_eval(normal, normal_val, row);
    expect_same_eval(normal, rw.Rewrite(normal, RewriteContext::kPredicate),
                     row);
  }

  // Three-valued NULL parity: NULL probe, NULL upper bound, NULL lower bound.
  const Expression null_hi =
      between(col("i"), lit(Value(int64_t{1})), lit(Value()));
  const Expression null_hi_rw = rw.Rewrite(null_hi, RewriteContext::kValue);
  ASSERT_EQ(null_hi_rw->Type(), TypeTag::kBinaryExp);
  expect_same_eval(null_hi, null_hi_rw,
                   Row({Value(int64_t{5}), Value(0.0), Value("a")}));
  expect_same_eval(null_hi, null_hi_rw,
                   Row({Value(int64_t{0}), Value(0.0), Value("a")}));
  expect_same_eval(null_hi, null_hi_rw, Row({Value(), Value(0.0), Value("a")}));

  const Expression null_lo =
      between(col("i"), lit(Value()), lit(Value(int64_t{3})));
  const Expression null_lo_rw = rw.Rewrite(null_lo, RewriteContext::kValue);
  ASSERT_EQ(null_lo_rw->Type(), TypeTag::kBinaryExp);
  expect_same_eval(null_lo, null_lo_rw,
                   Row({Value(int64_t{5}), Value(0.0), Value("a")}));
  expect_same_eval(null_lo, null_lo_rw,
                   Row({Value(int64_t{1}), Value(0.0), Value("a")}));

  // DOUBLE / NaN parity, including NOT(__between(...)).
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Row nan_row({Value(int64_t{5}), Value(nan), Value("a")});
  const Expression dbl_between =
      between(col("d"), lit(Value(1.0)), lit(Value(3.0)));
  const Expression dbl_rw = rw.Rewrite(dbl_between, RewriteContext::kValue);
  ASSERT_EQ(dbl_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dbl_rw->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  expect_same_eval(dbl_between, dbl_rw, nan_row);
  EXPECT_EQ(dbl_rw->TryEvaluate(nan_row, schema).Value(), Value(false));

  const Expression not_dbl_between =
      UnaryExpressionExp(dbl_between, UnaryOperation::kNot);
  const Expression not_dbl_rw =
      rw.Rewrite(not_dbl_between, RewriteContext::kPredicate);
  ASSERT_EQ(not_dbl_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_dbl_rw->AsBinaryExpression().Op(), BinaryOperation::kOr);
  EXPECT_EQ(not_dbl_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kUnaryExp);
  EXPECT_EQ(not_dbl_rw->AsBinaryExpression().Right()->Type(),
            TypeTag::kUnaryExp);
  expect_same_eval(not_dbl_between, not_dbl_rw, nan_row);
  EXPECT_EQ(not_dbl_rw->TryEvaluate(nan_row, schema).Value(), Value(true));

  // lo > hi stays false.
  const Expression reversed =
      between(col("i"), lit(Value(int64_t{10})), lit(Value(int64_t{1})));
  const Expression reversed_rw = rw.Rewrite(reversed, RewriteContext::kValue);
  ASSERT_EQ(reversed_rw->Type(), TypeTag::kBinaryExp);
  expect_same_eval(reversed, reversed_rw,
                   Row({Value(int64_t{5}), Value(0.0), Value("a")}));
  EXPECT_EQ(reversed_rw
                ->TryEvaluate(Row({Value(int64_t{5}), Value(0.0), Value("a")}),
                              schema)
                .Value(),
            Value(false));

  // Short-circuit parity when upper bound can throw (1 / 0).
  const Expression div_zero = BinaryExpressionExp(
      lit(Value(int64_t{1})), BinaryOperation::kDivide, lit(Value(int64_t{0})));
  const Expression throwing_hi =
      between(col("i"), lit(Value(int64_t{1})), div_zero);
  const Expression throwing_hi_rw =
      rw.Rewrite(throwing_hi, RewriteContext::kValue);
  ASSERT_EQ(throwing_hi_rw->Type(), TypeTag::kBinaryExp);
  expect_same_eval(throwing_hi, throwing_hi_rw,
                   Row({Value(int64_t{0}), Value(0.0), Value("a")}));
  EXPECT_EQ(throwing_hi_rw
                ->TryEvaluate(Row({Value(int64_t{0}), Value(0.0), Value("a")}),
                              schema)
                .Value(),
            Value(false));
  expect_same_eval(throwing_hi, throwing_hi_rw,
                   Row({Value(int64_t{5}), Value(0.0), Value("a")}));
  EXPECT_FALSE(throwing_hi_rw
                   ->TryEvaluate(
                       Row({Value(int64_t{5}), Value(0.0), Value("a")}), schema)
                   .HasValue());

  // NOT(__between(int_col, 1, 10)) simplifies through De Morgan + R_NotCmp.
  const Expression not_int_between =
      UnaryExpressionExp(normal, UnaryOperation::kNot);
  const Expression not_int_rw =
      rw.Rewrite(not_int_between, RewriteContext::kPredicate);
  ASSERT_EQ(not_int_rw->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(not_int_rw->AsBinaryExpression().Op(), BinaryOperation::kOr);
  ASSERT_EQ(not_int_rw->AsBinaryExpression().Left()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(not_int_rw->AsBinaryExpression().Left()->AsBinaryExpression().Op(),
            BinaryOperation::kLessThan);
  ASSERT_EQ(not_int_rw->AsBinaryExpression().Right()->Type(),
            TypeTag::kBinaryExp);
  EXPECT_EQ(not_int_rw->AsBinaryExpression().Right()->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThan);
  for (const Value& v :
       {Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{5}),
        Value(int64_t{10}), Value(int64_t{11}), Value()}) {
    expect_same_eval(not_int_between, not_int_rw,
                     Row({v, Value(0.0), Value("a")}));
  }

  // Volatile, throwing, subquery, and ParameterSlot probes are NOT duplicated.
  const Expression volatile_probe =
      between(FunctionCallExp("rand", {}), lit(Value(0.0)), lit(Value(1.0)));
  const Expression error_probe =
      between(FunctionCallExp("error", {lit(Value("boom"))}),
              lit(Value(int64_t{1})), lit(Value(int64_t{2})));
  const Expression throwing_probe =
      between(div_zero, lit(Value(int64_t{1})), lit(Value(int64_t{2})));
  const Expression subq_probe =
      between(QueryExpressionExp(std::shared_ptr<SelectStatement>(), nullptr,
                                 false, false),
              lit(Value(int64_t{1})), lit(Value(int64_t{2})));
  const Expression param_probe =
      between(std::make_shared<ParameterSlot>(0, Value(int64_t{5})),
              lit(Value(int64_t{1})), lit(Value(int64_t{10})));
  for (const Expression& e :
       {volatile_probe, error_probe, throwing_probe, subq_probe, param_probe}) {
    const Expression out = rw.Rewrite(e, RewriteContext::kPredicate);
    ASSERT_EQ(out->Type(), TypeTag::kFunctionCallExp) << out->ToString();
    EXPECT_EQ(out->AsFunctionCallExpression().FuncName(), "__between");
  }

  // Collation safety: implicit und:ci vs untagged literal expands; implicit
  // und:ci vs explicit COLLATE('binary') fails closed to match __between.
  const Expression ci_untagged =
      between(col("s_ci"), lit(Value("a")), lit(Value("z")));
  const Expression ci_untagged_rw =
      rw.Rewrite(ci_untagged, RewriteContext::kValue);
  ASSERT_EQ(ci_untagged_rw->Type(), TypeTag::kBinaryExp);
  expect_same_eval(ci_untagged, ci_untagged_rw,
                   Row({Value(int64_t{1}), Value(0.0), Value("M")}));

  const Expression explicit_bin =
      FunctionCallExp("collate", {lit(Value("a")), lit(Value("binary"))});
  const Expression ci_conflict =
      between(col("s_ci"), explicit_bin, lit(Value("z")));
  const Expression ci_conflict_rw =
      rw.Rewrite(ci_conflict, RewriteContext::kValue);
  ASSERT_EQ(ci_conflict_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(ci_conflict_rw->AsFunctionCallExpression().FuncName(), "__between");
  const Expression untyped_conflict_rw =
      untyped.Rewrite(ci_conflict, RewriteContext::kValue);
  ASSERT_EQ(untyped_conflict_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(untyped_conflict_rw->AsFunctionCallExpression().FuncName(),
            "__between");

  // Empty or partial schemas missing referenced columns fail closed to the
  // HasExplicitCollation guard (R1-P1-10).
  const Schema empty_schema;
  ExpressionRewriter empty_rw(ExpressionRuleSet::Default());
  empty_rw.set_schema(&empty_schema);
  const Expression empty_conflict_rw =
      empty_rw.Rewrite(ci_conflict, RewriteContext::kValue);
  ASSERT_EQ(empty_conflict_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(empty_conflict_rw->AsFunctionCallExpression().FuncName(),
            "__between");

  const Schema partial_schema("t", {Column("i", ValueType::kInt64)});
  ExpressionRewriter partial_rw(ExpressionRuleSet::Default());
  partial_rw.set_schema(&partial_schema);
  const Expression partial_conflict_rw =
      partial_rw.Rewrite(ci_conflict, RewriteContext::kValue);
  ASSERT_EQ(partial_conflict_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(partial_conflict_rw->AsFunctionCallExpression().FuncName(),
            "__between");
  const Expression partial_lo_conflict =
      between(explicit_bin, col("s_ci"), lit(Value("z")));
  const Expression partial_lo_rw =
      partial_rw.Rewrite(partial_lo_conflict, RewriteContext::kValue);
  ASSERT_EQ(partial_lo_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(partial_lo_rw->AsFunctionCallExpression().FuncName(), "__between");
  EXPECT_EQ(partial_rw.Rewrite(normal, RewriteContext::kValue)->Type(),
            TypeTag::kBinaryExp);

  // Nested BETWEEN stops expanding once the probe exceeds the node cap so AST
  // size grows linearly instead of 2^N (R1-P1-9).
  Expression nested = col("i");
  for (int depth = 0; depth < 30; ++depth) {
    nested = between(nested, lit(Value(int64_t{0})), lit(Value(int64_t{1})));
  }
  const Expression nested_rw = rw.Rewrite(nested, RewriteContext::kValue);
  ASSERT_EQ(nested_rw->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(nested_rw->AsFunctionCallExpression().FuncName(), "__between");
  expect_same_eval(nested, nested_rw,
                   Row({Value(int64_t{1}), Value(0.0), Value("a")}));
  expect_same_eval(nested, nested_rw,
                   Row({Value(int64_t{5}), Value(0.0), Value("a")}));
}

TEST(ExpressionRewriteTest, CoalesceStaticTypeParityAndErrorPreservation) {
  Column nn_i("nn_i", ValueType::kInt64);
  nn_i.SetNotNull(true);
  Column nn_ts("nn_ts", ValueType::kTimestamp);
  nn_ts.SetNotNull(true);
  const Schema schema("t", {nn_i, nn_ts, Column("a", ValueType::kInt64),
                            Column("dt1", ValueType::kDatetime),
                            Column("dt2", ValueType::kDatetime),
                            Column("ts1", ValueType::kTimestamp),
                            Column("ts2", ValueType::kTimestamp)});
  ExpressionRewriter rw(ExpressionRuleSet::Default());
  rw.set_schema(&schema, /*trust_not_null=*/true);
  const Value ts_val1 = Value::TryTimestamp(100, 0).MoveValue();
  const Value ts_val2 = Value::TryTimestamp(200, 0).MoveValue();
  const Value ts_zero = Value::TryTimestamp(0, 0).MoveValue();
  const Value dt_val1 = Value::TryDatetime(1000, 0).MoveValue();
  const Value dt_zero = Value::TryDatetime(0, 0).MoveValue();
  const Row row({Value(int64_t{7}), ts_val1, Value(int64_t{3}), dt_val1,
                 dt_zero, ts_val2, ts_zero});
  const auto expect_same_outcome = [&](const Expression& before,
                                       const Expression& after) {
    const StatusOr<Value> lhs = before->TryEvaluate(row, schema);
    const StatusOr<Value> rhs = after->TryEvaluate(row, schema);
    ASSERT_EQ(lhs.HasValue(), rhs.HasValue())
        << before->ToString() << " vs " << after->ToString();
    if (lhs.HasValue()) {
      EXPECT_EQ(lhs.Value(), rhs.Value())
          << before->ToString() << " vs " << after->ToString();
    } else {
      EXPECT_EQ(lhs.GetStatus().GetCode(), rhs.GetStatus().GetCode());
    }
  };

  const Expression dt_diff = FunctionCallExp(
      "datetime_diff", {ColumnValueExp("dt1"), ColumnValueExp("dt2"),
                        ConstantValueExp(Value("DAY"))});
  const Expression ts_diff = FunctionCallExp(
      "timestamp_diff", {ColumnValueExp("ts1"), ColumnValueExp("ts2"),
                         ConstantValueExp(Value("DAY"))});
  EXPECT_EQ(dt_diff->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(ts_diff->ResultType(schema).GetType(), TypeTag::kBigInt);

  const Expression coal_dt_null = UnaryExpressionExp(
      FunctionCallExp("coalesce", {ColumnValueExp("a"), dt_diff}),
      UnaryOperation::kIsNull);
  const Expression coal_ts_null = UnaryExpressionExp(
      FunctionCallExp("coalesce", {ColumnValueExp("a"), ts_diff}),
      UnaryOperation::kIsNull);
  const Expression coal_nn_dt =
      FunctionCallExp("coalesce", {ColumnValueExp("nn_i"), dt_diff});
  const Expression ifnull_nn_ts =
      FunctionCallExp("ifnull", {ColumnValueExp("nn_i"), ts_diff});
  expect_same_outcome(coal_dt_null,
                      rw.Rewrite(coal_dt_null, RewriteContext::kPredicate));
  expect_same_outcome(coal_ts_null,
                      rw.Rewrite(coal_ts_null, RewriteContext::kPredicate));
  expect_same_outcome(coal_nn_dt, rw.Rewrite(coal_nn_dt));
  expect_same_outcome(ifnull_nn_ts, rw.Rewrite(ifnull_nn_ts));

  // Unsupported TIMESTAMP/DATETIME +/- INTERVAL has BinaryResultType kBigInt
  // and must never be dropped or rewritten away by COALESCE/IFNULL rules.
  const Expression ts_plus_iv =
      BinaryExpressionExp(ColumnValueExp("ts2"), BinaryOperation::kAdd,
                          IntervalExpressionExp(1, "DAY"));
  const Expression dt_plus_iv =
      BinaryExpressionExp(ColumnValueExp("dt2"), BinaryOperation::kAdd,
                          IntervalExpressionExp(1, "DAY"));
  const Expression coal_ts_iv_null = UnaryExpressionExp(
      FunctionCallExp("coalesce", {ColumnValueExp("ts1"), ts_plus_iv}),
      UnaryOperation::kIsNull);
  const Expression coal_dt_iv_null = UnaryExpressionExp(
      FunctionCallExp("coalesce", {ColumnValueExp("dt1"), dt_plus_iv}),
      UnaryOperation::kIsNull);
  const Expression coal_nn_ts_iv =
      FunctionCallExp("coalesce", {ColumnValueExp("nn_ts"), ts_plus_iv});
  const Expression ifnull_nn_ts_iv =
      FunctionCallExp("ifnull", {ColumnValueExp("nn_ts"), ts_plus_iv});
  for (const Expression& expr :
       {coal_ts_iv_null, coal_dt_iv_null, coal_nn_ts_iv, ifnull_nn_ts_iv}) {
    const Expression out = rw.Rewrite(expr, RewriteContext::kPredicate);
    ASSERT_FALSE(expr->TryEvaluate(row, schema).HasValue()) << expr->ToString();
    expect_same_outcome(expr, out);
  }
}

}  // namespace tinylamb
