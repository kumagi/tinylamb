/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

// ParameterSlot / SlotizeLiterals contracts. The slot index is a POSITION in
// the SQL text; every traversal that numbers slots must sequence its sibling
// visits explicitly. The ordering tests here fail on any compiler that
// evaluates function arguments right-to-left (GCC) if the sequencing is ever
// dropped from SlotizeLiterals.

#include "expression/parameter_slot.hpp"

#include <cstdint>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

// Slotizes `expression` against `parameters` and returns the slot index each
// bindable literal received, in the order the slots were installed.
std::vector<size_t> SlotIndexes(const Expression& expression,
                                const std::vector<Value>& parameters) {
  size_t cursor = 0;
  bool ok = true;
  Expression slotted =
      SlotizeLiterals(expression, &cursor, &ok, &parameters, nullptr);
  EXPECT_TRUE(ok);
  EXPECT_EQ(cursor, parameters.size());
  std::vector<Expression> slots;
  AppendParameterSlots(slotted, &slots);
  std::vector<size_t> result;
  result.reserve(slots.size());
  for (const Expression& slot : slots) {
    result.push_back(dynamic_cast<const ParameterSlot&>(*slot).Index());
  }
  return result;
}

// The slot that replaced the literal inside the comparison leaf `leaf`
// (a `column = literal` binary).
size_t LeafSlotIndex(const Expression& leaf) {
  EXPECT_EQ(leaf->Type(), TypeTag::kBinaryExp);
  const Expression& rhs = leaf->AsBinaryExpression().Right();
  const auto* slot = dynamic_cast<const ParameterSlot*>(rhs.get());
  EXPECT_NE(slot, nullptr);
  return slot == nullptr ? static_cast<size_t>(-1) : slot->Index();
}

}  // namespace

TEST(ParameterSlotTest, BinarySlotsNumberInSqlTextOrder) {
  // WHERE d_w_id = 7 AND d_id = 7: equal literals must still number left to
  // right. Right-to-left argument evaluation numbered d_id first and swapped
  // every later replay binding.
  Expression where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("d_w_id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("d_id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))));

  // Fill-time parameters equal the statement literals (7, 7); replay will
  // substitute different values through the same slots.
  const std::vector<Value> parameters = {Value(7), Value(7)};
  size_t cursor = 0;
  bool ok = true;
  Expression slotted =
      SlotizeLiterals(where, &cursor, &ok, &parameters, nullptr);
  ASSERT_TRUE(ok);
  ASSERT_EQ(cursor, parameters.size());
  // d_w_id (left, first literal) is slot 0; d_id (right) is slot 1.
  EXPECT_EQ(LeafSlotIndex(slotted->AsBinaryExpression().Left()), 0U);
  EXPECT_EQ(LeafSlotIndex(slotted->AsBinaryExpression().Right()), 1U);
}

TEST(ParameterSlotTest, UnequalValuesDoNotMaskTraversalOrder) {
  Expression where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))));
  const std::vector<size_t> indexes =
      SlotIndexes(where, std::vector<Value>{Value(1), Value(2)});
  ASSERT_EQ(indexes.size(), 2U);
  EXPECT_EQ(indexes[0], 0U);
  EXPECT_EQ(indexes[1], 1U);
}

TEST(ParameterSlotTest, CaseNumbersConditionBeforeResultBeforeElse) {
  // CASE WHEN c1 THEN 1 WHEN c2 THEN 2 ELSE 3: the WHEN condition numbers
  // before its result; the ELSE clause trails both branches.
  Expression case_exp = CaseExpressionExp(
      std::vector<std::pair<Expression, Expression>>{
          {BinaryExpressionExp(ColumnValueExp("c1"), BinaryOperation::kEquals,
                               ConstantValueExp(Value(0))),
           ConstantValueExp(Value(1))},
          {BinaryExpressionExp(ColumnValueExp("c2"), BinaryOperation::kEquals,
                               ConstantValueExp(Value(0))),
           ConstantValueExp(Value(2))}},
      ConstantValueExp(Value(3)));

  const std::vector<Value> parameters = {Value(0), Value(1), Value(0), Value(2),
                                         Value(3)};
  size_t cursor = 0;
  bool ok = true;
  Expression slotted =
      SlotizeLiterals(case_exp, &cursor, &ok, &parameters, nullptr);
  ASSERT_TRUE(ok);
  ASSERT_EQ(cursor, 5U);

  size_t position = 0;
  for (const auto& clause : slotted->AsCaseExpression().when_clauses_) {
    // The WHEN condition is a `column = literal` comparison; its slot sits
    // on the right-hand side. The THEN result is the slot itself.
    const auto* condition = dynamic_cast<const ParameterSlot*>(
        clause.first->AsBinaryExpression().Right().get());
    const auto* result =
        dynamic_cast<const ParameterSlot*>(clause.second.get());
    ASSERT_NE(condition, nullptr);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(condition->Index(), position);
    EXPECT_EQ(result->Index(), position + 1);
    position += 2;
  }
  const auto* else_slot = dynamic_cast<const ParameterSlot*>(
      slotted->AsCaseExpression().else_clause_.get());
  ASSERT_NE(else_slot, nullptr);
  EXPECT_EQ(else_slot->Index(), 4U);
}

TEST(ParameterSlotTest, InNumbersChildBeforeListItems) {
  // x IN (1, 2): the child literal binds before the list items.
  Expression in = InExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(9))),
      std::vector<Expression>{ConstantValueExp(Value(1)),
                              ConstantValueExp(Value(2))});
  const std::vector<Value> parameters = {Value(9), Value(1), Value(2)};
  size_t cursor = 0;
  bool ok = true;
  Expression slotted = SlotizeLiterals(in, &cursor, &ok, &parameters, nullptr);
  ASSERT_TRUE(ok);
  ASSERT_EQ(cursor, 3U);
  std::vector<Expression> numbered;
  AppendParameterSlots(slotted, &numbered);
  ASSERT_EQ(numbered.size(), 3U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot&>(*numbered[0]).Index(), 0U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot&>(*numbered[1]).Index(), 1U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot&>(*numbered[2]).Index(), 2U);
}

TEST(ParameterSlotTest, SamePrintedExpressionKeepsEqualValueSlotsDistinct) {
  Expression where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("d_w_id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("d_id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))));
  const std::vector<Value> parameters = {Value(7), Value(7)};
  size_t cursor = 0;
  bool ok = true;
  Expression slotted =
      SlotizeLiterals(where, &cursor, &ok, &parameters, nullptr);
  ASSERT_TRUE(ok);
  const Expression& left = slotted->AsBinaryExpression().Left();
  const Expression& right = slotted->AsBinaryExpression().Right();
  // Same printed value, different slots: a rewrite must never merge them.
  EXPECT_TRUE(SamePrintedExpression(left->AsBinaryExpression().Right(),
                                    left->AsBinaryExpression().Right()));
  EXPECT_FALSE(SamePrintedExpression(left->AsBinaryExpression().Right(),
                                     right->AsBinaryExpression().Right()));
}

TEST(ParameterSlotTest, NonBindableAndNullLiteralsStayUntouched) {
  // NULL and non-bindable shapes must not consume parameter positions.
  Expression where = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value())),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(4))));
  const std::vector<Value> parameters = {Value(4)};
  size_t cursor = 0;
  bool ok = true;
  Expression slotted =
      SlotizeLiterals(where, &cursor, &ok, &parameters, nullptr);
  ASSERT_TRUE(ok);
  ASSERT_EQ(cursor, 1U);
  const Expression& right = slotted->AsBinaryExpression().Right();
  EXPECT_NE(dynamic_cast<const ParameterSlot*>(
                right->AsBinaryExpression().Right().get()),
            nullptr);
  EXPECT_FALSE(IsBindableLiteral(Value()));
}

TEST(ParameterSlotTest, SlotEvaluateReadsPreparedValuesAndRebind) {
  auto values = std::make_shared<PreparedValues>(
      std::vector<Value>{Value(11), Value(22)});
  ParameterSlot insert_slot(1, ValueType::kInt64, values);
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  Row row({Value(0)});
  EXPECT_EQ(insert_slot.Evaluate(row, schema), Value(22));

  // Optimizer-resident slot: starts at its initial value, then Bind() moves it.
  ParameterSlot bound_slot(0, Value(5));
  EXPECT_EQ(bound_slot.Evaluate(row, schema), Value(5));
  bound_slot.Bind(Value(6));
  EXPECT_EQ(bound_slot.Evaluate(row, schema), Value(6));

  // Rebind preserves the index and expected type.
  Expression rebound = bound_slot.Rebind(values);
  const auto* rebound_slot = dynamic_cast<const ParameterSlot*>(rebound.get());
  ASSERT_NE(rebound_slot, nullptr);
  EXPECT_EQ(rebound_slot->Index(), 0U);
  EXPECT_EQ(rebound_slot->Evaluate(row, schema), Value(11));
}

TEST(ParameterSlotTest, SlotEvaluateReturnsNullWhenPreparedValuesOutOfRange) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  Row row({Value(0)});

  auto empty = std::make_shared<PreparedValues>(std::vector<Value>{});
  ParameterSlot unbound_slot(0, ValueType::kInt64, empty);
  EXPECT_TRUE(unbound_slot.Evaluate(row, schema).IsNull());
  EXPECT_TRUE(unbound_slot.Evaluate(&row, schema, nullptr, schema).IsNull());

  auto values = std::make_shared<PreparedValues>(std::vector<Value>{Value(11)});
  ParameterSlot out_of_range_slot(1, ValueType::kInt64, values);
  EXPECT_TRUE(out_of_range_slot.Evaluate(row, schema).IsNull());
  EXPECT_TRUE(out_of_range_slot.Evaluate(&row, schema, nullptr, schema).IsNull());
}

TEST(ParameterSlotTest, ContainsParameterSlotWalksAllContainers) {
  EXPECT_FALSE(ContainsParameterSlot(Expression{}));
  EXPECT_FALSE(ContainsParameterSlot(ConstantValueExp(Value(1))));
  EXPECT_FALSE(ContainsParameterSlot(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)))));
  EXPECT_TRUE(ContainsParameterSlot(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          std::make_shared<ParameterSlot>(0, Value(1)))));
  EXPECT_TRUE(ContainsParameterSlot(InExpressionExp(
      ColumnValueExp("x"),
      std::vector<Expression>{std::make_shared<ParameterSlot>(0, Value(1))})));
  EXPECT_TRUE(ContainsParameterSlot(UnaryExpressionExp(
      std::make_shared<ParameterSlot>(0, Value(1)), UnaryOperation::kIsNull)));
  EXPECT_FALSE(ContainsParameterSlot(ColumnValueExp("x")));
  EXPECT_FALSE(
      ContainsParameterSlot(std::make_shared<IntervalExpression>(1, "day")));
  EXPECT_FALSE(ContainsParameterSlot(std::make_shared<LambdaExpression>(
      std::vector<std::string>{"e"},
      BinaryExpressionExp(ColumnValueExp("e"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))))));

  auto lambda_slot = std::make_shared<ParameterSlot>(0, Value(1));
  Expression lambda_with_slot = std::make_shared<LambdaExpression>(
      std::vector<std::string>{"e"},
      BinaryExpressionExp(ColumnValueExp("e"), BinaryOperation::kEquals,
                          lambda_slot));
  EXPECT_TRUE(ContainsParameterSlot(lambda_with_slot));
  std::vector<Expression> collected;
  AppendParameterSlots(lambda_with_slot, &collected);
  ASSERT_EQ(collected.size(), 1U);
  EXPECT_EQ(collected.front().get(), lambda_slot.get());
}

TEST(ParameterSlotTest, SlotizeRejectsParameterValueMismatch) {
  // The expected parameters must equal the literals in traversal order; a
  // mismatch clears `ok` and the caller falls back to the legacy path.
  Expression where =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  std::vector<Value> parameters = {Value(2)};
  size_t cursor = 0;
  bool ok = true;
  SlotizeLiterals(where, &cursor, &ok, &parameters, nullptr);
  EXPECT_FALSE(ok);
}

TEST(ParameterSlotTest, SamePrintedExpressionKeepsDistinctSubqueriesDistinct) {
  // QueryExpression::ToString() prints "EXISTS(...)" for every EXISTS node.
  // Two nodes backed by different SelectStatement instances must not compare
  // equal under SamePrintedExpression, even when wrapped in unary/binary
  // containers.
  std::shared_ptr<SelectStatement> q1 = std::make_shared<SelectStatement>();
  std::shared_ptr<SelectStatement> q2 = std::make_shared<SelectStatement>();
  Expression e1 = QueryExpressionExp(q1, nullptr, true, false);
  Expression e2 = QueryExpressionExp(q2, nullptr, true, false);
  Expression e1_dup = QueryExpressionExp(q1, nullptr, true, false);
  EXPECT_EQ(e1->ToString(), e2->ToString());
  EXPECT_TRUE(SamePrintedExpression(e1, e1_dup));
  EXPECT_FALSE(SamePrintedExpression(e1, e2));
  EXPECT_FALSE(
      SamePrintedExpression(UnaryExpressionExp(e1, UnaryOperation::kNot),
                            UnaryExpressionExp(e2, UnaryOperation::kNot)));
}

TEST(ParameterSlotTest, SameQuerySubtreesRespectsConstantTagsAndContainers) {
  const Value plain_int(int64_t{5});
  const Value unsigned_int = Value(int64_t{5}).WithUnsigned();
  const Value interval = Value::Interval(IntervalValue::Parse("0-0 1 0:0:0"));
  const Value plain_str("0-0 1 0:0:0");
  const Value ci_str = Value("0-0 1 0:0:0").WithCollation(2);

  EXPECT_FALSE(SameQuerySubtrees(ConstantValueExp(plain_int),
                                 ConstantValueExp(unsigned_int)));
  EXPECT_FALSE(SameQuerySubtrees(ConstantValueExp(interval),
                                 ConstantValueExp(plain_str)));
  EXPECT_FALSE(
      SameQuerySubtrees(ConstantValueExp(plain_str), ConstantValueExp(ci_str)));

  auto build_agg = [](const Expression& trailing,
                      const Expression& where_expr) {
    auto a = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                   ColumnValueExp("x"), true);
    a->SetIgnoreNulls(true);
    a->SetSecondaryArg(ColumnValueExp("sep"));
    a->SetTrailingArgs({trailing});
    a->SetWhereFilter(where_expr);
    a->SetHaving(AggregateHavingModifier::kMax, ColumnValueExp("h"));
    a->SetInnerOrderBy({WindowOrderTerm{.expression = ColumnValueExp("o"),
                                        .ascending = false,
                                        .nulls_first = true}});
    a->SetInnerLimit(size_t{3});
    a->SetInnerGroupBy({ColumnValueExp("g")});
    return a;
  };
  const Expression agg1 =
      build_agg(ConstantValueExp(Value(1)), ConstantValueExp(Value(true)));
  const Expression agg2 =
      build_agg(ConstantValueExp(Value(1)), ConstantValueExp(Value(true)));
  const Expression agg_diff =
      build_agg(ConstantValueExp(Value(2.0)), ConstantValueExp(Value(true)));
  EXPECT_TRUE(SameQuerySubtrees(agg1, agg2));
  EXPECT_FALSE(SameQuerySubtrees(agg1, agg_diff));

  auto build_win = [](const Expression& offset) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = "SUM";
    w->args = {ColumnValueExp("x")};
    w->partition_by = {ColumnValueExp("p")};
    w->order_by = {WindowOrderTerm{.expression = ColumnValueExp("o"),
                                   .ascending = true,
                                   .nulls_first = false}};
    w->has_frame = true;
    w->frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                      .offset = offset};
    w->frame_end = {.type = WindowFrameBoundType::kCurrentRow,
                    .offset = nullptr};
    w->where_filter = ColumnValueExp("f");
    w->respect_nulls = true;
    return Expression(std::move(w));
  };
  EXPECT_TRUE(SameQuerySubtrees(build_win(ConstantValueExp(Value(1))),
                                build_win(ConstantValueExp(Value(1)))));
  EXPECT_FALSE(SameQuerySubtrees(build_win(ConstantValueExp(Value(1))),
                                 build_win(ConstantValueExp(Value(2.0)))));

  const Expression arr1 =
      ArrayExpressionExp({ConstantValueExp(Value(1))}, "INT64");
  const Expression arr2 =
      ArrayExpressionExp({ConstantValueExp(Value(2.0))}, "DOUBLE");
  EXPECT_FALSE(SameQuerySubtrees(arr1, arr2));

  std::vector<Expression> collected;
  auto slot = std::make_shared<ParameterSlot>(0, Value(1));
  Expression agg_with_slot = build_agg(slot, ConstantValueExp(Value(true)));
  EXPECT_TRUE(ContainsParameterSlot(agg_with_slot));
  CollectParameterSlots(&agg_with_slot, &collected);
  EXPECT_EQ(collected.size(), 1U);
  auto pv = std::make_shared<const PreparedValues>(
      std::vector<Value>{Value(int64_t{99})});
  const Expression rebound = slot->Rebind(pv);
  EXPECT_EQ(rebound->Evaluate(Row({}), Schema()), Value(int64_t{99}));

  const Expression agg_literal = build_agg(ConstantValueExp(Value(int64_t{7})),
                                           ConstantValueExp(Value(int64_t{1})));
  size_t slot_cursor = 0;
  bool ok = true;
  std::vector<Expression> agg_slots;
  const Expression slotized =
      SlotizeLiterals(agg_literal, &slot_cursor, &ok, nullptr, &agg_slots);
  EXPECT_TRUE(ok);
  EXPECT_EQ(slot_cursor, 2U);
  EXPECT_TRUE(ContainsParameterSlot(slotized));

  const Expression full_tree = CaseExpressionExp(
      {{InExpressionExp(ColumnValueExp("i"),
                        {ConstantValueExp(Value(int64_t{1})),
                         ConstantValueExp(Value(int64_t{2}))}),
        FunctionCallExp("concat",
                        {ColumnValueExp("s"), ConstantValueExp(Value("z"))})}},
      ArrayExpressionExp({ConstantValueExp(Value(int64_t{3})),
                          IntervalExpressionExp(1, "day")},
                         ""));
  size_t c2 = 0;
  bool ok2 = true;
  const std::vector<Value> expected2 = {Value(int64_t{1}), Value(int64_t{2}),
                                        Value("z"), Value(int64_t{3})};
  std::vector<Expression> slots2;
  const Expression s2 =
      SlotizeLiterals(full_tree, &c2, &ok2, &expected2, &slots2);
  ASSERT_TRUE(ok2);
  ASSERT_EQ(slots2.size(), 4U);
  std::vector<Expression> collected2;
  AppendParameterSlots(s2, &collected2);
  EXPECT_EQ(collected2.size(), slots2.size());

  size_t c_cast = 0;
  bool ok_cast = true;
  (void)SlotizeLiterals(
      CastExpressionExp(ConstantValueExp(Value(int64_t{1})), "INT64"), &c_cast,
      &ok_cast);
  EXPECT_FALSE(ok_cast);

  auto win_with_slot = std::make_shared<WindowFunctionCallExpression>();
  win_with_slot->function = "SUM";
  win_with_slot->args = {slots2.front()};
  win_with_slot->partition_by = {ColumnValueExp("p")};
  win_with_slot->inner_order_by = {WindowOrderTerm{
      .expression = slots2.front(), .ascending = true, .nulls_first = false}};
  win_with_slot->order_by = {WindowOrderTerm{
      .expression = slots2.front(), .ascending = true, .nulls_first = false}};
  win_with_slot->where_filter = slots2.front();
  win_with_slot->frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                                .offset = slots2.front()};
  win_with_slot->frame_end = {.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = slots2.front()};
  Expression win_expr = std::move(win_with_slot);
  std::vector<Expression> win_slots;
  CollectParameterSlots(&win_expr, &win_slots);
  EXPECT_EQ(win_slots.size(), 6U);
}

TEST(ParameterSlotTest, BytesParameterSlotReportsBytesType) {
  ParameterSlot slot(0, Value::Bytes("abc"));

  EXPECT_EQ(slot.ResultType(Schema{}).GetType(), TypeTag::kBytes);

  slot.Bind(Value::Bytes("x"));

  EXPECT_EQ(slot.ResultType(Schema{}).GetType(), TypeTag::kBytes);
}

TEST(ParameterSlotTest, NativeTemporalSlotsReportTypesAndBindability) {
  const Value ts = Value::Timestamp({.seconds = 100, .nanos = 500});
  const Value dt = Value::Datetime({.seconds = 200, .nanos = 0});
  const Value tm = Value::TimeFromNanos(3600LL * kNanosPerSecond);
  const Value iv = Value::Interval(IntervalValue{.months = 1, .days = 2});
  const Schema empty;

  ParameterSlot ts_slot(0, ts);
  ParameterSlot dt_slot(1, dt);
  ParameterSlot tm_slot(2, tm);
  ParameterSlot iv_slot(3, iv);

  EXPECT_EQ(ts_slot.ResultType(empty).GetType(), TypeTag::kTimestamp);
  EXPECT_EQ(dt_slot.ResultType(empty).GetType(), TypeTag::kDatetime);
  EXPECT_EQ(tm_slot.ResultType(empty).GetType(), TypeTag::kTime);
  EXPECT_EQ(iv_slot.ResultType(empty).GetType(), TypeTag::kInterval);
  EXPECT_TRUE(IsBindableLiteral(ts));
  EXPECT_FALSE(IsBindableLiteral(dt));
  EXPECT_FALSE(IsBindableLiteral(tm));
  EXPECT_FALSE(IsBindableLiteral(iv));
  EXPECT_FALSE(SameQuerySubtrees(ConstantValueExp(ts), ConstantValueExp(dt)));

  size_t cursor = 0;
  bool ok = true;
  const std::vector<Value> expected{ts};
  Expression slotted =
      SlotizeLiterals(ConstantValueExp(ts), &cursor, &ok, &expected);
  ASSERT_TRUE(ok);
  EXPECT_EQ(cursor, 1U);
  EXPECT_NE(dynamic_cast<const ParameterSlot*>(slotted.get()), nullptr);
  EXPECT_EQ(slotted->ResultType(empty).GetType(), TypeTag::kTimestamp);
}

TEST(ParameterSlotTest, SameQuerySubtreesDistinguishesUnsignedJsonAndFromIf) {
  const Expression signed_one = ConstantValueExp(Value(int64_t{1}));
  const Expression unsigned_one =
      ConstantValueExp(Value(int64_t{1}).WithUnsigned());
  const Expression plain_str = ConstantValueExp(Value(std::string("1")));
  const Expression json_str =
      ConstantValueExp(Value(std::string("1")).WithJson());
  const Expression case_expr(std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {ColumnValueExp("c"), ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{2})), /*from_if=*/false));
  const Expression if_expr(std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {ColumnValueExp("c"), ConstantValueExp(Value(int64_t{1}))}},
      ConstantValueExp(Value(int64_t{2})), /*from_if=*/true));

  EXPECT_FALSE(SameQuerySubtrees(signed_one, unsigned_one));
  EXPECT_FALSE(SamePrintedExpression(signed_one, unsigned_one));
  EXPECT_FALSE(SameQuerySubtrees(plain_str, json_str));
  EXPECT_FALSE(SamePrintedExpression(plain_str, json_str));
  EXPECT_TRUE(SameQuerySubtrees(
      json_str, ConstantValueExp(Value(std::string("1")).WithJson())));
  EXPECT_FALSE(SameQuerySubtrees(case_expr, if_expr));
  EXPECT_FALSE(SamePrintedExpression(case_expr, if_expr));
  EXPECT_TRUE(SameQuerySubtrees(
      if_expr,
      Expression(std::make_shared<CaseExpression>(
          std::vector<std::pair<Expression, Expression>>{
              {ColumnValueExp("c"), ConstantValueExp(Value(int64_t{1}))}},
          ConstantValueExp(Value(int64_t{2})), /*from_if=*/true))));
}

TEST(ParameterSlotTest, PreservesAndDistinguishesPartialAggMode) {
  auto make_agg = [](PartialAggMode mode) {
    auto a = std::make_shared<AggregateExpression>(
        AggregationType::kSum,
        BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                            ConstantValueExp(Value(int64_t{1}))),
        false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType("NUMERIC");
    return Expression(std::move(a));
  };
  const Expression a_none = make_agg(PartialAggMode::kNone);
  const Expression a_part = make_agg(PartialAggMode::kPartial);
  const Expression a_comb = make_agg(PartialAggMode::kCombine);
  const Expression a_fin = make_agg(PartialAggMode::kFinal);

  size_t cursor = 0;
  bool ok = true;
  const std::vector<Value> params{Value(int64_t{1})};
  const Expression slotted_comb =
      SlotizeLiterals(a_comb, &cursor, &ok, &params, nullptr);

  ASSERT_TRUE(ok);
  ASSERT_EQ(slotted_comb->Type(), TypeTag::kAggregateExp);
  EXPECT_EQ(slotted_comb->AsAggregateExpression().GetPartialMode(),
            PartialAggMode::kCombine);
  EXPECT_TRUE(SameQuerySubtrees(a_comb, make_agg(PartialAggMode::kCombine)));
  EXPECT_FALSE(SameQuerySubtrees(a_none, a_part));
  EXPECT_FALSE(SameQuerySubtrees(a_part, a_comb));
  EXPECT_FALSE(SameQuerySubtrees(a_comb, a_fin));
}

}  // namespace tinylamb
