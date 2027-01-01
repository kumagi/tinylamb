/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PARAMETER_SLOT_HPP
#define TINYLAMB_PARAMETER_SLOT_HPP

// A bindable literal standing in for one SQL parameter. Type() is
// kConstantValue and the class derives from ConstantValue, so planner code
// that calls AsConstantValue().GetValue() sees the base Value only (NULL for
// INSERT slots, where the binding is read by Evaluate()). INSERT
// artifacts keep a per-execution PreparedValues pointer (immutable cached
// tree). SELECT/UPDATE/DELETE artifacts call Bind() so one thread-local plan
// serves every literal combination.

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

inline size_t StructJsonFieldWidth(const FunctionCallExpression& call) {
  if (call.FuncName() != "__struct_json__") {
    return 0;
  }
  const auto& args = call.Args();
  if (args.size() % 3 != 0) {
    return 2;
  }
  for (size_t i = 2; i < args.size(); i += 3) {
    if (!args[i] || args[i]->Type() != TypeTag::kConstantValue) {
      return 2;
    }
    const Value& flag = args[i]->AsConstantValue().GetValue();
    if (!flag.IsNull() && flag.type != ValueType::kInt64) {
      return 2;
    }
  }
  return 3;
}

// Arguments that are operator names, field paths or interval units rather
// than bindable SQL literals. Shared by template binding and parameter-slot
// assignment so the two paths cannot drift.
// STRUCT calls bind only their value arguments. The field width includes
// an optional constant flag that distinguishes legacy deferred string values.
inline bool IsStructuralCallArg(std::string_view func, size_t index,
                                size_t struct_field_width) {
  if (func == "__quantified__") {
    return index >= 2;
  }
  if (struct_field_width != 0) {
    return index % struct_field_width != 1;
  }
  if (func == "make_interval" || func == "get_field") {
    return index == 1;
  }
  return false;
}

class PreparedValues {
 public:
  explicit PreparedValues(std::vector<Value> values)
      : values_(std::move(values)) {}
  [[nodiscard]] const Value& at(size_t index) const {
    return values_.at(index);
  }
  [[nodiscard]] size_t size() const { return values_.size(); }

 private:
  std::vector<Value> values_;
};

class ParameterSlot final : public ConstantValue {
 public:
  // INSERT fast path: Evaluate() reads this execution's PreparedValues.
  ParameterSlot(size_t slot_index, ValueType expected,
                std::shared_ptr<const PreparedValues> values)
      : ConstantValue(Value()),
        slot_index_(slot_index),
        expected_(expected),
        values_(std::move(values)),
        use_prepared_values_(true) {}

  // Optimizer-resident slot. GetValue()/Evaluate() return `initial` until
  // Bind() replaces it. The node stays shared with the plan tree.
  ParameterSlot(size_t slot_index, const Value& initial)
      : ConstantValue(initial),
        slot_index_(slot_index),
        expected_(initial.type),
        use_prepared_values_(false) {}

  [[nodiscard]] size_t Index() const { return slot_index_; }
  [[nodiscard]] ValueType ExpectedType() const { return expected_; }
  [[nodiscard]] bool UsesPreparedValues() const noexcept {
    return use_prepared_values_;
  }

  void Bind(const Value& value) {
    ResetValue(value);
    expected_ = value.type;
  }

  [[nodiscard]] Expression Rebind(
      const std::shared_ptr<const PreparedValues>& values) const {
    return std::make_shared<ParameterSlot>(slot_index_, expected_, values);
  }

  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override {
    if (use_prepared_values_ && values_) {
      return PreparedValue();
    }
    return ConstantValue::Evaluate(row, schema);
  }
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override {
    if (use_prepared_values_ && values_) {
      return PreparedValue();
    }
    return ConstantValue::Evaluate(left, left_schema, right, right_schema);
  }
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/) const override {
    return TypeFor(expected_);
  }
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/, const Schema& /*unused*/) const override {
    return TypeFor(expected_);
  }
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override {
    return {};
  }
  [[nodiscard]] std::string ToString() const override {
    if (!use_prepared_values_) {
      return ConstantValue::ToString();
    }
    return "<?" + std::to_string(slot_index_) + ">";
  }
  void Dump(std::ostream& o) const override { o << ToString(); }

 private:
  // An unbound INSERT slot can reach evaluation before Rebind() supplies its
  // per-execution values. Return SQL NULL instead of letting vector::at throw
  // across the Value-returning status boundary.
  [[nodiscard]] Value PreparedValue() const {
    if (slot_index_ >= values_->size()) {
      return Value();
    }
    return values_->at(slot_index_);
  }

  static tinylamb::Type TypeFor(ValueType value_type) {
    switch (value_type) {
      case ValueType::kInt64:
        return {TypeTag::kBigInt};
      case ValueType::kDouble:
        return {TypeTag::kDouble};
      case ValueType::kNumeric:
        return {TypeTag::kNumeric};
      case ValueType::kVarChar:
        return {TypeTag::kVarChar};
      case ValueType::kBytes:
        return {TypeTag::kBytes};
      case ValueType::kDate:
        return {TypeTag::kDate};
      case ValueType::kTimestamp:
        return {TypeTag::kTimestamp};
      case ValueType::kDatetime:
        return {TypeTag::kDatetime};
      case ValueType::kTime:
        return {TypeTag::kTime};
      case ValueType::kInterval:
        return {TypeTag::kInterval};
      case ValueType::kArray:
        return {TypeTag::kArray};
      case ValueType::kNull:
        // An untyped NULL can still be promoted to any SQL type. Reporting
        // kInvalid here poisoned ResultType inference and got otherwise valid
        // plans rejected; INT64 is the engine's default carrier for NULL.
        return {TypeTag::kBigInt};
      default:
        return {TypeTag::kInvalid};
    }
  }

  size_t slot_index_;
  ValueType expected_;
  std::shared_ptr<const PreparedValues> values_;
  bool use_prepared_values_;
};

inline bool SamePrintedExpression(const Expression& left,
                                  const Expression& right);

namespace parameter_slot_detail {

template <typename Fn>
inline bool AnyDirectChild(const Expression& expr, Fn&& fn, bool on_unknown) {
  auto any_vec = [&](const std::vector<Expression>& v) {
    return std::ranges::any_of(v, fn);
  };
  auto any_order = [&](const std::vector<WindowOrderTerm>& v) {
    return std::ranges::any_of(
        v, [&](const WindowOrderTerm& t) { return fn(t.expression); });
  };
  switch (expr->Type()) {
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      return fn(b.Left()) || fn(b.Right());
    }
    case TypeTag::kUnaryExp:
      return fn(expr->AsUnaryExpression().Child());
    case TypeTag::kCastExp:
      return fn(expr->AsCastExpression().Child());
    case TypeTag::kQueryExp:
      return fn(expr->AsQueryExpression().Test());
    case TypeTag::kLambdaExp:
      return fn(expr->AsLambdaExpression().Body());
    case TypeTag::kFunctionCallExp:
      return any_vec(expr->AsFunctionCallExpression().Args());
    case TypeTag::kArrayExp:
      return any_vec(expr->AsArrayExpression().Elements());
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      return fn(in.child_) || any_vec(in.list_);
    }
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      return std::ranges::any_of(
                 c.when_clauses_,
                 [&](const auto& w) { return fn(w.first) || fn(w.second); }) ||
             fn(c.else_clause_);
    }
    case TypeTag::kAggregateExp: {
      const auto& a = expr->AsAggregateExpression();
      return fn(a.Child()) || fn(a.SecondaryArg()) ||
             any_vec(a.TrailingArgs()) || fn(a.WhereFilter()) ||
             fn(a.RowWeight()) || fn(a.HavingCondition()) ||
             any_order(a.InnerOrderBy()) || any_vec(a.InnerGroupBy());
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& w = expr->AsWindowFunctionCallExpression();
      return any_vec(w.args) || fn(w.where_filter) ||
             any_order(w.inner_order_by) || any_vec(w.partition_by) ||
             any_order(w.order_by) || fn(w.frame_start.offset) ||
             fn(w.frame_end.offset);
    }
    case TypeTag::kConstantValue:
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return false;
    default:
      return on_unknown;
  }
}

template <typename Mapper>
inline bool MapExprVec(const std::vector<Expression>& in, Mapper&& map,
                       const bool* ok, std::vector<Expression>* out,
                       bool skip_null = false) {
  out->reserve(in.size());
  for (const Expression& item : in) {
    if (skip_null && !item) {
      out->emplace_back();
      continue;
    }
    out->push_back(map(item));
    if (ok != nullptr && !*ok) {
      return false;
    }
  }
  return true;
}

}  // namespace parameter_slot_detail

// QueryExpression::ToString() elides the inner SelectStatement, so verify
// kQueryExp identity/flags and ParameterSlot indices across matching trees.
inline bool SameQuerySubtrees(  // NOLINT(misc-no-recursion)
    const Expression& left, const Expression& right) {
  if (left == right) {
    return true;
  }
  if (!left || !right || left->Type() != right->Type()) {
    return false;
  }
  auto same_vec = [](const std::vector<Expression>& a,
                     const std::vector<Expression>& b) {
    return std::ranges::equal(a, b, SameQuerySubtrees);
  };
  auto same_order = [](const std::vector<WindowOrderTerm>& a,
                       const std::vector<WindowOrderTerm>& b) {
    return std::ranges::equal(
        a, b, [](const WindowOrderTerm& x, const WindowOrderTerm& y) {
          return x.ascending == y.ascending && x.nulls_first == y.nulls_first &&
                 SameQuerySubtrees(x.expression, y.expression);
        });
  };
  switch (left->Type()) {
    case TypeTag::kQueryExp: {
      const auto& lq = left->AsQueryExpression();
      const auto& rq = right->AsQueryExpression();
      return lq.Query() == rq.Query() && lq.Exists() == rq.Exists() &&
             lq.Negated() == rq.Negated() &&
             lq.ArrayResult() == rq.ArrayResult() &&
             lq.ArrayElementSqlType() == rq.ArrayElementSqlType() &&
             lq.Op() == rq.Op() && lq.Mode() == rq.Mode() &&
             static_cast<bool>(lq.Test()) == static_cast<bool>(rq.Test()) &&
             (!lq.Test() || SamePrintedExpression(lq.Test(), rq.Test()));
    }
    case TypeTag::kBinaryExp: {
      const auto& lb = left->AsBinaryExpression();
      const auto& rb = right->AsBinaryExpression();
      return lb.Op() == rb.Op() && SameQuerySubtrees(lb.Left(), rb.Left()) &&
             SameQuerySubtrees(lb.Right(), rb.Right());
    }
    case TypeTag::kUnaryExp: {
      const auto& lu = left->AsUnaryExpression();
      const auto& ru = right->AsUnaryExpression();
      return lu.Op() == ru.Op() && SameQuerySubtrees(lu.Child(), ru.Child());
    }
    case TypeTag::kCastExp:
      return SameQuerySubtrees(left->AsCastExpression().Child(),
                               right->AsCastExpression().Child());
    case TypeTag::kCaseExp: {
      const auto& lc = left->AsCaseExpression();
      const auto& rc = right->AsCaseExpression();
      return lc.IsFromIf() == rc.IsFromIf() &&
             std::ranges::equal(lc.when_clauses_, rc.when_clauses_,
                                [](const auto& a, const auto& b) {
                                  return SameQuerySubtrees(a.first, b.first) &&
                                         SameQuerySubtrees(a.second, b.second);
                                }) &&
             SameQuerySubtrees(lc.else_clause_, rc.else_clause_);
    }
    case TypeTag::kInExp: {
      const auto& li = left->AsInExpression();
      const auto& ri = right->AsInExpression();
      return SameQuerySubtrees(li.child_, ri.child_) &&
             same_vec(li.list_, ri.list_);
    }
    case TypeTag::kFunctionCallExp: {
      const auto& lf = left->AsFunctionCallExpression();
      const auto& rf = right->AsFunctionCallExpression();
      return lf.FuncName() == rf.FuncName() && same_vec(lf.Args(), rf.Args());
    }
    case TypeTag::kArrayExp:
      return same_vec(left->AsArrayExpression().Elements(),
                      right->AsArrayExpression().Elements());
    case TypeTag::kAggregateExp: {
      const auto& la = left->AsAggregateExpression();
      const auto& ra = right->AsAggregateExpression();
      return la.GetType() == ra.GetType() && la.Distinct() == ra.Distinct() &&
             la.GetNullHandling() == ra.GetNullHandling() &&
             la.Having() == ra.Having() && la.InnerLimit() == ra.InnerLimit() &&
             la.ArrayElementSqlType() == ra.ArrayElementSqlType() &&
             la.GetPartialMode() == ra.GetPartialMode() &&
             SameQuerySubtrees(la.Child(), ra.Child()) &&
             SameQuerySubtrees(la.SecondaryArg(), ra.SecondaryArg()) &&
             SameQuerySubtrees(la.WhereFilter(), ra.WhereFilter()) &&
             SameQuerySubtrees(la.HavingCondition(), ra.HavingCondition()) &&
             same_vec(la.TrailingArgs(), ra.TrailingArgs()) &&
             same_order(la.InnerOrderBy(), ra.InnerOrderBy()) &&
             same_vec(la.InnerGroupBy(), ra.InnerGroupBy());
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& lw = left->AsWindowFunctionCallExpression();
      const auto& rw = right->AsWindowFunctionCallExpression();
      return lw.function == rw.function && lw.distinct == rw.distinct &&
             lw.inner_limit == rw.inner_limit &&
             lw.frame_unit == rw.frame_unit && lw.has_frame == rw.has_frame &&
             lw.exclusion == rw.exclusion &&
             lw.respect_nulls == rw.respect_nulls &&
             lw.ignore_nulls == rw.ignore_nulls &&
             lw.frame_start.type == rw.frame_start.type &&
             lw.frame_end.type == rw.frame_end.type &&
             SameQuerySubtrees(lw.where_filter, rw.where_filter) &&
             SameQuerySubtrees(lw.frame_start.offset, rw.frame_start.offset) &&
             SameQuerySubtrees(lw.frame_end.offset, rw.frame_end.offset) &&
             same_vec(lw.args, rw.args) &&
             same_order(lw.inner_order_by, rw.inner_order_by) &&
             same_vec(lw.partition_by, rw.partition_by) &&
             same_order(lw.order_by, rw.order_by);
    }
    case TypeTag::kLambdaExp: {
      const auto& ll = left->AsLambdaExpression();
      const auto& rl = right->AsLambdaExpression();
      return ll.Parameters() == rl.Parameters() &&
             SameQuerySubtrees(ll.Body(), rl.Body());
    }
    case TypeTag::kConstantValue: {
      const auto* ls = dynamic_cast<const ParameterSlot*>(left.get());
      const auto* rs = dynamic_cast<const ParameterSlot*>(right.get());
      if (ls != nullptr || rs != nullptr) {
        return ls != nullptr && rs != nullptr && ls->Index() == rs->Index();
      }
      const auto& lc = left->AsConstantValue();
      const auto& rc = right->AsConstantValue();
      const Value& lv = lc.GetValue();
      const Value& rv = rc.GetValue();
      return lv.type == rv.type && lv.IsUnsigned() == rv.IsUnsigned() &&
             lv.IsJson() == rv.IsJson() && lv.Collation() == rv.Collation() &&
             lc.FromColumn() == rc.FromColumn();
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return true;
    default:
      return false;
  }
}

// Pointer identity, or the same shape; distinct ParameterSlots never match.
inline bool SamePrintedExpression(const Expression& left,
                                  const Expression& right) {
  if (left == right) {
    return true;
  }
  return left && right && left->Type() == right->Type() &&
         left->ToString() == right->ToString() &&
         SameQuerySubtrees(left, right);
}

inline bool ContainsParameterSlot(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    return dynamic_cast<const ParameterSlot*>(expression.get()) != nullptr;
  }
  // Fail closed on unknown node kinds so callers treat them as uncacheable.
  return parameter_slot_detail::AnyDirectChild(
      expression, ContainsParameterSlot, /*on_unknown=*/true);
}

inline bool IsBindableLiteral(const Value& value) {
  return !value.IsNull() &&
         (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
          value.type == ValueType::kVarChar || value.type == ValueType::kDate ||
          value.type == ValueType::kTimestamp);
}

// Rebuilds kAggregateExp mapping every expression-bearing attribute in SQL text
// order (child, secondary, trailing, WHERE, HAVING, inner ORDER BY, inner GROUP
// BY) while preserving plain attributes. Returns `expression` if `*ok` clears.
template <typename Mapper>
inline Expression RebuildAggregateAttributes(const Expression& expression,
                                             Mapper&& map,
                                             bool* ok) {  // NOLINT
  const auto aborted = [ok] { return ok != nullptr && !*ok; };
  const auto& agg = expression->AsAggregateExpression();
  auto bound = std::make_shared<AggregateExpression>(
      agg.GetType(), map(agg.Child()), agg.Distinct());
  if (aborted()) {
    return expression;
  }
  bound->SetNullHandling(agg.GetNullHandling());
  if (agg.SecondaryArg()) {
    bound->SetSecondaryArg(map(agg.SecondaryArg()));
    if (aborted()) {
      return expression;
    }
  }
  if (!agg.TrailingArgs().empty()) {
    std::vector<Expression> trailing;
    if (!parameter_slot_detail::MapExprVec(agg.TrailingArgs(), map, ok,
                                           &trailing, /*skip_null=*/true)) {
      return expression;
    }
    bound->SetTrailingArgs(std::move(trailing));
  }
  if (agg.HasWhereFilter()) {
    bound->SetWhereFilter(map(agg.WhereFilter()));
    if (aborted()) {
      return expression;
    }
  }
  if (agg.HasRowWeight()) {
    bound->SetRowWeight(map(agg.RowWeight()));
    if (aborted()) {
      return expression;
    }
  }
  if (agg.Having() != AggregateHavingModifier::kNone) {
    bound->SetHaving(agg.Having(), map(agg.HavingCondition()));
    if (aborted()) {
      return expression;
    }
  }
  if (!agg.InnerOrderBy().empty()) {
    std::vector<WindowOrderTerm> order;
    order.reserve(agg.InnerOrderBy().size());
    for (WindowOrderTerm term : agg.InnerOrderBy()) {
      term.expression = map(term.expression);
      if (aborted()) {
        return expression;
      }
      order.push_back(std::move(term));
    }
    bound->SetInnerOrderBy(std::move(order));
  }
  if (agg.InnerLimit().has_value()) {
    bound->SetInnerLimit(agg.InnerLimit());
  }
  if (agg.HasInnerGroupBy()) {
    std::vector<Expression> group_by;
    if (!parameter_slot_detail::MapExprVec(agg.InnerGroupBy(), map, ok,
                                           &group_by)) {
      return expression;
    }
    bound->SetInnerGroupBy(std::move(group_by));
  }
  bound->SetArrayElementSqlType(agg.ArrayElementSqlType());
  bound->SetPartialMode(agg.GetPartialMode());
  return Expression{std::move(bound)};
}

inline Expression SlotizeLiterals(  // NOLINT(misc-no-recursion)
    const Expression& expression, size_t* slot_cursor, bool* ok,
    const std::vector<Value>* expected = nullptr,
    std::vector<Expression>* slots = nullptr) {
  if (!expression) {
    return expression;
  }
  const auto aborted = [ok] { return ok != nullptr && !*ok; };
  const auto fail = [&]() -> Expression {
    if (ok != nullptr) {
      *ok = false;
    }
    return expression;
  };
  const auto recurse = [&](const Expression& inner) {
    return SlotizeLiterals(inner, slot_cursor, ok, expected, slots);
  };
  switch (expression->Type()) {
    case TypeTag::kConstantValue: {
      const auto* existing =
          dynamic_cast<const ParameterSlot*>(expression.get());
      const Value current = existing != nullptr
                                ? existing->GetValue()
                                : expression->AsConstantValue().GetValue();
      if (existing == nullptr && !IsBindableLiteral(current)) {
        return expression;
      }
      if (expected != nullptr && (*slot_cursor >= expected->size() ||
                                  (*expected)[*slot_cursor] != current)) {
        return fail();
      }
      if (existing == nullptr && expected == nullptr) {
        return std::make_shared<ParameterSlot>(
            (*slot_cursor)++, current.type,
            std::make_shared<PreparedValues>(std::vector<Value>{}));
      }
      Expression out = existing != nullptr ? expression
                                           : std::make_shared<ParameterSlot>(
                                                 *slot_cursor, current);
      if (slots != nullptr) {
        slots->push_back(out);
      }
      ++(*slot_cursor);
      return out;
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return expression;
    case TypeTag::kBinaryExp: {
      // Sequence recursive calls explicitly so slot numbering stays left-first.
      const auto& b = expression->AsBinaryExpression();
      Expression left = recurse(b.Left());
      if (aborted()) {
        return expression;
      }
      Expression right = recurse(b.Right());
      return aborted() ? expression
                       : BinaryExpressionExp(std::move(left), b.Op(),
                                             std::move(right));
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expression->AsUnaryExpression();
      return UnaryExpressionExp(recurse(u.Child()), u.Op());
    }
    case TypeTag::kAggregateExp:
      return RebuildAggregateAttributes(expression, recurse, ok);
    case TypeTag::kCaseExp: {
      const auto& c = expression->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      clauses.reserve(c.when_clauses_.size());
      for (const auto& clause : c.when_clauses_) {
        Expression cond = recurse(clause.first);
        if (aborted()) {
          return expression;
        }
        Expression res = recurse(clause.second);
        if (aborted()) {
          return expression;
        }
        clauses.emplace_back(std::move(cond), std::move(res));
      }
      Expression else_clause = recurse(c.else_clause_);
      return aborted() ? expression
                       : CaseExpressionExp(std::move(clauses),
                                           std::move(else_clause));
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      Expression child = recurse(in.child_);
      std::vector<Expression> list;
      if (aborted() ||
          !parameter_slot_detail::MapExprVec(in.list_, recurse, ok, &list)) {
        return expression;
      }
      return InExpressionExp(std::move(child), std::move(list));
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      const size_t struct_width = StructJsonFieldWidth(call);
      std::vector<Expression> args;
      args.reserve(call.Args().size());
      for (size_t i = 0; i < call.Args().size(); ++i) {
        args.push_back(IsStructuralCallArg(call.FuncName(), i, struct_width)
                           ? call.Args()[i]
                           : recurse(call.Args()[i]));
        if (aborted()) {
          return expression;
        }
      }
      return FunctionCallExp(call.FuncName(), std::move(args));
    }
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      std::vector<Expression> elements;
      if (!parameter_slot_detail::MapExprVec(array.Elements(), recurse, ok,
                                             &elements)) {
        return expression;
      }
      return ArrayExpressionExp(std::move(elements), array.ElementSqlType());
    }
    default:
      return fail();
  }
}

inline void AppendParameterSlots(  // NOLINT(misc-no-recursion)
    const Expression& expression, std::vector<Expression>* slots) {
  if (!expression || slots == nullptr) {
    return;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    if (dynamic_cast<const ParameterSlot*>(expression.get()) != nullptr) {
      slots->push_back(expression);
    }
    return;
  }
  parameter_slot_detail::AnyDirectChild(
      expression,
      [slots](const Expression& ch) {
        AppendParameterSlots(ch, slots);
        return false;
      },
      /*on_unknown=*/false);
}

inline bool CollectParameterSlots(Expression* expression,
                                  std::vector<Expression>* slots) {
  if (expression != nullptr && *expression) {
    AppendParameterSlots(*expression, slots);
  }
  return true;
}

}  // namespace tinylamb

#endif  // TINYLAMB_PARAMETER_SLOT_HPP
