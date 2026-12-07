/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#ifndef TINYLAMB_PARAMETER_SLOT_HPP
#define TINYLAMB_PARAMETER_SLOT_HPP

// A bindable literal standing in for one SQL parameter. Type() is
// kConstantValue and the class derives from ConstantValue, so planner code
// that calls AsConstantValue().GetValue() sees the base Value only (NULL for
// INSERT slots, where the binding is read by Evaluate()). INSERT
// artifacts keep a per-execution PreparedValues pointer (immutable cached
// tree). SELECT/UPDATE/DELETE artifacts call Bind() so one thread-local plan
// serves every literal combination.

#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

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
#include "type/value_type.hpp"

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
      return values_->at(slot_index_);
    }
    return ConstantValue::Evaluate(row, schema);
  }
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override {
    if (use_prepared_values_ && values_) {
      return values_->at(slot_index_);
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

// QueryExpression::ToString() elides the inner SelectStatement ("EXISTS(...)",
// "SCALAR_SUBQUERY(...)", ...), so two distinct subqueries produce identical
// printed text.  Verify that every kQueryExp node in two structurally matching
// trees points to the same SelectStatement and carries the same flags.
inline bool SameQuerySubtrees(  // NOLINT(misc-no-recursion)
    const Expression& left, const Expression& right) {
  if (left == right) {
    return true;
  }
  if (!left || !right || left->Type() != right->Type()) {
    return false;
  }
  switch (left->Type()) {
    case TypeTag::kQueryExp: {
      const auto& lq = left->AsQueryExpression();
      const auto& rq = right->AsQueryExpression();
      if (lq.Query() != rq.Query() || lq.Exists() != rq.Exists() ||
          lq.Negated() != rq.Negated() ||
          lq.ArrayResult() != rq.ArrayResult() ||
          lq.ArrayElementSqlType() != rq.ArrayElementSqlType() ||
          lq.Op() != rq.Op() || lq.Mode() != rq.Mode() ||
          static_cast<bool>(lq.Test()) != static_cast<bool>(rq.Test())) {
        return false;
      }
      return !lq.Test() || SamePrintedExpression(lq.Test(), rq.Test());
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
      if (lc.when_clauses_.size() != rc.when_clauses_.size() ||
          static_cast<bool>(lc.else_clause_) !=
              static_cast<bool>(rc.else_clause_)) {
        return false;
      }
      for (size_t i = 0; i < lc.when_clauses_.size(); ++i) {
        if (!SameQuerySubtrees(lc.when_clauses_[i].first,
                               rc.when_clauses_[i].first) ||
            !SameQuerySubtrees(lc.when_clauses_[i].second,
                               rc.when_clauses_[i].second)) {
          return false;
        }
      }
      return !lc.else_clause_ ||
             SameQuerySubtrees(lc.else_clause_, rc.else_clause_);
    }
    case TypeTag::kInExp: {
      const auto& li = left->AsInExpression();
      const auto& ri = right->AsInExpression();
      if (li.list_.size() != ri.list_.size() ||
          !SameQuerySubtrees(li.child_, ri.child_)) {
        return false;
      }
      for (size_t i = 0; i < li.list_.size(); ++i) {
        if (!SameQuerySubtrees(li.list_[i], ri.list_[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kFunctionCallExp: {
      const auto& lf = left->AsFunctionCallExpression();
      const auto& rf = right->AsFunctionCallExpression();
      // T4802: the call's identity is its name as much as its arity --
      // f(x) and g(x) are different subtrees. (The only current caller
      // pre-checks ToString(), so this was latent.)
      if (lf.FuncName() != rf.FuncName() ||
          lf.Args().size() != rf.Args().size()) {
        return false;
      }
      for (size_t i = 0; i < lf.Args().size(); ++i) {
        if (!SameQuerySubtrees(lf.Args()[i], rf.Args()[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kArrayExp: {
      const auto& la = left->AsArrayExpression();
      const auto& ra = right->AsArrayExpression();
      if (la.Elements().size() != ra.Elements().size()) {
        return false;
      }
      for (size_t i = 0; i < la.Elements().size(); ++i) {
        if (!SameQuerySubtrees(la.Elements()[i], ra.Elements()[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kAggregateExp: {
      const auto& la = left->AsAggregateExpression();
      const auto& ra = right->AsAggregateExpression();
      if (la.GetType() != ra.GetType() || la.Distinct() != ra.Distinct() ||
          la.GetNullHandling() != ra.GetNullHandling() ||
          la.Having() != ra.Having() || la.InnerLimit() != ra.InnerLimit() ||
          la.ArrayElementSqlType() != ra.ArrayElementSqlType() ||
          la.TrailingArgs().size() != ra.TrailingArgs().size() ||
          la.InnerOrderBy().size() != ra.InnerOrderBy().size() ||
          la.InnerGroupBy().size() != ra.InnerGroupBy().size() ||
          !SameQuerySubtrees(la.Child(), ra.Child()) ||
          !SameQuerySubtrees(la.SecondaryArg(), ra.SecondaryArg()) ||
          !SameQuerySubtrees(la.WhereFilter(), ra.WhereFilter()) ||
          !SameQuerySubtrees(la.HavingCondition(), ra.HavingCondition())) {
        return false;
      }
      for (size_t i = 0; i < la.TrailingArgs().size(); ++i) {
        if (!SameQuerySubtrees(la.TrailingArgs()[i], ra.TrailingArgs()[i])) {
          return false;
        }
      }
      for (size_t i = 0; i < la.InnerOrderBy().size(); ++i) {
        if (la.InnerOrderBy()[i].ascending != ra.InnerOrderBy()[i].ascending ||
            la.InnerOrderBy()[i].nulls_first !=
                ra.InnerOrderBy()[i].nulls_first ||
            !SameQuerySubtrees(la.InnerOrderBy()[i].expression,
                               ra.InnerOrderBy()[i].expression)) {
          return false;
        }
      }
      for (size_t i = 0; i < la.InnerGroupBy().size(); ++i) {
        if (!SameQuerySubtrees(la.InnerGroupBy()[i], ra.InnerGroupBy()[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& lw = left->AsWindowFunctionCallExpression();
      const auto& rw = right->AsWindowFunctionCallExpression();
      if (lw.function != rw.function || lw.distinct != rw.distinct ||
          lw.inner_limit != rw.inner_limit || lw.frame_unit != rw.frame_unit ||
          lw.has_frame != rw.has_frame || lw.exclusion != rw.exclusion ||
          lw.respect_nulls != rw.respect_nulls ||
          lw.ignore_nulls != rw.ignore_nulls ||
          lw.frame_start.type != rw.frame_start.type ||
          lw.frame_end.type != rw.frame_end.type ||
          lw.args.size() != rw.args.size() ||
          lw.inner_order_by.size() != rw.inner_order_by.size() ||
          lw.partition_by.size() != rw.partition_by.size() ||
          lw.order_by.size() != rw.order_by.size() ||
          !SameQuerySubtrees(lw.where_filter, rw.where_filter) ||
          !SameQuerySubtrees(lw.frame_start.offset, rw.frame_start.offset) ||
          !SameQuerySubtrees(lw.frame_end.offset, rw.frame_end.offset)) {
        return false;
      }
      for (size_t i = 0; i < lw.args.size(); ++i) {
        if (!SameQuerySubtrees(lw.args[i], rw.args[i])) {
          return false;
        }
      }
      for (size_t i = 0; i < lw.inner_order_by.size(); ++i) {
        if (lw.inner_order_by[i].ascending != rw.inner_order_by[i].ascending ||
            lw.inner_order_by[i].nulls_first !=
                rw.inner_order_by[i].nulls_first ||
            !SameQuerySubtrees(lw.inner_order_by[i].expression,
                               rw.inner_order_by[i].expression)) {
          return false;
        }
      }
      for (size_t i = 0; i < lw.partition_by.size(); ++i) {
        if (!SameQuerySubtrees(lw.partition_by[i], rw.partition_by[i])) {
          return false;
        }
      }
      for (size_t i = 0; i < lw.order_by.size(); ++i) {
        if (lw.order_by[i].ascending != rw.order_by[i].ascending ||
            lw.order_by[i].nulls_first != rw.order_by[i].nulls_first ||
            !SameQuerySubtrees(lw.order_by[i].expression,
                               rw.order_by[i].expression)) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kLambdaExp: {
      const auto& ll = left->AsLambdaExpression();
      const auto& rl = right->AsLambdaExpression();
      return ll.Parameters() == rl.Parameters() &&
             SameQuerySubtrees(ll.Body(), rl.Body());
    }
    case TypeTag::kConstantValue: {
      const auto* left_slot = dynamic_cast<const ParameterSlot*>(left.get());
      const auto* right_slot = dynamic_cast<const ParameterSlot*>(right.get());
      if (left_slot != nullptr || right_slot != nullptr) {
        return left_slot != nullptr && right_slot != nullptr &&
               left_slot->Index() == right_slot->Index();
      }
      const auto& lc = left->AsConstantValue();
      const auto& rc = right->AsConstantValue();
      const Value& lv = lc.GetValue();
      const Value& rv = rc.GetValue();
      return lc.GetTextDomain() == rc.GetTextDomain() && lv.type == rv.type &&
             lv.IsUnsigned() == rv.IsUnsigned() &&
             lv.IsInterval() == rv.IsInterval() &&
             lv.Collation() == rv.Collation();
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return true;
    default:
      // Fail closed for unknown/future expression node types so structurally
      // different unsupported subtrees are never treated as identical.
      return false;
  }
}

// Pointer identity, or the same shape. Two ParameterSlots that currently hold
// the same value are still different parameters: `d_w_id = 1 AND d_id = 1`
// must not compare equal and let a rewrite move one slot onto the other column.
inline bool SamePrintedExpression(const Expression& left,
                                  const Expression& right) {
  if (left == right) {
    return true;
  }
  if (!left || !right || left->Type() != right->Type()) {
    return false;
  }
  return left->ToString() == right->ToString() &&
         SameQuerySubtrees(left, right);
}

inline bool ContainsParameterSlot(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue:
      return dynamic_cast<const ParameterSlot*>(expression.get()) != nullptr;
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      return ContainsParameterSlot(binary.Left()) ||
             ContainsParameterSlot(binary.Right());
    }
    case TypeTag::kUnaryExp:
      return ContainsParameterSlot(expression->AsUnaryExpression().Child());
    case TypeTag::kAggregateExp: {
      // Same attribute set SlotizeLiterals rebuilds: a slot can live in the
      // WHERE filter, HAVING condition, secondary/trailing arguments, inner
      // ORDER BY or inner GROUP BY, not just the child.
      const auto& aggregate = expression->AsAggregateExpression();
      if (ContainsParameterSlot(aggregate.Child()) ||
          ContainsParameterSlot(aggregate.SecondaryArg()) ||
          ContainsParameterSlot(aggregate.WhereFilter()) ||
          ContainsParameterSlot(aggregate.HavingCondition())) {
        return true;
      }
      for (const Expression& extra : aggregate.TrailingArgs()) {
        if (ContainsParameterSlot(extra)) {
          return true;
        }
      }
      return std::ranges::any_of(
                 aggregate.InnerOrderBy(),
                 [](const WindowOrderTerm& term) {
                   return ContainsParameterSlot(term.expression);
                 }) ||
             std::ranges::any_of(aggregate.InnerGroupBy(),
                                 [](const Expression& key) {
                                   return ContainsParameterSlot(key);
                                 });
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      return std::ranges::any_of(searched.when_clauses_,
                                 [](const auto& clause) {
                                   return ContainsParameterSlot(clause.first) ||
                                          ContainsParameterSlot(clause.second);
                                 }) ||
             ContainsParameterSlot(searched.else_clause_);
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      if (ContainsParameterSlot(in.child_)) {
        return true;
      }
      return std::ranges::any_of(in.list_, [](const Expression& item) {
        return ContainsParameterSlot(item);
      });
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      return std::ranges::any_of(call.Args(), [](const Expression& arg) {
        return ContainsParameterSlot(arg);
      });
    }
    case TypeTag::kArrayExp:
      for (const Expression& element :
           expression->AsArrayExpression().Elements()) {
        if (ContainsParameterSlot(element)) {
          return true;
        }
      }
      return false;
    case TypeTag::kCastExp:
      // SlotizeLiterals still refuses to parameterize inside casts, but a
      // hand-built or future-produced tree may carry one; SameQuerySubtrees
      // already descends here, so the readers must agree.
      return ContainsParameterSlot(expression->AsCastExpression().Child());
    case TypeTag::kQueryExp:
      return ContainsParameterSlot(expression->AsQueryExpression().Test());
    case TypeTag::kWindowFunctionExp: {
      const auto& window = expression->AsWindowFunctionCallExpression();
      if (ContainsParameterSlot(window.where_filter) ||
          ContainsParameterSlot(window.frame_start.offset) ||
          ContainsParameterSlot(window.frame_end.offset)) {
        return true;
      }
      return std::ranges::any_of(window.args,
                                 [](const Expression& arg) {
                                   return ContainsParameterSlot(arg);
                                 }) ||
             std::ranges::any_of(window.partition_by,
                                 [](const Expression& key) {
                                   return ContainsParameterSlot(key);
                                 }) ||
             std::ranges::any_of(
                 window.inner_order_by,
                 [](const WindowOrderTerm& term) {
                   return ContainsParameterSlot(term.expression);
                 }) ||
             std::ranges::any_of(
                 window.order_by, [](const WindowOrderTerm& term) {
                   return ContainsParameterSlot(term.expression);
                 });
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return false;
    case TypeTag::kLambdaExp:
      return ContainsParameterSlot(expression->AsLambdaExpression().Body());
    default:
      // Fail closed for any unknown/future expression node type so callers do
      // not treat an unhandled subtree as parameter-free or plan-cacheable.
      return true;
  }
}

inline bool IsBindableLiteral(const Value& value) {
  return !value.IsNull() &&
         (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
          value.type == ValueType::kVarChar || value.type == ValueType::kDate);
}

// `expected` non-null: the constant must equal the next parameter or `ok` is
// cleared, and the slot is recorded. A null `expected` builds the INSERT form.
// Rebuilds the kAggregateExp `expression`, mapping `map` over every
// expression-bearing attribute in the same SQL text order BindExpression
// uses (child -> secondary -> trailing -> WHERE -> HAVING -> inner ORDER BY
// -> inner GROUP BY) and carrying the plain attributes (distinct,
// ignore-nulls, inner limit, array element type).  P295: ContainsParameterSlot
// and SameQuerySubtrees descend into every one of these attributes, so every
// rebuilder (SlotizeLiterals, CloneWithPreparedValues) must rebuild them all
// from this one place — the historical bug was a rebuilder that kept only
// (type, child, distinct) and silently dropped `AGG(x WHERE cond)` filters,
// inner ordering, limits, and trailing arguments.  Clears nothing itself; if
// `ok` is non-null and false after a map call the original is returned.
template <typename Mapper>
inline Expression RebuildAggregateAttributes(const Expression& expression,
                                             Mapper&& map,
                                             bool* ok) {  // NOLINT
  const auto aborted = [ok] { return ok != nullptr && !*ok; };
  const auto& aggregate = expression->AsAggregateExpression();
  auto bound = std::make_shared<AggregateExpression>(
      aggregate.GetType(), map(aggregate.Child()), aggregate.Distinct());
  if (aborted()) {
    return expression;
  }
  bound->SetNullHandling(aggregate.GetNullHandling());
  if (aggregate.SecondaryArg()) {
    bound->SetSecondaryArg(map(aggregate.SecondaryArg()));
    if (aborted()) {
      return expression;
    }
  }
  if (!aggregate.TrailingArgs().empty()) {
    std::vector<Expression> trailing;
    trailing.reserve(aggregate.TrailingArgs().size());
    for (const Expression& extra : aggregate.TrailingArgs()) {
      if (!extra) {
        trailing.emplace_back();
        continue;
      }
      trailing.push_back(map(extra));
      if (aborted()) {
        return expression;
      }
    }
    bound->SetTrailingArgs(std::move(trailing));
  }
  if (aggregate.HasWhereFilter()) {
    bound->SetWhereFilter(map(aggregate.WhereFilter()));
    if (aborted()) {
      return expression;
    }
  }
  if (aggregate.Having() != AggregateHavingModifier::kNone) {
    bound->SetHaving(aggregate.Having(), map(aggregate.HavingCondition()));
    if (aborted()) {
      return expression;
    }
  }
  if (!aggregate.InnerOrderBy().empty()) {
    std::vector<WindowOrderTerm> order;
    order.reserve(aggregate.InnerOrderBy().size());
    for (const WindowOrderTerm& term : aggregate.InnerOrderBy()) {
      WindowOrderTerm rebuilt = term;
      rebuilt.expression = map(term.expression);
      if (aborted()) {
        return expression;
      }
      order.push_back(std::move(rebuilt));
    }
    bound->SetInnerOrderBy(std::move(order));
  }
  if (aggregate.InnerLimit().has_value()) {
    bound->SetInnerLimit(aggregate.InnerLimit());
  }
  if (aggregate.HasInnerGroupBy()) {
    std::vector<Expression> group_by;
    group_by.reserve(aggregate.InnerGroupBy().size());
    for (const Expression& key : aggregate.InnerGroupBy()) {
      group_by.push_back(map(key));
      if (aborted()) {
        return expression;
      }
    }
    bound->SetInnerGroupBy(std::move(group_by));
  }
  bound->SetArrayElementSqlType(aggregate.ArrayElementSqlType());
  return Expression{std::move(bound)};
}

inline Expression SlotizeLiterals(  // NOLINT(misc-no-recursion)
    const Expression& expression, size_t* slot_cursor, bool* ok,
    const std::vector<Value>* expected = nullptr,
    std::vector<Expression>* slots = nullptr) {
  // ok is optional: callers that pass nullptr only want the rebuilt tree.
  const auto aborted = [ok] { return ok != nullptr && !*ok; };
  if (!expression) {
    return expression;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue: {
      if (const auto* existing =
              dynamic_cast<const ParameterSlot*>(expression.get());
          existing != nullptr) {
        if (expected != nullptr) {
          if (*slot_cursor >= expected->size() ||
              (*expected)[*slot_cursor] != existing->GetValue()) {
            if (ok != nullptr) {
              *ok = false;
            }
            return expression;
          }
        }
        if (slots != nullptr) {
          slots->push_back(expression);
        }
        ++(*slot_cursor);
        return expression;
      }
      const Value current = expression->AsConstantValue().GetValue();
      if (!IsBindableLiteral(current)) {
        return expression;
      }
      if (expected != nullptr) {
        if (*slot_cursor >= expected->size() ||
            (*expected)[*slot_cursor] != current) {
          if (ok != nullptr) {
            *ok = false;
          }
          return expression;
        }
        auto slot = std::make_shared<ParameterSlot>(*slot_cursor, current);
        if (slots != nullptr) {
          slots->push_back(slot);
        }
        ++(*slot_cursor);
        return slot;
      }
      return std::make_shared<ParameterSlot>(
          (*slot_cursor)++, current.type,
          std::make_shared<PreparedValues>(std::vector<Value>{}));
    }
    case TypeTag::kColumnValue:
      return expression;
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      // Slot numbering follows traversal order, so the two recursive calls
      // must be sequenced: passing them as function arguments leaves their
      // evaluation order unspecified (GCC numbers right-to-left, which
      // silently swaps `d_w_id = 1 AND d_id = 2` bindings on replay).
      Expression left =
          SlotizeLiterals(binary.Left(), slot_cursor, ok, expected, slots);
      if (aborted()) {
        return expression;
      }
      Expression right =
          SlotizeLiterals(binary.Right(), slot_cursor, ok, expected, slots);
      if (aborted()) {
        return expression;
      }
      return BinaryExpressionExp(std::move(left), binary.Op(),
                                 std::move(right));
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      return UnaryExpressionExp(
          SlotizeLiterals(unary.Child(), slot_cursor, ok, expected, slots),
          unary.Op());
    }
    case TypeTag::kAggregateExp: {
      // Rebuild every expression-bearing attribute in the same SQL text order
      // BindExpression uses (child -> secondary -> trailing -> WHERE ->
      // HAVING -> inner ORDER BY -> inner GROUP BY), so slot numbering stays
      // identical.  Rebuilding only type/child/distinct silently dropped
      // `AGG(arg WHERE cond)` filters, inner ordering, limits and extra
      // arguments on every parameterized plan (P295; shared helper with
      // CloneWithPreparedValues).
      return RebuildAggregateAttributes(
          expression,
          [&](const Expression& inner) {
            return SlotizeLiterals(inner, slot_cursor, ok, expected, slots);
          },
          ok);
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      clauses.reserve(searched.when_clauses_.size());
      for (const auto& clause : searched.when_clauses_) {
        // Sequenced: WHEN condition numbers before its result (pair members
        // passed as constructor arguments would evaluate in unspecified
        // order and scramble slot numbering).
        Expression condition =
            SlotizeLiterals(clause.first, slot_cursor, ok, expected, slots);
        if (aborted()) {
          return expression;
        }
        Expression result =
            SlotizeLiterals(clause.second, slot_cursor, ok, expected, slots);
        if (aborted()) {
          return expression;
        }
        clauses.emplace_back(std::move(condition), std::move(result));
      }
      Expression else_clause = SlotizeLiterals(
          searched.else_clause_, slot_cursor, ok, expected, slots);
      if (aborted()) {
        return expression;
      }
      return CaseExpressionExp(std::move(clauses), std::move(else_clause));
    }
    case TypeTag::kInExp: {
      // Child, then list: the same order ExtractSqlTemplate / BindExpression
      // consume, so `x IN (1, 2)` does not swap with a literal inside x.
      const auto& in = expression->AsInExpression();
      Expression child =
          SlotizeLiterals(in.child_, slot_cursor, ok, expected, slots);
      if (aborted()) {
        return expression;
      }
      std::vector<Expression> list;
      list.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        list.push_back(SlotizeLiterals(item, slot_cursor, ok, expected, slots));
        if (aborted()) {
          return expression;
        }
      }
      return InExpressionExp(std::move(child), std::move(list));
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      const std::string& func = call.FuncName();
      const size_t struct_width = StructJsonFieldWidth(call);
      std::vector<Expression> args;
      args.reserve(call.Args().size());
      for (size_t i = 0; i < call.Args().size(); ++i) {
        // Structural arguments (operator names, field paths, interval units)
        // are not SQL literals. Numbering them would shift every later slot.
        if (IsStructuralCallArg(func, i, struct_width)) {
          args.push_back(call.Args()[i]);
          continue;
        }
        args.push_back(
            SlotizeLiterals(call.Args()[i], slot_cursor, ok, expected, slots));
        if (aborted()) {
          return expression;
        }
      }
      return FunctionCallExp(call.FuncName(), std::move(args));
    }
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      std::vector<Expression> elements;
      elements.reserve(array.Elements().size());
      for (const Expression& element : array.Elements()) {
        elements.push_back(
            SlotizeLiterals(element, slot_cursor, ok, expected, slots));
        if (aborted()) {
          return expression;
        }
      }
      return ArrayExpressionExp(std::move(elements), array.ElementSqlType());
    }
    case TypeTag::kIntervalExp:
      // An INTERVAL literal holds no parameter slot; keep the node as is.
      // Rebuilding it from (Amount, Unit) dropped the raw text of composite
      // literals: INTERVAL '1-2' YEAR TO MONTH became a zero interval.
      return expression;
    default:
      if (ok != nullptr) {
        *ok = false;
      }
      return expression;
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
  switch (expression->Type()) {
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      AppendParameterSlots(binary.Left(), slots);
      AppendParameterSlots(binary.Right(), slots);
      return;
    }
    case TypeTag::kUnaryExp:
      AppendParameterSlots(expression->AsUnaryExpression().Child(), slots);
      return;
    case TypeTag::kAggregateExp: {
      const auto& aggregate = expression->AsAggregateExpression();
      AppendParameterSlots(aggregate.Child(), slots);
      AppendParameterSlots(aggregate.SecondaryArg(), slots);
      for (const Expression& extra : aggregate.TrailingArgs()) {
        AppendParameterSlots(extra, slots);
      }
      AppendParameterSlots(aggregate.WhereFilter(), slots);
      AppendParameterSlots(aggregate.HavingCondition(), slots);
      for (const WindowOrderTerm& term : aggregate.InnerOrderBy()) {
        AppendParameterSlots(term.expression, slots);
      }
      for (const Expression& key : aggregate.InnerGroupBy()) {
        AppendParameterSlots(key, slots);
      }
      return;
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      for (const auto& clause : searched.when_clauses_) {
        AppendParameterSlots(clause.first, slots);
        AppendParameterSlots(clause.second, slots);
      }
      AppendParameterSlots(searched.else_clause_, slots);
      return;
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      AppendParameterSlots(in.child_, slots);
      for (const Expression& item : in.list_) {
        AppendParameterSlots(item, slots);
      }
      return;
    }
    case TypeTag::kFunctionCallExp:
      for (const Expression& arg :
           expression->AsFunctionCallExpression().Args()) {
        AppendParameterSlots(arg, slots);
      }
      return;
    case TypeTag::kArrayExp:
      for (const Expression& element :
           expression->AsArrayExpression().Elements()) {
        AppendParameterSlots(element, slots);
      }
      return;
    case TypeTag::kCastExp:
      AppendParameterSlots(expression->AsCastExpression().Child(), slots);
      return;
    case TypeTag::kQueryExp:
      AppendParameterSlots(expression->AsQueryExpression().Test(), slots);
      return;
    case TypeTag::kWindowFunctionExp: {
      const auto& window = expression->AsWindowFunctionCallExpression();
      for (const Expression& arg : window.args) {
        AppendParameterSlots(arg, slots);
      }
      AppendParameterSlots(window.where_filter, slots);
      for (const WindowOrderTerm& term : window.inner_order_by) {
        AppendParameterSlots(term.expression, slots);
      }
      for (const Expression& key : window.partition_by) {
        AppendParameterSlots(key, slots);
      }
      for (const WindowOrderTerm& term : window.order_by) {
        AppendParameterSlots(term.expression, slots);
      }
      AppendParameterSlots(window.frame_start.offset, slots);
      AppendParameterSlots(window.frame_end.offset, slots);
      return;
    }
    case TypeTag::kLambdaExp:
      AppendParameterSlots(expression->AsLambdaExpression().Body(), slots);
      return;
    default:
      return;
  }
}

// T4806: this helper never "installed" anything -- the literal-to-slot
// conversion is SlotizeLiterals' job; this one only walks an already-slotized
// expression tree and collects its ParameterSlot nodes into `slots`. The old
// name plus dead `parameters`/`cursor` arguments invited plan callers to read
// it as an install. Always returns true (kept as bool so the plan-side
// `if (!...) return false;` chain style stays uniform).
inline bool CollectParameterSlots(Expression* expression,
                                  std::vector<Expression>* slots) {
  if (expression == nullptr || !*expression) {
    return true;
  }
  AppendParameterSlots(*expression, slots);
  return true;
}

}  // namespace tinylamb

#endif  // TINYLAMB_PARAMETER_SLOT_HPP
