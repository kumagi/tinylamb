/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "set_operation_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/set_operation.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

const TableStatistics& SetOperationPlan::GetStats() const { return stats_; }

bool SetOperationPlan::ContainsParameterSlots() const {
  return std::ranges::any_of(
             children_,
             [](const Plan& c) { return c->ContainsParameterSlots(); }) ||
         std::ranges::any_of(order_keys_, [](const SortKey& k) {
           return ContainsParameterSlot(k.expression);
         });
}

bool SetOperationPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor,
    std::vector<Expression>* slots) {
  return std::ranges::all_of(children_,
                             [&](const Plan& c) {
                               return c->InstallParameterSlots(parameters,
                                                               cursor, slots);
                             }) &&
         std::ranges::all_of(order_keys_, [&](SortKey& k) {
           return CollectParameterSlots(&k.expression, slots);
         });
}

namespace {

ValueType CommonSetValueType(ValueType left, ValueType right) {
  if (left == ValueType::kNull || right == ValueType::kNull || left == right) {
    return left == ValueType::kNull ? right : left;
  }
  const auto is_pair = [&](ValueType a, ValueType b) {
    return (left == a && right == b) || (left == b && right == a);
  };
  if (is_pair(ValueType::kInt64, ValueType::kDouble)) {
    return ValueType::kDouble;
  }
  // Incompatible domains are rejected by SetOperationExecutor at runtime.
  return is_pair(ValueType::kDate, ValueType::kVarChar) ? ValueType::kDate
                                                        : left;
}

template <typename Fn>
size_t SaturatingSum(const std::vector<Plan>& children, Fn&& fn) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t rows = 0;
  for (const Plan& child : children) {
    const size_t n = fn(*child);
    if (n > kMax - rows) {
      return kMax;
    }
    rows += n;
  }
  return rows;
}

}  // namespace

Schema SetOperationPlan::GenerateSchema() const {
  if (children_.empty()) {
    return {};
  }
  const Schema& first = children_.front()->GetSchema();
  std::vector<Column> columns;
  columns.reserve(first.ColumnCount());
  for (size_t column = 0; column < first.ColumnCount(); ++column) {
    ValueType type = first.GetColumn(column).Type();
    for (size_t child = 1; child < children_.size(); ++child) {
      const Schema& schema = children_[child]->GetSchema();
      // Width mismatch is validated at execution time; keep first child's
      // width.
      if (schema.ColumnCount() == first.ColumnCount()) {
        type = CommonSetValueType(type, schema.GetColumn(column).Type());
      }
    }
    columns.emplace_back(first.GetColumn(column).Name(), type);
  }
  return {first.Name(), std::move(columns)};
}

size_t SetOperationPlan::AccessRowCount() const {
  return SaturatingSum(children_,
                       [](const PlanBase& c) { return c.AccessRowCount(); });
}

size_t SetOperationPlan::EmitRowCount() const {
  if (children_.empty()) {
    return 0;
  }
  if (operation_ == SetOperationKind::kUnionAll ||
      operation_ == SetOperationKind::kUnion) {
    return SaturatingSum(children_,
                         [](const PlanBase& c) { return c.EmitRowCount(); });
  }
  size_t rows = children_.front()->EmitRowCount();
  if (operation_ == SetOperationKind::kIntersect ||
      operation_ == SetOperationKind::kIntersectAll) {
    for (const Plan& child : children_) {
      rows = std::min(rows, child->EmitRowCount());
    }
  }
  return rows;
}

bool SetOperationPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                   const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

Collation SetOperationPlan::OrderCollation() const {
  Collation resolved = Collation::kNone;
  for (const SortKey& key : order_keys_) {
    resolved = ResolveCollation(resolved, key.collation);
  }
  return resolved;
}

bool SetOperationPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.size() > order_keys_.size() ||
      ascending.size() != expressions.size()) {
    return false;
  }
  const auto unwrap_collate =
      [](const Expression& expr) -> const ExpressionBase* {
    if (expr && expr->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName() == "collate" && !fn.Args().empty() && fn.Args()[0]) {
        return fn.Args()[0].get();
      }
    }
    return expr.get();
  };
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (!order_keys_[i].expression || !expressions[i] ||
        order_keys_[i].ascending != ascending[i] ||
        unwrap_collate(order_keys_[i].expression)->ToString() !=
            unwrap_collate(expressions[i])->ToString()) {
      return false;
    }
    const bool provided =
        order_keys_[i].nulls_first.value_or(order_keys_[i].ascending);
    const bool requested = i < nulls_first.size()
                               ? nulls_first[i].value_or(ascending[i])
                               : ascending[i];
    if (provided != requested) {
      return false;
    }
  }
  return true;
}

void SetOperationPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << ToString() << '\n';
  for (const Plan& child : children_) {
    DumpChild(output, *child, indent + 2);
  }
}

std::string SetOperationPlan::ToString() const {
  if (operation_ == SetOperationKind::kUnionAll && !order_keys_.empty()) {
    return "MergeAppend";
  }
  switch (operation_) {
    case SetOperationKind::kUnion:
      return "Union";
    case SetOperationKind::kUnionAll:
      return "UnionAll";
    case SetOperationKind::kIntersect:
      return "Intersect";
    case SetOperationKind::kIntersectAll:
      return "IntersectAll";
    case SetOperationKind::kExcept:
      return "Except";
    case SetOperationKind::kExceptAll:
      return "ExceptAll";
  }
  return "SetOperation";
}

}  // namespace tinylamb
