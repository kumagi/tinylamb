/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "set_operation_plan.hpp"

#include <cstddef>
#include <limits>
#include <optional>
#include <ostream>
#include <stdexcept>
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
  if (std::ranges::any_of(children_, [](const Plan& child) {
        return child->ContainsParameterSlots();
      })) {
    return true;
  }
  return std::ranges::any_of(order_keys_, [](const SortKey& key) {
    return ContainsParameterSlot(key.expression);
  });
}

bool SetOperationPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor,
    std::vector<Expression>* slots) {
  for (const Plan& child : children_) {
    if (!child->InstallParameterSlots(parameters, cursor, slots)) {
      return false;
    }
  }
  for (SortKey& key : order_keys_) {
    if (!CollectParameterSlots(&key.expression, slots)) {
      return false;
    }
  }
  return true;
}

namespace {

ValueType CommonSetValueType(ValueType left, ValueType right) {
  if (left == ValueType::kNull) {
    return right;
  }
  if (right == ValueType::kNull || left == right) {
    return left;
  }
  if ((left == ValueType::kInt64 && right == ValueType::kDouble) ||
      (left == ValueType::kDouble && right == ValueType::kInt64)) {
    return ValueType::kDouble;
  }
  if ((left == ValueType::kDate && right == ValueType::kVarChar) ||
      (left == ValueType::kVarChar && right == ValueType::kDate)) {
    return ValueType::kDate;
  }
  // Incompatible element domains (e.g. INT64 vs DATE) are a user-query
  // error; keep a best-effort type here and let SetOperationExecutor
  // reject the row at execution time (no-exception-rule-migration.md).
  return left;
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
      if (schema.ColumnCount() != first.ColumnCount()) {
        // Width mismatch is validated by the executor at execution time.
        // The first child's width defines the output schema; keep publishing
        // it (unifying types over the shared columns only) instead of
        // returning an empty schema, which would discard every column name
        // and type for column resolution / EXPLAIN / costing upstream.
        continue;
      }
      type = CommonSetValueType(type, schema.GetColumn(column).Type());
    }
    columns.emplace_back(first.GetColumn(column).Name(), type);
  }
  return {first.Name(), std::move(columns)};
}

size_t SetOperationPlan::AccessRowCount() const {
  size_t rows = 0;
  for (const Plan& child : children_) {
    const size_t child_rows = child->AccessRowCount();
    if (child_rows > std::numeric_limits<size_t>::max() - rows) {
      return std::numeric_limits<size_t>::max();
    }
    rows += child_rows;
  }
  return rows;
}

size_t SetOperationPlan::EmitRowCount() const {
  if (children_.empty()) {
    return 0;
  }
  if (operation_ == SetOperationKind::kUnionAll ||
      operation_ == SetOperationKind::kUnion) {
    size_t rows = 0;
    for (const Plan& child : children_) {
      const size_t child_rows = child->EmitRowCount();
      if (child_rows > std::numeric_limits<size_t>::max() - rows) {
        return std::numeric_limits<size_t>::max();
      }
      rows += child_rows;
    }
    return rows;
  }
  size_t rows = children_.front()->EmitRowCount();
  if (operation_ == SetOperationKind::kExcept ||
      operation_ == SetOperationKind::kExceptAll) {
    // EXCEPT cannot produce more rows than its first child; a smaller right
    // side may reduce it, but without a distinct estimate the left bound is
    // the conservative choice.
    return rows;
  }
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
