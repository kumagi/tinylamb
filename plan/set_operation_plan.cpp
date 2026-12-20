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
#include "common/value_type.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"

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
  size_t rows = 0;
  for (const Plan& child : children) {
    rows = plan_detail::SatAdd(rows, fn(*child));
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
    const Column& first_col = first.GetColumn(column);
    ValueType type = first_col.Type();
    uint8_t collation = first_col.GetCollation();
    bool any_unsigned = first_col.IsUnsigned();
    bool any_signed_int =
        first_col.Type() == ValueType::kInt64 && !first_col.IsUnsigned();
    bool any_interval = first_col.IsInterval();
    TextDomain text_domain = first_col.GetTextDomain();
    CivilKind civil = first_col.GetCivilKind();
    for (size_t child = 1; child < children_.size(); ++child) {
      const Schema& schema = children_[child]->GetSchema();
      // Width mismatch is validated at execution time; keep first child's
      // width.
      if (schema.ColumnCount() == first.ColumnCount()) {
        const Column& cc = schema.GetColumn(column);
        // Untyped NULL contributes no domain. Once two typed arms
        // disagree, a later arm cannot restore a civil declaration.
        if (type == ValueType::kNull) {
          civil = cc.GetCivilKind();
        } else if (cc.Type() != ValueType::kNull &&
                   civil != cc.GetCivilKind()) {
          civil = CivilKind::kNone;
        }
        type = CommonSetValueType(type, cc.Type());
        if (collation == 0) {
          collation = cc.GetCollation();
        }
        if (cc.Type() == ValueType::kInt64) {
          any_unsigned = any_unsigned || cc.IsUnsigned();
          any_signed_int = any_signed_int || !cc.IsUnsigned();
        }
        any_interval = any_interval || cc.IsInterval();
        if (text_domain == TextDomain::kUnspecified) {
          text_domain = cc.GetTextDomain();
        }
      }
    }
    Column out_col(first_col.Name(), type);
    if (type == ValueType::kInt64 && any_unsigned && !any_signed_int) {
      out_col.SetUnsigned(true);
    }
    if (type == ValueType::kVarChar) {
      if (any_interval) {
        out_col.SetInterval(true);
      } else {
        if (collation != 0) {
          out_col.SetCollation(collation);
        }
        if (text_domain != TextDomain::kUnspecified) {
          out_col.SetTextDomain(text_domain);
        }
        out_col.SetCivilKind(civil);
      }
    }
    columns.push_back(std::move(out_col));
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
  return plan_detail::OrderedKeysCollation(order_keys_);
}

bool SetOperationPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  return plan_detail::OrderedKeysMatch(order_keys_, expressions, ascending,
                                       nulls_first);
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
