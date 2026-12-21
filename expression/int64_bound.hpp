/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstdint>
#include <optional>

#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "type/column.hpp"

namespace tinylamb {
// The caller resolves the column in its own binding. Parameters must be
// excluded before using a bound as evidence across executions.
struct Int64Bound {
  ColumnName column;
  ValueType type;
  int64_t value;
  bool lower;
  bool Matches(const Column& col) const {
    return !col.IsUnsigned() && col.Type() == type;
  }
};

inline std::optional<Int64Bound> ExtractInt64Bound(const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) return {};
  const auto& bin = expr->AsBinaryExpression();
  const bool reversed =
      bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
  const auto& col = reversed ? bin.Right() : bin.Left();
  const auto& lit = reversed ? bin.Left() : bin.Right();
  if (!col || col->Type() != TypeTag::kColumnValue || !lit ||
      lit->Type() != TypeTag::kConstantValue)
    return {};
  using enum BinaryOperation;
  const auto op = bin.Op();
  if (op != kGreaterThan && op != kGreaterThanEquals && op != kLessThan &&
      op != kLessThanEquals)
    return {};
  const auto& v = lit->AsConstantValue().GetValue();
  if (v.IsNull() || v.IsUnsigned() ||
      (v.type != ValueType::kInt64 && v.type != ValueType::kDate))
    return {};
  const bool lower =
      reversed != (op == kGreaterThan || op == kGreaterThanEquals);
  int64_t closed = v.value.int_value;
  if (op == kLessThan || op == kGreaterThan) {
    if (closed == (lower ? INT64_MAX : INT64_MIN)) return {};
    closed += lower ? 1 : -1;
  }
  return Int64Bound{col->AsColumnValue().GetColumnName(), v.type, closed,
                    lower};
}
}  // namespace tinylamb
