/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "expression/unary_expression.hpp"

#include <cstdint>
#include <limits>
#include <ostream>
#include <string>
#include <unordered_set>

#include "expression/expression.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

StatusOr<Value> TryEvaluateUnary(UnaryOperation operation, const Value& child) {
  switch (operation) {
    case UnaryOperation::kIsNull:
      return Value(child.IsNull());
    case UnaryOperation::kIsNotNull:
      return Value(!child.IsNull());
    case UnaryOperation::kIsTrue:
    case UnaryOperation::kIsNotTrue:
    case UnaryOperation::kIsFalse:
    case UnaryOperation::kIsNotFalse:
    case UnaryOperation::kNot: {
      // BOOL is carried as INT64 0/1; reject other non-NULL values (T3698).
      if (!child.IsNull() &&
          (child.type != ValueType::kInt64 || child.value.int_value < 0 ||
           child.value.int_value > 1)) {
        const char* op_name =
            operation == UnaryOperation::kNot          ? "NOT"
            : operation == UnaryOperation::kIsTrue     ? "IS TRUE"
            : operation == UnaryOperation::kIsNotTrue  ? "IS NOT TRUE"
            : operation == UnaryOperation::kIsNotFalse ? "IS NOT FALSE"
                                                       : "IS FALSE";
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(op_name) + " requires a BOOL operand");
      }
      if (child.IsNull()) {
        if (operation == UnaryOperation::kNot) {
          return Value();
        }
        return Value(operation == UnaryOperation::kIsNotTrue ||
                     operation == UnaryOperation::kIsNotFalse);
      }
      const bool keep = operation == UnaryOperation::kIsTrue ||
                        operation == UnaryOperation::kIsNotFalse;
      return Value(keep ? child.Truthy() : !child.Truthy());
    }
    case UnaryOperation::kMinus:
      if (child.IsNull()) {
        return Value();
      }
      if (child.type == ValueType::kDouble) {
        return Value(-child.value.double_value);
      }
      if (child.type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, negated, child.AsNumeric().Negate());
        return Value::Numeric(negated);
      }
      if (child.type == ValueType::kInt64) {
        const int64_t v = child.value.int_value;
        // Unsigned zero materializes as signed zero to match UnaryResultType.
        if (child.IsUnsigned() ? (v != 0)
                               : (v == std::numeric_limits<int64_t>::min())) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in unary minus");
        }
        return Value(-v);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "unary minus requires a number");
    case UnaryOperation::kBitwiseNot:
      if (child.IsNull()) {
        return Value();
      }
      if (child.type == ValueType::kInt64) {
        Value res(static_cast<int64_t>(
            ~static_cast<uint64_t>(child.value.int_value)));
        return child.IsUnsigned() ? res.WithUnsigned() : res;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "bitwise not requires an integer");
  }
  return StatusError(StatusCode::kRuntimeError, "invalid unary operation");
}

// EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp); bytecode.cpp
// switches to TryEvaluateUnary in the executor conversion.
Value EvaluateUnary(UnaryOperation operation, const Value& child) {
  return ExcShimUnwrap(TryEvaluateUnary(operation, child), "EvaluateUnary");
}

namespace {

Type UnaryResultType(UnaryOperation operation, const Type& child) {
  const TypeTag tag = child.GetType();
  const bool is_int = tag == TypeTag::kBigInt || tag == TypeTag::kInteger;
  if (operation == UnaryOperation::kMinus) {
    return (is_int || tag == TypeTag::kDouble || tag == TypeTag::kNumeric)
               ? child
               : Type{TypeTag::kInvalid};
  }
  if (operation == UnaryOperation::kBitwiseNot) {
    return Type{(is_int || tag == TypeTag::kInvalid) ? TypeTag::kBigInt
                                                     : TypeTag::kInvalid};
  }
  return {TypeTag::kBigInt};
}

template <typename... Args>
StatusOr<Value> TryEvalChild(UnaryOperation op, const Expression& child,
                             Args&&... args) {
  if (!child) {
    return StatusError(StatusCode::kInvalidArgument,
                       "unary expression with missing child");
  }
  ASSIGN_OR_RETURN(Value, val, child->TryEvaluate(args...));
  return TryEvaluateUnary(op, val);
}

const char* PrefixSep(UnaryOperation op) {
  return (op == UnaryOperation::kMinus || op == UnaryOperation::kBitwiseNot)
             ? ""
             : " ";
}

}  // namespace

std::unordered_set<ColumnName> UnaryExpression::TouchedColumns() const {
  return child_ ? child_->TouchedColumns() : std::unordered_set<ColumnName>{};
}

StatusOr<Value> UnaryExpression::TryEvaluate(const Row& row,
                                             const Schema& schema) const {
  return TryEvalChild(operation_, child_, row, schema);
}

Value UnaryExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "UnaryExpression::Evaluate");
}

StatusOr<Value> UnaryExpression::TryEvaluate(const Row* left,
                                             const Schema& left_schema,
                                             const Row* right,
                                             const Schema& right_schema) const {
  return TryEvalChild(operation_, child_, left, left_schema, right,
                      right_schema);
}

Value UnaryExpression::Evaluate(const Row* left, const Schema& left_schema,
                                const Row* right,
                                const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "UnaryExpression::Evaluate");
}

StatusOr<Value> UnaryExpression::TryEvaluate(const Row& row,
                                             const Schema& schema,
                                             EvaluationContext& context) const {
  return TryEvalChild(operation_, child_, row, schema, context);
}

Value UnaryExpression::Evaluate(const Row& row, const Schema& schema,
                                EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "UnaryExpression::Evaluate");
}

Type UnaryExpression::ResultType(const Schema& schema) const {
  return child_ ? UnaryResultType(operation_, child_->ResultType(schema))
                : tinylamb::Type{TypeTag::kInvalid};
}

Type UnaryExpression::ResultType(const Schema& left,
                                 const Schema& right) const {
  return child_ ? UnaryResultType(operation_, child_->ResultType(left, right))
                : tinylamb::Type{TypeTag::kInvalid};
}

std::string UnaryExpression::ToString() const {
  const std::string op = ::tinylamb::ToString(operation_);
  return child_ ? "(" + op + PrefixSep(operation_) + child_->ToString() + ")"
                : "(" + op + " ?)";
}

void UnaryExpression::Dump(std::ostream& o) const {
  o << "(" << ::tinylamb::ToString(operation_);
  if (!child_) {
    o << " ?)";
  } else {
    o << PrefixSep(operation_) << *child_ << ")";
  }
}

}  // namespace tinylamb
