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

#include "expression/case_expression.hpp"

#include <exception>
#include <ostream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

std::unordered_set<ColumnName> CaseExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> result;
  for (const auto& when : when_clauses_) {
    // Hand-built or rewrite-damaged trees can contain null WHEN/THEN nodes.
    if (when.first) {
      result.merge(when.first->TouchedColumns());
    }
    if (when.second) {
      result.merge(when.second->TouchedColumns());
    }
  }
  if (else_clause_) {
    result.merge(else_clause_->TouchedColumns());
  }
  return result;
}

namespace {
template <typename... Args>
StatusOr<Value> TryPickBranch(
    const std::vector<std::pair<Expression, Expression>>& when_clauses,
    ExpressionBase* else_clause, Args&&... args) {
  for (const auto& when : when_clauses) {
    // Hand-built or rewrite-damaged trees can contain null WHEN/THEN nodes;
    // a missing condition can never be true and a missing THEN yields NULL.
    if (when.first == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(Value, condition, when.first->TryEvaluate(args...));
    if (!condition.IsNull() && condition.Truthy()) {
      if (when.second == nullptr) {
        return Value();
      }
      return when.second->TryEvaluate(args...);
    }
  }
  if (else_clause != nullptr) {
    return else_clause->TryEvaluate(args...);
  }
  return Value();
}

bool IsNullLiteral(const Expression& expression) {
  return expression && expression->Type() == TypeTag::kConstantValue &&
         dynamic_cast<const ParameterSlot*>(expression.get()) == nullptr &&
         expression->AsConstantValue().GetValue().IsNull();
}

Type UnifiedBranchType(const std::vector<Type>& branch_types) {
  if (branch_types.empty()) {
    return {TypeTag::kInvalid};
  }
  const Type first = branch_types.front();
  bool all_same = true;
  bool all_numeric = true;
  bool has_bigint = false;
  bool has_numeric = false;
  bool has_double = false;
  bool has_date = false;
  bool all_date_or_varchar = true;
  for (const Type& type : branch_types) {
    const TypeTag tag = type.GetType();
    all_same = all_same && (tag == first.GetType());
    if (tag == TypeTag::kDate) {
      has_date = true;
    } else if (tag != TypeTag::kVarChar) {
      all_date_or_varchar = false;
    }
    if (tag == TypeTag::kInteger || tag == TypeTag::kBigInt) {
      has_bigint = has_bigint || tag == TypeTag::kBigInt;
    } else if (tag == TypeTag::kNumeric) {
      has_numeric = true;
    } else if (tag == TypeTag::kDouble) {
      has_double = true;
    } else {
      all_numeric = false;
    }
  }
  if (all_same) {
    return first;
  }
  if (all_date_or_varchar && has_date) {
    return {TypeTag::kDate};
  }
  if (all_numeric) {
    return {has_double ? TypeTag::kDouble
                       : (has_numeric ? TypeTag::kNumeric
                                      : (has_bigint ? TypeTag::kBigInt
                                                    : TypeTag::kInteger))};
  }
  return {TypeTag::kInvalid};
}

StatusOr<Value> CoerceCaseBranch(StatusOr<Value> result, Type result_type) {
  if (!result.HasValue()) {
    return result.GetStatus();
  }
  Value value = result.MoveValue();
  if (value.IsNull()) {
    return value;
  }
  if (result_type.GetType() == TypeTag::kDouble) {
    if (value.type == ValueType::kInt64) {
      const double converted =
          value.IsUnsigned() ? static_cast<double>(
                                   static_cast<uint64_t>(value.value.int_value))
                             : static_cast<double>(value.value.int_value);
      return Value(converted);
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  } else if (result_type.GetType() == TypeTag::kNumeric &&
             value.type == ValueType::kInt64) {
    return Value::Numeric(
        value.IsUnsigned()
            ? Numeric128::FromUint64(
                  static_cast<uint64_t>(value.value.int_value), 0)
            : Numeric128::FromInt64(value.value.int_value, 0));
  } else if (result_type.GetType() == TypeTag::kDate &&
             value.type == ValueType::kVarChar) {
    ASSIGN_OR_RETURN(int64_t, days,
                     TryParseDateDays(value.value.varchar_value));
    return Value::DateFromDays(days);
  }
  return value;
}

template <typename ResultTypeFn, typename... Args>
StatusOr<Value> TryEvaluateCase(
    const std::vector<std::pair<Expression, Expression>>& when_clauses,
    ExpressionBase* else_clause, ResultTypeFn&& result_type_fn,
    Args&&... args) {
  StatusOr<Value> picked =
      TryPickBranch(when_clauses, else_clause, std::forward<Args>(args)...);
  if (!picked.HasValue() || picked.Value().IsNull()) {
    return picked;
  }
  const ValueType vt = picked.Value().type;
  if (vt != ValueType::kInt64 && vt != ValueType::kNumeric &&
      vt != ValueType::kVarChar) {
    return picked;
  }
  Type result_type(TypeTag::kInvalid);
  try {
    result_type = result_type_fn();
  } catch (const std::exception&) {
    return picked;
  }
  return CoerceCaseBranch(std::move(picked), result_type);
}

template <typename... Schemas>
Type CaseResultType(
    const std::vector<std::pair<Expression, Expression>>& when_clauses,
    const Expression& else_clause, const Schemas&... schemas) {
  std::vector<Type> branch_types;
  branch_types.reserve(when_clauses.size() + 1);
  auto add = [&](const Expression& branch) {
    if (branch != nullptr && !IsNullLiteral(branch)) {
      const Type t = branch->ResultType(schemas...);
      if (t.GetType() != TypeTag::kInvalid) {
        branch_types.push_back(t);
      }
    }
  };
  for (const auto& when : when_clauses) {
    add(when.second);
  }
  add(else_clause);
  return UnifiedBranchType(branch_types);
}

}  // namespace

StatusOr<Value> CaseExpression::TryEvaluate(const Row& row,
                                            const Schema& schema) const {
  return TryEvaluateCase(
      when_clauses_, else_clause_.get(), [&] { return ResultType(schema); },
      row, schema);
}

StatusOr<Value> CaseExpression::TryEvaluate(const Row* left,
                                            const Schema& left_schema,
                                            const Row* right,
                                            const Schema& right_schema) const {
  return TryEvaluateCase(
      when_clauses_, else_clause_.get(),
      [&] { return ResultType(left_schema, right_schema); }, left, left_schema,
      right, right_schema);
}

StatusOr<Value> CaseExpression::TryEvaluate(const Row& row,
                                            const Schema& schema,
                                            EvaluationContext& context) const {
  return TryEvaluateCase(
      when_clauses_, else_clause_.get(), [&] { return ResultType(schema); },
      row, schema, context);
}

// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
Value CaseExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "CaseExpression::Evaluate");
}

Value CaseExpression::Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "CaseExpression::Evaluate");
}

Value CaseExpression::Evaluate(const Row& row, const Schema& schema,
                               EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "CaseExpression::Evaluate");
}

Type CaseExpression::ResultType(const Schema& schema) const {
  return CaseResultType(when_clauses_, else_clause_, schema);
}

Type CaseExpression::ResultType(const Schema& left, const Schema& right) const {
  return CaseResultType(when_clauses_, else_clause_, left, right);
}

std::string CaseExpression::ToString() const {
  std::string result = "CASE";
  for (const auto& when : when_clauses_) {
    result += " WHEN " +
              (when.first ? when.first->ToString() : std::string("<null>")) +
              " THEN " +
              (when.second ? when.second->ToString() : std::string("<null>"));
  }
  if (else_clause_) {
    result += " ELSE " + else_clause_->ToString();
  }
  result += " END";
  return result;
}

void CaseExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
