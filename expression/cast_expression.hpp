/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_CAST_EXPRESSION_HPP
#define TINYLAMB_CAST_EXPRESSION_HPP

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/expression.hpp"
#include "expression/numeric_cast.hpp"
#include "type/type.hpp"

namespace tinylamb {

class CastExpression : public ExpressionBase {
 public:
  CastExpression(Expression child, std::string target_type_name,
                 bool return_null_on_error = false);

  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override;
  [[nodiscard]] Value Evaluate(const Row& row, const Schema& schema,
                               EvaluationContext& context) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row* left, const Schema& left_schema, const Row* right,
      const Schema& right_schema) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema,
      EvaluationContext& context) const override;
  // Applies the cast step to an already-evaluated child value — the
  // vectorized path evaluates the child once per batch and needs the cast
  // without re-resolving the child expression against a synthetic schema.
  [[nodiscard]] StatusOr<Value> TryCast(const Value& value) const;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& schema) const override;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& left,
                                          const Schema& right) const override;
  [[nodiscard]] const Expression& Child() const { return child_; }
  [[nodiscard]] const std::string& TargetTypeName() const {
    return target_type_name_;
  }
  [[nodiscard]] ValueType TargetValueType() const { return target_value_type_; }
  [[nodiscard]] bool ReturnNullOnError() const { return return_null_on_error_; }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] TypeTag NodeKind() const override { return TypeTag::kCastExp; }
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;
  [[nodiscard]] bool IsSafeForSampleEval(int max_depth) const override {
    return max_depth > 0 && child_ != nullptr &&
           child_->IsSafeForSampleEval(max_depth - 1);
  }

 private:
  Expression child_;
  std::string target_type_name_;
  ValueType target_value_type_{ValueType::kNull};
  TypeTag target_type_tag_{TypeTag::kInvalid};
  bool return_null_on_error_{false};
};

// Parse a borrowed STRING as BOOL, INT64, FLOAT64, NUMERIC, DATE, TIMESTAMP,
// DATETIME, TIME, or INTERVAL. The caller owns NULL and SAFE_CAST handling and
// must keep the slice alive through the call.
[[nodiscard]] StatusOr<Value> TryCastScalarText(std::string_view text,
                                                ValueType target,
                                                NumericCastSpec spec = {},
                                                bool predicate = false);

// Direct value cast used by CastExpression and the bytecode VM.
[[nodiscard]] StatusOr<Value> TryCastValue(const Value& val,
                                           const std::string& type_name,
                                           ValueType target_type, bool safe);

}  // namespace tinylamb

#endif  // TINYLAMB_CAST_EXPRESSION_HPP
