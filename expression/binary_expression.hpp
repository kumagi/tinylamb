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

#ifndef TINYLAMB_BINARY_EXPRESSION_HPP
#define TINYLAMB_BINARY_EXPRESSION_HPP

#include <cctype>
#include <memory>
#include <string_view>
#include <utility>

#include "expression/expression.hpp"

namespace tinylamb {

class EvaluationContext;

[[nodiscard]] constexpr bool IsComparisonBinaryOp(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
    case BinaryOperation::kLike:
    case BinaryOperation::kNotLike:
    case BinaryOperation::kIsDistinctFrom:
    case BinaryOperation::kIsNotDistinctFrom:
      return true;
    default:
      return false;
  }
}

// Core binary semantics with StatusOr propagation. EvaluateBinary is the
// throwing wrapper kept for planner/executor const-folding callers.
[[nodiscard]] StatusOr<Value> TryEvaluateBinary(BinaryOperation operation,
                                                const Value& left,
                                                const Value& right);
[[nodiscard]] Value EvaluateBinary(BinaryOperation operation, const Value& left,
                                   const Value& right);

// True when the string carries none of the shape markers that trigger the
// semantic comparison fallbacks — interval text and timestamp strings always
// contain a space (or a 'T'-separator at offset 10 for the compact form), and
// structured JSON is '{'...'}'.  For such strings the SQL comparison reduces
// to byte comparison.  Shared by the TryEvaluateBinary fast path and the
// scan-filter simple-predicate compiler.
[[nodiscard]] bool PlainStringComparable(std::string_view s);

// Cheap shape check before attempting timestamp comparison on string operands.
[[nodiscard]] inline bool LooksLikeTimestampText(std::string_view text) {
  while (!text.empty() &&
         std::isspace(static_cast<unsigned char>(text.front())) != 0) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         std::isspace(static_cast<unsigned char>(text.back())) != 0) {
    text.remove_suffix(1);
  }
  return text.size() >= 19 && text[4] == '-' && text[7] == '-' &&
         (text[10] == ' ' || text[10] == 'T' || text[10] == 't') &&
         text[13] == ':' && text[16] == ':';
}

// Lowercases ASCII letters; the fold applied by case-insensitive collation
// comparisons ('und:ci').
[[nodiscard]] std::string FoldCase(std::string_view s);

class BinaryExpression : public ExpressionBase {
 public:
  BinaryExpression(Expression left, BinaryOperation op, Expression right)
      : left_(std::move(left)), right_(std::move(right)), op_(op) {}
  [[nodiscard]] TypeTag NodeKind() const override {
    return TypeTag::kBinaryExp;
  }
  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override;
  // Stage 2 of the A1 migration: threads EvaluationContext down to children
  // so nested subqueries resolve through the abstract interface.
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
  [[nodiscard]] tinylamb::Type ResultType(const Schema& schema) const override;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& left,
                                          const Schema& right) const override;
  [[nodiscard]] BinaryOperation Op() const { return op_; }
  [[nodiscard]] const Expression& Left() const { return left_; }
  [[nodiscard]] const Expression& Right() const { return right_; }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;

 private:
  Expression left_;
  Expression right_;
  BinaryOperation op_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_BINARY_EXPRESSION_HPP
