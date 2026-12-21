/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_CASE_EXPRESSION_HPP
#define TINYLAMB_CASE_EXPRESSION_HPP

#include <memory>
#include <utility>
#include <vector>

#include "expression/expression.hpp"

namespace tinylamb {

class EvaluationContext;

// Apply the common DOUBLE type to the selected branch before its parent
// evaluates. The runtime value may differ from its declared column type.
[[nodiscard]] Value PromoteBranchToDouble(Value value);

class CaseExpression : public ExpressionBase {
 public:
  CaseExpression(std::vector<std::pair<Expression, Expression>> when_clauses,
                 Expression else_clause, bool from_if = false)
      : when_clauses_(std::move(when_clauses)),
        else_clause_(std::move(else_clause)),
        from_if_(from_if) {}
  [[nodiscard]] TypeTag NodeKind() const override { return TypeTag::kCaseExp; }
  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override;
  // Stage 2 of the A1 migration: threads EvaluationContext down to the
  // conditions and result expressions.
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
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;
  [[nodiscard]] bool IsSafeForSampleEval(int max_depth) const override {
    if (max_depth <= 0 || when_clauses_.size() > 64) {
      return false;
    }
    for (const auto& [cond, result] : when_clauses_) {
      if (cond == nullptr || result == nullptr ||
          !cond->IsSafeForSampleEval(max_depth - 1) ||
          !result->IsSafeForSampleEval(max_depth - 1)) {
        return false;
      }
    }
    return else_clause_ == nullptr ||
           else_clause_->IsSafeForSampleEval(max_depth - 1);
  }
  [[nodiscard]] bool IsFromIf() const { return from_if_; }

  std::vector<std::pair<Expression, Expression>> when_clauses_;
  Expression else_clause_;
  bool from_if_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_CASE_EXPRESSION_HPP
