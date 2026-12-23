/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/band_join_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

bool IsOrderedComparison(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

// Validate in the member initializer, before schema_/stats_ dereference the
// child: a CHECK in the constructor body would be unreachable on a null child.
Plan RequireChild(Plan child) {
  CHECK_MSG(child != nullptr, "BandJoinPlan requires non-null children");
  return child;
}

}  // namespace

BandJoinPlan::BandJoinPlan(Plan left, std::vector<ColumnName> left_keys,
                           Plan right, std::vector<ColumnName> right_keys,
                           JoinKind kind, BinaryOperation comparison,
                           Expression predicate,
                           std::optional<size_t> estimated_rows)
    : left_(RequireChild(std::move(left))),
      right_(RequireChild(std::move(right))),
      left_keys_(std::move(left_keys)),
      right_keys_(std::move(right_keys)),
      kind_(kind),
      comparison_(comparison),
      predicate_(std::move(predicate)),
      schema_(plan_detail::BuildJoinOutputSchema(left_->GetSchema(),
                                                 right_->GetSchema(), kind_)),
      stats_(plan_detail::JoinedStats(
          left_->GetStats(), left_->GetSchema(), right_->GetStats(),
          right_->GetSchema(), kind_,
          estimated_rows.value_or(EstimatedJoinRowCount(
              kind_, left_->GetStats().Rows(), right_->GetStats().Rows(),
              plan_detail::SatMul(left_->GetStats().Rows(),
                                  right_->GetStats().Rows()))))) {
  CHECK_MSG(left_keys_.size() == 1,
            "BandJoinPlan requires one key column per input");
  CHECK_MSG(right_keys_.size() == 1,
            "BandJoinPlan requires one key column per input");
  CHECK_MSG(predicate_ != nullptr && IsOrderedComparison(comparison_),
            "BandJoinPlan requires an ordered comparison predicate");
  const bool unsupported_kind =
      kind_ == JoinKind::kMark || kind_ == JoinKind::kNullAwareAnti;
  CHECK_MSG(!unsupported_kind, "BandJoinPlan does not support this join kind");
  // Non-INNER single-key BandJoinPlan relies on ordered key pruning, so extra
  // conjuncts must route through IEJoin (TryIeJoinAlternative) instead (#943a).
  CHECK_MSG(kind_ == JoinKind::kInner || SplitConjuncts(predicate_).size() <= 1,
            "Non-INNER single-key BandJoinPlan supports at most one conjunct");
}

BandJoinPlan::BandJoinPlan(Plan left, std::vector<ColumnName> left_keys,
                           Plan right, std::vector<ColumnName> right_keys,
                           JoinKind kind, BinaryOperation comparison,
                           Expression left_expr2, Expression right_expr2,
                           BinaryOperation comparison2, Expression predicate,
                           std::optional<size_t> estimated_rows)
    : left_(RequireChild(std::move(left))),
      right_(RequireChild(std::move(right))),
      left_keys_(std::move(left_keys)),
      right_keys_(std::move(right_keys)),
      kind_(kind),
      comparison_(comparison),
      left_expr2_(std::move(left_expr2)),
      right_expr2_(std::move(right_expr2)),
      comparison2_(comparison2),
      predicate_(std::move(predicate)),
      schema_(plan_detail::BuildJoinOutputSchema(left_->GetSchema(),
                                                 right_->GetSchema(), kind_)),
      stats_(plan_detail::JoinedStats(
          left_->GetStats(), left_->GetSchema(), right_->GetStats(),
          right_->GetSchema(), kind_,
          estimated_rows.value_or(EstimatedJoinRowCount(
              kind_, left_->GetStats().Rows(), right_->GetStats().Rows(),
              plan_detail::SatMul(left_->GetStats().Rows(),
                                  right_->GetStats().Rows()))))) {
  CHECK_MSG(left_keys_.size() == 1,
            "BandJoinPlan requires one primary key column per input");
  CHECK_MSG(right_keys_.size() == 1,
            "BandJoinPlan requires one primary key column per input");
  CHECK_MSG(predicate_ != nullptr && IsOrderedComparison(comparison_) &&
                left_expr2_ != nullptr && right_expr2_ != nullptr &&
                IsOrderedComparison(comparison2_),
            "IEJoin requires two ordered comparison predicates");
  const bool unsupported_kind =
      kind_ == JoinKind::kMark || kind_ == JoinKind::kNullAwareAnti;
  CHECK_MSG(!unsupported_kind, "BandJoinPlan does not support this join kind");
}

size_t BandJoinPlan::AccessRowCount() const {
  return plan_detail::SatAdd(left_->AccessRowCount(), right_->AccessRowCount());
}

size_t BandJoinPlan::EmitRowCount() const { return stats_.Rows(); }

bool BandJoinPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                               const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool BandJoinPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (IsIeJoin() || IsLeftOuterJoinKind(kind_) || IsRightOuterJoinKind(kind_) ||
      IsFullOuterJoinKind(kind_) || kind_ == JoinKind::kSingle ||
      expressions.size() != 1 || ascending.size() != 1 || !ascending.front() ||
      !expressions.front() ||
      expressions.front()->Type() != TypeTag::kColumnValue ||
      expressions.front()->AsColumnValue().GetColumnName() !=
          left_keys_.front()) {
    return false;
  }
  return left_->IsOrderedBy(expressions, ascending, nulls_first);
}

void BandJoinPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(std::max(indent, 0))) << ToString() << "\n";
  DumpChild(o, *left_, indent + 2);
  o << "\n";
  DumpChild(o, *right_, indent + 2);
}

std::string BandJoinPlan::ToString() const {
  std::string result;
  if (IsIeJoin()) {
    result = "IEJoin (keys=2, op1=";
    result += std::string(tinylamb::ToString(comparison_));
    result += ", op2=";
    result += std::string(tinylamb::ToString(comparison2_));
  } else {
    result = "BandJoin (keys=1, comparison=";
    result += std::string(tinylamb::ToString(comparison_));
  }
  if (predicate_) {
    result += ", predicate=" + predicate_->ToString();
  }
  result += ")";
  return result;
}

bool BandJoinPlan::ContainsParameterSlots() const {
  return left_->ContainsParameterSlots() || right_->ContainsParameterSlots() ||
         ContainsParameterSlot(left_expr2_) ||
         ContainsParameterSlot(right_expr2_) ||
         ContainsParameterSlot(predicate_);
}

bool BandJoinPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                         size_t* cursor,
                                         std::vector<Expression>* slots) {
  return left_->InstallParameterSlots(parameters, cursor, slots) &&
         right_->InstallParameterSlots(parameters, cursor, slots) &&
         (!left_expr2_ || CollectParameterSlots(&left_expr2_, slots)) &&
         (!right_expr2_ || CollectParameterSlots(&right_expr2_, slots)) &&
         CollectParameterSlots(&predicate_, slots);
}

}  // namespace tinylamb
