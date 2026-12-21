/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/merge_join_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

Plan RequireChild(Plan child) {
  CHECK_MSG(child != nullptr, "MergeJoinPlan requires non-null children");
  return child;
}

}  // namespace

MergeJoinPlan::MergeJoinPlan(Plan left, std::vector<ColumnName> left_keys,
                             Plan right, std::vector<ColumnName> right_keys,
                             JoinKind kind, Expression residual,
                             std::optional<size_t> estimated_rows,
                             std::optional<size_t> left_matched_rows,
                             std::optional<size_t> right_matched_rows,
                             bool left_unique_on_keys,
                             bool right_unique_on_keys)
    : left_(RequireChild(std::move(left))),
      right_(RequireChild(std::move(right))),
      left_keys_(std::move(left_keys)),
      right_keys_(std::move(right_keys)),
      kind_(kind),
      residual_(std::move(residual)),
      schema_(IsSemiJoinKind(kind_) || IsAntiJoinKind(kind_) ||
                      IsNullAwareAntiJoinKind(kind_)
                  ? left_->GetSchema()
                  : left_->GetSchema() + right_->GetSchema()),
      stats_([&]() {
        const size_t lr = left_->EmitRowCount();
        const size_t rr = right_->EmitRowCount();
        const size_t m = estimated_rows.value_or(plan_detail::SatMul(lr, rr));
        size_t out_rows =
            EstimatedJoinRowCount(kind_, lr, rr, estimated_rows,
                                  left_matched_rows, right_matched_rows);
        if (IsNullAwareAntiJoinKind(kind_) && right_keys_.size() == 1 &&
            rr > 0 && !residual_) {
          const int roff = right_->GetSchema().Offset(right_keys_[0]);
          const TableStatistics& rst = right_->GetStats();
          if (roff >= 0 && static_cast<size_t>(roff) < rst.Columns() &&
              rst.Column(static_cast<size_t>(roff)).IsMeasured() &&
              rst.Column(static_cast<size_t>(roff)).NullCount() > 0) {
            out_rows = 0;
          }
        }
        plan_detail::JoinedStatsOptions opts{
            .left_unique_on_keys = left_unique_on_keys,
            .right_unique_on_keys = right_unique_on_keys,
        };
        if (IsLeftOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)) {
          opts.unmatched_left =
              lr - std::min(lr, left_matched_rows.value_or(m));
        }
        if (IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)) {
          opts.unmatched_right =
              rr - std::min(rr, right_matched_rows.value_or(m));
        }
        return plan_detail::JoinedStats(left_->GetStats(), left_->GetSchema(),
                                        right_->GetStats(), right_->GetSchema(),
                                        kind_, out_rows, left_keys_,
                                        right_keys_, opts);
      }()) {
  const bool keys_valid =
      !left_keys_.empty() && left_keys_.size() == right_keys_.size();
  CHECK_MSG(keys_valid, "MergeJoinPlan requires equally-sized non-empty keys");
}

size_t MergeJoinPlan::AccessRowCount() const {
  return plan_detail::SatAdd(left_->AccessRowCount(), right_->AccessRowCount());
}

size_t MergeJoinPlan::EmitRowCount() const { return stats_.Rows(); }

bool MergeJoinPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool MergeJoinPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)) {
    return false;
  }
  if (expressions.size() > left_keys_.size() ||
      expressions.size() != ascending.size()) {
    return false;
  }
  std::vector<Expression> left_order;
  left_order.reserve(expressions.size());
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (!expressions[i] || expressions[i]->Type() != TypeTag::kColumnValue ||
        expressions[i]->AsColumnValue().GetColumnName() != left_keys_[i] ||
        !ascending[i]) {
      return false;
    }
    left_order.push_back(expressions[i]);
  }
  return left_->IsOrderedBy(left_order, ascending, nulls_first);
}

void MergeJoinPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(std::max(indent, 0))) << ToString() << "\n";
  DumpChild(o, *left_, indent + 2);
  o << "\n";
  DumpChild(o, *right_, indent + 2);
}

std::string MergeJoinPlan::ToString() const {
  std::string name = IsSemiJoinKind(kind_)            ? "MergeSemiJoin"
                     : IsNullAwareAntiJoinKind(kind_) ? "MergeNullAwareAntiJoin"
                     : IsAntiJoinKind(kind_)          ? "MergeAntiJoin"
                     : IsLeftOuterJoinKind(kind_)     ? "MergeLeftOuterJoin"
                     : IsRightOuterJoinKind(kind_)    ? "MergeRightOuterJoin"
                     : IsFullOuterJoinKind(kind_)     ? "MergeFullOuterJoin"
                                                      : "MergeJoin";
  std::string s = name + " (keys=" + std::to_string(left_keys_.size());
  if (residual_) {
    s += ", residual=" + residual_->ToString();
  }
  s += ")";
  return s;
}

bool MergeJoinPlan::ContainsParameterSlots() const {
  return left_->ContainsParameterSlots() || right_->ContainsParameterSlots() ||
         ContainsParameterSlot(residual_);
}

bool MergeJoinPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                          size_t* cursor,
                                          std::vector<Expression>* slots) {
  return left_->InstallParameterSlots(parameters, cursor, slots) &&
         right_->InstallParameterSlots(parameters, cursor, slots) &&
         CollectParameterSlots(&residual_, slots);
}

}  // namespace tinylamb
