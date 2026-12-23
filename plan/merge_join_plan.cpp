/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/merge_join_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <mutex>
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
                             bool right_unique_on_keys,
                             std::vector<bool> key_null_safe,
                             std::vector<bool> key_ascending)
    : left_(RequireChild(std::move(left))),
      right_(RequireChild(std::move(right))),
      left_keys_(std::move(left_keys)),
      right_keys_(std::move(right_keys)),
      kind_(kind),
      residual_(std::move(residual)),
      key_null_safe_(std::move(key_null_safe)),
      key_ascending_(std::move(key_ascending)),
      schema_(plan_detail::BuildJoinOutputSchema(left_->GetSchema(),
                                                 right_->GetSchema(), kind_)),
      left_unique_on_keys_(left_unique_on_keys),
      right_unique_on_keys_(right_unique_on_keys) {
  const bool keys_valid =
      !left_keys_.empty() && left_keys_.size() == right_keys_.size();
  CHECK_MSG(keys_valid, "MergeJoinPlan requires equally-sized non-empty keys");
  if (key_null_safe_.empty()) {
    key_null_safe_.assign(left_keys_.size(), false);
  } else {
    CHECK_MSG(key_null_safe_.size() == left_keys_.size(),
              "MergeJoinPlan key_null_safe must match key count");
  }
  if (key_ascending_.empty()) {
    key_ascending_.assign(left_keys_.size(), true);
  } else {
    CHECK_MSG(key_ascending_.size() == left_keys_.size(),
              "MergeJoinPlan key_ascending must match key count");
  }
  const size_t lr = left_->EmitRowCount();
  const size_t rr = right_->EmitRowCount();
  const size_t m = estimated_rows.value_or(plan_detail::SatMul(lr, rr));
  out_rows_ = EstimatedJoinRowCount(kind_, lr, rr, estimated_rows,
                                    left_matched_rows, right_matched_rows);
  if (IsNullAwareAntiJoinKind(kind_) && right_keys_.size() == 1 && rr > 0 &&
      !residual_) {
    const int roff = right_->GetSchema().Offset(right_keys_[0]);
    const TableStatistics& rst = right_->GetStats();
    if (roff >= 0 && static_cast<size_t>(roff) < rst.Columns() &&
        rst.Column(static_cast<size_t>(roff)).IsMeasured() &&
        rst.Column(static_cast<size_t>(roff)).NullCount() > 0) {
      out_rows_ = 0;
    }
  }
  if (IsLeftOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)) {
    unmatched_left_ = lr - std::min(lr, left_matched_rows.value_or(m));
  }
  if (IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)) {
    unmatched_right_ = rr - std::min(rr, right_matched_rows.value_or(m));
  }
}

const TableStatistics& MergeJoinPlan::GetStats() const {
  std::scoped_lock lock(stats_mu_);
  if (!stats_.has_value()) {
    const plan_detail::JoinedStatsOptions opts{
        .unmatched_left = unmatched_left_,
        .unmatched_right = unmatched_right_,
        .left_unique_on_keys = left_unique_on_keys_,
        .right_unique_on_keys = right_unique_on_keys_,
    };
    stats_.emplace(plan_detail::JoinedStats(
        left_->GetStats(), left_->GetSchema(), right_->GetStats(),
        right_->GetSchema(), kind_, out_rows_, left_keys_, right_keys_, opts));
  }
  return *stats_;
}

size_t MergeJoinPlan::AccessRowCount() const {
  return plan_detail::SatAdd(left_->AccessRowCount(), right_->AccessRowCount());
}

size_t MergeJoinPlan::EmitRowCount() const { return out_rows_; }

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
        ascending[i] != IsKeyAscending(i)) {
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
  if (std::ranges::any_of(key_ascending_, [](bool a) { return !a; })) {
    if (std::ranges::all_of(key_ascending_, [](bool a) { return !a; })) {
      s += ", desc";
    } else {
      s += ", dirs=[";
      for (size_t i = 0; i < key_ascending_.size(); ++i) {
        if (i > 0) {
          s += ",";
        }
        s += key_ascending_[i] ? "ASC" : "DESC";
      }
      s += "]";
    }
  }
  if (std::ranges::any_of(key_null_safe_, [](bool ns) { return ns; })) {
    s += ", null_safe";
  }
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
