/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "topn_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"

namespace tinylamb {

size_t TopNPlan::EmitRowCount() const {
  if (limit_.has_value() && *limit_ == 0) {
    return 0;
  }
  const size_t input = child_->EmitRowCount();
  if (input <= offset_) {
    return 0;
  }
  const size_t remaining = input - offset_;
  return (!limit_.has_value() || with_ties_) ? remaining
                                             : std::min(remaining, *limit_);
}

bool TopNPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                           const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool TopNPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  return plan_detail::OrderedKeysMatch(keys_, expressions, ascending,
                                       nulls_first);
}

Collation TopNPlan::OrderCollation() const {
  return plan_detail::OrderedKeysCollation(keys_);
}

void TopNPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(std::max(indent, 0))) << ToString()
         << "\n";
  DumpChild(output, *child_, indent + 2);
}

std::string TopNPlan::ToString() const {
  return "TopN (limit=" +
         (limit_.has_value() ? std::to_string(*limit_) : "unlimited") +
         ", offset=" + std::to_string(offset_) +
         (with_ties_ ? ", with ties" : "") + ") [" +
         plan_detail::FormatOrderKeys(keys_) + "]";
}

bool TopNPlan::ContainsParameterSlots() const {
  if (child_->ContainsParameterSlots()) {
    return true;
  }
  return std::ranges::any_of(keys_, [](const TopNKey& key) {
    return ContainsParameterSlot(key.expression);
  });
}

bool TopNPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                     size_t* cursor,
                                     std::vector<Expression>* slots) {
  if (!child_->InstallParameterSlots(parameters, cursor, slots)) {
    return false;
  }
  for (TopNKey& key : keys_) {
    if (!CollectParameterSlots(&key.expression, slots)) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb
