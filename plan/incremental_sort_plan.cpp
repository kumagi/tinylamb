/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/incremental_sort_plan.hpp"

#include <cstddef>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "plan/plan.hpp"
#include "plan/sort_plan.hpp"

namespace tinylamb {

Collation IncrementalSortPlan::OrderCollation() const {
  return ResolveCollation(plan_detail::OrderedKeysCollation(prefix_keys_),
                          plan_detail::OrderedKeysCollation(suffix_keys_));
}

IncrementalSortPlan::IncrementalSortPlan(Plan child,
                                         std::vector<SortKey> prefix_keys,
                                         std::vector<SortKey> suffix_keys,
                                         bool prefix_order_proven_by_planner)
    : child_(std::move(child)),
      prefix_keys_(std::move(prefix_keys)),
      suffix_keys_(std::move(suffix_keys)),
      prefix_order_proven_by_planner_(prefix_order_proven_by_planner) {}

bool IncrementalSortPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool IncrementalSortPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.size() != ascending.size() ||
      expressions.size() > prefix_keys_.size() + suffix_keys_.size()) {
    return false;
  }
  size_t offset = 0;
  for (const std::vector<SortKey>* key : {&prefix_keys_, &suffix_keys_}) {
    for (const SortKey& sort_key : *key) {
      if (offset >= expressions.size()) {
        return true;
      }
      if (!plan_detail::OrderedKeyMatchesAt(
              sort_key, expressions[offset], ascending[offset],
              offset < nulls_first.size() ? nulls_first[offset]
                                          : std::nullopt)) {
        return false;
      }
      ++offset;
    }
  }
  return true;
}

void IncrementalSortPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << ToString() << "\n";
  DumpChild(output, *child_, indent + 2);
}

std::string IncrementalSortPlan::ToString() const {
  std::string result = "IncrementalSort";
  auto append_keys = [&](std::string_view label, const auto& keys) {
    result += " " + std::string(label) + "=";
    for (size_t i = 0; i < keys.size(); ++i) {
      if (i != 0) {
        result += ",";
      }
      result += keys[i].expression ? keys[i].expression->ToString() : "<null>";
      result += keys[i].ascending ? " ASC" : " DESC";
      if (keys[i].nulls_first.has_value()) {
        result += *keys[i].nulls_first ? " NULLS FIRST" : " NULLS LAST";
      }
      if (keys[i].collation == Collation::kCaseInsensitive) {
        result += " COLLATE und:ci";
      }
    }
  };
  if (!prefix_keys_.empty()) {
    append_keys("presorted", prefix_keys_);
  }
  if (!suffix_keys_.empty()) {
    append_keys("sorting", suffix_keys_);
  }
  return result;
}

}  // namespace tinylamb
