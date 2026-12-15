/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "sort_plan.hpp"

#include <cstddef>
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

bool SortPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                           const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool SortPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  return plan_detail::OrderedKeysMatch(keys_, expressions, ascending,
                                       nulls_first);
}

Collation SortPlan::OrderCollation() const {
  return plan_detail::OrderedKeysCollation(keys_);
}

std::string SortPlan::KeysToString() const {
  return plan_detail::FormatOrderKeys(keys_);
}

std::string SortPlan::MemorySuffix() const { return {}; }

void SortPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
         << StrategyName() << ": [" << KeysToString() << "]" << MemorySuffix()
         << "\n";
  DumpChild(output, *child_, indent + 2);
}

std::string SortPlan::ToString() const {
  return StrategyName() + ": [" + KeysToString() + "]" + MemorySuffix();
}

std::string BufferedSortPlan::MemorySuffix() const {
  std::ostringstream output;
  output << " (buffered, budget=" << Memory().memory_budget_bytes
         << "B, rows=" << RowCapacity() << ")";
  return output.str();
}

std::string ExternalMergeSortPlan::MemorySuffix() const {
  std::ostringstream output;
  output << " (spill runs, budget=" << Memory().memory_budget_bytes
         << "B, rows=" << SpillThresholdRows()
         << ", window=" << MergeWindowRows() << ")";
  return output.str();
}

Plan MakeSortPlan(Plan child, std::vector<SortKey> keys, double estimated_rows,
                  const SortMemoryPolicy& memory) {
  if (SortStrategyForRows(estimated_rows, memory) == SortStrategy::kBuffered) {
    return std::make_shared<BufferedSortPlan>(std::move(child), std::move(keys),
                                              memory);
  }
  return std::make_shared<ExternalMergeSortPlan>(std::move(child),
                                                 std::move(keys), memory);
}

bool SortPlan::ContainsParameterSlots() const {
  if (child_->ContainsParameterSlots()) {
    return true;
  }
  return std::ranges::any_of(keys_, [](const SortKey& key) {
    return ContainsParameterSlot(key.expression);
  });
}

bool SortPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                     size_t* cursor,
                                     std::vector<Expression>* slots) {
  if (!child_->InstallParameterSlots(parameters, cursor, slots)) {
    return false;
  }
  for (SortKey& key : keys_) {
    if (!CollectParameterSlots(&key.expression, slots)) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb
