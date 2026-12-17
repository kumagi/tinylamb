/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "sort_plan.hpp"

#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/projection_plan.hpp"

namespace tinylamb {

bool SortPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                           const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool SortPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (plan_detail::OrderedKeysMatch(keys_, expressions, ascending,
                                    nulls_first)) {
    return true;
  }
  const auto* child_proj =
      child_ ? dynamic_cast<const ProjectionPlan*>(child_.get()) : nullptr;
  if (child_proj == nullptr) {
    return false;
  }
  const Schema& proj_schema = child_proj->GetSchema();
  const auto& proj_cols = child_proj->Columns();
  std::vector<SortKey> expanded = keys_;
  bool any_expanded = false;
  for (SortKey& key : expanded) {
    if (!key.expression || key.expression->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& col = key.expression->AsColumnValue().GetColumnName();
    const int off = proj_schema.Offset(col);
    if (off >= 0 && static_cast<size_t>(off) < proj_cols.size() &&
        proj_cols[static_cast<size_t>(off)].expression != nullptr) {
      key.expression = proj_cols[static_cast<size_t>(off)].expression;
      any_expanded = true;
    }
  }
  return any_expanded && plan_detail::OrderedKeysMatch(expanded, expressions,
                                                       ascending, nulls_first);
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
