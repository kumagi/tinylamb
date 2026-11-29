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

#include "plan/selection_plan.hpp"

#include <cstddef>
#include <ostream>
#include <string>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

const Schema& SelectionPlan::GetSchema() const { return src_->GetSchema(); }

size_t SelectionPlan::AccessRowCount() const { return src_->AccessRowCount(); }

size_t SelectionPlan::EmitRowCount() const { return stats_.Rows(); }

void SelectionPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
    << "Select: [";
  // NOLINTNEXTLINE(readability-braces-around-statements) single statement
  if (exp_) exp_->Dump(o);
  o << "] (estimated rows: " << EmitRowCount() << ")\n";
  DumpChild(o, *src_, indent + 2);
}

std::string SelectionPlan::ToString() const {
  return "Select: [" + (exp_ ? exp_->ToString() : std::string("?")) +
         "] (estimated rows: " + std::to_string(EmitRowCount()) + ")";
}

Expression SelectionPlan::ChildScanPredicate() const {
  if (const auto* scan = dynamic_cast<const IndexScanPlan*>(src_.get())) {
    return scan->ScanPredicate();
  }
  if (const auto* scan = dynamic_cast<const IndexOnlyScanPlan*>(src_.get())) {
    return scan->ScanPredicate();
  }
  return nullptr;
}

bool SelectionPlan::ChildAppliesPredicate() const {
  // Identity is intentional: text rendering does not preserve every piece
  // of expression metadata, including collation and parameter ownership.
  return exp_ && ChildScanPredicate() == exp_;
}

bool SelectionPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(exp_) || src_->ContainsParameterSlots();
}

bool SelectionPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                          size_t* cursor,
                                          std::vector<Expression>* slots) {
  if (ChildAppliesPredicate()) {
    return src_->InstallParameterSlots(parameters, cursor, slots);
  }
  return CollectParameterSlots(&exp_, slots) &&
         src_->InstallParameterSlots(parameters, cursor, slots);
}

}  // namespace tinylamb
