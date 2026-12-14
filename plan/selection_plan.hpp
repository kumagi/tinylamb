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

#ifndef TINYLAMB_SELECTION_PLAN_HPP
#define TINYLAMB_SELECTION_PLAN_HPP

#include <utility>

#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectionPlan final : public PlanBase {
 public:
  SelectionPlan(Plan src, Expression exp, const TableStatistics& stat)
      : src_(std::move(src)),
        exp_(std::move(exp)),
        stats_(stat.Filter(src_->GetSchema(), exp_)) {}
  SelectionPlan(const SelectionPlan&) = delete;
  SelectionPlan(SelectionPlan&&) = delete;
  SelectionPlan& operator=(const SelectionPlan&) = delete;
  SelectionPlan& operator=(SelectionPlan&&) = delete;
  ~SelectionPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSelection;
  }
  Executor EmitExecutor(TransactionContext& ctx) const override;
  // Preserve logical selectivity while avoiding a repeated scan residual.
  [[nodiscard]] bool ChildAppliesPredicate() const;
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override {
    return src_->ScanSource();
  }
  [[nodiscard]] const Expression& Predicate() const { return exp_; }
  [[nodiscard]] const Plan& Src() const { return src_; }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }

  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override {
    return src_->IsOrderedBy(expressions, ascending);
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    return src_->IsOrderedBy(expressions, ascending, nulls_first);
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return src_->EnforcesDistinct();
  }
  // Row-per-row and order-preserving: the child's order provenance carries.
  [[nodiscard]] bool OrderIsMeasured() const override {
    return src_->OrderIsMeasured();
  }
  // Row-shaping wrappers preserve the child's order, so they also preserve the
  // collation that order was produced under (a case-insensitive sort under a
  // projection is still a case-insensitive order).
  [[nodiscard]] Collation OrderCollation() const override {
    return src_->OrderCollation();
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  [[nodiscard]] Expression ChildScanPredicate() const;
  Plan src_;
  Expression exp_;
  TableStatistics stats_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_SELECTION_PLAN_HPP
