/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_INCREMENTAL_SORT_PLAN_HPP
#define TINYLAMB_INCREMENTAL_SORT_PLAN_HPP

#include <optional>
#include <string>
#include <vector>

#include "plan/plan.hpp"
#include "plan/sort_plan.hpp"

namespace tinylamb {

class IncrementalSortPlan final : public PlanBase {
 public:
  IncrementalSortPlan(Plan child, std::vector<SortKey> prefix_keys,
                      std::vector<SortKey> suffix_keys,
                      bool prefix_order_proven_by_planner = false);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kIncrementalSort;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return child_->ContainsParameterSlots();
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return child_->InstallParameterSlots(parameters, cursor, slots);
  }
  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return child_->GetStats();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return child_->GetSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override {
    return child_->EmitRowCount();
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool EnforcesDistinct() const override {
    return child_->EnforcesDistinct();
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ != nullptr ? std::vector<const PlanBase*>{child_.get()}
                             : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (child_ != nullptr &&
            (child_->OrderIsMeasured() || child_->DependsOnClusteredOrder()));
  }
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    if (key_index < prefix_keys_.size()) {
      return prefix_keys_[key_index].collation;
    }
    const size_t rem = key_index - prefix_keys_.size();
    return rem < suffix_keys_.size() ? suffix_keys_[rem].collation
                                     : Collation::kNone;
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] const std::vector<SortKey>& PrefixKeys() const {
    return prefix_keys_;
  }
  [[nodiscard]] const std::vector<SortKey>& SuffixKeys() const {
    return suffix_keys_;
  }
  [[nodiscard]] bool PrefixOrderProvenByPlanner() const noexcept {
    return prefix_order_proven_by_planner_;
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  std::vector<SortKey> prefix_keys_;
  std::vector<SortKey> suffix_keys_;
  bool prefix_order_proven_by_planner_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INCREMENTAL_SORT_PLAN_HPP
