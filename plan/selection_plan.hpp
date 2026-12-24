/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SELECTION_PLAN_HPP
#define TINYLAMB_SELECTION_PLAN_HPP

#include <mutex>
#include <optional>
#include <utility>

#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectionPlan final : public PlanBase {
 public:
  struct PrecomputedStatsTag {};
  SelectionPlan(Plan src, Expression exp, const TableStatistics& stat)
      : src_(std::move(src)),
        exp_(std::move(exp)),
        stats_(std::in_place, stat.Filter(src_->GetSchema(), exp_)) {}
  SelectionPlan(Plan src, Expression exp, TableStatistics precomputed,
                PrecomputedStatsTag)
      : src_(std::move(src)),
        exp_(std::move(exp)),
        stats_(std::in_place, std::move(precomputed)) {}
  SelectionPlan(Plan src, Expression exp)
      : src_(std::move(src)), exp_(std::move(exp)) {}
  SelectionPlan(const SelectionPlan&) = delete;
  SelectionPlan(SelectionPlan&&) = delete;
  SelectionPlan& operator=(const SelectionPlan&) = delete;
  SelectionPlan& operator=(SelectionPlan&&) = delete;
  ~SelectionPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSelection;
  }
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
  [[nodiscard]] const TableStatistics& GetStats() const override;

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
  [[nodiscard]] bool OrderIsMeasured() const override {
    return src_->OrderIsMeasured();
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return src_ != nullptr ? std::vector<const PlanBase*>{src_.get()}
                           : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (src_ != nullptr && src_->DependsOnClusteredOrder());
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return src_->OrderCollation();
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return src_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    return src_->PinnedOrderSkip(expressions);
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  [[nodiscard]] Expression ChildScanPredicate() const;
  Plan src_;
  Expression exp_;
  mutable std::mutex stats_mu_;
  mutable std::optional<TableStatistics> stats_{};
};

}  // namespace tinylamb
#endif  // TINYLAMB_SELECTION_PLAN_HPP
