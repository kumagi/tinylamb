/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_DISTINCT_PLAN_HPP
#define TINYLAMB_PLAN_DISTINCT_PLAN_HPP

#include <utility>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

TableStatistics EstimateDistinctPlanStats(
    const Plan& child, const std::vector<Expression>& distinct_on = {});

class DistinctPlan final : public PlanBase {
 public:
  explicit DistinctPlan(Plan child, std::vector<Expression> distinct_on = {});

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kDistinct;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;
  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return child_->GetSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override { return stats_.Rows(); }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return child_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    return child_->PinnedOrderSkip(expressions);
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return child_->OrderCollation();
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return child_->OrderIsMeasured();
  }
  [[nodiscard]] const std::vector<Expression>& DistinctOn() const {
    return distinct_on_;
  }
  [[nodiscard]] bool HasDistinctOn() const { return !distinct_on_.empty(); }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return distinct_on_.empty();
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  std::vector<Expression> distinct_on_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_DISTINCT_PLAN_HPP
