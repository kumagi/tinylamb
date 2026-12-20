/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#ifndef TINYLAMB_PLAN_EMPTY_PLAN_HPP
#define TINYLAMB_PLAN_EMPTY_PLAN_HPP

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

class EmptyPlan final : public PlanBase {
 public:
  explicit EmptyPlan(Plan child);
  EmptyPlan(const EmptyPlan&) = delete;
  EmptyPlan(EmptyPlan&&) = delete;
  EmptyPlan& operator=(const EmptyPlan&) = delete;
  EmptyPlan& operator=(EmptyPlan&&) = delete;
  ~EmptyPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kEmpty;
  }

  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return child_->GetSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override { return 0; }
  [[nodiscard]] size_t EmitRowCount() const override { return 0; }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/) const override {
    return true;
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/,
      const std::vector<std::optional<bool>>& /*nulls_first*/) const override {
    return true;
  }
  [[nodiscard]] bool EnforcesLimit(size_t /*limit_count*/,
                                   size_t /*limit_offset*/) const override {
    return true;
  }
  [[nodiscard]] bool EnforcesDistinct() const override { return true; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_EMPTY_PLAN_HPP
