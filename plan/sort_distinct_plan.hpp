/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#ifndef TINYLAMB_PLAN_SORT_DISTINCT_PLAN_HPP
#define TINYLAMB_PLAN_SORT_DISTINCT_PLAN_HPP

#include <utility>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

class SortDistinctPlan final : public PlanBase {
 public:
  explicit SortDistinctPlan(Plan child);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSortDistinct;
  }
  Executor EmitExecutor(TransactionContext& ctx) const override;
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
      const std::vector<bool>& ascending) const override {
    return child_->IsOrderedBy(expressions, ascending);
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    return child_->IsOrderedBy(expressions, ascending, nulls_first);
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] Collation OrderCollation() const override {
    return child_->OrderCollation();
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return child_->OrderIsMeasured();
  }
  [[nodiscard]] bool EnforcesDistinct() const override { return true; }
  // DISTINCT only removes duplicate rows, so a zero-offset limit the child
  // already enforces still bounds this node's output; a non-zero offset is
  // applied before deduplication and does not enforce an outer offset.
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return limit_offset == 0 && child_->EnforcesLimit(limit_count, 0);
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_SORT_DISTINCT_PLAN_HPP
