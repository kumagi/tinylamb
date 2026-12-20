/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_INDEX_SKIP_SCAN_PLAN_HPP
#define TINYLAMB_PLAN_INDEX_SKIP_SCAN_PLAN_HPP

#include <memory>
#include <ostream>

#include "plan/plan.hpp"

namespace tinylamb {

class IndexSkipScanPlan final : public PlanBase {
 public:
  explicit IndexSkipScanPlan(Plan inner) : inner_(std::move(inner)) {}
  IndexSkipScanPlan(const IndexSkipScanPlan&) = delete;
  IndexSkipScanPlan(IndexSkipScanPlan&&) = delete;
  IndexSkipScanPlan& operator=(const IndexSkipScanPlan&) = delete;
  IndexSkipScanPlan& operator=(IndexSkipScanPlan&&) = delete;
  ~IndexSkipScanPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kIndexSkipScan;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return inner_->ContainsParameterSlots();
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return inner_->InstallParameterSlots(parameters, cursor, slots);
  }
  [[nodiscard]] const Table* ScanSource() const override {
    return inner_->ScanSource();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return inner_->GetSchema();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return inner_->GetStats();
  }
  [[nodiscard]] const Plan& GetSource() const { return inner_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return inner_ ? std::vector<const PlanBase*>{inner_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return inner_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override {
    return inner_->EmitRowCount();
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override {
    return inner_->IsOrderedBy(expressions, ascending);
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    return inner_->IsOrderedBy(expressions, ascending, nulls_first);
  }
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return inner_->EnforcesLimit(limit_count, limit_offset);
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return inner_->EnforcesDistinct();
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return inner_->OrderCollation();
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return inner_->OrderIsMeasured();
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan inner_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_INDEX_SKIP_SCAN_PLAN_HPP
