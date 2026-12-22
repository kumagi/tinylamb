/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SAMPLE_PLAN_HPP
#define TINYLAMB_PLAN_SAMPLE_PLAN_HPP

#include <cstddef>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/table_sample_spec.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SamplePlan final : public PlanBase {
 public:
  SamplePlan(Plan child, TableSampleSpec spec);
  SamplePlan(const SamplePlan&) = delete;
  SamplePlan(SamplePlan&&) = delete;
  SamplePlan& operator=(const SamplePlan&) = delete;
  SamplePlan& operator=(SamplePlan&&) = delete;
  ~SamplePlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSample;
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
    return output_schema_;
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] static size_t EstimateOutputRows(size_t child_rows,
                                                 const TableSampleSpec& spec);
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override {
    if (spec_.method == TableSampleMethod::kReservoir ||
        spec_.method == TableSampleMethod::kSystem) {
      return false;
    }
    return child_->IsOrderedBy(expressions, ascending);
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    if (spec_.method == TableSampleMethod::kReservoir ||
        spec_.method == TableSampleMethod::kSystem) {
      return false;
    }
    return child_->IsOrderedBy(expressions, ascending, nulls_first);
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    if (spec_.method == TableSampleMethod::kReservoir ||
        spec_.method == TableSampleMethod::kSystem) {
      return Collation::kNone;
    }
    return child_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    if (spec_.method == TableSampleMethod::kReservoir ||
        spec_.method == TableSampleMethod::kSystem) {
      return 0;
    }
    return child_->PinnedOrderSkip(expressions);
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return child_->EnforcesDistinct();
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return spec_.method == TableSampleMethod::kReservoir ||
                   spec_.method == TableSampleMethod::kSystem
               ? Collation::kNone
               : child_->OrderCollation();
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return spec_.method != TableSampleMethod::kReservoir &&
           spec_.method != TableSampleMethod::kSystem &&
           child_->OrderIsMeasured();
  }
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return limit_offset == 0 && child_->EnforcesLimit(limit_count, 0);
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] const TableSampleSpec& Spec() const noexcept { return spec_; }

 private:
  static Schema BuildSchema(const Schema& child, const TableSampleSpec& spec);

  Plan child_;
  TableSampleSpec spec_;
  Schema output_schema_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif
