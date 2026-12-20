/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_LIMIT_PLAN_HPP
#define TINYLAMB_LIMIT_PLAN_HPP

#include <cstddef>
#include <optional>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

class LimitPlan final : public PlanBase {
 public:
  LimitPlan(Plan src, size_t limit_count, size_t limit_offset,
            size_t prior_offset = 0)
      : src_(std::move(src)),
        limit_count_(limit_count),
        limit_offset_(limit_offset),
        prior_offset_(prior_offset),
        stats_(src_ ? src_->GetStats().ScaleToRows(EmitRowCount())
                    : TableStatistics(Schema("", {}))) {}
  LimitPlan(const LimitPlan&) = delete;
  LimitPlan(LimitPlan&&) = delete;
  LimitPlan& operator=(const LimitPlan&) = delete;
  LimitPlan& operator=(LimitPlan&&) = delete;
  ~LimitPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kLimit;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return src_->ContainsParameterSlots();
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return src_->InstallParameterSlots(parameters, cursor, slots);
  }

  [[nodiscard]] const Table* ScanSource() const override {
    return src_->ScanSource();
  }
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
  [[nodiscard]] bool OrderIsMeasured() const override {
    return src_->OrderIsMeasured();
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (src_ != nullptr &&
            (src_->OrderIsMeasured() || src_->DependsOnClusteredOrder()));
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return src_->OrderCollation();
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return src_->OrderCollationAt(key_index);
  }
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return limit_count == limit_count_ && limit_offset >= prior_offset_ &&
           limit_offset - prior_offset_ == limit_offset_;
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return limit_count_ == 1 || (src_ != nullptr && src_->EnforcesDistinct());
  }
  [[nodiscard]] const Plan& Src() const { return src_; }
  [[nodiscard]] size_t LimitCount() const { return limit_count_; }
  [[nodiscard]] size_t LimitOffset() const { return limit_offset_; }
  [[nodiscard]] size_t PriorOffset() const { return prior_offset_; }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan src_;
  size_t limit_count_;
  size_t limit_offset_;
  size_t prior_offset_{0};
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_LIMIT_PLAN_HPP
