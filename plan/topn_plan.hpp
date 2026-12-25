/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_TOPN_PLAN_HPP
#define TINYLAMB_PLAN_TOPN_PLAN_HPP

#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

struct TopNKey {
  Expression expression;
  bool ascending{true};
  std::optional<bool> nulls_first;
  // Collation the key's comparison runs under (see SortKey::collation): the
  // heap keeps the rows the equivalent sort would have kept.
  Collation collation{Collation::kNone};
};

class TopNPlan final : public PlanBase {
 public:
  TopNPlan(Plan child, std::vector<TopNKey> keys, std::optional<size_t> limit,
           size_t offset, bool with_ties = false, size_t prior_offset = 0);
  // On TopNPlan, size_t{0} represents explicit LIMIT 0 (not unlimited).
  TopNPlan(Plan child, std::vector<TopNKey> keys, size_t limit, size_t offset,
           bool with_ties = false, size_t prior_offset = 0)
      : TopNPlan(std::move(child), std::move(keys),
                 std::optional<size_t>(limit), offset, with_ties,
                 prior_offset) {}

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kTopN;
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
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] static size_t EstimateOutputRows(
      size_t in_rows, const TableStatistics* child_stats,
      const Schema* child_schema, std::span<const Expression> key_exprs,
      std::optional<size_t> limit, size_t offset, bool with_ties);
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool EnforcesLimit(std::optional<size_t> limit,
                                   size_t offset) const {
    return !with_ties_ && limit == limit_ && offset >= prior_offset_ &&
           offset - prior_offset_ == offset_;
  }
  [[nodiscard]] bool EnforcesLimit(size_t limit, size_t offset) const override {
    return EnforcesLimit(std::optional<size_t>(limit), offset);
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return (!with_ties_ && limit_.has_value() && *limit_ <= 1) ||
           child_->EnforcesDistinct();
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ != nullptr ? std::vector<const PlanBase*>{child_.get()}
                             : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (child_ != nullptr && child_->DependsOnClusteredOrder());
  }
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return key_index < keys_.size() ? keys_[key_index].collation
                                    : Collation::kNone;
  }
  [[nodiscard]] const std::vector<TopNKey>& Keys() const { return keys_; }
  [[nodiscard]] size_t Limit() const { return limit_.value_or(0); }
  [[nodiscard]] std::optional<size_t> LimitOpt() const { return limit_; }
  [[nodiscard]] size_t Offset() const { return offset_; }
  [[nodiscard]] bool WithTies() const { return with_ties_; }
  [[nodiscard]] size_t PriorOffset() const { return prior_offset_; }
  void SetExplainLabel(std::string label) { explain_label_ = std::move(label); }
  [[nodiscard]] const std::string& ExplainLabel() const noexcept {
    return explain_label_;
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  std::vector<TopNKey> keys_;
  std::optional<size_t> limit_{std::nullopt};
  size_t offset_{0};
  bool with_ties_{false};
  size_t prior_offset_{0};
  std::string explain_label_{};
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_TOPN_PLAN_HPP
