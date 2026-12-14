/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_LIMIT_PLAN_HPP
#define TINYLAMB_LIMIT_PLAN_HPP

#include <cstddef>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

// Physical LIMIT/OFFSET: keeps LIMIT ownership inside the optimizer while the
// query engine's LimitExecutor wrapper remains as the safety net (D6). Above
// an order-delivering scan it degenerates into a Top-K pipeline because the
// executor stack is lazy.
class LimitPlan final : public PlanBase {
 public:
  LimitPlan(Plan src, size_t limit_count, size_t limit_offset,
            size_t prior_offset = 0)
      : src_(std::move(src)),
        limit_count_(limit_count),
        limit_offset_(limit_offset),
        prior_offset_(prior_offset) {}
  LimitPlan(const LimitPlan&) = delete;
  LimitPlan(LimitPlan&&) = delete;
  LimitPlan& operator=(const LimitPlan&) = delete;
  LimitPlan& operator=(LimitPlan&&) = delete;
  ~LimitPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kLimit;
  }
  Executor EmitExecutor(TransactionContext& ctx) const override;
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
    return src_->GetStats();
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
  // A prefix of an ordered stream stays ordered, so the child's order
  // provenance carries through the limit.
  [[nodiscard]] bool OrderIsMeasured() const override {
    return src_->OrderIsMeasured();
  }
  // Row-shaping wrappers preserve the child's order, so they also preserve the
  // collation that order was produced under (a case-insensitive sort under a
  // projection is still a case-insensitive order).
  [[nodiscard]] Collation OrderCollation() const override {
    return src_->OrderCollation();
  }
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return limit_count == limit_count_ && limit_offset >= prior_offset_ &&
           limit_offset - prior_offset_ == limit_offset_;
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    // A limit of exactly one row is trivially distinct; zero (unbounded /
    // OFFSET-only) is not a distinct proof and is handled by the source.
    return limit_count_ == 1;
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
};

}  // namespace tinylamb

#endif  // TINYLAMB_LIMIT_PLAN_HPP
