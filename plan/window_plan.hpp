/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_WINDOW_PLAN_HPP
#define TINYLAMB_WINDOW_PLAN_HPP

#include <algorithm>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "expression/named_expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class ExecutorBase;

inline constexpr size_t kWindowDefaultMemoryBudgetBytes =
    64UL * 1024UL * 1024UL;
inline constexpr size_t kWindowEstimatedRowBytes = 64;
inline constexpr size_t kWindowDefaultSpillPartitions = 8;

// 0 budget means buffered-only (preserves child ordering).
struct WindowMemoryPolicy {
  size_t memory_budget_bytes{0};
  size_t spill_partition_count{kWindowDefaultSpillPartitions};
  size_t estimated_row_bytes{kWindowEstimatedRowBytes};
};

[[nodiscard]] inline size_t WindowRowCapacity(
    const WindowMemoryPolicy& memory = WindowMemoryPolicy{}) {
  return plan_detail::BudgetRowCapacity(memory.memory_budget_bytes,
                                        memory.estimated_row_bytes);
}

[[nodiscard]] inline WindowMemoryPolicy WindowPolicyForRows(
    double rows, size_t budget_bytes = kWindowDefaultMemoryBudgetBytes,
    size_t row_bytes = kWindowEstimatedRowBytes) {
  WindowMemoryPolicy policy;
  policy.memory_budget_bytes = budget_bytes;
  policy.estimated_row_bytes = std::max<size_t>(1, row_bytes);
  if (!(rows > static_cast<double>(WindowRowCapacity(policy)))) {
    policy.memory_budget_bytes = 0;
  }
  return policy;
}

class WindowPlan final : public PlanBase {
 public:
  WindowPlan(Plan child, std::vector<NamedExpression> window_outputs)
      : WindowPlan(std::move(child), std::move(window_outputs),
                   WindowMemoryPolicy{}) {}
  WindowPlan(Plan child, std::vector<NamedExpression> window_outputs,
             WindowMemoryPolicy memory,
             std::optional<size_t> ranking_limit = std::nullopt,
             std::optional<size_t> ranking_limit_slot = std::nullopt);

  WindowPlan(const WindowPlan&) = delete;
  WindowPlan(WindowPlan&&) = delete;
  WindowPlan& operator=(const WindowPlan&) = delete;
  WindowPlan& operator=(WindowPlan&&) = delete;
  ~WindowPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kWindow;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_ != nullptr ? child_->AccessRowCount() : 0;
  }
  [[nodiscard]] size_t EmitRowCount() const override { return stats_.Rows(); }
  [[nodiscard]] static size_t EstimateOutputRows(
      size_t in_rows, const TableStatistics* child_stats,
      const Schema* child_schema,
      const std::vector<NamedExpression>& window_outputs,
      std::optional<size_t> ranking_limit);
  // Spill-capable windows emit one spill partition at a time (unordered).
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    if (SpillCapable() || child_ == nullptr) {
      return Collation::kNone;
    }
    return child_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    if (SpillCapable() || child_ == nullptr) {
      return 0;
    }
    return child_->PinnedOrderSkip(expressions);
  }
  [[nodiscard]] const Plan& GetSource() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] Collation OrderCollation() const override {
    if (SpillCapable() || child_ == nullptr) {
      return Collation::kNone;
    }
    return child_->OrderCollation();
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return !SpillCapable() && child_ != nullptr && child_->OrderIsMeasured();
  }
  [[nodiscard]] const std::vector<NamedExpression>& WindowOutputs() const {
    return window_outputs_;
  }
  [[nodiscard]] const WindowMemoryPolicy& Memory() const { return memory_; }
  [[nodiscard]] std::optional<size_t> RankingLimit() const {
    return ranking_limit_;
  }
  [[nodiscard]] std::optional<size_t> RankingLimitSlot() const {
    return ranking_limit_slot_;
  }
  [[nodiscard]] bool SpillCapable() const {
    return memory_.memory_budget_bytes != 0 && CallsShareOnePartitionKey();
  }
  [[nodiscard]] bool CallsShareOnePartitionKey() const;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  std::vector<NamedExpression> window_outputs_;
  Schema schema_;
  TableStatistics stats_;
  WindowMemoryPolicy memory_;
  std::optional<size_t> ranking_limit_{std::nullopt};
  std::optional<size_t> ranking_limit_slot_{std::nullopt};
};

}  // namespace tinylamb

#endif  // TINYLAMB_WINDOW_PLAN_HPP
