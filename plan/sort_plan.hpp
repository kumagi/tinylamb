/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#ifndef TINYLAMB_PLAN_SORT_PLAN_HPP
#define TINYLAMB_PLAN_SORT_PLAN_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "plan/plan.hpp"

namespace tinylamb {

struct SortKey {
  Expression expression;
  bool ascending{true};
  std::optional<bool> nulls_first;
  // Collation the key's comparison runs under, resolved from the key
  // expression (COLLATE(...)) by the implementation rules. kNone is the
  // engine default (binary byte order); a case-insensitive key folds its
  // text before the sort encoder writes the memcomparable form.
  Collation collation{Collation::kNone};
};

enum class SortStrategy : uint8_t { kBuffered, kExternalMerge };

inline constexpr size_t kSortDefaultMemoryBudgetBytes = 64UL * 1024UL * 1024UL;
inline constexpr size_t kSortDefaultMergeWindowRows = 128;
inline constexpr size_t kSortEstimatedRowBytes = 64;

// 0 budget means no shape-level bound (operator follows global budget).
struct SortMemoryPolicy {
  size_t memory_budget_bytes{kSortDefaultMemoryBudgetBytes};
  size_t merge_window_rows{kSortDefaultMergeWindowRows};
  size_t estimated_row_bytes{kSortEstimatedRowBytes};
};

[[nodiscard]] inline size_t SortRowCapacity(
    const SortMemoryPolicy& memory = SortMemoryPolicy{}) {
  return plan_detail::BudgetRowCapacity(memory.memory_budget_bytes,
                                        memory.estimated_row_bytes);
}

[[nodiscard]] inline SortStrategy SortStrategyForRows(
    double estimated_rows,
    const SortMemoryPolicy& memory = SortMemoryPolicy{}) {
  // NaN stays buffered rather than spilling by accident.
  return estimated_rows > static_cast<double>(SortRowCapacity(memory))
             ? SortStrategy::kExternalMerge
             : SortStrategy::kBuffered;
}

class SortPlan : public PlanBase {
 public:
  SortPlan(Plan child, std::vector<SortKey> keys)
      : child_(std::move(child)), keys_(std::move(keys)) {}
  SortPlan(Plan child, std::vector<SortKey> keys, SortMemoryPolicy memory)
      : child_(std::move(child)), keys_(std::move(keys)), memory_(memory) {}
  SortPlan(const SortPlan&) = delete;
  SortPlan(SortPlan&&) = delete;
  SortPlan& operator=(const SortPlan&) = delete;
  SortPlan& operator=(SortPlan&&) = delete;
  ~SortPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSort;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return child_->GetStats();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return child_->GetSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override {
    return child_->EmitRowCount();
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool EnforcesDistinct() const override {
    return child_->EnforcesDistinct();
  }

  [[nodiscard]] virtual SortStrategy Strategy() const {
    return SortStrategy::kBuffered;
  }
  [[nodiscard]] virtual std::string StrategyName() const { return "Sort"; }
  [[nodiscard]] const SortMemoryPolicy& Memory() const { return memory_; }
  [[nodiscard]] size_t RowCapacity() const { return SortRowCapacity(memory_); }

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
  [[nodiscard]] const std::vector<SortKey>& Keys() const { return keys_; }
  [[nodiscard]] const Plan& Child() const { return child_; }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;
  [[nodiscard]] std::string KeysToString() const;
  [[nodiscard]] virtual std::string MemorySuffix() const;

 private:
  Plan child_;
  std::vector<SortKey> keys_;
  SortMemoryPolicy memory_{};
};

class BufferedSortPlan final : public SortPlan {
 public:
  BufferedSortPlan(Plan child, std::vector<SortKey> keys,
                   SortMemoryPolicy memory = SortMemoryPolicy{})
      : SortPlan(std::move(child), std::move(keys), memory) {}

  [[nodiscard]] SortStrategy Strategy() const override {
    return SortStrategy::kBuffered;
  }
  [[nodiscard]] std::string StrategyName() const override {
    return "BufferedSort";
  }
  [[nodiscard]] std::string MemorySuffix() const override;
};

class ExternalMergeSortPlan final : public SortPlan {
 public:
  ExternalMergeSortPlan(Plan child, std::vector<SortKey> keys,
                        SortMemoryPolicy memory = SortMemoryPolicy{})
      : SortPlan(std::move(child), std::move(keys), memory) {}

  [[nodiscard]] SortStrategy Strategy() const override {
    return SortStrategy::kExternalMerge;
  }
  [[nodiscard]] std::string StrategyName() const override {
    return "ExternalMergeSort";
  }
  [[nodiscard]] std::string MemorySuffix() const override;
  [[nodiscard]] size_t SpillThresholdRows() const { return RowCapacity(); }
  [[nodiscard]] size_t MergeWindowRows() const {
    return Memory().merge_window_rows;
  }
};

[[nodiscard]] Plan MakeSortPlan(
    Plan child, std::vector<SortKey> keys, double estimated_rows,
    const SortMemoryPolicy& memory = SortMemoryPolicy{});

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_SORT_PLAN_HPP
