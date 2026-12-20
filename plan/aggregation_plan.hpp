/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_AGGREGATION_PLAN_HPP
#define TINYLAMB_AGGREGATION_PLAN_HPP

#include <cstddef>
#include <cstdint>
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

enum class AggregationStrategy : uint8_t {
  kHash,    // hash table over group keys, unordered
  kSort,    // sorted runs over group keys, then sequential pass
  kStream,  // single pass over already-ordered input
};

inline constexpr size_t kAggregateDefaultMemoryBudgetBytes =
    64UL * 1024UL * 1024UL;
inline constexpr size_t kAggregateEstimatedRowBytes = 64;
inline constexpr size_t kAggregateDefaultSpillPartitions = 32;
inline constexpr size_t kAggregateDefaultMergeWindowRows = 128;

// 0 budget means no shape-level bound (operator follows global budget).
struct AggregateMemoryPolicy {
  size_t memory_budget_bytes{kAggregateDefaultMemoryBudgetBytes};
  size_t spill_partition_count{kAggregateDefaultSpillPartitions};
  size_t merge_window_rows{kAggregateDefaultMergeWindowRows};
  size_t estimated_row_bytes{kAggregateEstimatedRowBytes};
};

[[nodiscard]] inline size_t AggregateGroupCapacity(
    const AggregateMemoryPolicy& memory = AggregateMemoryPolicy{}) {
  return plan_detail::BudgetRowCapacity(memory.memory_budget_bytes,
                                        memory.estimated_row_bytes);
}

[[nodiscard]] inline size_t AggregateSpillPartitionCount(
    const AggregateMemoryPolicy& memory = AggregateMemoryPolicy{}) {
  return std::max<size_t>(1, memory.spill_partition_count);
}

struct AggregatePayload {
  std::vector<NamedExpression> group_keys{};
  std::vector<NamedExpression> aggregates{};
  Expression having{};
  double estimated_groups{1.0};
  AggregateMemoryPolicy memory{};
};

class AggregationPlan : public PlanBase {
 public:
  AggregationPlan(Plan child, std::vector<NamedExpression> aggregates,
                  AggregationStrategy strategy = AggregationStrategy::kHash);
  AggregationPlan(Plan child, AggregatePayload payload,
                  AggregationStrategy strategy);
  AggregationPlan(const AggregationPlan&) = delete;
  AggregationPlan(AggregationPlan&&) = delete;
  AggregationPlan& operator=(const AggregationPlan&) = delete;
  AggregationPlan& operator=(AggregationPlan&&) = delete;
  ~AggregationPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kAggregation;
  }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;
  [[nodiscard]] const Table* ScanSource() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override;
  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool EnforcesDistinct() const override { return true; }
  [[nodiscard]] AggregationStrategy Strategy() const { return strategy_; }
  [[nodiscard]] virtual std::string StrategyName() const;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/) const override {
    return false;
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/,
      const std::vector<std::optional<bool>>& /*nulls_first*/) const override {
    return false;
  }
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override;

  [[nodiscard]] const std::vector<NamedExpression>& GroupKeys() const {
    return group_keys_;
  }
  [[nodiscard]] const std::vector<NamedExpression>& Aggregates() const {
    return aggregates_;
  }
  [[nodiscard]] const Expression& Having() const { return having_; }
  [[nodiscard]] double EstimatedGroups() const { return estimated_groups_; }
  [[nodiscard]] const AggregateMemoryPolicy& Memory() const { return memory_; }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] virtual size_t RowCapacity() const {
    return AggregateGroupCapacity(memory_);
  }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string GroupKeysToString() const;
  [[nodiscard]] virtual std::string MemorySuffix() const;

 protected:
  [[nodiscard]] Schema GenerateSchema() const;
  [[nodiscard]] TableStatistics GenerateOutputStats() const;

  Plan child_;
  std::vector<NamedExpression> group_keys_;
  std::vector<NamedExpression> aggregates_;
  Expression having_{};
  AggregationStrategy strategy_{AggregationStrategy::kHash};
  AggregateMemoryPolicy memory_{};
  // Declaration order matters: schema_/output_stats_ depend on earlier fields.
  double estimated_groups_{1.0};
  Schema schema_;
  TableStatistics output_stats_;
};

class HashAggregatePlan final : public AggregationPlan {
 public:
  HashAggregatePlan(Plan child, AggregatePayload payload)
      : AggregationPlan(std::move(child), std::move(payload),
                        AggregationStrategy::kHash) {}
  HashAggregatePlan(Plan child, std::vector<NamedExpression> aggregates)
      : AggregationPlan(std::move(child), std::move(aggregates),
                        AggregationStrategy::kHash) {}

  [[nodiscard]] std::string StrategyName() const override {
    return "HashAggregate";
  }
  [[nodiscard]] std::string MemorySuffix() const override;
  [[nodiscard]] size_t SpillPartitionCount() const {
    return AggregateSpillPartitionCount(Memory());
  }
};

class SortAggregatePlan final : public AggregationPlan {
 public:
  SortAggregatePlan(Plan child, AggregatePayload payload)
      : AggregationPlan(std::move(child), std::move(payload),
                        AggregationStrategy::kSort) {}
  SortAggregatePlan(Plan child, std::vector<NamedExpression> aggregates)
      : AggregationPlan(std::move(child), std::move(aggregates),
                        AggregationStrategy::kSort) {}

  [[nodiscard]] std::string StrategyName() const override {
    return "SortAggregate";
  }
  [[nodiscard]] std::string MemorySuffix() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] size_t SpillThresholdRows() const { return RowCapacity(); }
  [[nodiscard]] size_t MergeWindowRows() const {
    return Memory().merge_window_rows;
  }
};

class StreamAggregatePlan final : public AggregationPlan {
 public:
  StreamAggregatePlan(Plan child, AggregatePayload payload)
      : AggregationPlan(std::move(child), std::move(payload),
                        AggregationStrategy::kStream) {}
  StreamAggregatePlan(Plan child, std::vector<NamedExpression> aggregates)
      : AggregationPlan(std::move(child), std::move(aggregates),
                        AggregationStrategy::kStream) {}

  [[nodiscard]] std::string StrategyName() const override {
    return "StreamAggregate";
  }
  [[nodiscard]] std::string MemorySuffix() const override;
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return AggregationPlan::DependsOnClusteredOrder() ||
           (RequiresOrderedInput() && child_ != nullptr &&
            child_->OrderIsMeasured());
  }
  [[nodiscard]] size_t RowCapacity() const override { return 1; }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool RequiresOrderedInput() const {
    return !group_keys_.empty();
  }
};

}  // namespace tinylamb

#endif  // TINYLAMB_AGGREGATION_PLAN_HPP
