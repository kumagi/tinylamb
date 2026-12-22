/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SET_OPERATION_PLAN_HPP
#define TINYLAMB_PLAN_SET_OPERATION_PLAN_HPP

#include <algorithm>
#include <span>
#include <utility>
#include <vector>

#include "common/set_operation.hpp"
#include "plan/plan.hpp"
#include "plan/sort_plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SetOperationPlan final : public PlanBase {
 public:
  SetOperationPlan(std::vector<Plan> children, SetOperationKind operation)
      : children_(std::move(children)),
        operation_(operation),
        schema_(GenerateSchema()),
        stats_(GenerateStats()) {}
  SetOperationPlan(std::vector<Plan> children, SetOperationKind operation,
                   std::vector<SortKey> order_keys)
      : children_(std::move(children)),
        operation_(operation),
        order_keys_(std::move(order_keys)),
        schema_(GenerateSchema()),
        stats_(GenerateStats()) {}

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kSetOperation;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override;
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  struct BranchCardInput {
    size_t rows{0};
    const TableStatistics* stats{nullptr};
    const Schema* schema{nullptr};
  };
  [[nodiscard]] static size_t EstimateOutputRows(
      SetOperationKind operation, std::span<const BranchCardInput> branches);
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return key_index < order_keys_.size() ? order_keys_[key_index].collation
                                          : Collation::kNone;
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool OrderIsMeasured() const override {
    return !order_keys_.empty() &&
           std::ranges::any_of(children_, [](const Plan& c) {
             return c != nullptr && c->OrderIsMeasured();
           });
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    out.reserve(children_.size());
    for (const Plan& c : children_) {
      if (c != nullptr) {
        out.push_back(c.get());
      }
    }
    return out;
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    if (DependsOnSnapshotProof()) {
      return true;
    }
    for (const Plan& c : children_) {
      if (c != nullptr && (c->DependsOnClusteredOrder() ||
                           (!order_keys_.empty() && c->OrderIsMeasured()))) {
        return true;
      }
    }
    return false;
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;
  [[nodiscard]] const std::vector<Plan>& Children() const { return children_; }
  [[nodiscard]] SetOperationKind Operation() const { return operation_; }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return operation_ == SetOperationKind::kUnion ||
           operation_ == SetOperationKind::kIntersect ||
           operation_ == SetOperationKind::kExcept;
  }
  [[nodiscard]] const std::vector<SortKey>& OrderKeys() const {
    return order_keys_;
  }

 private:
  [[nodiscard]] Schema GenerateSchema() const;
  [[nodiscard]] TableStatistics GenerateStats() const;
  std::vector<Plan> children_;
  SetOperationKind operation_{SetOperationKind::kUnionAll};
  std::vector<SortKey> order_keys_;
  Schema schema_;
  TableStatistics stats_;
};

using UnionAllPlan = SetOperationPlan;

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_SET_OPERATION_PLAN_HPP
