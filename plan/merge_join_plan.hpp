/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_MERGE_JOIN_PLAN_HPP
#define TINYLAMB_MERGE_JOIN_PLAN_HPP

#include <cstddef>
#include <mutex>
#include <optional>

#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class MergeJoinPlan final : public PlanBase {
 public:
  MergeJoinPlan(Plan left, std::vector<ColumnName> left_keys, Plan right,
                std::vector<ColumnName> right_keys, JoinKind kind = JoinKind{},
                Expression residual = Expression(),
                std::optional<size_t> estimated_rows = std::nullopt,
                std::optional<size_t> left_matched_rows = std::nullopt,
                std::optional<size_t> right_matched_rows = std::nullopt,
                bool left_unique_on_keys = false,
                bool right_unique_on_keys = false,
                std::vector<bool> key_null_safe = {},
                std::vector<bool> key_ascending = {});

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kMergeJoin;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] const TableStatistics& GetStats() const override;
  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollation() const override {
    return IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)
               ? Collation::kNone
               : left_->OrderCollation();
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)
               ? Collation::kNone
               : left_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    return IsRightOuterJoinKind(kind_) || IsFullOuterJoinKind(kind_)
               ? 0
               : left_->PinnedOrderSkip(expressions);
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    if (left_ != nullptr) {
      out.push_back(left_.get());
    }
    if (right_ != nullptr) {
      out.push_back(right_.get());
    }
    return out;
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return (left_ != nullptr && left_->OrderIsMeasured()) ||
           (right_ != nullptr && right_->OrderIsMeasured());
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (left_ != nullptr &&
            (left_->OrderIsMeasured() || left_->DependsOnClusteredOrder())) ||
           (right_ != nullptr &&
            (right_->OrderIsMeasured() || right_->DependsOnClusteredOrder()));
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

  [[nodiscard]] const Plan& Left() const { return left_; }
  [[nodiscard]] const Plan& Right() const { return right_; }
  [[nodiscard]] const std::vector<ColumnName>& LeftKeys() const {
    return left_keys_;
  }
  [[nodiscard]] const std::vector<ColumnName>& RightKeys() const {
    return right_keys_;
  }
  [[nodiscard]] JoinKind Kind() const { return kind_; }
  [[nodiscard]] const Expression& Residual() const { return residual_; }
  [[nodiscard]] const std::vector<bool>& KeyNullSafe() const {
    return key_null_safe_;
  }
  [[nodiscard]] const std::vector<bool>& KeyAscending() const {
    return key_ascending_;
  }
  [[nodiscard]] bool IsKeyAscending(size_t i) const {
    return i >= key_ascending_.size() || key_ascending_[i];
  }

 private:
  Plan left_;
  Plan right_;
  std::vector<ColumnName> left_keys_;
  std::vector<ColumnName> right_keys_;
  JoinKind kind_{};
  Expression residual_{};
  std::vector<bool> key_null_safe_;
  std::vector<bool> key_ascending_;
  Schema schema_;
  size_t out_rows_{0};
  std::optional<size_t> unmatched_left_{};
  std::optional<size_t> unmatched_right_{};
  bool left_unique_on_keys_{false};
  bool right_unique_on_keys_{false};
  mutable std::mutex stats_mu_;
  mutable std::optional<TableStatistics> stats_{};
};

}  // namespace tinylamb

#endif  // TINYLAMB_MERGE_JOIN_PLAN_HPP
