/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PROJECTION_PLAN_HPP
#define TINYLAMB_PROJECTION_PLAN_HPP

#include <memory>
#include <vector>

#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

class ProjectionPlan : public PlanBase {
 public:
  ProjectionPlan(Plan src, std::vector<NamedExpression> project_columns);
  ProjectionPlan(Plan src, const std::vector<ColumnName>& project_columns);
  ProjectionPlan(const ProjectionPlan&) = delete;
  ProjectionPlan(ProjectionPlan&&) = delete;
  ProjectionPlan& operator=(const ProjectionPlan&) = delete;
  ProjectionPlan& operator=(ProjectionPlan&&) = delete;
  ~ProjectionPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kProjection;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override {
    return src_->ScanSource();
  }
  [[nodiscard]] const Plan& GetSource() const { return src_; }
  [[nodiscard]] const std::vector<NamedExpression>& Columns() const {
    return columns_;
  }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }

  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] bool EnforcesLimit(size_t limit_count,
                                   size_t limit_offset) const override {
    return src_->EnforcesLimit(limit_count, limit_offset);
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return src_->OrderIsMeasured();
  }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return src_ != nullptr ? std::vector<const PlanBase*>{src_.get()}
                           : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (src_ != nullptr && src_->DependsOnClusteredOrder());
  }
  [[nodiscard]] Collation OrderCollation() const override {
    return src_->OrderCollation();
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return src_->OrderCollationAt(key_index);
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  [[nodiscard]] Schema CalcSchema() const;

  Plan src_;
  std::vector<NamedExpression> columns_;
  Schema output_schema_;
  TableStatistics stats_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_PROJECTION_PLAN_HPP
