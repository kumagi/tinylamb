/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_UNNEST_PLAN_HPP
#define TINYLAMB_PLAN_UNNEST_PLAN_HPP

#include <limits>
#include <memory>
#include <string>
#include <utility>

#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class UnnestPlan final : public PlanBase {
 public:
  UnnestPlan(Plan child, Expression unnest_expr, std::string alias,
             std::string offset_alias, Schema schema, bool left_outer = false);

  UnnestPlan(const UnnestPlan&) = delete;
  UnnestPlan(UnnestPlan&&) = delete;
  UnnestPlan& operator=(const UnnestPlan&) = delete;
  UnnestPlan& operator=(UnnestPlan&&) = delete;
  ~UnnestPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kUnnest;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return (child_ && child_->ContainsParameterSlots()) ||
           ContainsParameterSlot(unnest_expr_);
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    if (child_ && !child_->InstallParameterSlots(parameters, cursor, slots)) {
      return false;
    }
    static_cast<void>(parameters);
    static_cast<void>(cursor);
    return !unnest_expr_ || CollectParameterSlots(&unnest_expr_, slots);
  }

  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_ ? child_->AccessRowCount() : 1;
  }
  [[nodiscard]] size_t EmitRowCount() const override { return stats_.Rows(); }
  [[nodiscard]] static size_t EstimateOutputRows(
      size_t child_rows, const TableStatistics* child_stats,
      const Schema* child_schema, const Expression& unnest_expr,
      bool left_outer);
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] const Expression& UnnestExpr() const noexcept {
    return unnest_expr_;
  }
  [[nodiscard]] const std::string& Alias() const { return alias_; }
  [[nodiscard]] const std::string& OffsetAlias() const noexcept {
    return offset_alias_;
  }
  [[nodiscard]] const Schema& UnnestSection() const { return unnest_section_; }
  [[nodiscard]] bool LeftOuter() const noexcept { return left_outer_; }

  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  Expression unnest_expr_;
  std::string alias_;
  std::string offset_alias_;
  Schema unnest_section_;
  Schema schema_;
  TableStatistics stats_;
  bool left_outer_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_UNNEST_PLAN_HPP
