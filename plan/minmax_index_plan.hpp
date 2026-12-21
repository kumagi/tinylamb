/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_MINMAX_INDEX_PLAN_HPP
#define TINYLAMB_MINMAX_INDEX_PLAN_HPP

#include <cstddef>
#include <string>

#include "expression/aggregate_expression.hpp"
#include "expression/named_expression.hpp"
#include "plan/plan.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class MinMaxIndexPlan final : public PlanBase {
 public:
  MinMaxIndexPlan(Plan child, NamedExpression aggregate, size_t value_slot,
                  bool reverse);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kMinMaxIndex;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return child_ && child_->ContainsParameterSlots();
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return !child_ || child_->InstallParameterSlots(parameters, cursor, slots);
  }
  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return child_->GetStats();
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override { return 1; }
  [[nodiscard]] size_t EmitRowCount() const override { return 1; }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ != nullptr ? std::vector<const PlanBase*>{child_.get()}
                             : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] const NamedExpression& Aggregate() const { return aggregate_; }
  [[nodiscard]] bool Reverse() const { return reverse_; }
  [[nodiscard]] size_t ValueSlot() const { return value_slot_; }
  [[nodiscard]] bool EnforcesDistinct() const override { return true; }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  NamedExpression aggregate_;
  size_t value_slot_;
  bool reverse_;
  Schema schema_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_MINMAX_INDEX_PLAN_HPP
