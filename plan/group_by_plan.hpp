/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_GROUP_BY_PLAN_HPP
#define TINYLAMB_GROUP_BY_PLAN_HPP

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectStatement;

class GroupByPlan final : public PlanBase {
 public:
  GroupByPlan(Plan child, std::shared_ptr<const SelectStatement> statement,
              Schema output_schema, bool grouped = false,
              std::optional<size_t> finite_limit = std::nullopt)
      : child_(std::move(child)),
        statement_(std::move(statement)),
        output_schema_(std::move(output_schema)),
        grouped_(grouped),
        stats_(plan_detail::MakeSchemaStats(output_schema_, [&] {
          const size_t base = grouped_ ? child_->EmitRowCount() : 1;
          return finite_limit ? std::min(base, *finite_limit) : base;
        }())) {}
  GroupByPlan(const GroupByPlan&) = delete;
  GroupByPlan(GroupByPlan&&) = delete;
  GroupByPlan& operator=(const GroupByPlan&) = delete;
  GroupByPlan& operator=(GroupByPlan&&) = delete;
  ~GroupByPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kGroupBy;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return child_->ContainsParameterSlots();
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return child_->InstallParameterSlots(parameters, cursor, slots);
  }

  [[nodiscard]] const Table* ScanSource() const override {
    return child_->ScanSource();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return output_schema_;
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_->AccessRowCount();
  }
  [[nodiscard]] size_t EmitRowCount() const override { return stats_.Rows(); }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    return child_ ? std::vector<const PlanBase*>{child_.get()}
                  : std::vector<const PlanBase*>{};
  }
  [[nodiscard]] const std::shared_ptr<const SelectStatement>& Statement()
      const {
    return statement_;
  }
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override {
    return "GroupByFinish";
  }

 private:
  Plan child_;
  std::shared_ptr<const SelectStatement> statement_{};
  Schema output_schema_;
  bool grouped_{false};
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_GROUP_BY_PLAN_HPP
