/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_RECURSIVE_CTE_PLAN_HPP
#define TINYLAMB_PLAN_RECURSIVE_CTE_PLAN_HPP

#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "expression/statement.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class RecursiveCtePlan final : public PlanBase {
 public:
  RecursiveCtePlan(Plan child, std::string cte_name,
                   std::shared_ptr<const SelectStatement> body,
                   std::optional<RecursiveDepthSpec> depth_spec = std::nullopt,
                   Schema schema = Schema{});

  RecursiveCtePlan(Plan child, Plan recursive_child, std::string cte_name,
                   std::shared_ptr<const SelectStatement> body,
                   std::optional<RecursiveDepthSpec> depth_spec = std::nullopt,
                   Schema schema = Schema{});

  RecursiveCtePlan(const RecursiveCtePlan&) = delete;
  RecursiveCtePlan(RecursiveCtePlan&&) = delete;
  RecursiveCtePlan& operator=(const RecursiveCtePlan&) = delete;
  RecursiveCtePlan& operator=(RecursiveCtePlan&&) = delete;
  ~RecursiveCtePlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kRecursiveCte;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override {
    return (child_ && child_->ContainsParameterSlots()) ||
           (recursive_child_ && recursive_child_->ContainsParameterSlots());
  }
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override {
    return (!child_ ||
            child_->InstallParameterSlots(parameters, cursor, slots)) &&
           (!recursive_child_ ||
            recursive_child_->InstallParameterSlots(parameters, cursor, slots));
  }

  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override {
    return child_ ? child_->AccessRowCount() : 1;
  }
  [[nodiscard]] size_t EmitRowCount() const override {
    constexpr size_t kRecursionEstimate = 10;
    constexpr size_t kMaxRows = std::numeric_limits<size_t>::max();
    const size_t anchor_rows = child_ ? child_->EmitRowCount() : 1;
    return anchor_rows > kMaxRows / kRecursionEstimate
               ? kMaxRows
               : anchor_rows * kRecursionEstimate;
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] const Plan& RecursiveChild() const { return recursive_child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    if (child_) {
      out.push_back(child_.get());
    }
    if (recursive_child_) {
      out.push_back(recursive_child_.get());
    }
    return out;
  }
  [[nodiscard]] const std::string& CteName() const { return cte_name_; }
  [[nodiscard]] const std::shared_ptr<const SelectStatement>& Body() const {
    return body_;
  }
  [[nodiscard]] const std::optional<RecursiveDepthSpec>& DepthSpec() const {
    return depth_spec_;
  }

  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  Plan recursive_child_{nullptr};
  std::string cte_name_;
  std::shared_ptr<const SelectStatement> body_;
  std::optional<RecursiveDepthSpec> depth_spec_;
  Schema schema_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_RECURSIVE_CTE_PLAN_HPP
