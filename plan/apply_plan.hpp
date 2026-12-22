/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_APPLY_PLAN_HPP
#define TINYLAMB_PLAN_APPLY_PLAN_HPP

#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "common/join_kind.hpp"
#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class SelectStatement;

class ApplyPlan final : public PlanBase {
 public:
  ApplyPlan(Plan child, std::shared_ptr<const SelectStatement> inner_query,
            std::string alias, Expression predicate,
            JoinKind kind = JoinKind::kInner, Schema schema = Schema{});

  ApplyPlan(Plan child, Plan inner_child, Expression predicate,
            JoinKind kind = JoinKind::kInner, Schema schema = Schema{});

  ApplyPlan(Plan child, Plan inner_child,
            std::shared_ptr<const SelectStatement> inner_query,
            std::string alias, Expression predicate,
            JoinKind kind = JoinKind::kInner, Schema schema = Schema{});

  ApplyPlan(const ApplyPlan&) = delete;
  ApplyPlan(ApplyPlan&&) = delete;
  ApplyPlan& operator=(const ApplyPlan&) = delete;
  ApplyPlan& operator=(ApplyPlan&&) = delete;
  ~ApplyPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kApply;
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
      size_t outer_rows, JoinKind kind, std::optional<size_t> inner_rows,
      bool inner_measured, const SelectStatement* inner_query,
      bool has_predicate);
  [[nodiscard]] static constexpr size_t RowsPerOuterRowEstimate(JoinKind kind) {
    return (kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
            kind == JoinKind::kNullAwareAnti || kind == JoinKind::kMark ||
            kind == JoinKind::kSingle)
               ? 1
               : 10;
  }
  [[nodiscard]] const Plan& Child() const { return child_; }
  [[nodiscard]] const Plan& InnerChild() const { return inner_child_; }
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    if (child_) {
      out.push_back(child_.get());
    }
    if (inner_child_) {
      out.push_back(inner_child_.get());
    }
    return out;
  }
  [[nodiscard]] const std::shared_ptr<const SelectStatement>& InnerQuery()
      const {
    return inner_query_;
  }
  [[nodiscard]] const std::string& Alias() const { return alias_; }
  [[nodiscard]] const Expression& Predicate() const { return predicate_; }
  [[nodiscard]] JoinKind Kind() const { return kind_; }

  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Plan child_;
  Plan inner_child_{nullptr};
  std::shared_ptr<const SelectStatement> inner_query_{nullptr};
  std::string alias_;
  Expression predicate_;
  JoinKind kind_{JoinKind::kInner};
  Schema schema_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_APPLY_PLAN_HPP
