/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#ifndef TINYLAMB_PLAN_VALUES_PLAN_HPP
#define TINYLAMB_PLAN_VALUES_PLAN_HPP

#include <memory>
#include <utility>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"

namespace tinylamb {

class ValuesPlan final : public PlanBase {
 public:
  ValuesPlan(Schema schema, std::vector<Row> rows);
  ValuesPlan(Schema schema, std::shared_ptr<const std::vector<Row>> rows);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kValues;
  }
  Executor EmitExecutor(TransactionContext& context) const override;
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override { return Rows().size(); }
  [[nodiscard]] size_t EmitRowCount() const override { return Rows().size(); }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override {
    // No delivered ordering at all: even a NULL-placement-only requirement
    // must not be claimed as satisfied.
    return expressions.empty() && ascending.empty() && nulls_first.empty();
  }
  [[nodiscard]] const std::vector<Row>& Rows() const {
    static const std::vector<Row> kEmpty;
    return rows_ ? *rows_ : kEmpty;
  }
  [[nodiscard]] const std::shared_ptr<const std::vector<Row>>& SharedRows()
      const {
    return rows_;
  }
  [[nodiscard]] bool EnforcesDistinct() const override {
    return Rows().size() <= 1;
  }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Schema schema_;
  std::shared_ptr<const std::vector<Row>> rows_;
  TableStatistics stats_;
};

class DummyScanPlan final : public PlanBase {
 public:
  DummyScanPlan();

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kDummyScan;
  }
  Executor EmitExecutor(TransactionContext& context) const override;
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
  [[nodiscard]] size_t AccessRowCount() const override { return 1; }
  [[nodiscard]] size_t EmitRowCount() const override { return 1; }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/) const override {
    return true;
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/,
      const std::vector<std::optional<bool>>& /*nulls_first*/) const override {
    return true;
  }
  [[nodiscard]] bool EnforcesDistinct() const override { return true; }
  void Dump(std::ostream& output, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  Schema schema_;
  TableStatistics stats_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_VALUES_PLAN_HPP
