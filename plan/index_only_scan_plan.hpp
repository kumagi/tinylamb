/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_ONLY_SCAN_PLAN_HPP
#define TINYLAMB_INDEX_ONLY_SCAN_PLAN_HPP

#include <cstddef>
#include <ostream>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"

namespace tinylamb {
class Index;
class Table;

class IndexOnlyScanPlan : public PlanBase {
 public:
  IndexOnlyScanPlan(const Table& table, const Index& index,
                    const TableStatistics& ts, std::vector<Value> begin_key,
                    std::vector<Value> end_key, bool ascending,
                    Expression where,
                    std::vector<ColumnName> provided_order = {});
  IndexOnlyScanPlan(
      const Table& table, const Index& index, const TableStatistics& ts,
      std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
      bool ascending, Expression where,
      std::vector<ColumnName> provided_order = {});
  IndexOnlyScanPlan(const IndexOnlyScanPlan&) = delete;
  IndexOnlyScanPlan(IndexOnlyScanPlan&&) = delete;
  IndexOnlyScanPlan& operator=(const IndexOnlyScanPlan&) = delete;
  IndexOnlyScanPlan& operator=(IndexOnlyScanPlan&&) = delete;
  ~IndexOnlyScanPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kIndexOnlyScan;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override { return &table_; }
  [[nodiscard]] const Index& GetIndex() const { return index_; }
  [[nodiscard]] const Expression& ScanPredicate() const { return where_; }
  [[nodiscard]] const std::vector<Value>& BeginKey() const {
    return begin_key_;
  }
  [[nodiscard]] const std::vector<Value>& EndKey() const { return end_key_; }
  [[nodiscard]] const std::vector<
      std::pair<std::vector<Value>, std::vector<Value>>>&
  PointRanges() const noexcept {
    return point_ranges_;
  }
  [[nodiscard]] bool IsAscending() const { return ascending_; }
  [[nodiscard]] const Schema& GetSchema() const override {
    return output_schema_;
  }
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
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override;
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  [[nodiscard]] Schema OutputSchema() const;
  const Table& table_;
  const Index& index_;
  TableStatistics stats_;
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> point_ranges_;
  bool ascending_;
  Expression where_;
  Schema output_schema_;
  std::vector<ColumnName> provided_order_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_ONLY_SCAN_PLAN_HPP
