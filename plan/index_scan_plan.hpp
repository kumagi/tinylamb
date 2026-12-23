/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_SCAN_PLAN_HPP
#define TINYLAMB_INDEX_SCAN_PLAN_HPP

#include <cstddef>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "expression/scan_access.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"

namespace tinylamb {
class Index;
class Table;

class IndexScanPlan final : public PlanBase {
 public:
  IndexScanPlan(const Table& table, const Index& index,
                const TableStatistics& ts, std::vector<Value> begin_key,
                std::vector<Value> end_key, bool ascending, Expression where,
                std::vector<ColumnName> provided_order = {},
                bool lock_rows = false, bool wait_for_write_intent = true,
                size_t limit_hint = std::numeric_limits<size_t>::max(),
                size_t skip_prefix_cols = 0);
  // Point-union access for constant IN lists: one [begin,end] pair per
  // distinct value.  Ranges are sorted and disjoint, so scanning them in
  // sequence preserves the advertised global key order.
  IndexScanPlan(
      const Table& table, const Index& index, const TableStatistics& ts,
      std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
      bool ascending, Expression where,
      std::vector<ColumnName> provided_order = {}, bool lock_rows = false,
      bool wait_for_write_intent = true);
  IndexScanPlan(const IndexScanPlan&) = delete;
  IndexScanPlan(IndexScanPlan&&) = delete;
  IndexScanPlan& operator=(const IndexScanPlan&) = delete;
  IndexScanPlan& operator=(IndexScanPlan&&) = delete;
  ~IndexScanPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kIndexScan;
  }

  [[nodiscard]] const Table* ScanSource() const override { return &table_; }
  [[nodiscard]] const Index& GetIndex() const { return index_; }
  [[nodiscard]] const Expression& ScanPredicate() const { return where_; }
  // A downstream LIMIT expects a short prefix. This is a scheduling hint,
  // never a cap on visited rows: residual predicates can reject any prefix.
  [[nodiscard]] const auto& BeginKey() const { return begin_key_; }
  [[nodiscard]] const auto& EndKey() const { return end_key_; }
  // Multi-range seek bounds stored in strictly ascending CompareForOrderBy
  // order (regardless of IsAscending()); IndexScan reverses once when
  // !IsAscending() so literal and rebound parameterized scans share one rule.
  [[nodiscard]] const auto& PointRanges() const { return point_ranges_; }
  [[nodiscard]] bool IsAscending() const { return ascending_; }
  [[nodiscard]] bool LockRows() const { return lock_rows_; }
  [[nodiscard]] bool WaitForWriteIntent() const {
    return wait_for_write_intent_;
  }
  [[nodiscard]] size_t LimitHint() const { return limit_hint_; }
  [[nodiscard]] size_t SkipPrefixCols() const noexcept {
    return skip_prefix_cols_;
  }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }

  // Seek bounds must exclude NaN / compliance ENUM bands for ordered scans.
  [[nodiscard]] bool DoubleKeyOrderIsSound() const noexcept;
  [[nodiscard]] bool VarCharKeyOrderIsSound(size_t expr_count) const noexcept;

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
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

 private:
  const Table& table_;
  const Index& index_;
  TableStatistics stats_;
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> point_ranges_;
  bool ascending_;
  bool lock_rows_;
  bool wait_for_write_intent_;
  size_t limit_hint_{std::numeric_limits<size_t>::max()};
  size_t skip_prefix_cols_{0};
  Expression where_;
  std::vector<ColumnName> provided_order_;
};

namespace plan_detail {
struct FilterRange {
  std::optional<Value> min, max;
  [[nodiscard]] bool IsEq() const { return min && max && *min == *max; }
  [[nodiscard]] bool IsContradictory() const {
    return min && max && *max < *min;
  }
  void TightenMin(const Value& v) { min = (!min || *min < v) ? v : min; }
  void TightenMax(const Value& v) { max = (!max || v < *max) ? v : max; }
  void Update(BinaryOperation op, const Value& v, bool rhs);
};
using FilterRangeMap = std::unordered_map<slot_t, FilterRange>;

[[nodiscard]] std::optional<Value> BoundForCol(const Column& c, const Value& v);
[[nodiscard]] std::optional<std::pair<std::string, std::string>>
LikePrefixBounds(std::string_view pat, bool ci);
[[nodiscard]] std::optional<Value> MinNonNull(const Column& c);
[[nodiscard]] TableStatistics IndexRangeStats(const TableStatistics& src,
                                              const Index& idx,
                                              const std::vector<Value>& beg,
                                              const std::vector<Value>& end);
FilterRangeMap ExtractFilterBounds(
    const Expression& pred, const Schema& sc,
    std::unordered_map<slot_t, std::vector<Value>>* pts_out = nullptr,
    std::vector<Expression>* disjs = nullptr,
    std::vector<Expression>* rpreds = nullptr);
[[nodiscard]] bool IndexKeyPinned(const std::vector<Value>& lo,
                                  const std::vector<Value>& hi, size_t k);
[[nodiscard]] bool IndexPrefixPinned(const std::vector<Value>& lo,
                                     const std::vector<Value>& hi, size_t n);
[[nodiscard]] size_t FindIndexKeyPos(const Schema& sc, const Index& idx,
                                     const ColumnName& name);
[[nodiscard]] bool IndexColMatches(const ColumnName& req,
                                   const ColumnName& prov,
                                   std::string_view rel);
[[nodiscard]] bool IndexKeyOrderIsSound(const Schema& sc, const Index& idx,
                                        const TableStatistics& st,
                                        const std::vector<Value>& lo,
                                        const std::vector<Value>& hi,
                                        std::span<const ColumnName> prov);
[[nodiscard]] size_t IndexPinnedSkip(const Schema& sc, const Index& idx,
                                     const std::vector<Value>& lo,
                                     const std::vector<Value>& hi,
                                     const std::vector<Expression>& exprs);
[[nodiscard]] Collation IndexOrderCollation(const Schema& sc, const Index& idx,
                                            std::span<const ColumnName> ord);
[[nodiscard]] std::vector<std::pair<std::vector<Value>, std::vector<Value>>>
BuildIndexPointRanges(
    const Index& idx, const FilterRangeMap& ranges,
    const std::unordered_map<slot_t, std::vector<Value>>& pt_sets,
    bool allow_range_overlap, std::vector<Value>* eq_prefix_out = nullptr);
[[nodiscard]] bool AllUniquePointRanges(
    const Index& idx,
    const std::vector<std::pair<std::vector<Value>, std::vector<Value>>>& rs);
[[nodiscard]] bool PointRangesStrictlyAscending(
    const std::vector<std::pair<std::vector<Value>, std::vector<Value>>>& rs);
[[nodiscard]] size_t PointUnionRows(
    const TableStatistics& ts, const Index& idx,
    const std::vector<std::pair<std::vector<Value>, std::vector<Value>>>& rs);
}  // namespace plan_detail

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_PLAN_HPP
