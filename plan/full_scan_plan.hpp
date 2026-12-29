/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_FULL_SCAN_PLAN_HPP
#define TINYLAMB_FULL_SCAN_PLAN_HPP

#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "plan/parallel_thresholds.hpp"
#include "plan/plan.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

inline constexpr slot_t kNoClusteredColumn = std::numeric_limits<slot_t>::max();

// Column whose stored ascending order a plain scan can prove (unique 1-col
// key, NOT NULL, measured IsNonDecreasing(), matching LayoutGeneration, no
// in-place rewrites), or kNoClusteredColumn.
[[nodiscard]] slot_t ClusteredOrderColumn(const Table& table,
                                          const TableStatistics& stats);

class FullScanPlan : public PlanBase {
 public:
  struct SearchIndexChoice {
    size_t index_pos{0};
    std::string index_name;
    std::string query;
    bool exact{false};

    bool operator==(const SearchIndexChoice&) const = default;
  };

  explicit FullScanPlan(const Table& table, TableStatistics ts,
                        size_t max_rows = std::numeric_limits<size_t>::max(),
                        bool lock_rows = false,
                        bool wait_for_write_intent = true);
  FullScanPlan(const Table& table, TableStatistics ts,
               std::vector<IntegerPeekCompare> peek_compares,
               size_t max_rows = std::numeric_limits<size_t>::max(),
               bool lock_rows = false, bool wait_for_write_intent = true);
  FullScanPlan(const FullScanPlan&) = delete;
  FullScanPlan(FullScanPlan&&) = delete;
  FullScanPlan& operator=(const FullScanPlan&) = delete;
  FullScanPlan& operator=(FullScanPlan&&) = delete;
  ~FullScanPlan() override = default;

  // Narrowed copy emitting only `projection` (table-schema slots, ascending).
  FullScanPlan(const FullScanPlan& base, std::vector<slot_t> projection);

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kFullScan;
  }

  [[nodiscard]] const Table* ScanSource() const override { return &table_; }
  [[nodiscard]] const Schema& GetSchema() const override {
    if (emit_row_position_) {
      return pos_schema_;
    }
    return projection_.has_value() ? projected_schema_ : table_.GetSchema();
  }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    if (emit_row_position_) {
      return pos_stats_;
    }
    return projection_.has_value() ? projected_stats_ : stats_;
  }
  [[nodiscard]] const std::optional<std::vector<slot_t>>& Projection() const {
    return projection_;
  }
  [[nodiscard]] bool CanNarrowForProjection() const {
    return !lock_rows_ && !emit_row_position_ &&
           max_rows_ == std::numeric_limits<size_t>::max() &&
           !ReportsClusteredOrder() && !projection_.has_value();
  }
  // Appends (page_id, slot) INT64 columns carrying each row's RowPosition.
  void SetEmitRowPositionColumns(std::string page_id_col, std::string slot_col);
  [[nodiscard]] bool EmitRowPosition() const noexcept {
    return emit_row_position_;
  }

  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] size_t MaxRows() const { return max_rows_; }
  [[nodiscard]] const std::vector<IntegerPeekCompare>& PeekCompares() const {
    return peek_compares_;
  }
  void SetSearchIndexChoice(std::optional<SearchIndexChoice> choice) {
    search_index_choice_ = std::move(choice);
    search_index_decided_ = true;
    if (search_index_choice_.has_value()) {
      stats_.SetIndexStats({});
      projected_stats_.SetIndexStats({});
      pos_stats_.SetIndexStats({});
    }
  }
  [[nodiscard]] const std::optional<SearchIndexChoice>& SearchIndex()
      const noexcept {
    return search_index_choice_;
  }
  [[nodiscard]] bool SearchIndexDecided() const noexcept {
    return search_index_decided_;
  }
  void DisableClusteredOrder() noexcept { suppress_clustered_order_ = true; }
  [[nodiscard]] bool ReportsClusteredOrder() const {
    return !suppress_clustered_order_ &&
           ClusteredColumn() != kNoClusteredColumn;
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return ReportsClusteredOrder();
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (ReportsClusteredOrder() &&
            max_rows_ < std::numeric_limits<size_t>::max());
  }
  [[nodiscard]] slot_t ClusteredColumn() const;
  [[nodiscard]] bool EmitsChainOrderedScan() const { return !lock_rows_; }
  [[nodiscard]] bool LockRows() const { return lock_rows_; }
  [[nodiscard]] bool WaitForWriteIntent() const {
    return wait_for_write_intent_;
  }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollation() const override;
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  bool lock_rows_{false};
  bool wait_for_write_intent_{true};
  bool emit_row_position_{false};
  bool suppress_clustered_order_{false};
  bool search_index_decided_{false};
  const Table& table_;
  TableStatistics stats_;
  size_t max_rows_;
  std::vector<IntegerPeekCompare> peek_compares_;
  std::optional<SearchIndexChoice> search_index_choice_;
  std::optional<std::vector<slot_t>> projection_;
  Schema projected_schema_{Schema("", {})};
  TableStatistics projected_stats_{Schema("", {})};
  Schema pos_schema_{Schema("", {})};
  TableStatistics pos_stats_{Schema("", {})};
};

}  // namespace tinylamb

#endif  // TINYLAMB_FULL_SCAN_PLAN_HPP
