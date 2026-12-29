/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "full_scan_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ostream>
#include <span>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "index/index.hpp"
#include "plan/output_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;

// Provably clustered: exact measured non-decreasing proof on the current
// layout generation (no in-place rewrite), NOT NULL, and sole key of a UNIQUE
// index. Correlation() is for I/O locality costing only and never proves order.
bool ColumnIsClustered(const Table& table, const TableStatistics& stats,
                       slot_t col) {
  const uint64_t gen = stats.LayoutGeneration();
  const Schema& sc = table.GetSchema();
  if (gen == 0 || gen != table.LayoutGeneration() ||
      table.RowsRewrittenInPlace() || !stats.IsMeasured() ||
      col >= stats.Columns() || col >= sc.ColumnCount() ||
      !stats.Column(col).IsMeasured() || !stats.Column(col).IsNonDecreasing() ||
      !sc.GetColumn(col).IsNotNull()) {
    return false;
  }
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& idx = table.GetIndex(i);
    if (idx.IsUnique() && idx.sc_.key_.size() == 1 &&
        idx.sc_.key_.front() == col) {
      return true;
    }
  }
  return false;
}

Collation ColumnOrderCollation(const Column& col) {
  return CollationOf(col.GetCollation()) == Collation::kCaseInsensitive
             ? Collation::kCaseInsensitive
             : Collation::kNone;
}

std::vector<IndexStats> RemapIndexStats(const std::vector<IndexStats>* src,
                                        std::span<const int> out_to_src) {
  if (src == nullptr || src->empty() || out_to_src.size() < 2) {
    return {};
  }
  std::unordered_map<size_t, size_t> src_to_out;
  src_to_out.reserve(out_to_src.size());
  for (size_t i = 0; i < out_to_src.size(); ++i) {
    if (out_to_src[i] >= 0) {
      src_to_out.try_emplace(static_cast<size_t>(out_to_src[i]), i);
    }
  }
  if (src_to_out.size() < 2) {
    return {};
  }
  std::vector<IndexStats> out;
  out.reserve(src->size());
  for (const IndexStats& idx : *src) {
    if (idx.kind != IndexStatKind::kLsm) {
      continue;
    }
    const size_t max_p = std::min(idx.prefix_ndv.size(), idx.key_cols.size());
    if (max_p < 2) {
      continue;
    }
    std::vector<uint16_t> mapped_keys;
    mapped_keys.reserve(max_p);
    for (size_t k = 0; k < max_p; ++k) {
      const auto it = src_to_out.find(static_cast<size_t>(idx.key_cols[k]));
      if (it == src_to_out.end() ||
          it->second > std::numeric_limits<uint16_t>::max()) {
        break;
      }
      mapped_keys.push_back(static_cast<uint16_t>(it->second));
    }
    if (mapped_keys.size() < 2) {
      continue;
    }
    IndexStats mapped = idx;
    const bool full_key_preserved =
        mapped_keys.size() == idx.prefix_ndv.size() &&
        mapped_keys.size() == idx.key_cols.size();
    mapped.is_unique = idx.is_unique && full_key_preserved;
    mapped.key_cols = std::move(mapped_keys);
    mapped.prefix_ndv.resize(mapped.key_cols.size());
    out.push_back(std::move(mapped));
  }
  return out;
}

}  // namespace

slot_t ClusteredOrderColumn(const Table& table, const TableStatistics& stats) {
  const size_t n = std::min(
      stats.Columns(), static_cast<size_t>(table.GetSchema().ColumnCount()));
  for (size_t col = 0; col < n; ++col) {
    if (ColumnIsClustered(table, stats, static_cast<slot_t>(col))) {
      return static_cast<slot_t>(col);
    }
  }
  return kNoClusteredColumn;
}

FullScanPlan::FullScanPlan(const Table& table, TableStatistics stats,
                           size_t max_rows, bool lock_rows,
                           bool wait_for_write_intent)
    : FullScanPlan(table, std::move(stats), {}, max_rows, lock_rows,
                   wait_for_write_intent) {}

FullScanPlan::FullScanPlan(const Table& table, TableStatistics stats,
                           std::vector<IntegerPeekCompare> peek_compares,
                           size_t max_rows, bool lock_rows,
                           bool wait_for_write_intent)
    : lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      table_(table),
      stats_(std::move(stats)),
      max_rows_(max_rows),
      peek_compares_(std::move(peek_compares)) {
  if (max_rows_ != std::numeric_limits<size_t>::max() ||
      !peek_compares_.empty()) {
    stats_.SetIndexStats({});
  }
}

FullScanPlan::FullScanPlan(const FullScanPlan& base,
                           std::vector<slot_t> projection)
    : lock_rows_(base.lock_rows_),
      wait_for_write_intent_(base.wait_for_write_intent_),
      suppress_clustered_order_(base.suppress_clustered_order_),
      search_index_decided_(base.search_index_decided_),
      table_(base.table_),
      stats_(base.stats_),
      max_rows_(base.max_rows_),
      peek_compares_(base.peek_compares_),
      search_index_choice_(base.search_index_choice_),
      projection_(std::move(projection)) {
  std::vector<Column> cols;
  std::vector<ColumnStats> cstats;
  std::vector<int> out_to_src;
  cols.reserve(projection_->size());
  cstats.reserve(projection_->size());
  out_to_src.reserve(projection_->size());
  const Schema& src = table_.GetSchema();
  for (const slot_t s : *projection_) {
    const Column& col = src.GetColumn(s);
    cols.push_back(col);
    const bool has_stats = s < base.stats_.Columns();
    cstats.push_back(has_stats ? base.stats_.Column(s)
                               : ColumnStats(col.Type()));
    out_to_src.push_back(has_stats ? static_cast<int>(s) : -1);
  }
  projected_schema_ = Schema(src.Name(), std::move(cols));
  projected_stats_.Assign(base.stats_.Rows(), std::move(cstats),
                          base.stats_.LayoutGeneration(),
                          base.stats_.IsMeasured(),
                          plan_detail::RemapRowSample(
                              base.stats_.RowSampleDataPtr().get(), out_to_src),
                          plan_detail::RemapFunctionalDeps(
                              base.stats_.FunctionalDeps(), out_to_src));
  if (max_rows_ == std::numeric_limits<size_t>::max() &&
      peek_compares_.empty() && !search_index_choice_.has_value()) {
    if (std::vector<IndexStats> mapped_indexes =
            RemapIndexStats(base.stats_.Indexes(), out_to_src);
        !mapped_indexes.empty()) {
      projected_stats_.SetIndexStats(std::move(mapped_indexes));
    }
  }
  projected_stats_.SetModificationCount(base.stats_.ModificationCount());
  projected_stats_.SetDeletedModificationCount(
      base.stats_.DeletedModificationCount());
  projected_stats_.SetUnanalyzedDeltaUpper(base.stats_.UnanalyzedDeltaUpper());
}

void FullScanPlan::SetEmitRowPositionColumns(std::string page_id_col,
                                             std::string slot_col) {
  const Schema& base_schema =
      projection_.has_value() ? projected_schema_ : table_.GetSchema();
  const TableStatistics& base_stats =
      projection_.has_value() ? projected_stats_ : stats_;
  std::vector<Column> cols;
  std::vector<ColumnStats> cstats;
  cols.reserve(base_schema.ColumnCount() + 2);
  cstats.reserve(base_schema.ColumnCount() + 2);
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    const Column& col = base_schema.GetColumn(static_cast<slot_t>(i));
    cols.push_back(col);
    cstats.push_back(i < base_stats.Columns() ? base_stats.Column(i)
                                              : ColumnStats(col.Type()));
  }
  cols.emplace_back(ColumnName(base_schema.Name(), std::move(page_id_col)),
                    ValueType::kInt64);
  cols.emplace_back(ColumnName(base_schema.Name(), std::move(slot_col)),
                    ValueType::kInt64);
  cstats.emplace_back(ValueType::kInt64);
  cstats.emplace_back(ValueType::kInt64);
  pos_schema_ = Schema(base_schema.Name(), std::move(cols));
  pos_stats_.Assign(base_stats.Rows(), std::move(cstats),
                    base_stats.LayoutGeneration(), base_stats.IsMeasured(),
                    base_stats.RowSampleDataPtr(),
                    base_stats.FunctionalDepsPtr());
  if (max_rows_ == std::numeric_limits<size_t>::max() &&
      peek_compares_.empty() && !search_index_choice_.has_value() &&
      base_stats.Indexes() != nullptr) {
    pos_stats_.SetIndexStats(*base_stats.Indexes());
  }
  pos_stats_.SetModificationCount(base_stats.ModificationCount());
  pos_stats_.SetDeletedModificationCount(base_stats.DeletedModificationCount());
  pos_stats_.SetUnanalyzedDeltaUpper(base_stats.UnanalyzedDeltaUpper());
  emit_row_position_ = true;
}

size_t FullScanPlan::AccessRowCount() const {
  return std::min(stats_.LiveRows(), max_rows_);
}
size_t FullScanPlan::EmitRowCount() const { return AccessRowCount(); }

slot_t FullScanPlan::ClusteredColumn() const {
  return (EmitsChainOrderedScan() && !projection_.has_value())
             ? ClusteredOrderColumn(table_, stats_)
             : kNoClusteredColumn;
}

bool FullScanPlan::IsOrderedBy(const Exprs& expressions,
                               const Bools& ascending) const {
  if (suppress_clustered_order_ || !EmitsChainOrderedScan() ||
      projection_.has_value() || expressions.size() != 1 ||
      ascending.size() != 1 || !ascending.front() || !expressions.front() ||
      expressions.front()->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const int off = table_.GetSchema().Offset(
      expressions.front()->AsColumnValue().GetColumnName());
  if (off < 0 || !ColumnIsClustered(table_, stats_, static_cast<slot_t>(off))) {
    return false;
  }
  // Ensure a secondary clustered column cannot report a different collation
  // from OrderCollation() (which reflects ClusteredColumn()).
  return ColumnOrderCollation(table_.GetSchema().GetColumn(
             static_cast<slot_t>(off))) == OrderCollation();
}

bool FullScanPlan::IsOrderedBy(const Exprs& expressions, const Bools& ascending,
                               const OptBools& /*nulls_first*/) const {
  return IsOrderedBy(expressions, ascending);
}

Collation FullScanPlan::OrderCollation() const {
  if (!ReportsClusteredOrder()) {
    return Collation::kNone;
  }
  const slot_t c = ClusteredColumn();
  if (c == kNoClusteredColumn || c >= table_.GetSchema().ColumnCount()) {
    return Collation::kNone;
  }
  return ColumnOrderCollation(table_.GetSchema().GetColumn(c));
}

Collation FullScanPlan::OrderCollationAt(size_t key_index) const {
  return key_index == 0 ? OrderCollation() : Collation::kNone;
}

void FullScanPlan::Dump(std::ostream& o, int indent) const {
  const Schema& sc = table_.GetSchema();
  o << Indent(static_cast<size_t>(std::max(indent, 0)))
    << "FullScan: " << sc.Name() << "(estimated rows: " << AccessRowCount();
  if (projection_.has_value()) {
    o << ", columns=" << projection_->size() << "/" << sc.ColumnCount();
  }
  if (max_rows_ != std::numeric_limits<size_t>::max()) {
    o << ", max rows: " << max_rows_;
  }
  if (!peek_compares_.empty()) {
    o << ", peek: [";
    for (size_t i = 0; i < peek_compares_.size(); ++i) {
      const auto& p = peek_compares_[i];
      o << (i > 0 ? ", " : "")
        << (p.column < sc.ColumnCount() ? sc.GetColumn(p.column).Name().name
                                        : "#" + std::to_string(p.column))
        << " " << ::tinylamb::ToString(p.op) << " " << p.constant;
    }
    o << "]";
  }
  if (ReportsClusteredOrder()) {
    const slot_t c = ClusteredColumn();
    o << ", clustered order: " << sc.GetColumn(c).Name().name << " ASC";
  }
  if (search_index_choice_.has_value()) {
    o << ", search index: " << search_index_choice_->index_name;
  }
  o << ")";
}

std::string FullScanPlan::ToString() const {
  std::ostringstream oss;
  Dump(oss, 0);
  return oss.str();
}

}  // namespace tinylamb
