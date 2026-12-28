/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "index_only_scan_plan.hpp"

#include <algorithm>
#include <cmath>
#include <span>

#include "expression/column_value.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;
using Vals = std::vector<Value>;
using Cols = std::vector<ColumnName>;

bool IsComp(ValueType t) {
  return t == ValueType::kArray || t == ValueType::kStruct;
}

template <typename Fn>
void ForEachSlot(const Index& idx, Fn&& fn) {
  for (const slot_t s : idx.sc_.key_) {
    fn(s);
  }
  for (const slot_t s : idx.sc_.include_) {
    if (std::ranges::find(idx.sc_.key_, s) == idx.sc_.key_.end()) {
      fn(s);
    }
  }
}

TableStatistics IndexOnlyStats(const TableStatistics& src, const Schema& sc,
                               const Index& idx, bool preserve_row_sample) {
  const size_t cap = idx.sc_.key_.size() + idx.sc_.include_.size();
  std::vector<ColumnStats> cols;
  std::vector<int> out_to_src;
  cols.reserve(cap);
  out_to_src.reserve(cap);
  ForEachSlot(idx, [&](slot_t s) {
    const bool in_sc = s < sc.ColumnCount();
    const bool has_stats = in_sc && s < src.Columns();
    cols.push_back(has_stats ? src.Column(s)
                             : ColumnStats(in_sc ? sc.GetColumn(s).Type()
                                                 : ValueType::kNull));
    out_to_src.push_back(has_stats ? static_cast<int>(s) : -1);
  });
  TableStatistics res(Schema("", {}));
  res.Assign(
      src.Rows(), std::move(cols), /*layout_generation=*/0, src.IsMeasured(),
      preserve_row_sample ? plan_detail::RemapRowSample(
                                src.RowSampleDataPtr().get(), out_to_src)
                          : nullptr,
      plan_detail::RemapFunctionalDeps(src.FunctionalDeps(), out_to_src));
  res.SetModificationCount(src.ModificationCount());
  res.SetDeletedModificationCount(src.DeletedModificationCount());
  res.SetUnanalyzedDeltaUpper(src.UnanalyzedDeltaUpper());
  return res;
}

bool IsUniquePoint(const Index& idx, const Vals& beg, const Vals& end) {
  return idx.IsUnique() && !beg.empty() && beg == end &&
         beg.size() == idx.sc_.key_.size();
}

}  // namespace

IndexOnlyScanPlan::IndexOnlyScanPlan(const Table& table, const Index& index,
                                     const TableStatistics& ts, Vals begin_key,
                                     Vals end_key, bool ascending,
                                     Expression where, Cols provided_order)
    : table_(table),
      index_(index),
      stats_(IndexOnlyStats(
          begin_key.empty() && end_key.empty()
              ? ts
              : plan_detail::IndexRangeStats(ts, index, begin_key, end_key),
          table.GetSchema(), index, begin_key.empty() && end_key.empty())),
      begin_key_(std::move(begin_key)),
      end_key_(std::move(end_key)),
      ascending_(ascending),
      where_(std::move(where)),
      output_schema_(OutputSchema()),
      provided_order_(std::move(provided_order)) {
  if (IsUniquePoint(index_, begin_key_, end_key_)) {
    stats_ = stats_.ScaleCardinality(1, /*is_subset=*/true);
  }
}

IndexOnlyScanPlan::IndexOnlyScanPlan(const Table& table, const Index& index,
                                     const TableStatistics& ts,
                                     std::vector<std::pair<Vals, Vals>> ranges,
                                     bool ascending, Expression where,
                                     Cols provided_order)
    : table_(table),
      index_(index),
      stats_(IndexOnlyStats(
          ts.ScaleCardinality(plan_detail::PointUnionRows(ts, index, ranges),
                              /*is_subset=*/true),
          table.GetSchema(), index, /*preserve_row_sample=*/false)),
      point_ranges_(std::move(ranges)),
      ascending_(ascending),
      where_(std::move(where)),
      output_schema_(OutputSchema()),
      provided_order_(std::move(provided_order)) {}

Schema IndexOnlyScanPlan::OutputSchema() const {
  const Schema& sc = table_.GetSchema();
  std::vector<Column> cols;
  cols.reserve(index_.sc_.key_.size() + index_.sc_.include_.size());
  ForEachSlot(index_, [&](slot_t s) {
    if (s < sc.ColumnCount()) {
      cols.push_back(sc.GetColumn(s));
    }
  });
  return {"", std::move(cols)};
}

size_t IndexOnlyScanPlan::AccessRowCount() const { return EmitRowCount(); }
size_t IndexOnlyScanPlan::EmitRowCount() const {
  if (!point_ranges_.empty()) {
    return (begin_key_.empty() &&
            plan_detail::AllUniquePointRanges(index_, point_ranges_))
               ? point_ranges_.size()
               : stats_.LiveRows();
  }
  return IsUniquePoint(index_, begin_key_, end_key_) ? 1 : stats_.LiveRows();
}

bool IndexOnlyScanPlan::IsOrderedBy(const Exprs& expressions,
                                    const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool IndexOnlyScanPlan::IsOrderedBy(const Exprs& expressions,
                                    const Bools& ascending,
                                    const OptBools& nulls_first) const {
  if (expressions.empty() || expressions.size() != ascending.size()) {
    return false;
  }
  const Schema& sc = table_.GetSchema();
  const std::string_view rel = sc.Name();
  const size_t skip = point_ranges_.empty()
                          ? plan_detail::IndexPinnedSkip(sc, index_, begin_key_,
                                                         end_key_, expressions)
                          : 0;
  if (skip == expressions.size()) {
    return true;
  }
  if (!plan_detail::PointRangesStrictlyAscending(point_ranges_)) {
    return false;
  }
  const size_t rem = expressions.size() - skip;
  if (provided_order_.empty() || rem > provided_order_.size()) {
    return false;
  }
  for (size_t i = 0; i < rem; ++i) {
    const size_t j = skip + i;
    const bool rnf = j < nulls_first.size()
                         ? nulls_first[j].value_or(ascending[j])
                         : ascending[j];
    const int off = sc.Offset(provided_order_[i]);
    if (rnf != ascending_ || ascending[j] != ascending_ || !expressions[j] ||
        expressions[j]->Type() != TypeTag::kColumnValue ||
        !plan_detail::IndexColMatches(
            expressions[j]->AsColumnValue().GetColumnName(), provided_order_[i],
            rel) ||
        (off >= 0 && IsComp(sc.GetColumn(off).Type()))) {
      return false;
    }
  }
  return plan_detail::IndexKeyOrderIsSound(
      sc, index_, stats_, begin_key_, end_key_,
      std::span{provided_order_}.first(rem));
}

Collation IndexOnlyScanPlan::OrderCollation() const {
  return plan_detail::IndexOrderCollation(table_.GetSchema(), index_,
                                          provided_order_);
}

Collation IndexOnlyScanPlan::OrderCollationAt(size_t key_index) const {
  if (key_index >= provided_order_.size()) {
    return Collation::kNone;
  }
  return plan_detail::IndexOrderCollation(
      table_.GetSchema(), index_,
      std::span<const ColumnName>(&provided_order_[key_index], 1));
}

size_t IndexOnlyScanPlan::PinnedOrderSkip(
    const std::vector<Expression>& expressions) const {
  return point_ranges_.empty()
             ? plan_detail::IndexPinnedSkip(table_.GetSchema(), index_,
                                            begin_key_, end_key_, expressions)
             : 0;
}

void IndexOnlyScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  o << "IndexOnlyScan: " << table_.GetSchema().Name() << " with " << index_;
  if (!point_ranges_.empty()) {
    o << " x" << point_ranges_.size() << " points";
  }
  if (!ascending_) {
    o << " reverse";
  }
  o << " (estimated rows: " << AccessRowCount() << ")";
}

std::string IndexOnlyScanPlan::ToString() const {
  return "IndexOnlyScan: " + std::string(table_.GetSchema().Name()) + " with " +
         index_.sc_.name_ +
         (point_ranges_.empty()
              ? ""
              : " x" + std::to_string(point_ranges_.size()) + " points") +
         (ascending_ ? "" : " reverse") +
         " (estimated rows: " + std::to_string(AccessRowCount()) + ")";
}

bool IndexOnlyScanPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(where_);
}
bool IndexOnlyScanPlan::InstallParameterSlots(const Vals& /*params*/,
                                              size_t* /*cursor*/,
                                              Exprs* slots) {
  return CollectParameterSlots(&where_, slots);
}

}  // namespace tinylamb
