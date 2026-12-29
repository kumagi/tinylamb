/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "distinct_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <numeric>
#include <ostream>

#include "expression/column_value.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;
using VT = ValueType;

bool IsComp(VT t) { return t == VT::kArray || t == VT::kStruct; }
size_t ClampRows(double est, size_t max_rows) {
  const double r = std::ceil(est);
  return (!std::isfinite(r) || r <= 0.0)
             ? 0
             : (r >= static_cast<double>(max_rows) ? max_rows
                                                   : static_cast<size_t>(r));
}
size_t EstimateDistinctRowCount(const TableStatistics& st, size_t n,
                                std::vector<size_t> keys = {}) {
  const size_t live = st.LiveRows();
  if (live == 0 || st.Rows() == 0) {
    // An empty ANALYZE snapshot says nothing about the NDV of new rows.
    return live;
  }
  if (keys.empty()) {
    keys.resize(n);
    std::iota(keys.begin(), keys.end(), size_t{0});
  }
  return ClampRows(st.EstimateDistinctRows(keys), live);
}
// Mirrors OocDistinctSink's ChildHasAnyOrder probe.
bool ChildOrderSurvivesSpill(const Plan& child) {
  const size_t n = child ? child->GetSchema().ColumnCount() : 0;
  for (size_t i = 0; i < n; ++i) {
    Expression c = ColumnValueExp(child->GetSchema().GetColumn(i).Name());
    if (child->IsOrderedBy({c}, {true}) || child->IsOrderedBy({c}, {false})) {
      return true;
    }
  }
  return false;
}

std::vector<ValueFrequency> UnitCounts(const std::vector<ValueFrequency>& src,
                                       size_t max_entries,
                                       double dist_scale = 1.0,
                                       bool filter_scaled = false,
                                       bool keep_tail = false) {
  if (max_entries == 0 || src.empty()) {
    return {};
  }
  const size_t start = (keep_tail && !filter_scaled && src.size() > max_entries)
                           ? (src.size() - max_entries)
                           : 0;
  std::vector<ValueFrequency> out;
  out.reserve(std::min(src.size() - start, max_entries));
  for (size_t i = start; i < src.size(); ++i) {
    const ValueFrequency& vf = src[i];
    if (filter_scaled && !(static_cast<double>(vf.count) * dist_scale >= 1.0)) {
      continue;
    }
    ValueFrequency copy = vf;
    copy.count = 1;
    out.push_back(std::move(copy));
    if (out.size() == max_entries) {
      break;
    }
  }
  return out;
}

}  // namespace

TableStatistics EstimateDistinctPlanStats(const Plan& child,
                                          const Exprs& distinct_on) {
  TableStatistics st = child->GetStats();
  const Schema& sc = child->GetSchema();
  const size_t ncols = sc.ColumnCount();
  if (st.LiveRows() == 0 || st.Rows() == 0 || ncols == 0) {
    if (st.LiveRows() != st.Rows()) {
      st = st.ScaleCardinality(st.LiveRows(),
                               /*is_subset=*/st.LiveRows() < st.Rows());
    }
    st.ClearLayoutProofs();
    return st;
  }
  std::vector<size_t> keys;
  bool expr_distinct_on = false;
  if (!distinct_on.empty()) {
    keys.reserve(distinct_on.size());
    for (const Expression& e : distinct_on) {
      const int off = (e && e->Type() == TypeTag::kColumnValue)
                          ? sc.Offset(e->AsColumnValue().GetColumnName())
                          : -1;
      if (off < 0) {
        keys.clear();
        expr_distinct_on = true;
        break;
      }
      keys.push_back(static_cast<size_t>(off));
    }
  }
  const size_t out_rows = EstimateDistinctRowCount(st, ncols, keys);
  const TableStatistics scaled =
      st.ScaleCardinality(out_rows, /*is_subset=*/true);
  if (expr_distinct_on) {
    TableStatistics out = scaled;
    out.ClearLayoutProofs();
    return out;
  }
  std::vector<uint8_t> is_key(ncols, distinct_on.empty() ? 1U : 0U);
  size_t key_count = distinct_on.empty() ? ncols : 0;
  if (!distinct_on.empty()) {
    for (const size_t k : keys) {
      if (k < ncols && is_key[k] == 0U) {
        is_key[k] = 1U;
        ++key_count;
      }
    }
  }
  const bool single_key = key_count == 1;
  std::vector<ColumnStats> cols;
  cols.reserve(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    if (i >= st.Columns()) {
      cols.emplace_back(sc.GetColumn(i).Type());
      continue;
    }
    const ColumnStats& orig = st.Column(i);
    if (is_key[i] == 0U) {
      ColumnStats c = scaled.Column(i);
      const bool keep_norms = orig.NormsExactUpper();
      c.ClearLayoutProofs();
      if (keep_norms) {
        c.SetNorms(orig.DegreeL2Norm(), orig.DegreeLinfNorm(), true);
      }
      cols.push_back(std::move(c));
      continue;
    }
    if (!orig.IsMeasured()) {
      cols.emplace_back(orig.Type());
      continue;
    }
    if (single_key) {
      const size_t null_cnt = (orig.NullCount() > 0 && out_rows > 0) ? 1 : 0;
      const size_t nn = out_rows > null_cnt ? out_rows - null_cnt : 0;
      const double linf = nn > 0 ? 1.0 : 0.0;
      const double l2 = std::sqrt(static_cast<double>(nn));
      // nn is an estimated distinct count, so sqrt(nn) is an estimated L2
      // norm, not a proven exact upper bound (matches GroupedStats).
      ColumnStats c = ColumnStats::FromRawParts(
          orig.Type(), nn, null_cnt, nn, {},
          UnitCounts(orig.LowestValues(), nn),
          UnitCounts(orig.HighestValues(), nn, 1.0, /*filter_scaled=*/false,
                     /*keep_tail=*/true),
          UnitCounts(orig.MostCommonValues(), nn, orig.DistScale(),
                     /*filter_scaled=*/true),
          0.0, l2, linf, orig.AvgWidthBytes(), orig.CollationId(),
          /*norms_exact_upper=*/false, /*is_measured=*/true,
          /*is_non_decreasing=*/false, orig.BaseDomainNdv(), orig.HllPtr(),
          orig.HasTruncatedValues());
      if (orig.VectorStats().has_value()) {
        c.SetVectorStats(orig.VectorStats());
      }
      cols.push_back(std::move(c));
      continue;
    }
    // Multi-column DISTINCT keeps every distinct value of each key column
    // (do not Yao-shrink NDV via ScaleToRows).
    ColumnStats c = scaled.Column(i);
    size_t null_cnt = 0;
    if (orig.NonNullCount() == 0 && orig.NullCount() > 0) {
      null_cnt = out_rows;
    } else if (orig.NullCount() > 0 && out_rows > 0) {
      null_cnt = std::clamp<size_t>(c.NullCount(), 1,
                                    std::min(orig.NullCount(), out_rows));
    }
    const size_t nn = out_rows > null_cnt ? out_rows - null_cnt : 0;
    const size_t ndv = nn == 0 ? 0 : std::min(orig.Distinct(), nn);
    c.SetCounts(nn, null_cnt, ndv);
    c.SetHll(orig.HllPtr());
    c.ClearLayoutProofs();
    cols.push_back(std::move(c));
  }
  TableStatistics out(sc);
  out.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
             st.IsMeasured());
  return out;
}

DistinctPlan::DistinctPlan(Plan child, Exprs distinct_on)
    : child_(std::move(child)),
      distinct_on_(std::move(distinct_on)),
      stats_(EstimateDistinctPlanStats(child_, distinct_on_)) {}
bool DistinctPlan::IsOrderedBy(const Exprs& expressions,
                               const Bools& ascending) const {
  return expressions.empty() || (ChildOrderSurvivesSpill(child_) &&
                                 child_->IsOrderedBy(expressions, ascending));
}
bool DistinctPlan::IsOrderedBy(const Exprs& expressions, const Bools& ascending,
                               const OptBools& nulls_first) const {
  return expressions.empty() ||
         (ChildOrderSurvivesSpill(child_) &&
          child_->IsOrderedBy(expressions, ascending, nulls_first));
}
void DistinctPlan::Dump(std::ostream& out, int indent) const {
  out << Indent(static_cast<size_t>(indent)) << "HashDistinct";
  if (!distinct_on_.empty()) {
    out << " (on=[";
    for (size_t i = 0; i < distinct_on_.size(); ++i) {
      out << (i > 0 ? ", " : "")
          << (distinct_on_[i] ? distinct_on_[i]->ToString() : "?");
    }
    out << "])";
  }
  out << "\n";
  DumpChild(out, *child_, indent + 2);
}
std::string DistinctPlan::ToString() const { return "HashDistinct"; }
bool DistinctPlan::ContainsParameterSlots() const {
  return child_->ContainsParameterSlots() ||
         std::ranges::any_of(distinct_on_, [](const auto& e) {
           return ContainsParameterSlot(e);
         });
}
bool DistinctPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                         size_t* cursor, Exprs* slots) {
  return child_->InstallParameterSlots(parameters, cursor, slots) &&
         std::ranges::all_of(distinct_on_, [&](auto& e) {
           return CollectParameterSlots(&e, slots);
         });
}

SkipScanDistinctPlan::SkipScanDistinctPlan(
    const Table& table, const Index& index, TableStatistics stats,
    bool ascending, std::vector<NamedExpression> select_items,
    Schema output_schema)
    : table_(table),
      index_(index),
      stats_(std::move(stats)),
      ascending_(ascending),
      select_items_(std::move(select_items)),
      output_schema_(std::move(output_schema)) {}
size_t SkipScanDistinctPlan::AccessRowCount() const {
  return stats_.LiveRows();
}
size_t SkipScanDistinctPlan::EmitRowCount() const {
  return EstimateDistinctRowCount(stats_, select_items_.size());
}
bool SkipScanDistinctPlan::IsOrderedBy(const Exprs& expressions,
                                       const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}
bool SkipScanDistinctPlan::IsOrderedBy(const Exprs& expressions,
                                       const Bools& ascending,
                                       const OptBools& nulls_first) const {
  const Schema& sc = table_.GetSchema();
  const auto& ks = index_.sc_.key_;
  const Column* k0 =
      (!ks.empty() && static_cast<size_t>(ks[0]) < sc.ColumnCount())
          ? &sc.GetColumn(ks[0])
          : nullptr;
  const bool enum_risk =
      k0 != nullptr && HasComplianceEnumRanks() && k0->Type() == VT::kVarChar &&
      k0->GetCollation() != static_cast<uint8_t>(Collation::kCaseInsensitive) &&
      index_.sc_.KeyCollation(0) != Collation::kCaseInsensitive;
  const auto* s0 = stats_.Columns() > 0 ? &stats_.Column(0) : nullptr;
  const bool is_dbl = (k0 != nullptr && k0->Type() == VT::kDouble) ||
                      (s0 != nullptr && s0->Type() == VT::kDouble);
  if (!ascending_ || expressions.size() != select_items_.size() ||
      ascending.size() != expressions.size() || enum_risk ||
      (is_dbl &&
       (s0 == nullptr || s0->Unmeasured() ||
        (s0->NonNullCount() > 0 &&
         (s0->LowestValues().empty() ||
          s0->LowestValues().front().value.type != VT::kDouble ||
          std::isnan(s0->LowestValues().front().value.value.double_value)))))) {
    return false;
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    const bool bad_k = i < ks.size() &&
                       static_cast<size_t>(ks[i]) < sc.ColumnCount() &&
                       IsComp(sc.GetColumn(ks[i]).Type());
    const bool bad_s = i < stats_.Columns() && IsComp(stats_.Column(i).Type());
    if (bad_k || bad_s || !ascending[i] ||
        (i < nulls_first.size() && !nulls_first[i].value_or(true)) ||
        !expressions[i] || !select_items_[i].expression ||
        expressions[i]->ToString() != select_items_[i].expression->ToString()) {
      return false;
    }
  }
  return true;
}
void SkipScanDistinctPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent)) << ToString() << "\n";
}
std::string SkipScanDistinctPlan::ToString() const {
  return "SkipScanDistinct";
}

}  // namespace tinylamb
