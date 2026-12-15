/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "distinct_plan.hpp"

#include <algorithm>
#include <cmath>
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
size_t EstimateDistinctRowCount(const TableStatistics& st, size_t n) {
  std::vector<size_t> cols(n);
  std::iota(cols.begin(), cols.end(), size_t{0});
  return ClampRows(st.EstimateDistinctRows(cols), st.Rows());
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

}  // namespace

TableStatistics EstimateDistinctPlanStats(const Plan& child,
                                          const Exprs& distinct_on) {
  TableStatistics st = child->GetStats();
  const Schema& sc = child->GetSchema();
  if (st.Rows() == 0 || sc.ColumnCount() == 0) {
    return st;
  }
  std::vector<size_t> keys;
  keys.reserve(distinct_on.size());
  for (const Expression& e : distinct_on) {
    const int off = (e && e->Type() == TypeTag::kColumnValue)
                        ? sc.Offset(e->AsColumnValue().GetColumnName())
                        : -1;
    if (off < 0) {
      keys.clear();
      break;
    }
    keys.push_back(static_cast<size_t>(off));
  }
  return st.ScaleToRows(
      keys.empty() ? EstimateDistinctRowCount(st, sc.ColumnCount())
                   : ClampRows(st.EstimateDistinctRows(keys), st.Rows()));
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
size_t SkipScanDistinctPlan::AccessRowCount() const { return stats_.Rows(); }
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
      !k0->IsInterval() &&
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
