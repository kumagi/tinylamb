/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "index_only_scan_plan.hpp"

#include <algorithm>
#include <cmath>
#include <span>

#include "expression/column_value.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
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
bool IsCi(const Column& c) {
  return c.GetCollation() == static_cast<uint8_t>(Collation::kCaseInsensitive);
}

bool KeyPinned(const Vals& lo, const Vals& hi, size_t k) {
  return k < lo.size() && k < hi.size() && !lo[k].IsNull() && !hi[k].IsNull() &&
         lo[k] == hi[k] &&
         !(lo[k].type == ValueType::kDouble &&
           std::isnan(lo[k].value.double_value));
}

size_t FindKeyPos(const Schema& sc, const Index& idx, const ColumnName& name) {
  for (size_t k = 0; k < idx.sc_.key_.size(); ++k) {
    if (sc.GetColumn(idx.sc_.key_[k]).Name() == name) {
      return k;
    }
  }
  return idx.sc_.key_.size();
}

bool ColMatches(const ColumnName& req, const ColumnName& prov,
                std::string_view rel) {
  const std::string_view r =
      prov.schema.empty() ? rel : std::string_view(prov.schema);
  return req.name == prov.name && (req.schema.empty() || req.schema == r);
}

bool KeyOrderIsSound(const Schema& sc, const Index& idx,
                     const TableStatistics& st, const Vals& lo, const Vals& hi,
                     std::span<const ColumnName> prov) {
  const auto& ks = idx.sc_.key_;
  if (prov.empty() || ks.empty()) {
    return true;
  }
  const bool enums = HasComplianceEnumRanks();
  const auto bin_vc = [&](size_t k) {
    const Column& c = sc.GetColumn(ks[k]);
    return c.Type() == ValueType::kVarChar && !c.IsInterval() && !IsCi(c) &&
           idx.sc_.KeyCollation(k) != Collation::kCaseInsensitive;
  };
  for (const ColumnName& n : prov.subspan(1)) {
    const size_t p = FindKeyPos(sc, idx, n);
    if (p == ks.size() || sc.GetColumn(ks[p]).Type() == ValueType::kDouble ||
        (enums && bin_vc(p))) {
      return false;
    }
  }
  const size_t kp = FindKeyPos(sc, idx, prov.front());
  if (kp == ks.size()) {
    return false;
  }
  bool pinned = true;
  for (size_t k = 0; k < kp && pinned; ++k) {
    pinned = KeyPinned(lo, hi, k);
  }
  if (sc.GetColumn(ks[kp]).Type() == ValueType::kDouble) {
    const bool fin_hi = pinned && hi.size() > kp &&
                        hi[kp].type == ValueType::kDouble &&
                        std::isfinite(hi[kp].value.double_value);
    if (!fin_hi) {
      if (kp >= st.Columns() || st.Column(kp).Unmeasured()) {
        return false;
      }
      const auto& col = st.Column(kp);
      const auto& low = col.LowestValues();
      if (col.NonNullCount() > 0 &&
          (low.empty() || low.front().value.type != ValueType::kDouble ||
           !std::isfinite(low.front().value.value.double_value))) {
        return false;
      }
    }
  }
  if (enums && bin_vc(kp)) {
    const auto vc = [&](const Vals& v) {
      return v.size() > kp && v[kp].type == ValueType::kVarChar &&
             !v[kp].IsInterval();
    };
    const bool has_lo = vc(lo);
    const bool has_hi = vc(hi);
    return pinned &&
           !VarCharBandMayContainComplianceEnum(
               has_lo ? lo[kp].AsStringView() : std::string_view{}, has_lo,
               has_hi ? hi[kp].AsStringView() : std::string_view{}, has_hi);
  }
  return true;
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

TableStatistics IndexRangeStats(const TableStatistics& src, const Index& idx,
                                const Vals& beg, const Vals& end) {
  TableStatistics res = src;
  size_t eq_rows = res.Rows();
  size_t eq_keys = 0;
  const size_t n =
      std::min(idx.sc_.key_.size(), std::max(beg.size(), end.size()));
  for (size_t i = 0; i < n; ++i) {
    const Value lo = i < beg.size() ? beg[i] : Value();
    const Value hi = i < end.size() ? end[i] : Value();
    res = res.TransformBy(static_cast<int>(idx.sc_.key_[i]), lo, hi);
    if (!lo.IsNull() && !hi.IsNull() && lo == hi) {
      eq_rows = res.Rows();
      ++eq_keys;
    }
  }
  if (eq_keys != 0 && res.Rows() != eq_rows) {
    const size_t d = res.Rows() < eq_rows ? eq_rows - res.Rows() : 0;
    res = res.ScaleCardinality(d > 0 ? eq_rows - (d / 2) - (d % 2) : eq_rows);
  }
  return res;
}

TableStatistics IndexOnlyStats(const TableStatistics& src, const Schema& sc,
                               const Index& idx) {
  std::vector<ColumnStats> cols;
  cols.reserve(idx.sc_.key_.size() + idx.sc_.include_.size());
  ForEachSlot(idx, [&](slot_t s) {
    const bool in_sc = s < sc.ColumnCount();
    cols.push_back(
        (in_sc && s < src.Columns())
            ? src.Column(s)
            : ColumnStats(in_sc ? sc.GetColumn(s).Type() : ValueType::kNull));
  });
  TableStatistics res(Schema("", {}));
  res.Assign(src.Rows(), std::move(cols));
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
      stats_(
          IndexOnlyStats(begin_key.empty() && end_key.empty()
                             ? ts
                             : IndexRangeStats(ts, index, begin_key, end_key),
                         table.GetSchema(), index)),
      begin_key_(std::move(begin_key)),
      end_key_(std::move(end_key)),
      ascending_(ascending),
      where_(std::move(where)),
      output_schema_(OutputSchema()),
      provided_order_(std::move(provided_order)) {
  if (IsUniquePoint(index_, begin_key_, end_key_)) {
    stats_ = stats_.ScaleCardinality(1);
  }
}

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
  return IsUniquePoint(index_, begin_key_, end_key_) ? 1 : stats_.Rows();
}

bool IndexOnlyScanPlan::IsOrderedBy(const Exprs& e, const Bools& a) const {
  return IsOrderedBy(e, a, {});
}

bool IndexOnlyScanPlan::IsOrderedBy(const Exprs& exprs, const Bools& asc,
                                    const OptBools& nf) const {
  if (exprs.empty() || exprs.size() != asc.size()) {
    return false;
  }
  const Schema& sc = table_.GetSchema();
  const std::string_view rel = sc.Name();
  size_t skip = 0;
  if (!begin_key_.empty() && !end_key_.empty()) {
    Cols pinned;
    const size_t n =
        std::min({index_.sc_.key_.size(), begin_key_.size(), end_key_.size()});
    for (size_t k = 0; k < n && KeyPinned(begin_key_, end_key_, k); ++k) {
      const Column& c = sc.GetColumn(index_.sc_.key_[k]);
      if (index_.sc_.KeyCollation(k) == Collation::kCaseInsensitive ||
          IsComp(c.Type()) || IsCi(c)) {
        break;
      }
      pinned.push_back(c.Name());
    }
    while (skip < exprs.size() && !pinned.empty() && exprs[skip] &&
           exprs[skip]->Type() == TypeTag::kColumnValue &&
           std::ranges::any_of(
               pinned,
               [&](const ColumnName& p) {
                 return ColMatches(exprs[skip]->AsColumnValue().GetColumnName(),
                                   p, rel);
               })) {
      ++skip;
    }
    if (skip == exprs.size()) {
      return true;
    }
  }
  const size_t rem = exprs.size() - skip;
  if (provided_order_.empty() || rem > provided_order_.size()) {
    return false;
  }
  for (size_t i = 0; i < rem; ++i) {
    const size_t j = skip + i;
    const bool rnf = j < nf.size() ? nf[j].value_or(asc[j]) : asc[j];
    const int off = sc.Offset(provided_order_[i]);
    if (rnf != ascending_ || asc[j] != ascending_ || !exprs[j] ||
        exprs[j]->Type() != TypeTag::kColumnValue ||
        !ColMatches(exprs[j]->AsColumnValue().GetColumnName(),
                    provided_order_[i], rel) ||
        (off >= 0 && IsComp(sc.GetColumn(off).Type()))) {
      return false;
    }
  }
  return KeyOrderIsSound(sc, index_, stats_, begin_key_, end_key_,
                         std::span{provided_order_}.first(rem));
}

Collation IndexOnlyScanPlan::OrderCollation() const {
  const Schema& sc = table_.GetSchema();
  return std::ranges::any_of(
             provided_order_,
             [&](const ColumnName& c) {
               const int o = sc.Offset(c);
               return o >= 0 && IsCi(sc.GetColumn(static_cast<size_t>(o)));
             })
             ? Collation::kCaseInsensitive
             : Collation::kNone;
}

void IndexOnlyScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  o << "IndexOnlyScan: " << table_.GetSchema().Name() << " with " << index_
    << " (estimated rows: " << AccessRowCount() << ")";
}

std::string IndexOnlyScanPlan::ToString() const {
  return "IndexOnlyScan: " + std::string(table_.GetSchema().Name()) + " with " +
         index_.sc_.name_ +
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
