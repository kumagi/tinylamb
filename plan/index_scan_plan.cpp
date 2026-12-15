/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "index_scan_plan.hpp"

#include <algorithm>
#include <cmath>
#include <ostream>
#include <ranges>
#include <sstream>
#include <string_view>
#include <unordered_map>

#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {

namespace rg = std::ranges;
using BO = BinaryOperation;
using Bools = std::vector<bool>;
using CN = ColumnName;
using Cols = std::vector<CN>;
using Expr = Expression;
using Exprs = std::vector<Expr>;
using OptBools = std::vector<std::optional<bool>>;
using TT = TypeTag;
using Vals = std::vector<Value>;
using KeyRange = std::pair<Vals, Vals>;
using VT = ValueType;

constexpr auto kCi = static_cast<uint8_t>(Collation::kCaseInsensitive);
constexpr auto kBin = static_cast<uint8_t>(Collation::kBinary);
double ToD(auto x) { return static_cast<double>(x); }
size_t ToSz(auto x) { return static_cast<size_t>(x); }
slot_t ToSlot(auto x) { return static_cast<slot_t>(x); }
bool IsComp(VT t) { return t == VT::kArray || t == VT::kStruct; }
bool IsCi(const Column& c) { return c.GetCollation() == kCi; }
bool IsCol(const Expr& e) { return e && e->Type() == TT::kColumnValue; }
const CN& AsCol(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
const Value* BoundConst(const Expr& e) {
  return (e && e->Type() == TT::kConstantValue)
             ? &e->AsConstantValue().GetValue()
             : nullptr;
}
bool IsBinVc(const Schema& sc, const Index& idx, size_t k) {
  const Column& c = sc.GetColumn(idx.sc_.key_[k]);
  return c.Type() == VT::kVarChar && !c.IsInterval() && !IsCi(c) &&
         idx.sc_.KeyCollation(k) != Collation::kCaseInsensitive;
}
bool KeyPinned(const Vals& lo, const Vals& hi, size_t k) {
  return k < lo.size() && k < hi.size() && !lo[k].IsNull() && !hi[k].IsNull() &&
         lo[k] == hi[k] &&
         !(lo[k].type == VT::kDouble && std::isnan(lo[k].value.double_value));
}
bool PrefixPinned(const Vals& lo, const Vals& hi, size_t n) {
  return rg::all_of(std::views::iota(size_t{0}, n),
                    [&](size_t k) { return KeyPinned(lo, hi, k); });
}
size_t FindKeyPos(const Schema& sc, const Index& idx, const CN& name) {
  const auto& ks = idx.sc_.key_;
  const auto it =
      rg::find_if(ks, [&](slot_t s) { return sc.GetColumn(s).Name() == name; });
  return ToSz(it - ks.begin());
}
bool ColMatches(const CN& req, const CN& prov, std::string_view rel) {
  const std::string_view r = prov.schema.empty() ? rel : prov.schema;
  return req.name == prov.name && (req.schema.empty() || req.schema == r);
}
bool AllUniquePts(const Index& idx, const std::vector<KeyRange>& rs) {
  return idx.IsUnique() && rg::all_of(rs, [&](const auto& r) {
           return r.first.size() == idx.sc_.key_.size() && r.first == r.second;
         });
}

bool AffineCol(const Expr& e, const CN& tgt, int64_t* mult) {
  if (IsCol(e)) {
    if (mult != nullptr) {
      *mult = 1;
    }
    return AsCol(e) == tgt;
  }
  if (!e || e->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  const Value* rhs = b.Op() == BO::kMultiply ? BoundConst(b.Right()) : nullptr;
  return rhs && rhs->type == VT::kInt64 && AffineCol(b.Left(), tgt, mult) &&
         !__builtin_mul_overflow(*mult, rhs->value.int_value, mult);
}

bool OrderMatches(const Cols& prov, bool sasc, const Exprs& exprs,
                  const Bools& asc, const OptBools& nf, size_t skip,
                  const Schema& sc) {
  const size_t rem = exprs.size() - skip;
  if (prov.empty() || rem == 0 || rem > prov.size()) {
    return false;
  }
  for (size_t i = 0; i < rem; ++i) {
    const size_t j = skip + i;
    const bool rnf = j < nf.size() ? nf[j].value_or(asc[j]) : asc[j];
    if (!exprs[j] || rnf != sasc) {
      return false;
    }
    if (exprs[j]->Type() == TT::kColumnValue) {
      if (asc[j] != sasc || !ColMatches(AsCol(exprs[j]), prov[i], sc.Name())) {
        return false;
      }
      continue;
    }
    const int off = sc.Offset(prov[i]);
    const VT t = off >= 0 ? sc.GetColumn(off).Type() : VT::kNull;
    int64_t m = 1;
    if ((t != VT::kInt64 && t != VT::kDouble) ||
        !AffineCol(exprs[j], prov[i], &m) || m == 0 ||
        (t == VT::kInt64 && m != 1) || asc[j] != (m > 0 ? sasc : !sasc)) {
      return false;
    }
  }
  return true;
}

TableStatistics IndexRangeStats(const TableStatistics& src, const Index& idx,
                                const Vals& beg, const Vals& end) {
  TableStatistics res = src;
  size_t eq_rows = res.Rows(), eq_keys = 0;
  const size_t n =
      std::min(idx.sc_.key_.size(), std::max(beg.size(), end.size()));
  for (size_t i = 0; i < n; ++i) {
    const slot_t s = idx.sc_.key_[i];
    const Value lo = i < beg.size() ? beg[i] : Value();
    const Value hi = i < end.size() ? end[i] : Value();
    const size_t before = res.Rows();
    res = res.TransformBy(static_cast<int>(s), lo, hi);
    if (lo.IsNull() && !hi.IsNull() && ToSz(s) < src.Columns() &&
        src.Rows() > 0 && !src.Column(s).Unmeasured() &&
        src.Column(s).NullCount() > 0) {
      const size_t nulls = ToSz(std::ceil(
          ToD(before) * (ToD(src.Column(s).NullCount()) / ToD(src.Rows()))));
      if (const size_t tot = std::min(before, res.Rows() + nulls);
          tot > res.Rows()) {
        res = res.ScaleCardinality(tot);
      }
    }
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

double PrefixFreq(const TableStatistics& st, const Index& idx, const Vals& k) {
  if (st.Rows() == 0 || k.empty()) {
    return 0.0;
  }
  double rows = ToD(st.Rows());
  for (size_t i = 0; i < std::min(k.size(), idx.sc_.key_.size()); ++i) {
    const slot_t s = idx.sc_.key_[i];
    if (s >= st.Columns() || k[i].IsNull() ||
        st.Column(s).NonNullCount() == 0) {
      return 0.0;
    }
    const auto& c = st.Column(s);
    rows *= std::clamp(c.EstimateEqual(k[i]) / ToD(c.NonNullCount()), 0.0, 1.0);
  }
  return std::min(rows, ToD(st.Rows()));
}

size_t PointUnionRows(const TableStatistics& st, const Index& idx,
                      const std::vector<KeyRange>& rs) {
  if (st.Rows() == 0 || rs.empty() || AllUniquePts(idx, rs)) {
    return (st.Rows() == 0 || rs.empty()) ? 0 : rs.size();
  }
  double rows = 0.0;
  for (const auto& r : rs) {
    rows += PrefixFreq(st, idx, r.first);
  }
  return ToSz(std::ceil(rows));
}

void WriteKey(std::ostream& o, const Vals& k, std::string_view empty) {
  if (k.size() <= 1) {
    k.empty() ? (o << empty) : (o << k.front());
    return;
  }
  o << "(";
  for (size_t i = 0; i < k.size(); ++i) {
    o << (i > 0 ? ", " : "") << k[i];
  }
  o << ")";
}

struct BoundRange {
  std::optional<Value> min, max;
  [[nodiscard]] bool IsEq() const { return min && max && *min == *max; }
  void TMin(const Value& v, bool inc = false) {
    min = (!min || (inc ? *min <= v : *min < v)) ? v : min;
  }
  void TMax(const Value& v, bool inc = false) {
    max = (!max || (inc ? v <= *max : v < *max)) ? v : max;
  }
  void Update(BO op, const Value& v, bool rhs) {
    if (v.IsNull() || v.IsCaseInsensitive() || IsComp(v.type)) {
      return;
    }
    const bool lt = op == BO::kLessThan || op == BO::kLessThanEquals;
    const bool inc = op == BO::kLessThanEquals || op == BO::kGreaterThanEquals;
    if (op == BO::kEquals) {
      min = max = v;
    } else if (lt || op == BO::kGreaterThan || op == BO::kGreaterThanEquals) {
      (rhs == lt) ? TMax(v, inc) : TMin(v, inc);
    }
  }
};
std::optional<Value> BoundForCol(const Column& c, const Value& v) {
  const bool ci = IsCi(c);
  if (v.IsNull() || v.type != c.Type() || v.IsUnsigned() != c.IsUnsigned() ||
      IsComp(c.Type()) ||
      (ci ? v.Collation() == kBin : v.IsCaseInsensitive())) {
    return std::nullopt;
  }
  return (ci && v.type == VT::kVarChar && !v.IsInterval())
             ? Value(FoldCaseForCollation(v.value.varchar_value))
             : v;
}
std::optional<std::pair<std::string, std::string>> LikeBounds(
    std::string_view pat, bool ci) {
  const auto raw = pat.substr(0, pat.find_first_of("%_\\"));
  if (raw.empty() || rg::any_of(raw, [](char b) {
        return static_cast<unsigned char>(b) >= 0x80;
      })) {
    return std::nullopt;
  }
  std::string lo = ci ? FoldCaseForCollation(raw) : std::string(raw);
  if (static_cast<unsigned char>(lo.back()) == 0x7f) {
    return std::nullopt;
  }
  std::string hi = lo;
  ++hi.back();
  return std::pair{std::move(lo), std::move(hi)};
}
std::optional<Value> MinNonNull(const Column& c) {
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  const VT t = c.Type();
  return t == VT::kInt64
             ? (c.IsUnsigned() ? Value(int64_t{0}).WithUnsigned() : Value(kMin))
         : t == VT::kDate    ? Value::DateFromDays(kMin)
         : t == VT::kVarChar ? Value(std::string())
         : t == VT::kBytes   ? Value::Bytes(std::string())
         : t == VT::kDouble  ? Value(-std::numeric_limits<double>::infinity())
                             : std::optional<Value>{};
}

}  // namespace

IndexScanPlan::IndexScanPlan(const Table& tbl, const Index& idx,
                             const TableStatistics& ts, Vals beg, Vals end,
                             bool asc, Expr where, Cols ord, bool lock,
                             bool wait, size_t lim)
    : table_(tbl),
      index_(idx),
      stats_(beg.empty() && end.empty() ? ts
                                        : IndexRangeStats(ts, idx, beg, end)),
      begin_key_(std::move(beg)),
      end_key_(std::move(end)),
      ascending_(asc),
      lock_rows_(lock),
      wait_for_write_intent_(wait),
      limit_hint_(lim),
      where_(std::move(where)),
      provided_order_(std::move(ord)) {}
IndexScanPlan::IndexScanPlan(const Table& tbl, const Index& idx,
                             const TableStatistics& ts,
                             std::vector<KeyRange> rs, bool asc, Expr where,
                             Cols ord, bool lock, bool wait)
    : table_(tbl),
      index_(idx),
      stats_(ts.ScaleCardinality(PointUnionRows(ts, idx, rs))),
      point_ranges_(std::move(rs)),
      ascending_(asc),
      lock_rows_(lock),
      wait_for_write_intent_(wait),
      where_(std::move(where)),
      provided_order_(std::move(ord)) {}

const Schema& IndexScanPlan::GetSchema() const { return table_.GetSchema(); }
size_t IndexScanPlan::AccessRowCount() const { return EmitRowCount(); }
size_t IndexScanPlan::EmitRowCount() const {
  if (!point_ranges_.empty()) {
    return (begin_key_.empty() && AllUniquePts(index_, point_ranges_))
               ? point_ranges_.size()
               : stats_.Rows();
  }
  return (index_.IsUnique() && begin_key_ == end_key_ &&
          begin_key_.size() == index_.sc_.key_.size())
             ? 1
             : stats_.Rows();
}

bool IndexScanPlan::DoubleKeyOrderIsSound() const noexcept {
  const auto& ks = index_.sc_.key_;
  if (provided_order_.empty() || ks.empty()) {
    return true;
  }
  const Schema& sc = table_.GetSchema();
  const size_t kp = provided_order_.size() == 1
                        ? FindKeyPos(sc, index_, provided_order_.front())
                        : ks.size();
  if (kp == ks.size() || sc.GetColumn(ks[kp]).Type() != VT::kDouble) {
    return kp != ks.size();
  }
  const slot_t s = ks[kp];
  const auto fin = [&](const Vals& lo, const Vals& hi) {
    return PrefixPinned(lo, hi, kp) && hi.size() > kp &&
           hi[kp].type == VT::kDouble &&
           std::isfinite(hi[kp].value.double_value);
  };
  if ((!end_key_.empty() && fin(begin_key_, end_key_)) ||
      (!point_ranges_.empty() && rg::all_of(point_ranges_, [&](const auto& r) {
        return fin(r.first, r.second);
      }))) {
    return true;
  }
  if (ToSz(s) >= stats_.Columns() || stats_.Column(s).Unmeasured()) {
    return false;
  }
  const auto& col = stats_.Column(s);
  const auto& lo = col.LowestValues();
  return col.NonNullCount() == 0 ||
         (!lo.empty() && lo.front().value.type == VT::kDouble &&
          std::isfinite(lo.front().value.value.double_value));
}

bool IndexScanPlan::VarCharKeyOrderIsSound(size_t n) const noexcept {
  const auto& ks = index_.sc_.key_;
  if (provided_order_.empty() || ks.empty() || n == 0) {
    return true;
  }
  const Schema& sc = table_.GetSchema();
  const bool enums = HasComplianceEnumRanks();
  const size_t lim = std::min(n, provided_order_.size());
  if (!rg::all_of(std::views::iota(size_t{1}, lim), [&](size_t i) {
        const size_t p = FindKeyPos(sc, index_, provided_order_[i]);
        return p < ks.size() && !(enums && IsBinVc(sc, index_, p));
      })) {
    return false;
  }
  const size_t kp = FindKeyPos(sc, index_, provided_order_.front());
  if (kp == ks.size() || !enums || !IsBinVc(sc, index_, kp)) {
    return kp != ks.size();
  }
  const auto ok = [&](const Vals& lk, const Vals& hk) {
    const auto vc = [&](const Vals& k) {
      return k.size() > kp && k[kp].type == VT::kVarChar && !k[kp].IsInterval();
    };
    const bool lo = vc(lk), hi = vc(hk);
    return PrefixPinned(lk, hk, kp) &&
           !VarCharBandMayContainComplianceEnum(
               lo ? lk[kp].AsStringView() : std::string_view{}, lo,
               hi ? hk[kp].AsStringView() : std::string_view{}, hi);
  };
  return !point_ranges_.empty()
             ? rg::all_of(point_ranges_,
                          [&](const auto& r) { return ok(r.first, r.second); })
             : ok(begin_key_, end_key_);
}

bool IndexScanPlan::IsOrderedBy(const Exprs& e, const Bools& a) const {
  return IsOrderedBy(e, a, {});
}
bool IndexScanPlan::IsOrderedBy(const Exprs& exprs, const Bools& asc,
                                const OptBools& nf) const {
  if (exprs.empty() || exprs.size() != asc.size()) {
    return false;
  }
  const Schema& sc = table_.GetSchema();
  size_t skip = 0;
  if (point_ranges_.empty() && !begin_key_.empty() && !end_key_.empty()) {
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
    const auto pin = [&](const CN& p) {
      return ColMatches(AsCol(exprs[skip]), p, sc.Name());
    };
    while (skip < exprs.size() && IsCol(exprs[skip]) &&
           rg::any_of(pinned, pin)) {
      ++skip;
    }
  }
  const size_t rem = exprs.size() - skip;
  return rem == 0 ||
         (OrderMatches(provided_order_, ascending_, exprs, asc, nf, skip, sc) &&
          DoubleKeyOrderIsSound() && VarCharKeyOrderIsSound(rem) &&
          rg::none_of(std::views::iota(size_t{0}, rem), [&](size_t i) {
            const int off = sc.Offset(provided_order_[i]);
            return off >= 0 && IsComp(sc.GetColumn(off).Type());
          }));
}

Collation IndexScanPlan::OrderCollation() const {
  const Schema& sc = table_.GetSchema();
  const bool ci = rg::any_of(provided_order_, [&](const CN& c) {
    const int o = sc.Offset(c);
    return o >= 0 && IsCi(sc.GetColumn(ToSz(o)));
  });
  return ci ? Collation::kCaseInsensitive : Collation::kNone;
}

void IndexScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  o << "IndexScan: " << table_.GetSchema().Name();
  if (!point_ranges_.empty()) {
    o << " x" << point_ranges_.size() << " points";
  } else if (!begin_key_.empty() || !end_key_.empty()) {
    o << " [";
    WriteKey(o, begin_key_, "-inf");
    o << "..";
    WriteKey(o, end_key_, "+inf");
    o << "]";
  }
  o << (ascending_ ? "" : " reverse")
    << " (estimated rows: " << AccessRowCount() << ")";
}
std::string IndexScanPlan::ToString() const {
  std::ostringstream oss;
  Dump(oss, 0);
  return oss.str();
}
void IndexSkipScanPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(ToSz(indent)) << "IndexSkipScan\n";
  DumpChild(o, *inner_, indent + 2);
}
std::string IndexSkipScanPlan::ToString() const { return "IndexSkipScan"; }
bool IndexScanPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(where_);
}
bool IndexScanPlan::InstallParameterSlots(const Vals&, size_t*, Exprs* slots) {
  return CollectParameterSlots(&where_, slots);
}

ReboundIndexKeys ReboundIndexKeysFromPredicate(const Expr& pred,
                                               const Schema& sc,
                                               const Index& idx,
                                               bool want_points) {
  ReboundIndexKeys keys;
  if (!pred) {
    return keys;
  }
  const auto coff = [&](const Expr& e) {
    return IsCol(e) ? sc.Offset(AsCol(e)) : -1;
  };
  std::unordered_map<slot_t, BoundRange> ranges;
  std::unordered_map<slot_t, Vals> pts_map;
  for (const Expr& conj : SplitConjuncts(pred)) {
    if (!conj) {
      continue;
    }
    if (conj->Type() == TT::kInExp) {
      const auto& in = conj->AsInExpression();
      const int off = in.list_.empty() ? -1 : coff(in.child_);
      if (off < 0) {
        continue;
      }
      const Column& col = sc.GetColumn(ToSz(off));
      Vals pts;
      bool ok = true;
      for (const Expr& item : in.list_) {
        const Value* pt = BoundConst(item);
        if (!pt || pt->IsNull()) {
          continue;
        }
        const auto b = BoundForCol(col, *pt);
        if (!b) {
          ok = false;
          break;
        }
        pts.push_back(*b);
      }
      if (ok && !pts.empty()) {
        auto& dst = pts_map[ToSlot(off)];
        dst.insert(dst.end(), pts.begin(), pts.end());
      }
    } else if (conj->Type() == TT::kUnaryExp) {
      const auto& u = conj->AsUnaryExpression();
      const int off = u.Op() == UnaryOperation::kIsNull ? coff(u.Child()) : -1;
      if (const auto b =
              off >= 0 ? MinNonNull(sc.GetColumn(ToSz(off))) : std::nullopt) {
        ranges[ToSlot(off)].TMax(*b);
      }
    } else if (conj->Type() == TT::kBinaryExp) {
      const auto& bin = conj->AsBinaryExpression();
      if (bin.Op() == BO::kLike) {
        const int off = coff(bin.Left());
        const Value* pat = BoundConst(bin.Right());
        if (off < 0 || !pat || pat->IsNull() || pat->type != VT::kVarChar) {
          continue;
        }
        const Column& col = sc.GetColumn(ToSz(off));
        const bool ci = IsCi(col);
        const bool ok =
            col.Type() == VT::kVarChar &&
            (ci ? pat->Collation() != kBin : !pat->IsCaseInsensitive());
        const auto b =
            ok ? LikeBounds(pat->value.varchar_value, ci) : std::nullopt;
        if (b) {
          ranges[ToSlot(off)].TMin(Value(std::string(b->first)));
          ranges[ToSlot(off)].TMax(Value(std::string(b->second)));
        }
        continue;
      }
      if (!IsComparison(bin.Op()) || !bin.Left() || !bin.Right()) {
        continue;
      }
      const Value* rc = BoundConst(bin.Right());
      const bool on_r = IsCol(bin.Left()) && rc != nullptr;
      const Value* c =
          on_r ? rc : (IsCol(bin.Right()) ? BoundConst(bin.Left()) : nullptr);
      const int off = c ? coff(on_r ? bin.Left() : bin.Right()) : -1;
      if (const auto b = (off >= 0 && !c->IsNull())
                             ? BoundForCol(sc.GetColumn(ToSz(off)), *c)
                             : std::nullopt) {
        ranges[ToSlot(off)].Update(bin.Op(), *b, on_r);
      }
    }
  }
  const auto& ks = idx.sc_.key_;
  if (want_points) {
    Vals prefix;
    size_t pos = 0;
    for (; pos < ks.size() && !pts_map.contains(ks[pos]); ++pos) {
      const auto it = ranges.find(ks[pos]);
      if (it == ranges.end() || !it->second.IsEq()) {
        return keys;
      }
      prefix.push_back(*it->second.min);
    }
    if (pos >= ks.size() || ranges.contains(ks[pos])) {
      return keys;
    }
    Vals vals = pts_map.at(ks[pos]);
    rg::sort(vals, [](const auto& a, const auto& b) {
      return CompareForOrderBy(a, b) < 0;
    });
    vals.erase(rg::unique(vals,
                          [](const auto& a, const auto& b) {
                            return CompareForOrderBy(a, b) == 0;
                          })
                   .begin(),
               vals.end());
    for (const Value& v : vals) {
      Vals k = prefix;
      k.push_back(v);
      keys.point_ranges.emplace_back(k, k);
    }
    return keys;
  }
  for (const slot_t s : ks) {
    const auto it = ranges.find(s);
    if (it == ranges.end()) {
      break;
    }
    if (it->second.min) {
      keys.begin_key.push_back(*it->second.min);
    }
    if (it->second.max) {
      keys.end_key.push_back(*it->second.max);
    }
    if (!it->second.IsEq()) {
      break;
    }
  }
  return keys;
}

}  // namespace tinylamb
