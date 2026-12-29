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
#include "table/table.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"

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
  return c.Type() == VT::kVarChar && !IsCi(c) &&
         idx.sc_.KeyCollation(k) != Collation::kCaseInsensitive;
}
bool AllUniquePts(const Index& idx, const std::vector<KeyRange>& rs) {
  return idx.IsUnique() && rg::all_of(rs, [&](const auto& r) {
           return r.first.size() == idx.sc_.key_.size() && r.first == r.second;
         });
}

int CompareKeyVec(const Vals& a, const Vals& b) {
  const size_t n = std::min(a.size(), b.size());
  for (size_t i = 0; i < n; ++i) {
    if (const int c = CompareForOrderBy(a[i], b[i]); c != 0) {
      return c;
    }
  }
  return a.size() < b.size() ? -1 : (a.size() > b.size() ? 1 : 0);
}

bool PointRangesStrictlyAscending(const std::vector<KeyRange>& rs) {
  if (rs.size() <= 1) {
    return true;
  }
  const size_t key_len = rs.front().first.size();
  if (key_len == 0) {
    return false;
  }
  for (size_t i = 0; i < rs.size(); ++i) {
    if (rs[i].first.size() != key_len || rs[i].second.size() != key_len ||
        CompareKeyVec(rs[i].first, rs[i].second) > 0) {
      return false;
    }
    if (i > 0 && CompareKeyVec(rs[i - 1].second, rs[i].first) >= 0) {
      return false;
    }
  }
  return true;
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
  return rhs != nullptr && rhs->type == VT::kInt64 &&
         AffineCol(b.Left(), tgt, mult) &&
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
      if (asc[j] != sasc ||
          !plan_detail::IndexColMatches(AsCol(exprs[j]), prov[i], sc.Name())) {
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

double PrefixFreq(const TableStatistics& st, const Index& idx, const Vals& k) {
  const size_t live_sz = st.LiveRows();
  if (live_sz == 0 || k.empty()) {
    return 0.0;
  }
  const double live = ToD(live_sz);
  const size_t n = std::min(k.size(), idx.sc_.key_.size());
  if (st.Rows() == 0) {
    return std::min(live, std::max(1.0, live * std::pow(0.1, ToD(n))));
  }
  double rows = live;
  for (size_t i = 0; i < n; ++i) {
    const slot_t s = idx.sc_.key_[i];
    if (s >= st.Columns() || k[i].IsNull() ||
        st.Column(s).NonNullCount() == 0) {
      return 0.0;
    }
    const auto& c = st.Column(s);
    // Keep `NonNullCount()` (measured against `st.Rows()`) as denominator.
    rows *= std::clamp(c.EstimateEqual(k[i]) / ToD(c.NonNullCount()), 0.0, 1.0);
  }
  return std::min(rows, live);
}

size_t PointUnionRows(const TableStatistics& st, const Index& idx,
                      const std::vector<KeyRange>& rs) {
  if (st.LiveRows() == 0 || rs.empty() || AllUniquePts(idx, rs)) {
    return (st.LiveRows() == 0 || rs.empty()) ? 0 : rs.size();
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

}  // namespace

namespace plan_detail {

bool IndexKeyPinned(const Vals& lo, const Vals& hi, size_t k) {
  return k < lo.size() && k < hi.size() && !lo[k].IsNull() && !hi[k].IsNull() &&
         lo[k] == hi[k] &&
         (lo[k].type != VT::kDouble || !std::isnan(lo[k].value.double_value));
}

bool IndexPrefixPinned(const Vals& lo, const Vals& hi, size_t n) {
  return rg::all_of(std::views::iota(size_t{0}, n),
                    [&](size_t k) { return IndexKeyPinned(lo, hi, k); });
}

size_t FindIndexKeyPos(const Schema& sc, const Index& idx, const CN& name) {
  const auto& ks = idx.sc_.key_;
  const auto it =
      rg::find_if(ks, [&](slot_t s) { return sc.GetColumn(s).Name() == name; });
  return ToSz(it - ks.begin());
}

bool IndexColMatches(const CN& req, const CN& prov, std::string_view rel) {
  const std::string_view r = prov.schema.empty() ? rel : prov.schema;
  return req.name == prov.name && (req.schema.empty() || req.schema == r);
}

bool IndexKeyOrderIsSound(const Schema& sc, const Index& idx,
                          const TableStatistics& /*st*/, const Vals& lo,
                          const Vals& hi, std::span<const CN> prov) {
  const auto& ks = idx.sc_.key_;
  if (prov.empty() || ks.empty()) {
    return true;
  }
  const bool enums = HasComplianceEnumRanks();
  for (const CN& n : prov.subspan(1)) {
    const size_t p = FindIndexKeyPos(sc, idx, n);
    if (p == ks.size() || sc.GetColumn(ks[p]).Type() == VT::kDouble ||
        (enums && IsBinVc(sc, idx, p))) {
      return false;
    }
  }
  const size_t kp = FindIndexKeyPos(sc, idx, prov.front());
  if (kp == ks.size()) {
    return false;
  }
  const bool pinned = IndexPrefixPinned(lo, hi, kp);
  if (sc.GetColumn(ks[kp]).Type() == VT::kDouble) {
    // Match IndexScanPlan::DoubleKeyOrderIsSound: memcomparable encoding puts
    // NaN above every finite value, so only a pinned finite upper bound proves
    // NaN absence without relying on revocable/stale table statistics.
    const bool fin_hi = pinned && hi.size() > kp &&
                        hi[kp].type == VT::kDouble &&
                        std::isfinite(hi[kp].value.double_value);
    if (!fin_hi) {
      return false;
    }
  }
  if (enums && IsBinVc(sc, idx, kp)) {
    const auto vc = [&](const Vals& v) {
      return v.size() > kp && v[kp].type == VT::kVarChar;
    };
    const bool has_lo = vc(lo), has_hi = vc(hi);
    return pinned &&
           !VarCharBandMayContainComplianceEnum(
               has_lo ? lo[kp].AsStringView() : std::string_view{}, has_lo,
               has_hi ? hi[kp].AsStringView() : std::string_view{}, has_hi);
  }
  return true;
}

TableStatistics IndexRangeStats(const TableStatistics& src, const Index& idx,
                                const Vals& beg, const Vals& end) {
  TableStatistics res = src;
  size_t eq_rows = res.Rows(), eq_keys = 0;
  const size_t n =
      std::min(idx.sc_.key_.size(), std::max(beg.size(), end.size()));
  std::vector<size_t> range_nulls(n, 0);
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
      const size_t nn_only = res.Rows();
      if (const size_t tot = std::min(before, nn_only + nulls); tot > nn_only) {
        range_nulls[i] = tot - nn_only;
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
  // Clip key-column distributions along the equality-pinned prefix plus the
  // first range-bounded key column (later columns are not independently
  // bounded once an earlier key spans a range).
  if (n > 0 && res.Columns() > 0) {
    const auto usable_bound = [](const Value& v) {
      return !v.IsNull() && !IsComp(v.type) &&
             !(v.type == VT::kDouble && std::isnan(v.value.double_value));
    };
    std::vector<ColumnStats> cols;
    bool clipped = false;
    for (size_t i = 0; i < n; ++i) {
      const slot_t s = idx.sc_.key_[i];
      const Value lo = i < beg.size() ? beg[i] : Value();
      const Value hi = i < end.size() ? end[i] : Value();
      const bool has_lo = usable_bound(lo);
      const bool has_hi = usable_bound(hi);
      if ((has_lo || has_hi) && ToSz(s) < res.Columns() &&
          res.Column(s).IsMeasured()) {
        if (!clipped) {
          cols.reserve(res.Columns());
          for (size_t c = 0; c < res.Columns(); ++c) {
            cols.push_back(res.Column(c));
          }
          clipped = true;
        }
        ColumnStats& cs = cols[ToSz(s)];
        // Update counts before ClipToRange so ClipToRange renormalizes
        // dist_scale_ against the post-range non_null_count_.
        const size_t src_ndv =
            ToSz(s) < src.Columns() ? src.Column(s).Distinct() : 0;
        const auto clamp_ndv = [&](size_t nn) {
          size_t ndv = cs.Distinct();
          if (nn > 0 && ndv == 0 && src_ndv > 0) {
            ndv = 1;
          }
          return nn == 0 ? 0 : std::min(ndv, nn);
        };
        if (has_lo && has_hi && lo == hi) {
          const size_t nn = res.Rows();
          cs.SetCounts(nn, 0, nn > 0 ? 1 : 0);
        } else if (has_lo) {
          const size_t nn = res.Rows();
          cs.SetCounts(nn, 0, clamp_ndv(nn));
        } else if (range_nulls[i] > 0 && range_nulls[i] <= res.Rows()) {
          const size_t nn = res.Rows() - range_nulls[i];
          cs.SetCounts(nn, range_nulls[i], clamp_ndv(nn));
        } else if (cs.NullCount() == 0) {
          const size_t nn = res.Rows();
          cs.SetCounts(nn, 0, clamp_ndv(nn));
        }
        cs.ClipToRange(has_lo ? std::optional<Value>(lo) : std::nullopt, true,
                       has_hi ? std::optional<Value>(hi) : std::nullopt, true);
      }
      if (!(has_lo && has_hi && lo == hi)) {
        break;
      }
    }
    if (clipped) {
      const size_t rows = res.Rows();
      const bool measured = res.IsMeasured();
      res.Assign(rows, std::move(cols), /*layout_generation=*/0, measured);
    }
  }
  if (src.LiveRows() != src.Rows()) {
    const size_t live = src.LiveRows();
    if (src.Rows() > 0) {
      // `TransformBy` uses `EstimateCount` (no OOR extrapolation), so scaling
      // proportionally from `Rows()` to `LiveRows()` avoids double-scaling.
      size_t target = 0;
      if (res.Rows() > 0 && live > 0) {
        const double scaled = ToD(res.Rows()) * (ToD(live) / ToD(src.Rows()));
        target = (!std::isfinite(scaled) || scaled >= ToD(live))
                     ? live
                     : std::max<size_t>(1, ToSz(std::round(scaled)));
      }
      res = res.ScaleCardinality(target, /*is_subset=*/target <= res.Rows());
    } else if (live > 0) {
      const size_t target = std::max<size_t>(1, (live + 2) / 3);
      res = res.ScaleCardinality(target, /*is_subset=*/false);
    }
  }
  return res;
}

void FilterRange::Update(BO op, const Value& v, bool rhs) {
  if (v.IsNull() || v.IsCaseInsensitive() || IsComp(v.type)) {
    return;
  }
  const bool lt = op == BO::kLessThan || op == BO::kLessThanEquals;
  if (op == BO::kEquals) {
    TightenMin(v);
    TightenMax(v);
  } else if (lt || op == BO::kGreaterThan || op == BO::kGreaterThanEquals) {
    (rhs == lt) ? TightenMax(v) : TightenMin(v);
  }
}

std::optional<Value> BoundForCol(const Column& c, const Value& v) {
  const bool ci = IsCi(c);
  if (v.IsNull() || v.type != c.Type() || v.IsUnsigned() != c.IsUnsigned() ||
      IsComp(c.Type()) || c.IsVector() ||
      (ci ? v.Collation() == kBin : v.IsCaseInsensitive())) {
    return std::nullopt;
  }
  return (ci && v.type == VT::kVarChar)
             ? Value(FoldCaseForCollation(v.value.varchar_value))
             : v;
}

std::optional<std::pair<std::string, std::string>> LikePrefixBounds(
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
  switch (c.Type()) {
    case VT::kInt64:
      return c.IsUnsigned() ? Value(int64_t{0}).WithUnsigned() : Value(kMin);
    case VT::kDate:
      return Value::DateFromDays(kMin);
    case VT::kTimestamp:
      return Value::Timestamp(TimestampValue{
          .seconds = kTimestampMinSeconds, .nanos = 0, .reserved = 0});
    case VT::kDatetime:
      return Value::Datetime(TimestampValue{
          .seconds = kTimestampMinSeconds, .nanos = 0, .reserved = 0});
    case VT::kTime:
      return Value::TimeFromNanos(kTimeMinNanos);
    case VT::kInterval:
      return Value::Interval(
          IntervalValue{.months = kMin, .days = kMin, .nanos = kMin});
    case VT::kVarChar:
      return Value(std::string());
    case VT::kBytes:
      return Value::Bytes(std::string());
    case VT::kDouble:
      return Value(-std::numeric_limits<double>::infinity());
    case VT::kNull:
    case VT::kArray:
    case VT::kStruct:
    case VT::kNumeric:
      return std::nullopt;
  }
  return std::nullopt;
}

FilterRangeMap ExtractFilterBounds(const Expr& pred, const Schema& sc,
                                   std::unordered_map<slot_t, Vals>* pts_out,
                                   Exprs* disjs, Exprs* rpreds) {
  FilterRangeMap ranges;
  const auto coff = [&](const Expr& e) {
    return IsCol(e) ? sc.Offset(AsCol(e)) : -1;
  };
  const auto rec = [&](const Expr& e) {
    if (rpreds != nullptr) {
      rpreds->push_back(e);
    }
  };
  for (const Expr& conj : SplitConjuncts(pred)) {
    if (!conj) {
      continue;
    }
    if (disjs != nullptr && conj->Type() == TT::kBinaryExp &&
        conj->AsBinaryExpression().Op() == BO::kOr) {
      disjs->push_back(conj);
    }
    if (pts_out != nullptr && conj->Type() == TT::kInExp) {
      const auto& in = conj->AsInExpression();
      const int off = in.list_.empty() ? -1 : coff(in.child_);
      if (off < 0 ||
          !rg::all_of(
              in.list_,
              [&](const Expr& it) { return BoundConst(it) != nullptr; })) {
        continue;
      }
      const Column& col = sc.GetColumn(ToSz(off));
      Vals pts;
      bool ok = true;
      for (const Expr& item : in.list_) {
        const Value* pt = BoundConst(item);
        if (pt == nullptr || pt->IsNull()) {
          continue;
        }
        const auto b = BoundForCol(col, *pt);
        if (!b) {
          ok = false;
          break;
        }
        pts.push_back(*b);
      }
      if (ok) {
        if (auto it = pts_out->find(ToSlot(off)); it != pts_out->end()) {
          // Conjunctive `x IN (...) AND x IN (...)` intersects candidate sets;
          // retain an empty vector so a later IN conjunct cannot widen it.
          Vals inter;
          for (Value& v : it->second) {
            if (rg::any_of(pts, [&](const Value& p) {
                  return CompareForOrderBy(v, p) == 0;
                })) {
              inter.push_back(std::move(v));
            }
          }
          it->second = std::move(inter);
        } else if (!pts.empty()) {
          (*pts_out)[ToSlot(off)] = std::move(pts);
        }
      }
      continue;
    }
    if (conj->Type() == TT::kUnaryExp) {
      const auto& u = conj->AsUnaryExpression();
      const int off = u.Op() == UnaryOperation::kIsNull ? coff(u.Child()) : -1;
      if (const auto b =
              off >= 0 ? MinNonNull(sc.GetColumn(ToSz(off))) : std::nullopt) {
        ranges[ToSlot(off)].TightenMax(*b);
        rec(conj);
      }
      continue;
    }
    if (conj->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& bin = conj->AsBinaryExpression();
    if (bin.Op() == BO::kLike && BoundConst(bin.Right()) != nullptr) {
      const int off = coff(bin.Left());
      const Value* pat = BoundConst(bin.Right());
      if (off < 0 || pat == nullptr || pat->IsNull() ||
          pat->type != VT::kVarChar) {
        continue;
      }
      const Column& col = sc.GetColumn(ToSz(off));
      const bool ci = IsCi(col);
      const bool ok =
          col.Type() == VT::kVarChar &&
          (ci ? pat->Collation() != kBin : !pat->IsCaseInsensitive());
      if (const auto b = ok ? LikePrefixBounds(pat->value.varchar_value, ci)
                            : std::nullopt) {
        ranges[ToSlot(off)].TightenMin(Value(std::string(b->first)));
        ranges[ToSlot(off)].TightenMax(Value(std::string(b->second)));
        rec(conj);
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
    const int off = c != nullptr ? coff(on_r ? bin.Left() : bin.Right()) : -1;
    if (const auto b = (off >= 0 && !c->IsNull())
                           ? BoundForCol(sc.GetColumn(ToSz(off)), *c)
                           : std::nullopt) {
      ranges[ToSlot(off)].Update(bin.Op(), *b, on_r);
      rec(conj);
    }
  }
  return ranges;
}

size_t IndexPinnedSkip(const Schema& sc, const Index& idx, const Vals& lo,
                       const Vals& hi, const Exprs& exprs) {
  if (lo.empty() || hi.empty()) {
    return 0;
  }
  Cols pinned;
  const size_t n = std::min({idx.sc_.key_.size(), lo.size(), hi.size()});
  for (size_t k = 0; k < n && IndexKeyPinned(lo, hi, k); ++k) {
    const Column& c = sc.GetColumn(idx.sc_.key_[k]);
    if (idx.sc_.KeyCollation(k) == Collation::kCaseInsensitive ||
        IsComp(c.Type()) || IsCi(c)) {
      break;
    }
    pinned.push_back(c.Name());
  }
  size_t skip = 0;
  while (skip < exprs.size() && IsCol(exprs[skip]) &&
         rg::any_of(
             pinned,
             [&](const CN& p) {
               return IndexColMatches(AsCol(exprs[skip]), p, sc.Name());
             })) {
    ++skip;
  }
  return skip;
}

Collation IndexOrderCollation(const Schema& sc, const Index& idx,
                              std::span<const CN> ord) {
  return rg::any_of(
             ord,
             [&](const CN& c) {
               const size_t kp = FindIndexKeyPos(sc, idx, c);
               if (kp < idx.sc_.key_.size() &&
                   idx.sc_.KeyCollation(kp) == Collation::kCaseInsensitive) {
                 return true;
               }
               const int o = sc.Offset(c);
               return o >= 0 && IsCi(sc.GetColumn(ToSz(o)));
             })
             ? Collation::kCaseInsensitive
             : Collation::kNone;
}

std::vector<KeyRange> BuildIndexPointRanges(
    const Index& idx, const FilterRangeMap& ranges,
    const std::unordered_map<slot_t, Vals>& pt_sets, bool allow_range_overlap,
    Vals* eq_prefix_out) {
  const auto& ks = idx.sc_.key_;
  Vals eq_vals;
  size_t pos = 0;
  for (; pos < ks.size() && !pt_sets.contains(ks[pos]); ++pos) {
    const auto it = ranges.find(ks[pos]);
    if (it == ranges.end() || !it->second.IsEq()) {
      if (eq_prefix_out != nullptr) {
        *eq_prefix_out = std::move(eq_vals);
      }
      return {};
    }
    const std::optional<Value>& min_val = it->second.min;
    if (!min_val.has_value()) {
      if (eq_prefix_out != nullptr) {
        *eq_prefix_out = std::move(eq_vals);
      }
      return {};
    }
    eq_vals.push_back(*min_val);
  }
  if (eq_prefix_out != nullptr) {
    *eq_prefix_out = eq_vals;
  }
  if (pos >= ks.size() || (!allow_range_overlap && ranges.contains(ks[pos]))) {
    return {};
  }
  Vals vals = pt_sets.at(ks[pos]);
  rg::sort(vals, [](const auto& a, const auto& b) {
    return CompareForOrderBy(a, b) < 0;
  });
  vals.erase(rg::unique(vals,
                        [](const auto& a, const auto& b) {
                          return CompareForOrderBy(a, b) == 0;
                        })
                 .begin(),
             vals.end());
  std::vector<KeyRange> rs;
  rs.reserve(vals.size());
  for (const Value& v : vals) {
    Vals k = eq_vals;
    k.push_back(v);
    rs.emplace_back(k, k);
  }
  return rs;
}

bool AllUniquePointRanges(const Index& idx, const std::vector<KeyRange>& rs) {
  return AllUniquePts(idx, rs);
}

bool PointRangesStrictlyAscending(const std::vector<KeyRange>& rs) {
  return ::tinylamb::PointRangesStrictlyAscending(rs);
}

size_t PointUnionRows(const TableStatistics& ts, const Index& idx,
                      const std::vector<KeyRange>& rs) {
  return ::tinylamb::PointUnionRows(ts, idx, rs);
}

}  // namespace plan_detail

IndexScanPlan::IndexScanPlan(const Table& table, const Index& index,
                             const TableStatistics& ts, Vals begin_key,
                             Vals end_key, bool ascending, Expr where,
                             Cols provided_order, bool lock_rows,
                             bool wait_for_write_intent, size_t limit_hint,
                             size_t skip_prefix_cols)
    : table_(table),
      index_(index),
      stats_(skip_prefix_cols > 0
                 ? ts.ScaleCardinality(
                       [&]() -> size_t {
                         const size_t live = ts.LiveRows();
                         if (skip_prefix_cols >= index.sc_.key_.size() ||
                             (begin_key.empty() && end_key.empty())) {
                           return live;
                         }
                         const slot_t s = index.sc_.key_[skip_prefix_cols];
                         const Value lo =
                             begin_key.empty() ? Value() : begin_key.front();
                         const Value hi =
                             end_key.empty() ? Value() : end_key.front();
                         if (live == 0 || ts.Rows() == 0 ||
                             ToSz(s) >= ts.Columns() ||
                             ts.Column(s).Unmeasured()) {
                           return live;
                         }
                         double est =
                             ts.EstimateCount(static_cast<int>(s), lo, hi);
                         if (!std::isfinite(est) || est < 0.0) {
                           return live;
                         }
                         if (live != ts.Rows()) {
                           est *= ToD(live) / ToD(ts.Rows());
                         }
                         return std::min(live, ToSz(std::ceil(est)));
                       }(),
                       /*is_subset=*/true)
                 : (begin_key.empty() && end_key.empty()
                        ? ts
                        : plan_detail::IndexRangeStats(ts, index, begin_key,
                                                       end_key))),
      begin_key_(std::move(begin_key)),
      end_key_(std::move(end_key)),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      limit_hint_(limit_hint),
      skip_prefix_cols_(skip_prefix_cols),
      where_(std::move(where)),
      provided_order_(std::move(provided_order)) {}
IndexScanPlan::IndexScanPlan(const Table& table, const Index& index,
                             const TableStatistics& ts,
                             std::vector<KeyRange> ranges, bool ascending,
                             Expr where, Cols provided_order, bool lock_rows,
                             bool wait_for_write_intent)
    : table_(table),
      index_(index),
      stats_(ts.ScaleCardinality(PointUnionRows(ts, index, ranges),
                                 /*is_subset=*/true)),
      point_ranges_(std::move(ranges)),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      where_(std::move(where)),
      provided_order_(std::move(provided_order)) {}

const Schema& IndexScanPlan::GetSchema() const { return table_.GetSchema(); }
size_t IndexScanPlan::AccessRowCount() const { return EmitRowCount(); }
size_t IndexScanPlan::EmitRowCount() const {
  if (!point_ranges_.empty()) {
    return (begin_key_.empty() && AllUniquePts(index_, point_ranges_))
               ? point_ranges_.size()
               : stats_.LiveRows();
  }
  if (skip_prefix_cols_ > 0) {
    return stats_.LiveRows();
  }
  return (index_.IsUnique() && begin_key_ == end_key_ &&
          begin_key_.size() == index_.sc_.key_.size())
             ? 1
             : stats_.LiveRows();
}

bool IndexScanPlan::DoubleKeyOrderIsSound() const noexcept {
  const auto& ks = index_.sc_.key_;
  if (provided_order_.empty() || ks.empty()) {
    return true;
  }
  const Schema& sc = table_.GetSchema();
  const auto fin = [&](const Vals& lo, const Vals& hi, size_t kp) {
    return plan_detail::IndexPrefixPinned(lo, hi, kp) && hi.size() > kp &&
           hi[kp].type == VT::kDouble &&
           std::isfinite(hi[kp].value.double_value);
  };
  for (const ColumnName& col : provided_order_) {
    const size_t kp = plan_detail::FindIndexKeyPos(sc, index_, col);
    if (kp == ks.size()) {
      return false;
    }
    if (sc.GetColumn(ks[kp]).Type() != VT::kDouble) {
      continue;
    }
    const bool bounded = (!end_key_.empty() && fin(begin_key_, end_key_, kp)) ||
                         (!point_ranges_.empty() &&
                          rg::all_of(point_ranges_, [&](const auto& r) {
                            return fin(r.first, r.second, kp);
                          }));
    if (!bounded) {
      return false;
    }
  }
  return true;
}

bool IndexScanPlan::VarCharKeyOrderIsSound(size_t expr_count) const noexcept {
  const auto& ks = index_.sc_.key_;
  if (provided_order_.empty() || ks.empty() || expr_count == 0) {
    return true;
  }
  const Schema& sc = table_.GetSchema();
  const bool enums = HasComplianceEnumRanks();
  const size_t lim = std::min(expr_count, provided_order_.size());
  if (!rg::all_of(std::views::iota(size_t{1}, lim), [&](size_t i) {
        const size_t p =
            plan_detail::FindIndexKeyPos(sc, index_, provided_order_[i]);
        return p < ks.size() && !(enums && IsBinVc(sc, index_, p));
      })) {
    return false;
  }
  const size_t kp =
      plan_detail::FindIndexKeyPos(sc, index_, provided_order_.front());
  if (kp == ks.size() || !enums || !IsBinVc(sc, index_, kp)) {
    return kp != ks.size();
  }
  const auto ok = [&](const Vals& lk, const Vals& hk) {
    const auto vc = [&](const Vals& k) {
      return k.size() > kp && k[kp].type == VT::kVarChar;
    };
    const bool lo = vc(lk), hi = vc(hk);
    return plan_detail::IndexPrefixPinned(lk, hk, kp) &&
           !VarCharBandMayContainComplianceEnum(
               lo ? lk[kp].AsStringView() : std::string_view{}, lo,
               hi ? hk[kp].AsStringView() : std::string_view{}, hi);
  };
  return !point_ranges_.empty()
             ? rg::all_of(point_ranges_,
                          [&](const auto& r) { return ok(r.first, r.second); })
             : ok(begin_key_, end_key_);
}

bool IndexScanPlan::IsOrderedBy(const Exprs& expressions,
                                const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}
bool IndexScanPlan::IsOrderedBy(const Exprs& expressions,
                                const Bools& ascending,
                                const OptBools& nulls_first) const {
  if (skip_prefix_cols_ > 0 || expressions.empty() ||
      expressions.size() != ascending.size()) {
    return false;
  }
  const Schema& sc = table_.GetSchema();
  const size_t skip = point_ranges_.empty()
                          ? plan_detail::IndexPinnedSkip(sc, index_, begin_key_,
                                                         end_key_, expressions)
                          : 0;
  const size_t rem = expressions.size() - skip;
  return rem == 0 ||
         (PointRangesStrictlyAscending(point_ranges_) &&
          OrderMatches(provided_order_, ascending_, expressions, ascending,
                       nulls_first, skip, sc) &&
          DoubleKeyOrderIsSound() && VarCharKeyOrderIsSound(rem) &&
          rg::none_of(std::views::iota(size_t{0}, rem), [&](size_t i) {
            const int off = sc.Offset(provided_order_[i]);
            return off >= 0 && IsComp(sc.GetColumn(off).Type());
          }));
}

Collation IndexScanPlan::OrderCollation() const {
  return plan_detail::IndexOrderCollation(table_.GetSchema(), index_,
                                          provided_order_);
}

Collation IndexScanPlan::OrderCollationAt(size_t key_index) const {
  if (key_index >= provided_order_.size()) {
    return Collation::kNone;
  }
  return plan_detail::IndexOrderCollation(
      table_.GetSchema(), index_,
      std::span<const ColumnName>(&provided_order_[key_index], 1));
}

size_t IndexScanPlan::PinnedOrderSkip(const Exprs& expressions) const {
  return (point_ranges_.empty() && skip_prefix_cols_ == 0)
             ? plan_detail::IndexPinnedSkip(table_.GetSchema(), index_,
                                            begin_key_, end_key_, expressions)
             : 0;
}

void IndexScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  if (skip_prefix_cols_ > 0) {
    o << "IndexSkipScan: " << table_.GetSchema().Name() << " with "
      << index_.sc_.name_ << " skip=" << skip_prefix_cols_;
  } else {
    o << "IndexScan: " << table_.GetSchema().Name();
  }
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
bool IndexScanPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(where_);
}
bool IndexScanPlan::InstallParameterSlots(const Vals& /*parameters*/,
                                          size_t* /*cursor*/, Exprs* slots) {
  return CollectParameterSlots(&where_, slots);
}

ReboundIndexKeys ReboundIndexKeysFromPredicate(const Expr& predicate,
                                               const Schema& schema,
                                               const Index& index,
                                               bool want_points) {
  ReboundIndexKeys keys;
  if (!predicate) {
    return keys;
  }
  std::unordered_map<slot_t, Vals> pts_map;
  const auto ranges = plan_detail::ExtractFilterBounds(
      predicate, schema, want_points ? &pts_map : nullptr);
  const auto& ks = index.sc_.key_;
  if (want_points) {
    keys.point_ranges =
        plan_detail::BuildIndexPointRanges(index, ranges, pts_map, false);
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
