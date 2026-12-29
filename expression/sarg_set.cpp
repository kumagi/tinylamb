/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sarg_set.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/op_traits.hpp"
#include "expression/parameter_slot.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"

namespace tinylamb {

namespace {

using VT = ValueType;
using BO = BinaryOperation;

constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr uint64_t kU64Max = std::numeric_limits<uint64_t>::max();

template <typename T>
int ThreeWay(const T& a, const T& b) noexcept {
  return a < b ? -1 : (a > b ? 1 : 0);
}

Value MakeTimeValue(int64_t nanos) noexcept {
  Value v;
  v.SetTimeNanos(nanos);
  return v;
}

Value DiscreteMin(const SargDomain& dom) noexcept {
  if (dom.type == VT::kInt64) {
    return dom.is_unsigned ? Value(int64_t{0}).WithUnsigned() : Value(kI64Min);
  }
  if (dom.type == VT::kDate) {
    return Value::DateFromDays(kDateMinDays);
  }
  return MakeTimeValue(kTimeMinNanos);
}

Value DiscreteMax(const SargDomain& dom) noexcept {
  if (dom.type == VT::kInt64) {
    return dom.is_unsigned ? Value(static_cast<int64_t>(kU64Max)).WithUnsigned()
                           : Value(kI64Max);
  }
  if (dom.type == VT::kDate) {
    return Value::DateFromDays(kDateMaxDays);
  }
  return MakeTimeValue(kTimeMaxNanos);
}

std::optional<Value> TryNextDiscrete(const SargDomain& dom,
                                     const Value& v) noexcept {
  if (dom.type == VT::kInt64) {
    if (dom.is_unsigned) {
      const auto u = static_cast<uint64_t>(v.value.int_value);
      if (u == kU64Max) {
        return std::nullopt;
      }
      return Value(static_cast<int64_t>(u + 1)).WithUnsigned();
    }
    if (v.value.int_value == kI64Max) {
      return std::nullopt;
    }
    return Value(v.value.int_value + 1);
  }
  if (dom.type == VT::kDate) {
    if (v.DateDays() >= kDateMaxDays) {
      return std::nullopt;
    }
    return Value::DateFromDays(v.DateDays() + 1);
  }
  const int64_t ns = v.AsTimeNanos();
  if (ns >= kTimeMaxNanos) {
    return std::nullopt;
  }
  return MakeTimeValue(ns + 1);
}

std::optional<Value> TryPrevDiscrete(const SargDomain& dom,
                                     const Value& v) noexcept {
  if (dom.type == VT::kInt64) {
    if (dom.is_unsigned) {
      const auto u = static_cast<uint64_t>(v.value.int_value);
      if (u == 0) {
        return std::nullopt;
      }
      return Value(static_cast<int64_t>(u - 1)).WithUnsigned();
    }
    if (v.value.int_value == kI64Min) {
      return std::nullopt;
    }
    return Value(v.value.int_value - 1);
  }
  if (dom.type == VT::kDate) {
    if (v.DateDays() <= kDateMinDays) {
      return std::nullopt;
    }
    return Value::DateFromDays(v.DateDays() - 1);
  }
  const int64_t ns = v.AsTimeNanos();
  if (ns <= kTimeMinNanos) {
    return std::nullopt;
  }
  return MakeTimeValue(ns - 1);
}

struct EffectiveClosed {
  Value lo;
  Value hi;
};

std::optional<EffectiveClosed> ToEffectiveClosed(const SargDomain& dom,
                                                 const SargInterval& iv) {
  std::optional<Value> lo =
      !iv.lo ? std::optional<Value>(DiscreteMin(dom))
             : (iv.lo->inclusive ? std::optional<Value>(iv.lo->value)
                                 : TryNextDiscrete(dom, iv.lo->value));
  std::optional<Value> hi =
      !iv.hi ? std::optional<Value>(DiscreteMax(dom))
             : (iv.hi->inclusive ? std::optional<Value>(iv.hi->value)
                                 : TryPrevDiscrete(dom, iv.hi->value));
  if (!lo || !hi || dom.Compare(*lo, *hi) > 0) {
    return std::nullopt;
  }
  return EffectiveClosed{std::move(*lo), std::move(*hi)};
}

std::optional<SargInterval> NormalizeInterval(const SargDomain& dom,
                                              SargInterval iv) {
  if (dom.IsDiscrete()) {
    const auto eff = ToEffectiveClosed(dom, iv);
    if (!eff) {
      return std::nullopt;
    }
    if (dom.Compare(eff->lo, eff->hi) == 0) {
      return SargInterval{SargBound{eff->lo, true}, SargBound{eff->hi, true}};
    }
    return iv;
  }
  if (iv.lo && iv.hi) {
    const int c = dom.Compare(iv.lo->value, iv.hi->value);
    if (c > 0 || (c == 0 && !(iv.lo->inclusive && iv.hi->inclusive))) {
      return std::nullopt;
    }
  }
  return iv;
}

// Lower bound ordering: -inf < [v < (v.
int CompareLo(const SargDomain& dom, const std::optional<SargBound>& a,
              const std::optional<SargBound>& b) noexcept {
  if (!a && !b) {
    return 0;
  }
  if (!a) {
    return -1;
  }
  if (!b) {
    return 1;
  }
  const int c = dom.Compare(a->value, b->value);
  if (c != 0) {
    return c;
  }
  return a->inclusive == b->inclusive ? 0 : (a->inclusive ? -1 : 1);
}

// Upper bound ordering: v) < v] < +inf.
int CompareHi(const SargDomain& dom, const std::optional<SargBound>& a,
              const std::optional<SargBound>& b) noexcept {
  if (!a && !b) {
    return 0;
  }
  if (!a) {
    return 1;
  }
  if (!b) {
    return -1;
  }
  const int c = dom.Compare(a->value, b->value);
  if (c != 0) {
    return c;
  }
  return a->inclusive == b->inclusive ? 0 : (a->inclusive ? 1 : -1);
}

bool OverlapOrTouch(const SargDomain& dom, const SargInterval& a,
                    const SargInterval& b) noexcept {
  if (!a.hi || !b.lo) {
    return true;
  }
  if (dom.IsDiscrete()) {
    const Value a_hi =
        a.hi->inclusive ? a.hi->value : *TryPrevDiscrete(dom, a.hi->value);
    const Value b_lo =
        b.lo->inclusive ? b.lo->value : *TryNextDiscrete(dom, b.lo->value);
    if (dom.Compare(a_hi, b_lo) >= 0) {
      return true;
    }
    const auto nxt = TryNextDiscrete(dom, a_hi);
    return nxt.has_value() && dom.Compare(*nxt, b_lo) == 0;
  }
  const int c = dom.Compare(a.hi->value, b.lo->value);
  return c > 0 || (c == 0 && (a.hi->inclusive || b.lo->inclusive));
}

std::vector<SargInterval> Coalesce(const SargDomain& dom,
                                   std::vector<SargInterval> raw) {
  std::vector<SargInterval> norm;
  norm.reserve(raw.size());
  for (SargInterval& iv : raw) {
    if (auto n = NormalizeInterval(dom, std::move(iv))) {
      norm.push_back(std::move(*n));
    }
  }
  if (norm.size() <= 1) {
    return norm;
  }
  std::sort(norm.begin(), norm.end(),
            [&](const SargInterval& a, const SargInterval& b) {
              const int cl = CompareLo(dom, a.lo, b.lo);
              return cl != 0 ? cl < 0 : CompareHi(dom, a.hi, b.hi) < 0;
            });
  std::vector<SargInterval> merged;
  merged.reserve(norm.size());
  merged.push_back(std::move(norm[0]));
  for (size_t i = 1; i < norm.size(); ++i) {
    SargInterval& back = merged.back();
    if (OverlapOrTouch(dom, back, norm[i])) {
      if (CompareHi(dom, back.hi, norm[i].hi) < 0) {
        back.hi = std::move(norm[i].hi);
      }
    } else {
      merged.push_back(std::move(norm[i]));
    }
  }
  return merged;
}

bool IntervalContains(const SargDomain& dom, const SargInterval& iv,
                      const Value& v) noexcept {
  if (iv.lo) {
    const int c = dom.Compare(v, iv.lo->value);
    if (c < 0 || (c == 0 && !iv.lo->inclusive)) {
      return false;
    }
  }
  if (iv.hi) {
    const int c = dom.Compare(v, iv.hi->value);
    if (c > 0 || (c == 0 && !iv.hi->inclusive)) {
      return false;
    }
  }
  return true;
}

}  // namespace

bool SargDomain::IsSupported() const noexcept {
  switch (type) {
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
    case VT::kTimestamp:
    case VT::kDatetime:
    case VT::kNumeric:
    case VT::kBytes:
    case VT::kInterval:
      return (type == VT::kInt64 || !is_unsigned) &&
             collation == Collation::kNone;
    case VT::kVarChar:
      return !is_unsigned && !HasComplianceEnumRanks();
    case VT::kNull:
    case VT::kDouble:
    case VT::kArray:
    case VT::kStruct:
      return false;
  }
  return false;
}

bool SargDomain::IsDiscrete() const noexcept {
  return type == VT::kInt64 || type == VT::kDate || type == VT::kTime;
}

bool SargDomain::IsValidValue(const Value& v) const noexcept {
  if (!IsSupported() || v.IsNull() || v.type != type || v.IsJson() ||
      v.IsVector()) {
    return false;
  }
  switch (type) {
    case VT::kInt64:
      return v.IsUnsigned() == is_unsigned;
    case VT::kDate:
      return v.DateDays() >= kDateMinDays && v.DateDays() <= kDateMaxDays;
    case VT::kTime:
      return IsValidTimeNanos(v.value.int_value);
    case VT::kTimestamp:
      return v.AsTimestamp().IsValid();
    case VT::kDatetime:
      return v.AsDatetime().IsValid();
    case VT::kNumeric:
    case VT::kBytes:
    case VT::kInterval:
      return true;
    case VT::kVarChar: {
      const Collation vc = CollationOf(v);
      return vc == Collation::kNone || vc == collation;
    }
    default:
      return false;
  }
}

int SargDomain::Compare(const Value& a, const Value& b) const noexcept {
  switch (type) {
    case VT::kInt64:
      return is_unsigned ? ThreeWay(static_cast<uint64_t>(a.value.int_value),
                                    static_cast<uint64_t>(b.value.int_value))
                         : ThreeWay(a.value.int_value, b.value.int_value);
    case VT::kDate:
      return ThreeWay(a.DateDays(), b.DateDays());
    case VT::kTime:
      return ThreeWay(a.value.int_value, b.value.int_value);
    case VT::kTimestamp:
      return ThreeWay(a.AsTimestamp(), b.AsTimestamp());
    case VT::kDatetime:
      return ThreeWay(a.AsDatetime(), b.AsDatetime());
    case VT::kNumeric:
      return Numeric128::Compare(a.AsNumeric(), b.AsNumeric());
    case VT::kInterval:
      return ThreeWay(a.AsInterval(), b.AsInterval());
    case VT::kBytes:
      return ThreeWay(std::string_view(a.value.varchar_value),
                      std::string_view(b.value.varchar_value));
    case VT::kVarChar:
      return CompareVarCharForOrderBy(a.value.varchar_value,
                                      b.value.varchar_value,
                                      collation == Collation::kCaseInsensitive);
    default:
      return 0;
  }
}

bool SargInterval::IsSingleton(const SargDomain& dom) const noexcept {
  return lo.has_value() && hi.has_value() && lo->inclusive && hi->inclusive &&
         dom.Compare(lo->value, hi->value) == 0;
}

SargSet SargSet::Empty(SargDomain domain) { return SargSet(domain, {}); }

SargSet SargSet::All(SargDomain domain) {
  if (!domain.IsSupported()) {
    return Empty(domain);
  }
  return SargSet(domain, {SargInterval{std::nullopt, std::nullopt}});
}

std::optional<SargSet> SargSet::FromComparison(SargDomain domain, BO op,
                                               const Value& value) {
  if (!domain.IsValidValue(value)) {
    return std::nullopt;
  }
  std::vector<SargInterval> raw;
  switch (op) {
    case BO::kEquals:
      raw.push_back({SargBound{value, true}, SargBound{value, true}});
      break;
    case BO::kNotEquals:
      raw.reserve(2);
      raw.push_back({std::nullopt, SargBound{value, false}});
      raw.push_back({SargBound{value, false}, std::nullopt});
      break;
    case BO::kLessThan:
      raw.push_back({std::nullopt, SargBound{value, false}});
      break;
    case BO::kLessThanEquals:
      raw.push_back({std::nullopt, SargBound{value, true}});
      break;
    case BO::kGreaterThan:
      raw.push_back({SargBound{value, false}, std::nullopt});
      break;
    case BO::kGreaterThanEquals:
      raw.push_back({SargBound{value, true}, std::nullopt});
      break;
    default:
      return std::nullopt;
  }
  return SargSet(domain, Coalesce(domain, std::move(raw)));
}

std::optional<SargSet> SargSet::FromPoints(SargDomain domain,
                                           std::span<const Value> values) {
  if (!domain.IsSupported()) {
    return std::nullopt;
  }
  std::vector<SargInterval> raw;
  raw.reserve(values.size());
  for (const Value& v : values) {
    if (!domain.IsValidValue(v)) {
      return std::nullopt;
    }
    raw.push_back({SargBound{v, true}, SargBound{v, true}});
  }
  return SargSet(domain, Coalesce(domain, std::move(raw)));
}

SargSet SargSet::Intersect(const SargSet& a, const SargSet& b) {
  if (a.domain_ != b.domain_ || !a.domain_.IsSupported() || a.IsEmpty() ||
      b.IsEmpty()) {
    return Empty(a.domain_);
  }
  const SargDomain& dom = a.domain_;
  std::vector<SargInterval> out;
  size_t i = 0;
  size_t j = 0;
  while (i < a.intervals_.size() && j < b.intervals_.size()) {
    const SargInterval& ia = a.intervals_[i];
    const SargInterval& ib = b.intervals_[j];
    const std::optional<SargBound>& lo =
        CompareLo(dom, ia.lo, ib.lo) >= 0 ? ia.lo : ib.lo;
    const int chi = CompareHi(dom, ia.hi, ib.hi);
    const std::optional<SargBound>& hi = chi <= 0 ? ia.hi : ib.hi;
    if (auto norm = NormalizeInterval(dom, SargInterval{lo, hi})) {
      out.push_back(std::move(*norm));
    }
    if (chi <= 0) {
      ++i;
    } else {
      ++j;
    }
  }
  return SargSet(dom, std::move(out));
}

SargSet SargSet::Union(const SargSet& a, const SargSet& b) {
  if (a.domain_ != b.domain_ || !a.domain_.IsSupported()) {
    return Empty(a.domain_);
  }
  if (a.IsEmpty()) {
    return b;
  }
  if (b.IsEmpty()) {
    return a;
  }
  std::vector<SargInterval> raw;
  raw.reserve(a.intervals_.size() + b.intervals_.size());
  raw.insert(raw.end(), a.intervals_.begin(), a.intervals_.end());
  raw.insert(raw.end(), b.intervals_.begin(), b.intervals_.end());
  return SargSet(a.domain_, Coalesce(a.domain_, std::move(raw)));
}

SargSet SargSet::Complement() const {
  if (!domain_.IsSupported()) {
    return Empty(domain_);
  }
  if (intervals_.empty()) {
    return All(domain_);
  }
  std::vector<SargInterval> out;
  out.reserve(intervals_.size() + 1);
  std::optional<SargBound> cur_lo;
  for (const SargInterval& iv : intervals_) {
    if (iv.lo) {
      if (auto gap = NormalizeInterval(
              domain_, SargInterval{cur_lo, SargBound{iv.lo->value,
                                                      !iv.lo->inclusive}})) {
        out.push_back(std::move(*gap));
      }
    }
    if (!iv.hi) {
      return SargSet(domain_, Coalesce(domain_, std::move(out)));
    }
    cur_lo = SargBound{iv.hi->value, !iv.hi->inclusive};
  }
  if (auto tail =
          NormalizeInterval(domain_, SargInterval{cur_lo, std::nullopt})) {
    out.push_back(std::move(*tail));
  }
  return SargSet(domain_, Coalesce(domain_, std::move(out)));
}

bool SargSet::Contains(const Value& value) const noexcept {
  if (!domain_.IsValidValue(value) || intervals_.empty()) {
    return false;
  }
  const auto it =
      std::lower_bound(intervals_.begin(), intervals_.end(), value,
                       [&](const SargInterval& iv, const Value& v) {
                         if (!iv.hi) {
                           return false;
                         }
                         const int c = domain_.Compare(iv.hi->value, v);
                         return c < 0 || (c == 0 && !iv.hi->inclusive);
                       });
  return it != intervals_.end() && IntervalContains(domain_, *it, value);
}

bool SargSet::IsAll() const noexcept {
  if (intervals_.size() != 1) {
    return false;
  }
  const SargInterval& iv = intervals_.front();
  if (iv.IsUnbounded()) {
    return true;
  }
  if (!domain_.IsDiscrete()) {
    return false;
  }
  const auto eff = ToEffectiveClosed(domain_, iv);
  return eff.has_value() &&
         domain_.Compare(eff->lo, DiscreteMin(domain_)) == 0 &&
         domain_.Compare(eff->hi, DiscreteMax(domain_)) == 0;
}

std::optional<std::vector<Value>> SargSet::TryExtractPoints(
    size_t max_points) const {
  if (intervals_.size() > max_points) {
    return std::nullopt;
  }
  std::vector<Value> pts;
  pts.reserve(intervals_.size());
  for (const SargInterval& iv : intervals_) {
    if (iv.IsSingleton(domain_)) {
      if (pts.size() >= max_points) {
        return std::nullopt;
      }
      pts.push_back(iv.lo->value);
      continue;
    }
    if (!domain_.IsDiscrete()) {
      return std::nullopt;
    }
    const auto eff = ToEffectiveClosed(domain_, iv);
    if (!eff) {
      continue;
    }
    Value cur = eff->lo;
    while (true) {
      if (pts.size() >= max_points) {
        return std::nullopt;
      }
      pts.push_back(cur);
      if (domain_.Compare(cur, eff->hi) == 0) {
        break;
      }
      auto nxt = TryNextDiscrete(domain_, cur);
      if (!nxt) {
        break;
      }
      cur = std::move(*nxt);
    }
  }
  return pts;
}

std::optional<std::vector<Value>> SargSet::TryExtractExcludedPoints(
    size_t max_points) const {
  if (IsAll()) {
    return std::vector<Value>{};
  }
  return Complement().TryExtractPoints(max_points);
}

std::optional<SargDomain> SargDomainOfColumn(const Column* meta) {
  if (meta == nullptr || meta->IsBool() || meta->IsVector()) {
    return std::nullopt;
  }
  const uint8_t raw_coll = meta->GetCollation();
  const bool is_ci_varchar =
      meta->Type() == VT::kVarChar &&
      raw_coll == static_cast<uint8_t>(Collation::kCaseInsensitive);
  if (raw_coll != static_cast<uint8_t>(Collation::kNone) && !is_ci_varchar) {
    return std::nullopt;
  }
  switch (meta->Type()) {
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
    case VT::kTimestamp:
    case VT::kDatetime:
    case VT::kNumeric:
    case VT::kInterval:
    case VT::kBytes:
    case VT::kVarChar:
      break;
    default:
      return std::nullopt;
  }
  const SargDomain dom{.type = meta->Type(),
                       .is_unsigned = meta->IsUnsigned(),
                       .collation = is_ci_varchar ? Collation::kCaseInsensitive
                                                  : Collation::kNone};
  return dom.IsSupported() ? std::optional<SargDomain>(dom) : std::nullopt;
}

bool SargLiteralInDomain(const Value& v, const SargDomain& dom) {
  if (v.IsNull() || v.type != dom.type || !dom.IsValidValue(v)) {
    return false;
  }
  if (dom.is_unsigned) {
    return v.Collation() == uint8_t{3};
  }
  if (dom.type == VT::kVarChar &&
      dom.collation == Collation::kCaseInsensitive) {
    return v.Collation() == static_cast<uint8_t>(Collation::kNone) ||
           v.Collation() == static_cast<uint8_t>(Collation::kCaseInsensitive);
  }
  return v.Collation() == uint8_t{0};
}

std::optional<Value> ExtractSargLiteralValue(const ExpressionBase* expr) {
  if (expr == nullptr) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return expr->AsConstantValue().GetValue();
  }
  if (expr->Type() == TypeTag::kIntervalExp && expr->TouchedColumns().empty()) {
    return Value::Interval(expr->AsIntervalExpression().GetIntervalValue());
  }
  return std::nullopt;
}

std::optional<ColumnSargAtom> ParseColumnSargAtom(
    const Expression& expr, const SargColumnMetaFn& meta_of) {
  if (!expr || ContainsParameterSlot(expr)) {
    return std::nullopt;
  }
  const auto is_col = [](const Expression& e) {
    return e && e->Type() == TypeTag::kColumnValue;
  };
  const auto is_lit = [](const Expression& e) {
    return e && (e->Type() == TypeTag::kConstantValue ||
                 (e->Type() == TypeTag::kIntervalExp &&
                  e->TouchedColumns().empty()));
  };
  const ExpressionBase* col_e = nullptr;
  std::vector<const ExpressionBase*> literals;
  BO op = BO::kEquals;
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& b = expr->AsBinaryExpression();
    op = b.Op();
    if (op != BO::kEquals && op != BO::kNotEquals && op != BO::kLessThan &&
        op != BO::kLessThanEquals && op != BO::kGreaterThan &&
        op != BO::kGreaterThanEquals) {
      return std::nullopt;
    }
    if (is_col(b.Left()) && is_lit(b.Right())) {
      col_e = b.Left().get();
      literals.push_back(b.Right().get());
    } else if (is_lit(b.Left()) && is_col(b.Right())) {
      col_e = b.Right().get();
      literals.push_back(b.Left().get());
      op = FlipComparison(op);
    } else {
      return std::nullopt;
    }
  } else if (expr->Type() == TypeTag::kInExp) {
    const auto& in = expr->AsInExpression();
    if (!is_col(in.child_) || in.list_.empty()) {
      return std::nullopt;
    }
    col_e = in.child_.get();
    for (const Expression& item : in.list_) {
      if (!is_lit(item)) {
        return std::nullopt;
      }
      literals.push_back(item.get());
    }
  } else {
    return std::nullopt;
  }
  const ColumnName& col = col_e->AsColumnValue().GetColumnName();
  const std::optional<SargDomain> dom = SargDomainOfColumn(meta_of(col));
  if (!dom) {
    return std::nullopt;
  }
  std::vector<Value> points;
  points.reserve(literals.size());
  for (const ExpressionBase* lit : literals) {
    const std::optional<Value> v = ExtractSargLiteralValue(lit);
    if (!v || !SargLiteralInDomain(*v, *dom)) {
      return std::nullopt;
    }
    points.push_back(*v);
  }
  std::optional<SargSet> set =
      expr->Type() == TypeTag::kInExp
          ? SargSet::FromPoints(*dom, points)
          : SargSet::FromComparison(*dom, op, points.front());
  if (!set) {
    return std::nullopt;
  }
  return ColumnSargAtom{.column = col, .domain = *dom, .set = std::move(*set)};
}

namespace {

// NOLINTNEXTLINE(misc-no-recursion)
std::optional<ColumnSargAtom> ParseSargTree(const Expression& expr,
                                            const SargColumnMetaFn& meta_of,
                                            size_t* budget) {
  if (!expr || *budget == 0) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& b = expr->AsBinaryExpression();
    if (b.Op() == BO::kAnd || b.Op() == BO::kOr) {
      auto l = ParseSargTree(b.Left(), meta_of, budget);
      if (!l) {
        return std::nullopt;
      }
      auto r = ParseSargTree(b.Right(), meta_of, budget);
      if (!r || !(l->column == r->column) || !(l->domain == r->domain)) {
        return std::nullopt;
      }
      l->set = b.Op() == BO::kAnd ? SargSet::Intersect(l->set, r->set)
                                  : SargSet::Union(l->set, r->set);
      return l;
    }
  }
  --*budget;
  return ParseColumnSargAtom(expr, meta_of);
}

}  // namespace

std::optional<ColumnSargAtom> ParseColumnSargPredicate(
    const Expression& expr, const SargColumnMetaFn& meta_of) {
  size_t budget = 32;
  return ParseSargTree(expr, meta_of, &budget);
}

}  // namespace tinylamb
