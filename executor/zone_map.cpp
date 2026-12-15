/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/zone_map.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

#include "common/constants.hpp"
#include "common/platform/int128_conversion.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "type/collation.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

void ZoneMap::InvalidateEnvelope() {
  has_nan_ = true;
  envelope_untrusted_ = true;
  minimum_.reset();
  maximum_.reset();
}

template <typename T, typename LessFn, typename UpdateFn>
void ZoneMap::AddTypedRange(ValueType vt, size_t count, const T& mn,
                            const T& mx, LessFn&& less,
                            UpdateFn&& update_extremum) {
  if (count == 0) {
    return;
  }
  initialized_ = true;
  value_count_ += count;
  if (envelope_untrusted_) {
    return;
  }
  if ((minimum_ && minimum_->type != vt) || mx < mn) {
    InvalidateEnvelope();
    return;
  }
  if (!minimum_ || mn < less(*minimum_)) {
    update_extremum(minimum_, mn);
  }
  if (!maximum_ || less(*maximum_) < mx) {
    update_extremum(maximum_, mx);
  }
}

void ZoneMap::Add(const Value& value) {
  initialized_ = true;
  if (value.IsNull()) {
    ++null_count_;
    return;
  }
  ++value_count_;
  has_collated_values_ =
      has_collated_values_ || CollationOf(value) == Collation::kCaseInsensitive;
  if (value.IsArray()) {
    return;
  }
  // Exclude NaN from the min/max envelope so a leading NaN does not poison it.
  if (value.type == ValueType::kDouble &&
      std::isnan(value.value.double_value)) {
    has_nan_ = true;
    return;
  }
  if (envelope_untrusted_) {
    return;
  }
  if (minimum_ && minimum_->type != value.type) {
    InvalidateEnvelope();
    return;
  }
  if (!minimum_ || value < *minimum_) {
    minimum_ = value;
  }
  if (!maximum_ || *maximum_ < value) {
    maximum_ = value;
  }
}

void ZoneMap::AddInt(int64_t value) { AddIntRange(value, value, 1); }

void ZoneMap::AddDate(int64_t days) { AddDateRange(days, days, 1); }

void ZoneMap::AddDouble(double value) {
  if (std::isnan(value)) {
    AddDoubleRange(0.0, 0.0, false, true, 1);
    return;
  }
  AddDoubleRange(value, value, true, false, 1);
}

void ZoneMap::AddString(std::string_view value) {
  AddStringRange(value, value, 1);
}

void ZoneMap::AddNull() {
  initialized_ = true;
  ++null_count_;
}

void ZoneMap::AddNulls(size_t count) {
  if (count == 0) {
    return;
  }
  initialized_ = true;
  null_count_ += count;
}

void ZoneMap::AddIntRange(int64_t mn, int64_t mx, size_t count) {
  AddTypedRange(
      ValueType::kInt64, count, mn, mx,
      [](const Value& v) { return v.value.int_value; },
      [](std::optional<Value>& s, int64_t v) { s = Value(v); });
}

void ZoneMap::AddDateRange(int64_t mn, int64_t mx, size_t count) {
  AddTypedRange(
      ValueType::kDate, count, mn, mx,
      [](const Value& v) { return v.value.int_value; },
      [](std::optional<Value>& s, int64_t v) { s = Value::DateFromDays(v); });
}

void ZoneMap::AddDoubleRange(double mn, double mx, bool has_bounds,
                             bool saw_nan, size_t count) {
  if (count == 0) {
    return;
  }
  if (saw_nan) {
    has_nan_ = true;
  }
  if (!has_bounds) {
    initialized_ = true;
    value_count_ += count;
    return;
  }
  AddTypedRange(
      ValueType::kDouble, count, mn, mx,
      [](const Value& v) { return v.value.double_value; },
      [](std::optional<Value>& s, double v) { s = Value(v); });
}

void ZoneMap::AddStringRange(std::string_view mn, std::string_view mx,
                             size_t count) {
  AddTypedRange(
      ValueType::kVarChar, count, mn, mx,
      [](const Value& v) { return std::string_view(v.value.varchar_value); },
      [](std::optional<Value>& s, std::string_view v) {
        if (s) {
          s->CopyFromStringView(v);
        } else {
          s = Value(std::string(v));
        }
      });
}

void ZoneMap::AddOpaque() {
  initialized_ = true;
  ++value_count_;
}

void ZoneMap::Merge(const ZoneMap& other) {
  if (&other == this || !other.initialized_) {
    return;
  }
  initialized_ = true;
  null_count_ += other.null_count_;
  value_count_ += other.value_count_;
  has_nan_ = has_nan_ || other.has_nan_;
  has_collated_values_ = has_collated_values_ || other.has_collated_values_;
  if (envelope_untrusted_ || other.envelope_untrusted_) {
    envelope_untrusted_ = true;
    minimum_.reset();
    maximum_.reset();
    return;
  }
  if (minimum_ && other.minimum_ && minimum_->type != other.minimum_->type) {
    InvalidateEnvelope();
    return;
  }
  if (other.minimum_ &&
      (!minimum_ || CompareForOrderBy(*other.minimum_, *minimum_) < 0)) {
    minimum_ = other.minimum_;
  }
  if (other.maximum_ &&
      (!maximum_ || CompareForOrderBy(*maximum_, *other.maximum_) < 0)) {
    maximum_ = other.maximum_;
  }
}

void ZoneMap::Reset() {
  minimum_.reset();
  maximum_.reset();
  null_count_ = 0;
  value_count_ = 0;
  initialized_ = false;
  has_nan_ = false;
  envelope_untrusted_ = false;
  has_collated_values_ = false;
}

namespace {

bool HasTrailingUnescapedBackslash(std::string_view pattern) noexcept {
  size_t trailing = 0;
  for (size_t i = pattern.size(); i > 0 && pattern[i - 1] == '\\'; --i) {
    ++trailing;
  }
  return (trailing & 1U) != 0U;
}

bool ExtractLikeLiteralPrefix(std::string_view pattern, std::string* prefix_out,
                              bool* has_wildcard_out) {
  prefix_out->clear();
  *has_wildcard_out = false;
  if (HasTrailingUnescapedBackslash(pattern)) {
    return false;
  }
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char ch = pattern[i];
    if (ch == '\\') {
      if (i + 1 < pattern.size()) {
        prefix_out->push_back(pattern[++i]);
      } else {
        return false;
      }
    } else if (ch == '%' || ch == '_') {
      *has_wildcard_out = true;
      break;
    } else {
      prefix_out->push_back(ch);
    }
  }
  return true;
}

bool ComputePrefixUpperBound(std::string_view prefix, std::string* upper_out) {
  for (size_t i = prefix.size(); i > 0; --i) {
    const auto byte = static_cast<uint8_t>(prefix[i - 1]);
    if (byte < 0xFFU) {
      upper_out->assign(prefix.substr(0, i));
      (*upper_out)[i - 1] = static_cast<char>(byte + 1U);
      return true;
    }
  }
  return false;
}

KleeneMask EvalStringLikeRange(std::string_view mn, std::string_view mx,
                               std::string_view pattern) {
  std::string prefix;
  bool has_wildcard = false;
  if (!ExtractLikeLiteralPrefix(pattern, &prefix, &has_wildcard)) {
    return kKleeneAll;
  }
  if (!has_wildcard) {
    KleeneMask m = kKleeneNone;
    if (mn <= prefix && prefix <= mx) {
      m |= kKleeneT;
    }
    if (mn != prefix || mx != prefix) {
      m |= kKleeneF;
    }
    return m;
  }
  if (prefix.empty()) {
    return kKleeneAll;
  }
  std::string upper;
  const bool has_upper = ComputePrefixUpperBound(prefix, &upper);
  if (mx < prefix || (has_upper && mn >= upper)) {
    return kKleeneF;
  }
  return kKleeneAll;
}

}  // namespace

bool ZoneMap::MayMatch(BinaryOperation operation, const Value& constant) const {
  if (!initialized_) {
    return true;
  }
  if (constant.IsNull()) {
    return false;
  }
  if (envelope_untrusted_ || !minimum_ || !maximum_) {
    return value_count_ > 0;
  }
  if (minimum_->type != constant.type || constant.IsInterval() ||
      has_collated_values_ ||
      CollationOf(constant) == Collation::kCaseInsensitive) {
    return true;
  }
  if (operation == BinaryOperation::kLike) {
    return minimum_->type != ValueType::kVarChar ||
           (EvalStringLikeRange(minimum_->value.varchar_value,
                                maximum_->value.varchar_value,
                                constant.value.varchar_value) &
            kKleeneT) != 0;
  }
  if (minimum_->type == ValueType::kVarChar &&
      LooksLikeTimestampText(constant.value.varchar_value)) {
    return true;
  }
  const auto& mn = *minimum_;
  const auto& mx = *maximum_;
  switch (operation) {
    case BinaryOperation::kEquals:
      return mn <= constant && constant <= mx;
    case BinaryOperation::kNotEquals:
      return has_nan_ || !(mn == constant && mx == constant);
    case BinaryOperation::kLessThan:
      return mn < constant;
    case BinaryOperation::kLessThanEquals:
      return mn <= constant;
    case BinaryOperation::kGreaterThan:
      return constant < mx;
    case BinaryOperation::kGreaterThanEquals:
      return constant <= mx;
    default:
      return true;
  }
}

namespace {

enum class Val4 : uint8_t { kT = 0, kF = 1, kU = 2, kE = 3 };

constexpr KleeneMask BitFor(Val4 v) noexcept {
  return static_cast<KleeneMask>(uint8_t{1} << static_cast<uint8_t>(v));
}

KleeneMask KleeneNot(KleeneMask m) noexcept {
  KleeneMask out = m & (kKleeneU | kKleeneE);
  if ((m & kKleeneT) != 0) {
    out |= kKleeneF;
  }
  if ((m & kKleeneF) != 0) {
    out |= kKleeneT;
  }
  return out;
}

// Exact 4-valued lift from `lean/TinylambOpt/BlockKleene.lean`
// (`val4_and`/`val4_or`).
KleeneMask KleeneCombine(KleeneMask a, KleeneMask b, bool is_and) noexcept {
  if (a == 0 || b == 0) {
    return kKleeneNone;
  }
  KleeneMask out = kKleeneNone;
  constexpr std::array<Val4, 4> kVals = {Val4::kT, Val4::kF, Val4::kU,
                                         Val4::kE};
  const Val4 absorbing = is_and ? Val4::kF : Val4::kT;
  const KleeneMask absorb_bit = is_and ? kKleeneF : kKleeneT;
  const KleeneMask identity_bit = is_and ? kKleeneT : kKleeneF;
  for (Val4 va : kVals) {
    if ((a & BitFor(va)) == 0) {
      continue;
    }
    for (Val4 vb : kVals) {
      if ((b & BitFor(vb)) == 0) {
        continue;
      }
      if (va == Val4::kE || vb == Val4::kE) {
        out |= kKleeneE;
      } else if (va == absorbing || vb == absorbing) {
        out |= absorb_bit;
      } else if (va == Val4::kU || vb == Val4::kU) {
        out |= kKleeneU;
      } else {
        out |= identity_bit;
      }
    }
  }
  return out;
}

bool ExprGuaranteedBooleanOrNull(const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1));
  }
  if (expr->Type() == TypeTag::kUnaryExp) {
    const auto op = expr->AsUnaryExpression().Op();
    return op == UnaryOperation::kNot || op == UnaryOperation::kIsNull ||
           op == UnaryOperation::kIsNotNull || op == UnaryOperation::kIsTrue ||
           op == UnaryOperation::kIsNotTrue || op == UnaryOperation::kIsFalse ||
           op == UnaryOperation::kIsNotFalse;
  }
  if (expr->Type() == TypeTag::kInExp) {
    return true;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto op = expr->AsBinaryExpression().Op();
    return IsComparisonBinaryOp(op) || op == BinaryOperation::kAnd ||
           op == BinaryOperation::kOr || op == BinaryOperation::kXor;
  }
  return false;
}

BinaryOperation FlipOp(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return op;
  }
}

template <typename T>
KleeneMask EvalOrderedBounds(T mn, T mx, T c, BinaryOperation op,
                             KleeneMask out) noexcept {
  bool may_t = false;
  bool may_f = false;
  switch (op) {
    case BinaryOperation::kEquals:
      may_t = (mn <= c && c <= mx);
      may_f = mn != c || mx != c;
      break;
    case BinaryOperation::kNotEquals:
      may_t = mn != c || mx != c;
      may_f = (mn <= c && c <= mx);
      break;
    case BinaryOperation::kLessThan:
      may_t = (mn < c);
      may_f = (mx >= c);
      break;
    case BinaryOperation::kLessThanEquals:
      may_t = (mn <= c);
      may_f = (mx > c);
      break;
    case BinaryOperation::kGreaterThan:
      may_t = (mx > c);
      may_f = (mn <= c);
      break;
    case BinaryOperation::kGreaterThanEquals:
      may_t = (mx >= c);
      may_f = (mn < c);
      break;
    default:
      return kKleeneAll;
  }
  if (may_t) {
    out |= kKleeneT;
  }
  if (may_f) {
    out |= kKleeneF;
  }
  return out;
}

KleeneMask EvalColConstCompare(const LSTableColumnBlock& col,
                               BinaryOperation op, const Value& cval) noexcept {
  if (cval.IsNull()) {
    return kKleeneU;
  }
  KleeneMask out = col.has_null ? kKleeneU : kKleeneNone;
  if (col.type == ValueType::kInt64 || col.type == ValueType::kDate) {
    if (col.is_unsigned || cval.IsUnsigned() || cval.type != col.type) {
      return kKleeneAll;
    }
    return col.has_min_max ? EvalOrderedBounds(col.min_int, col.max_int,
                                               cval.value.int_value, op, out)
                           : out;
  }
  if (col.type == ValueType::kDouble) {
    if (col.has_nan) {
      return kKleeneAll;
    }
    double c = 0.0;
    if (cval.type == ValueType::kDouble) {
      c = cval.value.double_value;
    } else if (cval.type == ValueType::kInt64 && !cval.IsUnsigned() &&
               cval.value.int_value >= -(int64_t{1} << 53) &&
               cval.value.int_value <= (int64_t{1} << 53)) {
      c = static_cast<double>(cval.value.int_value);
    } else {
      return kKleeneAll;
    }
    if (std::isnan(c)) {
      if (col.has_double_min_max) {
        out |= (op == BinaryOperation::kNotEquals) ? kKleeneT : kKleeneF;
      }
      return out;
    }
    return col.has_double_min_max
               ? EvalOrderedBounds(col.min_double, col.max_double, c, op, out)
               : out;
  }
  if (col.type == ValueType::kVarChar) {
    if (cval.type != ValueType::kVarChar || cval.IsCaseInsensitive() ||
        cval.IsInterval() || col.dict == nullptr ||
        (op != BinaryOperation::kLike &&
         LooksLikeTimestampText(cval.value.varchar_value))) {
      return kKleeneAll;
    }
    const size_t entry_count = col.dict->StringEntryCount();
    const uint64_t any_bits = col.dict_mask[0] | col.dict_mask[1] |
                              col.dict_mask[2] | col.dict_mask[3];
    if (!col.is_const_code && any_bits == 0) {
      return kKleeneAll;
    }
    const std::string_view c = cval.value.varchar_value;
    const auto eval_entry = [&](std::string_view entry) {
      return op == BinaryOperation::kLike
                 ? EvalStringLikeRange(entry, entry, c)
                 : EvalOrderedBounds(entry, entry, c, op, kKleeneNone);
    };
    KleeneMask acc = kKleeneNone;
    if (col.is_const_code) {
      if (col.const_code >= entry_count) {
        return kKleeneAll;
      }
      acc = eval_entry(col.dict->StringEntryAt(col.const_code));
    } else {
      for (size_t wi = 0; wi < col.dict_mask.size(); ++wi) {
        for (uint64_t m = col.dict_mask[wi]; m != 0; m &= m - 1ULL) {
          const size_t code =
              (wi << 6U) + static_cast<size_t>(std::countr_zero(m));
          if (code >= entry_count) {
            return kKleeneAll;
          }
          acc |= eval_entry(col.dict->StringEntryAt(code));
        }
      }
    }
    return out | acc;
  }
  return kKleeneAll;
}

struct IntInterval {
  int64_t lo{0};
  int64_t hi{0};
  bool empty{false};
};

// Exact integer preimage of `x / d == q` (truncation toward zero, d > 0).
// Lean proof: lean/TinylambOpt/Storage/IndexPreimages.lean (TruncBucket_sound)
IntInterval TruncBucketPreimage(int64_t d, int64_t q) {
  if (d <= 0) {
    return IntInterval{.lo = 0, .hi = 0, .empty = true};
  }
  const platform::Int128 prod = static_cast<platform::Int128>(q) * d;
  platform::Int128 lo = 0;
  platform::Int128 hi = 0;
  if (q > 0) {
    lo = prod;
    hi = prod + d - 1;
  } else if (q < 0) {
    lo = prod - d + 1;
    hi = prod;
  } else {
    lo = -(static_cast<platform::Int128>(d) - 1);
    hi = static_cast<platform::Int128>(d) - 1;
  }
  constexpr platform::Int128 kMin = std::numeric_limits<int64_t>::min();
  constexpr platform::Int128 kMax = std::numeric_limits<int64_t>::max();
  if (lo > kMax || hi < kMin) {
    return IntInterval{.lo = 0, .hi = 0, .empty = true};
  }
  return IntInterval{.lo = static_cast<int64_t>(std::max(lo, kMin)),
                     .hi = static_cast<int64_t>(std::min(hi, kMax)),
                     .empty = false};
}

// Exact integer preimage of `|x - center| <= rad` (overflow-safe).
// Lean proof: lean/TinylambOpt/Storage/IndexPreimages.lean
// (CheckedDistanceBand_sound)
IntInterval CheckedDistanceBand(int64_t center, int64_t rad) {
  if (rad < 0) {
    return IntInterval{.lo = 0, .hi = 0, .empty = true};
  }
  const platform::Int128 lo = static_cast<platform::Int128>(center) - rad;
  const platform::Int128 hi = static_cast<platform::Int128>(center) + rad;
  constexpr platform::Int128 kMin = std::numeric_limits<int64_t>::min();
  constexpr platform::Int128 kMax = std::numeric_limits<int64_t>::max();
  return IntInterval{.lo = static_cast<int64_t>(std::max(lo, kMin)),
                     .hi = static_cast<int64_t>(std::min(hi, kMax)),
                     .empty = false};
}

KleeneMask EvalIntPreimageBand(const BinaryExpression& bin,
                               const Schema& schema,
                               const LSTablePageBlock& blk) {
  auto eval_band = [&](int off, const IntInterval& iv) -> KleeneMask {
    const LSTableColumnBlock& col = blk.columns[static_cast<size_t>(off)];
    if (col.type != ValueType::kInt64 || col.is_unsigned) {
      return kKleeneAll;
    }
    KleeneMask out = col.has_null ? kKleeneU : kKleeneNone;
    if (!col.has_min_max) {
      return out;
    }
    if (iv.empty || col.max_int < iv.lo || col.min_int > iv.hi) {
      return out | kKleeneF;
    }
    if (col.min_int >= iv.lo && col.max_int <= iv.hi) {
      return out | kKleeneT;
    }
    return out | kKleeneT | kKleeneF;
  };
  auto signed_int = [](const Expression& e, int64_t* out) -> bool {
    if (!e || e->Type() != TypeTag::kConstantValue) {
      return false;
    }
    const Value& v = e->AsConstantValue().GetValue();
    if (v.IsNull() || v.type != ValueType::kInt64 || v.IsUnsigned()) {
      return false;
    }
    *out = v.value.int_value;
    return true;
  };
  auto col_off = [&](const Expression& e) -> int {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return -1;
    }
    const int off = schema.Offset(e->AsColumnValue().GetColumnName());
    return (off >= 0 && blk.columns.Contains(static_cast<size_t>(off))) ? off
                                                                        : -1;
  };
  Expression lhs = bin.Left(), rhs = bin.Right();
  BinaryOperation bop = bin.Op();
  if (lhs && lhs->Type() == TypeTag::kConstantValue && rhs &&
      rhs->Type() != TypeTag::kConstantValue) {
    std::swap(lhs, rhs);
    bop = FlipOp(bop);
  }
  int64_t rv = 0;
  if (!lhs || !signed_int(rhs, &rv) ||
      lhs->Type() != TypeTag::kFunctionCallExp) {
    return kKleeneAll;
  }
  const auto& fc = lhs->AsFunctionCallExpression();
  if ((bop == BinaryOperation::kLessThanEquals ||
       bop == BinaryOperation::kLessThan) &&
      (fc.FuncName() == "abs" || fc.FuncName() == "ABS") &&
      fc.Args().size() == 1 && fc.Args()[0] &&
      fc.Args()[0]->Type() == TypeTag::kBinaryExp &&
      fc.Args()[0]->AsBinaryExpression().Op() == BinaryOperation::kSubtract) {
    const auto& sub = fc.Args()[0]->AsBinaryExpression();
    int off = col_off(sub.Left());
    int64_t cv = 0;
    if (off >= 0 && signed_int(sub.Right(), &cv)) {
      const int64_t rad =
          bop == BinaryOperation::kLessThanEquals
              ? rv
              : (rv == std::numeric_limits<int64_t>::min() ? -1 : rv - 1);
      const auto& col = blk.columns[static_cast<size_t>(off)];
      int64_t t1 = 0, t2 = 0;
      if (col.has_min_max && !__builtin_sub_overflow(col.min_int, cv, &t1) &&
          !__builtin_sub_overflow(col.max_int, cv, &t2) &&
          t1 != std::numeric_limits<int64_t>::min() &&
          t2 != std::numeric_limits<int64_t>::min()) {
        return eval_band(off, CheckedDistanceBand(cv, rad));
      }
    }
  }
  if (bop == BinaryOperation::kEquals &&
      (fc.FuncName() == "div" || fc.FuncName() == "DIV") &&
      fc.Args().size() == 2) {
    const int off = col_off(fc.Args()[0]);
    int64_t dv = 0;
    if (off >= 0 && signed_int(fc.Args()[1], &dv) && dv > 0) {
      return eval_band(off, TruncBucketPreimage(dv, rv));
    }
  }
  return kKleeneAll;
}

KleeneMask EvalKleeneImpl(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema, const LSTablePageBlock& blk) {
  if (!expr || blk.row_count == 0) {
    return blk.row_count == 0 ? kKleeneNone : kKleeneAll;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      return v.IsNull() ? kKleeneU : (v.Truthy() ? kKleeneT : kKleeneF);
    }
    case TypeTag::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      if (u.Op() == UnaryOperation::kIsNull ||
          u.Op() == UnaryOperation::kIsNotNull) {
        if (!u.Child() || u.Child()->Type() != TypeTag::kColumnValue) {
          return kKleeneAll;
        }
        const int off =
            schema.Offset(u.Child()->AsColumnValue().GetColumnName());
        if (off < 0 || !blk.columns.Contains(static_cast<size_t>(off))) {
          return kKleeneAll;
        }
        const LSTableColumnBlock& col = blk.columns[static_cast<size_t>(off)];
        KleeneMask m = kKleeneTF;
        if (!col.has_null) {
          m = kKleeneF;
        } else if (((col.type == ValueType::kInt64 ||
                     col.type == ValueType::kDate) &&
                    !col.has_min_max) ||
                   (col.type == ValueType::kDouble && !col.has_double_min_max &&
                    !col.has_nan)) {
          m = kKleeneT;
        }
        return u.Op() == UnaryOperation::kIsNull ? m : KleeneNot(m);
      }
      const KleeneMask inner = EvalKleeneImpl(u.Child(), schema, blk);
      if (u.Op() == UnaryOperation::kNot) {
        return KleeneNot(inner);
      }
      if (!ExprGuaranteedBooleanOrNull(u.Child())) {
        return kKleeneAll;
      }
      const KleeneMask true_in =
          u.Op() == UnaryOperation::kIsTrue
              ? kKleeneT
              : (u.Op() == UnaryOperation::kIsNotTrue
                     ? (kKleeneF | kKleeneU)
                     : (u.Op() == UnaryOperation::kIsFalse
                            ? kKleeneF
                            : (u.Op() == UnaryOperation::kIsNotFalse
                                   ? (kKleeneT | kKleeneU)
                                   : 0)));
      if (true_in == 0) {
        return kKleeneAll;
      }
      KleeneMask out = inner & kKleeneE;
      if ((inner & true_in) != 0) {
        out |= kKleeneT;
      }
      if ((inner & ((kKleeneT | kKleeneF | kKleeneU) ^ true_in)) != 0) {
        out |= kKleeneF;
      }
      return out;
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& bin = expr->AsBinaryExpression();
      if (bin.Op() == BinaryOperation::kAnd ||
          bin.Op() == BinaryOperation::kOr) {
        return KleeneCombine(EvalKleeneImpl(bin.Left(), schema, blk),
                             EvalKleeneImpl(bin.Right(), schema, blk),
                             bin.Op() == BinaryOperation::kAnd);
      }
      Expression col_expr;
      Expression const_expr;
      BinaryOperation op = bin.Op();
      bool flipped = false;
      if (bin.Left() && bin.Left()->Type() == TypeTag::kColumnValue &&
          bin.Right() && bin.Right()->Type() == TypeTag::kConstantValue) {
        col_expr = bin.Left();
        const_expr = bin.Right();
      } else if (bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue &&
                 bin.Right() && bin.Right()->Type() == TypeTag::kColumnValue) {
        col_expr = bin.Right();
        const_expr = bin.Left();
        op = FlipOp(op);
        flipped = true;
      } else {
        return EvalIntPreimageBand(bin, schema, blk);
      }
      if (!IsComparison(op) && (op != BinaryOperation::kLike || flipped)) {
        return kKleeneAll;
      }
      const int off = schema.Offset(col_expr->AsColumnValue().GetColumnName());
      if (off < 0 || !blk.columns.Contains(static_cast<size_t>(off))) {
        return kKleeneAll;
      }
      return EvalColConstCompare(blk.columns[static_cast<size_t>(off)], op,
                                 const_expr->AsConstantValue().GetValue());
    }
    case TypeTag::kInExp: {
      const InExpression& in = expr->AsInExpression();
      if (!in.child_ || in.child_->Type() != TypeTag::kColumnValue ||
          in.list_.size() > 64) {
        return kKleeneAll;
      }
      const int off = schema.Offset(in.child_->AsColumnValue().GetColumnName());
      if (off < 0 || !blk.columns.Contains(static_cast<size_t>(off))) {
        return kKleeneAll;
      }
      if (in.list_.empty()) {
        return kKleeneF;
      }
      const LSTableColumnBlock& col = blk.columns[static_cast<size_t>(off)];
      KleeneMask acc = kKleeneF;
      for (const Expression& item : in.list_) {
        if (!item || item->Type() != TypeTag::kConstantValue) {
          return kKleeneAll;
        }
        acc = KleeneCombine(
            acc,
            EvalColConstCompare(col, BinaryOperation::kEquals,
                                item->AsConstantValue().GetValue()),
            /*is_and=*/false);
      }
      return acc;
    }
    default:
      return kKleeneAll;
  }
}

}  // namespace

KleeneMask EvaluateBlockKleene(const Expression& expr, const Schema& schema,
                               const LSTablePageBlock& blk) {
  return EvalKleeneImpl(expr, schema, blk);
}

bool CanSkipLikeBlockByTrigrams(std::string_view like_pattern,
                                const TrigramBlockSummary& summary,
                                char escape_char) noexcept {
  std::array<uint8_t, 3> win = {0, 0, 0};
  size_t run_len = 0;
  for (size_t i = 0; i < like_pattern.size(); ++i) {
    char ch = like_pattern[i];
    if (escape_char != '\0' && ch == escape_char &&
        i + 1 < like_pattern.size()) {
      ch = like_pattern[++i];
    } else if (ch == '%' || ch == '_') {
      run_len = 0;
      continue;
    }
    const auto b = static_cast<uint8_t>(ch);
    if (run_len < 3) {
      win[run_len++] = b;
    } else {
      win = {win[1], win[2], b};
    }
    if (run_len == 3 && !summary.MayContainTrigram(win[0], win[1], win[2])) {
      return true;
    }
  }
  return false;
}

bool CanSkipBlockByBloomIntersection(const BlockBloomSignature& build_sig,
                                     const BlockBloomSignature& probe_sig,
                                     bool null_safe_eq) noexcept {
  if (build_sig.seed != probe_sig.seed || build_sig.words.empty() ||
      build_sig.words.size() != probe_sig.words.size()) {
    return false;
  }
  if (null_safe_eq && build_sig.has_null && probe_sig.has_null) {
    return false;
  }
  for (size_t i = 0; i < build_sig.words.size(); ++i) {
    if ((build_sig.words[i] & probe_sig.words[i]) != 0ULL) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb
