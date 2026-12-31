/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/digest.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/json_text.hpp"
#include "expression/rewrite.hpp"
#include "type/date.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

namespace {

namespace rg = std::ranges;
using enum AggregationType;
using enum ValueType;
using AT = AggregationType;
using EF = platform::ExtendedFloat;
using platform::Int128;
using platform::UInt128;
using Acc = AggregateAccumulator;
using SV = std::string_view;
using VV = std::vector<Value>;
Status Ok() { return Status::kSuccess; }
constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
constexpr uint64_t kCanonicalQNaNBits = 0x7ff8000000000000ULL;

[[nodiscard]] uint64_t CanonicalDistinctDoubleBits(double d) noexcept {
  if (std::isnan(d)) {
    return kCanonicalQNaNBits;
  }
  if (d == 0.0) {
    return 0ULL;
  }
  return std::bit_cast<uint64_t>(d);
}
constexpr SV kSketchMagic = "TLHX1";

template <typename T, typename... Ts>
constexpr bool OneOf(const T& v, const Ts&... xs) noexcept {
  return ((v == xs) || ...);
}

Status InvalidArg(std::string m) {
  return StatusError(StatusCode::kInvalidArgument, std::move(m));
}

Status OverflowErr(std::string m) {
  return StatusError(StatusCode::kIsInfinity, std::move(m));
}

// Lean proof: lean/TinylambOpt/Optimizer/AvgMinMaxHavingDistinct.lean
constexpr bool IsIdempotentDistinct(AT t) noexcept {
  return OneOf(t, kMin, kMax, kLogicalAnd, kLogicalOr, kBitAnd, kBitOr);
}
template <typename T>
T& EnsurePtr(std::unique_ptr<T>& ptr) {
  if (!ptr) {
    ptr = std::make_unique<T>();
  }
  return *ptr;
}
bool OrderByLess(const Value& a, const Value& b) {
  return CompareForOrderBy(a, b) < 0;
}
const Value* FirstNonNull(std::span<const Value> vs) {
  const auto it = rg::find_if(vs, [](const Value& v) { return !v.IsNull(); });
  return it == vs.end() ? nullptr : &*it;
}
std::string RawTextOrString(const Value& v) {
  return OneOf(v.type, kVarChar, kBytes) ? std::string(v.value.varchar_value)
                                         : v.AsString();
}
std::string RuntimeElementSqlType(const Value& v) {
  return v.IsArray() ? "ARRAY<" + v.ArrayElementSqlType() + ">"
         : (v.type == kInt64 && v.IsUnsigned())
             ? "UINT64"
             : std::string(ElementSqlTypeName(v.type));
}
std::string CanonicalArrayElemType(SV type) {
  const std::string up = AsciiToUpper(type);
  const SV b = SV(up).substr(0, up.find('('));
  return OneOf(b, "DOUBLE", "FLOAT", "FLOAT32", "FLOAT64", "REAL") ? "FLOAT64"
         : OneOf(b, "BIGINT", "INT64", "INT", "INTEGER", "INT32", "INT16",
                 "SMALLINT", "INT8", "TINYINT")
             ? "INT64"
         : OneOf(b, "VARCHAR", "TEXT", "CHAR", "STRING") ? "STRING"
         : OneOf(b, "BOOLEAN", "BOOL")                   ? "BOOL"
                                                         : up;
}

template <typename Out>
StatusOr<Out> TryNumericCast(const Value& v, bool ext) {
  if (v.IsNull() || (!OneOf(v.type, kDouble, kNumeric, kInt64) &&
                     (!ext || v.type != kDate))) {
    return InvalidArg("numeric value required");
  }
  return v.type == kDouble ? static_cast<Out>(v.value.double_value)
         : v.type == kNumeric
             ? static_cast<Out>(v.value.numeric_value.ToDouble())
         : (ext && v.IsUnsigned())
             ? static_cast<Out>(static_cast<uint64_t>(v.value.int_value))
             : static_cast<Out>(v.value.int_value);
}

std::string FormatWeightDouble(double w) {
  if (!std::isfinite(w)) {
    return std::isnan(w) ? "nan" : (w > 0 ? "inf" : "-inf");
  }
  std::array<char, 64> buf{};
  auto [ptr, ec] = std::to_chars(buf.data(), buf.data() + buf.size(), w);
  (void)ec;
  return {buf.data(), static_cast<size_t>(ptr - buf.data())};
}

Status ParseApproxBound(const Value& num, SV fn, bool range_first,
                        int64_t* out) {
  auto err = [&](const char* s) {
    return InvalidArg("The second argument to " + std::string(fn) + s);
  };
  const char* kPos = " function must be positive";
  const char* kMax = " function cannot be greater than 100000";
  const char* kInt =
      range_first ? " function must be an integer" : " must be an integer";
  if (num.IsNull() || !OneOf(num.type, kInt64, kDouble)) {
    return err(num.IsNull() ? " function must not be NULL" : kInt);
  }
  int64_t n = num.type == kInt64 ? num.value.int_value : 0;
  if (num.type == kDouble) {
    const double d = num.value.double_value;
    if (range_first && (std::isnan(d) || d < 1.0 || d > 100000.0)) {
      return err(d > 100000.0 ? kMax : kPos);
    }
    if (!std::isfinite(d) || std::floor(d) != d) {
      return err(kInt);
    }
    n = static_cast<int64_t>(d);
  }
  if (n < 1 || n > 100000) {
    return err(n < 1 ? kPos : kMax);
  }
  *out = n;
  return Ok();
}
template <typename... Ts>
void AppendPods(std::string* dst, Ts... vs) {
  (dst->append(reinterpret_cast<const char*>(&vs), sizeof(Ts)), ...);
}
template <typename T>
std::string PackPod(T v) {
  return {reinterpret_cast<const char*>(&v), sizeof(T)};
}
template <typename T>
T UnpackPod(SV s) {
  T v{};
  if (s.size() == sizeof(T)) {
    std::memcpy(&v, s.data(), s.size());
  }
  return v;
}
template <typename... Ts>
Status ReadPods(SV* src, Ts*... outs) {
  constexpr size_t kNeed = (sizeof(Ts) + ...);
  if (src->size() < kNeed) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated partial aggregate state");
  }
  size_t off = 0;
  ((std::memcpy(outs, src->data() + off, sizeof(Ts)), off += sizeof(Ts)), ...);
  src->remove_prefix(kNeed);
  return Ok();
}

void UpdateHll(std::vector<uint8_t>& regs, const Value& canonical) {
  constexpr uint32_t kP = ApproxDistinctHll::kPrecision;
  const uint64_t h = SplitMix64(
      static_cast<uint64_t>(DistinctValueHash{}(canonical)) ^
      (static_cast<uint64_t>(canonical.type) * 0x9e3779b97f4a7c15ULL));
  const uint64_t rem = (h << kP) | (uint64_t{1} << (kP - 1U));
  uint8_t& r = regs[h >> (64U - kP)];
  r = std::max(r, static_cast<uint8_t>(std::countl_zero(rem) + 1));
}

void PromoteHllToDense(ApproxDistinctHll& hll) {
  hll.registers.assign(ApproxDistinctHll::kNumRegisters, 0);
  for (const Value& v : hll.sparse) {
    UpdateHll(hll.registers, v);
  }
  DistinctValueSet().swap(hll.sparse);
  hll.dense = true;
}

size_t KllLevelCapacity(size_t level, size_t height) noexcept {
  constexpr size_t kK = ApproxQuantilesKll::kBaseK;
  return height <= 1
             ? kK * 2
             : std::max<size_t>(
                   16, static_cast<size_t>(std::ceil(
                           static_cast<double>(kK) *
                           std::pow(2.0 / 3.0,
                                    static_cast<double>(height - 1 - level)))));
}

void EnsureKllLevels(ApproxQuantilesKll& kll, size_t n) {
  if (kll.levels.size() < n) {
    kll.levels.resize(n);
    kll.level_parity.resize(n, 0);
  }
}

void UpdateKllEndpoints(ApproxQuantilesKll& kll, const Value& lo,
                        const Value& hi) {
  if (!kll.has_endpoints || OrderByLess(lo, kll.min_val)) {
    kll.min_val = lo;
  }
  if (!kll.has_endpoints || OrderByLess(kll.max_val, hi)) {
    kll.max_val = hi;
  }
  kll.has_endpoints = true;
}
void CompactKllOverflow(ApproxQuantilesKll& kll) {
  for (size_t h = 0; h < kll.levels.size(); ++h) {
    while (kll.levels[h].size() >= KllLevelCapacity(h, kll.levels.size())) {
      kll.CompactLevel(h);
    }
  }
}

template <typename SetPtr, typename Arr, typename Fn>
void ForEachDistinct(const SetPtr& set, const Arr& arr, size_t n, Fn&& fn) {
  if (set) {
    rg::for_each(*set, fn);
  } else {
    std::for_each_n(arr.begin(), n, fn);
  }
}

template <typename Fn>
void ForEachBitsetInt(const std::vector<uint64_t>& words, int64_t base,
                      Fn&& fn) {
  for (size_t wi = 0; wi < words.size(); ++wi) {
    uint64_t w = words[wi];
    while (w != 0) {
      const auto bit = static_cast<size_t>(std::countr_zero(w));
      w &= w - 1;
      fn(base + static_cast<int64_t>(wi * 64U + bit));
    }
  }
}

template <typename Set, typename T, size_t kCap, typename Count, typename Eq>
bool InsertInlineOrSet(std::unique_ptr<Set>& set, std::array<T, kCap>& arr,
                       Count& n, T val, Eq eq) {
  if (set) {
    return set->insert(std::move(val)).second;
  }
  if (std::any_of(arr.begin(), arr.begin() + n,
                  [&](const T& x) { return eq(x, val); })) {
    return false;
  }
  if (n < kCap) {
    arr[n++] = std::move(val);
    return true;
  }
  set = std::make_unique<Set>();
  set->reserve(kCap * 2);
  for (size_t i = 0; i < n; ++i) {
    set->insert(std::move(arr[i]));
  }
  n = 0;
  return set->insert(std::move(val)).second;
}

Status AddCheckedSum(Acc& a, bool rhs_uns, Int128 rhs) {
  const Int128 next = a.int_total + rhs;
  if (a.sum_is_uint64 || rhs_uns) {
    if (a.PartialMode() != PartialAggMode::kPartial &&
        a.PartialMode() != PartialAggMode::kCombine &&
        (next < 0 || next > Int128{UINT64_MAX}))
      return OverflowErr("uint64 overflow in SUM");
    a.sum_is_uint64 = true;
  }
  a.int_total = next;
  return Ok();
}
constexpr UInt128 ComputePow10_38() noexcept {
  UInt128 v = 1;
  for (int i = 0; i < Numeric128::kMaxPrecision; ++i) v *= 10;
  return v;
}
constexpr UInt128 kNumericMaxUnscaledBound = ComputePow10_38();

[[nodiscard]] UInt128 RawNumericMagnitude(int64_t hi, uint64_t lo,
                                          bool* neg_out = nullptr) noexcept {
  const UInt128 bits =
      (static_cast<UInt128>(static_cast<uint64_t>(hi)) << 64) | lo;
  const bool neg = hi < 0;
  const UInt128 mag = neg ? (UInt128{0} - bits) : bits;
  if (neg_out != nullptr) *neg_out = neg && mag != 0;
  return mag;
}

[[nodiscard]] bool IsValidRawNumeric(int64_t hi, uint64_t lo,
                                     uint8_t scale) noexcept {
  return scale <= Numeric128::kMaxScale &&
         RawNumericMagnitude(hi, lo) < kNumericMaxUnscaledBound;
}

}  // namespace

bool WideNumericSum::IsZero() const noexcept {
  return rg::all_of(limbs, [](uint64_t w) { return w == 0; });
}

WideNumericSum WideNumericSum::FromRaw(int64_t hi, uint64_t lo,
                                       uint8_t sc) noexcept {
  WideNumericSum out;
  const UInt128 mag = RawNumericMagnitude(hi, lo, &out.neg);
  out.limbs[0] = static_cast<uint64_t>(mag);
  out.limbs[1] = static_cast<uint64_t>(mag >> 64);
  out.scale = sc;
  return out;
}

WideNumericSum WideNumericSum::FromNumeric(const Numeric128& v) noexcept {
  return FromRaw(v.RawHi(), v.RawLo(), v.Scale());
}

WideNumericSum WideNumericSum::FromInt128(Int128 v) noexcept {
  const auto bits = static_cast<UInt128>(v);
  return FromRaw(static_cast<int64_t>(static_cast<uint64_t>(bits >> 64)),
                 static_cast<uint64_t>(bits), 0);
}

bool WideNumericSum::MulU64(uint64_t factor) noexcept {
  UInt128 carry = 0;
  for (uint64_t& limb : limbs) {
    const UInt128 prod =
        static_cast<UInt128>(limb) * static_cast<UInt128>(factor) + carry;
    limb = static_cast<uint64_t>(prod);
    carry = prod >> 64;
  }
  return carry == 0;
}

bool WideNumericSum::MulPow10(uint8_t exp) noexcept {
  if (exp == 0 || IsZero()) return true;
  constexpr uint64_t kPow10_19 = 10'000'000'000'000'000'000ULL;
  while (exp >= 19) {
    if (!MulU64(kPow10_19)) return false;
    exp = static_cast<uint8_t>(exp - 19);
  }
  if (exp > 0) {
    uint64_t f = 1;
    for (uint8_t i = 0; i < exp; ++i) f *= 10;
    if (!MulU64(f)) return false;
  }
  return true;
}

int WideNumericSum::CompareMag(const WideNumericSum& a,
                               const WideNumericSum& b) noexcept {
  for (size_t i = a.limbs.size(); i-- > 0;) {
    if (a.limbs[i] != b.limbs[i]) return a.limbs[i] < b.limbs[i] ? -1 : 1;
  }
  return 0;
}

Status WideNumericSum::Add(WideNumericSum rhs) {
  WideNumericSum lhs = *this;
  const uint8_t target_scale = std::max(lhs.scale, rhs.scale);
  if (!lhs.MulPow10(static_cast<uint8_t>(target_scale - lhs.scale)) ||
      !rhs.MulPow10(static_cast<uint8_t>(target_scale - rhs.scale))) {
    return InvalidArg("NUMERIC overflow in addition");
  }
  lhs.scale = target_scale;
  if (lhs.neg == rhs.neg) {
    UInt128 carry = 0;
    for (size_t i = 0; i < lhs.limbs.size(); ++i) {
      const UInt128 sum = static_cast<UInt128>(lhs.limbs[i]) +
                          static_cast<UInt128>(rhs.limbs[i]) + carry;
      lhs.limbs[i] = static_cast<uint64_t>(sum);
      carry = sum >> 64;
    }
    if (carry != 0) return InvalidArg("NUMERIC overflow in addition");
  } else {
    const int cmp = CompareMag(lhs, rhs);
    if (cmp == 0) {
      lhs.limbs.fill(0);
      lhs.neg = false;
    } else {
      const auto& hi = cmp > 0 ? lhs.limbs : rhs.limbs;
      const auto& lo = cmp > 0 ? rhs.limbs : lhs.limbs;
      const bool res_neg = cmp > 0 ? lhs.neg : rhs.neg;
      uint64_t borrow = 0;
      for (size_t i = 0; i < lhs.limbs.size(); ++i) {
        const UInt128 h = hi[i];
        const UInt128 l = static_cast<UInt128>(lo[i]) + borrow;
        if (h >= l) {
          lhs.limbs[i] = static_cast<uint64_t>(h - l);
          borrow = 0;
        } else {
          lhs.limbs[i] = static_cast<uint64_t>((UInt128{1} << 64) + h - l);
          borrow = 1;
        }
      }
      lhs.neg = res_neg;
    }
  }
  if (lhs.IsZero()) lhs.neg = false;
  *this = lhs;
  return Ok();
}

StatusOr<Numeric128> WideNumericSum::ToNumeric128() const {
  for (size_t i = 2; i < limbs.size(); ++i) {
    if (limbs[i] != 0) return InvalidArg("NUMERIC overflow in addition");
  }
  const UInt128 mag = (static_cast<UInt128>(limbs[1]) << 64) | limbs[0];
  if (mag >= kNumericMaxUnscaledBound) {
    return InvalidArg("NUMERIC overflow in addition");
  }
  if (mag == 0) return Numeric128::Zero(scale);
  const UInt128 tc = neg ? (UInt128{0} - mag) : mag;
  return Numeric128::FromRaw(
      static_cast<int64_t>(static_cast<uint64_t>(tc >> 64)),
      static_cast<uint64_t>(tc), scale);
}

double WideNumericSum::ToDouble() const noexcept {
  const bool high_zero =
      limbs[2] == 0 && limbs[3] == 0 && limbs[4] == 0 && limbs[5] == 0;
  if (high_zero) {
    const UInt128 mag = (static_cast<UInt128>(limbs[1]) << 64) | limbs[0];
    if (mag < kNumericMaxUnscaledBound) {
      if (mag == 0) return 0.0;
      const UInt128 tc = neg ? (UInt128{0} - mag) : mag;
      return Numeric128::FromRaw(
                 static_cast<int64_t>(static_cast<uint64_t>(tc >> 64)),
                 static_cast<uint64_t>(tc), scale)
          .ToDouble();
    }
  }
  double mag = 0.0;
  for (size_t i = limbs.size(); i-- > 0;) {
    if (limbs[i] != 0) {
      mag +=
          std::ldexp(static_cast<double>(limbs[i]), static_cast<int>(i) * 64);
    }
  }
  if (scale > 0) {
    mag /= std::pow(10.0, static_cast<double>(scale));
  }
  return neg ? -mag : mag;
}

namespace {

void SetNumericTotal(Acc& a, Numeric128 val) {
  a.numeric_total = val;
  a.total_is_numeric = true;
  a.int_total = 0;
  a.sum_is_uint64 = false;
}
double SumAsDouble(const Acc& a) {
  if (a.total_is_numeric) return a.numeric_total.ToDouble();
  const double integer = static_cast<double>(a.int_total);
  if (!a.total) return integer;
  // Avoid passing a synthetic +0.0 when no integer contributed so SUM(-0.0)
  // retains its negative zero sign.
  return a.int_total != 0 ? a.total->RoundWith(integer) : a.total->Round();
}
Status UpdateExtreme(Value& cur, bool is_min, const Value& cand) {
  if (cand.IsNull()) {
    return Ok();
  }
  if (cur.IsNull()) {
    cur = cand;
    return Ok();
  }
  ASSIGN_OR_RETURN(bool, rep, is_min ? cand.TryLess(cur) : cur.TryLess(cand));
  if (rep) {
    cur = cand;
  }
  return Ok();
}
Status MergeExtreme(Acc& a, bool is_min, int64_t cnt, bool nan,
                    const Value& ext) {
  a.saw_nan_ = a.saw_nan_ || nan;
  a.count += cnt;
  return a.saw_nan_ ? Ok() : UpdateExtreme(a.extreme, is_min, ext);
}
// Templated on private ColdState to keep helpers at shallow namespace scope.
Status ApplyApproxTopSum(auto& cold, const Value& value, const Value* weight) {
  auto& e = cold.FindOrAddTop(value);
  if (weight == nullptr || weight->IsNull()) {
    return Ok();
  }
  auto bad = [](SV got) {
    return OverflowErr(
        "APPROX_TOP_SUM does not support negative or NaN weights in the "
        "second argument; got " +
        std::string(got));
  };
  if (weight->type == kInt64) {
    const int64_t w = weight->value.int_value;
    if (w < 0) {
      return bad(std::to_string(w));
    }
    if (e.is_double) {
      e.sum += static_cast<EF>(w);
    } else {
      int64_t next = 0;
      if (__builtin_add_overflow(e.int_sum, w, &next)) {
        return OverflowErr("int64 overflow: " + std::to_string(e.int_sum) +
                           " + " + std::to_string(w));
      }
      e.int_sum = next;
      e.sum = static_cast<EF>(next);
    }
  } else if (weight->type == kDouble) {
    const double w = weight->value.double_value;
    if (std::isnan(w) || w < 0) {
      return bad(FormatWeightDouble(w));
    }
    e.is_double = true;
    e.sum += static_cast<EF>(w);
  } else {
    return InvalidArg("numeric weight required");
  }
  ++e.weights;
  return Ok();
}
Status ApplyBit(auto& cold, AT type, const Value& value) {
  if (value.type != kInt64) {
    return InvalidArg("BIT aggregate requires an integer argument");
  }
  const int64_t v = value.value.int_value;
  cold.bit_is_uint64_ = cold.bit_is_uint64_ || value.IsUnsigned();
  cold.bit_acc_ = !cold.bit_acc_    ? v
                  : type == kBitAnd ? (*cold.bit_acc_ & v)
                  : type == kBitOr  ? (*cold.bit_acc_ | v)
                                    : (*cold.bit_acc_ ^ v);
  return Ok();
}
Status ApplyArrayConcat(auto& cold, const Value& value) {
  if (!value.IsArray()) {
    return InvalidArg("ARRAY_CONCAT_AGG requires an ARRAY argument");
  }
  const auto& elems = value.ArrayElements();
  std::string at = value.ArrayElementSqlType();
  if (const Value* fn = at.empty() ? FirstNonNull(elems) : nullptr) {
    at = RuntimeElementSqlType(*fn);
  }
  if (!elems.empty() && !at.empty() && cold.concat_has_non_empty_type_ &&
      CanonicalArrayElemType(cold.elem_type_) != CanonicalArrayElemType(at)) {
    return InvalidArg(
        "ARRAY_CONCAT_AGG arguments must have matching element types");
  }
  if (!at.empty() && !cold.concat_has_non_empty_type_ &&
      (!elems.empty() || cold.elem_type_.empty())) {
    cold.elem_type_ = at;
    cold.concat_has_non_empty_type_ = !elems.empty();
  }
  cold.array_values_.insert(cold.array_values_.end(), elems.begin(),
                            elems.end());
  ++cold.concat_array_count_;
  return Ok();
}
Status ApplyPercentile(auto& cold, bool is_disc, bool respect_nulls,
                       const Value& value, const VV& trailing,
                       const VV& order_keys) {
  const std::string fn = is_disc ? "PERCENTILE_DISC" : "PERCENTILE_CONT";
  if (trailing.empty() && order_keys.empty()) {
    return InvalidArg(fn + " requires two arguments");
  }
  const Value& val = trailing.empty() ? order_keys[0] : value;
  const Value& pct = trailing.empty() ? value : trailing[0];
  if (val.IsNull() && !respect_nulls) {
    return Ok();
  }
  auto p_or = TryNumericCast<double>(pct, false);
  if (!p_or.HasValue()) {
    return InvalidArg("The second argument to " + fn + " must be numeric");
  }
  const double p = p_or.Value();
  if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
    return InvalidArg("The second argument to " + fn +
                      " must be between 0 and 1");
  }
  cold.percentile_p_ = p;
  if (is_disc) {
    cold.percentile_originals_.push_back(val);
  } else if (val.IsNull()) {
    ++cold.percentile_null_count_;
  } else {
    ASSIGN_OR_RETURN(double, d, TryNumericCast<double>(val, false));
    cold.percentile_values_.push_back(d);
  }
  return Ok();
}
WelfordState LoadColdWelford(const auto& st) noexcept {
  return WelfordState{.origin = st.sy, .mean = st.sx, .m2 = st.sxx};
}
void StoreColdWelford(auto* st, const WelfordState& ws) noexcept {
  st->sy = ws.origin;
  st->sx = ws.mean;
  st->sxx = ws.m2;
}
Status ApplyStat(auto& cold, int64_t& cnt, AT t, const Value& v,
                 const VV& trailing) {
  auto& st = cold;
  if (IsVarianceAggregate(t)) {
    if (cnt == INT64_MAX) return OverflowErr("aggregate count overflow");
    ASSIGN_OR_RETURN(EF, x, TryNumericCast<EF>(v, true));
    WelfordState ws = cnt > 0 ? LoadColdWelford(st) : WelfordState{};
    ws.Add(&cnt, x);
    StoreColdWelford(&st, ws);
    return Ok();
  }
  if (trailing.empty()) {
    return InvalidArg(::tinylamb::ToString(t) + " requires two arguments");
  }
  if (trailing[0].IsNull()) {
    return Ok();
  }
  ASSIGN_OR_RETURN(EF, y, TryNumericCast<EF>(v, true));
  ASSIGN_OR_RETURN(EF, x, TryNumericCast<EF>(trailing[0], true));
  st.sy += y;
  st.syy += y * y;
  st.sx += x;
  st.sxx += x * x;
  st.sxy += x * y;
  ++cnt;
  return Ok();
}
StatusOr<Value> FinishPercentile(auto& cold, bool is_disc) {
  const size_t nulls = cold.percentile_null_count_;
  auto& orig = cold.percentile_originals_;
  auto& vals = cold.percentile_values_;
  const size_t n = is_disc ? orig.size() : nulls + vals.size();
  if (!cold.percentile_p_ || n == 0) {
    return Value();
  }
  const double p = *cold.percentile_p_;
  if (is_disc) {
    std::sort(orig.begin(), orig.end(), OrderByLess);
    const double dp = std::ceil(p * static_cast<double>(n));
    return orig[dp <= 1.0 ? 0 : std::min(static_cast<size_t>(dp) - 1, n - 1)];
  }
  std::sort(vals.begin(), vals.end(), [](double x, double y) {
    return std::isnan(x) ? !std::isnan(y) : (!std::isnan(y) && x < y);
  });
  const double pos = p * static_cast<double>(n - 1);
  const size_t lo = std::min(static_cast<size_t>(std::floor(pos)), n - 1);
  const size_t hi = std::min(static_cast<size_t>(std::ceil(pos)), n - 1);
  if (lo < nulls) {
    return hi < nulls ? Value() : Value(vals[hi - nulls]);
  }
  const double a = vals[lo - nulls], b = vals[hi - nulls];
  const double f = pos - static_cast<double>(lo);
  return Value(
      f <= 0.0 ? a : ((f >= 1.0 || a == b) ? b : (a * (1.0 - f)) + (b * f)));
}
Value FinishStat(const auto& st, AT t, int64_t n) {
  auto dbl = [](EF x) { return Value(static_cast<double>(x)); };
  if (IsVarianceAggregate(t)) {
    return FinishVarianceValue(t, n,
                               n > 0 ? LoadColdWelford(st) : WelfordState{});
  }
  if (n == 0) {
    return {};
  }
  const EF mx = st.sx / n, my = st.sy / n;
  const EF sxy = st.sxy - (n * mx * my), sxx = st.sxx - (n * mx * mx),
           syy = st.syy - (n * my * my);
  return t == kRegrAvgX    ? dbl(mx)
         : t == kRegrAvgY  ? dbl(my)
         : t == kRegrSxx   ? dbl(sxx)
         : t == kRegrSyy   ? dbl(syy)
         : t == kRegrSxy   ? dbl(sxy)
         : t == kCovarPop  ? dbl(sxy / n)
         : n < 2           ? Value()
         : t == kCovarSamp ? dbl(sxy / (n - 1))
         : t == kCorr
             ? ((sxx <= 0 || syy <= 0) ? Value(kNaN)
                                       : dbl(sxy / platform::Sqrt(sxx * syy)))
         : sxx <= 0            ? Value()
         : t == kRegrSlope     ? dbl(sxy / sxx)
         : t == kRegrIntercept ? dbl(my - ((sxy / sxx) * mx))
         : (t == kRegrR2 && syy > 0)
             ? Value(std::clamp(static_cast<double>((sxy * sxy) / (sxx * syy)),
                                0.0, 1.0))
             : Value();
}
Value FinishApproxTop(auto& cold, bool is_sum) {
  auto& top = cold.top_;
  if (!cold.limit_arg_ || top.empty()) {
    return {};
  }
  const bool any_dbl =
      is_sum && rg::any_of(top, [](const auto& w) { return w.is_double; });
  std::stable_sort(top.begin(), top.end(), [&](const auto& l, const auto& r) {
    return !is_sum                              ? l.int_sum > r.int_sum
           : (l.weights == 0 || r.weights == 0) ? l.weights != 0
                                                : l.sum > r.sum;
  });
  const size_t k = std::min(top.size(), static_cast<size_t>(*cold.limit_arg_));
  VV elems;
  elems.reserve(k);
  for (size_t i = 0; i < k; ++i) {
    const auto& w = top[i];
    const Value& v = w.value;
    const std::string vs =
        v.IsNull() ? "null"
        : OneOf(v.type, kVarChar, kBytes)
            ? json_text::EncodeJsonString(v.RawBytesView())
        : v.type == kDate
            ? json_text::EncodeJsonString(FormatDateDays(v.DateDays()))
        : OneOf(v.type, kTimestamp, kDatetime, kTime, kInterval)
            ? json_text::EncodeJsonString(v.AsString())
            : v.AsString();
    const std::string ms = (is_sum && w.weights == 0) ? "null"
                           : any_dbl
                               ? FormatWeightDouble(static_cast<double>(w.sum))
                               : std::to_string(w.int_sum);
    std::string out = "{\"value\":";
    out.append(vs).append(is_sum ? ",\"sum\":" : ",\"count\":").append(ms);
    out.push_back('}');
    elems.emplace_back(std::move(out));
  }
  return Value::Array(std::move(elems), "STRING");
}
StatusOr<Value> FinishColdState(auto& cold, AT type, int64_t n) {
  if (OneOf(type, kArrayAgg, kStringAgg)) {
    if (cold.array_values_.empty()) {
      return Value();
    }
    const Value* first = FirstNonNull(cold.array_values_);
    if (type == kArrayAgg) {
      std::string et = (cold.elem_type_.empty() && first != nullptr)
                           ? RuntimeElementSqlType(*first)
                           : cold.elem_type_;
      return Value::Array(cold.array_values_,
                          et.empty() ? "INT64" : std::move(et));
    }
    const SV sep = cold.delimiter_ ? SV(*cold.delimiter_) : ",";
    std::string out;
    out.reserve(cold.array_values_.size());
    for (size_t i = 0; i < cold.array_values_.size(); ++i) {
      out += i != 0U ? sep : SV{};
      if (!cold.array_values_[i].IsNull()) {
        out += RawTextOrString(cold.array_values_[i]);
      }
    }
    return (first != nullptr && first->type == kBytes)
               ? Value::Bytes(std::move(out))
               : Value(std::move(out));
  }
  if (type == kMode) {
    const auto it = rg::max_element(cold.mode_entries_, {},
                                    &std::pair<Value, int64_t>::second);
    return it == cold.mode_entries_.end() ? Value() : it->first;
  }
  if (type == kApproxQuantiles) {
    if (!cold.limit_arg_ || !cold.approx_quantiles_ ||
        cold.approx_quantiles_->Empty()) {
      return Value();
    }
    VV picked = cold.approx_quantiles_->ExtractQuantiles(*cold.limit_arg_);
    std::string et = cold.elem_type_.empty()
                         ? cold.approx_quantiles_->InferElementTypeName()
                         : cold.elem_type_;
    if (et == "BOOL") {
      for (Value& v : picked) {
        if (v.type == kVarChar) {
          v = Value(int64_t{v.value.varchar_value == "true" ? 1 : 0});
        }
      }
    }
    return Value::Array(std::move(picked), std::move(et));
  }
  if (OneOf(type, kElementwiseSum, kElementwiseAvg)) {
    if (!cold.ew_any_input_) {
      return Value();
    }
    const bool is_avg = type == kElementwiseAvg;
    VV elems;
    elems.reserve(cold.ew_.size());
    for (const auto& l : cold.ew_) {
      const double s =
          l.saw_int ? l.double_sum.RoundWith(static_cast<double>(l.int_sum))
                    : l.double_sum.Round();
      elems.push_back(l.count == 0   ? Value()
                      : is_avg       ? Value(s / static_cast<double>(l.count))
                      : l.saw_double ? Value(s)
                                     : Value(l.int_sum));
    }
    const std::string up = is_avg ? "" : AsciiToUpper(cold.elem_type_);
    constexpr auto kNpos = std::string::npos;
    const char* et = is_avg                     ? "DOUBLE"
                     : up.find("UINT") != kNpos ? "UINT64"
                     : (up.find("DOUBLE") == kNpos && up.find("FLOAT") == kNpos)
                         ? "INT64"
                         : "DOUBLE";
    return Value::Array(std::move(elems), et);
  }
  return OneOf(type, kApproxTopCount, kApproxTopSum)
             ? FinishApproxTop(cold, type == kApproxTopSum)
         : OneOf(type, kBitAnd, kBitOr, kBitXor)
             ? (!cold.bit_acc_        ? Value()
                : cold.bit_is_uint64_ ? Value(*cold.bit_acc_).WithUnsigned()
                                      : Value(*cold.bit_acc_))
         : type == kArrayConcatAgg
             ? (cold.concat_array_count_ == 0
                    ? Value()
                    : Value::Array(cold.array_values_, cold.elem_type_.empty()
                                                           ? "INT64"
                                                           : cold.elem_type_))
         : OneOf(type, kPercentileDisc, kPercentileCont)
             ? FinishPercentile(cold, type == kPercentileDisc)
             : FinishStat(cold, type, n);
}

void SortBufferedRows(std::vector<AggregateInput>& rows,
                      const std::vector<WindowOrderTerm>& terms) {
  const Value empty_key;
  std::stable_sort(rows.begin(), rows.end(), [&](const auto& l, const auto& r) {
    for (size_t t = 0; t < terms.size(); ++t) {
      const WindowOrderTerm& term = terms[t];
      const Value& a = t < l.order_keys.size() ? l.order_keys[t] : empty_key;
      const Value& b = t < r.order_keys.size() ? r.order_keys[t] : empty_key;
      if (a.IsNull() != b.IsNull()) {
        return a.IsNull() == term.nulls_first.value_or(term.ascending);
      }
      if (!a.IsNull()) {
        if (const int c = CompareForOrderBy(a, b); c != 0) {
          return term.ascending ? (c < 0) : (c > 0);
        }
      }
    }
    return false;
  });
}

}  // namespace

bool ContainsAggregate(const Expression& expression) {
  if (!expression) {
    return false;
  }
  const TypeTag t = expression->Type();
  // Subqueries and window calls carry their own aggregate scope.
  return t == TypeTag::kAggregateExp ||
         (OneOf(t, TypeTag::kBinaryExp, TypeTag::kUnaryExp, TypeTag::kInExp,
                TypeTag::kCaseExp, TypeTag::kFunctionCallExp, TypeTag::kCastExp,
                TypeTag::kArrayExp) &&
          rg::any_of(ExpressionChildren(expression), ContainsAggregate));
}

void CollectAggregates(const Expression& expression,
                       std::vector<const AggregateExpression*>* aggregates,
                       std::unordered_set<const AggregateExpression*>* seen) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    const AggregateExpression* agg = &expression->AsAggregateExpression();
    if (seen->insert(agg).second) {
      aggregates->push_back(agg);
    }
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectAggregates(child, aggregates, seen);
  }
}

static std::string ArrayAggElementSqlType(const Expression& arg,
                                          const Column& col,
                                          std::span<const Value> values) {
  if (const Value* first = FirstNonNull(values)) {
    return RuntimeElementSqlType(*first);
  }
  if (arg) {
    if (arg->Type() == TypeTag::kCastExp)
      return arg->AsCastExpression().TargetTypeName();
    if (col.Type() == kInt64 && col.IsUnsigned()) return "UINT64";
    if (col.Type() == kArray && !values.empty())
      return col.RuntimeSqlTypeName();
    if (auto t = ElementSqlTypeName(col.Type()); !t.empty())
      return std::string(t);
  }
  return values.empty() ? "" : "INT64";
}

std::string ArrayAggElementSqlType(const Expression& arg, const Schema& schema,
                                   std::span<const Value> values) {
  return ArrayAggElementSqlType(
      arg,
      arg ? ProjectionExpressionColumn("", arg, schema) : Column("", kNull),
      values);
}

Acc::Shape Acc::AnalyzeShape(const AggregateExpression* agg,
                             const Schema* input_schema) {
  Shape shape;
  if (agg == nullptr) {
    return shape;
  }
  const AT t = agg->GetType();
  shape.distinct_mode =
      agg->Distinct() && (agg->NeedsGroupContext() || !IsIdempotentDistinct(t));
  shape.resolved_element_type = agg->ArrayElementSqlType();
  if (shape.resolved_element_type.empty() && agg->Child() != nullptr &&
      OneOf(t, kApproxQuantiles, kArrayAgg, kSum)) {
    static const Schema kEmpty;
    const auto& schema = input_schema != nullptr ? *input_schema : kEmpty;
    const Column col = ProjectionExpressionColumn("", agg->Child(), schema);
    if (t == kArrayAgg) {
      shape.resolved_element_type =
          ArrayAggElementSqlType(agg->Child(), col, {});
    } else if (t == kSum) {
      if (col.Type() == kInt64 && col.IsUnsigned()) {
        shape.resolved_element_type = "UINT64";
      }
    } else {
      shape.resolved_element_type =
          OneOf(col.Type(), kTimestamp, kDatetime, kTime, kInterval)
              ? std::string(ElementSqlTypeName(col.Type()))
          : col.Type() == kVarChar ? "STRING"
                                   : "";
    }
  }
  shape.sum_is_uint64 = t == kSum && shape.resolved_element_type == "UINT64";
  shape.needs_buffer =
      OneOf(t, kArrayAgg, kStringAgg) || agg->NeedsGroupContext();
  return shape;
}

struct Acc::DistinctValueState {
  using DoubleSet = FlatHashMap<uint64_t, uint8_t>;
  static constexpr size_t kInlineDoubleCapacity = 8;
  std::unique_ptr<DistinctValueSet> set;
  std::unique_ptr<DoubleSet> double_set;
  size_t inline_value_count{0};
  size_t inline_double_count{0};
  size_t retained_value_bytes{0};
  std::array<Value, kInlineDistinctValueCapacity> inline_values{};
  std::array<uint64_t, kInlineDoubleCapacity> inline_doubles{};

  bool InsertDoubleBits(uint64_t bits) {
    if (double_set) {
      return double_set->try_emplace(bits, uint8_t{0}).second;
    }
    for (size_t i = 0; i < inline_double_count; ++i) {
      if (inline_doubles[i] == bits) {
        return false;
      }
    }
    if (inline_double_count < kInlineDoubleCapacity) {
      inline_doubles[inline_double_count++] = bits;
      return true;
    }
    double_set = std::make_unique<DoubleSet>();
    double_set->reserve(kInlineDoubleCapacity * 2);
    for (size_t i = 0; i < inline_double_count; ++i) {
      double_set->try_emplace(inline_doubles[i], uint8_t{0});
    }
    inline_double_count = 0;
    return double_set->try_emplace(bits, uint8_t{0}).second;
  }
};

struct Acc::ColdState {
  struct TopEntry {
    Value value;
    EF sum = 0;
    int64_t int_sum = 0, weights = 0;
    bool is_double = false;
  };
  struct EwLane {
    int64_t int_sum = 0, count = 0;
    ExactF64Sum double_sum;
    bool saw_double = false;
    bool saw_int = false;
  };

  TopEntry& FindOrAddTop(const Value& v) {
    const auto it = rg::find_if(top_, [&](const TopEntry& e) {
      return e.value.IsNull() == v.IsNull() && (v.IsNull() || e.value == v);
    });
    return it != top_.end() ? *it : top_.emplace_back(TopEntry{.value = v});
  }

  struct NarrowDistinctBitset {
    static constexpr size_t kBits = 65536;
    static constexpr size_t kWords = kBits / 64;
    static constexpr size_t kBytes = kWords * sizeof(uint64_t);
    static constexpr size_t kPromoteThreshold = 256;
    std::vector<uint64_t> words;
    int64_t base{0};
    size_t count{0};
  };
  std::unique_ptr<NarrowDistinctBitset> distinct_bitset_;
  std::unique_ptr<std::vector<AggregateInput>> buffer_;
  VV array_values_, percentile_originals_;
  std::vector<double> percentile_values_;
  ProcessMemoryCharge lane_charge;
  std::vector<EwLane> ew_;
  std::vector<TopEntry> top_;
  std::vector<std::pair<Value, int64_t>> mode_entries_;
  std::unique_ptr<std::unordered_map<Value, size_t>> mode_index_;
  std::vector<std::string> sketch_values_;
  std::unique_ptr<ApproxQuantilesKll> approx_quantiles_;
  std::unique_ptr<ApproxDistinctHll> approx_distinct_;
  std::optional<std::string> delimiter_;
  std::optional<int64_t> bit_acc_, limit_arg_;
  std::optional<double> percentile_p_;
  std::optional<WideNumericSum> wide_numeric_;
  // Shared by disjoint ARRAY_AGG/APPROX_QUANTILES/ARRAY_CONCAT/ELEMENTWISE_*.
  std::string elem_type_;
  // For VAR_*/STDDEV_*, `sy` holds Welford `origin`, `sx` `mean`, `sxx` `m2`.
  EF sx = 0, sxx = 0, sy = 0, syy = 0, sxy = 0;
  size_t concat_array_count_ = 0, percentile_null_count_ = 0;
  int64_t sketch_precision_ = 0;
  int sketch_type_ = 0;
  bool bit_is_uint64_ = false, array_saw_null_ = false;
  bool concat_has_non_empty_type_ = false, ew_any_input_ = false;
  bool saw_any_ = false, saw_null_param_ = false;
  bool distinct_bitset_spilled_ = false;
};

Status Acc::AddNumericValue(const Numeric128& nv) {
  if (cold_ && cold_->wide_numeric_) {
    return cold_->wide_numeric_->Add(WideNumericSum::FromNumeric(nv));
  }
  const bool defer = PartialMode() != PartialAggMode::kNone;
  const auto promote = [&](WideNumericSum lhs) -> Status {
    RETURN_IF_FAIL(lhs.Add(WideNumericSum::FromNumeric(nv)));
    try {
      EnsureCold().wide_numeric_ = lhs;
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    SetNumericTotal(*this, Numeric128::Zero(0));
    return Ok();
  };
  if (!total_is_numeric) {
    const auto bits = static_cast<UInt128>(int_total);
    const auto hi = static_cast<int64_t>(static_cast<uint64_t>(bits >> 64));
    const auto lo = static_cast<uint64_t>(bits);
    if (!IsValidRawNumeric(hi, lo, 0)) {
      if (!defer) return InvalidArg("NUMERIC overflow in addition");
      return promote(WideNumericSum::FromInt128(int_total));
    }
    const Numeric128 lhs = Numeric128::FromRaw(hi, lo, 0);
    auto sum = Numeric128::Add(lhs, nv);
    if (sum.HasValue()) {
      SetNumericTotal(*this, sum.Value());
      return Ok();
    }
    if (!defer) return sum.GetStatus();
    return promote(WideNumericSum::FromNumeric(lhs));
  }
  auto sum = Numeric128::Add(numeric_total, nv);
  if (sum.HasValue()) {
    numeric_total = sum.Value();
    return Ok();
  }
  if (!defer) return sum.GetStatus();
  return promote(WideNumericSum::FromNumeric(numeric_total));
}

void Acc::FlushNumericToDouble() {
  if (!total_is_numeric) return;
  if (cold_ && cold_->wide_numeric_) {
    Floating().Add(cold_->wide_numeric_->ToDouble());
    cold_->wide_numeric_.reset();
  } else {
    Floating().Add(numeric_total.ToDouble());
  }
  numeric_total = Numeric128::Zero(0);
  total_is_numeric = false;
}

StatusOr<Numeric128> Acc::FinishNumericTotal() const {
  if (cold_ && cold_->wide_numeric_) {
    return cold_->wide_numeric_->ToNumeric128();
  }
  return numeric_total;
}

Status Acc::ApplySumAvg(bool is_avg, const Value& v) {
  if (count == INT64_MAX) return OverflowErr("aggregate count overflow");
  if (v.type == kNumeric) {
    const Numeric128& nv = v.value.numeric_value;
    if (total_is_double || (is_avg && count > 0 && !total_is_numeric)) {
      Floating().Add(nv.ToDouble());
      total_is_double = total_is_double || is_avg;
    } else if (!total_is_numeric && (is_avg || count == 0)) {
      SetNumericTotal(*this, nv);
    } else {
      RETURN_IF_FAIL(AddNumericValue(nv));
    }
  } else if (v.type == kDouble) {
    sum_saw_infinite_input_ = sum_saw_infinite_input_ ||
                              (!is_avg && std::isinf(v.value.double_value));
    if (!total_is_double && !total_is_numeric && count > 0 && int_total == 0) {
      Floating().Add(0.0);
    }
    FlushNumericToDouble();
    Floating().Add(v.value.double_value);
    total_is_double = true;
  } else if (OneOf(v.type, kInt64, kDate)) {
    const int64_t iv = v.value.int_value;
    const auto uv = static_cast<uint64_t>(iv);
    const bool uns = v.IsUnsigned();
    if (total_is_numeric) {
      const Numeric128 in =
          uns ? Numeric128::FromUint64(uv, 0) : Numeric128::FromInt64(iv, 0);
      RETURN_IF_FAIL(AddNumericValue(in));
    } else if (is_avg && (uns || v.type == kDate)) {
      Floating().Add(uns ? static_cast<double>(uv) : static_cast<double>(iv));
      total_is_double = true;
    } else {
      RETURN_IF_FAIL(AddCheckedSum(*this, uns, uns ? Int128{uv} : Int128{iv}));
      if (total_is_double && int_total == 0) Floating().Add(0.0);
    }
  } else {
    return InvalidArg("numeric value required");
  }
  ++count;
  return Ok();
}

Status Acc::MergeSumAvg(const Acc& b, bool is_avg) {
  if (b.count < 0 || count > INT64_MAX - b.count)
    return OverflowErr("aggregate count overflow");
  if (total_is_numeric || b.total_is_numeric) {
    const bool b_wide = b.cold_ && b.cold_->wide_numeric_.has_value();
    const bool a_wide = cold_ && cold_->wide_numeric_.has_value();
    const bool to_dbl = total_is_double || b.total_is_double ||
                        (is_avg && ((!total_is_numeric && count > 0) ||
                                    (!b.total_is_numeric && b.count > 0)));
    if (to_dbl) {
      FlushNumericToDouble();
      if (b.total) Floating().Merge(*b.total);
      if (b.total_is_numeric) {
        Floating().Add(b_wide ? b.cold_->wide_numeric_->ToDouble()
                              : b.numeric_total.ToDouble());
      } else if (is_avg && b.int_total) {
        AddInt128ToExactSum(Floating(), b.int_total);
      } else if (b.sum_is_uint64 || b.int_total) {
        Floating().Add(static_cast<double>(b.int_total));
      }
      total_is_double = true;
      sum_saw_infinite_input_ =
          sum_saw_infinite_input_ || (!is_avg && b.sum_saw_infinite_input_);
    } else if (!total_is_numeric && count == 0) {
      if (b_wide) {
        if (PartialMode() == PartialAggMode::kNone) {
          ASSIGN_OR_RETURN(Numeric128, narrow,
                           b.cold_->wide_numeric_->ToNumeric128());
          SetNumericTotal(*this, narrow);
        } else {
          try {
            EnsureCold().wide_numeric_ = *b.cold_->wide_numeric_;
          } catch (const std::bad_alloc&) {
            return Status::kMemoryLimitExceeded;
          }
          SetNumericTotal(*this, Numeric128::Zero(0));
        }
      } else {
        SetNumericTotal(*this, b.numeric_total);
      }
    } else if (b.total_is_numeric || b.count > 0) {
      const auto as_wide = [](const Acc& x) {
        if (x.cold_ && x.cold_->wide_numeric_) return *x.cold_->wide_numeric_;
        if (x.total_is_numeric) {
          return WideNumericSum::FromNumeric(x.numeric_total);
        }
        return WideNumericSum::FromInt128(x.int_total);
      };
      if (a_wide || b_wide) {
        WideNumericSum sum = as_wide(*this);
        RETURN_IF_FAIL(sum.Add(as_wide(b)));
        if (PartialMode() == PartialAggMode::kNone) {
          ASSIGN_OR_RETURN(Numeric128, narrow, sum.ToNumeric128());
          if (cold_) cold_->wide_numeric_.reset();
          SetNumericTotal(*this, narrow);
        } else {
          try {
            EnsureCold().wide_numeric_ = sum;
          } catch (const std::bad_alloc&) {
            return Status::kMemoryLimitExceeded;
          }
          SetNumericTotal(*this, Numeric128::Zero(0));
        }
      } else if (b.total_is_numeric) {
        RETURN_IF_FAIL(AddNumericValue(b.numeric_total));
      } else {
        const auto bits = static_cast<UInt128>(b.int_total);
        const auto hi = static_cast<int64_t>(static_cast<uint64_t>(bits >> 64));
        const auto lo = static_cast<uint64_t>(bits);
        if (IsValidRawNumeric(hi, lo, 0)) {
          RETURN_IF_FAIL(AddNumericValue(Numeric128::FromRaw(hi, lo, 0)));
        } else if (PartialMode() == PartialAggMode::kNone) {
          return InvalidArg("NUMERIC overflow in addition");
        } else {
          WideNumericSum sum = as_wide(*this);
          RETURN_IF_FAIL(sum.Add(WideNumericSum::FromInt128(b.int_total)));
          try {
            EnsureCold().wide_numeric_ = sum;
          } catch (const std::bad_alloc&) {
            return Status::kMemoryLimitExceeded;
          }
          SetNumericTotal(*this, Numeric128::Zero(0));
        }
      }
    }
  } else {
    const bool a_had_int = int_total != 0 || (!total_is_double && count > 0);
    const bool b_had_int =
        b.int_total != 0 || (!b.total_is_double && b.count > 0);
    RETURN_IF_FAIL(AddCheckedSum(*this, b.sum_is_uint64, b.int_total));
    total_is_double = total_is_double || b.total_is_double;
    sum_saw_infinite_input_ =
        sum_saw_infinite_input_ || b.sum_saw_infinite_input_;
    if (b.total) Floating().Merge(*b.total);
    if (total_is_double && int_total == 0 && (a_had_int || b_had_int)) {
      Floating().Add(0.0);
    }
  }
  count += b.count;
  return Ok();
}

Acc::AggregateAccumulator(const AggregateExpression* aggregate,
                          const Shape& shape)
    : expression(aggregate),
      core_type_(aggregate != nullptr ? aggregate->GetType() : kCount),
      sum_is_uint64(shape.sum_is_uint64),
      distinct_mode_(shape.distinct_mode) {
  const bool keep_elem = OneOf(core_type_, kArrayAgg, kApproxQuantiles);
  if (shape.needs_buffer ||
      (keep_elem && !shape.resolved_element_type.empty())) {
    ColdState& cold = EnsureCold();
    if (keep_elem) {
      cold.elem_type_ = shape.resolved_element_type;
    }
    if (shape.needs_buffer) {
      cold.buffer_ = std::make_unique<std::vector<AggregateInput>>();
    }
  }
}

Acc::~AggregateAccumulator() = default;
Acc::AggregateAccumulator(Acc&&) noexcept = default;
Acc& Acc::operator=(Acc&&) noexcept = default;

Acc::ColdState& Acc::EnsureCold() { return EnsurePtr(cold_); }

size_t Acc::ApproxDistinctRetainedBytesForTest() const noexcept {
  return (cold_ && cold_->approx_distinct_)
             ? cold_->approx_distinct_->RetainedBytes()
             : 0;
}

size_t Acc::ApproxQuantilesRetainedItemsForTest() const noexcept {
  return (cold_ && cold_->approx_quantiles_)
             ? cold_->approx_quantiles_->RetainedItems()
             : 0;
}

Status Acc::TryApplyCore(const Value& value, const VV& trailing_values,
                         const VV& order_keys) {
  const AT t = expression->GetType();
  if (OneOf(t, kApproxTopCount, kApproxTopSum)) {
    RETURN_IF_FAIL(TryRecordLimitParam(trailing_values));
    if (t == kApproxTopSum) {
      return ApplyApproxTopSum(
          EnsureCold(), value,
          trailing_values.empty() ? nullptr : trailing_values.data());
    }
    ++EnsureCold().FindOrAddTop(value).int_sum;
    return Ok();
  }
  if (t == kArrayAgg && value.IsNull() && !expression->IgnoreNulls()) {
    ColdState& cold = EnsureCold();
    if (!distinct_mode_ || !cold.array_saw_null_) {
      cold.array_saw_null_ = true;
      cold.array_values_.push_back(value);
    }
    return Ok();
  }
  if (value.IsNull() && !OneOf(t, kPercentileCont, kPercentileDisc) &&
      (t != kApproxQuantiles || !expression->RespectNulls())) {
    return Ok();
  }
  if (PartialMode() == PartialAggMode::kFinal ||
      PartialMode() == PartialAggMode::kCombine) {
    if (value.type != kBytes) {
      return InvalidArg("partial aggregate state must be BYTES");
    }
    SV src = value.value.varchar_value;
    RETURN_IF_FAIL(MergeSerializedPartialState(&src));
    if (!src.empty()) {
      return StatusError(StatusCode::kCorrupt,
                         "trailing bytes in partial aggregate state");
    }
    return Ok();
  }
  if (distinct_mode_ &&
      !(OneOf(value.type, kInt64, kDate, kTime)
            ? InsertDistinctInt(value.value.int_value)
            : (value.type == kDouble
                   ? InsertDistinctDouble(value.value.double_value)
                   : InsertDistinctValue(CanonicalDistinctValue(value))))) {
    return Ok();
  }
  switch (t) {
    case kCount:
    case kCountIf:
      count += (t == kCount || Truthy(value)) ? 1 : 0;
      return Ok();
    case kSum:
    case kAvg:
      return ApplySumAvg(t == kAvg, value);
    case kMin:
    case kMax: {
      if (value.IsArray()) {
        return InvalidArg(t == kMin ? "MIN does not support ARRAY arguments"
                                    : "MAX does not support ARRAY arguments");
      }
      const bool nan =
          value.type == kDouble && std::isnan(value.value.double_value);
      return MergeExtreme(*this, t == kMin, 1, nan, nan ? Value() : value);
    }
    case kLogicalAnd:
    case kLogicalOr: {
      const bool r = value.Truthy();
      extreme = Value(int64_t{(extreme.IsNull()   ? r
                               : t == kLogicalAnd ? (extreme.Truthy() && r)
                                                  : (extreme.Truthy() || r))
                                  ? 1
                                  : 0});
      return Ok();
    }
    case kArrayAgg:
    case kStringAgg:
      EnsureCold().array_values_.push_back(value);
      return Ok();
    case kAnyValue:
      if (!cold_ || !cold_->saw_any_) {
        extreme = value;
        EnsureCold().saw_any_ = true;
      }
      return Ok();
    case kMode: {
      ColdState& c = EnsureCold();
      const auto [it, ins] =
          EnsurePtr(c.mode_index_).try_emplace(value, c.mode_entries_.size());
      if (ins) {
        c.mode_entries_.emplace_back(value, 1);
      } else {
        ++c.mode_entries_[it->second].second;
      }
      return Ok();
    }
    case kApproxQuantiles:
      RETURN_IF_FAIL(TryRecordQuantileParam(trailing_values));
      EnsurePtr(EnsureCold().approx_quantiles_).Add(value);
      return Ok();
    case kApproxCountDistinct:
      EnsurePtr(EnsureCold().approx_distinct_).Add(value);
      return Ok();
    default:
      return OneOf(t, kBitAnd, kBitOr, kBitXor)
                 ? ApplyBit(EnsureCold(), t, value)
             : t == kArrayConcatAgg ? ApplyArrayConcat(EnsureCold(), value)
             : OneOf(t, kElementwiseSum, kElementwiseAvg)
                 ? TryElementwiseApply(value)
             : OneOf(t, kPercentileCont, kPercentileDisc)
                 ? ApplyPercentile(EnsureCold(), t == kPercentileDisc,
                                   expression->RespectNulls(), value,
                                   trailing_values, order_keys)
             : OneOf(t, kHllInit, kKllInitInt64, kKllInitUint64, kKllInitDouble)
                 ? SketchAdd(value, trailing_values)
             : OneOf(t, kHllMerge, kHllMergePartial, kKllMergePartial)
                 ? TrySketchMerge(value)
                 : ApplyStat(EnsureCold(), count, t, value, trailing_values);
  }
}

Status Acc::TryElementwiseApply(const Value& arr) {
  const bool is_sum = expression->GetType() == kElementwiseSum;
  if (!arr.IsArray()) {
    return InvalidArg(is_sum ? "ELEMENTWISE_SUM requires an ARRAY argument"
                             : "ELEMENTWISE_AVG requires an ARRAY argument");
  }
  ColdState& cold = EnsureCold();
  cold.ew_any_input_ = true;
  if (cold.elem_type_.empty()) {
    cold.elem_type_ = arr.ArrayElementSqlType();
  }
  const auto& elems = arr.ArrayElements();
  if (elems.size() > cold.ew_.size()) {
    if (!cold.lane_charge.TryAdd((elems.size() - cold.ew_.size()) *
                                 sizeof(ColdState::EwLane)))
      return Status::kMemoryLimitExceeded;
    cold.ew_.resize(elems.size());
  }
  for (size_t i = 0; i < elems.size(); ++i) {
    const Value& elem = elems[i];
    if (elem.IsNull()) {
      continue;
    }
    ColdState::EwLane& lane = cold.ew_[i];
    if (elem.type == kDouble) {
      lane.saw_double = true;
      lane.double_sum.Add(elem.value.double_value);
    } else if (OneOf(elem.type, kInt64, kDate)) {
      lane.saw_int = true;
      int64_t next = 0;
      if (__builtin_add_overflow(lane.int_sum, elem.value.int_value, &next)) {
        if (is_sum && !lane.saw_double) {
          return OverflowErr("integer overflow in ELEMENTWISE_SUM");
        }
        lane.double_sum.Add(static_cast<double>(elem.value.int_value));
      } else {
        lane.int_sum = next;
      }
    } else {
      return InvalidArg("numeric value required");
    }
    ++lane.count;
  }
  return Ok();
}

Status Acc::TryRecordQuantileParam(const VV& trailing_values) {
  if (trailing_values.empty()) {
    return InvalidArg("APPROX_QUANTILES requires two arguments");
  }
  int64_t n = 0;
  RETURN_IF_FAIL(
      ParseApproxBound(trailing_values[0], "APPROX_QUANTILES", true, &n));
  EnsureCold().limit_arg_ = n;
  return Ok();
}

Status Acc::TryRecordLimitParam(const VV& trailing_values) {
  if (trailing_values.empty()) {
    return Ok();
  }
  int64_t n = 0;
  const char* fn = expression->GetType() == kApproxTopSum ? "APPROX_TOP_SUM"
                                                          : "APPROX_TOP_COUNT";
  RETURN_IF_FAIL(ParseApproxBound(trailing_values.back(), fn, false, &n));
  EnsureCold().limit_arg_ = n;
  return Ok();
}

bool DecodeSketch(SV bytes, int* typecode, int64_t* precision,
                  std::vector<std::string>* entries) {
  if (bytes.size() % 2 != 0 || bytes.size() < 44) {
    return false;
  }
  std::string raw(bytes.size() / 2, '\0');
  for (size_t i = 0; i < bytes.size(); i += 2) {
    uint8_t byte = 0;
    const char* p = bytes.data() + i;
    if (auto [end, ec] = std::from_chars(p, p + 2, byte, 16);
        ec != std::errc{} || end != p + 2) {
      return false;
    }
    raw[i / 2] = static_cast<char>(byte);
  }
  SV sv(raw);
  if (!sv.starts_with(kSketchMagic)) {
    return false;
  }
  sv.remove_prefix(kSketchMagic.size());
  uint8_t tc = 0;
  uint64_t p_le = 0, cnt_le = 0;
  if (ReadPods(&sv, &tc, &p_le, &cnt_le) != Ok()) {
    return false;
  }
  *typecode = tc;
  *precision = static_cast<int64_t>(le64toh(p_le));
  const uint64_t cnt = le64toh(cnt_le);
  entries->clear();
  entries->reserve(static_cast<size_t>(std::min<uint64_t>(cnt, 1U << 20)));
  for (uint64_t i = 0; i < cnt; ++i) {
    uint32_t len_le = 0;
    if (ReadPods(&sv, &len_le) != Ok() || le32toh(len_le) > sv.size()) {
      return false;
    }
    const uint32_t len = le32toh(len_le);
    entries->emplace_back(sv.substr(0, len));
    sv.remove_prefix(len);
  }
  return true;
}

std::string SketchBytesOf(const Value& sketch) {
  return sketch.type == kVarChar ? std::string(sketch.value.varchar_value)
                                 : sketch.AsString();
}

StatusOr<Value> TryExtractSketchQuantilesStatic(const Value& sketch,
                                                int64_t number) {
  return TryExtractSketchQuantiles(sketch, number);
}

void ApproxDistinctHll::Add(const Value& value) {
  Value canonical = CanonicalDistinctValue(value);
  if (!dense) {
    if (sparse.size() < kSparseCap) {
      sparse.insert(std::move(canonical));
      return;
    }
    if (sparse.contains(canonical)) {
      return;
    }
    PromoteHllToDense(*this);
  }
  UpdateHll(registers, canonical);
}

void ApproxDistinctHll::Merge(const ApproxDistinctHll& other) {
  if (!other.dense) {
    for (const Value& v : other.sparse) {
      Add(v);
    }
    return;
  }
  if (!dense) {
    PromoteHllToDense(*this);
  }
  for (size_t i = 0; i < kNumRegisters; ++i) {
    registers[i] = std::max(registers[i], other.registers[i]);
  }
}

int64_t ApproxDistinctHll::Estimate() const noexcept {
  if (!dense) {
    return static_cast<int64_t>(sparse.size());
  }
  constexpr auto kM = static_cast<double>(kNumRegisters);
  constexpr double kAlpha = 0.7213 / (1.0 + 1.079 / kM);
  double denom = 0.0;
  size_t zeros = 0;
  for (const uint8_t reg : registers) {
    zeros += reg == 0 ? 1 : 0;
    denom += reg == 0 ? 1.0 : std::ldexp(1.0, -static_cast<int>(reg));
  }
  const double raw = (kAlpha * kM * kM) / denom;
  const double est = (raw <= 2.5 * kM && zeros > 0)
                         ? kM * std::log(kM / static_cast<double>(zeros))
                         : raw;
  return static_cast<int64_t>(std::llround(est));
}

size_t ApproxDistinctHll::RetainedBytes() const noexcept {
  return dense ? registers.capacity() : sparse.size() * (sizeof(Value) + 32);
}

void ApproxQuantilesKll::Add(const Value& value) {
  ++total_count;
  UpdateKllEndpoints(*this, value, value);
  if (!value.IsNull()) {
    first_non_null_type = saw_non_null ? first_non_null_type : value.type;
    saw_non_null = true;
    const SV s = value.type == kVarChar ? value.value.varchar_value : SV{};
    all_bool_text =
        all_bool_text && value.type == kVarChar && OneOf(s, "true", "false");
  }
  EnsureKllLevels(*this, 1);
  levels[0].push_back(value);
  CompactKllOverflow(*this);
}

void ApproxQuantilesKll::Merge(const ApproxQuantilesKll& other) {
  if (other.total_count == 0) {
    return;
  }
  total_count += other.total_count;
  if (other.has_endpoints) {
    UpdateKllEndpoints(*this, other.min_val, other.max_val);
  }
  if (other.saw_non_null) {
    first_non_null_type =
        saw_non_null ? first_non_null_type : other.first_non_null_type;
    saw_non_null = true;
    all_bool_text = all_bool_text && other.all_bool_text;
  }
  EnsureKllLevels(*this, other.levels.size());
  for (size_t h = 0; h < other.levels.size(); ++h) {
    levels[h].insert(levels[h].end(), other.levels[h].begin(),
                     other.levels[h].end());
  }
  CompactKllOverflow(*this);
}

void ApproxQuantilesKll::CompactLevel(size_t level) {
  // Grow before taking `cur` so reallocating `levels` cannot dangle it.
  EnsureKllLevels(*this, level + 2);
  VV& cur = levels[level];
  std::sort(cur.begin(), cur.end(), OrderByLess);
  const size_t compact_n = cur.size() & ~size_t{1};
  const size_t off = level_parity[level] & 1U;
  level_parity[level] ^= 1U;
  for (size_t i = off; i < compact_n; i += 2) {
    levels[level + 1].push_back(std::move(cur[i]));
  }
  if (compact_n > 0 && compact_n < cur.size()) {
    cur[0] = std::move(cur.back());
  }
  cur.resize(cur.size() - compact_n);
}

size_t ApproxQuantilesKll::RetainedItems() const noexcept {
  size_t n = 0;
  for (const auto& lvl : levels) {
    n += lvl.size();
  }
  return n;
}

std::vector<Value> ApproxQuantilesKll::ExtractQuantiles(
    int64_t num_quantiles) const {
  if (total_count == 0 || num_quantiles <= 0) {
    return {};
  }
  std::vector<std::pair<const Value*, uint64_t>> items;
  items.reserve(RetainedItems());
  for (size_t h = 0; h < levels.size(); ++h) {
    const uint64_t w = uint64_t{1} << std::min<size_t>(h, 62);
    for (const Value& v : levels[h]) {
      items.emplace_back(&v, w);
    }
  }
  std::sort(items.begin(), items.end(), [](const auto& a, const auto& b) {
    return OrderByLess(*a.first, *b.first);
  });
  uint64_t acc = 0;
  for (auto& [val, w] : items) {
    w = (acc += w);
  }
  VV picked;
  picked.reserve(static_cast<size_t>(num_quantiles) + 1);
  picked.push_back(min_val);
  for (int64_t i = 1; i < num_quantiles; ++i) {
    const auto target = static_cast<uint64_t>(
        (static_cast<UInt128>(i) * acc) / static_cast<UInt128>(num_quantiles));
    const auto it = std::upper_bound(
        items.begin(), items.end(), target,
        [](uint64_t t, const auto& wv) { return t < wv.second; });
    picked.push_back(*(it == items.end() ? items.back().first : it->first));
  }
  picked.push_back(max_val);
  return picked;
}

std::string ApproxQuantilesKll::InferElementTypeName() const {
  return (saw_non_null && all_bool_text)  ? "BOOL"
         : first_non_null_type == kDouble ? "DOUBLE"
         : OneOf(first_non_null_type, kNumeric, kVarChar, kDate, kBytes,
                 kTimestamp, kDatetime, kTime, kInterval)
             ? std::string(ElementSqlTypeName(first_non_null_type))
             : "INT64";
}

Status Acc::SketchAdd(const Value& value, const VV& trailing_values) {
  const AT t = expression->GetType();
  ColdState& cold = EnsureCold();
  if (!trailing_values.empty()) {
    const Value& prec = trailing_values[0];
    if (prec.IsNull()) {
      cold.saw_null_param_ = true;
      return Ok();
    }
    if (prec.type != kInt64) {
      return InvalidArg("KLL/HLL precision must be an INT64");
    }
    const int64_t p = prec.value.int_value;
    if (p < 1 || p > 200000000) {
      return InvalidArg("KLL failed: Provided inv_eps:" + std::to_string(p) +
                        " but inv_eps needs to be >= 1 and <= 200000000.");
    }
    cold.sketch_precision_ = std::max(cold.sketch_precision_, p);
  }
  if (cold.sketch_type_ == 0) {
    cold.sketch_type_ = t == kKllInitInt64         ? 1
                        : t == kKllInitUint64      ? 2
                        : t == kKllInitDouble      ? 3
                        : value.type == kInt64     ? 1
                        : value.type == kDouble    ? 3
                        : value.type == kDate      ? 6
                        : value.type == kTimestamp ? 7
                        : value.type == kDatetime  ? 8
                        : value.type == kTime      ? 9
                        : value.type == kInterval  ? 10
                                                   : 4;
  }
  const int tc = cold.sketch_type_;
  const Value v = CanonicalDistinctValue(value);
  if (tc == 7 || tc == 8) {
    if (v.type != (tc == 7 ? kTimestamp : kDatetime)) {
      return InvalidArg("Invalid or incompatible sketch");
    }
    std::string packed;
    packed.reserve(sizeof(int64_t) + sizeof(int32_t));
    AppendPods(&packed, v.value.timestamp_value.seconds,
               v.value.timestamp_value.nanos);
    cold.sketch_values_.push_back(std::move(packed));
    return Ok();
  }
  if (tc == 9) {
    if (v.type != kTime) {
      return InvalidArg("Invalid or incompatible sketch");
    }
    cold.sketch_values_.push_back(PackPod(v.value.int_value));
    return Ok();
  }
  if (tc == 10) {
    if (v.type != kInterval) {
      return InvalidArg("Invalid or incompatible sketch");
    }
    const IntervalValue& iv = v.AsInterval();
    std::string packed;
    packed.reserve(3 * sizeof(int64_t));
    AppendPods(&packed, iv.months, iv.days, iv.nanos);
    cold.sketch_values_.push_back(std::move(packed));
    return Ok();
  }
  const bool is_d = v.type == kDouble;
  cold.sketch_values_.push_back(
      tc == 3 ? PackPod(is_d ? v.value.double_value
                             : static_cast<double>(v.value.int_value))
      : OneOf(tc, 1, 2)
          ? PackPod(is_d ? static_cast<int64_t>(v.value.double_value)
                         : v.value.int_value)
      : tc == 6 ? PackPod(v.type == kDate ? v.DateDays() : v.value.int_value)
                : SketchBytesOf(v));
  return Ok();
}

Status Acc::TrySketchMerge(const Value& sketch_bytes) {
  int tc = 0;
  int64_t prec = 0;
  std::vector<std::string> entries;
  if (!DecodeSketch(SketchBytesOf(sketch_bytes), &tc, &prec, &entries)) {
    return InvalidArg("Invalid or incompatible sketch");
  }
  ColdState& cold = EnsureCold();
  if (cold.sketch_type_ != 0 && cold.sketch_type_ != tc) {
    return InvalidArg("Invalid or incompatible sketch");
  }
  cold.sketch_type_ = tc;
  cold.sketch_precision_ = std::max(cold.sketch_precision_, prec);
  cold.sketch_values_.insert(cold.sketch_values_.end(),
                             std::make_move_iterator(entries.begin()),
                             std::make_move_iterator(entries.end()));
  return Ok();
}

Value Acc::FinishSketch(bool extract_count) const {
  if (!cold_ || cold_->sketch_type_ == 0 || cold_->saw_null_param_) {
    return {};
  }
  std::vector<std::string> entries = cold_->sketch_values_;
  std::sort(entries.begin(), entries.end());
  if (OneOf(expression->GetType(), kHllInit, kHllMerge, kHllMergePartial)) {
    entries.erase(std::unique(entries.begin(), entries.end()), entries.end());
  }
  if (extract_count) {
    return Value(static_cast<int64_t>(entries.size()));
  }
  std::string raw(kSketchMagic);
  AppendPods(&raw, static_cast<uint8_t>(cold_->sketch_type_),
             htole64(static_cast<uint64_t>(cold_->sketch_precision_)),
             htole64(static_cast<uint64_t>(entries.size())));
  for (const std::string& e : entries) {
    AppendPods(&raw, htole32(static_cast<uint32_t>(e.size())));
    raw += e;
  }
  return Value(digest::ToHex(raw));
}

bool Acc::IsDone() const {
  return expression != nullptr && core_type_ == kAnyValue && cold_ != nullptr &&
         cold_->saw_any_ && !extreme.IsNull();
}

Status Acc::Add(AggregateInput input) {
  if (IsDone()) {
    return Ok();
  }
  if (!cold_ || !cold_->buffer_) {
    return TryApplyCore(input.value, input.trailing_values, input.order_keys);
  }
  cold_->buffer_->push_back(std::move(input));
  return Ok();
}

size_t Acc::DistinctIntCount() const {
  if (cold_ && cold_->distinct_bitset_) {
    return cold_->distinct_bitset_->count;
  }
  return distinct_ints ? distinct_ints->size() : inline_distinct_int_count;
}

bool Acc::InsertDistinctInt(int64_t raw) {
  // K10: In-memory narrow-range INT64 COUNT(DISTINCT) bitset (8 KiB for 65,536
  // values, promoted only once the hash set hits 256 entries so small groups
  // stay inline/tiny and promoted groups shrink immediately below ~10 KiB).
  if (cold_ && cold_->distinct_bitset_) {
    auto& bs = *cold_->distinct_bitset_;
    if (raw >= bs.base) {
      const uint64_t off =
          static_cast<uint64_t>(raw) - static_cast<uint64_t>(bs.base);
      if (off < ColdState::NarrowDistinctBitset::kBits) {
        const auto wi = static_cast<size_t>(off >> 6U);
        const uint64_t mask = uint64_t{1} << (off & 63U);
        if ((bs.words[wi] & mask) != 0) {
          return false;
        }
        bs.words[wi] |= mask;
        ++bs.count;
        return true;
      }
    }
    // Range miss: drain set bits back into distinct_ints before releasing bs.
    auto drained = std::make_unique<std::unordered_set<int64_t>>();
    drained->reserve(bs.count + 1);
    ForEachBitsetInt(bs.words, bs.base, [&](int64_t v) { drained->insert(v); });
    distinct_ints = std::move(drained);
    cold_->distinct_bitset_.reset();
    cold_->distinct_bitset_spilled_ = true;
    return distinct_ints->insert(raw).second;
  }
  const bool inserted = InsertInlineOrSet(
      distinct_ints, inline_distinct_ints, inline_distinct_int_count, raw,
      [](int64_t a, int64_t b) { return a == b; });
  if (inserted && distinct_mode_ && core_type_ == kCount && distinct_ints &&
      distinct_ints->size() ==
          ColdState::NarrowDistinctBitset::kPromoteThreshold &&
      (!cold_ || !cold_->distinct_bitset_spilled_)) {
    int64_t min_v = std::numeric_limits<int64_t>::max();
    int64_t max_v = std::numeric_limits<int64_t>::min();
    for (const int64_t v : *distinct_ints) {
      min_v = std::min(min_v, v);
      max_v = std::max(max_v, v);
    }
    const uint64_t span =
        static_cast<uint64_t>(max_v) - static_cast<uint64_t>(min_v);
    if (span < ColdState::NarrowDistinctBitset::kBits) {
      constexpr uint64_t kMaxSpan = ColdState::NarrowDistinctBitset::kBits - 1;
      constexpr int64_t kInt64Min = std::numeric_limits<int64_t>::min();
      constexpr int64_t kInt64Max = std::numeric_limits<int64_t>::max();
      constexpr int64_t kMaxBase = kInt64Max - static_cast<int64_t>(kMaxSpan);
      const uint64_t slack = (kMaxSpan - span) / 2;
      int64_t base = min_v;
      if (min_v >= 0 &&
          std::cmp_less(max_v, ColdState::NarrowDistinctBitset::kBits)) {
        base = 0;
      } else {
        const uint64_t left_room =
            static_cast<uint64_t>(min_v) - static_cast<uint64_t>(kInt64Min);
        const uint64_t shift_left = std::min(slack, left_room);
        base = static_cast<int64_t>(static_cast<uint64_t>(min_v) - shift_left);
        if (base > kMaxBase) {
          base = kMaxBase;
        }
      }
      try {
        auto bs = std::make_unique<ColdState::NarrowDistinctBitset>();
        bs->base = base;
        bs->words.assign(ColdState::NarrowDistinctBitset::kWords, 0);
        bool ok = true;
        for (const int64_t v : *distinct_ints) {
          if (v < base) {
            ok = false;
            break;
          }
          const uint64_t off =
              static_cast<uint64_t>(v) - static_cast<uint64_t>(base);
          if (off >= ColdState::NarrowDistinctBitset::kBits) {
            ok = false;
            break;
          }
          bs->words[static_cast<size_t>(off >> 6U)] |=
              (uint64_t{1} << (off & 63U));
        }
        if (ok) {
          bs->count = distinct_ints->size();
          EnsureCold().distinct_bitset_ = std::move(bs);
          distinct_ints.reset();
        } else {
          EnsureCold().distinct_bitset_spilled_ = true;
        }
      } catch (const std::bad_alloc&) {
        if (cold_) {
          cold_->distinct_bitset_spilled_ = true;
        }
      }
    } else {
      EnsureCold().distinct_bitset_spilled_ = true;
    }
  }
  return inserted;
}

void Acc::AddDistinctIntBatch(const int64_t* values, size_t n,
                              std::span<const uint64_t> nulls, bool has_nulls,
                              std::span<const uint32_t> selected) {
  const size_t active_n = selected.empty() ? n : selected.size();
  int64_t added = 0;
  for (size_t i = 0; i < active_n; ++i) {
    const size_t r = selected.empty() ? i : selected[i];
    if (has_nulls && (r >> 6U) < nulls.size() &&
        ((nulls[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) {
      continue;
    }
    if (InsertDistinctInt(values[r])) {
      ++added;
    }
  }
  count += added;
}

size_t Acc::DistinctDoubleCount() const {
  return !distinct_values_              ? 0
         : distinct_values_->double_set ? distinct_values_->double_set->size()
                                        : distinct_values_->inline_double_count;
}

bool Acc::InsertDistinctDouble(double raw) {
  return EnsurePtr(distinct_values_)
      .InsertDoubleBits(CanonicalDistinctDoubleBits(raw));
}

void Acc::AddDistinctDoubleBatch(const void* values, size_t n,
                                 std::span<const uint64_t> nulls,
                                 bool has_nulls,
                                 std::span<const uint32_t> selected) {
  const size_t active_n = selected.empty() ? n : selected.size();
  if (active_n == 0) {
    return;
  }
  const auto* bytes = static_cast<const std::byte*>(values);
  auto read_bits = [bytes](size_t r) noexcept -> uint64_t {
    double d = 0.0;
    std::memcpy(&d, bytes + r * sizeof(double), sizeof(double));
    return CanonicalDistinctDoubleBits(d);
  };
  DistinctValueState& dv = EnsurePtr(distinct_values_);
  int64_t added = 0;
  size_t i = 0;
  while (i < active_n && !dv.double_set) {
    const size_t r = selected.empty() ? i : selected[i];
    ++i;
    if (has_nulls && (r >> 6U) < nulls.size() &&
        ((nulls[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) {
      continue;
    }
    if (dv.InsertDoubleBits(read_bits(r))) {
      ++added;
    }
  }
  if (i < active_n) {
    auto& set = *dv.double_set;
    if (selected.empty()) {
      if (!has_nulls) {
        for (; i < active_n; ++i) {
          added += static_cast<int64_t>(
              set.try_emplace(read_bits(i), uint8_t{0}).second);
        }
      } else {
        for (; i < active_n; ++i) {
          if ((i >> 6U) < nulls.size() &&
              ((nulls[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL) {
            continue;
          }
          added += static_cast<int64_t>(
              set.try_emplace(read_bits(i), uint8_t{0}).second);
        }
      }
    } else if (!has_nulls) {
      for (; i < active_n; ++i) {
        added += static_cast<int64_t>(
            set.try_emplace(read_bits(selected[i]), uint8_t{0}).second);
      }
    } else {
      for (; i < active_n; ++i) {
        const size_t r = selected[i];
        if ((r >> 6U) < nulls.size() &&
            ((nulls[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) {
          continue;
        }
        added += static_cast<int64_t>(
            set.try_emplace(read_bits(r), uint8_t{0}).second);
      }
    }
  }
  count += added;
}

size_t Acc::DistinctValueCount() const {
  return !distinct_values_       ? 0
         : distinct_values_->set ? distinct_values_->set->size()
                                 : distinct_values_->inline_value_count;
}

size_t Acc::DistinctRetainedBytes() const {
  constexpr size_t kNode = 32, kIntEntry = sizeof(int64_t) + kNode;
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t bytes = 0;
  if (cold_ && cold_->distinct_bitset_) {
    bytes = ColdState::NarrowDistinctBitset::kBytes;
  } else {
    const size_t n_int = DistinctIntCount();
    if (n_int > kMax / kIntEntry) {
      return kMax;
    }
    bytes = n_int * kIntEntry;
  }
  if (distinct_values_) {
    const DistinctValueState& dv = *distinct_values_;
    bytes = dv.retained_value_bytes > kMax - bytes
                ? kMax
                : bytes + dv.retained_value_bytes;
    if (dv.double_set) {
      const size_t dbl_bytes = dv.double_set->MemoryBytes();
      bytes = dbl_bytes > kMax - bytes ? kMax : bytes + dbl_bytes;
    }
    if (dv.set) {
      const size_t n_val = dv.set->size();
      const size_t ovh = n_val > kMax / kNode ? kMax : n_val * kNode;
      bytes = ovh > kMax - bytes ? kMax : bytes + ovh;
    }
  }
  return bytes;
}

bool Acc::InsertDistinctValue(Value canonical) {
  if (canonical.type == kDouble) {
    return InsertDistinctDouble(canonical.value.double_value);
  }
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  DistinctValueState& dv = EnsurePtr(distinct_values_);
  const size_t val_bytes = EstimateValueMemoryBytes(canonical);
  const bool inserted =
      InsertInlineOrSet(dv.set, dv.inline_values, dv.inline_value_count,
                        std::move(canonical), DistinctValueEqual{});
  if (inserted) {
    dv.retained_value_bytes = val_bytes > kMax - dv.retained_value_bytes
                                  ? kMax
                                  : dv.retained_value_bytes + val_bytes;
  }
  return inserted;
}

bool Acc::CanMerge() const {
  const AT t = expression->GetType();
  return (!cold_ || !cold_->buffer_) && !expression->NeedsGroupContext() &&
         OneOf(t, kCount, kSum, kAvg, kMin, kMax, kAnyValue,
               kApproxCountDistinct, kApproxQuantiles, kVarPop, kVarSamp,
               kStddevPop, kStddevSamp) &&
         (!expression->Distinct() || t == kCount || IsIdempotentDistinct(t));
}

Status Acc::Merge(const Acc& other) {
  const AT t = expression->GetType();
  if (t == kApproxCountDistinct) {
    if (other.cold_ && other.cold_->approx_distinct_) {
      EnsurePtr(EnsureCold().approx_distinct_)
          .Merge(*other.cold_->approx_distinct_);
    }
    return Ok();
  }
  if (t == kApproxQuantiles) {
    if (other.cold_ && other.cold_->limit_arg_) {
      ColdState& cold = EnsureCold();
      if (cold.limit_arg_ && cold.limit_arg_ != other.cold_->limit_arg_) {
        return InvalidArg(
            "APPROX_QUANTILES requires a constant number of quantiles");
      }
      cold.limit_arg_ = other.cold_->limit_arg_;
    }
    if (other.cold_ && other.cold_->approx_quantiles_) {
      EnsurePtr(EnsureCold().approx_quantiles_)
          .Merge(*other.cold_->approx_quantiles_);
    }
    return Ok();
  }
  if (t == kCount) {
    if (!expression->Distinct()) {
      count += other.count;
      return Ok();
    }
    if (other.distinct_values_) {
      const auto& dv = *other.distinct_values_;
      const size_t other_dbl = other.DistinctDoubleCount();
      if (other_dbl > 0) {
        DistinctValueState& dst_dv = EnsurePtr(distinct_values_);
        const size_t cur_dbl = DistinctDoubleCount();
        const size_t target =
            other_dbl > std::numeric_limits<size_t>::max() - cur_dbl
                ? std::numeric_limits<size_t>::max()
                : cur_dbl + other_dbl;
        if (target > DistinctValueState::kInlineDoubleCapacity ||
            dst_dv.double_set) {
          if (!dst_dv.double_set) {
            dst_dv.double_set =
                std::make_unique<DistinctValueState::DoubleSet>();
          }
          dst_dv.double_set->reserve(target);
          auto& dst_set = *dst_dv.double_set;
          for (size_t i = 0; i < dst_dv.inline_double_count; ++i) {
            dst_set.try_emplace(dst_dv.inline_doubles[i], uint8_t{0});
          }
          dst_dv.inline_double_count = 0;
          if (dv.double_set) {
            for (const auto& [bits, unused] : *dv.double_set) {
              (void)unused;
              dst_set.try_emplace(bits, uint8_t{0});
            }
          } else {
            for (size_t i = 0; i < dv.inline_double_count; ++i) {
              dst_set.try_emplace(dv.inline_doubles[i], uint8_t{0});
            }
          }
        } else {
          for (size_t i = 0; i < dv.inline_double_count; ++i) {
            dst_dv.InsertDoubleBits(dv.inline_doubles[i]);
          }
        }
      }
      const size_t other_val = other.DistinctValueCount();
      if (other_val > 16 && distinct_values_ && distinct_values_->set) {
        const size_t cur_val = distinct_values_->set->size();
        const size_t needed =
            other_val > std::numeric_limits<size_t>::max() - cur_val
                ? std::numeric_limits<size_t>::max()
                : cur_val + other_val;
        const size_t grown = cur_val > std::numeric_limits<size_t>::max() / 2
                                 ? needed
                                 : std::max(cur_val * 2, needed);
        distinct_values_->set->reserve(grown);
      }
      ForEachDistinct(dv.set, dv.inline_values, dv.inline_value_count,
                      [&](const Value& v) { InsertDistinctValue(v); });
    }
    const auto visit_int = [&](int64_t raw) { InsertDistinctInt(raw); };
    if (other.cold_ && other.cold_->distinct_bitset_) {
      const auto& bs = *other.cold_->distinct_bitset_;
      ForEachBitsetInt(bs.words, bs.base, visit_int);
    } else {
      ForEachDistinct(other.distinct_ints, other.inline_distinct_ints,
                      other.inline_distinct_int_count, visit_int);
    }
    count = static_cast<int64_t>(DistinctIntCount() + DistinctDoubleCount() +
                                 DistinctValueCount());
    return Ok();
  }
  if (t == kAnyValue) {
    if (other.cold_ && other.cold_->saw_any_ && (!cold_ || !cold_->saw_any_)) {
      extreme = other.extreme;
      EnsureCold().saw_any_ = true;
    }
    return Ok();
  }
  if (IsVarianceAggregate(t)) {
    if (other.count == 0) {
      return Ok();
    }
    if (other.count < 0 || !other.cold_) {
      return Status::kCorrupt;
    }
    if (count > INT64_MAX - other.count) {
      return OverflowErr("aggregate count overflow");
    }
    try {
      ColdState& dst = EnsureCold();
      WelfordState ws = count > 0 ? LoadColdWelford(dst) : WelfordState{};
      ws.Merge(&count, other.count, LoadColdWelford(*other.cold_));
      StoreColdWelford(&dst, ws);
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    return Ok();
  }
  return OneOf(t, kSum, kAvg) ? MergeSumAvg(other, t == kAvg)
                              : MergeExtreme(*this, t == kMin, other.count,
                                             other.saw_nan_, other.extreme);
}

bool Acc::CanSerializePartial() const noexcept {
  if ((cold_ && cold_->buffer_) || expression == nullptr ||
      expression->NeedsGroupContext()) {
    return false;
  }
  if (distinct_mode_) {
    return core_type_ == kCount && expression->WhereFilter() == nullptr;
  }
  return (!expression->Distinct() || IsIdempotentDistinct(core_type_)) &&
         OneOf(core_type_, kCount, kCountIf, kSum, kAvg, kMin, kMax,
               kLogicalAnd, kLogicalOr, kBitAnd, kBitOr, kBitXor, kAnyValue,
               kVarPop, kVarSamp, kStddevPop, kStddevSamp);
}

Status Acc::SerializePartialState(std::string* dst) const {
  if (dst == nullptr || !CanSerializePartial()) {
    return InvalidArg("aggregate cannot serialize partial state");
  }
  if (distinct_mode_ && core_type_ == kCount) {
    const uint64_t n_ints = DistinctIntCount();
    AppendPods(dst, n_ints);
    const auto append_int = [&](int64_t raw) { AppendPods(dst, raw); };
    if (cold_ && cold_->distinct_bitset_) {
      const auto& bs = *cold_->distinct_bitset_;
      ForEachBitsetInt(bs.words, bs.base, append_int);
    } else {
      ForEachDistinct(distinct_ints, inline_distinct_ints,
                      inline_distinct_int_count, append_int);
    }
    const uint64_t n_vals = DistinctValueCount() + DistinctDoubleCount();
    AppendPods(dst, n_vals);
    if (distinct_values_) {
      Status enc_st = Ok();
      const auto& dv = *distinct_values_;
      ForEachDistinct(dv.set, dv.inline_values, dv.inline_value_count,
                      [&](const Value& v) {
                        if (enc_st.ok()) {
                          enc_st = EncodeSpillValue(v, dst);
                        }
                      });
      if (enc_st.ok()) {
        if (dv.double_set) {
          for (const auto& [bits, unused] : *dv.double_set) {
            (void)unused;
            enc_st = EncodeSpillValue(Value(std::bit_cast<double>(bits)), dst);
            if (!enc_st.ok()) break;
          }
        } else {
          for (size_t i = 0; i < dv.inline_double_count; ++i) {
            enc_st = EncodeSpillValue(
                Value(std::bit_cast<double>(dv.inline_doubles[i])), dst);
            if (!enc_st.ok()) break;
          }
        }
      }
      RETURN_IF_FAIL(enc_st);
    }
    return Ok();
  }
  if (OneOf(core_type_, kCount, kCountIf)) {
    AppendPods(dst, count);
    return Ok();
  }
  if (IsVarianceAggregate(core_type_)) {
    if (count > 0 && !cold_) {
      return Status::kCorrupt;
    }
    const WelfordState ws =
        (count > 0 && cold_) ? LoadColdWelford(*cold_) : WelfordState{};
    return SerializeWelfordPartial(count, ws, dst);
  }
  if (OneOf(core_type_, kSum, kAvg)) {
    const bool is_wide =
        total_is_numeric && cold_ && cold_->wide_numeric_.has_value();
    const auto flags = static_cast<uint8_t>(
        (sum_is_uint64 ? 1U : 0U) | (total_is_double ? 2U : 0U) |
        (sum_saw_infinite_input_ ? 4U : 0U) | (total_is_numeric ? 8U : 0U) |
        (total ? 16U : 0U) | (is_wide ? 32U : 0U));
    AppendPods(dst, count, int_total, flags);
    if (total) total->Append(dst);
    if (is_wide) {
      const WideNumericSum& w = *cold_->wide_numeric_;
      AppendPods(dst, w.limbs[0], w.limbs[1], w.limbs[2], w.limbs[3],
                 w.limbs[4], w.limbs[5], w.scale,
                 static_cast<uint8_t>(w.neg ? 1U : 0U));
    } else if (total_is_numeric) {
      AppendPods(dst, numeric_total.RawHi(), numeric_total.RawLo(),
                 numeric_total.Scale());
    }
    return Ok();
  }
  if (OneOf(core_type_, kBitAnd, kBitOr, kBitXor)) {
    const bool saw = cold_ && cold_->bit_acc_.has_value();
    const bool uns = cold_ && cold_->bit_is_uint64_;
    AppendPods(dst, cold_ ? cold_->bit_acc_.value_or(0) : int64_t{0},
               static_cast<uint8_t>((saw ? 1U : 0U) | (uns ? 2U : 0U)));
    return Ok();
  }
  if (OneOf(core_type_, kMin, kMax)) {
    AppendPods(dst, count, static_cast<uint8_t>(saw_nan_ ? 1U : 0U));
  } else if (core_type_ == kAnyValue) {
    AppendPods(dst, static_cast<uint8_t>((cold_ && cold_->saw_any_) ? 1U : 0U));
  }
  return EncodeSpillValue(extreme, dst);
}

Status Acc::MergeSerializedPartialState(SV* src) {
  return MergeSerializedPartialState(src, AnalyzeShape(expression, nullptr));
}

Status Acc::MergeSerializedPartialState(SV* src, const Shape& shape) {
  if (src == nullptr || !CanSerializePartial()) {
    return InvalidArg("aggregate cannot merge serialized partial state");
  }
  if (distinct_mode_ && core_type_ == kCount) {
    uint64_t n_ints = 0;
    RETURN_IF_FAIL(ReadPods(src, &n_ints));
    for (uint64_t i = 0; i < n_ints; ++i) {
      int64_t raw = 0;
      RETURN_IF_FAIL(ReadPods(src, &raw));
      InsertDistinctInt(raw);
    }
    uint64_t n_vals = 0;
    RETURN_IF_FAIL(ReadPods(src, &n_vals));
    for (uint64_t i = 0; i < n_vals; ++i) {
      ASSIGN_OR_RETURN(Value, v, DecodeSpillValue(src));
      InsertDistinctValue(std::move(v));
    }
    count = static_cast<int64_t>(DistinctIntCount() + DistinctDoubleCount() +
                                 DistinctValueCount());
    return Ok();
  }
  if (OneOf(core_type_, kCount, kCountIf)) {
    int64_t rhs_cnt = 0;
    RETURN_IF_FAIL(ReadPods(src, &rhs_cnt));
    count += rhs_cnt;
    return Ok();
  }
  if (IsVarianceAggregate(core_type_)) {
    int64_t rhs_cnt = 0;
    WelfordState rhs_ws{};
    RETURN_IF_FAIL(DeserializeWelfordPartial(src, &rhs_cnt, &rhs_ws));
    if (rhs_cnt == 0) {
      return Ok();
    }
    if (count > INT64_MAX - rhs_cnt) {
      return OverflowErr("aggregate count overflow");
    }
    try {
      ColdState& dst_cold = EnsureCold();
      WelfordState ws = count > 0 ? LoadColdWelford(dst_cold) : WelfordState{};
      ws.Merge(&count, rhs_cnt, rhs_ws);
      StoreColdWelford(&dst_cold, ws);
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    return Ok();
  }
  if (OneOf(core_type_, kSum, kAvg)) {
    Acc tmp(expression, shape);
    uint8_t flags = 0;
    RETURN_IF_FAIL(ReadPods(src, &tmp.count, &tmp.int_total, &flags));
    const bool is_wide = (flags & 32U) != 0U;
    if (flags >= 64 ||
        (is_wide && ((flags & 8U) == 0U || (flags & 2U) != 0U)) ||
        ((flags & 16U) && !tmp.Floating().Read(src)))
      return Status::kCorrupt;
    tmp.sum_is_uint64 = (flags & 1U) != 0U;
    // Bound untrusted partials before the next 128-bit addition.
    // Partial/final two-stage UINT64 SUM defers the UINT64_MAX check to kFinal,
    // and UINT64_MAX * INT64_MAX < INT128_MAX so signed Int128 never overflows.
    const Int128 max_u = PartialMode() != PartialAggMode::kNone
                             ? Int128{UINT64_MAX} * tmp.count
                             : Int128{UINT64_MAX};
    if (tmp.count < 0 ||
        (tmp.sum_is_uint64 ? tmp.int_total < 0 || tmp.int_total > max_u
                           : tmp.int_total < Int128{INT64_MIN} * tmp.count ||
                                 tmp.int_total > Int128{INT64_MAX} * tmp.count))
      return Status::kCorrupt;
    tmp.total_is_double = (flags & 2U) != 0U;
    tmp.sum_saw_infinite_input_ = (flags & 4U) != 0U;
    tmp.total_is_numeric = (flags & 8U) != 0U;
    if (is_wide) {
      WideNumericSum w;
      uint8_t neg_byte = 0;
      RETURN_IF_FAIL(ReadPods(src, &w.limbs[0], &w.limbs[1], &w.limbs[2],
                              &w.limbs[3], &w.limbs[4], &w.limbs[5], &w.scale,
                              &neg_byte));
      if (w.scale > Numeric128::kMaxScale || neg_byte > 1U ||
          (neg_byte == 1U && w.IsZero())) {
        return Status::kCorrupt;
      }
      w.neg = neg_byte == 1U;
      try {
        tmp.EnsureCold().wide_numeric_ = w;
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    } else if (tmp.total_is_numeric) {
      int64_t hi = 0;
      uint64_t lo = 0;
      uint8_t scale = 0;
      RETURN_IF_FAIL(ReadPods(src, &hi, &lo, &scale));
      if (!IsValidRawNumeric(hi, lo, scale)) {
        return Status::kCorrupt;
      }
      tmp.numeric_total = Numeric128::FromRaw(hi, lo, scale);
    }
    return Merge(tmp);
  }
  if (OneOf(core_type_, kBitAnd, kBitOr, kBitXor)) {
    int64_t rhs_acc = 0;
    uint8_t flags = 0;
    RETURN_IF_FAIL(ReadPods(src, &rhs_acc, &flags));
    return (flags & 1U) == 0U
               ? Ok()
               : Add((flags & 2U) != 0U ? Value(rhs_acc).WithUnsigned()
                                        : Value(rhs_acc));
  }
  int64_t rhs_cnt = 0;
  uint8_t flag = 0;
  if (OneOf(core_type_, kMin, kMax)) {
    RETURN_IF_FAIL(ReadPods(src, &rhs_cnt, &flag));
  } else if (core_type_ == kAnyValue) {
    RETURN_IF_FAIL(ReadPods(src, &flag));
  }
  ASSIGN_OR_RETURN(Value, rhs_val, DecodeSpillValue(src));
  if (OneOf(core_type_, kMin, kMax)) {
    return MergeExtreme(*this, core_type_ == kMin, rhs_cnt, flag != 0U,
                        rhs_val);
  }
  if (core_type_ == kAnyValue) {
    if (flag != 0U && (!cold_ || !cold_->saw_any_)) {
      extreme = std::move(rhs_val);
      EnsureCold().saw_any_ = true;
    }
    return Ok();
  }
  return rhs_val.IsNull() ? Ok() : Add(rhs_val);
}

Status Acc::Add(const Value& value) {
  if (IsDone()) {
    return Ok();
  }
  if (cold_ && cold_->buffer_) {
    cold_->buffer_->emplace_back().value = value;
    return Ok();
  }
  const bool consumes_partial = PartialMode() == PartialAggMode::kFinal ||
                                PartialMode() == PartialAggMode::kCombine;
  if (core_type_ == kCount && !distinct_mode_ && !consumes_partial) {
    count += value.IsNull() ? 0 : 1;
    return Ok();
  }
  if (OneOf(core_type_, kSum, kAvg) && !distinct_mode_ && !sum_is_uint64 &&
      !total_is_numeric && !total_is_double && !consumes_partial &&
      value.type == kInt64 && !value.IsNull() && !value.IsUnsigned()) {
    return AddSignedSum(value.value.int_value);
  }
  return TryApplyCore(value);
}

void Acc::SetWideNumeric(const WideNumericSum& w) {
  EnsureCold().wide_numeric_ = w;
  total_is_numeric = true;
  int_total = 0;
  sum_is_uint64 = false;
}

Status Acc::SetWelford(int64_t n, const WelfordState& w) {
  if (n < 0) return Status::kCorrupt;
  count = n;
  if (n == 0) {
    if (cold_) {
      StoreColdWelford(cold_.get(), WelfordState{});
    }
    return Ok();
  }
  try {
    ColdState& dst = EnsureCold();
    StoreColdWelford(&dst, w);
  } catch (const std::bad_alloc&) {
    count = 0;
    return Status::kMemoryLimitExceeded;
  }
  return Ok();
}

Status SerializeWelfordPartial(int64_t count, const WelfordState& w,
                               std::string* dst) {
  if (dst == nullptr) {
    return InvalidArg("aggregate partial destination must not be null");
  }
  if (count < 0) {
    return Status::kCorrupt;
  }
  constexpr size_t kEfBytes = platform::kExtendedFloatEncodedBytes;
  std::array<char, WelfordState::kPartialEncodedBytes> buf{};
  std::memcpy(buf.data(), &count, sizeof(count));
  const EF origin = count > 0 ? w.origin : EF{0};
  const EF mean = count > 0 ? w.mean : EF{0};
  const EF m2 = count > 0 ? w.m2 : EF{0};
  platform::EncodeExtendedFloat(origin, buf.data() + sizeof(count));
  platform::EncodeExtendedFloat(mean, buf.data() + sizeof(count) + kEfBytes);
  platform::EncodeExtendedFloat(m2, buf.data() + sizeof(count) + 2 * kEfBytes);
  try {
    dst->append(buf.data(), buf.size());
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  return Ok();
}

Status DeserializeWelfordPartial(SV* src, int64_t* count_out,
                                 WelfordState* w_out) {
  constexpr size_t kEfBytes = platform::kExtendedFloatEncodedBytes;
  constexpr size_t kNeed = WelfordState::kPartialEncodedBytes;
  if (src == nullptr || count_out == nullptr || w_out == nullptr ||
      src->size() < kNeed) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated partial aggregate state");
  }
  int64_t cnt = 0;
  std::memcpy(&cnt, src->data(), sizeof(cnt));
  EF origin{0};
  EF mean{0};
  EF m2{0};
  if (cnt < 0 ||
      !platform::DecodeExtendedFloat(src->data() + sizeof(cnt), &origin) ||
      !platform::DecodeExtendedFloat(src->data() + sizeof(cnt) + kEfBytes,
                                     &mean) ||
      !platform::DecodeExtendedFloat(src->data() + sizeof(cnt) + 2 * kEfBytes,
                                     &m2)) {
    return Status::kCorrupt;
  }
  src->remove_prefix(kNeed);
  *count_out = cnt;
  if (cnt == 0) {
    *w_out = WelfordState{};
  } else if (WelfordState::IsNonFinite(origin) ||
             WelfordState::IsNonFinite(mean) || WelfordState::IsNonFinite(m2)) {
    WelfordState::PoisonNaN(w_out);
  } else {
    *w_out = WelfordState{.origin = origin, .mean = mean, .m2 = m2};
  }
  return Ok();
}

StatusOr<Value> Acc::TryFinishTotal(AT t) const {
  if (!OneOf(t, kAvg, kSum) || !OneOf(core_type_, kAvg, kSum))
    return InvalidArg("SUM/AVG requires an additive transition");
  if (count == 0) {
    return Value();
  }
  if (t == kAvg) {
    if (!total_is_numeric) {
      if (!total) return Value(FinalizeInt128Avg(int_total, count));
      if (!int_total) return Value(Rounded() / static_cast<double>(count));
      // A mixed group can carry both kinds of partials. Preserve the
      // integer bits through cancellation without consuming reusable state.
      auto mixed = *total;
      AddInt128ToExactSum(mixed, int_total);
      return Value(mixed.Round() / static_cast<double>(count));
    }
    ASSIGN_OR_RETURN(Numeric128, num, FinishNumericTotal());
    ASSIGN_OR_RETURN(Numeric128, avg,
                     Numeric128::Divide(num, Numeric128::FromInt64(count, 0)));
    return Value::Numeric(avg);
  }
  if (total_is_numeric) {
    ASSIGN_OR_RETURN(Numeric128, num, FinishNumericTotal());
    return Value::Numeric(num);
  }
  if (!total_is_double && (sum_is_uint64 || !total)) {
    if (sum_is_uint64) {
      if (int_total < 0 || int_total > Int128{UINT64_MAX})
        return OverflowErr("uint64 overflow in SUM");
      return Value(static_cast<int64_t>(int_total)).WithUnsigned();
    }
    return FinalizeInt64Sum(int_total);
  }
  const double res = SumAsDouble(*this);
  if (!sum_saw_infinite_input_ && std::isinf(res)) {
    return OverflowErr("SUM overflow: result is infinite");
  }
  return Value(res);
}

StatusOr<Value> Acc::TryFinish() {
  if (cold_ && cold_->buffer_) {
    if (expression == nullptr) {
      return InvalidArg("aggregate accumulator has no expression");
    }
    auto& rows = *cold_->buffer_;
    if (expression->Having() != AggregateHavingModifier::kNone) {
      const bool is_min = expression->Having() == AggregateHavingModifier::kMin;
      Value thresh;
      for (const auto& r : rows) {
        RETURN_IF_FAIL(UpdateExtreme(thresh, is_min, r.condition));
      }
      std::erase_if(rows, [&](const auto& r) {
        return thresh.IsNull() || r.condition.IsNull() ||
               !(r.condition == thresh);
      });
    }
    if (!expression->InnerOrderBy().empty()) {
      SortBufferedRows(rows, expression->InnerOrderBy());
    }
    const AT at = expression->GetType();
    const bool limited = expression->InnerLimit().has_value() &&
                         OneOf(at, kArrayAgg, kStringAgg, kArrayConcatAgg);
    const size_t limit = expression->InnerLimit().value_or(0);
    for (const auto& row : rows) {
      const size_t cur = at == kArrayConcatAgg ? cold_->concat_array_count_
                                               : cold_->array_values_.size();
      if (limited && cur >= limit) {
        break;
      }
      RETURN_IF_FAIL(
          TryApplyCore(row.value, row.trailing_values, row.order_keys));
      if (at == kStringAgg && !cold_->delimiter_) {
        if (!row.auxiliary.IsNull()) {
          cold_->delimiter_ = RawTextOrString(row.auxiliary);
        } else if (expression->SecondaryArg()) {
          return InvalidArg("STRING_AGG delimiter must not be NULL");
        }
      }
    }
    cold_->buffer_.reset();
  }

  const AT t = expression->GetType();
  if (PartialMode() == PartialAggMode::kPartial ||
      PartialMode() == PartialAggMode::kCombine) {
    if (count == 0) {
      return Value();
    }
    std::string bytes;
    RETURN_IF_FAIL(SerializePartialState(&bytes));
    return Value::Bytes(std::move(bytes));
  }
  if (OneOf(t, kAvg, kSum)) return TryFinishTotal(t);
  return OneOf(t, kCount, kCountIf, kRegrCount) ? Value(count)
         : OneOf(t, kMin, kMax) ? (saw_nan_ ? Value(kNaN) : extreme)
         : OneOf(t, kLogicalAnd, kLogicalOr)
             ? (extreme.IsNull() ? Value() : extreme)
         : t == kAnyValue ? ((cold_ && cold_->saw_any_) ? extreme : Value())
         : t == kHllMerge ? ((!cold_ || cold_->sketch_type_ == 0)
                                 ? Value(int64_t{0})
                                 : FinishSketch(/*extract_count=*/true))
         : t == kApproxCountDistinct
             ? Value((cold_ && cold_->approx_distinct_)
                         ? cold_->approx_distinct_->Estimate()
                         : int64_t{0})
         : OneOf(t, kHllMergePartial, kKllMergePartial, kHllInit, kKllInitInt64,
                 kKllInitUint64, kKllInitDouble)
             ? FinishSketch(/*extract_count=*/false)
             : (cold_ ? FinishColdState(*cold_, t, count) : Value());
}

}  // namespace tinylamb::relational_detail
