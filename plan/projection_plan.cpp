/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/projection_plan.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <exception>
#include <limits>
#include <ostream>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "common/string_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/output_statistics.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;

ValueType StaticResultValueType(const Expression& expr, const Schema& sc) {
  using TT = TypeTag;
  using VT = ValueType;
  static constexpr auto kMap =
      std::to_array<std::pair<TT, VT>>({{TT::kInteger, VT::kInt64},
                                        {TT::kBigInt, VT::kInt64},
                                        {TT::kDouble, VT::kDouble},
                                        {TT::kNumeric, VT::kNumeric},
                                        {TT::kVarChar, VT::kVarChar},
                                        {TT::kBytes, VT::kBytes},
                                        {TT::kDate, VT::kDate},
                                        {TT::kTimestamp, VT::kTimestamp},
                                        {TT::kDatetime, VT::kDatetime},
                                        {TT::kTime, VT::kTime},
                                        {TT::kInterval, VT::kInterval},
                                        {TT::kArray, VT::kArray}});
  try {
    if (expr && expr->Type() == TT::kFunctionCallExp) {
      const auto& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName() == "collate" && !fn.Args().empty() && fn.Args()[0]) {
        return StaticResultValueType(fn.Args()[0], sc);
      }
      if (fn.FuncId() == ScalarFunctionId::kInternalStructJson) {
        return VT::kStruct;
      }
    }
    const auto* const it = std::ranges::find(
        kMap, expr->ResultType(sc).GetType(), &std::pair<TT, VT>::first);
    return it != kMap.end() ? it->second : VT::kNull;
  } catch (const std::exception&) {
    return VT::kNull;
  }
}

int ColOffset(const Expression& e, const Schema& sc) {
  return (e && e->Type() == TypeTag::kColumnValue)
             ? sc.Offset(e->AsColumnValue().GetColumnName())
             : -1;
}

// True only for null-preserving, injective single-column transforms (so both
// null_count and distinct_count remain faithful priors). Rejects modulo,
// division, x * 0, COALESCE, NULLIF, CASE, floating-point rounding arithmetic,
// and parameter slots.
bool IsNullPreservingInjective(const Expression& e, const Schema& sc,
                               int target_off, ValueType col_type,
                               int depth = 0) {
  if (!e || depth > 16 || ContainsParameterSlot(e)) {
    return false;
  }
  switch (e->Type()) {
    case TypeTag::kColumnValue:
      return sc.Offset(e->AsColumnValue().GetColumnName()) == target_off;
    case TypeTag::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      const bool ok =
          (u.Op() == UnaryOperation::kMinus &&
           (col_type == ValueType::kInt64 || col_type == ValueType::kDouble ||
            col_type == ValueType::kNumeric)) ||
          (u.Op() == UnaryOperation::kBitwiseNot &&
           col_type == ValueType::kInt64);
      return ok && IsNullPreservingInjective(u.Child(), sc, target_off,
                                             col_type, depth + 1);
    }
    case TypeTag::kBinaryExp: {
      if (col_type != ValueType::kInt64 && col_type != ValueType::kNumeric) {
        return false;
      }
      const auto& b = e->AsBinaryExpression();
      const BinaryOperation op = b.Op();
      if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
          op != BinaryOperation::kMultiply) {
        return false;
      }
      const Expression& lhs = b.Left();
      const Expression& rhs = b.Right();
      const bool l_const = lhs && lhs->Type() == TypeTag::kConstantValue;
      const bool r_const = rhs && rhs->Type() == TypeTag::kConstantValue;
      if (l_const == r_const) {
        return false;
      }
      const Value& cv = (l_const ? lhs : rhs)->AsConstantValue().GetValue();
      const Expression& other = l_const ? rhs : lhs;
      if (cv.IsNull()) {
        return false;
      }
      if (op == BinaryOperation::kMultiply) {
        if (cv.type != ValueType::kInt64 || cv.value.int_value == 0) {
          return false;
        }
      } else if (col_type == ValueType::kInt64) {
        if (cv.type != ValueType::kInt64) {
          return false;
        }
      } else if (cv.type != ValueType::kNumeric &&
                 cv.type != ValueType::kInt64) {
        return false;
      }
      return IsNullPreservingInjective(other, sc, target_off, col_type,
                                       depth + 1);
    }
    case TypeTag::kFunctionCallExp: {
      if (col_type != ValueType::kInt64) {
        return false;
      }
      const auto& fn = e->AsFunctionCallExpression();
      const ScalarFunctionId id = fn.FuncId();
      if (id == ScalarFunctionId::kSafeNegate) {
        return fn.Args().size() == 1 &&
               IsNullPreservingInjective(fn.Args()[0], sc, target_off, col_type,
                                         depth + 1);
      }
      if (id != ScalarFunctionId::kSafeAdd &&
          id != ScalarFunctionId::kSafeSubtract &&
          id != ScalarFunctionId::kSafeMultiply) {
        return false;
      }
      if (fn.Args().size() != 2) {
        return false;
      }
      const Expression& lhs = fn.Args()[0];
      const Expression& rhs = fn.Args()[1];
      const bool l_const = lhs && lhs->Type() == TypeTag::kConstantValue;
      const bool r_const = rhs && rhs->Type() == TypeTag::kConstantValue;
      if (l_const == r_const) {
        return false;
      }
      const Value& cv = (l_const ? lhs : rhs)->AsConstantValue().GetValue();
      const Expression& other = l_const ? rhs : lhs;
      if (cv.IsNull() || cv.type != ValueType::kInt64 ||
          (id == ScalarFunctionId::kSafeMultiply && cv.value.int_value == 0)) {
        return false;
      }
      return IsNullPreservingInjective(other, sc, target_off, col_type,
                                       depth + 1);
    }
    default:
      return false;
  }
}

constexpr size_t kMaxDerivedStatValueBytes = 64;
constexpr size_t kMaxProjectedSampleValueBytes = 256;

bool IsDoubleNaN(const Value& v) noexcept {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

bool IsCompositeType(ValueType t) noexcept {
  return t == ValueType::kArray || t == ValueType::kStruct;
}

bool IsWideValue(const Value& v, size_t max_bytes) noexcept {
  return (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) &&
         v.value.varchar_value.size() > max_bytes;
}

Value NormalizeZero(Value v) {
  if (v.type == ValueType::kDouble && v.value.double_value == 0.0) {
    return Value(0.0);
  }
  return v;
}

size_t ScaleCountRound(size_t count, double scale) noexcept {
  if (count == 0 || !(scale > 0.0) || !std::isfinite(scale)) {
    return 0;
  }
  const double scaled = static_cast<double>(count) * scale;
  if (!std::isfinite(scaled) || scaled >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(scaled));
}

size_t ClampDoubleToSize(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(v));
}

std::vector<ValueFrequency> ScaleBounds(const std::vector<ValueFrequency>& src,
                                        double ds, size_t cap) {
  if (cap == 0 || src.empty()) {
    return {};
  }
  std::vector<ValueFrequency> out;
  out.reserve(src.size());
  for (ValueFrequency vf : src) {
    vf.count = vf.count == 0 ? 0 : std::min(cap, ScaleCountRound(vf.count, ds));
    out.push_back(std::move(vf));
  }
  return out;
}

std::vector<ValueFrequency> ScaleMcvs(const std::vector<ValueFrequency>& src,
                                      double ds, size_t max_total,
                                      size_t* used_out) {
  std::vector<ValueFrequency> out;
  out.reserve(src.size());
  size_t used = 0;
  for (const ValueFrequency& vf : src) {
    if (used >= max_total) {
      break;
    }
    const size_t c = std::min(max_total - used, ScaleCountRound(vf.count, ds));
    if (c == 0) {
      continue;
    }
    out.push_back(ValueFrequency{vf.value, c, vf.truncated});
    used += c;
  }
  if (used_out != nullptr) {
    *used_out = used;
  }
  return out;
}

std::vector<HistogramBucket> ScaleHist(const std::vector<HistogramBucket>& src,
                                       double ds, size_t max_total) {
  std::vector<HistogramBucket> out;
  out.reserve(src.size());
  size_t used = 0;
  for (const HistogramBucket& b : src) {
    if (used >= max_total) {
      break;
    }
    const size_t c = std::min(max_total - used, ScaleCountRound(b.count, ds));
    if (c == 0) {
      continue;
    }
    const size_t rep = std::min(c, ScaleCountRound(b.repeat_count, ds));
    const size_t ndv =
        b.distinct == 0 ? 1 : std::clamp<size_t>(b.distinct, 1, c);
    out.push_back(HistogramBucket{b.lower, b.upper, c, ndv, rep});
    used += c;
  }
  return out;
}

ColumnStats DeriveConstantStats(const Value& raw, size_t rows,
                                ValueType out_vt) {
  if (raw.IsNull()) {
    return ColumnStats::FromRawParts(out_vt, 0, rows, 0, {}, {}, {}, {}, 0.0,
                                     0.0, 0.0, 0.0, 0,
                                     /*norms_exact_upper=*/false,
                                     /*is_measured=*/true);
  }
  const ValueType vt = raw.type != ValueType::kNull ? raw.type : out_vt;
  const double avg_w =
      (raw.type == ValueType::kVarChar || raw.type == ValueType::kBytes)
          ? static_cast<double>(raw.value.varchar_value.size())
          : 0.0;
  if (rows == 0) {
    return ColumnStats::FromRawParts(vt, 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0,
                                     avg_w, raw.Collation(),
                                     /*norms_exact_upper=*/false,
                                     /*is_measured=*/true);
  }
  std::vector<ValueFrequency> lo;
  std::vector<ValueFrequency> hi;
  std::vector<ValueFrequency> mcv;
  if (!IsCompositeType(raw.type) &&
      !IsWideValue(raw, kMaxDerivedStatValueBytes) && !IsDoubleNaN(raw)) {
    Value v = NormalizeZero(raw);
    mcv.push_back(ValueFrequency{v, rows, false});
    lo.push_back(ValueFrequency{v, rows, false});
    hi.push_back(ValueFrequency{std::move(v), rows, false});
  }
  const auto d_rows = static_cast<double>(rows);
  return ColumnStats::FromRawParts(
      vt, rows, 0, 1, {}, std::move(lo), std::move(hi), std::move(mcv), 0.0,
      d_rows, d_rows, avg_w, raw.Collation(), /*norms_exact_upper=*/false,
      /*is_measured=*/true);
}

bool IsLosslessMonotoneCast(ValueType from_t, const Column& src_col,
                            ValueType to_t, std::string_view tgt_upper) {
  using VT = ValueType;
  if (from_t == VT::kNull || to_t == VT::kNull || IsCompositeType(from_t) ||
      IsCompositeType(to_t)) {
    return false;
  }
  if (from_t == to_t) {
    switch (from_t) {
      case VT::kInt64:
        return src_col.IsUnsigned()
                   ? (tgt_upper == "UINT64")
                   : (tgt_upper == "INT64" || tgt_upper == "BIGINT" ||
                      tgt_upper == "INT" || tgt_upper == "INTEGER");
      case VT::kDouble:
        return tgt_upper == "FLOAT64" || tgt_upper == "DOUBLE";
      case VT::kDate:
        return tgt_upper == "DATE";
      case VT::kTimestamp:
        return tgt_upper == "TIMESTAMP";
      case VT::kDatetime:
        return tgt_upper == "DATETIME";
      case VT::kTime:
        return tgt_upper == "TIME";
      case VT::kVarChar:
        return tgt_upper == "STRING" || tgt_upper == "VARCHAR" ||
               tgt_upper == "TEXT";
      case VT::kBytes:
        return tgt_upper == "BYTES";
      default:
        return false;
    }
  }
  if (from_t == VT::kInt64 && to_t == VT::kDouble) {
    return !src_col.IsUnsigned() &&
           (tgt_upper == "FLOAT64" || tgt_upper == "DOUBLE");
  }
  if (from_t == VT::kInt64 && to_t == VT::kNumeric) {
    return tgt_upper == "NUMERIC" || tgt_upper == "BIGNUMERIC" ||
           tgt_upper == "DECIMAL";
  }
  if (from_t == VT::kNumeric && to_t == VT::kDouble) {
    return tgt_upper == "FLOAT64" || tgt_upper == "DOUBLE";
  }
  if (from_t == VT::kDate &&
      (to_t == VT::kTimestamp || to_t == VT::kDatetime)) {
    return true;
  }
  return false;
}

std::optional<ColumnStats> TryDeriveCastStats(const CastExpression& cast,
                                              const TableStatistics& src,
                                              const Schema& src_sc) {
  const int off = ColOffset(cast.Child(), src_sc);
  if (off < 0 || static_cast<size_t>(off) >= src.Columns()) {
    return std::nullopt;
  }
  const ColumnStats& cs = src.Column(static_cast<size_t>(off));
  if (cs.Unmeasured()) {
    return std::nullopt;
  }
  const Column& src_col = src_sc.GetColumn(static_cast<size_t>(off));
  const ValueType to_t = cast.TargetValueType();
  if (to_t == ValueType::kNull) {
    return std::nullopt;
  }
  const std::string tgt_upper = AsciiToUpper(cast.TargetTypeName());
  const size_t nn = cs.NonNullCount();
  const size_t null_cnt = cs.NullCount();
  size_t ndv = nn == 0 ? 0 : std::min(cs.Distinct(), nn);
  if (!IsLosslessMonotoneCast(cs.Type(), src_col, to_t, tgt_upper)) {
    if (cast.ReturnNullOnError()) {
      return std::nullopt;
    }
    if (tgt_upper == "BOOL" || tgt_upper == "BOOLEAN") {
      ndv = std::min<size_t>(ndv, 2);
    }
    return ColumnStats::FromRawParts(to_t, nn, null_cnt, ndv, {}, {}, {}, {},
                                     0.0, 0.0, 0.0, 0.0, 0,
                                     /*norms_exact_upper=*/false,
                                     /*is_measured=*/true);
  }
  const uint8_t coll_id =
      (to_t == ValueType::kVarChar && cs.Type() == ValueType::kVarChar)
          ? cs.CollationId()
          : 0;
  const Collation coll = CollationOf(coll_id);
  const double avg_w =
      (to_t == ValueType::kVarChar || to_t == ValueType::kBytes)
          ? cs.AvgWidthBytes()
          : 0.0;
  const auto cast_val = [&](const Value& in) -> std::optional<Value> {
    if (in.IsNull() || IsDoubleNaN(in)) {
      return std::nullopt;
    }
    auto res = cast.TryCast(in);
    if (!res.HasValue() || res.Value().IsNull() || res.Value().type != to_t ||
        IsDoubleNaN(res.Value())) {
      return std::nullopt;
    }
    return NormalizeZero(res.MoveValue());
  };
  const double ds = cs.DistScale();
  bool dist_ok = nn > 0 && !cs.HasTruncatedValues();
  std::vector<ValueFrequency> lo;
  std::vector<ValueFrequency> hi;
  std::vector<ValueFrequency> mcv;
  std::vector<HistogramBucket> hist;
  const auto map_vf = [&](const std::vector<ValueFrequency>& in,
                          std::vector<ValueFrequency>* out, bool dedup_merge) {
    out->reserve(in.size());
    for (const ValueFrequency& vf : in) {
      if (vf.truncated) {
        dist_ok = false;
        return;
      }
      auto cv = cast_val(vf.value);
      if (!cv) {
        dist_ok = false;
        return;
      }
      if (dedup_merge) {
        auto it = std::ranges::find_if(*out, [&](const ValueFrequency& cur) {
          return CompareUnderCollation(cur.value, *cv, coll) == 0;
        });
        if (it != out->end()) {
          it->count += vf.count;
          continue;
        }
      }
      out->push_back(ValueFrequency{std::move(*cv), vf.count, false});
    }
  };
  if (dist_ok) {
    size_t mcv_used = 0;
    const auto scaled_mcv = ScaleMcvs(cs.MostCommonValues(), ds, nn, &mcv_used);
    const auto scaled_hist = ScaleHist(cs.Histogram(), ds, nn - mcv_used);
    map_vf(ScaleBounds(cs.LowestValues(), ds, nn), &lo, false);
    if (dist_ok) {
      map_vf(ScaleBounds(cs.HighestValues(), ds, nn), &hi, false);
    }
    if (dist_ok) {
      map_vf(scaled_mcv, &mcv, true);
    }
    if (dist_ok) {
      hist.reserve(scaled_hist.size());
      for (const HistogramBucket& b : scaled_hist) {
        auto bl = cast_val(b.lower);
        auto bu = cast_val(b.upper);
        if (!bl || !bu || CompareUnderCollation(*bl, *bu, coll) > 0 ||
            (!hist.empty() &&
             CompareUnderCollation(hist.back().upper, *bl, coll) > 0)) {
          dist_ok = false;
          break;
        }
        hist.push_back(HistogramBucket{std::move(*bl), std::move(*bu), b.count,
                                       b.distinct, b.repeat_count});
      }
    }
    // If rounding (e.g. INT64 > 2^53 -> DOUBLE) collapsed distinct MCVs into
    // histogram values or collapsed bounds out of order, drop the distribution
    // rather than risk violating MCV/histogram disjointness.
    if (dist_ok && mcv.size() < scaled_mcv.size() && !hist.empty()) {
      dist_ok = false;
    }
  }
  if (!dist_ok) {
    lo.clear();
    hi.clear();
    mcv.clear();
    hist.clear();
  }
  return ColumnStats::FromRawParts(
      to_t, nn, null_cnt, ndv, std::move(hist), std::move(lo), std::move(hi),
      std::move(mcv), 0.0, 0.0, 0.0, avg_w, coll_id,
      /*norms_exact_upper=*/false, /*is_measured=*/true);
}

std::optional<ColumnStats> TryDeriveCoalesceStats(
    const FunctionCallExpression& fn, const TableStatistics& src,
    const Schema& src_sc, ValueType out_vt) {
  const auto& args = fn.Args();
  if (args.empty() || !src.IsMeasured()) {
    return std::nullopt;
  }
  // Special case: COALESCE(col, const) / IFNULL(col, const) preserves the
  // column distribution while folding NULL mass into the fallback constant
  // and keeping MCVs and histogram buckets strictly disjoint.
  if (args.size() == 2 && args[1] &&
      args[1]->Type() == TypeTag::kConstantValue) {
    const int off = ColOffset(args[0], src_sc);
    if (off >= 0 && static_cast<size_t>(off) < src.Columns() &&
        !src.Column(static_cast<size_t>(off)).Unmeasured()) {
      const ColumnStats& cs = src.Column(static_cast<size_t>(off));
      const Column& src_col = src_sc.GetColumn(static_cast<size_t>(off));
      const Value& raw_cv = args[1]->AsConstantValue().GetValue();
      if (raw_cv.IsNull()) {
        return cs;
      }
      const bool same_type =
          raw_cv.type == cs.Type() &&
          (out_vt == ValueType::kNull || out_vt == cs.Type()) &&
          (cs.Type() != ValueType::kInt64 ||
           src_col.IsUnsigned() == raw_cv.IsUnsigned());
      if (same_type) {
        if (cs.NullCount() == 0) {
          return cs;
        }
        const size_t nulls = cs.NullCount();
        const size_t nn = cs.NonNullCount() + nulls;
        if (cs.NonNullCount() == 0) {
          return DeriveConstantStats(raw_cv, nn, cs.Type());
        }
        const Collation coll = CollationOf(cs.CollationId());
        const double ds = cs.DistScale();
        const double avg_w =
            (cs.Type() == ValueType::kVarChar || cs.Type() == ValueType::kBytes)
                ? ((cs.AvgWidthBytes() *
                        static_cast<double>(cs.NonNullCount()) +
                    static_cast<double>(raw_cv.value.varchar_value.size()) *
                        static_cast<double>(nulls)) /
                   static_cast<double>(nn))
                : cs.AvgWidthBytes();
        const bool can_track =
            !IsCompositeType(raw_cv.type) &&
            !IsWideValue(raw_cv, kMaxDerivedStatValueBytes) &&
            !IsDoubleNaN(raw_cv) && !cs.HasTruncatedValues();
        if (!can_track) {
          const size_t ndv = std::min(nn, cs.Distinct() + 1);
          return ColumnStats::FromRawParts(
              cs.Type(), nn, 0, ndv, {}, {}, {}, {}, 0.0, 0.0, 0.0, avg_w,
              cs.CollationId(), /*norms_exact_upper=*/false,
              /*is_measured=*/true);
        }
        const Value cv = NormalizeZero(raw_cv);
        size_t mcv_used = 0;
        auto mcv =
            ScaleMcvs(cs.MostCommonValues(), ds, cs.NonNullCount(), &mcv_used);
        auto hist = ScaleHist(cs.Histogram(), ds, cs.NonNullCount() - mcv_used);
        auto lo = ScaleBounds(cs.LowestValues(), ds, cs.NonNullCount());
        auto hi = ScaleBounds(cs.HighestValues(), ds, cs.NonNullCount());
        bool already_present = false;
        size_t cv_total = nulls;
        auto mcv_it = std::ranges::find_if(mcv, [&](const ValueFrequency& vf) {
          return !vf.truncated && vf.value.type == cv.type &&
                 CompareUnderCollation(vf.value, cv, coll) == 0;
        });
        if (mcv_it != mcv.end()) {
          mcv_it->count += nulls;
          cv_total = mcv_it->count;
          already_present = true;
        } else if (mcv.size() < kMostCommonValueCount) {
          size_t taken = 0;
          for (size_t bi = 0; bi < hist.size(); ++bi) {
            HistogramBucket& b = hist[bi];
            if (IsDoubleNaN(b.upper)) {
              continue;
            }
            const int cl = CompareUnderCollation(cv, b.lower, coll);
            const int cu = CompareUnderCollation(cv, b.upper, coll);
            const bool in_bucket = (bi == 0 ? cl >= 0 : cl > 0) && cu <= 0;
            if (!in_bucket) {
              continue;
            }
            if (cu == 0) {
              taken = b.repeat_count > 0
                          ? std::min(b.repeat_count, b.count)
                          : (b.distinct > 0 ? b.count / b.distinct : 0);
              b.count -= taken;
              b.repeat_count = 0;
              if (taken > 0) {
                already_present = true;
                if (b.distinct > 1) {
                  --b.distinct;
                }
              }
            } else {
              const size_t rep = std::min(b.repeat_count, b.count);
              const size_t interior = b.count - rep;
              const size_t int_ndv = b.distinct > 1 ? b.distinct - 1 : 1;
              if (interior > 0) {
                taken = std::min(interior, static_cast<size_t>(std::llround(
                                               static_cast<double>(interior) /
                                               static_cast<double>(int_ndv))));
                b.count -= taken;
                if (taken > 0 && b.distinct > 1) {
                  --b.distinct;
                }
              }
            }
            if (b.count == 0) {
              hist.erase(hist.begin() + static_cast<std::ptrdiff_t>(bi));
            } else {
              b.distinct = std::clamp<size_t>(b.distinct, 1, b.count);
            }
            break;
          }
          cv_total = taken + nulls;
          mcv.push_back(ValueFrequency{cv, cv_total, false});
        } else {
          mcv.clear();
          hist.clear();
        }
        std::ranges::stable_sort(
            mcv, [](const ValueFrequency& a, const ValueFrequency& b) {
              return a.count > b.count;
            });
        const auto update_bound = [&](std::vector<ValueFrequency>* list,
                                      bool is_low) {
          if (list->empty()) {
            return;
          }
          for (ValueFrequency& vf : *list) {
            if (!vf.truncated && vf.value.type == cv.type &&
                CompareUnderCollation(vf.value, cv, coll) == 0) {
              if (vf.count > 0) {
                vf.count += nulls;
                already_present = true;
              }
              return;
            }
          }
          if (is_low &&
              CompareUnderCollation(cv, list->front().value, coll) < 0) {
            list->insert(list->begin(), ValueFrequency{cv, cv_total, false});
            if (list->size() > kBoundaryValueCount) {
              list->pop_back();
            }
          } else if (!is_low &&
                     CompareUnderCollation(cv, list->back().value, coll) > 0) {
            list->push_back(ValueFrequency{cv, cv_total, false});
            if (list->size() > kBoundaryValueCount) {
              list->erase(list->begin());
            }
          }
        };
        update_bound(&lo, true);
        update_bound(&hi, false);
        const size_t ndv =
            std::clamp<size_t>(cs.Distinct() + (already_present ? 0 : 1),
                               std::max<size_t>(1, mcv.size()), nn);
        return ColumnStats::FromRawParts(
            cs.Type(), nn, 0, ndv, std::move(hist), std::move(lo),
            std::move(hi), std::move(mcv), 0.0, 0.0, 0.0, avg_w,
            cs.CollationId(), /*norms_exact_upper=*/false,
            /*is_measured=*/true);
      }
    }
  }

  if (out_vt == ValueType::kNull) {
    return std::nullopt;
  }
  const size_t rows = src.Rows();
  double rem_null = static_cast<double>(rows);
  double ndv_sum = 0.0;
  for (const Expression& a : args) {
    if (rem_null <= 0.0) {
      break;
    }
    if (!a) {
      return std::nullopt;
    }
    if (a->Type() == TypeTag::kConstantValue) {
      if (a->AsConstantValue().GetValue().IsNull()) {
        continue;
      }
      ndv_sum += 1.0;
      rem_null = 0.0;
      break;
    }
    const int off = ColOffset(a, src_sc);
    if (off < 0 || static_cast<size_t>(off) >= src.Columns()) {
      return std::nullopt;
    }
    const ColumnStats& cs = src.Column(static_cast<size_t>(off));
    if (cs.Unmeasured()) {
      return std::nullopt;
    }
    const double tot = static_cast<double>(cs.NonNullCount()) +
                       static_cast<double>(cs.NullCount());
    if (tot <= 0.0) {
      continue;
    }
    const double taken =
        rem_null * (static_cast<double>(cs.NonNullCount()) / tot);
    ndv_sum += std::min(static_cast<double>(cs.Distinct()), taken);
    rem_null = std::max(0.0, rem_null - taken);
  }
  const size_t null_cnt = std::min(rows, ClampDoubleToSize(rem_null));
  const size_t nn = rows - null_cnt;
  const size_t ndv =
      nn == 0 ? 0 : std::clamp<size_t>(ClampDoubleToSize(ndv_sum), 1, nn);
  return ColumnStats::FromRawParts(out_vt, nn, null_cnt, ndv, {}, {}, {}, {},
                                   0.0, 0.0, 0.0, 0.0, 0,
                                   /*norms_exact_upper=*/false,
                                   /*is_measured=*/true);
}

std::optional<ColumnStats> TryDeriveCaseFoldStats(
    const FunctionCallExpression& fn, bool to_upper, const TableStatistics& src,
    const Schema& src_sc) {
  if (fn.Args().size() != 1) {
    return std::nullopt;
  }
  const int off = ColOffset(fn.Args()[0], src_sc);
  if (off < 0 || static_cast<size_t>(off) >= src.Columns()) {
    return std::nullopt;
  }
  const ColumnStats& cs = src.Column(static_cast<size_t>(off));
  if (cs.Unmeasured() || cs.Type() != ValueType::kVarChar) {
    return std::nullopt;
  }
  const size_t nn = cs.NonNullCount();
  const size_t null_cnt = cs.NullCount();
  const double ds = cs.DistScale();
  std::unordered_map<std::string, size_t> merged;
  size_t collisions = 0;
  size_t total_mcv = 0;
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (vf.truncated || vf.value.type != ValueType::kVarChar) {
      continue;
    }
    const size_t c = ScaleCountRound(vf.count, ds);
    if (c == 0) {
      continue;
    }
    std::string folded = to_upper ? AsciiToUpper(vf.value.AsStringView())
                                  : AsciiToLower(vf.value.AsStringView());
    const size_t add = total_mcv < nn ? std::min(c, nn - total_mcv) : 0;
    auto [it, inserted] = merged.try_emplace(std::move(folded), add);
    if (!inserted) {
      it->second += add;
      ++collisions;
    }
    total_mcv += add;
  }
  std::vector<ValueFrequency> mcv;
  mcv.reserve(merged.size());
  for (auto& [s, c] : merged) {
    if (c > 0) {
      mcv.push_back(ValueFrequency{Value(std::string(s)), c, false});
    }
  }
  std::ranges::sort(mcv, [](const ValueFrequency& a, const ValueFrequency& b) {
    if (a.count != b.count) {
      return a.count > b.count;
    }
    return a.value.AsStringView() < b.value.AsStringView();
  });
  size_t ndv = 0;
  if (nn > 0) {
    const size_t reduced =
        cs.Distinct() > collisions ? cs.Distinct() - collisions : 1;
    ndv = std::clamp<size_t>(reduced, std::max<size_t>(1, mcv.size()), nn);
  }
  // ASCII case folding is not order-preserving (e.g. '_' sits between 'Z' and
  // 'a'), so histogram and min/max bounds are intentionally dropped.
  return ColumnStats::FromRawParts(
      ValueType::kVarChar, nn, null_cnt, ndv, {}, {}, {}, std::move(mcv), 0.0,
      0.0, 0.0, cs.AvgWidthBytes(), /*collation=*/0,
      /*norms_exact_upper=*/false, /*is_measured=*/true);
}

std::shared_ptr<const RowSampleData> ProjectRowSample(
    const RowSampleData* src, const Schema& src_sc,
    const std::vector<NamedExpression>& targets,
    std::span<const int> out_to_src) {
  if (src == nullptr || src->Empty() || targets.empty()) {
    return nullptr;
  }
  const size_t src_width = src_sc.ColumnCount();
  for (const Row& r : src->rows) {
    if (r.Count() != src_width) {
      return nullptr;
    }
  }
  const size_t out_width = targets.size();
  const bool src_has_cell_trunc = src->HasAnyCellTruncated();
  std::vector<uint8_t> eval_col(out_width, 0);
  std::vector<std::vector<size_t>> eval_deps(out_width);
  RowSampleData out;
  size_t live_cols = 0;
  for (size_t i = 0; i < out_width; ++i) {
    if (out_to_src[i] >= 0) {
      const auto s = static_cast<size_t>(out_to_src[i]);
      if (s >= src_width) {
        return nullptr;
      }
      if (src->IsColumnElided(s)) {
        out.MarkColumnElided(i);
      } else {
        ++live_cols;
      }
      continue;
    }
    const Expression& e = targets[i].expression;
    bool can_eval =
        e != nullptr && !ContainsParameterSlot(e) && e->IsSafeForSampleEval(16);
    if (can_eval) {
      const EffectSummary eff = SummarizeEffects(e, &src_sc);
      can_eval = eff.is_deterministic && !eff.has_param_slot;
    }
    std::vector<size_t> deps;
    if (can_eval) {
      for (const ColumnName& cn : e->TouchedColumns()) {
        const int off = src_sc.Offset(cn);
        if (off < 0 || static_cast<size_t>(off) >= src_width ||
            src->IsColumnElided(static_cast<size_t>(off))) {
          can_eval = false;
          break;
        }
        if (src_has_cell_trunc) {
          deps.push_back(static_cast<size_t>(off));
        }
      }
    }
    if (can_eval) {
      eval_col[i] = 1;
      eval_deps[i] = std::move(deps);
      ++live_cols;
    } else {
      out.MarkColumnElided(i);
    }
  }
  if (live_cols == 0) {
    return nullptr;
  }
  out.rows.reserve(src->rows.size());
  size_t approx_bytes = 0;
  for (size_t ri = 0; ri < src->rows.size(); ++ri) {
    const Row& sr = src->rows[ri];
    std::vector<Value> vals(out_width);
    for (size_t i = 0; i < out_width; ++i) {
      if (out_to_src[i] >= 0) {
        if (!out.IsColumnElided(i)) {
          const auto s = static_cast<size_t>(out_to_src[i]);
          if (src_has_cell_trunc && src->IsCellTruncated(ri, s, src_width)) {
            out.MarkCellTruncated(ri, i, out_width);
          } else {
            vals[i] = sr[s];
          }
        }
      } else if (eval_col[i] != 0) {
        bool dep_trunc = false;
        if (src_has_cell_trunc) {
          for (const size_t dep : eval_deps[i]) {
            if (src->IsCellTruncated(ri, dep, src_width)) {
              dep_trunc = true;
              break;
            }
          }
        }
        if (dep_trunc) {
          out.MarkCellTruncated(ri, i, out_width);
        } else {
          auto v_or = targets[i].expression->TryEvaluate(sr, src_sc);
          if (!v_or.HasValue() || IsCompositeType(v_or.Value().type) ||
              IsWideValue(v_or.Value(), kMaxProjectedSampleValueBytes)) {
            eval_col[i] = 0;
            out.MarkColumnElided(i);
            for (size_t prev = 0; prev < ri; ++prev) {
              out.rows[prev][i] = Value();
              const uint64_t bit =
                  (static_cast<uint64_t>(prev) * out_width) + i;
              const auto byte = static_cast<size_t>(bit >> 3U);
              if (byte < out.cell_trunc_mask.size()) {
                out.cell_trunc_mask[byte] &=
                    static_cast<uint8_t>(~(1U << (bit & 7U)));
              }
            }
            if (--live_cols == 0) {
              return nullptr;
            }
            continue;
          }
          vals[i] = v_or.MoveValue();
        }
      }
      approx_bytes += sizeof(Value);
      if (vals[i].type == ValueType::kVarChar ||
          vals[i].type == ValueType::kBytes) {
        approx_bytes += vals[i].value.varchar_value.size();
      }
    }
    if (approx_bytes > kMaxRowSampleTotalBytes * 2) {
      return nullptr;
    }
    out.rows.emplace_back(std::move(vals));
  }
  out.NormalizeMask();
  return std::make_shared<const RowSampleData>(std::move(out));
}

double ExprDomainCap(const Expression& e, const TableStatistics& stats,
                     const Schema& schema, bool any_nullable) {
  constexpr double kInf = std::numeric_limits<double>::infinity();
  if (!e) {
    return kInf;
  }
  const double null_extra = any_nullable ? 1.0 : 0.0;
  switch (e->Type()) {
    case TypeTag::kUnaryExp: {
      switch (e->AsUnaryExpression().Op()) {
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotNull:
        case UnaryOperation::kIsTrue:
        case UnaryOperation::kIsNotTrue:
        case UnaryOperation::kIsFalse:
        case UnaryOperation::kIsNotFalse:
          return 2.0;
        case UnaryOperation::kNot:
          return 2.0 + null_extra;
        default:
          return kInf;
      }
    }
    case TypeTag::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BinaryOperation op = b.Op();
      if (op == BinaryOperation::kIsDistinctFrom ||
          op == BinaryOperation::kIsNotDistinctFrom) {
        return 2.0;
      }
      if (IsComparisonBinaryOp(op) || op == BinaryOperation::kAnd ||
          op == BinaryOperation::kOr) {
        return 2.0 + null_extra;
      }
      if (op == BinaryOperation::kModulo && b.Right() &&
          b.Right()->Type() == TypeTag::kConstantValue &&
          !ContainsParameterSlot(b.Right())) {
        const Value& mv = b.Right()->AsConstantValue().GetValue();
        if (mv.IsNull()) {
          return 1.0;
        }
        if (mv.type == ValueType::kInt64 && mv.value.int_value != 0) {
          const uint64_t abs_m =
              mv.IsUnsigned()
                  ? static_cast<uint64_t>(mv.value.int_value)
                  : (mv.value.int_value < 0
                         ? (uint64_t{0} -
                            static_cast<uint64_t>(mv.value.int_value))
                         : static_cast<uint64_t>(mv.value.int_value));
          bool lhs_non_neg = mv.IsUnsigned();
          if (!lhs_non_neg) {
            const int loff = ColOffset(b.Left(), schema);
            if (loff >= 0 && static_cast<size_t>(loff) < schema.ColumnCount()) {
              if (schema.GetColumn(static_cast<size_t>(loff)).IsUnsigned()) {
                lhs_non_neg = true;
              } else if (static_cast<size_t>(loff) < stats.Columns()) {
                const auto& lo =
                    stats.Column(static_cast<size_t>(loff)).LowestValues();
                if (!lo.empty() && lo.front().value.type == ValueType::kInt64 &&
                    lo.front().value.value.int_value >= 0) {
                  lhs_non_neg = true;
                }
              }
            }
          }
          const auto dm = static_cast<double>(abs_m);
          return (lhs_non_neg ? dm : ((2.0 * dm) - 1.0)) + null_extra;
        }
      }
      return kInf;
    }
    case TypeTag::kInExp: {
      bool list_may_null = any_nullable;
      if (!list_may_null) {
        for (const Expression& item : e->AsInExpression().List()) {
          if (!item || item->Type() != TypeTag::kConstantValue ||
              item->AsConstantValue().GetValue().IsNull()) {
            list_may_null = true;
            break;
          }
        }
      }
      return list_may_null ? 3.0 : 2.0;
    }
    case TypeTag::kCastExp: {
      const auto& cast = e->AsCastExpression();
      const std::string tgt = AsciiToUpper(cast.TargetTypeName());
      if (tgt == "BOOL" || tgt == "BOOLEAN") {
        return (any_nullable || cast.ReturnNullOnError()) ? 3.0 : 2.0;
      }
      return kInf;
    }
    case TypeTag::kFunctionCallExp: {
      switch (e->AsFunctionCallExpression().FuncId()) {
        case ScalarFunctionId::kExtractQuarter:
          return 4.0 + null_extra;
        case ScalarFunctionId::kExtractDayofweek:
        case ScalarFunctionId::kExtractWeekday:
          return 7.0 + null_extra;
        case ScalarFunctionId::kExtractMonth:
          return 12.0 + null_extra;
        case ScalarFunctionId::kExtractHour:
          return 24.0 + null_extra;
        case ScalarFunctionId::kExtractDay:
          return 31.0 + null_extra;
        case ScalarFunctionId::kExtractIsoweek:
          return 53.0 + null_extra;
        case ScalarFunctionId::kExtractWeek:
        case ScalarFunctionId::kExtractWeekWithParam:
          return 54.0 + null_extra;
        case ScalarFunctionId::kExtractMinute:
        case ScalarFunctionId::kExtractSecond:
          return 60.0 + null_extra;
        case ScalarFunctionId::kExtractDayofyear:
          return 366.0 + null_extra;
        case ScalarFunctionId::kExtractMillisecond:
          return 1000.0 + null_extra;
        default:
          return kInf;
      }
    }
    case TypeTag::kCaseExp: {
      const auto& ce = e->AsCaseExpression();
      std::vector<Value> distinct_vals;
      distinct_vals.reserve(ce.when_clauses_.size() + 1);
      const auto add_const = [&](const Expression& r) -> bool {
        if (!r) {
          if (std::ranges::none_of(distinct_vals, &Value::IsNull)) {
            distinct_vals.emplace_back();
          }
          return true;
        }
        if (r->Type() != TypeTag::kConstantValue || ContainsParameterSlot(r)) {
          return false;
        }
        const Value& v = r->AsConstantValue().GetValue();
        const bool seen =
            std::ranges::any_of(distinct_vals, [&](const Value& d) {
              return d.type == v.type && EqualUnderCollation(d, v);
            });
        if (!seen) {
          distinct_vals.push_back(v);
        }
        return true;
      };
      for (const auto& [cond, res] : ce.when_clauses_) {
        (void)cond;
        if (!add_const(res)) {
          return kInf;
        }
      }
      if (!add_const(ce.else_clause_)) {
        return kInf;
      }
      return static_cast<double>(std::max<size_t>(1, distinct_vals.size()));
    }
    default:
      return kInf;
  }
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

std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
plan_detail::RemapFunctionalDeps(
    const std::vector<stats::FunctionalDependencyStat>* src,
    std::span<const int> out_to_src) {
  if (src == nullptr || src->empty() || out_to_src.size() < 2) {
    return nullptr;
  }
  std::unordered_map<size_t, size_t> src_to_out;
  src_to_out.reserve(out_to_src.size());
  for (size_t i = 0; i < out_to_src.size(); ++i) {
    if (out_to_src[i] >= 0) {
      src_to_out.try_emplace(static_cast<size_t>(out_to_src[i]), i);
    }
  }
  if (src_to_out.size() < 2) {
    return nullptr;
  }
  std::vector<stats::FunctionalDependencyStat> out;
  out.reserve(src->size());
  for (const auto& fd : *src) {
    if (fd.determinant_cols.empty()) {
      continue;
    }
    const auto dep_it = src_to_out.find(fd.dependent_col);
    if (dep_it == src_to_out.end()) {
      continue;
    }
    stats::FunctionalDependencyStat mapped;
    mapped.dependent_col = dep_it->second;
    mapped.degree = fd.degree;
    mapped.support_rows = fd.support_rows;
    mapped.exact_full_scan = fd.exact_full_scan;
    mapped.determinant_cols.reserve(fd.determinant_cols.size());
    bool ok = true;
    for (const size_t det : fd.determinant_cols) {
      const auto det_it = src_to_out.find(det);
      if (det_it == src_to_out.end()) {
        ok = false;
        break;
      }
      mapped.determinant_cols.push_back(det_it->second);
    }
    if (!ok) {
      continue;
    }
    std::ranges::sort(mapped.determinant_cols);
    const auto dup = std::ranges::unique(mapped.determinant_cols);
    mapped.determinant_cols.erase(dup.begin(), dup.end());
    if (std::ranges::binary_search(mapped.determinant_cols,
                                   mapped.dependent_col)) {
      continue;
    }
    out.push_back(std::move(mapped));
  }
  if (out.empty()) {
    return nullptr;
  }
  return std::make_shared<const std::vector<stats::FunctionalDependencyStat>>(
      std::move(out));
}

std::shared_ptr<const RowSampleData> plan_detail::RemapRowSample(
    const RowSampleData* src, std::span<const int> out_to_src) {
  if (src == nullptr || src->Empty() || out_to_src.empty()) {
    return nullptr;
  }
  size_t max_needed = 0;
  bool has_src = false;
  RowSampleData out;
  size_t live_cols = 0;
  for (size_t i = 0; i < out_to_src.size(); ++i) {
    if (out_to_src[i] < 0) {
      out.MarkColumnElided(i);
      continue;
    }
    const auto s = static_cast<size_t>(out_to_src[i]);
    if (!has_src || s + 1 > max_needed) {
      max_needed = s + 1;
      has_src = true;
    }
    if (src->IsColumnElided(s)) {
      out.MarkColumnElided(i);
    } else {
      ++live_cols;
    }
  }
  if (live_cols == 0) {
    return nullptr;
  }
  const bool src_has_cell_trunc = src->HasAnyCellTruncated();
  const size_t src_width = src->rows.front().Count();
  for (const Row& r : src->rows) {
    if (r.Count() < max_needed ||
        (src_has_cell_trunc && r.Count() != src_width)) {
      return nullptr;
    }
  }
  out.rows.reserve(src->rows.size());
  for (size_t ri = 0; ri < src->rows.size(); ++ri) {
    const Row& r = src->rows[ri];
    std::vector<Value> vals(out_to_src.size());
    for (size_t i = 0; i < out_to_src.size(); ++i) {
      if (out_to_src[i] >= 0 && !out.IsColumnElided(i)) {
        const auto s = static_cast<size_t>(out_to_src[i]);
        if (src_has_cell_trunc && src->IsCellTruncated(ri, s, src_width)) {
          out.MarkCellTruncated(ri, i, out_to_src.size());
        } else {
          vals[i] = r[s];
        }
      }
    }
    out.rows.emplace_back(std::move(vals));
  }
  out.NormalizeMask();
  return std::make_shared<const RowSampleData>(std::move(out));
}

double plan_detail::EstimateDistinctExprs(const TableStatistics& stats,
                                          const Schema& schema,
                                          std::span<const Expression> exprs) {
  const auto rows = static_cast<double>(stats.Rows());
  if (rows <= 0.0) {
    return 0.0;
  }
  if (exprs.empty()) {
    return 1.0;
  }
  std::vector<size_t> bare_cols;
  std::vector<Expression> computed;
  std::unordered_set<std::string> seen_exprs;
  bare_cols.reserve(exprs.size());
  for (const Expression& e : exprs) {
    if (!e) {
      return rows;
    }
    if (const int off = ColOffset(e, schema); off >= 0) {
      const auto uoff = static_cast<size_t>(off);
      if (std::ranges::find(bare_cols, uoff) == bare_cols.end()) {
        bare_cols.push_back(uoff);
      }
      continue;
    }
    if (seen_exprs.insert(e->ToString()).second) {
      computed.push_back(e);
    }
  }
  if (computed.empty()) {
    return bare_cols.empty()
               ? 1.0
               : std::clamp(stats.EstimateDistinctRows(bare_cols), 1.0, rows);
  }
  std::vector<size_t> all_cols = bare_cols;
  std::vector<double> extra_ndvs;
  extra_ndvs.reserve(computed.size());
  for (const Expression& e : computed) {
    const EffectSummary eff = SummarizeEffects(e, &schema);
    if (eff.IsVolatile() || eff.has_query || eff.has_aggregate ||
        eff.has_window || eff.has_lambda) {
      return rows;
    }
    const auto touched = e->TouchedColumns();
    if (touched.empty()) {
      continue;
    }
    std::vector<size_t> touched_offs;
    touched_offs.reserve(touched.size());
    bool covered_by_bare = true;
    bool any_nullable = false;
    for (const ColumnName& cn : touched) {
      const int off = schema.Offset(cn);
      if (off < 0) {
        return rows;
      }
      const auto uoff = static_cast<size_t>(off);
      if (std::ranges::find(touched_offs, uoff) == touched_offs.end()) {
        touched_offs.push_back(uoff);
      }
      if (std::ranges::find(bare_cols, uoff) == bare_cols.end()) {
        covered_by_bare = false;
      }
      if (std::ranges::find(all_cols, uoff) == all_cols.end()) {
        all_cols.push_back(uoff);
      }
      if (uoff < stats.Columns() && stats.Column(uoff).IsMeasured()) {
        any_nullable = any_nullable || stats.Column(uoff).NullCount() > 0;
      } else if (uoff < schema.ColumnCount() &&
                 !schema.GetColumn(uoff).IsNotNull()) {
        any_nullable = true;
      }
    }
    if (covered_by_bare) {
      continue;
    }
    if (const auto ed = stats.EstimateExpressionDistinct(schema, e)) {
      extra_ndvs.push_back(std::clamp(*ed, 1.0, rows));
      continue;
    }
    const double base_ndv = stats.EstimateDistinctRows(touched_offs);
    const double cap = ExprDomainCap(e, stats, schema, any_nullable);
    extra_ndvs.push_back(std::clamp(std::min(base_ndv, cap), 1.0, rows));
  }
  if (extra_ndvs.empty()) {
    return bare_cols.empty()
               ? 1.0
               : std::clamp(stats.EstimateDistinctRows(bare_cols), 1.0, rows);
  }
  std::vector<double> terms;
  terms.reserve(extra_ndvs.size() + 1);
  if (!bare_cols.empty()) {
    terms.push_back(
        std::clamp(stats.EstimateDistinctRows(bare_cols), 1.0, rows));
  }
  for (const double d : extra_ndvs) {
    terms.push_back(d);
  }
  std::ranges::sort(terms, std::greater<double>{});
  double est = 1.0;
  double weight = 1.0;
  for (const double d : terms) {
    est *= std::pow(std::max(1.0, d), weight);
    if (!std::isfinite(est) || est >= rows) {
      est = rows;
      break;
    }
    weight *= 0.5;
  }
  const double union_cap =
      all_cols.empty() ? 1.0 : stats.EstimateDistinctRows(all_cols);
  return std::clamp(std::min(est, union_cap), 1.0, rows);
}

TableStatistics plan_detail::ProjectedStats(
    const TableStatistics& src, const Schema& src_sc,
    const std::vector<NamedExpression>& targets, const Schema& out_sc) {
  std::vector<ColumnStats> cols;
  cols.reserve(targets.size());
  std::vector<int> out_to_src(targets.size(), -1);
  for (size_t i = 0; i < targets.size(); ++i) {
    const Expression& e = targets[i].expression;
    const ValueType out_vt = i < out_sc.ColumnCount()
                                 ? out_sc.GetColumn(i).Type()
                                 : ValueType::kNull;
    if (const int off = ColOffset(e, src_sc);
        off >= 0 && static_cast<size_t>(off) < src.Columns()) {
      cols.push_back(src.Column(static_cast<size_t>(off)));
      out_to_src[i] = off;
      continue;
    }
    if (e && !ContainsParameterSlot(e)) {
      if (const ColumnStats* expr_cs = src.FindExpressionStats(src_sc, e);
          expr_cs != nullptr) {
        cols.push_back(*expr_cs);
        continue;
      }
      if (e->Type() == TypeTag::kConstantValue && src.IsMeasured()) {
        cols.push_back(DeriveConstantStats(e->AsConstantValue().GetValue(),
                                           src.Rows(), out_vt));
        continue;
      }
      if (e->Type() == TypeTag::kCastExp) {
        if (auto cs = TryDeriveCastStats(e->AsCastExpression(), src, src_sc)) {
          cols.push_back(std::move(*cs));
          continue;
        }
      }
      if (e->Type() == TypeTag::kFunctionCallExp) {
        const auto& fn = e->AsFunctionCallExpression();
        if (fn.FuncId() == ScalarFunctionId::kCoalesce ||
            fn.FuncId() == ScalarFunctionId::kIfnull) {
          if (auto cs = TryDeriveCoalesceStats(fn, src, src_sc, out_vt)) {
            cols.push_back(std::move(*cs));
            continue;
          }
        } else if (fn.FuncId() == ScalarFunctionId::kLower ||
                   fn.FuncId() == ScalarFunctionId::kUpper) {
          if (auto cs = TryDeriveCaseFoldStats(
                  fn, fn.FuncId() == ScalarFunctionId::kUpper, src, src_sc)) {
            cols.push_back(std::move(*cs));
            continue;
          }
        }
      }
      const auto touched = e->TouchedColumns();
      const int toff =
          touched.size() == 1 ? src_sc.Offset(*touched.begin()) : -1;
      if (toff >= 0 && static_cast<size_t>(toff) < src.Columns()) {
        const ValueType ctype =
            src_sc.GetColumn(static_cast<size_t>(toff)).Type();
        if (StaticResultValueType(e, src_sc) == ctype &&
            IsNullPreservingInjective(e, src_sc, toff, ctype)) {
          cols.push_back(
              src.Column(static_cast<size_t>(toff)).UntransformedPrior());
          continue;
        }
      }
    }
    cols.push_back(i < out_sc.ColumnCount() ? ColumnStats(out_vt)
                                            : ColumnStats());
  }
  TableStatistics res(out_sc);
  res.Assign(src.Rows(), std::move(cols), /*layout_generation=*/0,
             src.IsMeasured() ? std::optional<bool>(true) : std::nullopt,
             ProjectRowSample(src.RowSampleDataPtr().get(), src_sc, targets,
                              out_to_src),
             RemapFunctionalDeps(src.FunctionalDeps(), out_to_src));
  if (std::vector<IndexStats> mapped_indexes =
          RemapIndexStats(src.Indexes(), out_to_src);
      !mapped_indexes.empty()) {
    res.SetIndexStats(std::move(mapped_indexes));
  }
  // Projection preserves the population, but not the layout proof (or its
  // associated UnanalyzedDeltaUpper).
  res.SetModificationCount(src.ModificationCount());
  res.SetDeletedModificationCount(src.DeletedModificationCount());
  return res;
}

ProjectionPlan::ProjectionPlan(Plan src,
                               std::vector<NamedExpression> project_columns)
    : src_(std::move(src)),
      columns_(std::move(project_columns)),
      output_schema_(CalcSchema()),
      stats_(plan_detail::ProjectedStats(src_->GetStats(), src_->GetSchema(),
                                         columns_, output_schema_)) {}
ProjectionPlan::ProjectionPlan(Plan src,
                               const std::vector<ColumnName>& project_columns)
    : ProjectionPlan(std::move(src),
                     std::vector<NamedExpression>(project_columns.begin(),
                                                  project_columns.end())) {}

bool ExprProducesUnsigned(const Expression& e, const Schema& orig,
                          int depth = 0) {
  if (!e || depth > 16) return false;
  switch (e->Type()) {
    case TypeTag::kColumnValue: {
      const int off = orig.Offset(e->AsColumnValue().GetColumnName());
      return off >= 0 && orig.GetColumn(static_cast<size_t>(off)).IsUnsigned();
    }
    case TypeTag::kConstantValue: {
      const Value& v = e->AsConstantValue().GetValue();
      return v.type == ValueType::kInt64 && v.IsUnsigned();
    }
    case TypeTag::kCastExp: {
      const std::string t =
          AsciiToUpper(e->AsCastExpression().TargetTypeName());
      return t == "UINT8" || t == "UINT16" || t == "UINT32" || t == "UINT64";
    }
    case TypeTag::kCaseExp: {
      const auto& ce = e->AsCaseExpression();
      for (const auto& [cond, result] : ce.when_clauses_) {
        (void)cond;
        if (ExprProducesUnsigned(result, orig, depth + 1)) return true;
      }
      return ce.else_clause_ &&
             ExprProducesUnsigned(ce.else_clause_, orig, depth + 1);
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      const auto& args = fn.Args();
      switch (fn.FuncId()) {
        case ScalarFunctionId::kBitCastToUint64:
          return true;
        case ScalarFunctionId::kIf:
          return (args.size() > 1 &&
                  ExprProducesUnsigned(args[1], orig, depth + 1)) ||
                 (args.size() > 2 &&
                  ExprProducesUnsigned(args[2], orig, depth + 1));
        case ScalarFunctionId::kNullif:
        case ScalarFunctionId::kIferror:
        case ScalarFunctionId::kNulliferror:
        case ScalarFunctionId::kAbs:
        case ScalarFunctionId::kSafeNegate:
          return !args.empty() &&
                 ExprProducesUnsigned(args[0], orig, depth + 1);
        case ScalarFunctionId::kCoalesce:
        case ScalarFunctionId::kIfnull:
        case ScalarFunctionId::kGreatest:
        case ScalarFunctionId::kLeast:
        case ScalarFunctionId::kDiv:
        case ScalarFunctionId::kMod:
        case ScalarFunctionId::kSafeAdd:
        case ScalarFunctionId::kSafeSubtract:
        case ScalarFunctionId::kSafeMultiply:
        case ScalarFunctionId::kInternalBitAnd:
        case ScalarFunctionId::kInternalBitOr:
        case ScalarFunctionId::kInternalBitXor:
        case ScalarFunctionId::kInternalShiftLeft:
        case ScalarFunctionId::kInternalShiftRight:
          return std::ranges::any_of(args, [&](const Expression& a) {
            return ExprProducesUnsigned(a, orig, depth + 1);
          });
        default:
          return false;
      }
    }
    case TypeTag::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      switch (b.Op()) {
        case BinaryOperation::kAdd:
        case BinaryOperation::kSubtract:
        case BinaryOperation::kMultiply:
        case BinaryOperation::kModulo:
          return ExprProducesUnsigned(b.Left(), orig, depth + 1) &&
                 ExprProducesUnsigned(b.Right(), orig, depth + 1);
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

Schema ProjectionPlan::CalcSchema() const {
  const Schema& orig = src_->GetSchema();
  std::vector<Column> cols;
  cols.reserve(columns_.size());
  for (size_t i = 0; i < columns_.size(); ++i) {
    const auto& item = columns_[i];
    const auto& e = item.expression;
    const int off = ColOffset(e, orig);
    if (item.name.empty() && e && e->Type() == TypeTag::kColumnValue) {
      cols.push_back(off >= 0 ? orig.GetColumn(static_cast<size_t>(off))
                              : Column(e->AsColumnValue().GetColumnName()));
      continue;
    }
    Column out(item.name.empty() ? "$col" + std::to_string(i) : item.name);
    if (off >= 0) {
      out = orig.GetColumn(static_cast<size_t>(off)).Projected(out.Name());
    } else if (e) {
      const ValueType vt = StaticResultValueType(e, orig);
      out.SetType(vt);
      if (vt == ValueType::kInt64 && ExprProducesUnsigned(e, orig)) {
        out.SetUnsigned(true);
      }
      if (const Collation coll = CollationOfExpression(e, orig);
          coll != Collation::kNone) {
        out.SetCollation(static_cast<uint8_t>(coll));
      }
    }
    cols.emplace_back(std::move(out));
  }
  return {"", cols};
}

const Schema& ProjectionPlan::GetSchema() const { return output_schema_; }
size_t ProjectionPlan::AccessRowCount() const { return src_->AccessRowCount(); }
size_t ProjectionPlan::EmitRowCount() const { return src_->EmitRowCount(); }

bool ProjectionPlan::IsOrderedBy(const Exprs& expressions,
                                 const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}
namespace {

bool TranslateOrderExprs(const Exprs& expressions,
                         const std::vector<NamedExpression>& columns,
                         const Schema& output_schema, const Schema& src_schema,
                         Exprs* child_exprs) {
  const std::string_view src_rel = src_schema.Name();
  const auto eq = [&](const ColumnName& req, const ColumnName& cand, bool fb) {
    return cand.name == req.name &&
           (req.schema.empty() ||
            (!cand.schema.empty()
                 ? cand.schema == req.schema
                 : (fb && !src_rel.empty() && src_rel == req.schema)));
  };
  child_exprs->clear();
  child_exprs->reserve(expressions.size());
  for (const Expression& expr : expressions) {
    if (!expr) {
      return false;
    }
    if (expr->Type() != TypeTag::kColumnValue) {
      // A non-column expression (e.g. a field path or arithmetic expression)
      // remains ordered by the same key through this projection as long as
      // none of its touched columns are redefined by a non-identity alias.
      const auto touched = expr->TouchedColumns();
      const bool shadowed_expr =
          std::ranges::any_of(touched, [&](const ColumnName& tc) {
            for (size_t i = 0; i < columns.size(); ++i) {
              const ColumnName& out_n = output_schema.GetColumn(i).Name();
              if (!eq(tc, out_n, columns[i].name.empty())) {
                continue;
              }
              const Expression& ce = columns[i].expression;
              if (!ce || ce->Type() != TypeTag::kColumnValue ||
                  !eq(tc, ce->AsColumnValue().GetColumnName(), true)) {
                return true;
              }
            }
            return false;
          });
      if (shadowed_expr) {
        return false;
      }
      child_exprs->push_back(expr);
      continue;
    }
    const ColumnName& req = expr->AsColumnValue().GetColumnName();
    Expression translated = expr;
    bool matched = false, shadowed = false;
    const auto rec = [&](const ColumnName& c, bool fb, const Expression& t) {
      if (eq(req, c, fb)) {
        if (matched) {
          return false;
        }
        matched = true;
        translated = t;
      }
      return true;
    };
    for (size_t i = 0; i < columns.size(); ++i) {
      const ColumnName& out_n = output_schema.GetColumn(i).Name();
      shadowed = shadowed || out_n.name == req.name;
      if (!rec(out_n, columns[i].name.empty(), columns[i].expression)) {
        return false;
      }
    }
    if (!matched && !std::ranges::all_of(columns, [&](const auto& c) {
          const auto& e = c.expression;
          return !e || e->Type() != TypeTag::kColumnValue ||
                 rec(e->AsColumnValue().GetColumnName(), true, e);
        })) {
      return false;
    }
    if (!matched && (shadowed || src_schema.Offset(req) < 0)) {
      return false;
    }
    child_exprs->push_back(std::move(translated));
  }
  return true;
}

}  // namespace

bool ProjectionPlan::IsOrderedBy(const Exprs& expressions,
                                 const Bools& ascending,
                                 const OptBools& nulls_first) const {
  if (expressions.size() != ascending.size() ||
      (!nulls_first.empty() && nulls_first.size() != expressions.size())) {
    return false;
  }
  Exprs child_exprs;
  if (!TranslateOrderExprs(expressions, columns_, output_schema_,
                           src_->GetSchema(), &child_exprs)) {
    return false;
  }
  return nulls_first.empty()
             ? src_->IsOrderedBy(child_exprs, ascending)
             : src_->IsOrderedBy(child_exprs, ascending, nulls_first);
}

size_t ProjectionPlan::PinnedOrderSkip(const Exprs& expressions) const {
  Exprs child_exprs;
  if (!TranslateOrderExprs(expressions, columns_, output_schema_,
                           src_->GetSchema(), &child_exprs)) {
    return 0;
  }
  return src_->PinnedOrderSkip(child_exprs);
}

void ProjectionPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(std::max(indent, 0))) << "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    o << (i > 0 ? ", " : "") << columns_[i];
  }
  o << "} (estimated rows: " << EmitRowCount() << ")\n";
  DumpChild(o, *src_, indent + 2);
}
std::string ProjectionPlan::ToString() const {
  std::string s = "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    s += (i > 0 ? ", " : "") + columns_[i].name;
  }
  return s + "} (estimated rows: " + std::to_string(EmitRowCount()) + ")";
}

bool ProjectionPlan::ContainsParameterSlots() const {
  return src_->ContainsParameterSlots() ||
         std::ranges::any_of(columns_, [](const auto& c) {
           return ContainsParameterSlot(c.expression);
         });
}
bool ProjectionPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                           size_t* cursor, Exprs* slots) {
  const auto collect = [&](auto& c) {
    return CollectParameterSlots(&c.expression, slots);
  };
  return std::ranges::all_of(columns_, collect) &&
         src_->InstallParameterSlots(parameters, cursor, slots);
}

}  // namespace tinylamb
