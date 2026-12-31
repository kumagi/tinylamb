/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/aggregation_plan.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <ostream>
#include <string>
#include <utility>

#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/output_statistics.hpp"
#include "type/collation.hpp"
#include "type/numeric.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;

ValueType ExprValueType(const Expression& expr, const Schema& input,
                        ValueType fallback) {
  static constexpr auto kMap = std::to_array<std::pair<TypeTag, ValueType>>({
      {TypeTag::kInteger, ValueType::kInt64},
      {TypeTag::kBigInt, ValueType::kInt64},
      {TypeTag::kDouble, ValueType::kDouble},
      {TypeTag::kNumeric, ValueType::kNumeric},
      {TypeTag::kVarChar, ValueType::kVarChar},
      {TypeTag::kBytes, ValueType::kBytes},
      {TypeTag::kDate, ValueType::kDate},
      {TypeTag::kTimestamp, ValueType::kTimestamp},
      {TypeTag::kDatetime, ValueType::kDatetime},
      {TypeTag::kTime, ValueType::kTime},
      {TypeTag::kInterval, ValueType::kInterval},
      {TypeTag::kArray, ValueType::kArray},
  });
  try {
    const TypeTag tag = expr->ResultType(input).GetType();
    for (const auto& [k, v] : kMap) {
      if (k == tag) {
        return v;
      }
    }
  } catch (...) {
    return fallback;
  }
  return fallback;
}

ValueType KeyValueType(const Expression& expr, const Schema& input) {
  if (!expr) {
    return ValueType::kNull;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const int off = input.Offset(expr->AsColumnValue().GetColumnName());
    if (off >= 0 && std::cmp_less(off, input.ColumnCount())) {
      return input.GetColumn(static_cast<size_t>(off)).Type();
    }
  }
  return ExprValueType(expr, input, ValueType::kVarChar);
}

bool SameOrderKey(const Expression& key, const Expression& req,
                  const Schema& out_sc, size_t slot) {
  if (req->Type() != TypeTag::kColumnValue) {
    return key == req ||
           (key->ToString() == req->ToString() &&
            CollationOfExpression(key) == CollationOfExpression(req));
  }
  const ColumnName& col = req->AsColumnValue().GetColumnName();
  const int res = out_sc.Offset(col);
  if (res < 0 || std::cmp_not_equal(res, slot)) {
    return false;
  }
  if (col.schema.empty()) {
    for (size_t i = 0; i < out_sc.ColumnCount(); ++i) {
      if (i != slot &&
          IdentifierEquals(out_sc.GetColumn(i).Name().name, col.name)) {
        return false;
      }
    }
  }
  return true;
}

bool DeliversAscendingNullsFirst(const std::vector<NamedExpression>& keys,
                                 const Schema& out_sc, const Exprs& exprs,
                                 const Bools& asc, const OptBools* nf) {
  if (keys.empty() || exprs.empty() || exprs.size() > keys.size() ||
      asc.size() != exprs.size()) {
    return false;
  }
  for (size_t i = 0; i < exprs.size(); ++i) {
    if ((nf != nullptr && i < nf->size() && !(*nf)[i].value_or(true)) ||
        !asc[i] || !keys[i].expression || !exprs[i] ||
        !SameOrderKey(keys[i].expression, exprs[i], out_sc, i)) {
      return false;
    }
  }
  return true;
}

constexpr double kI64MinD = -9223372036854775808.0;  // exact -2^63
constexpr double kI64MaxD = 9223372036854774784.0;   // largest double < 2^63

size_t ClampToSize(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(v));
}

int64_t ClampToInt64(double v) noexcept {
  if (std::isnan(v)) {
    return 0;
  }
  if (v <= kI64MinD) {
    return std::numeric_limits<int64_t>::min();
  }
  if (v >= kI64MaxD) {
    return std::numeric_limits<int64_t>::max();
  }
  return static_cast<int64_t>(v);
}

bool IsDoubleNaN(const Value& v) noexcept {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

bool IsComposite(ValueType t) noexcept {
  return t == ValueType::kArray || t == ValueType::kStruct;
}

std::optional<double> NumericValueToDouble(const Value& v) noexcept {
  if (v.IsNull()) {
    return std::nullopt;
  }
  double d = 0.0;
  switch (v.type) {
    case ValueType::kInt64:
      d = v.IsUnsigned()
              ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
              : static_cast<double>(v.value.int_value);
      break;
    case ValueType::kDouble:
      d = v.value.double_value;
      break;
    case ValueType::kNumeric:
      d = v.AsNumeric().ToDouble();
      break;
    default:
      return std::nullopt;
  }
  return std::isfinite(d) ? std::optional<double>(d) : std::nullopt;
}

std::optional<Value> DoubleToNumericValue(ValueType vt, double x) {
  if (!std::isfinite(x)) {
    return std::nullopt;
  }
  switch (vt) {
    case ValueType::kInt64:
      return Value(ClampToInt64(std::nearbyint(x)));
    case ValueType::kDouble:
      return Value(x == 0.0 ? 0.0 : x);
    case ValueType::kNumeric: {
      auto n = Numeric128::FromDouble(x == 0.0 ? 0.0 : x);
      if (!n.HasValue()) {
        return std::nullopt;
      }
      return Value::Numeric(n.MoveValue());
    }
    default:
      return std::nullopt;
  }
}

ColumnStats MakeSingleValueStats(ValueType vt, Value v, size_t nn,
                                 size_t null_cnt, double avg_w = 0.0,
                                 uint8_t coll = 0) {
  if (nn == 0) {
    return ColumnStats::FromRawParts(vt, 0, null_cnt, 0, {}, {}, {}, {}, 0.0,
                                     0.0, 0.0, avg_w, coll,
                                     /*norms_exact_upper=*/false,
                                     /*is_measured=*/true);
  }
  if (v.type == ValueType::kDouble && v.value.double_value == 0.0) {
    v = Value(0.0);
  }
  std::vector<ValueFrequency> lo{ValueFrequency{v, nn, false}};
  std::vector<ValueFrequency> hi{ValueFrequency{v, nn, false}};
  std::vector<ValueFrequency> mcv{ValueFrequency{std::move(v), nn, false}};
  return ColumnStats::FromRawParts(vt, nn, null_cnt, 1, {}, std::move(lo),
                                   std::move(hi), std::move(mcv), 0.0, 0.0, 0.0,
                                   avg_w, coll, /*norms_exact_upper=*/false,
                                   /*is_measured=*/true);
}

std::vector<ValueFrequency> SyntheticBounds(
    const std::vector<ValueFrequency>& src) {
  std::vector<ValueFrequency> out;
  out.reserve(src.size());
  for (ValueFrequency vf : src) {
    vf.count = 0;
    out.push_back(std::move(vf));
  }
  return out;
}

void ScaleKeyDistMulti(const ColumnStats& cs, size_t nn_cnt,
                       std::vector<ValueFrequency>* out_mcv,
                       std::vector<HistogramBucket>* out_hist) {
  if (nn_cnt == 0 || cs.NonNullCount() == 0) {
    return;
  }
  const double scale =
      cs.DistScale() *
      (static_cast<double>(nn_cnt) / static_cast<double>(cs.NonNullCount()));
  if (!(scale > 0.0) || !std::isfinite(scale)) {
    return;
  }
  size_t used = 0;
  out_mcv->reserve(cs.MostCommonValues().size());
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (used >= nn_cnt) {
      break;
    }
    const size_t c = std::min(
        nn_cnt - used, ClampToSize(static_cast<double>(vf.count) * scale));
    if (c == 0) {
      continue;
    }
    out_mcv->push_back(ValueFrequency{vf.value, c, vf.truncated});
    used += c;
  }
  out_hist->reserve(cs.Histogram().size());
  for (const HistogramBucket& b : cs.Histogram()) {
    if (used >= nn_cnt) {
      break;
    }
    const size_t c = std::min(
        nn_cnt - used, ClampToSize(static_cast<double>(b.count) * scale));
    if (c == 0) {
      continue;
    }
    const bool singleton = b.distinct == 1 && !b.lower_truncated &&
                           !b.upper_truncated && b.lower_repeat == b.count &&
                           b.repeat_count == b.count;
    const size_t rep =
        singleton
            ? c
            : std::min(
                  c, ClampToSize(static_cast<double>(b.repeat_count) * scale));
    const size_t lo_rep =
        singleton
            ? c
            : std::min(
                  c - rep,
                  ClampToSize(static_cast<double>(b.lower_repeat) * scale));
    const size_t ndv =
        b.distinct == 0 ? 1 : std::clamp<size_t>(b.distinct, 1, c);
    out_hist->push_back(HistogramBucket{b.lower, b.upper, c, ndv, rep, lo_rep,
                                        b.lower_inclusive, b.upper_inclusive,
                                        b.lower_truncated, b.upper_truncated});
    used += c;
  }
}

void ScaleKeyDistSingle(const ColumnStats& cs, size_t nn_cnt,
                        std::vector<ValueFrequency>* out_mcv,
                        std::vector<HistogramBucket>* out_hist) {
  if (nn_cnt == 0) {
    return;
  }
  out_mcv->reserve(std::min(nn_cnt, cs.MostCommonValues().size()));
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (out_mcv->size() >= nn_cnt) {
      break;
    }
    if (vf.count == 0 || vf.truncated) {
      continue;
    }
    out_mcv->push_back(ValueFrequency{vf.value, 1, false});
  }
  const size_t rem_nn = nn_cnt - out_mcv->size();
  if (rem_nn == 0 || cs.Histogram().empty()) {
    return;
  }
  double sum_ndv = 0.0;
  for (const HistogramBucket& b : cs.Histogram()) {
    if (b.count > 0) {
      sum_ndv += static_cast<double>(std::max<size_t>(1, b.distinct));
    }
  }
  if (!(sum_ndv > 0.0)) {
    return;
  }
  const double scale = static_cast<double>(rem_nn) / sum_ndv;
  size_t used = 0;
  out_hist->reserve(cs.Histogram().size());
  for (const HistogramBucket& b : cs.Histogram()) {
    if (b.count == 0 || used >= rem_nn) {
      continue;
    }
    const double bd = static_cast<double>(std::max<size_t>(1, b.distinct));
    const size_t c = std::min(rem_nn - used, ClampToSize(bd * scale));
    if (c == 0) {
      continue;
    }
    out_hist->push_back(HistogramBucket{b.lower, b.upper, c, c, 1});
    used += c;
  }
  if (used < rem_nn && !out_hist->empty()) {
    const size_t extra = rem_nn - used;
    out_hist->back().count += extra;
    out_hist->back().distinct += extra;
  }
}

struct GroupSizeDist {
  double k_min{1.0};
  double k_avg{1.0};
  double k_max{1.0};
  double var_k{0.0};
};

// `single_key_col` counts describe the `analyzed_rows` seen by ANALYZE, whereas
// `live_rows` also reflects later DML; rescale so every size is in live rows.
GroupSizeDist ComputeGroupSizeDist(size_t live_rows, size_t analyzed_rows,
                                   size_t out_rows, bool is_scalar,
                                   const ColumnStats* single_key_col) {
  const auto n = static_cast<double>(live_rows);
  const auto g = static_cast<double>(std::max<size_t>(1, out_rows));
  if (is_scalar || out_rows <= 1) {
    return GroupSizeDist{.k_min = n, .k_avg = n, .k_max = n, .var_k = 0.0};
  }
  const double k_avg = std::max(1.0, n / g);
  double k_max = std::max(1.0, n - (g - 1.0));
  double var_k = k_avg * (1.0 - (1.0 / g));
  if (single_key_col != nullptr && !single_key_col->Unmeasured()) {
    const double scale =
        analyzed_rows > 0 ? n / static_cast<double>(analyzed_rows) : 1.0;
    const double ds = single_key_col->DistScale() * scale;
    // Deletes cannot enlarge a group, so the analyzed maximum still bounds it;
    // inserts can put any number of rows into one group.
    if (live_rows <= analyzed_rows && single_key_col->NormsExactUpper() &&
        single_key_col->DegreeLinfNorm() > 0.0) {
      k_max = std::min(
          k_max, std::max(single_key_col->DegreeLinfNorm(),
                          static_cast<double>(single_key_col->NullCount())));
    }
    double heavy_groups = 0.0;
    double heavy_rows = 0.0;
    double sq_sum = 0.0;
    const auto add_heavy = [&](double sz) {
      if (sz <= 0.0 || heavy_groups >= g || heavy_rows >= n) {
        return;
      }
      const double clamped = std::min(sz, n - heavy_rows);
      heavy_groups += 1.0;
      heavy_rows += clamped;
      const double diff = clamped - k_avg;
      sq_sum += diff * diff;
    };
    if (single_key_col->NullCount() > 0) {
      add_heavy(static_cast<double>(single_key_col->NullCount()) * scale);
    }
    for (const ValueFrequency& vf : single_key_col->MostCommonValues()) {
      if (vf.count > 0 && !vf.truncated) {
        add_heavy(static_cast<double>(vf.count) * ds);
      }
    }
    if (heavy_groups > 0.0) {
      const double g_rem = std::max(0.0, g - heavy_groups);
      const double n_rem = std::max(0.0, n - heavy_rows);
      if (g_rem > 0.0) {
        const double avg_rem = n_rem / g_rem;
        const double var_rem =
            g_rem > 1.0 ? avg_rem * (1.0 - (1.0 / g_rem)) : 0.0;
        const double diff = avg_rem - k_avg;
        sq_sum += g_rem * ((diff * diff) + var_rem);
      }
      var_k = std::max(0.0, sq_sum / g);
    }
  }
  k_max = std::max(k_max, k_avg);
  return GroupSizeDist{.k_min = 1.0,
                       .k_avg = k_avg,
                       .k_max = k_max,
                       .var_k = std::isfinite(var_k) ? var_k : 0.0};
}

// Order-statistic distribution for MIN (1 - (1 - F)^k) and MAX (F^k) over any
// comparable scalar type, preserving strict MCV/histogram disjointness.
ColumnStats DeriveOrderStatStats(const ColumnStats& cs, bool is_max,
                                 size_t nn_groups, size_t null_groups,
                                 double k_eff, ValueType vt, bool is_scalar) {
  const double avg_w = cs.AvgWidthBytes();
  const uint8_t coll_id = cs.CollationId();
  if (nn_groups == 0) {
    return ColumnStats::FromRawParts(vt, 0, null_groups, 0, {}, {}, {}, {}, 0.0,
                                     0.0, 0.0, avg_w, coll_id, false, true);
  }
  if (is_scalar) {
    const auto& src = is_max ? cs.HighestValues() : cs.LowestValues();
    if (!src.empty()) {
      const ValueFrequency& vf = is_max ? src.back() : src.front();
      if (!vf.truncated && !vf.value.IsNull() && !IsDoubleNaN(vf.value)) {
        return MakeSingleValueStats(vt, vf.value, nn_groups, null_groups, avg_w,
                                    coll_id);
      }
    }
  }
  const Collation coll = CollationOf(coll_id);
  const double ds = cs.DistScale();
  const double k = std::max(1.0, k_eff);
  const auto g_cdf = [&](double f) -> double {
    f = std::clamp(f, 0.0, 1.0);
    if (f <= 0.0) {
      return 0.0;
    }
    if (f >= 1.0) {
      return 1.0;
    }
    return is_max ? std::pow(f, k) : -std::expm1(k * std::log1p(-f));
  };

  struct WeightedMcv {
    const ValueFrequency* vf;
    double mass;
  };
  std::vector<WeightedMcv> mcvs;
  mcvs.reserve(cs.MostCommonValues().size());
  double total = 0.0;
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (vf.count == 0 || vf.truncated || vf.value.IsNull() ||
        IsDoubleNaN(vf.value)) {
      continue;
    }
    const double m = static_cast<double>(vf.count) * ds;
    if (m > 0.0 && std::isfinite(m)) {
      mcvs.push_back(WeightedMcv{&vf, m});
      total += m;
    }
  }
  std::ranges::sort(mcvs, [&](const WeightedMcv& a, const WeightedMcv& b) {
    return CompareUnderCollation(a.vf->value, b.vf->value, coll) < 0;
  });
  std::vector<const HistogramBucket*> buckets;
  buckets.reserve(cs.Histogram().size());
  for (const HistogramBucket& b : cs.Histogram()) {
    if (b.count == 0 || IsDoubleNaN(b.lower) || IsDoubleNaN(b.upper)) {
      continue;
    }
    const double m = static_cast<double>(b.count) * ds;
    if (m > 0.0 && std::isfinite(m)) {
      buckets.push_back(&b);
      total += m;
    }
  }

  std::vector<ValueFrequency> out_mcv;
  std::vector<HistogramBucket> out_hist;
  if (total > 0.0 && std::isfinite(total)) {
    std::vector<std::pair<const ValueFrequency*, double>> mcv_w;
    std::vector<std::pair<const HistogramBucket*, double>> hist_w;
    mcv_w.reserve(mcvs.size());
    hist_w.reserve(buckets.size());
    double cum = 0.0;
    size_t mi = 0;
    const auto consume_mcv = [&](const WeightedMcv& wm) {
      const double f0 = cum / total;
      cum += wm.mass;
      const double f1 = cum / total;
      mcv_w.emplace_back(wm.vf, std::max(0.0, g_cdf(f1) - g_cdf(f0)));
    };
    const double nn_d = std::max(total, static_cast<double>(cs.NonNullCount()));
    for (const HistogramBucket* b : buckets) {
      while (mi < mcvs.size() &&
             CompareUnderCollation(mcvs[mi].vf->value, b->lower, coll) < 0) {
        consume_mcv(mcvs[mi++]);
      }
      const double f_start = cum / total;
      const size_t m_begin = mi;
      double in_m_mass = 0.0;
      while (mi < mcvs.size() &&
             CompareUnderCollation(mcvs[mi].vf->value, b->upper, coll) <= 0) {
        in_m_mass += mcvs[mi].mass;
        ++mi;
      }
      const double b_mass = static_cast<double>(b->count) * ds;
      cum += b_mass + in_m_mass;
      const double f_end = std::min(1.0, cum / total);
      const double w_tot = std::max(0.0, g_cdf(f_end) - g_cdf(f_start));
      double cur_f = f_start;
      double w_m_sum = 0.0;
      for (size_t j = m_begin; j < mi; ++j) {
        const double raw_lt =
            cs.EstimateRange(std::nullopt, false, mcvs[j].vf->value, false) /
            nn_d;
        const double fm0 = std::clamp(raw_lt, cur_f, f_end);
        const double fm1 = std::clamp(fm0 + (mcvs[j].mass / total), fm0, f_end);
        const double wm = std::max(0.0, g_cdf(fm1) - g_cdf(fm0));
        mcv_w.emplace_back(mcvs[j].vf, wm);
        w_m_sum += wm;
        cur_f = fm1;
      }
      hist_w.emplace_back(b, std::max(0.0, w_tot - w_m_sum));
    }
    while (mi < mcvs.size()) {
      consume_mcv(mcvs[mi++]);
    }

    size_t used = 0;
    const auto g_d = static_cast<double>(nn_groups);
    for (const auto& [vf, w] : mcv_w) {
      if (used >= nn_groups) {
        break;
      }
      const size_t c = std::min(nn_groups - used, ClampToSize(w * g_d));
      if (c > 0) {
        out_mcv.push_back(ValueFrequency{vf->value, c, false});
        used += c;
      }
    }
    std::ranges::stable_sort(
        out_mcv, [](const ValueFrequency& a, const ValueFrequency& b) {
          return a.count > b.count;
        });
    for (const auto& [b, w] : hist_w) {
      if (used >= nn_groups) {
        break;
      }
      const size_t c = std::min(nn_groups - used, ClampToSize(w * g_d));
      if (c == 0) {
        continue;
      }
      const size_t ndv =
          b->distinct == 0 ? 1 : std::clamp<size_t>(b->distinct, 1, c);
      const size_t rep = std::max<size_t>(1, c / ndv);
      out_hist.push_back(HistogramBucket{b->lower, b->upper, c, ndv, rep});
      used += c;
    }
    if (used < nn_groups) {
      const size_t rem = nn_groups - used;
      if (!out_hist.empty()) {
        HistogramBucket& target = is_max ? out_hist.back() : out_hist.front();
        target.count += rem;
        target.repeat_count =
            std::max<size_t>(1, target.count / target.distinct);
      } else if (!out_mcv.empty()) {
        out_mcv.front().count += rem;
      }
    }
  }

  const size_t ndv =
      std::clamp<size_t>(std::min(cs.Distinct(), nn_groups),
                         std::max<size_t>(1, out_mcv.size()), nn_groups);
  return ColumnStats::FromRawParts(
      vt, nn_groups, null_groups, ndv, std::move(out_hist),
      SyntheticBounds(cs.LowestValues()), SyntheticBounds(cs.HighestValues()),
      std::move(out_mcv), 0.0, 0.0, 0.0, avg_w, coll_id,
      /*norms_exact_upper=*/false, /*is_measured=*/true,
      /*is_non_decreasing=*/false, /*base_domain_ndv=*/0, nullptr,
      cs.HasTruncatedValues());
}

std::optional<ColumnStats> TryDeriveAggregateStats(
    const Expression& expr, const Column& out_col,
    const TableStatistics& in_stats, const Schema& in_sc, bool is_scalar,
    size_t out_rows, const GroupSizeDist& gsd) {
  if (!in_stats.IsMeasured() || out_rows == 0 || !expr ||
      expr->Type() != TypeTag::kAggregateExp) {
    return std::nullopt;
  }
  const auto& ae = expr->AsAggregateExpression();
  if (ae.GetPartialMode() != PartialAggMode::kNone || ae.HasWhereFilter() ||
      ae.HasInnerGroupBy() || ae.NeedsGroupContext()) {
    return std::nullopt;
  }
  const ValueType vt = out_col.Type();
  const AggregationType at = ae.GetType();
  if (in_stats.LiveRows() == 0) {
    if (!is_scalar || out_rows != 1) {
      return std::nullopt;
    }
    if (at == AggregationType::kCount || at == AggregationType::kCountIf) {
      return MakeSingleValueStats(ValueType::kInt64, Value(int64_t{0}), 1, 0,
                                  8.0);
    }
    return ColumnStats::FromRawParts(vt, 0, 1, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0,
                                     0.0, out_col.GetCollation(), false, true);
  }

  const bool is_count_star =
      at == AggregationType::kCount && !ae.Distinct() &&
      (!ae.Child() ||
       (ae.Child()->Type() == TypeTag::kColumnValue &&
        ae.Child()->AsColumnValue().GetColumnName().name == "*") ||
       (ae.Child()->Type() == TypeTag::kConstantValue &&
        !ContainsParameterSlot(ae.Child()) &&
        !ae.Child()->AsConstantValue().GetValue().IsNull()));
  if (is_count_star) {
    return plan_detail::MakeBoundedNormalStats(ValueType::kInt64, out_rows, 0,
                                               gsd.k_avg, gsd.var_k, gsd.k_min,
                                               gsd.k_max, out_rows);
  }

  // An empty ANALYZE followed by inserts tells us group sizes but nothing
  // about the distribution (including nullability) of any argument.
  if (in_stats.Rows() == 0 || !ae.Child() ||
      ae.Child()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const int off = in_sc.Offset(ae.Child()->AsColumnValue().GetColumnName());
  if (off < 0 || !std::cmp_less(off, in_stats.Columns())) {
    return std::nullopt;
  }
  const ColumnStats& arg_cs = in_stats.Column(static_cast<size_t>(off));
  if (arg_cs.Unmeasured()) {
    return std::nullopt;
  }
  const Column& arg_col = in_sc.GetColumn(static_cast<size_t>(off));
  const double arg_nn = static_cast<double>(arg_cs.NonNullCount());
  const double arg_tot = arg_nn + static_cast<double>(arg_cs.NullCount());
  const double p_nn =
      arg_tot > 0.0 ? std::clamp(arg_nn / arg_tot, 0.0, 1.0) : 0.0;
  // Non-null arguments in the live input, the unit `gsd` is expressed in.
  const auto live_rows = static_cast<double>(in_stats.LiveRows());
  const double live_arg_nn = live_rows == arg_tot ? arg_nn : live_rows * p_nn;
  const double k_nn_avg = gsd.k_avg * p_nn;
  const double var_k_nn =
      (is_scalar || out_rows <= 1)
          ? 0.0
          : ((gsd.var_k * p_nn * p_nn) + (gsd.k_avg * p_nn * (1.0 - p_nn)));

  if (at == AggregationType::kCount) {
    if (arg_cs.NonNullCount() == 0) {
      return MakeSingleValueStats(ValueType::kInt64, Value(int64_t{0}),
                                  out_rows, 0, 8.0);
    }
    if (!ae.Distinct()) {
      const double lo =
          is_scalar ? live_arg_nn : (p_nn >= 1.0 ? gsd.k_min : 0.0);
      const double hi =
          is_scalar ? live_arg_nn : std::min(gsd.k_max, live_arg_nn);
      const double mu = is_scalar ? live_arg_nn : k_nn_avg;
      return plan_detail::MakeBoundedNormalStats(
          ValueType::kInt64, out_rows, 0, mu, var_k_nn, lo, hi, out_rows);
    }
    auto d = static_cast<double>(arg_cs.Distinct());
    if (d <= 0.0) {
      return MakeSingleValueStats(ValueType::kInt64, Value(int64_t{0}),
                                  out_rows, 0, 8.0);
    }
    if (live_arg_nn < arg_nn) {
      // Expected values that keep at least one of their arg_nn / d rows.
      const double lost = 1.0 - (live_arg_nn / arg_nn);
      d *= 1.0 - std::pow(lost, std::max(1.0, arg_nn / d));
      d = std::max(1.0, std::nearbyint(std::min(d, live_arg_nn)));
    }
    if (is_scalar || out_rows == 1) {
      return MakeSingleValueStats(ValueType::kInt64, Value(ClampToInt64(d)),
                                  out_rows, 0, 8.0);
    }
    // Cardenas/Yao expected distinct values per group of size k_nn_avg.
    const double mu_d =
        d <= 1.0 ? (k_nn_avg > 0.0 ? 1.0 : 0.0)
                 : d * (-std::expm1(k_nn_avg * std::log1p(-1.0 / d)));
    const double hi = std::min({d, gsd.k_max, live_arg_nn});
    const double lo = std::min(hi, p_nn >= 1.0 ? 1.0 : 0.0);
    const double miss = std::clamp(1.0 - (mu_d / d), 0.0, 1.0);
    const double var_d = (mu_d * miss) + (var_k_nn * miss * miss);
    return plan_detail::MakeBoundedNormalStats(ValueType::kInt64, out_rows, 0,
                                               mu_d, var_d, lo, hi, out_rows);
  }

  size_t null_groups = 0;
  if (arg_cs.NonNullCount() == 0) {
    null_groups = out_rows;
  } else if (!is_scalar && out_rows > 1 && p_nn < 1.0) {
    const double p_all_null = std::pow(1.0 - p_nn, std::max(1.0, gsd.k_avg));
    null_groups = std::min(
        out_rows - 1, ClampToSize(static_cast<double>(out_rows) * p_all_null));
  }
  const size_t nn_groups = out_rows - null_groups;
  const double k_hi = std::max(1.0, std::min(gsd.k_max, live_arg_nn));
  const double k_eff =
      nn_groups > 0
          ? std::clamp(live_arg_nn / static_cast<double>(nn_groups), 1.0, k_hi)
          : 1.0;

  if (at == AggregationType::kMin || at == AggregationType::kMax) {
    if (IsComposite(vt) || vt == ValueType::kNull || arg_cs.Type() != vt) {
      return std::nullopt;
    }
    return DeriveOrderStatStats(arg_cs, at == AggregationType::kMax, nn_groups,
                                null_groups, k_eff, vt,
                                is_scalar || out_rows == 1);
  }

  if (at == AggregationType::kAnyValue) {
    if (arg_cs.Type() != vt || vt == ValueType::kNull) {
      return std::nullopt;
    }
    if (nn_groups == 0) {
      return ColumnStats::FromRawParts(vt, 0, null_groups, 0, {}, {}, {}, {},
                                       0.0, 0.0, 0.0, arg_cs.AvgWidthBytes(),
                                       arg_cs.CollationId(), false, true);
    }
    std::vector<ValueFrequency> mcv;
    std::vector<HistogramBucket> hist;
    ScaleKeyDistMulti(arg_cs, nn_groups, &mcv, &hist);
    const size_t ndv =
        std::clamp<size_t>(std::min(arg_cs.Distinct(), nn_groups),
                           std::max<size_t>(1, mcv.size()), nn_groups);
    return ColumnStats::FromRawParts(
        vt, nn_groups, null_groups, ndv, std::move(hist),
        SyntheticBounds(arg_cs.LowestValues()),
        SyntheticBounds(arg_cs.HighestValues()), std::move(mcv), 0.0, 0.0, 0.0,
        arg_cs.AvgWidthBytes(), arg_cs.CollationId(), false, true, false, 0,
        nullptr, arg_cs.HasTruncatedValues());
  }

  if ((at == AggregationType::kSum || at == AggregationType::kAvg) &&
      !ae.Distinct()) {
    const bool valid_vt =
        at == AggregationType::kSum
            ? ((vt == ValueType::kInt64 && !out_col.IsUnsigned() &&
                !arg_col.IsUnsigned()) ||
               vt == ValueType::kDouble || vt == ValueType::kNumeric)
            : (vt == ValueType::kDouble || vt == ValueType::kNumeric);
    if (!valid_vt) {
      return std::nullopt;
    }
    if (nn_groups == 0) {
      return ColumnStats::FromRawParts(vt, 0, null_groups, 0, {}, {}, {}, {},
                                       0.0, 0.0, 0.0, 0.0, 0, false, true);
    }
    const auto mom = plan_detail::ExtractNumericMoments(arg_cs);
    if (!mom.has_value()) {
      return std::nullopt;
    }
    if (at == AggregationType::kAvg) {
      const double var_a =
          (is_scalar || out_rows == 1) ? 0.0 : (mom->variance / k_eff);
      ColumnStats res = plan_detail::MakeBoundedNormalStats(
          vt, nn_groups, null_groups, mom->mean, var_a, mom->min_value,
          mom->max_value, nn_groups);
      return res.IsMeasured() ? std::optional<ColumnStats>(std::move(res))
                              : std::nullopt;
    }
    const double mean_s = k_eff * mom->mean;
    const double var_s =
        (is_scalar || out_rows == 1)
            ? 0.0
            : ((k_eff * mom->variance) + (var_k_nn * mom->mean * mom->mean));
    const double k_lo = (is_scalar || out_rows == 1) ? k_hi : 1.0;
    const double lo_s =
        std::min({k_lo * mom->min_value, k_hi * mom->min_value,
                  k_lo * mom->max_value, k_hi * mom->max_value});
    const double hi_s =
        std::max({k_lo * mom->min_value, k_hi * mom->min_value,
                  k_lo * mom->max_value, k_hi * mom->max_value});
    ColumnStats res = plan_detail::MakeBoundedNormalStats(
        vt, nn_groups, null_groups, mean_s, var_s, lo_s, hi_s, nn_groups);
    return res.IsMeasured() ? std::optional<ColumnStats>(std::move(res))
                            : std::nullopt;
  }

  return std::nullopt;
}

}  // namespace

AggregationPlan::AggregationPlan(Plan child,
                                 std::vector<NamedExpression> aggregates,
                                 AggregationStrategy strategy)
    : AggregationPlan(std::move(child),
                      AggregatePayload{.aggregates = std::move(aggregates)},
                      strategy) {}

AggregationPlan::AggregationPlan(Plan child, AggregatePayload payload,
                                 AggregationStrategy strategy)
    : child_(std::move(child)),
      group_keys_(std::move(payload.group_keys)),
      aggregates_(std::move(payload.aggregates)),
      having_(std::move(payload.having)),
      strategy_(strategy),
      memory_(payload.memory),
      estimated_groups_(payload.estimated_groups),
      schema_(GenerateSchema()),
      output_stats_(GenerateOutputStats()) {}

const Schema& AggregationPlan::GetSchema() const { return schema_; }
const Table* AggregationPlan::ScanSource() const {
  return child_->ScanSource();
}
const TableStatistics& AggregationPlan::GetStats() const {
  return output_stats_;
}
size_t AggregationPlan::AccessRowCount() const {
  return child_->AccessRowCount();
}
size_t AggregationPlan::EmitRowCount() const { return output_stats_.Rows(); }

TableStatistics AggregationPlan::GenerateOutputStats() const {
  const size_t in_rows = child_->EmitRowCount();
  size_t rows = 0;
  if (estimated_groups_ > 0.0) {
    const double cap = in_rows == 0 ? estimated_groups_
                                    : std::min(estimated_groups_,
                                               static_cast<double>(in_rows));
    constexpr auto kMax =
        static_cast<double>(std::numeric_limits<size_t>::max());
    rows = (!std::isfinite(cap) || cap >= kMax)
               ? std::numeric_limits<size_t>::max()
               : static_cast<size_t>(cap);
  }
  const size_t out_rows = (rows == 0 && group_keys_.empty()) ? 1 : rows;
  TableStatistics grouped =
      plan_detail::GroupedStats(child_->GetStats(), child_->GetSchema(),
                                group_keys_, schema_, out_rows, aggregates_);
  if (having_ != nullptr && grouped.Rows() > 0) {
    grouped = grouped.Filter(schema_, having_);
  }
  return grouped;
}

ColumnStats plan_detail::MakeUniformIntRangeStats(int64_t lo, int64_t hi,
                                                  size_t non_null_count,
                                                  size_t null_count) {
  if (non_null_count == 0) {
    return ColumnStats::FromRawParts(ValueType::kInt64, 0, null_count, 0, {},
                                     {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false,
                                     true);
  }
  if (lo >= hi) {
    return MakeSingleValueStats(ValueType::kInt64, Value(lo), non_null_count,
                                null_count, 8.0);
  }
  const uint64_t span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
  const uint64_t span_vals =
      span == std::numeric_limits<uint64_t>::max() ? span : span + 1;
  const size_t ndv = std::min<size_t>(
      non_null_count, static_cast<size_t>(std::min<uint64_t>(
                          span_vals, std::numeric_limits<size_t>::max())));
  const size_t rep = std::clamp<size_t>(
      ClampToSize(static_cast<double>(non_null_count) /
                  static_cast<double>(std::max<size_t>(1, ndv))),
      1, non_null_count);
  std::vector<HistogramBucket> hist{
      HistogramBucket{Value(lo), Value(hi), non_null_count, ndv, rep}};
  std::vector<ValueFrequency> lo_v{ValueFrequency{Value(lo), 0, false}};
  std::vector<ValueFrequency> hi_v{ValueFrequency{Value(hi), 0, false}};
  return ColumnStats::FromRawParts(
      ValueType::kInt64, non_null_count, null_count, ndv, std::move(hist),
      std::move(lo_v), std::move(hi_v), {}, 0.0, 0.0, 0.0, 8.0, 0,
      /*norms_exact_upper=*/false, /*is_measured=*/true);
}

std::optional<plan_detail::NumericMoments> plan_detail::ExtractNumericMoments(
    const ColumnStats& cs) {
  if (cs.Unmeasured() || cs.NonNullCount() == 0) {
    return std::nullopt;
  }
  if (cs.Type() != ValueType::kInt64 && cs.Type() != ValueType::kDouble &&
      cs.Type() != ValueType::kNumeric) {
    return std::nullopt;
  }
  bool has_bounds = false;
  double min_v = 0.0;
  double max_v = 0.0;
  const auto observe_bound = [&](double x) {
    if (!has_bounds) {
      min_v = max_v = x;
      has_bounds = true;
    } else {
      min_v = std::min(min_v, x);
      max_v = std::max(max_v, x);
    }
  };
  for (const auto* list : {&cs.LowestValues(), &cs.HighestValues()}) {
    for (const ValueFrequency& vf : *list) {
      if (const auto d = NumericValueToDouble(vf.value)) {
        observe_bound(*d);
      }
    }
  }
  // Chan's parallel/weighted variance update (mean + sum of squared deviations)
  // avoids catastrophic cancellation for large-offset, small-spread columns.
  double sum_w = 0.0;
  double mean = 0.0;
  double m2 = 0.0;
  const auto add_component = [&](double w, double mu, double var) {
    if (!(w > 0.0) || !std::isfinite(w) || !std::isfinite(mu) ||
        !std::isfinite(var)) {
      return;
    }
    const double new_w = sum_w + w;
    const double delta = mu - mean;
    mean += delta * (w / new_w);
    m2 += (w * std::max(0.0, var)) + (delta * delta * (sum_w * w / new_w));
    sum_w = new_w;
  };
  const double ds = cs.DistScale();
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (vf.count == 0) {
      continue;
    }
    if (const auto d = NumericValueToDouble(vf.value)) {
      observe_bound(*d);
      add_component(static_cast<double>(vf.count) * ds, *d, 0.0);
    }
  }
  for (const HistogramBucket& b : cs.Histogram()) {
    if (b.count == 0) {
      continue;
    }
    const auto lo = NumericValueToDouble(b.lower);
    const auto hi = NumericValueToDouble(b.upper);
    if (!lo || !hi || *lo > *hi) {
      continue;
    }
    observe_bound(*lo);
    observe_bound(*hi);
    const size_t rep = std::min(b.repeat_count, b.count);
    const size_t interior = b.count - rep;
    if (rep > 0) {
      add_component(static_cast<double>(rep) * ds, *hi, 0.0);
    }
    if (interior > 0) {
      const double span = *hi - *lo;
      const double mu = *lo + (0.5 * span);
      const double var = (span * span) / 12.0;
      add_component(static_cast<double>(interior) * ds, mu, var);
    }
  }
  if (!has_bounds || !std::isfinite(min_v) || !std::isfinite(max_v) ||
      min_v > max_v) {
    return std::nullopt;
  }
  const auto nn_d = static_cast<double>(cs.NonNullCount());
  if (sum_w <= 0.0 || (cs.Histogram().empty() && sum_w < nn_d)) {
    const double res = sum_w <= 0.0 ? nn_d : (nn_d - sum_w);
    const double span = max_v - min_v;
    add_component(res, min_v + (0.5 * span), (span * span) / 12.0);
  }
  if (!(sum_w > 0.0) || !std::isfinite(mean) || !std::isfinite(m2)) {
    return std::nullopt;
  }
  const double var = std::max(0.0, m2 / sum_w);
  if (!std::isfinite(var)) {
    return std::nullopt;
  }
  return NumericMoments{.mean = std::clamp(mean, min_v, max_v),
                        .variance = var,
                        .min_value = min_v,
                        .max_value = max_v};
}

ColumnStats plan_detail::MakeBoundedNormalStats(ValueType type,
                                                size_t non_null_count,
                                                size_t null_count, double mean,
                                                double variance, double lo,
                                                double hi, size_t max_ndv) {
  if (type != ValueType::kInt64 && type != ValueType::kDouble &&
      type != ValueType::kNumeric) {
    return ColumnStats(type);
  }
  if (non_null_count == 0) {
    return ColumnStats::FromRawParts(type, 0, null_count, 0, {}, {}, {}, {},
                                     0.0, 0.0, 0.0, 0.0, 0, false, true);
  }
  if (!std::isfinite(mean) || !std::isfinite(lo) || !std::isfinite(hi) ||
      lo > hi) {
    return ColumnStats(type);
  }
  if (type == ValueType::kInt64) {
    if (mean < kI64MinD || mean > kI64MaxD) {
      return ColumnStats(type);
    }
    lo = std::clamp(std::floor(lo), kI64MinD, kI64MaxD);
    hi = std::clamp(std::ceil(hi), lo, kI64MaxD);
  }
  mean = std::clamp(mean, lo, hi);
  const double sd =
      (std::isfinite(variance) && variance > 0.0) ? std::sqrt(variance) : 0.0;
  const auto lo_val = DoubleToNumericValue(type, lo);
  const auto hi_val = DoubleToNumericValue(type, hi);
  if (!lo_val || !hi_val) {
    return ColumnStats(type);
  }
  if (lo == hi || sd == 0.0 ||
      CompareUnderCollation(*lo_val, *hi_val, Collation::kNone) >= 0) {
    auto mv = DoubleToNumericValue(type, mean);
    if (!mv) {
      return ColumnStats(type);
    }
    return MakeSingleValueStats(type, std::move(*mv), non_null_count,
                                null_count);
  }

  // Standard-normal octile boundaries (each interval holds ~1/8 probability),
  // outer tails capped at +/-3 sigma and clamped to [lo, hi].
  static constexpr std::array<double, 9> kZ = {
      -3.0,       -1.15034938, -0.67448975, -0.31863936, 0.0,
      0.31863936, 0.67448975,  1.15034938,  3.0};
  std::array<Value, 9> edges;
  for (size_t j = 0; j < kZ.size(); ++j) {
    double raw = std::clamp(mean + (kZ[j] * sd), lo, hi);
    if (type == ValueType::kInt64) {
      raw = (j == 0)
                ? std::floor(raw)
                : ((j + 1 == kZ.size()) ? std::ceil(raw) : std::nearbyint(raw));
      raw = std::clamp(raw, lo, hi);
    }
    auto ev = DoubleToNumericValue(type, raw);
    if (!ev) {
      return ColumnStats(type);
    }
    edges[j] = std::move(*ev);
  }

  struct RawBucket {
    Value lower;
    Value upper;
    double weight;
  };
  std::vector<RawBucket> raw_buckets;
  raw_buckets.reserve(8);
  double pending_w = 0.0;
  for (size_t j = 0; j < 8; ++j) {
    constexpr double kOctile = 0.125;
    if (CompareUnderCollation(edges[j], edges[j + 1], Collation::kNone) >= 0) {
      if (!raw_buckets.empty()) {
        raw_buckets.back().weight += kOctile;
      } else {
        pending_w += kOctile;
      }
      continue;
    }
    raw_buckets.push_back(
        RawBucket{edges[j], edges[j + 1], kOctile + pending_w});
    pending_w = 0.0;
  }
  if (raw_buckets.empty()) {
    return MakeSingleValueStats(type, edges[0], non_null_count, null_count);
  }

  double w_sum = 0.0;
  for (const RawBucket& rb : raw_buckets) {
    w_sum += rb.weight;
  }
  const size_t ndv_cap = std::max<size_t>(1, std::min(non_null_count, max_ndv));
  std::vector<HistogramBucket> hist;
  hist.reserve(raw_buckets.size());
  size_t used = 0;
  size_t sum_ndv = 0;
  const auto nn_d = static_cast<double>(non_null_count);
  for (size_t j = 0; j < raw_buckets.size(); ++j) {
    const RawBucket& rb = raw_buckets[j];
    const size_t c = (j + 1 == raw_buckets.size())
                         ? (non_null_count - used)
                         : std::min(non_null_count - used,
                                    ClampToSize(nn_d * (rb.weight / w_sum)));
    if (c == 0) {
      continue;
    }
    size_t b_ndv = std::max<size_t>(
        1, std::min(c, ClampToSize(static_cast<double>(ndv_cap) *
                                   (rb.weight / w_sum))));
    if (type == ValueType::kInt64) {
      const uint64_t span = static_cast<uint64_t>(rb.upper.value.int_value) -
                            static_cast<uint64_t>(rb.lower.value.int_value);
      const uint64_t avail =
          hist.empty()
              ? (span == std::numeric_limits<uint64_t>::max() ? span : span + 1)
              : std::max<uint64_t>(1, span);
      b_ndv = std::min<size_t>(b_ndv,
                               static_cast<size_t>(std::min<uint64_t>(
                                   avail, std::numeric_limits<size_t>::max())));
    }
    b_ndv = std::clamp<size_t>(b_ndv, 1, c);
    const size_t rep = std::max<size_t>(1, c / b_ndv);
    hist.push_back(HistogramBucket{rb.lower, rb.upper, c, b_ndv, rep});
    used += c;
    sum_ndv = plan_detail::SatAdd(sum_ndv, b_ndv);
  }
  const size_t ndv = std::clamp<size_t>(sum_ndv, 1, ndv_cap);
  std::vector<ValueFrequency> lo_v{ValueFrequency{*lo_val, 0, false}};
  std::vector<ValueFrequency> hi_v{ValueFrequency{*hi_val, 0, false}};
  return ColumnStats::FromRawParts(type, non_null_count, null_count, ndv,
                                   std::move(hist), std::move(lo_v),
                                   std::move(hi_v), {}, 0.0, 0.0, 0.0, 0.0, 0,
                                   /*norms_exact_upper=*/false,
                                   /*is_measured=*/true);
}

TableStatistics plan_detail::GroupedStats(
    const TableStatistics& in_stats, const Schema& in_sc,
    const std::vector<NamedExpression>& keys, const Schema& output,
    size_t out_rows, const std::vector<NamedExpression>& aggregates) {
  const auto reset_bounds = [](const std::vector<ValueFrequency>& src,
                               size_t cap, bool unit) {
    if (cap == 0 || src.empty()) {
      return std::vector<ValueFrequency>{};
    }
    std::vector<ValueFrequency> out = src;
    for (ValueFrequency& vf : out) {
      // Preserve count == 0 (synthetic value-only bound with unknown frequency)
      // instead of inflating it to an exact count of 1.
      vf.count = vf.count == 0 ? 0 : (unit ? 1 : std::min(vf.count, cap));
    }
    return out;
  };
  std::vector<ColumnStats> cols;
  cols.reserve(output.ColumnCount());
  std::vector<int> out_to_src(output.ColumnCount(), -1);
  const size_t live_rows = in_stats.LiveRows();
  const bool empty_baseline = in_stats.Rows() == 0 && live_rows > 0;
  const bool single_key = keys.size() == 1;
  const ColumnStats* single_key_col = nullptr;
  if (!empty_baseline && single_key && keys[0].expression &&
      keys[0].expression->Type() == TypeTag::kColumnValue) {
    const int off =
        in_sc.Offset(keys[0].expression->AsColumnValue().GetColumnName());
    if (off >= 0 && std::cmp_less(off, in_stats.Columns()) &&
        !in_stats.Column(static_cast<size_t>(off)).Unmeasured()) {
      single_key_col = &in_stats.Column(static_cast<size_t>(off));
    }
  }
  const GroupSizeDist gsd = ComputeGroupSizeDist(
      live_rows, in_stats.Rows(), out_rows, keys.empty(), single_key_col);
  for (size_t i = 0; i < output.ColumnCount(); ++i) {
    const ValueType vt = output.GetColumn(i).Type();
    if (i < keys.size() && out_rows > 0 && !empty_baseline) {
      const ColumnStats* child_col = nullptr;
      if (keys[i].expression &&
          keys[i].expression->Type() == TypeTag::kColumnValue) {
        const int off =
            in_sc.Offset(keys[i].expression->AsColumnValue().GetColumnName());
        if (off >= 0 && std::cmp_less(off, in_stats.Columns())) {
          out_to_src[i] = off;
          if (!in_stats.Column(static_cast<size_t>(off)).Unmeasured()) {
            child_col = &in_stats.Column(static_cast<size_t>(off));
          }
        }
      }
      if (single_key) {
        const size_t null_cnt =
            (child_col != nullptr && child_col->NullCount() > 0)
                ? (child_col->NonNullCount() == 0 ? out_rows : size_t{1})
                : 0;
        const size_t nn_cnt = out_rows > null_cnt ? out_rows - null_cnt : 0;
        const double linf = nn_cnt > 0 ? 1.0 : 0.0;
        const double l2 = std::sqrt(static_cast<double>(nn_cnt));
        const double avg_w =
            child_col != nullptr ? child_col->AvgWidthBytes() : 0.0;
        const uint8_t coll = child_col != nullptr
                                 ? child_col->CollationId()
                                 : output.GetColumn(i).GetCollation();
        const size_t base_ndv =
            child_col != nullptr ? child_col->BaseDomainNdv() : 0;
        auto hll = child_col != nullptr ? child_col->HllPtr() : nullptr;
        const bool trunc =
            child_col != nullptr && child_col->HasTruncatedValues();
        const size_t bcap = nn_cnt > 0 ? 1 : 0;
        std::vector<ValueFrequency> mcv;
        std::vector<HistogramBucket> hist;
        if (child_col != nullptr) {
          ScaleKeyDistSingle(*child_col, nn_cnt, &mcv, &hist);
        }
        // nn_cnt is an estimated group count, so sqrt(nn_cnt) is an estimated
        // L2 norm, not a proven exact upper bound (Linf=1 is tracked separately
        // in Stats v9).
        cols.push_back(ColumnStats::FromRawParts(
            vt, nn_cnt, null_cnt, nn_cnt, std::move(hist),
            child_col ? reset_bounds(child_col->LowestValues(), bcap, true)
                      : std::vector<ValueFrequency>{},
            child_col ? reset_bounds(child_col->HighestValues(), bcap, true)
                      : std::vector<ValueFrequency>{},
            std::move(mcv), 0.0, l2, linf, avg_w, coll,
            /*norms_exact_upper=*/false,
            /*is_measured=*/true, /*is_non_decreasing=*/false, base_ndv,
            std::move(hll), trunc));
        continue;
      }
      if (child_col != nullptr) {
        size_t null_cnt = 0;
        if (child_col->NullCount() > 0) {
          if (child_col->NonNullCount() == 0) {
            null_cnt = out_rows;
          } else if (out_rows == 1) {
            null_cnt =
                child_col->NullCount() > child_col->NonNullCount() ? 1 : 0;
          } else {
            const double tot = static_cast<double>(child_col->NonNullCount()) +
                               static_cast<double>(child_col->NullCount());
            const double est_null =
                static_cast<double>(out_rows) *
                (static_cast<double>(child_col->NullCount()) / tot);
            null_cnt =
                std::clamp<size_t>(ClampToSize(est_null), 1, out_rows - 1);
          }
        }
        const size_t nn_cnt = out_rows > null_cnt ? out_rows - null_cnt : 0;
        std::vector<ValueFrequency> mcv;
        std::vector<HistogramBucket> hist;
        ScaleKeyDistMulti(*child_col, nn_cnt, &mcv, &hist);
        const size_t ndv =
            nn_cnt == 0
                ? 0
                : std::clamp<size_t>(std::min(child_col->Distinct(), nn_cnt),
                                     std::max<size_t>(1, mcv.size()), nn_cnt);
        const size_t bcap = ndv == 0 ? 0 : std::max<size_t>(1, out_rows / ndv);
        cols.push_back(ColumnStats::FromRawParts(
            vt, nn_cnt, null_cnt, ndv, std::move(hist),
            reset_bounds(child_col->LowestValues(), bcap, false),
            reset_bounds(child_col->HighestValues(), bcap, false),
            std::move(mcv), 0.0, 0.0, 0.0, child_col->AvgWidthBytes(),
            child_col->CollationId(),
            /*norms_exact_upper=*/false, /*is_measured=*/true,
            /*is_non_decreasing=*/false, child_col->BaseDomainNdv(),
            child_col->HllPtr(), child_col->HasTruncatedValues()));
        continue;
      }
    } else if (i >= keys.size() && (i - keys.size()) < aggregates.size()) {
      if (auto agg_cs = TryDeriveAggregateStats(
              aggregates[i - keys.size()].expression, output.GetColumn(i),
              in_stats, in_sc, keys.empty(), out_rows, gsd)) {
        cols.push_back(std::move(*agg_cs));
        continue;
      }
    }
    cols.emplace_back(vt);
  }
  TableStatistics stats(output);
  // Without a baseline, let Assign infer measurement solely from derived
  // columns (COUNT(*) can still be estimated from the live cardinality).
  stats.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
               in_stats.IsMeasured() && !empty_baseline
                   ? std::optional<bool>(true)
                   : std::nullopt,
               /*row_sample=*/nullptr,
               RemapFunctionalDeps(in_stats.FunctionalDeps(), out_to_src));
  return stats;
}

std::string AggregationPlan::StrategyName() const {
  return strategy_ == AggregationStrategy::kStream ? "StreamAggregate"
                                                   : "HashAggregate";
}

std::string AggregationPlan::GroupKeysToString() const {
  std::string s;
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    s += (i > 0 ? ", " : "") + (group_keys_[i].expression
                                    ? group_keys_[i].expression->ToString()
                                    : std::string("?"));
  }
  return s;
}

std::string AggregationPlan::MemorySuffix() const { return {}; }

std::string AggregationPlan::ToString() const {
  std::string s = StrategyName();
  if (!group_keys_.empty()) {
    s += ": [" + GroupKeysToString() + "]";
  }
  s += " {";
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    const auto& a = aggregates_[i];
    s += (i > 0 ? ", " : "") + a.name + ": " +
         (a.expression ? a.expression->ToString() : std::string("?"));
  }
  return s + "}" + MemorySuffix();
}

void AggregationPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent)) << ToString() << "\n";
  DumpChild(o, *child_, indent + 2);
}

Schema AggregationPlan::GenerateSchema() const {
  const Schema& in = child_->GetSchema();
  std::vector<Column> cols;
  cols.reserve(group_keys_.size() + aggregates_.size());
  for (const auto& k : group_keys_) {
    ColumnName cn("", k.name);
    int src_off = -1;
    if (k.expression && k.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& ec = k.expression->AsColumnValue().GetColumnName();
      if (!ec.schema.empty() && k.name == ec.name) {
        cn = ec;
      }
      src_off = in.Offset(ec);
    }
    if (src_off >= 0 && std::cmp_less(src_off, in.ColumnCount())) {
      Column out_col = in.GetColumn(static_cast<size_t>(src_off));
      out_col.Name() = cn;
      cols.push_back(std::move(out_col));
    } else {
      cols.emplace_back(cn, KeyValueType(k.expression, in));
    }
  }
  for (const auto& a : aggregates_) {
    ValueType t = ValueType::kInt64;
    if (a.expression && a.expression->Type() != TypeTag::kAggregateExp) {
      t = ExprValueType(a.expression, in, ValueType::kInt64);
    } else if (a.expression) {
      const auto& e = a.expression->AsAggregateExpression();
      if (e.GetPartialMode() == PartialAggMode::kPartial ||
          e.GetPartialMode() == PartialAggMode::kCombine) {
        cols.emplace_back(a.name, ValueType::kBytes);
        continue;
      }
      if (e.GetPartialMode() == PartialAggMode::kFinal) {
        const std::string& elem = e.ArrayElementSqlType();
        const bool is_numeric = elem == "NUMERIC" || elem == "BIGNUMERIC";
        if (e.GetType() == AggregationType::kSum) {
          if (elem == "FLOAT64" || elem == "DOUBLE") {
            cols.emplace_back(a.name, ValueType::kDouble);
          } else if (is_numeric) {
            cols.emplace_back(a.name, ValueType::kNumeric);
          } else {
            Column col(a.name, ValueType::kInt64);
            if (elem == "UINT64") {
              col.SetUnsigned(true);
            }
            cols.push_back(std::move(col));
          }
          continue;
        }
        if (e.GetType() == AggregationType::kAvg) {
          cols.emplace_back(
              a.name, is_numeric ? ValueType::kNumeric : ValueType::kDouble);
          continue;
        }
      }
      if (e.Child() && (e.GetType() == AggregationType::kAnyValue ||
                        e.GetType() == AggregationType::kMin ||
                        e.GetType() == AggregationType::kMax)) {
        // These aggregates select an input value. Preserve its domain, not
        // source constraints (an empty scalar aggregate produces NULL).
        if (e.Child()->Type() == TypeTag::kColumnValue) {
          const int src_off =
              in.Offset(e.Child()->AsColumnValue().GetColumnName());
          if (src_off >= 0 && std::cmp_less(src_off, in.ColumnCount())) {
            cols.push_back(in.GetColumn(static_cast<size_t>(src_off))
                               .Projected(ColumnName("", a.name)));
            continue;
          }
        }
        Column col(a.name, ExprValueType(e.Child(), in, ValueType::kInt64));
        col.SetCollation(
            static_cast<uint8_t>(CollationOfExpression(e.Child(), in)));
        cols.push_back(std::move(col));
        continue;
      }
      if (e.GetType() == AggregationType::kAvg && e.Child() &&
          ExprValueType(e.Child(), in, ValueType::kNull) ==
              ValueType::kNumeric) {
        t = ValueType::kNumeric;
      } else if (const auto k = CanonicalAggregateResultKind(e.GetType())) {
        t = *k;
      } else if (e.Child()) {
        t = ExprValueType(e.Child(), in, ValueType::kInt64);
        if (e.GetType() == AggregationType::kSum && t == ValueType::kInt64) {
          bool is_unsigned = (e.ArrayElementSqlType() == "UINT64");
          if (!is_unsigned && e.Child()->Type() == TypeTag::kColumnValue) {
            const int src_off =
                in.Offset(e.Child()->AsColumnValue().GetColumnName());
            is_unsigned =
                src_off >= 0 && std::cmp_less(src_off, in.ColumnCount()) &&
                in.GetColumn(static_cast<size_t>(src_off)).IsUnsigned();
          } else if (!is_unsigned && e.Child()->Type() == TypeTag::kCastExp) {
            is_unsigned =
                AsciiToUpper(e.Child()->AsCastExpression().TargetTypeName()) ==
                "UINT64";
          } else if (!is_unsigned &&
                     e.Child()->Type() == TypeTag::kConstantValue) {
            is_unsigned = e.Child()->AsConstantValue().GetValue().IsUnsigned();
          }
          if (is_unsigned) {
            Column col(a.name, t);
            col.SetUnsigned(true);
            cols.push_back(std::move(col));
            continue;
          }
        }
      }
    }
    cols.emplace_back(a.name, t);
  }
  return {"", cols};
}

bool AggregationPlan::ContainsParameterSlots() const {
  const auto has = [](const NamedExpression& x) {
    return ContainsParameterSlot(x.expression);
  };
  return child_->ContainsParameterSlots() ||
         (having_ && ContainsParameterSlot(having_)) ||
         std::ranges::any_of(group_keys_, has) ||
         std::ranges::any_of(aggregates_, has);
}

bool AggregationPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor, Exprs* slots) {
  const auto col = [&](NamedExpression& x) {
    return CollectParameterSlots(&x.expression, slots);
  };
  return child_->InstallParameterSlots(parameters, cursor, slots) &&
         std::ranges::all_of(group_keys_, col) &&
         std::ranges::all_of(aggregates_, col) &&
         (!having_ || CollectParameterSlots(&having_, slots));
}

Collation AggregationPlan::OrderCollation() const {
  Collation res = Collation::kNone;
  if (strategy_ != AggregationStrategy::kHash) {
    const Schema& in_sc = child_->GetSchema();
    for (const auto& k : group_keys_) {
      res = ResolveCollation(res, CollationOfExpression(k.expression, in_sc));
    }
  }
  return res;
}

Collation AggregationPlan::OrderCollationAt(size_t key_index) const {
  if (strategy_ == AggregationStrategy::kHash ||
      key_index >= group_keys_.size()) {
    return Collation::kNone;
  }
  const Schema& in_sc = child_->GetSchema();
  return CollationOfExpression(group_keys_[key_index].expression, in_sc);
}

std::string HashAggregatePlan::MemorySuffix() const {
  return " (hash table, budget=" +
         std::to_string(Memory().memory_budget_bytes) +
         "B, groups=" + std::to_string(RowCapacity()) + ")";
}

std::string StreamAggregatePlan::MemorySuffix() const {
  return " (streaming, groups=1)";
}
bool StreamAggregatePlan::IsOrderedBy(const Exprs& expressions,
                                      const Bools& ascending) const {
  return DeliversAscendingNullsFirst(GroupKeys(), GetSchema(), expressions,
                                     ascending, nullptr);
}
bool StreamAggregatePlan::IsOrderedBy(const Exprs& expressions,
                                      const Bools& ascending,
                                      const OptBools& nulls_first) const {
  return DeliversAscendingNullsFirst(GroupKeys(), GetSchema(), expressions,
                                     ascending, &nulls_first);
}

}  // namespace tinylamb
