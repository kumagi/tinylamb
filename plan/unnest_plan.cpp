/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/unnest_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/array_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

constexpr double kDefaultUnnestLen = 10.0;
constexpr size_t kMaxConstElemStats = 1024;
constexpr double kI64MaxD = 9223372036854774784.0;

size_t ClampToSize(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(v));
}

std::optional<uint64_t> IntSequenceLength(__int128 start, __int128 end,
                                          __int128 step) noexcept {
  if (step == 0) {
    return std::nullopt;
  }
  if ((step > 0 && start > end) || (step < 0 && start < end)) {
    return 0;
  }
  const unsigned __int128 diff =
      step > 0 ? static_cast<unsigned __int128>(end - start)
               : static_cast<unsigned __int128>(start - end);
  const unsigned __int128 abs_step =
      step > 0 ? static_cast<unsigned __int128>(step)
               : static_cast<unsigned __int128>(-step);
  const unsigned __int128 count = (diff / abs_step) + 1;
  constexpr auto kMax =
      static_cast<unsigned __int128>(std::numeric_limits<uint64_t>::max());
  return static_cast<uint64_t>(std::min(count, kMax));
}

std::optional<__int128> ConstInt128(const Expression& e) {
  if (!e || e->Type() != TypeTag::kConstantValue || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const Value& v = e->AsConstantValue().GetValue();
  if (v.type != ValueType::kInt64) {
    return std::nullopt;
  }
  return v.IsUnsigned()
             ? static_cast<__int128>(static_cast<uint64_t>(v.value.int_value))
             : static_cast<__int128>(v.value.int_value);
}

struct UnnestLenEstimate {
  double non_empty_len{kDefaultUnnestLen};
  double empty_or_null_frac{0.0};
  bool known{false};
  bool has_exact_int_range{false};
  int64_t range_lo{0};
  int64_t range_hi{0};
  std::vector<Value> const_elems;
  bool has_const_elems{false};
  const ArrayColumnStats* arr_stats{nullptr};
  const Column* arr_elem_col{nullptr};
  uint64_t arr_col_nn{0};
};

UnnestLenEstimate EstimateUnnestLength(const TableStatistics* child_stats,
                                       const Schema* child_schema,
                                       const Expression& expr) {
  UnnestLenEstimate est;
  if (!expr || ContainsParameterSlot(expr)) {
    return est;
  }
  if (expr->Type() == TypeTag::kArrayExp) {
    const auto& elems = expr->AsArrayExpression().Elements();
    est.known = true;
    est.non_empty_len = static_cast<double>(elems.size());
    est.empty_or_null_frac = elems.empty() ? 1.0 : 0.0;
    if (!elems.empty() && elems.size() <= kMaxConstElemStats) {
      bool all_const = true;
      std::vector<Value> vals;
      vals.reserve(elems.size());
      for (const Expression& el : elems) {
        if (!el || el->Type() != TypeTag::kConstantValue) {
          all_const = false;
          break;
        }
        vals.push_back(el->AsConstantValue().GetValue());
      }
      if (all_const) {
        est.const_elems = std::move(vals);
        est.has_const_elems = true;
      }
    }
    return est;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    if (v.IsNull()) {
      est.known = true;
      est.non_empty_len = 0.0;
      est.empty_or_null_frac = 1.0;
      return est;
    }
    if (v.IsArray()) {
      const auto& elems = v.ArrayElements();
      est.known = true;
      est.non_empty_len = static_cast<double>(elems.size());
      est.empty_or_null_frac = elems.empty() ? 1.0 : 0.0;
      if (!elems.empty() && elems.size() <= kMaxConstElemStats) {
        est.const_elems = elems;
        est.has_const_elems = true;
      }
      return est;
    }
    return est;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    const auto& args = fn.Args();
    const ScalarFunctionId id = fn.FuncId();
    if ((id == ScalarFunctionId::kGenerateArray ||
         id == ScalarFunctionId::kGenerateSeries) &&
        (args.size() == 2 || args.size() == 3)) {
      const auto any_null = std::ranges::any_of(args, [](const Expression& a) {
        return a && a->Type() == TypeTag::kConstantValue &&
               a->AsConstantValue().GetValue().IsNull();
      });
      if (any_null) {
        est.known = true;
        est.non_empty_len = 0.0;
        est.empty_or_null_frac = 1.0;
        return est;
      }
      const auto s = ConstInt128(args[0]);
      const auto e = ConstInt128(args[1]);
      const std::optional<__int128> st =
          args.size() == 3 ? ConstInt128(args[2]) : std::optional<__int128>(1);
      if (s && e && st) {
        if (const auto len = IntSequenceLength(*s, *e, *st)) {
          est.known = true;
          est.non_empty_len = static_cast<double>(*len);
          est.empty_or_null_frac = *len == 0 ? 1.0 : 0.0;
          if (*len > 0 && (*st == 1 || *st == -1) &&
              *s >= std::numeric_limits<int64_t>::min() &&
              *s <= std::numeric_limits<int64_t>::max() &&
              *e >= std::numeric_limits<int64_t>::min() &&
              *e <= std::numeric_limits<int64_t>::max()) {
            est.has_exact_int_range = true;
            est.range_lo = static_cast<int64_t>(std::min(*s, *e));
            est.range_hi = static_cast<int64_t>(std::max(*s, *e));
          }
          return est;
        }
      }
    } else if (id == ScalarFunctionId::kGenerateDateArray &&
               (args.size() == 2 || args.size() == 3)) {
      if (args[0] && args[1] && args[0]->Type() == TypeTag::kConstantValue &&
          args[1]->Type() == TypeTag::kConstantValue) {
        const Value& sv = args[0]->AsConstantValue().GetValue();
        const Value& ev = args[1]->AsConstantValue().GetValue();
        if (sv.IsNull() || ev.IsNull()) {
          est.known = true;
          est.non_empty_len = 0.0;
          est.empty_or_null_frac = 1.0;
          return est;
        }
        if (sv.type == ValueType::kDate && ev.type == ValueType::kDate) {
          std::optional<__int128> step_days = 1;
          if (args.size() == 3) {
            step_days.reset();
            if (args[2] && args[2]->Type() == TypeTag::kConstantValue) {
              const Value& tv = args[2]->AsConstantValue().GetValue();
              if (tv.IsNull()) {
                est.known = true;
                est.non_empty_len = 0.0;
                est.empty_or_null_frac = 1.0;
                return est;
              }
              if (tv.type == ValueType::kInt64) {
                step_days = ConstInt128(args[2]);
              } else if (tv.type == ValueType::kInterval) {
                const IntervalValue& iv = tv.AsInterval();
                if (iv.nanos == 0 && iv.months == 0 && iv.days != 0) {
                  step_days = iv.days;
                } else if (iv.nanos == 0 && iv.days == 0 && iv.months != 0) {
                  const double approx_days =
                      static_cast<double>(iv.months) * 30.4375;
                  const double diff =
                      static_cast<double>(ev.AsDateDays() - sv.AsDateDays());
                  if ((approx_days > 0.0 && diff < 0.0) ||
                      (approx_days < 0.0 && diff > 0.0)) {
                    est.known = true;
                    est.non_empty_len = 0.0;
                    est.empty_or_null_frac = 1.0;
                    return est;
                  }
                  const double cnt =
                      std::floor(std::fabs(diff) / std::fabs(approx_days)) +
                      1.0;
                  if (std::isfinite(cnt)) {
                    est.known = true;
                    est.non_empty_len = cnt;
                    est.empty_or_null_frac = 0.0;
                    return est;
                  }
                }
              }
            }
          }
          if (step_days) {
            if (const auto len = IntSequenceLength(
                    sv.AsDateDays(), ev.AsDateDays(), *step_days)) {
              est.known = true;
              est.non_empty_len = static_cast<double>(*len);
              est.empty_or_null_frac = *len == 0 ? 1.0 : 0.0;
              return est;
            }
          }
        }
      }
    }
    return est;
  }
  if (expr->Type() == TypeTag::kColumnValue && child_stats != nullptr &&
      child_schema != nullptr) {
    const int off = child_schema->Offset(expr->AsColumnValue().GetColumnName());
    if (off < 0 || !std::cmp_less(off, child_schema->ColumnCount())) {
      return est;
    }
    const auto uoff = static_cast<size_t>(off);
    // Gate NULL-fraction / sample-length scaling on actual kArray columns so
    // synthetic non-array test placeholders keep the default 10x estimate.
    const Column& arr_col = child_schema->GetColumn(uoff);
    if (arr_col.Type() != ValueType::kArray) {
      return est;
    }
    if (arr_col.HasNestedType() && !arr_col.NestedColumns().empty()) {
      est.arr_elem_col = &arr_col.NestedColumns()[0];
    }
    if (uoff < child_stats->Columns() &&
        child_stats->Column(uoff).IsMeasured()) {
      const ColumnStats& cs = child_stats->Column(uoff);
      est.arr_col_nn = cs.NonNullCount();
      if (const CompositeColumnStats* comp = cs.CompositeStats();
          comp != nullptr) {
        if (const auto* arr = std::get_if<ArrayColumnStats>(&comp->data);
            arr != nullptr) {
          est.arr_stats = arr;
        }
      }
    }
    if (const auto& sp = child_stats->RowSampleDataPtr();
        sp != nullptr && !sp->Empty() && !sp->IsColumnElided(uoff)) {
      const size_t ncols = child_schema->ColumnCount();
      const bool has_cell_trunc = sp->HasAnyCellTruncated();
      size_t seen = 0;
      size_t empty_or_null = 0;
      double len_sum = 0.0;
      size_t non_empty = 0;
      for (size_t ri = 0; ri < sp->rows.size(); ++ri) {
        const Row& r = sp->rows[ri];
        if (uoff >= r.Count()) {
          seen = 0;
          break;
        }
        if (has_cell_trunc && sp->IsCellTruncated(ri, uoff, ncols)) {
          continue;
        }
        const Value& v = r[uoff];
        if (v.IsNull()) {
          ++empty_or_null;
          ++seen;
        } else if (v.IsArray()) {
          const size_t sz = v.ArrayElements().size();
          if (sz == 0) {
            ++empty_or_null;
          } else {
            len_sum += static_cast<double>(sz);
            ++non_empty;
          }
          ++seen;
        }
      }
      if (seen > 0) {
        est.known = true;
        est.empty_or_null_frac =
            static_cast<double>(empty_or_null) / static_cast<double>(seen);
        est.non_empty_len =
            non_empty > 0 ? (len_sum / static_cast<double>(non_empty)) : 0.0;
        return est;
      }
    }
    if (uoff < child_stats->Columns() &&
        child_stats->Column(uoff).IsMeasured()) {
      const ColumnStats& cs = child_stats->Column(uoff);
      const uint64_t nn = cs.NonNullCount();
      const uint64_t nulls = cs.NullCount();
      const double tot = static_cast<double>(nn) + static_cast<double>(nulls);
      if (tot > 0.0) {
        if (const CompositeColumnStats* comp = cs.CompositeStats();
            comp != nullptr) {
          if (const auto* arr = std::get_if<ArrayColumnStats>(&comp->data);
              arr != nullptr && std::isfinite(arr->avg_len)) {
            const uint64_t empty = std::min(arr->empty_count, nn);
            const uint64_t non_empty = nn - empty;
            est.known = true;
            est.empty_or_null_frac = std::clamp(
                (static_cast<double>(nulls) + static_cast<double>(empty)) / tot,
                0.0, 1.0);
            est.non_empty_len =
                non_empty > 0
                    ? std::max(0.0, (arr->avg_len * static_cast<double>(nn)) /
                                        static_cast<double>(non_empty))
                    : 0.0;
            return est;
          }
        }
        est.known = true;
        est.empty_or_null_frac = static_cast<double>(nulls) / tot;
        est.non_empty_len = nn == 0 ? 0.0 : kDefaultUnnestLen;
      }
    }
  }
  return est;
}

std::optional<ColumnStats> TryBuildArrayElemStats(
    const ArrayColumnStats& arr, const Column* elem_col, uint64_t arr_col_nn,
    ValueType declared_vt, size_t out_rows, size_t padded_nulls) {
  if (out_rows == 0) {
    return std::nullopt;
  }
  const size_t elem_slots =
      out_rows > padded_nulls ? out_rows - padded_nulls : 0;
  ValueType vt = declared_vt;
  if (vt == ValueType::kNull && elem_col != nullptr) {
    vt = elem_col->Type();
  }
  if (vt == ValueType::kNull && !arr.elem_mcv.empty()) {
    vt = arr.elem_mcv.front().value.type;
  }
  const double null_frac = std::isfinite(arr.elem_null_frac)
                               ? std::clamp(arr.elem_null_frac, 0.0, 1.0)
                               : 0.0;
  const size_t in_array_nulls = std::min(
      elem_slots, ClampToSize(static_cast<double>(elem_slots) * null_frac));
  const size_t total_nulls = std::min(out_rows, padded_nulls + in_array_nulls);
  const size_t nn = out_rows - total_nulls;
  const uint8_t collation =
      elem_col != nullptr
          ? elem_col->GetCollation()
          : ((!arr.elem_mcv.empty() && vt == ValueType::kVarChar &&
              !arr.elem_mcv.front().value.IsJson())
                 ? arr.elem_mcv.front().value.Collation()
                 : uint8_t{0});
  const bool is_unsigned =
      vt == ValueType::kInt64 &&
      (elem_col != nullptr ? elem_col->IsUnsigned()
                           : (!arr.elem_mcv.empty() &&
                              arr.elem_mcv.front().value.IsUnsigned()));
  const bool is_bool = vt == ValueType::kInt64 && !is_unsigned &&
                       elem_col != nullptr && elem_col->IsBool();
  const bool is_json = vt == ValueType::kVarChar && !arr.elem_mcv.empty() &&
                       arr.elem_mcv.front().value.IsJson();
  if (nn == 0) {
    ColumnStats cs = ColumnStats::FromRawParts(
        vt, 0, out_rows, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0, collation,
        /*norms_exact_upper=*/false, /*is_measured=*/true);
    cs.SetTypeFlags(is_unsigned, is_json, is_bool);
    return cs;
  }
  if (arr.elem_ndv == 0 && arr.elem_mcv.empty()) {
    return std::nullopt;
  }
  if (vt == ValueType::kArray || vt == ValueType::kStruct) {
    return std::nullopt;
  }
  const double src_elem_nn =
      (arr_col_nn > 0 && std::isfinite(arr.avg_len) && arr.avg_len > 0.0)
          ? static_cast<double>(arr_col_nn) * arr.avg_len * (1.0 - null_frac)
          : static_cast<double>(nn);
  const double mcv_scale = (src_elem_nn > 0.0 && std::isfinite(src_elem_nn))
                               ? (static_cast<double>(nn) / src_elem_nn)
                               : 1.0;
  std::vector<ValueFrequency> mcv;
  mcv.reserve(arr.elem_mcv.size());
  size_t mcv_mass = 0;
  for (const ValueFrequency& f : arr.elem_mcv) {
    if (f.count == 0 || f.value.IsNull() ||
        (vt != ValueType::kNull && f.value.type != vt)) {
      continue;
    }
    if (f.value.type == ValueType::kDouble &&
        std::isnan(f.value.value.double_value)) {
      continue;
    }
    ValueFrequency scaled = f;
    scaled.count = std::max<size_t>(
        1, ClampToSize(static_cast<double>(f.count) * mcv_scale));
    mcv_mass += scaled.count;
    mcv.push_back(std::move(scaled));
  }
  if (mcv_mass > nn && mcv_mass > 0) {
    const double shrink =
        static_cast<double>(nn) / static_cast<double>(mcv_mass);
    size_t new_mass = 0;
    for (ValueFrequency& f : mcv) {
      f.count = std::max<size_t>(
          1, ClampToSize(static_cast<double>(f.count) * shrink));
      new_mass += f.count;
    }
    while (new_mass > nn && !mcv.empty()) {
      const size_t excess = new_mass - nn;
      if (mcv.back().count > excess) {
        mcv.back().count -= excess;
        new_mass = nn;
      } else {
        new_mass -= mcv.back().count;
        mcv.pop_back();
      }
    }
  }
  const size_t base_ndv =
      arr.elem_ndv > 0 ? static_cast<size_t>(std::min<uint64_t>(
                             arr.elem_ndv, std::numeric_limits<size_t>::max()))
                       : mcv.size();
  size_t ndv = base_ndv;
  if (src_elem_nn > static_cast<double>(nn) && mcv_scale > 0.0 &&
      mcv_scale < 1.0 && base_ndv > 0) {
    const double avg_freq =
        std::max(1.0, src_elem_nn / static_cast<double>(base_ndv));
    const double yao = static_cast<double>(base_ndv) *
                       (1.0 - std::pow(1.0 - mcv_scale, avg_freq));
    if (std::isfinite(yao) && yao > 0.0) {
      ndv = std::max<size_t>(1, ClampToSize(yao));
    }
  }
  ndv = std::clamp<size_t>(std::max(ndv, mcv.size()), 1, nn);
  ColumnStats cs = ColumnStats::FromRawParts(
      vt, nn, total_nulls, ndv, /*histogram=*/{}, /*lowest=*/{}, /*highest=*/{},
      std::move(mcv), /*correlation=*/0.0, 0.0, 0.0, 0.0, collation,
      /*norms_exact_upper=*/false, /*is_measured=*/true,
      /*is_non_decreasing=*/false, /*base_domain_ndv=*/base_ndv);
  cs.SetTypeFlags(is_unsigned, is_json, is_bool);
  cs.ClearLayoutProofs();
  return cs;
}

std::optional<ColumnStats> TryBuildConstElemStats(
    const std::vector<Value>& elems, ValueType declared_vt, size_t child_rows,
    size_t out_rows, size_t padded_nulls) {
  if (elems.empty() || out_rows == 0 || child_rows == 0) {
    return std::nullopt;
  }
  ValueType vt = declared_vt;
  for (const Value& v : elems) {
    if (v.IsNull()) {
      continue;
    }
    if (vt == ValueType::kNull) {
      vt = v.type;
    } else if (v.type != vt) {
      return std::nullopt;
    }
  }
  if (vt == ValueType::kNull) {
    return ColumnStats::FromRawParts(declared_vt, 0, out_rows, 0, {}, {}, {},
                                     {}, 0.0, 0.0, 0.0, 0.0, 0, false, true);
  }
  if (vt == ValueType::kArray || vt == ValueType::kStruct) {
    return std::nullopt;
  }
  const Schema elem_sc("", {Column("e", vt)});
  StreamingStatsCollector collector(elem_sc);
  for (const Value& v : elems) {
    collector.AddRow(Row({v}));
    if (collector.BudgetExceeded()) {
      return std::nullopt;
    }
  }
  auto res = collector.FinishStats();
  if (res.size() != 1) {
    return std::nullopt;
  }
  ColumnStats cs = std::move(res[0]);
  const size_t elem_rows =
      out_rows > padded_nulls ? out_rows - padded_nulls : 0;
  const double mult =
      static_cast<double>(elem_rows) / static_cast<double>(elems.size());
  const size_t nn = std::min(
      elem_rows, ClampToSize(static_cast<double>(cs.NonNullCount()) * mult));
  const size_t orig_ndv = cs.Distinct();
  if (mult != 1.0) {
    cs *= mult;
  }
  cs.SetCounts(nn, out_rows - nn,
               nn == 0 ? 0 : std::clamp<size_t>(orig_ndv, 1, nn));
  cs.ClearLayoutProofs();
  return cs;
}

size_t ComputeUnnestRows(size_t child_rows, const UnnestLenEstimate& est,
                         bool left_outer, size_t* padded_nulls_out) {
  if (child_rows == 0) {
    if (padded_nulls_out != nullptr) {
      *padded_nulls_out = 0;
    }
    return 0;
  }
  const double empty_frac = std::clamp(est.empty_or_null_frac, 0.0, 1.0);
  const double non_empty_frac = 1.0 - empty_frac;
  const double per_row =
      (non_empty_frac * est.non_empty_len) + (left_outer ? empty_frac : 0.0);
  const size_t out =
      per_row <= 0.0 ? 0
                     : ClampToSize(static_cast<double>(child_rows) * per_row);
  if (padded_nulls_out != nullptr) {
    *padded_nulls_out =
        left_outer ? std::min(out, ClampToSize(static_cast<double>(child_rows) *
                                               empty_frac))
                   : 0;
  }
  return out;
}

// Returns (full output schema, unnest-produced section).
std::pair<Schema, Schema> BuildUnnestSchema(const Plan& child,
                                            const std::string& alias,
                                            const std::string& offset_alias,
                                            const Schema& schema,
                                            bool left_outer) {
  if (schema.ColumnCount() > 0) {
    Schema section =
        left_outer ? plan_detail::MakeNullableSchema(schema) : schema;
    if (child && child->GetSchema().ColumnCount() > 0) {
      return {child->GetSchema() + section, std::move(section)};
    }
    return {section, section};
  }
  std::vector<Column> cols;
  cols.reserve(offset_alias.empty() ? 1U : 2U);
  const std::string rel_name = alias.empty() ? "unnest" : alias;
  cols.emplace_back(ColumnName(rel_name, rel_name), ValueType::kNull);
  if (!offset_alias.empty()) {
    cols.emplace_back(ColumnName(rel_name, offset_alias), ValueType::kInt64);
  }
  Schema unnest_schema(rel_name, std::move(cols));
  if (child && child->GetSchema().ColumnCount() > 0) {
    return {child->GetSchema() + unnest_schema, unnest_schema};
  }
  return {unnest_schema, unnest_schema};
}

}  // namespace

size_t UnnestPlan::EstimateOutputRows(size_t child_rows,
                                      const TableStatistics* child_stats,
                                      const Schema* child_schema,
                                      const Expression& unnest_expr,
                                      bool left_outer) {
  const UnnestLenEstimate est =
      EstimateUnnestLength(child_stats, child_schema, unnest_expr);
  return ComputeUnnestRows(child_rows, est, left_outer, nullptr);
}

UnnestPlan::UnnestPlan(
    Plan child, Expression unnest_expr, std::string alias,
    std::string offset_alias,
    Schema schema,  // NOLINT(performance-unnecessary-value-param)
    bool left_outer)
    : child_(std::move(child)),
      unnest_expr_(std::move(unnest_expr)),
      alias_(std::move(alias)),
      offset_alias_(std::move(offset_alias)),
      unnest_section_(Schema("", {})),
      schema_(Schema("", {})),
      stats_(Schema("", {})),
      left_outer_(left_outer) {
  // `schema` is a sink consumed by schema construction; the declaration in
  // unnest_plan.hpp takes it by value, so keep by-value here.
  auto built =
      BuildUnnestSchema(child_, alias_, offset_alias_, schema, left_outer_);
  unnest_section_ = std::move(built.second);
  schema_ = std::move(built.first);
  const size_t child_rows = child_ ? child_->EmitRowCount() : 1;
  const TableStatistics* cstats = child_ ? &child_->GetStats() : nullptr;
  const Schema* cschema = child_ ? &child_->GetSchema() : nullptr;
  const UnnestLenEstimate len_est =
      EstimateUnnestLength(cstats, cschema, unnest_expr_);
  size_t padded_nulls = 0;
  const size_t out_rows =
      ComputeUnnestRows(child_rows, len_est, left_outer_, &padded_nulls);
  const size_t child_width =
      (child_ && child_->GetSchema().ColumnCount() > 0)
          ? std::min(child_->GetSchema().ColumnCount(), schema_.ColumnCount())
          : 0;
  std::optional<TableStatistics> scaled;
  if (child_width > 0 && child_->GetStats().Columns() > 0) {
    scaled = child_->GetStats().ScaleCardinality(out_rows, /*is_subset=*/false);
    scaled->ClearLayoutProofs();
  }
  const bool has_offset =
      !offset_alias_.empty() && schema_.ColumnCount() > child_width;
  const size_t offset_slot =
      has_offset ? (schema_.ColumnCount() - 1) : schema_.ColumnCount();
  const size_t elem_count =
      schema_.ColumnCount() - child_width - (has_offset ? 1 : 0);
  const size_t elem_nn_rows =
      out_rows > padded_nulls ? out_rows - padded_nulls : 0;
  const bool child_measured =
      child_ == nullptr || child_->GetStats().IsMeasured();
  std::vector<ColumnStats> cols;
  cols.reserve(schema_.ColumnCount());
  for (size_t i = 0; i < schema_.ColumnCount(); ++i) {
    const ValueType vt = schema_.GetColumn(i).Type();
    if (i < child_width && scaled.has_value() && i < scaled->Columns()) {
      cols.push_back(scaled->Column(i));
      continue;
    }
    if (has_offset && i == offset_slot && vt == ValueType::kInt64 &&
        child_measured && out_rows > 0) {
      if (elem_nn_rows == 0) {
        cols.push_back(
            plan_detail::MakeUniformIntRangeStats(0, 0, 0, out_rows));
      } else {
        const double max_off_d =
            std::max(0.0, std::ceil(len_est.non_empty_len) - 1.0);
        const int64_t max_off =
            (!std::isfinite(max_off_d) || max_off_d >= kI64MaxD)
                ? std::numeric_limits<int64_t>::max()
                : static_cast<int64_t>(max_off_d);
        cols.push_back(plan_detail::MakeUniformIntRangeStats(
            0, max_off, elem_nn_rows, padded_nulls));
      }
      continue;
    }
    if (elem_count == 1 && i == child_width && child_measured && out_rows > 0) {
      if (len_est.has_exact_int_range &&
          (vt == ValueType::kInt64 || vt == ValueType::kNull)) {
        cols.push_back(plan_detail::MakeUniformIntRangeStats(
            len_est.range_lo, len_est.range_hi, elem_nn_rows, padded_nulls));
        continue;
      }
      if (len_est.has_const_elems) {
        if (auto ecs = TryBuildConstElemStats(
                len_est.const_elems, vt, child_rows, out_rows, padded_nulls)) {
          cols.push_back(std::move(*ecs));
          continue;
        }
      }
      if (len_est.arr_stats != nullptr) {
        if (auto ecs = TryBuildArrayElemStats(
                *len_est.arr_stats, len_est.arr_elem_col, len_est.arr_col_nn,
                vt, out_rows, padded_nulls)) {
          cols.push_back(std::move(*ecs));
          continue;
        }
      }
    }
    cols.emplace_back(vt);
  }
  stats_ = TableStatistics(schema_);
  const bool mark_measured =
      (child_ != nullptr && child_->GetStats().IsMeasured()) ||
      (child_ == nullptr && len_est.known);
  stats_.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
                mark_measured ? std::optional<bool>(true) : std::nullopt);
}

void UnnestPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent))
         << "UnnestPlan: " << (unnest_expr_ ? unnest_expr_->ToString() : "");
  if (!alias_.empty()) {
    output << " AS " << alias_;
  }
  if (!offset_alias_.empty()) {
    output << " WITH OFFSET " << offset_alias_;
  }
  output << "\n";
  if (child_) {
    DumpChild(output, *child_, indent + 2);
  }
}

std::string UnnestPlan::ToString() const {
  std::ostringstream ss;
  Dump(ss, 0);
  return ss.str();
}

}  // namespace tinylamb
