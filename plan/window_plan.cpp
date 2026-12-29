/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/window_plan.hpp"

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
#include <vector>

#include "common/constants.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/output_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

// Preserve fixed window result types through projections and CTEs.
// Leave value-dependent outputs dynamic for the first non-null value.
ValueType WindowColumnType(const Expression& expr, const Schema& input) {
  using VT = ValueType;
  if (!expr || expr->Type() != TypeTag::kWindowFunctionExp) return VT::kNull;
  const auto& call = expr->AsWindowFunctionCallExpression();
  const auto& fn = call.function;
  if (fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK" ||
      fn == "COUNT" || fn == "COUNTIF" || fn == "NTILE")
    return VT::kInt64;
  if (fn == "PERCENT_RANK" || fn == "CUME_DIST") return VT::kDouble;

  if ((fn != "AVG" && fn != "SUM" && fn != "MIN" && fn != "MAX") ||
      call.args.size() != 1 || !call.args[0] ||
      call.args[0]->Type() != TypeTag::kColumnValue)
    return VT::kNull;
  const int slot = input.Offset(call.args[0]->AsColumnValue().GetColumnName());
  if (slot < 0) return VT::kNull;
  const auto arg = input.GetColumn(slot).Type();
  if (arg == VT::kDouble || (fn == "AVG" && arg == VT::kInt64))
    return VT::kDouble;
  return VT::kNull;
}

Schema BuildWindowSchema(const Schema& input,
                         const std::vector<NamedExpression>& outputs) {
  std::vector<Column> columns;
  columns.reserve(input.ColumnCount() + outputs.size());
  for (size_t i = 0; i < input.ColumnCount(); ++i) {
    columns.push_back(input.GetColumn(i));
  }
  for (const NamedExpression& item : outputs) {
    columns.emplace_back(ColumnName("", item.name),
                         WindowColumnType(item.expression, input));
  }
  return {"", std::move(columns)};
}

// Resolves the static ValueType for WindowPlan output ColumnStats without
// changing BuildWindowSchema's dynamic runtime typing for value-dependent
// outputs (collation, unsigned).
ValueType WindowStatsColumnType(const Expression& expr, const Schema& input) {
  using VT = ValueType;
  const VT fixed = WindowColumnType(expr, input);
  if (fixed != VT::kNull || !expr ||
      expr->Type() != TypeTag::kWindowFunctionExp) {
    return fixed;
  }
  const auto& call = expr->AsWindowFunctionCallExpression();
  const std::string fn = AsciiToUpper(call.function);
  if (fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK" ||
      fn == "COUNT" || fn == "COUNTIF" || fn == "NTILE") {
    return VT::kInt64;
  }
  if (fn == "PERCENT_RANK" || fn == "CUME_DIST") {
    return VT::kDouble;
  }
  if (call.args.empty() || !call.args[0]) {
    return VT::kNull;
  }
  VT arg = VT::kNull;
  if (call.args[0]->Type() == TypeTag::kColumnValue) {
    const int slot =
        input.Offset(call.args[0]->AsColumnValue().GetColumnName());
    if (slot >= 0) {
      arg = input.GetColumn(static_cast<size_t>(slot)).Type();
    }
  } else if (call.args[0]->Type() == TypeTag::kConstantValue) {
    arg = call.args[0]->AsConstantValue().GetValue().type;
  }
  if (arg == VT::kNull) {
    return VT::kNull;
  }
  if (fn == "SUM") {
    return (arg == VT::kInt64 || arg == VT::kDouble || arg == VT::kNumeric)
               ? arg
               : VT::kNull;
  }
  if (fn == "AVG") {
    return arg == VT::kNumeric
               ? VT::kNumeric
               : ((arg == VT::kInt64 || arg == VT::kDouble) ? VT::kDouble
                                                            : VT::kNull);
  }
  if (fn == "MIN" || fn == "MAX" || fn == "FIRST_VALUE" || fn == "LAST_VALUE" ||
      fn == "LAG" || fn == "LEAD" || fn == "NTH_VALUE") {
    return arg;
  }
  return VT::kNull;
}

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

int64_t ClampPosToInt64(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= kI64MaxD) {
    return std::numeric_limits<int64_t>::max();
  }
  return static_cast<int64_t>(v);
}

double EstimatePartitions(size_t in_rows, const TableStatistics* child_stats,
                          const Schema* child_schema,
                          const std::vector<Expression>& partition_by,
                          bool* measured_out) {
  if (partition_by.empty()) {
    *measured_out = true;
    return 1.0;
  }
  if (child_stats != nullptr && child_schema != nullptr &&
      child_stats->IsMeasured() && child_stats->Rows() > 0) {
    *measured_out = true;
    return std::clamp(plan_detail::EstimateDistinctExprs(
                          *child_stats, *child_schema, partition_by),
                      1.0, static_cast<double>(std::max<size_t>(1, in_rows)));
  }
  *measured_out = false;
  return static_cast<double>(std::max<size_t>(1, in_rows));
}

double EstimatePeersPerPartition(size_t in_rows, double partitions,
                                 const TableStatistics* child_stats,
                                 const Schema* child_schema,
                                 const WindowFunctionCallExpression& call,
                                 bool* measured_out) {
  const double part_rows =
      std::max(1.0, static_cast<double>(in_rows) / partitions);
  if (call.order_by.empty()) {
    *measured_out = true;
    return 1.0;
  }
  if (child_stats == nullptr || child_schema == nullptr ||
      !child_stats->IsMeasured() || child_stats->Rows() == 0) {
    *measured_out = false;
    return part_rows;
  }
  std::vector<Expression> po;
  po.reserve(call.partition_by.size() + call.order_by.size());
  for (const Expression& e : call.partition_by) {
    po.push_back(e);
  }
  for (const WindowOrderTerm& t : call.order_by) {
    po.push_back(t.expression);
  }
  const double po_ndv = std::clamp(
      plan_detail::EstimateDistinctExprs(*child_stats, *child_schema, po),
      partitions, static_cast<double>(std::max<size_t>(1, in_rows)));
  *measured_out = true;
  return std::clamp(po_ndv / partitions, 1.0, part_rows);
}

ColumnStats DeriveWindowOutputStats(const Expression& expr,
                                    const Schema& child_schema,
                                    const TableStatistics& child_stats,
                                    const TableStatistics& scaled_stats,
                                    size_t in_rows, size_t out_rows,
                                    std::optional<size_t> ranking_limit) {
  const ValueType vt = WindowStatsColumnType(expr, child_schema);
  if (!expr || expr->Type() != TypeTag::kWindowFunctionExp ||
      !child_stats.IsMeasured() || out_rows == 0 || in_rows == 0) {
    return ColumnStats(vt);
  }
  const auto& call = expr->AsWindowFunctionCallExpression();
  const std::string fn = AsciiToUpper(call.function);
  // The parser spells COUNT(*) as a reference to the column "*".
  const bool is_count_star =
      fn == "COUNT" &&
      (call.args.empty() ||
       (call.args.size() == 1 && call.args[0] &&
        ((call.args[0]->Type() == TypeTag::kColumnValue &&
          call.args[0]->AsColumnValue().GetColumnName().name == "*") ||
         (call.args[0]->Type() == TypeTag::kConstantValue &&
          !ContainsParameterSlot(call.args[0]) &&
          !call.args[0]->AsConstantValue().GetValue().IsNull()))));
  const bool whole_partition = !call.has_frame && call.order_by.empty();
  // Rows inserted after an empty ANALYZE leave the live row count known but the
  // zero column counts meaningless (`scaled_stats` is then unmeasured). Only
  // outputs that depend on nothing but that row count can still be derived.
  const bool row_count_only =
      call.partition_by.empty() &&
      (fn == "ROW_NUMBER" || fn == "NTILE" ||
       (is_count_star && whole_partition) ||
       (call.order_by.empty() && (fn == "RANK" || fn == "DENSE_RANK" ||
                                  fn == "PERCENT_RANK" || fn == "CUME_DIST")));
  if (!scaled_stats.IsMeasured() && !row_count_only) {
    return ColumnStats(vt);
  }
  bool part_measured = false;
  const double partitions = EstimatePartitions(
      in_rows, &child_stats, &child_schema, call.partition_by, &part_measured);
  const double part_rows =
      std::max(1.0, static_cast<double>(in_rows) / partitions);

  if (fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK") {
    double hi_d = std::ceil(part_rows);
    if (fn != "ROW_NUMBER" && call.order_by.empty()) {
      hi_d = 1.0;
    } else if (fn == "DENSE_RANK") {
      bool peer_measured = false;
      const double peers =
          EstimatePeersPerPartition(in_rows, partitions, &child_stats,
                                    &child_schema, call, &peer_measured);
      if (peer_measured) {
        hi_d = std::ceil(peers);
      }
    }
    if (ranking_limit.has_value()) {
      hi_d = std::min(hi_d, std::max(1.0, static_cast<double>(*ranking_limit)));
    }
    const int64_t hi_i = std::max<int64_t>(1, ClampPosToInt64(hi_d));
    return plan_detail::MakeUniformIntRangeStats(1, hi_i, out_rows, 0);
  }

  if (fn == "NTILE") {
    if (call.args.size() == 1 && call.args[0] &&
        call.args[0]->Type() == TypeTag::kConstantValue &&
        !ContainsParameterSlot(call.args[0])) {
      const Value& nv = call.args[0]->AsConstantValue().GetValue();
      if (nv.type == ValueType::kInt64 && !nv.IsUnsigned() &&
          nv.value.int_value > 0) {
        const int64_t hi_i = std::max<int64_t>(
            1, std::min<int64_t>(nv.value.int_value,
                                 ClampPosToInt64(std::ceil(part_rows))));
        return plan_detail::MakeUniformIntRangeStats(1, hi_i, out_rows, 0);
      }
    }
    return ColumnStats(vt);
  }

  if (fn == "PERCENT_RANK" || fn == "CUME_DIST") {
    if (part_rows <= 1.0 || call.order_by.empty()) {
      const Value v(fn == "PERCENT_RANK" ? 0.0 : 1.0);
      return ColumnStats::FromRawParts(ValueType::kDouble, out_rows, 0, 1, {},
                                       {ValueFrequency{v, out_rows, false}},
                                       {ValueFrequency{v, out_rows, false}},
                                       {ValueFrequency{v, out_rows, false}},
                                       0.0, 0.0, 0.0, 8.0, 0, false, true);
    }
    const double lo = fn == "PERCENT_RANK" ? 0.0 : (1.0 / part_rows);
    const size_t ndv = std::clamp<size_t>(ClampToSize(part_rows), 1, out_rows);
    const size_t rep = std::max<size_t>(1, out_rows / ndv);
    return ColumnStats::FromRawParts(
        ValueType::kDouble, out_rows, 0, ndv,
        {HistogramBucket{Value(lo), Value(1.0), out_rows, ndv, rep}},
        {ValueFrequency{Value(lo), 0, false}},
        {ValueFrequency{Value(1.0), 0, false}}, {}, 0.0, 0.0, 0.0, 8.0, 0,
        false, true);
  }

  if (call.where_filter != nullptr || call.distinct ||
      call.inner_limit.has_value() ||
      call.exclusion != WindowFrameExclusion::kNone) {
    return ColumnStats(vt);
  }

  if (fn == "COUNT" || fn == "COUNTIF") {
    const int64_t hi_i =
        std::max<int64_t>(1, ClampPosToInt64(std::ceil(part_rows)));
    if (is_count_star && whole_partition) {
      const double var_k =
          partitions > 1.0 ? part_rows * (1.0 - (1.0 / partitions)) : 0.0;
      const double hi_d =
          partitions > 1.0 ? std::max(part_rows, static_cast<double>(in_rows) -
                                                     (partitions - 1.0))
                           : part_rows;
      return plan_detail::MakeBoundedNormalStats(
          ValueType::kInt64, out_rows, 0, part_rows, var_k,
          partitions > 1.0 ? 1.0 : part_rows, hi_d, out_rows);
    }
    if (is_count_star && !call.has_frame) {
      return plan_detail::MakeUniformIntRangeStats(1, hi_i, out_rows, 0);
    }
    return plan_detail::MakeUniformIntRangeStats(0, hi_i, out_rows, 0);
  }

  if (vt == ValueType::kNull || call.args.empty() || !call.args[0] ||
      call.args[0]->Type() != TypeTag::kColumnValue) {
    return ColumnStats(vt);
  }
  const int off =
      child_schema.Offset(call.args[0]->AsColumnValue().GetColumnName());
  if (off < 0 || !std::cmp_less(off, child_stats.Columns()) ||
      !std::cmp_less(off, scaled_stats.Columns())) {
    return ColumnStats(vt);
  }
  const auto uoff = static_cast<size_t>(off);
  const ColumnStats& arg_cs = child_stats.Column(uoff);
  if (arg_cs.Unmeasured()) {
    return ColumnStats(vt);
  }

  if (fn == "LAG" || fn == "LEAD") {
    if (arg_cs.Type() != vt) {
      return ColumnStats(vt);
    }
    uint64_t lag_off = 1;
    if (call.args.size() >= 2) {
      if (!call.args[1] || call.args[1]->Type() != TypeTag::kConstantValue ||
          ContainsParameterSlot(call.args[1])) {
        return ColumnStats(vt);
      }
      const Value& ov = call.args[1]->AsConstantValue().GetValue();
      if (ov.type != ValueType::kInt64 ||
          (!ov.IsUnsigned() && ov.value.int_value < 0)) {
        return ColumnStats(vt);
      }
      lag_off = static_cast<uint64_t>(ov.value.int_value);
    }
    const bool has_non_null_default =
        call.args.size() >= 3 && call.args[2] &&
        !(call.args[2]->Type() == TypeTag::kConstantValue &&
          !ContainsParameterSlot(call.args[2]) &&
          call.args[2]->AsConstantValue().GetValue().IsNull());
    ColumnStats out = scaled_stats.Column(uoff);
    out.ClearLayoutProofs();
    out.SetHll(nullptr);
    if (has_non_null_default) {
      ColumnStats prior = out.UntransformedPrior();
      const size_t nn = prior.NonNullCount();
      const size_t ndv = nn == 0 ? 0 : std::min(nn, prior.Distinct() + 1);
      prior.SetCounts(nn, out_rows > nn ? out_rows - nn : 0, ndv);
      return prior;
    }
    const double missing_frac =
        std::clamp(static_cast<double>(lag_off) / part_rows, 0.0, 1.0);
    const double keep_frac = 1.0 - missing_frac;
    const size_t orig_nn = out.NonNullCount();
    const size_t new_nn = std::min(
        out_rows, ClampToSize(static_cast<double>(orig_nn) * keep_frac));
    if (orig_nn > 0 && new_nn < orig_nn) {
      out *= (static_cast<double>(new_nn) / static_cast<double>(orig_nn));
    }
    const size_t new_ndv =
        new_nn == 0 ? 0 : std::clamp<size_t>(out.Distinct(), 1, new_nn);
    out.SetCounts(new_nn, out_rows - new_nn, new_ndv);
    out.ClearLayoutProofs();
    return out;
  }

  if (fn == "MIN" || fn == "MAX" || fn == "FIRST_VALUE" || fn == "LAST_VALUE" ||
      fn == "NTH_VALUE") {
    if (arg_cs.Type() != vt) {
      return ColumnStats(vt);
    }
    ColumnStats out = scaled_stats.Column(uoff);
    out.ClearLayoutProofs();
    out.SetHll(nullptr);
    if (whole_partition && out.NonNullCount() > 0) {
      const size_t part_cap = std::max<size_t>(1, ClampToSize(partitions));
      const size_t ndv = std::clamp<size_t>(std::min(out.Distinct(), part_cap),
                                            1, out.NonNullCount());
      out.SetCounts(out.NonNullCount(), out.NullCount(), ndv);
    }
    return out;
  }

  if ((fn == "SUM" || fn == "AVG") && call.args.size() == 1) {
    const Column& arg_col = child_schema.GetColumn(uoff);
    const bool valid_vt =
        fn == "SUM" ? ((vt == ValueType::kInt64 && !arg_col.IsUnsigned()) ||
                       vt == ValueType::kDouble || vt == ValueType::kNumeric)
                    : (vt == ValueType::kDouble || vt == ValueType::kNumeric);
    if (!valid_vt) {
      return ColumnStats(vt);
    }
    const double arg_nn = static_cast<double>(arg_cs.NonNullCount());
    const double arg_tot = arg_nn + static_cast<double>(arg_cs.NullCount());
    if (arg_cs.NonNullCount() == 0 || arg_tot <= 0.0) {
      return ColumnStats::FromRawParts(vt, 0, out_rows, 0, {}, {}, {}, {}, 0.0,
                                       0.0, 0.0, 0.0, 0, false, true);
    }
    const auto mom = plan_detail::ExtractNumericMoments(arg_cs);
    if (!mom.has_value()) {
      return ColumnStats(vt);
    }
    const double p_nn = std::clamp(arg_nn / arg_tot, 0.0, 1.0);
    const double frame_rows =
        whole_partition ? part_rows : std::max(1.0, 0.5 * part_rows);
    const size_t null_cnt =
        p_nn >= 1.0 ? 0
                    : std::min(out_rows - 1,
                               ClampToSize(static_cast<double>(out_rows) *
                                           std::pow(1.0 - p_nn, frame_rows)));
    const size_t nn = out_rows - null_cnt;
    const double k_eff = std::max(1.0, frame_rows * p_nn);
    const size_t max_ndv =
        whole_partition ? std::max<size_t>(1, ClampToSize(partitions)) : nn;
    if (fn == "AVG") {
      const double var_a = (whole_partition && partitions <= 1.0)
                               ? 0.0
                               : (mom->variance / k_eff);
      return plan_detail::MakeBoundedNormalStats(vt, nn, null_cnt, mom->mean,
                                                 var_a, mom->min_value,
                                                 mom->max_value, max_ndv);
    }
    const double var_k = whole_partition ? (partitions > 1.0 ? k_eff : 0.0)
                                         : ((k_eff * k_eff) / 3.0);
    const double k_hi = std::max(1.0, part_rows);
    const double k_lo = (whole_partition && partitions <= 1.0) ? k_hi : 1.0;
    const double lo_s =
        std::min({k_lo * mom->min_value, k_hi * mom->min_value,
                  k_lo * mom->max_value, k_hi * mom->max_value});
    const double hi_s =
        std::max({k_lo * mom->min_value, k_hi * mom->min_value,
                  k_lo * mom->max_value, k_hi * mom->max_value});
    const double var_s =
        (whole_partition && partitions <= 1.0)
            ? 0.0
            : ((k_eff * mom->variance) + (var_k * mom->mean * mom->mean));
    return plan_detail::MakeBoundedNormalStats(
        vt, nn, null_cnt, k_eff * mom->mean, var_s, lo_s, hi_s, max_ndv);
  }

  return ColumnStats(vt);
}

TableStatistics BuildWindowStats(const Plan& child, const Schema& schema,
                                 const std::vector<NamedExpression>& outputs,
                                 std::optional<size_t> ranking_limit) {
  if (!child) {
    return plan_detail::MakeSchemaStats(schema, 0);
  }
  const Schema& child_schema = child->GetSchema();
  const size_t child_width = child_schema.ColumnCount();
  const TableStatistics& child_stats = child->GetStats();
  const size_t in_rows = child->EmitRowCount();
  const size_t out_rows = WindowPlan::EstimateOutputRows(
      in_rows, &child_stats, &child_schema, outputs, ranking_limit);
  const TableStatistics scaled =
      (out_rows != child_stats.Rows())
          ? child_stats.ScaleCardinality(out_rows, /*is_subset=*/true)
          : child_stats;
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  std::vector<int> out_to_src(schema.ColumnCount(), -1);
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (i < child_width && i < scaled.Columns()) {
      const ColumnStats& orig = scaled.Column(i);
      ColumnStats c = orig;
      const bool keep_norms = orig.NormsExactUpper();
      const bool keep_linf = orig.LinfExactUpper();
      c.ClearLayoutProofs();
      if (keep_norms || keep_linf) {
        c.SetNormsV9(orig.DegreeL1Norm(), orig.DegreeL2Norm(),
                     orig.DegreeL4Norm(), orig.DegreeLinfNorm(),
                     orig.DegreeL2Est(), keep_norms, keep_linf);
      }
      cols.push_back(std::move(c));
      out_to_src[i] = static_cast<int>(i);
    } else if (i >= child_width && (i - child_width) < outputs.size()) {
      cols.push_back(DeriveWindowOutputStats(
          outputs[i - child_width].expression, child_schema, child_stats,
          scaled, in_rows, out_rows, ranking_limit));
    } else {
      cols.emplace_back(schema.GetColumn(i).Type());
    }
  }
  TableStatistics out(schema);
  out.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
             scaled.IsMeasured(),
             /*row_sample=*/nullptr,
             plan_detail::RemapFunctionalDeps(child_stats.FunctionalDeps(),
                                              out_to_src));
  return out;
}

}  // namespace

size_t WindowPlan::EstimateOutputRows(
    size_t in_rows, const TableStatistics* child_stats,
    const Schema* child_schema,
    const std::vector<NamedExpression>& window_outputs,
    std::optional<size_t> ranking_limit) {
  if (in_rows == 0) {
    return 0;
  }
  if (!ranking_limit.has_value()) {
    return in_rows;
  }
  if (*ranking_limit == 0) {
    return 0;
  }
  const auto in_d = static_cast<double>(in_rows);
  const auto k = static_cast<double>(*ranking_limit);
  bool found_rank = false;
  double best = 0.0;
  for (const NamedExpression& item : window_outputs) {
    if (!item.expression ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      continue;
    }
    const auto& call = item.expression->AsWindowFunctionCallExpression();
    const std::string fn = AsciiToUpper(call.function);
    if (fn != "ROW_NUMBER" && fn != "RANK" && fn != "DENSE_RANK") {
      continue;
    }
    found_rank = true;
    bool part_measured = false;
    const double partitions = EstimatePartitions(
        in_rows, child_stats, child_schema, call.partition_by, &part_measured);
    if (!part_measured) {
      return in_rows;
    }
    const double part_rows = std::max(1.0, in_d / partitions);
    double per_part = part_rows;
    if (fn == "ROW_NUMBER") {
      per_part = std::min(part_rows, k);
    } else {
      bool peer_measured = false;
      const double peers = EstimatePeersPerPartition(
          in_rows, partitions, child_stats, child_schema, call, &peer_measured);
      if (!peer_measured) {
        return in_rows;
      }
      const double g = std::max(1.0, part_rows / peers);
      per_part = (fn == "RANK") ? std::min(part_rows, std::ceil(k / g) * g)
                                : std::min(part_rows, k * g);
    }
    best = std::max(best, partitions * per_part);
  }
  if (!found_rank || !std::isfinite(best) || best >= in_d) {
    return in_rows;
  }
  return std::clamp<size_t>(ClampToSize(best), 1, in_rows);
}

WindowPlan::WindowPlan(Plan child, std::vector<NamedExpression> window_outputs,
                       WindowMemoryPolicy memory,
                       std::optional<size_t> ranking_limit,
                       std::optional<size_t> ranking_limit_slot)
    : child_(std::move(child)),
      window_outputs_(std::move(window_outputs)),
      schema_(BuildWindowSchema(child_ ? child_->GetSchema() : Schema(),
                                window_outputs_)),
      stats_(BuildWindowStats(child_, schema_, window_outputs_, ranking_limit)),
      memory_(memory),
      ranking_limit_(ranking_limit),
      ranking_limit_slot_(ranking_limit_.has_value() ? ranking_limit_slot
                                                     : std::nullopt) {}

bool WindowPlan::CallsShareOnePartitionKey() const {
  if (window_outputs_.empty()) {
    return false;
  }
  const std::vector<Expression>* shared = nullptr;
  const auto expr_text = [](const Expression& e) {
    return e ? e->ToString() : std::string();
  };
  for (const NamedExpression& item : window_outputs_) {
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return false;
    }
    const auto& part =
        item.expression->AsWindowFunctionCallExpression().partition_by;
    if (shared == nullptr) {
      shared = &part;
    } else if (!std::ranges::equal(part, *shared, {}, expr_text, expr_text)) {
      return false;
    }
  }
  return true;
}

bool WindowPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                             const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool WindowPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  // Spill-capable windows emit one spill partition at a time (unordered).
  if (SpillCapable()) {
    return expressions.empty() && ascending.empty() && nulls_first.empty();
  }
  return child_ == nullptr
             ? (expressions.empty() && ascending.empty())
             : child_->IsOrderedBy(expressions, ascending, nulls_first);
}

void WindowPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << ToString();
  if (SpillCapable()) {
    output << " (spill: partitions=" << memory_.spill_partition_count
           << ", budget=" << memory_.memory_budget_bytes << ")";
  }
  output << "\n" << Indent(static_cast<size_t>(indent) + 2);
  if (child_ != nullptr) {
    DumpChild(output, *child_, indent + 2);
  }
}

bool WindowPlan::ContainsParameterSlots() const {
  return (child_ != nullptr && child_->ContainsParameterSlots()) ||
         std::ranges::any_of(window_outputs_, [](const NamedExpression& out) {
           return ContainsParameterSlot(out.expression);
         });
}

bool WindowPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                       size_t* cursor,
                                       std::vector<Expression>* slots) {
  return std::ranges::all_of(window_outputs_,
                             [&](NamedExpression& out) {
                               return CollectParameterSlots(&out.expression,
                                                            slots);
                             }) &&
         (child_ == nullptr ||
          child_->InstallParameterSlots(parameters, cursor, slots));
}

std::string WindowPlan::ToString() const {
  std::ostringstream output;
  output << "Window: [";
  for (size_t i = 0; i < window_outputs_.size(); ++i) {
    if (i > 0) {
      output << ", ";
    }
    output << window_outputs_[i].name;
  }
  output << "]";
  if (ranking_limit_.has_value()) {
    output << " (ranking_limit=" << *ranking_limit_;
    if (ranking_limit_slot_.has_value()) {
      output << ", slot=" << *ranking_limit_slot_;
    }
    output << ")";
  }
  return output.str();
}

}  // namespace tinylamb
