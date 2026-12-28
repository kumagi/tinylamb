/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#define TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "common/join_kind.hpp"
#include "expression/named_expression.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class Table;
}  // namespace tinylamb

namespace tinylamb::plan_detail {

// ANALYZE on an empty table still measures its columns, but their zero counts
// describe no part of the population once rows have been inserted.
[[nodiscard]] inline bool HasUsableMeasuredColumns(
    const TableStatistics& st) noexcept {
  return st.IsMeasured() && (st.Rows() > 0 || st.LiveRows() == 0);
}

// Canonical per-column serialized/in-memory width estimate shared by
// EstimatePlanRowBytes, EstimateSchemaRowBytes, EffectiveEstimatedRowBytes,
// and ProductPlan::BuildLeft().
[[nodiscard]] inline size_t EstimateColumnBytes(const Column& c) noexcept {
  if (c.IsVector()) {
    return std::max<size_t>(
        32, (static_cast<size_t>(c.VectorDimension()) * sizeof(float)) + 16);
  }
  switch (c.Type()) {
    case ValueType::kNumeric:
    case ValueType::kInterval:
      return 24;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      return 16;
    case ValueType::kTime:
      return 8;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return c.MaxLength() > 0 ? 24 + static_cast<size_t>(std::clamp<uint64_t>(
                                          c.MaxLength() / 2, 16, 4096))
                               : 64;
    case ValueType::kArray:
    case ValueType::kStruct:
      return 128;
    default:
      return 8;
  }
}

// Canonical row-width estimate (16-byte fixed row/hash-entry header plus
// per-column measured AvgWidthBytes when `lookup_stats(i)` returns a column
// with a positive finite width, else EstimateColumnBytes). Sets `*any_measured`
// (when non-null) if at least one column used a measured `AvgWidthBytes`.
template <typename Lookup>
[[nodiscard]] inline size_t EstimatePlanRowBytesWith(
    const Schema& schema, Lookup&& lookup_stats, size_t floor_bytes = 64,
    bool* any_measured = nullptr) noexcept(noexcept(lookup_stats(size_t{0}))) {
  if (any_measured != nullptr) {
    *any_measured = false;
  }
  if (schema.ColumnCount() == 0) {
    return floor_bytes;
  }
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t total = 16;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    size_t w = 0;
    if (const ColumnStats* cs = lookup_stats(i); cs != nullptr) {
      const double avg_w = cs->AvgWidthBytes();
      if (avg_w > 0.0 && std::isfinite(avg_w)) {
        if (any_measured != nullptr) {
          *any_measured = true;
        }
        if (avg_w >= 1e15) {
          return kMax;
        }
        w = std::max<size_t>(1, static_cast<size_t>(std::ceil(avg_w)));
      }
    }
    if (w == 0) {
      w = EstimateColumnBytes(schema.GetColumn(i));
    }
    if (total > kMax - w) {
      return kMax;
    }
    total += w;
  }
  return std::max(floor_bytes, total);
}

// Canonical row-width estimate (16-byte fixed row/hash-entry header plus
// per-column measured AvgWidthBytes when available, else EstimateColumnBytes).
[[nodiscard]] inline size_t EstimatePlanRowBytes(
    const Schema& schema, const TableStatistics* stats,
    size_t floor_bytes = 64) noexcept {
  return EstimatePlanRowBytesWith(
      schema,
      [stats](size_t i) noexcept -> const ColumnStats* {
        return (stats != nullptr && i < stats->Columns()) ? &stats->Column(i)
                                                          : nullptr;
      },
      floor_bytes);
}

// Physical-footprint row-count hint for an unanalyzed (unmeasured, 0-row)
// table, shared by ProductPlan::BuildRows, BuildFullScanAlt, and
// EstimateLogicalLeafCardinality so unmeasured tables are not priced as empty.
[[nodiscard]] size_t EstimateUnmeasuredTableRows(const Table& table);

// Estimates rows surviving `pred` against `st.LiveRows()` without
// double-scaling out-of-range (OOR) extrapolation terms (which
// `EstimateSelectivity` already scales by `OorModificationCount()` relative to
// `Rows()`).
[[nodiscard]] inline double EstimateLiveFilteredRows(const TableStatistics& st,
                                                     const Schema& sc,
                                                     const Expression& pred) {
  const size_t base = st.Rows();
  const size_t live = st.LiveRows();
  if (live == 0) {
    return 0.0;
  }
  const double dlive = static_cast<double>(live);
  if (!pred) {
    return dlive;
  }
  const double raw_sel = st.EstimateSelectivity(sc, pred);
  if (!(raw_sel > 0.0) || !std::isfinite(raw_sel)) {
    return 0.0;
  }
  const double sel = std::min(1.0, raw_sel);
  if (live == base || base == 0 || st.OorModificationCount() == 0) {
    return std::clamp(dlive * sel, 0.0, dlive);
  }
  // Keep `ModificationCount()` unchanged while zeroing `OorModificationCount()`
  // so exact full-sample guards in `EstimateSelectivity` stay identical.
  TableStatistics no_oor = st;
  no_oor.SetDeletedModificationCount(st.ModificationCount());
  const double raw_no_oor = no_oor.EstimateSelectivity(sc, pred);
  const double sel_no_oor = (raw_no_oor > 0.0 && std::isfinite(raw_no_oor))
                                ? std::min(1.0, raw_no_oor)
                                : 0.0;
  if (sel > sel_no_oor + 1e-12) {
    return std::clamp(
        std::max(static_cast<double>(base) * sel, dlive * sel_no_oor), 0.0,
        dlive);
  }
  return std::clamp(dlive * sel, 0.0, dlive);
}
// Remaps `src` functional dependencies through a projection where
// `out_to_src[i]` is the passthrough source column index for output slot `i`,
// or -1 when slot `i` is computed/non-passthrough. Drops any FD referencing a
// dropped or non-passthrough column; returns nullptr when no FD survives.
std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
RemapFunctionalDeps(const std::vector<stats::FunctionalDependencyStat>* src,
                    std::span<const int> out_to_src);
// Remaps `src` row sample through a column projection where `out_to_src[i]` is
// the passthrough source column index for output slot `i`, or -1 for an
// unavailable/computed slot (stored as NULL and marked truncated). Preserves
// per-column truncation bits and returns nullptr when empty, width-mismatched,
// or when every output column is truncated.
std::shared_ptr<const RowSampleData> RemapRowSample(
    const RowSampleData* src, std::span<const int> out_to_src);
// Estimates the number of distinct tuples produced by `exprs` over `stats` /
// `schema` (NULL counts as one group). Delegates bare columns to
// TableStatistics::EstimateDistinctRows (preserving FD elimination), skips
// constants and deterministic expressions whose touched columns are already
// covered by bare columns, applies domain caps (boolean/comparison, modulo,
// EXTRACT, constant-result CASE), and combines remaining terms with
// exponential backoff (weight *= 0.5). Returns 0.0 when stats.Rows() == 0 and
// 1.0 when `exprs` is empty on a non-empty input.
[[nodiscard]] double EstimateDistinctExprs(const TableStatistics& stats,
                                           const Schema& schema,
                                           std::span<const Expression> exprs);
// Builds measured kInt64 ColumnStats uniformly distributed over [lo, hi] (with
// a single MCV when lo >= hi, or a single HistogramBucket plus synthetic
// count == 0 boundary values when lo < hi).
[[nodiscard]] ColumnStats MakeUniformIntRangeStats(int64_t lo, int64_t hi,
                                                   size_t non_null_count,
                                                   size_t null_count);

struct NumericMoments {
  double mean{0.0};
  double variance{0.0};
  double min_value{0.0};
  double max_value{0.0};
};

// Extracts finite (mean, variance, min, max) from a measured numeric
// ColumnStats (kInt64, kDouble, kNumeric) using MCVs and histogram buckets
// (falling back to a uniform distribution over [lowest, highest]).
[[nodiscard]] std::optional<NumericMoments> ExtractNumericMoments(
    const ColumnStats& cs);

// Builds measured numeric ColumnStats (kInt64 signed, kDouble, or kNumeric)
// approximating a normal distribution with (mean, variance) clamped to
// [lo, hi] using up to 8 octile histogram buckets (or a single MCV when
// degenerate). Returns unmeasured ColumnStats(type) on non-finite/unencodable
// inputs.
[[nodiscard]] ColumnStats MakeBoundedNormalStats(ValueType type,
                                                 size_t non_null_count,
                                                 size_t null_count, double mean,
                                                 double variance, double lo,
                                                 double hi, size_t max_ndv);

// Shared by physical plans and bound instructions exposed to a parent memo.
TableStatistics ProjectedStats(const TableStatistics& input,
                               const Schema& source,
                               const std::vector<NamedExpression>& columns,
                               const Schema& output);
TableStatistics GroupedStats(
    const TableStatistics& input, const Schema& source,
    const std::vector<NamedExpression>& keys, const Schema& output, size_t rows,
    const std::vector<NamedExpression>& aggregates = {});

struct JoinedStatsOptions {
  const std::vector<bool>* key_null_safe{nullptr};
  // Unmatched preserved-side rows emitted with NULL-padded opposite columns on
  // LEFT / RIGHT / FULL outer joins.
  std::optional<size_t> unmatched_left{};
  std::optional<size_t> unmatched_right{};
  // True when the named side is proven unique on the join keys (including NULL
  // uniqueness for null-safe keys), so the opposite side's row multiplicity
  // cannot expand.
  bool left_unique_on_keys{false};
  bool right_unique_on_keys{false};
};

TableStatistics JoinedStats(const TableStatistics& left,
                            const Schema& left_schema,
                            const TableStatistics& right,
                            const Schema& right_schema, JoinKind kind,
                            size_t out_rows,
                            const std::vector<ColumnName>& left_keys = {},
                            const std::vector<ColumnName>& right_keys = {},
                            const JoinedStatsOptions& options = {});
}  // namespace tinylamb::plan_detail
#endif
