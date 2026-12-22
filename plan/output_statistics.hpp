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

namespace tinylamb::plan_detail {

// Canonical per-column serialized/in-memory width estimate shared by
// EstimateSchemaRowBytes, EffectiveEstimatedRowBytes, and
// ProductPlan::BuildLeft().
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
// per-column measured AvgWidthBytes when available, else EstimateColumnBytes).
[[nodiscard]] inline size_t EstimatePlanRowBytes(
    const Schema& schema, const TableStatistics* stats,
    size_t floor_bytes = 64) noexcept {
  if (schema.ColumnCount() == 0) {
    return floor_bytes;
  }
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t total = 16;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    size_t w = 0;
    if (stats != nullptr && i < stats->Columns()) {
      const double avg_w = stats->Column(i).AvgWidthBytes();
      if (avg_w > 0.0 && std::isfinite(avg_w)) {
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
// Remaps `src` functional dependencies through a projection where
// `out_to_src[i]` is the passthrough source column index for output slot `i`,
// or -1 when slot `i` is computed/non-passthrough. Drops any FD referencing a
// dropped or non-passthrough column; returns nullptr when no FD survives.
std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
RemapFunctionalDeps(const std::vector<stats::FunctionalDependencyStat>* src,
                    std::span<const int> out_to_src);
// Shared by physical plans and bound instructions exposed to a parent memo.
TableStatistics ProjectedStats(const TableStatistics& input,
                               const Schema& source,
                               const std::vector<NamedExpression>& columns,
                               const Schema& output);
TableStatistics GroupedStats(const TableStatistics& input, const Schema& source,
                             const std::vector<NamedExpression>& keys,
                             const Schema& output, size_t rows);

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
