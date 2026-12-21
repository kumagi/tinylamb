/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#define TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "common/join_kind.hpp"
#include "expression/named_expression.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"

namespace tinylamb::plan_detail {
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
