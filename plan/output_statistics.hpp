/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#define TINYLAMB_PLAN_OUTPUT_STATISTICS_HPP
#include <vector>

#include "expression/named_expression.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::plan_detail {
// Shared by physical plans and bound instructions exposed to a parent memo.
TableStatistics ProjectedStats(const TableStatistics& input,
                               const Schema& source,
                               const std::vector<NamedExpression>& columns,
                               const Schema& output);
TableStatistics GroupedStats(const TableStatistics& input, const Schema& source,
                             const std::vector<NamedExpression>& keys,
                             const Schema& output, size_t rows);
}  // namespace tinylamb::plan_detail
#endif
