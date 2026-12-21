/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "plan/group_by_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <ostream>
#include <utility>
#include <vector>

#include "expression/column_value.hpp"
#include "expression/statement.hpp"

namespace tinylamb {
namespace {

size_t EstimateGroupByRows(const Plan& child, const SelectStatement* statement,
                           bool grouped, std::optional<size_t> finite_limit) {
  const auto cap = [&](size_t rows) {
    return finite_limit ? std::min(rows, *finite_limit) : rows;
  };
  if (!grouped) {
    return cap(1);
  }
  if (!child) {
    return 0;
  }
  const size_t input_rows = child->EmitRowCount();
  if (input_rows == 0 || statement == nullptr || statement->GroupBy().empty() ||
      statement->IsGroupByAll() || statement->IsGroupAll()) {
    return cap(input_rows);
  }
  const TableStatistics& stats = child->GetStats();
  if (!stats.IsMeasured() || stats.Rows() != input_rows) {
    return cap(input_rows);
  }
  const Schema& child_schema = child->GetSchema();
  const auto& keys = statement->GroupBy();
  std::vector<size_t> slots;
  slots.reserve(keys.size());
  for (const Expression& key : keys) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return cap(input_rows);
    }
    const int off = child_schema.Offset(key->AsColumnValue().GetColumnName());
    if (off < 0 || std::cmp_greater_equal(off, stats.Columns())) {
      return cap(input_rows);
    }
    const auto idx = static_cast<size_t>(off);
    if (!stats.Column(idx).IsMeasured()) {
      return cap(input_rows);
    }
    slots.push_back(idx);
  }
  // HAVING / QUALIFY can only drop groups and may reference aggregates or
  // select-list aliases absent from child_schema, so keep the pre-HAVING
  // distinct-group estimate rather than falling back to input_rows. ROLLUP,
  // CUBE, and GROUPING SETS are lowered to UNION ALL in the AST visitor; any
  // non-column grouping item returns above.
  const double groups = std::ceil(stats.EstimateDistinctRows(slots));
  size_t base = input_rows;
  if (std::isfinite(groups) && groups > 0.0 &&
      groups < static_cast<double>(input_rows)) {
    base = static_cast<size_t>(groups);
  }
  return cap(base);
}

}  // namespace

GroupByPlan::GroupByPlan(Plan child,
                         std::shared_ptr<const SelectStatement> statement,
                         Schema output_schema, bool grouped,
                         std::optional<size_t> finite_limit)
    : child_(std::move(child)),
      statement_(std::move(statement)),
      output_schema_(std::move(output_schema)),
      grouped_(grouped),
      stats_(plan_detail::MakeSchemaStats(
          output_schema_, EstimateGroupByRows(child_, statement_.get(),
                                              grouped_, finite_limit))) {}

void GroupByPlan::Dump(std::ostream& o, int indent) const {
  o << std::string(static_cast<size_t>(std::max(indent, 0)), ' ')
    << "GroupByFinish:";
  // A plan built without a statement (e.g. a unit-test harness) has no
  // grouping keys to report.
  if (statement_ != nullptr) {
    o << " group_keys=" << statement_->GroupBy().size();
  }
  o << '\n';
  DumpChild(o, *child_, indent + 2);
}

}  // namespace tinylamb
