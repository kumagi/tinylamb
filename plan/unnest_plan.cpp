/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/unnest_plan.hpp"

#include <cstddef>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

TableStatistics MakeStats(const Schema& schema, size_t rows) {
  std::vector<ColumnStats> columns;
  columns.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    columns.emplace_back(schema.GetColumn(i).Type());
  }
  TableStatistics stats(schema);
  stats.Assign(rows, std::move(columns));
  return stats;
}

// Returns the pair (full output schema, unnest-produced section): the section
// is what UnnestExecutor emits per row, while the full schema additionally
// carries the driving child's columns.  A caller-supplied schema is always
// the section (the executor prepends the child row), so it is concatenated
// unconditionally; duplicate names between child and section (two unaliased
// UNNESTs) must not collapse the join.
std::pair<Schema, Schema> BuildUnnestSchema(const Plan& child,
                                            const std::string& alias,
                                            const std::string& offset_alias,
                                            const Schema& schema) {
  if (schema.ColumnCount() > 0) {
    if (child && child->GetSchema().ColumnCount() > 0) {
      return {child->GetSchema() + schema, schema};
    }
    return {schema, schema};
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

UnnestPlan::UnnestPlan(
    Plan child, Expression unnest_expr, std::string alias,
    std::string offset_alias,
    Schema schema  // NOLINT(performance-unnecessary-value-param)
    )
    : child_(std::move(child)),
      unnest_expr_(std::move(unnest_expr)),
      alias_(std::move(alias)),
      offset_alias_(std::move(offset_alias)),
      unnest_section_(Schema("", {})),
      schema_(Schema("", {})),
      stats_(Schema("", {})) {
  // `schema` is a sink consumed by schema construction; the declaration in
  // unnest_plan.hpp takes it by value, so keep by-value here.
  auto built = BuildUnnestSchema(child_, alias_, offset_alias_, schema);
  unnest_section_ = std::move(built.second);
  schema_ = std::move(built.first);
  const size_t child_rows = child_ ? child_->EmitRowCount() : 1;
  const size_t estimated = child_rows > std::numeric_limits<size_t>::max() / 10
                               ? std::numeric_limits<size_t>::max()
                               : child_rows * 10;
  stats_ = MakeStats(schema_, estimated);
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
