/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/unnest_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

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
  const size_t out_rows =
      plan_detail::SatMul(child_ ? child_->EmitRowCount() : 1, 10);
  if (child_ && child_->GetSchema().ColumnCount() > 0 &&
      child_->GetStats().Columns() > 0) {
    TableStatistics scaled =
        child_->GetStats().ScaleCardinality(out_rows, /*is_subset=*/false);
    scaled.ClearLayoutProofs();
    const size_t child_width =
        std::min(child_->GetSchema().ColumnCount(), schema_.ColumnCount());
    std::vector<ColumnStats> cols;
    cols.reserve(schema_.ColumnCount());
    for (size_t i = 0; i < schema_.ColumnCount(); ++i) {
      if (i < child_width && i < scaled.Columns()) {
        cols.push_back(scaled.Column(i));
      } else {
        cols.emplace_back(schema_.GetColumn(i).Type());
      }
    }
    stats_ = TableStatistics(schema_);
    stats_.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
                  child_->GetStats().IsMeasured() ? std::optional<bool>(true)
                                                  : std::nullopt);
  } else {
    stats_ = plan_detail::MakeSchemaStats(schema_, out_rows);
  }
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
