/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "values_plan.hpp"

#include <cstddef>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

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

}  // namespace

ValuesPlan::ValuesPlan(Schema schema, std::vector<Row> rows)
    : ValuesPlan(std::move(schema),
                 std::make_shared<const std::vector<Row>>(std::move(rows))) {}

ValuesPlan::ValuesPlan(Schema schema,
                       std::shared_ptr<const std::vector<Row>> rows)
    : schema_(std::move(schema)),
      rows_(rows ? std::move(rows)
                 : std::make_shared<const std::vector<Row>>()),
      stats_(MakeStats(schema_, rows_->size())) {
  for (const Row& row : *rows_) {
    if (row.values_.size() != schema_.ColumnCount()) {
      CHECK_MSG(false, "ValuesPlan row/schema width mismatch: row=" +
                           std::to_string(row.values_.size()) +
                           " schema=" + std::to_string(schema_.ColumnCount()));
    }
  }
}

bool ValuesPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                             const std::vector<bool>& ascending) const {
  return expressions.empty() && ascending.empty();
}

void ValuesPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent))
         << "Values (rows=" << Rows().size() << ")";
}

std::string ValuesPlan::ToString() const {
  return "Values (rows=" + std::to_string(Rows().size()) + ")";
}

DummyScanPlan::DummyScanPlan()
    : schema_("", {}), stats_(MakeStats(schema_, 1)) {}

void DummyScanPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "DummyScan (one row)";
}

std::string DummyScanPlan::ToString() const { return "DummyScan (one row)"; }

}  // namespace tinylamb
