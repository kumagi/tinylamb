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

constexpr size_t kExactValuesStatsMaxRows = 1024;

bool CanCollectExactStats(const Schema& schema, const std::vector<Row>& rows) {
  const size_t ncols = schema.ColumnCount();
  if (ncols == 0 || rows.size() > kExactValuesStatsMaxRows) {
    return false;
  }
  for (size_t i = 0; i < ncols; ++i) {
    const Column& col = schema.GetColumn(i);
    const ValueType vt = col.Type();
    if (vt == ValueType::kNull || vt == ValueType::kArray ||
        vt == ValueType::kStruct || col.IsVector()) {
      return false;
    }
  }
  for (const Row& row : rows) {
    for (size_t i = 0; i < ncols; ++i) {
      const Value& v = row.values_[i];
      if (!v.IsNull() && v.type != schema.GetColumn(i).Type()) {
        return false;
      }
    }
  }
  return true;
}

TableStatistics MakeStats(const Schema& schema, const std::vector<Row>& rows) {
  TableStatistics stats(schema);
  if (rows.empty()) {
    std::vector<ColumnStats> columns;
    columns.reserve(schema.ColumnCount());
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const Column& col = schema.GetColumn(i);
      columns.push_back(ColumnStats::FromRawParts(
          col.Type(), 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0,
          col.GetCollation(), /*norms_exact_upper=*/true,
          /*is_measured=*/true));
    }
    stats.Assign(0, std::move(columns), /*layout_generation=*/0,
                 /*is_measured=*/true);
    return stats;
  }
  if (CanCollectExactStats(schema, rows)) {
    StreamingStatsCollector collector(schema);
    for (const Row& row : rows) {
      collector.AddRow(row);
      if (collector.BudgetExceeded()) {
        break;
      }
    }
    if (!collector.BudgetExceeded()) {
      stats.Assign(rows.size(), collector.FinishStats(),
                   /*layout_generation=*/0, /*is_measured=*/true);
      return stats;
    }
  }
  std::vector<ColumnStats> columns;
  columns.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    columns.emplace_back(schema.GetColumn(i).Type());
  }
  stats.Assign(rows.size(), std::move(columns), /*layout_generation=*/0,
               /*is_measured=*/false);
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
      stats_(schema_) {
  for (const Row& row : *rows_) {
    if (row.values_.size() != schema_.ColumnCount()) {
      CHECK_MSG(false, "ValuesPlan row/schema width mismatch: row=" +
                           std::to_string(row.values_.size()) +
                           " schema=" + std::to_string(schema_.ColumnCount()));
    }
  }
  stats_ = MakeStats(schema_, *rows_);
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

DummyScanPlan::DummyScanPlan() : schema_("", {}), stats_(schema_) {
  stats_.Assign(1, {}, /*layout_generation=*/0, /*is_measured=*/true);
}

void DummyScanPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "DummyScan (one row)";
}

std::string DummyScanPlan::ToString() const { return "DummyScan (one row)"; }

}  // namespace tinylamb
