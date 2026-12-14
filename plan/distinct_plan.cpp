/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "distinct_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

size_t ClampEstimatedRows(double estimated, size_t max_rows) {
  const double rounded = std::ceil(estimated);
  if (!std::isfinite(rounded) || rounded <= 0.0) {
    return 0;
  }
  // Near SIZE_MAX, the floating-point representation of the input bound
  // can round up beyond the range of size_t. Saturate before converting.
  return rounded >= static_cast<double>(max_rows)
             ? max_rows
             : static_cast<size_t>(rounded);
}

size_t EstimateDistinctRowCount(const TableStatistics& stats,
                                size_t column_count) {
  std::vector<size_t> columns;
  columns.reserve(column_count);
  for (size_t i = 0; i < column_count; ++i) {
    columns.push_back(i);
  }
  return ClampEstimatedRows(stats.EstimateDistinctRows(columns), stats.Rows());
}

}  // namespace

TableStatistics EstimateDistinctPlanStats(
    const Plan& child, const std::vector<Expression>& distinct_on) {
  TableStatistics stats = child->GetStats();
  const Schema& schema = child->GetSchema();
  const size_t columns = schema.ColumnCount();
  if (stats.Rows() == 0 || columns == 0) {
    return stats;
  }
  if (!distinct_on.empty()) {
    std::vector<size_t> key_columns;
    key_columns.reserve(distinct_on.size());
    bool all_resolved = true;
    for (const Expression& expr : distinct_on) {
      if (!expr || expr->Type() != TypeTag::kColumnValue) {
        all_resolved = false;
        break;
      }
      const int offset = schema.Offset(expr->AsColumnValue().GetColumnName());
      if (offset < 0) {
        all_resolved = false;
        break;
      }
      key_columns.push_back(static_cast<size_t>(offset));
    }
    if (all_resolved && !key_columns.empty()) {
      return stats.ScaleToRows(ClampEstimatedRows(
          stats.EstimateDistinctRows(key_columns), stats.Rows()));
    }
  }
  return stats.ScaleToRows(EstimateDistinctRowCount(stats, columns));
}

DistinctPlan::DistinctPlan(Plan child, std::vector<Expression> distinct_on)
    : child_(std::move(child)),
      distinct_on_(std::move(distinct_on)),
      stats_(EstimateDistinctPlanStats(child_, distinct_on_)) {}

namespace {

// Pipeline lowering's OocDistinctSink only preserves input sequence across
// spills when `ChildHasAnyOrder(child)` detects a single-column ordering on an
// output column. Mirror that probe so DistinctPlan never claims an ordering
// (such as a computed expression `a + b` or non-default NULLS placement) that
// a spilled hash-distinct would scramble.
bool ChildOrderSurvivesSpill(const Plan& child) {
  if (!child) {
    return false;
  }
  const Schema& schema = child->GetSchema();
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    Expression col = ColumnValueExp(schema.GetColumn(i).Name());
    if (child->IsOrderedBy({col}, {true}) ||
        child->IsOrderedBy({col}, {false})) {
      return true;
    }
  }
  return false;
}

}  // namespace

bool DistinctPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                               const std::vector<bool>& ascending) const {
  if (expressions.empty()) {
    return true;
  }
  return ChildOrderSurvivesSpill(child_) &&
         child_->IsOrderedBy(expressions, ascending);
}

bool DistinctPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.empty()) {
    return true;
  }
  return ChildOrderSurvivesSpill(child_) &&
         child_->IsOrderedBy(expressions, ascending, nulls_first);
}

void DistinctPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "HashDistinct";
  if (!distinct_on_.empty()) {
    output << " (on=[";
    for (size_t i = 0; i < distinct_on_.size(); ++i) {
      if (i > 0) {
        output << ", ";
      }
      output << (distinct_on_[i] ? distinct_on_[i]->ToString()
                                 : std::string("?"));
    }
    output << "])";
  }
  output << "\n";
  DumpChild(output, *child_, indent + 2);
}

std::string DistinctPlan::ToString() const { return "HashDistinct"; }

bool DistinctPlan::ContainsParameterSlots() const {
  if (child_->ContainsParameterSlots()) {
    return true;
  }
  return std::ranges::any_of(distinct_on_, [](const Expression& expr) {
    return ContainsParameterSlot(expr);
  });
}

bool DistinctPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                         size_t* cursor,
                                         std::vector<Expression>* slots) {
  if (!child_->InstallParameterSlots(parameters, cursor, slots)) {
    return false;
  }
  for (Expression& expr : distinct_on_) {
    if (!CollectParameterSlots(&expr, slots)) {
      return false;
    }
  }
  return true;
}

// ===== SkipScanDistinctPlan =====

SkipScanDistinctPlan::SkipScanDistinctPlan(
    const Table& table, const Index& index, TableStatistics stats,
    bool ascending, std::vector<NamedExpression> select_items,
    Schema output_schema)
    : table_(table),
      index_(index),
      stats_(std::move(stats)),
      ascending_(ascending),
      select_items_(std::move(select_items)),
      output_schema_(std::move(output_schema)) {}

size_t SkipScanDistinctPlan::AccessRowCount() const { return stats_.Rows(); }

size_t SkipScanDistinctPlan::EmitRowCount() const {
  // Estimate DISTINCT over every output column, not only the first one.
  return EstimateDistinctRowCount(stats_, select_items_.size());
}

bool SkipScanDistinctPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool SkipScanDistinctPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (!ascending_ || expressions.size() != select_items_.size() ||
      ascending.size() != expressions.size()) {
    return false;
  }
  // ARRAY/STRUCT memcomparable keys are count/name-first whereas ORDER BY is
  // lexicographic.
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (i < index_.sc_.key_.size() && static_cast<size_t>(index_.sc_.key_[i]) <
                                          table_.GetSchema().ColumnCount()) {
      const ValueType col_type =
          table_.GetSchema().GetColumn(index_.sc_.key_[i]).Type();
      if (col_type == ValueType::kArray || col_type == ValueType::kStruct) {
        return false;
      }
    }
    if (i < stats_.Columns()) {
      const ValueType stat_type = stats_.Column(i).Type();
      if (stat_type == ValueType::kArray || stat_type == ValueType::kStruct) {
        return false;
      }
    }
  }
  if (!index_.sc_.key_.empty() && static_cast<size_t>(index_.sc_.key_[0]) <
                                      table_.GetSchema().ColumnCount()) {
    const Column& key_col = table_.GetSchema().GetColumn(index_.sc_.key_[0]);
    if (HasComplianceEnumRanks() && key_col.Type() == ValueType::kVarChar &&
        !key_col.IsInterval() &&
        key_col.GetCollation() !=
            static_cast<uint8_t>(Collation::kCaseInsensitive) &&
        index_.sc_.KeyCollation(0) != Collation::kCaseInsensitive) {
      // Binary VARCHAR ORDER BY ranks compliance ENUM spellings by EnumRank
      // while index keys store raw bytes; an unbounded skip scan cannot prove
      // the registered ENUM band is absent.
      return false;
    }
  }
  // memcomparable NaN sorts above every DOUBLE, while ORDER BY sorts it
  // first. If the key column contains NaN, the skip-scan byte order cannot
  // prove the requested ascending order (mirrors DoubleKeyOrderIsSound).
  const bool base_is_double =
      !index_.sc_.key_.empty() &&
      static_cast<size_t>(index_.sc_.key_[0]) <
          table_.GetSchema().ColumnCount() &&
      table_.GetSchema().GetColumn(index_.sc_.key_[0]).Type() ==
          ValueType::kDouble;
  const bool stats_is_double =
      stats_.Columns() > 0 && stats_.Column(0).Type() == ValueType::kDouble;
  if (base_is_double || stats_is_double) {
    // Statistics are projected into index output order; the key is slot 0,
    // regardless of its original position in the base table.
    if (stats_.Columns() == 0) {
      return false;
    }
    const ColumnStats& col = stats_.Column(0);
    if (col.Unmeasured()) {
      return false;
    }
    if (col.NonNullCount() > 0) {
      const auto& lowest = col.LowestValues();
      if (lowest.empty() || lowest.front().value.type != ValueType::kDouble ||
          std::isnan(lowest.front().value.value.double_value)) {
        return false;
      }
    }
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (!ascending[i] || !expressions[i] || !select_items_[i].expression) {
      return false;
    }
    const bool requested =
        i < nulls_first.size() ? nulls_first[i].value_or(true) : true;
    if (!requested) {
      return false;
    }
    if (expressions[i]->ToString() != select_items_[i].expression->ToString()) {
      return false;
    }
  }
  return true;
}

void SkipScanDistinctPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent)) << ToString() << "\n";
}

std::string SkipScanDistinctPlan::ToString() const {
  return "SkipScanDistinct";
}

}  // namespace tinylamb
