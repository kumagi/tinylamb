/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "plan/projection_plan.hpp"

#include <cstddef>
#include <exception>
#include <optional>
#include <ostream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// Best-effort static result type for a projection expression.  Fails soft
// (kNull): dynamic evaluation stays the authority, and the declared type is
// only metadata for downstream planners.
ValueType StaticResultValueType(const Expression& expression,
                                const Schema& schema) {
  try {
    if (expression && expression->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = expression->AsFunctionCallExpression();
      if (fn.FuncName() == "collate" && !fn.Args().empty() && fn.Args()[0]) {
        return StaticResultValueType(fn.Args()[0], schema);
      }
    }
    const Type type = expression->ResultType(schema);
    switch (type.GetType()) {
      case TypeTag::kInteger:
      case TypeTag::kBigInt:
        return ValueType::kInt64;
      case TypeTag::kDouble:
        return ValueType::kDouble;
      case TypeTag::kNumeric:
        return ValueType::kNumeric;
      case TypeTag::kVarChar:
        return ValueType::kVarChar;
      case TypeTag::kBytes:
        return ValueType::kBytes;
      case TypeTag::kDate:
        return ValueType::kDate;
      case TypeTag::kArray:
        return ValueType::kArray;
      default:
        return ValueType::kNull;
    }
  } catch (const std::exception&) {
    return ValueType::kNull;
  }
}

TableStatistics ProjectedStats(const TableStatistics& source,
                               const Schema& source_schema,
                               const std::vector<NamedExpression>& targets,
                               const Schema& output_schema) {
  std::vector<ColumnStats> columns;
  columns.reserve(targets.size());
  for (size_t i = 0; i < targets.size(); ++i) {
    const Expression& expression = targets[i].expression;
    const int source_offset =
        expression && expression->Type() == TypeTag::kColumnValue
            ? source_schema.Offset(expression->AsColumnValue().GetColumnName())
            : -1;
    if (source_offset >= 0 &&
        static_cast<size_t>(source_offset) < source.Columns()) {
      columns.push_back(source.Column(static_cast<size_t>(source_offset)));
      continue;
    }
    // A computed expression loses the source column's per-value stats, but a
    // transform of a single column that keeps its result type (UPPER(x),
    // x || 's', CAST-preserving arithmetic) still describes the same row mass
    // and an upper bound on distinct values. Carrying that prior keeps a
    // Selection above the projection from collapsing to "estimated rows: 0".
    // Type-changing transforms (EXTRACT(year FROM d)) and multi-column
    // expressions fall through to the neutral unmeasured column: a wrong
    // domain's histogram would fabricate selectivities instead of guessing.
    if (expression) {
      const std::unordered_set<ColumnName> touched =
          expression->TouchedColumns();
      if (touched.size() == 1) {
        const int touched_offset = source_schema.Offset(*touched.begin());
        if (touched_offset >= 0 &&
            static_cast<size_t>(touched_offset) < source.Columns() &&
            StaticResultValueType(expression, source_schema) ==
                source_schema.GetColumn(static_cast<size_t>(touched_offset))
                    .Type()) {
          columns.push_back(source.Column(static_cast<size_t>(touched_offset))
                                .UntransformedPrior());
          continue;
        }
      }
    }
    if (i < output_schema.ColumnCount()) {
      columns.emplace_back(output_schema.GetColumn(i).Type());
    } else {
      columns.emplace_back();
    }
  }
  TableStatistics result(output_schema);
  result.Assign(source.Rows(), std::move(columns));
  return result;
}

}  // namespace

ProjectionPlan::ProjectionPlan(Plan src,
                               std::vector<NamedExpression> project_columns)
    : src_(std::move(src)),
      columns_(std::move(project_columns)),
      output_schema_(CalcSchema()),
      stats_(ProjectedStats(src_->GetStats(), src_->GetSchema(), columns_,
                            output_schema_)) {}

ProjectionPlan::ProjectionPlan(Plan src,
                               const std::vector<ColumnName>& project_columns)
    : src_(std::move(src)), output_schema_(), stats_(output_schema_) {
  columns_.reserve(project_columns.size());
  for (const auto& col : project_columns) {
    columns_.emplace_back(col);
  }
  output_schema_ = CalcSchema();
  stats_ = ProjectedStats(src_->GetStats(), src_->GetSchema(), columns_,
                          output_schema_);
}

Schema ProjectionPlan::CalcSchema() const {
  Schema original_schema = src_->GetSchema();

  std::vector<Column> cols;
  cols.reserve(columns_.size());
  for (size_t i = 0; i < columns_.size(); ++i) {
    const NamedExpression& item = columns_[i];
    // A column reference keeps the source column verbatim (type, unsigned
    // flag and constraints) under its output name.  Dropping the type here
    // made every projected column kNull, and downstream consumers that
    // specialize on the declared type (set-operation schemas, typed
    // aggregates, planning heuristics) silently took their generic path.
    const bool is_column_ref =
        item.expression && item.expression->Type() == TypeTag::kColumnValue;
    const ColumnName column_name =
        is_column_ref ? item.expression->AsColumnValue().GetColumnName()
                      : ColumnName();
    const int source_offset =
        is_column_ref ? original_schema.Offset(column_name) : -1;
    if (item.name.empty() && 0 <= source_offset) {
      cols.emplace_back(
          original_schema.GetColumn(static_cast<size_t>(source_offset)));
      continue;
    }
    if (!item.name.empty()) {
      Column out(item.name);
      if (0 <= source_offset) {
        const Column& source =
            original_schema.GetColumn(static_cast<size_t>(source_offset));
        out.SetType(source.Type());
        out.SetUnsigned(source.IsUnsigned());
      } else if (item.expression) {
        out.SetType(StaticResultValueType(item.expression, original_schema));
      }
      cols.emplace_back(std::move(out));
      continue;
    }
    if (is_column_ref) {
      if (0 <= source_offset) {
        Column source =
            original_schema.GetColumn(static_cast<size_t>(source_offset));
        source.Name() = column_name;
        cols.emplace_back(std::move(source));
        continue;
      }
      cols.emplace_back(column_name);
      continue;
    }
    Column fallback("$col" + std::to_string(i));
    if (item.expression) {
      fallback.SetType(StaticResultValueType(item.expression, original_schema));
    }
    cols.emplace_back(std::move(fallback));
  }
  return {"", cols};
}

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

const Schema& ProjectionPlan::GetSchema() const { return output_schema_; }

size_t ProjectionPlan::AccessRowCount() const { return src_->AccessRowCount(); }

size_t ProjectionPlan::EmitRowCount() const { return src_->EmitRowCount(); }

bool ProjectionPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                 const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool ProjectionPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.size() != ascending.size() ||
      (!nulls_first.empty() && nulls_first.size() != expressions.size())) {
    return false;
  }
  const std::string_view src_relation = src_->GetSchema().Name();
  const auto column_matches_name = [&](const ColumnName& requested,
                                       const ColumnName& candidate,
                                       bool allow_src_relation_fallback) {
    if (requested.schema.empty()) {
      return candidate.name == requested.name;
    }
    if (!candidate.schema.empty()) {
      return candidate.schema == requested.schema &&
             candidate.name == requested.name;
    }
    return allow_src_relation_fallback && !src_relation.empty() &&
           src_relation == requested.schema && candidate.name == requested.name;
  };
  std::vector<Expression> child_expressions;
  child_expressions.reserve(expressions.size());
  for (const Expression& expression : expressions) {
    if (!expression || expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    Expression translated = expression;
    const ColumnName& requested = expression->AsColumnValue().GetColumnName();
    bool matched = false;
    bool any_output_has_name = false;
    for (size_t i = 0; i < columns_.size(); ++i) {
      const ColumnName& out_name = output_schema_.GetColumn(i).Name();
      if (out_name.name == requested.name) {
        any_output_has_name = true;
      }
      if (column_matches_name(requested, out_name, columns_[i].name.empty())) {
        if (matched) {
          return false;
        }
        matched = true;
        translated = columns_[i].expression;
      }
    }
    if (!matched) {
      // Allow ORDER BY referencing an aliased source column (e.g.
      // `SELECT Sc1.c1 AS key ORDER BY Sc1.c1`) or an unprojected,
      // unshadowed source column (e.g. `SELECT c1, c2 ORDER BY c3`).
      for (const auto& column : columns_) {
        if (!column.expression ||
            column.expression->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const ColumnName& expr_col =
            column.expression->AsColumnValue().GetColumnName();
        if (column_matches_name(requested, expr_col, true)) {
          if (matched) {
            return false;
          }
          matched = true;
          translated = column.expression;
        }
      }
    }
    if (!matched && !any_output_has_name &&
        src_->GetSchema().Offset(requested) >= 0) {
      matched = true;
    }
    if (!matched) {
      return false;
    }
    child_expressions.push_back(std::move(translated));
  }
  if (nulls_first.empty()) {
    return src_->IsOrderedBy(child_expressions, ascending);
  }
  // Renaming outputs never moves NULLs, so null placement passes through
  // positionally alongside the translated keys.
  return src_->IsOrderedBy(child_expressions, ascending, nulls_first);
}

void ProjectionPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
    << "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    if (0 < i) {
      o << ", ";
    }
    o << columns_[i];
  }
  o << "} (estimated rows: " << EmitRowCount() << ")\n";
  DumpChild(o, *src_, indent + 2);
}

std::string ProjectionPlan::ToString() const {
  std::string s = "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    if (0 < i) {
      s += ", ";
    }
    s += columns_[i].name;
  }
  s += "} (estimated rows: " + std::to_string(EmitRowCount()) + ")";
  return s;
}

bool ProjectionPlan::ContainsParameterSlots() const {
  if (src_->ContainsParameterSlots()) {
    return true;
  }
  return std::ranges::any_of(columns_, [](const NamedExpression& column) {
    return ContainsParameterSlot(column.expression);
  });
}

bool ProjectionPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                           size_t* cursor,
                                           std::vector<Expression>* slots) {
  for (NamedExpression& column : columns_) {
    if (!CollectParameterSlots(&column.expression, slots)) {
      return false;
    }
  }
  return src_->InstallParameterSlots(parameters, cursor, slots);
}
}  // namespace tinylamb
