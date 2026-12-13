/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/apply_plan.hpp"

#include <cstddef>
#include <limits>
#include <memory>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "query/statement.hpp"
#include "table/table_statistics.hpp"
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

size_t EstimatedRows(const Plan& child, JoinKind kind) {
  constexpr size_t kMaxRows = std::numeric_limits<size_t>::max();
  const size_t multiplier = ApplyPlan::RowsPerOuterRowEstimate(kind);
  const size_t child_rows = child ? child->EmitRowCount() : 1;
  return child_rows > kMaxRows / multiplier ? kMaxRows
                                            : child_rows * multiplier;
}

Schema BuildApplySchema(const Plan& child, const Plan& inner_child,
                        const std::string& alias, JoinKind kind,
                        Schema declared_schema) {
  // The relation alias is part of the output schema's qualified name; do
  // not silently discard it.
  Schema output = declared_schema;
  if (!alias.empty()) {
    output.SetName(alias);
  }
  if (output.ColumnCount() > 0) {
    if (child && child->GetSchema().ColumnCount() > 0 &&
        declared_schema.Offset(child->GetSchema().GetColumn(0).Name()) == -1) {
      if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
        return child->GetSchema();
      }
      return child->GetSchema() + output;
    }
    // Keep the alias applied in this branch (the semi/anti branch above
    // deliberately returns the child schema unchanged). Returning the
    // original declared_schema here made the qualified name depend on
    // whether a child column happened to appear in the declaration.
    return output;
  }
  if (!child) {
    return declared_schema;
  }
  if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
    return child->GetSchema();
  }
  if (inner_child && inner_child->GetSchema().ColumnCount() > 0) {
    return child->GetSchema() + inner_child->GetSchema();
  }
  return child->GetSchema();
}

}  // namespace

ApplyPlan::ApplyPlan(Plan child,
                     std::shared_ptr<const SelectStatement> inner_query,
                     std::string alias, Expression predicate, JoinKind kind,
                     Schema schema)
    : child_(std::move(child)),
      inner_query_(std::move(inner_query)),
      alias_(std::move(alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(MakeStats(schema_, EstimatedRows(child_, kind_))) {}

ApplyPlan::ApplyPlan(Plan child, Plan inner_child, Expression predicate,
                     JoinKind kind, Schema schema)
    : child_(std::move(child)),
      inner_child_(std::move(inner_child)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(MakeStats(schema_, EstimatedRows(child_, kind_))) {}

ApplyPlan::ApplyPlan(Plan child, Plan inner_child,
                     std::shared_ptr<const SelectStatement> inner_query,
                     std::string alias, Expression predicate, JoinKind kind,
                     Schema schema)
    : child_(std::move(child)),
      inner_child_(std::move(inner_child)),
      inner_query_(std::move(inner_query)),
      alias_(std::move(alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      schema_(BuildApplySchema(child_, inner_child_, alias_, kind_,
                               std::move(schema))),
      stats_(MakeStats(schema_, EstimatedRows(child_, kind_))) {}

bool ApplyPlan::ContainsParameterSlots() const {
  return (child_ && child_->ContainsParameterSlots()) ||
         (inner_child_ && inner_child_->ContainsParameterSlots()) ||
         ContainsParameterSlot(predicate_);
}

bool ApplyPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                      size_t* cursor,
                                      std::vector<Expression>* slots) {
  if (inner_query_ != nullptr) {
    return false;
  }
  return (!child_ ||
          child_->InstallParameterSlots(parameters, cursor, slots)) &&
         (!inner_child_ ||
          inner_child_->InstallParameterSlots(parameters, cursor, slots)) &&
         CollectParameterSlots(&predicate_, slots);
}

void ApplyPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent))
         << "ApplyPlan: [kind: " << static_cast<int>(kind_)
         << ", alias: " << alias_ << "]";
  if (predicate_) {
    output << " ON " << predicate_->ToString();
  }
  output << " (schema: " << schema_ << ")\n";
  if (child_) {
    DumpChild(output, *child_, indent + 2);
  }
  if (inner_child_) {
    DumpChild(output, *inner_child_, indent + 2);
  }
}

std::string ApplyPlan::ToString() const {
  std::ostringstream ss;
  Dump(ss, 0);
  return ss.str();
}

}  // namespace tinylamb
