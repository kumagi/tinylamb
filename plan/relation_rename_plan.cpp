/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/relation_rename_plan.hpp"

#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

// Rewrites column qualifiers equal to `from` (or unqualified columns that
// resolve to `renamed_schema`) into `to` inside a requested ordering
// expression so it can be matched against the child's physical schema.
Expression TranslateQualifier(const Expression& expression,
                              const std::string& from, const std::string& to,
                              const Schema& renamed_schema) {
  if (!expression || expression->Type() != TypeTag::kColumnValue) {
    return expression;
  }
  ColumnName column = expression->AsColumnValue().GetColumnName();
  if (column.schema == from ||
      (column.schema.empty() && renamed_schema.Offset(column) >= 0)) {
    column.schema = to;
    return ColumnValueExp(column);
  }
  return expression;
}

}  // namespace

RelationRenamePlan::RelationRenamePlan(Plan src, std::string relation,
                                       std::string physical)
    : src_(std::move(src)),
      relation_(std::move(relation)),
      physical_(std::move(physical)) {
  std::vector<Column> columns;
  const Schema& source = src_->GetSchema();
  columns.reserve(source.ColumnCount());
  for (size_t i = 0; i < source.ColumnCount(); ++i) {
    Column col = source.GetColumn(i);
    col.Name() = ColumnName(relation_, col.Name().name);
    columns.push_back(std::move(col));
  }
  renamed_schema_ = Schema("", std::move(columns));
}

// EmitExecutor and the RelationRenameExecutor it builds live in the
// relational factory (executor/relational_factory.cpp).

const Schema& RelationRenamePlan::GetSchema() const { return renamed_schema_; }

bool RelationRenamePlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                     const std::vector<bool>& ascending) const {
  if (shared_cte_) {
    return false;
  }
  std::vector<Expression> translated;
  translated.reserve(expressions.size());
  for (const Expression& expression : expressions) {
    translated.push_back(
        TranslateQualifier(expression, relation_, physical_, renamed_schema_));
  }
  return src_->IsOrderedBy(translated, ascending);
}

bool RelationRenamePlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (shared_cte_) {
    return false;
  }
  std::vector<Expression> translated;
  translated.reserve(expressions.size());
  for (const Expression& expression : expressions) {
    translated.push_back(
        TranslateQualifier(expression, relation_, physical_, renamed_schema_));
  }
  return src_->IsOrderedBy(translated, ascending, nulls_first);
}

size_t RelationRenamePlan::PinnedOrderSkip(
    const std::vector<Expression>& expressions) const {
  if (shared_cte_) {
    return 0;
  }
  std::vector<Expression> translated;
  translated.reserve(expressions.size());
  for (const Expression& expression : expressions) {
    translated.push_back(
        TranslateQualifier(expression, relation_, physical_, renamed_schema_));
  }
  return src_->PinnedOrderSkip(translated);
}

void RelationRenamePlan::Dump(std::ostream& o, int indent) const {
  o << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
    << "Rename: " << physical_ << " AS " << relation_ << "\n";
  DumpChild(o, *src_, indent + 2);
}

std::string RelationRenamePlan::ToString() const {
  std::ostringstream out;
  out << "Rename: " << physical_ << " AS " << relation_;
  return out.str();
}

}  // namespace tinylamb
