/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/unnest.hpp"

#include <cstdio>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/expression.hpp"
#include "page/row_position.hpp"
#include "plan/plan.hpp"
#include "query/statement.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

UnnestExecutor::UnnestExecutor(TransactionContext& ctx, Schema child_schema,
                               Executor child, Expression unnest_expr,
                               std::string alias, std::string offset_alias,
                               bool left_outer, Schema output_schema)
    : ctx_(ctx),
      child_schema_(std::move(child_schema)),
      child_(std::move(child)),
      unnest_expr_(std::move(unnest_expr)),
      alias_(std::move(alias)),
      offset_alias_(std::move(offset_alias)),
      left_outer_(left_outer),
      output_schema_(std::move(output_schema)) {}

namespace {

// GoogleSQL coerces array literal elements to the array's declared element
// type (`UNNEST([DATE '2000-01-02', '2000-10-20'])` must yield DATE cells),
// but a surviving mixed DATE/text array surfaces as a per-row type flip that
// vectorized consumers reject (column vector type mismatch).  Normalize
// textual elements back to the declared runtime type at the unnest boundary.
Status CoerceElementsToDeclaredType(Value* array_val) {
  if (array_val == nullptr || !array_val->IsArray()) {
    return Status::kSuccess;
  }
  const std::string& declared = array_val->ArrayElementSqlType();
  if (declared != "DATE") {
    return Status::kSuccess;
  }
  std::vector<Value> coerced;
  coerced.reserve(array_val->ArrayElements().size());
  bool changed = false;
  for (const Value& element : array_val->ArrayElements()) {
    if (element.IsNull() || element.type != ValueType::kVarChar) {
      coerced.push_back(element);
      continue;
    }
    ASSIGN_OR_RETURN(Value, date, Value::TryDate(element.value.varchar_value));
    coerced.push_back(std::move(date));
    changed = true;
  }
  if (changed) {
    *array_val = Value::Array(std::move(coerced), declared);
  }
  return Status::kSuccess;
}

// Re-projects one unnest relation onto the plan's declared unnest section.
// The relation shape is inferred per array value (a NULL element decodes as a
// scalar cell while a sibling row flattens struct members), so the width can
// disagree between rows.  Matching the plan schema by (lower-cased) column
// name keeps vectorized consumers that pin the chunk layout on the first row
// from rejecting later rows ("data chunk row width mismatch").
std::vector<Row> AlignRowsToSchema(const Schema& plan_schema,
                                   const Schema& rel_schema,
                                   std::vector<Row> rows) {
  std::vector<Column> columns;
  columns.reserve(rel_schema.ColumnCount());
  for (size_t i = 0; i < rel_schema.ColumnCount(); ++i) {
    columns.emplace_back(
        ColumnName(plan_schema.Name(), rel_schema.GetColumn(i).Name().name),
        rel_schema.GetColumn(i).Type());
  }
  const Schema qualified(plan_schema.Name(), std::move(columns));
  std::vector<int> offsets;
  offsets.reserve(plan_schema.ColumnCount());
  bool identity = plan_schema.ColumnCount() == rel_schema.ColumnCount();
  for (size_t i = 0; i < plan_schema.ColumnCount(); ++i) {
    const int offset = qualified.Offset(plan_schema.GetColumn(i).Name());
    if (offset < 0 || std::cmp_not_equal(offset, i)) {
      identity = false;
    }
    offsets.push_back(offset);
  }
  if (identity) {
    return rows;
  }
  for (Row& row : rows) {
    std::vector<Value> aligned;
    aligned.reserve(offsets.size());
    for (const int offset : offsets) {
      aligned.push_back(offset >= 0 &&
                                static_cast<size_t>(offset) < row.values_.size()
                            ? row[static_cast<size_t>(offset)]
                            : Value());
    }
    row = Row(std::move(aligned));
  }
  return rows;
}

}  // namespace

bool UnnestExecutor::NextRow(Row* dst, RowPosition* rp) {
  size_t poll_counter = 0;
  while (true) {
    if ((poll_counter++ & 1023U) == 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        return FailWith(st);
      }
    }
    if (current_row_index_ < current_unnested_rows_.size()) {
      const Row& unnested_row = current_unnested_rows_[current_row_index_++];
      if (current_child_row_.values_.empty()) {
        *dst = unnested_row;
      } else {
        *dst = current_child_row_ + unnested_row;
      }
      if (rp != nullptr) {
        *rp = RowPosition();
      }
      return true;
    }

    if (child_exhausted_) {
      return false;
    }

    if (child_batch_idx_ >= child_batch_.Size()) {
      child_batch_idx_ = 0;
      if (child_->NextBatch(&child_batch_) == 0) {
        FailWithChildOf(*child_);
        child_exhausted_ = true;
        return false;
      }
    }
    current_child_row_ = child_batch_.RowAt(child_batch_idx_++);

    current_unnested_rows_.clear();
    current_row_index_ = 0;

    relational_detail::Scope scope;
    if (!current_child_row_.values_.empty()) {
      scope.row = &current_child_row_;
      scope.schema = &child_schema_;
    }
    relational_detail::CteMap ctes;

    if (!unnest_expr_) {
      return FailWith(StatusError(StatusCode::kInvalidArgument,
                                  "UNNEST expression is missing"));
    }
    StatusOr<Value> evaluated = relational_detail::TryEvaluate(
        unnest_expr_, scope, nullptr, ctx_, ctes);
    if (!evaluated.HasValue()) {
      return FailWith(evaluated.GetStatus());
    }
    Value array_val = evaluated.MoveValue();
    if (const Status status = CoerceElementsToDeclaredType(&array_val);
        !status.ok()) {
      return FailWith(status);
    }

    SelectSource source;
    source.alias = alias_.empty() ? "unnest" : alias_;
    source.offset_alias = offset_alias_;
    relational_detail::Relation rel =
        relational_detail::UnnestValueToRelation(source, array_val);
    if (rel.GetStatus() != Status::kSuccess) {
      return FailWith(rel.GetStatus());
    }
    std::vector<Row> unnested_rows;
    if (rel.HasSpill() || rel.HasColumnarOnly() || rel.HasSharedRowsOnly()) {
      if (const Status st = rel.FinishSpill(); st != Status::kSuccess) {
        return FailWith(st);
      }
      const Status st =
          rel.ForEachRow([&](const Row& row) { unnested_rows.push_back(row); });
      if (st != Status::kSuccess) {
        return FailWith(st);
      }
    } else {
      unnested_rows = std::move(rel.rows);
    }
    if (output_schema_.ColumnCount() > 0) {
      unnested_rows = AlignRowsToSchema(output_schema_, rel.schema,
                                        std::move(unnested_rows));
    }
    current_unnested_rows_ = std::move(unnested_rows);
    if (current_unnested_rows_.empty() && left_outer_) {
      // OUTER unnest: an empty (or NULL) array emits one row of NULLs so the
      // driving row survives with NULL-extended unnest columns.
      // Width is size_t, not slot_t (a u16): the output schema may be wider
      // than 65535 columns, and narrowing here would truncate a wide row
      // into a short NULL vector. Only LEFT OUTER UNNEST is implemented:
      // an unnested array has no independent "right side" rows to preserve,
      // so FULL OUTER UNNEST has no path through the planner (the left outer
      // flag below is the only outer mode this operator understands).
      const size_t width = output_schema_.ColumnCount() > 0
                               ? output_schema_.ColumnCount()
                               : rel.schema.ColumnCount();
      std::vector<Value> nulls(width);
      current_unnested_rows_.emplace_back(std::move(nulls));
    }
  }
}

size_t UnnestExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0 || GetStatus() != Status::kSuccess) {
    return 0;
  }
  Row row;
  RowPosition rp;
  while (destination->Size() < max_rows && NextRow(&row, &rp)) {
    destination->Append(std::move(row), rp);
  }
  if (GetStatus() != Status::kSuccess) {
    destination->Reset();
    return 0;
  }
  return destination->Size();
}

void UnnestExecutor::Dump(std::ostream& o, int indent) const {
  o << "Unnest: " << (unnest_expr_ ? unnest_expr_->ToString() : "");
  if (!alias_.empty()) {
    o << " AS " << alias_;
  }
  if (!offset_alias_.empty()) {
    o << " WITH OFFSET " << offset_alias_;
  }
  o << "\n";
  if (child_) {
    o << Indent(static_cast<size_t>(indent) + 2);
    child_->Dump(o, indent + 2);
  }
}

}  // namespace tinylamb
