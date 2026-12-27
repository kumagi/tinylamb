/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/unnest.hpp"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/expression.hpp"
#include "page/row_position.hpp"
#include "plan/plan.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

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

// GoogleSQL coerces array elements to the declared element type; normalize
// surviving DATE text cells so vectorized column layouts stay uniform.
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

bool MatchesUnnestSlot(std::string_view name, std::string_view base,
                       std::string_view suffix) {
  if (IdentifierEquals(name, base)) {
    return true;
  }
  if (name.size() < base.size() + suffix.size() ||
      !IdentifierEquals(name.substr(0, base.size()), base) ||
      !IdentifierEquals(name.substr(base.size(), suffix.size()), suffix)) {
    return false;
  }
  const std::string_view tail = name.substr(base.size() + suffix.size());
  return std::ranges::all_of(
      tail, [](unsigned char ch) { return std::isdigit(ch) != 0; });
}

struct UnnestSlotPositions {
  std::optional<size_t> element;
  std::optional<size_t> offset;
};

UnnestSlotPositions LocateUnnestSlots(const Schema& schema,
                                      std::string_view elem_alias,
                                      std::string_view offset_alias,
                                      bool from_relation) {
  UnnestSlotPositions pos;
  const size_t n = schema.ColumnCount();
  if (n == 0) {
    return pos;
  }
  if (!offset_alias.empty() &&
      (from_relation || MatchesUnnestSlot(schema.GetColumn(n - 1).Name().name,
                                          offset_alias, "$offset"))) {
    pos.offset = n - 1;
  }
  const size_t values = pos.offset ? *pos.offset : n;
  if (values == 0) {
    return pos;
  }
  if (values == 1) {
    if (MatchesUnnestSlot(schema.GetColumn(0).Name().name, elem_alias,
                          "$elem")) {
      pos.element = 0;
    }
    return pos;
  }
  const bool keep_element = !elem_alias.empty() && elem_alias != "unnest";
  if (!keep_element) {
    return pos;
  }
  // UnnestProtoElements emits the element first followed by dotted fields;
  // UnnestStructElements emits fields first followed by the element (before any
  // offset).
  bool is_proto = IdentifierEquals(schema.GetColumn(0).Name().name, elem_alias);
  for (size_t i = 1; is_proto && i < values; ++i) {
    const std::string_view cname = schema.GetColumn(i).Name().name;
    is_proto = cname.size() > elem_alias.size() + 1 &&
               cname[elem_alias.size()] == '.' &&
               IdentifierEquals(cname.substr(0, elem_alias.size()), elem_alias);
  }
  if (is_proto) {
    pos.element = 0;
  } else if (MatchesUnnestSlot(schema.GetColumn(values - 1).Name().name,
                               elem_alias, "$elem")) {
    pos.element = values - 1;
  }
  return pos;
}

// Mirrors UnnestValueToRelation's dispatch to UnnestStructElements so
// AlignRowsToSchema knows when an unnamed UNNEST (`alias == "unnest"`) dropped
// the whole-element column (`keep_element == false`) even for a 1-field struct.
bool IsStructUnnestValue(const Value& array_val) {
  const std::string elem_sql_type =
      array_val.IsArray() ? array_val.ArrayElementSqlType() : "";
  if (elem_sql_type == "PROTO") {
    return false;
  }
  if (elem_sql_type.starts_with("STRUCT")) {
    return true;
  }
  if (!elem_sql_type.empty() && elem_sql_type != "INT64") {
    return false;
  }
  auto check_elem = [](const Value& v) -> std::optional<bool> {
    if (v.IsNull()) {
      return std::nullopt;
    }
    if (v.type == ValueType::kStruct) {
      return true;
    }
    if (v.type == ValueType::kVarChar) {
      const std::string_view t(v.value.varchar_value);
      return t.size() >= 2 && t.front() == '{' && t.back() == '}';
    }
    return false;
  };
  if (array_val.IsArray()) {
    for (const Value& v : array_val.ArrayElements()) {
      if (const auto hit = check_elem(v); hit.has_value()) {
        return *hit;
      }
    }
    return false;
  }
  return check_elem(array_val).value_or(false);
}

// Re-projects unnested rows onto `plan_schema` by column name, while matching
// the element and WITH OFFSET slots by positional role so a struct field with a
// matching name never overwrites either slot. When an unnamed unknown-shape
// UNNEST plans an element slot (`[unnest]`) and runtime elements are STRUCTs
// whose `keep_element` was false, synthesize the element slot directly from
// `array_val` rather than filling NULL.
std::vector<Row> AlignRowsToSchema(const Schema& plan_schema,
                                   const Schema& rel_schema,
                                   std::vector<Row> rows,
                                   std::string_view elem_alias,
                                   std::string_view offset_alias,
                                   const Value* array_val = nullptr) {
  const UnnestSlotPositions plan_slots = LocateUnnestSlots(
      plan_schema, elem_alias, offset_alias, /*from_relation=*/false);
  UnnestSlotPositions rel_slots = LocateUnnestSlots(
      rel_schema, elem_alias, offset_alias, /*from_relation=*/true);
  if (IdentifierEquals(elem_alias, "unnest") && array_val != nullptr &&
      IsStructUnnestValue(*array_val)) {
    rel_slots.element.reset();
  }
  const bool synthesize_element = plan_slots.element.has_value() &&
                                  !rel_slots.element.has_value() &&
                                  array_val != nullptr;
  std::vector<int> offsets;
  offsets.reserve(plan_schema.ColumnCount());
  bool identity = !synthesize_element &&
                  plan_schema.ColumnCount() == rel_schema.ColumnCount();
  for (size_t i = 0; i < plan_schema.ColumnCount(); ++i) {
    int offset = -1;
    if (plan_slots.offset && i == *plan_slots.offset) {
      offset = rel_slots.offset ? static_cast<int>(*rel_slots.offset) : -1;
    } else if (plan_slots.element && i == *plan_slots.element) {
      offset = rel_slots.element ? static_cast<int>(*rel_slots.element) : -1;
    } else {
      const std::string_view target = plan_schema.GetColumn(i).Name().name;
      for (size_t j = 0; j < rel_schema.ColumnCount(); ++j) {
        if ((rel_slots.offset && j == *rel_slots.offset) ||
            (rel_slots.element && j == *rel_slots.element)) {
          continue;
        }
        if (IdentifierEquals(rel_schema.GetColumn(j).Name().name, target)) {
          offset = static_cast<int>(j);
          break;
        }
      }
    }
    if (offset < 0 || std::cmp_not_equal(offset, i)) {
      identity = false;
    }
    offsets.push_back(offset);
  }
  if (identity) {
    return rows;
  }
  const std::vector<Value>* raw_elements =
      (synthesize_element && array_val->IsArray()) ? &array_val->ArrayElements()
                                                   : nullptr;
  for (size_t r = 0; r < rows.size(); ++r) {
    Row& row = rows[r];
    std::vector<Value> aligned;
    aligned.reserve(offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
      if (synthesize_element && i == *plan_slots.element) {
        if (raw_elements != nullptr) {
          aligned.push_back(r < raw_elements->size() ? (*raw_elements)[r]
                                                     : Value());
        } else {
          aligned.push_back(r == 0 ? *array_val : Value());
        }
        continue;
      }
      const int offset = offsets[i];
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
    std::vector<Row> unnested;
    if (rel.HasSpill() || rel.HasSharedRowsOnly()) {
      if (const Status st = rel.FinishSpill(); st != Status::kSuccess) {
        return FailWith(st);
      }
      if (const Status st =
              rel.ForEachRow([&](const Row& r) { unnested.push_back(r); });
          st != Status::kSuccess) {
        return FailWith(st);
      }
    } else {
      unnested = std::move(rel.rows);
    }
    current_unnested_rows_ =
        output_schema_.ColumnCount() > 0
            ? AlignRowsToSchema(output_schema_, rel.schema, std::move(unnested),
                                source.alias, source.offset_alias, &array_val)
            : std::move(unnested);
    if (current_unnested_rows_.empty() && left_outer_) {
      // Width is size_t (not slot_t) so schemas wider than 65535 columns don't
      // truncate.
      const size_t width = output_schema_.ColumnCount() > 0
                               ? output_schema_.ColumnCount()
                               : rel.schema.ColumnCount();
      current_unnested_rows_.emplace_back(std::vector<Value>(width));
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
