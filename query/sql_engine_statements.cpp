/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/page_storage.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/delete.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "executor/full_scan.hpp"
#include "executor/insert.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "executor/update.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/pax_jit.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "page/page_manager.hpp"
#include "plan/optimizer.hpp"
#include "plan/plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

// Materialization arms (CREATE TABLE AS SELECT / INSERT .. SELECT / CREATE
// MATERIALIZED VIEW) report the source query's failure verbatim: the wire
// layer maps kNoSpace to 53100 and kMemoryLimitExceeded to 53200, so
// flattening the code to kUnknown turned a resource exhaustion into a
// syntax error.  The message stays in `last_error_` for the client.
Status MaterializeFailure(const Status& status, std::string* last_error) {
  if (last_error != nullptr) {
    const std::string& message = status.GetMessage();
    last_error->assign(message.empty() ? ToString(status) : message);
  }
  return status;
}

}  // namespace

StatusOr<std::vector<ForeignKeyCheck>> ResolveForeignKeyChecks(
    TransactionContext& ctx, const Table& target) {
  std::vector<ForeignKeyCheck> checks;
  const Schema& schema = target.GetSchema();
  checks.reserve(schema.ColumnCount());
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Constraint& constraint = schema.GetColumn(i).GetConstraint();
    if (constraint.ctype != Constraint::kForeign) {
      continue;
    }
    std::string parent_table;
    std::vector<std::string> parent_columns;
    if (!ParseForeignKeyReference(constraint, &parent_table, &parent_columns) ||
        parent_columns.size() != 1) {
      continue;
    }
    auto* parent = const_cast<Table*>(&target);
    if (!IdentifierEquals(parent_table, schema.Name())) {
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_parent,
                       (ctx.GetTable(parent_table)));
      // The txn context caches the handle for the statement's lifetime.
      parent = h_parent.get();
      // Keep the cache entry alive even if the caller drops its handle:
      // re-fetching by canonical name returns the same object.
      (void)ctx.GetTable(parent->GetSchema().Name());
    }
    const int parent_offset =
        parent->GetSchema().Offset(ColumnName("", parent_columns[0]));
    if (parent_offset < 0) {
      continue;
    }
    checks.push_back(
        ForeignKeyCheck{.child_offset = i,
                        .parent = parent,
                        .parent_offset = static_cast<size_t>(parent_offset)});
  }
  return checks;
}

namespace {

struct CachedReferencedByEntry {
  const Database* database{nullptr};
  uint64_t catalog_instance_id{0};
  uint64_t schema_epoch{0};
  // Lowercase parent table name -> list of (child table name, child_offset,
  // parent_offset). Empty map means no table in the database has any FK.
  std::unordered_map<std::string,
                     std::vector<std::tuple<std::string, slot_t, size_t>>>
      edges;
};

std::shared_mutex& ReferencedByCacheMutex() {
  static std::shared_mutex mu;
  return mu;
}

CachedReferencedByEntry& ReferencedByCache() {
  static CachedReferencedByEntry cache;
  return cache;
}

std::string LowerAsciiCopy(std::string_view text) { return AsciiToLower(text); }

}  // namespace

StatusOr<std::vector<ReferencedByCheck>> ResolveReferencedByChecks(
    Database* database, TransactionContext& ctx, const Table& target) {
  if (database == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "foreign key checks require a database");
  }
  std::vector<ReferencedByCheck> checks;
  const std::string target_name = std::string(target.GetSchema().Name());
  // Session-local TEMP TABLEs are hidden from Database::TryListTables and must
  // never pollute the process-global ReferencedByCache, so scan the current
  // session's temp registry separately for child FK edges referencing target.
  const auto append_session_temp_children = [&]() -> Status {
    const TempTableRegistryMap temp_reg =
        SnapshotSessionTempTables(database->CatalogInstanceId());
    if (temp_reg.empty()) {
      return Status::kSuccess;
    }
    for (const auto& [logical_name, physical_name] : temp_reg) {
      (void)logical_name;
      StatusOr<std::shared_ptr<Table>> h_child = ctx.GetTable(physical_name);
      if (!h_child.HasValue()) {
        if (h_child.GetStatus() == Status::kNotExists) {
          continue;
        }
        return h_child.GetStatus();
      }
      Table* child = h_child.Value().get();
      const Schema& schema = child->GetSchema();
      for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
        const Constraint& constraint = schema.GetColumn(i).GetConstraint();
        if (constraint.ctype != Constraint::kForeign) {
          continue;
        }
        std::string parent_table;
        std::vector<std::string> parent_columns;
        if (!ParseForeignKeyReference(constraint, &parent_table,
                                      &parent_columns) ||
            parent_columns.size() != 1 ||
            !IdentifierEquals(parent_table, target_name)) {
          continue;
        }
        const int parent_offset =
            target.GetSchema().Offset(ColumnName("", parent_columns[0]));
        if (parent_offset < 0) {
          continue;
        }
        checks.push_back(ReferencedByCheck{
            .child = child,
            .child_offset = i,
            .parent_offset = static_cast<size_t>(parent_offset)});
      }
    }
    return Status::kSuccess;
  };
  if (!ctx.txn_.IsCatalogDirty() &&
      ctx.txn_.SnapshotTimestamp() >= database->LastCatalogCommitTimestamp()) {
    const uint64_t db_id = database->CatalogInstanceId();
    const uint64_t epoch = database->SchemaEpoch();
    const std::string target_lower = LowerAsciiCopy(target_name);
    {
      std::shared_lock lock(ReferencedByCacheMutex());
      const CachedReferencedByEntry& cache = ReferencedByCache();
      if (cache.database == database && cache.catalog_instance_id == db_id &&
          cache.schema_epoch == epoch) {
        const auto found = cache.edges.find(target_lower);
        if (found != cache.edges.end()) {
          for (const auto& [child_name, child_offset, parent_offset] :
               found->second) {
            ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_child,
                             (ctx.GetTable(child_name)));
            checks.push_back(ReferencedByCheck{.child = h_child.get(),
                                               .child_offset = child_offset,
                                               .parent_offset = parent_offset});
          }
        }
        RETURN_IF_FAIL(append_session_temp_children());
        return checks;
      }
    }
    // Cache miss for (database, epoch): populate once across all tables.
    ASSIGN_OR_RETURN(std::vector<std::string>, table_names,
                     database->TryListTables(ctx));
    std::unordered_map<std::string,
                       std::vector<std::tuple<std::string, slot_t, size_t>>>
        built;
    for (const std::string& name : table_names) {
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_child, (ctx.GetTable(name)));
      const Table* child = h_child.get();
      const Schema& schema = child->GetSchema();
      for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
        const Constraint& constraint = schema.GetColumn(i).GetConstraint();
        if (constraint.ctype != Constraint::kForeign) {
          continue;
        }
        std::string parent_table;
        std::vector<std::string> parent_columns;
        if (!ParseForeignKeyReference(constraint, &parent_table,
                                      &parent_columns) ||
            parent_columns.size() != 1) {
          continue;
        }
        ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_parent,
                         (ctx.GetTable(parent_table)));
        const int parent_offset =
            h_parent->GetSchema().Offset(ColumnName("", parent_columns[0]));
        if (parent_offset < 0) {
          continue;
        }
        built[LowerAsciiCopy(parent_table)].emplace_back(
            std::string(schema.Name()), i, static_cast<size_t>(parent_offset));
      }
    }
    if (const auto found = built.find(target_lower); found != built.end()) {
      for (const auto& [child_name, child_offset, parent_offset] :
           found->second) {
        ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_child,
                         (ctx.GetTable(child_name)));
        checks.push_back(ReferencedByCheck{.child = h_child.get(),
                                           .child_offset = child_offset,
                                           .parent_offset = parent_offset});
      }
    }
    if (database->SchemaEpoch() == epoch) {
      std::unique_lock lock(ReferencedByCacheMutex());
      CachedReferencedByEntry& cache = ReferencedByCache();
      cache.database = database;
      cache.catalog_instance_id = db_id;
      cache.schema_epoch = epoch;
      cache.edges = std::move(built);
    }
    RETURN_IF_FAIL(append_session_temp_children());
    return checks;
  }
  ASSIGN_OR_RETURN(std::vector<std::string>, table_names,
                   database->TryListTables(ctx));
  for (const std::string& name : table_names) {
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, h_child, (ctx.GetTable(name)));
    Table* child = h_child.get();
    (void)ctx.GetTable(child->GetSchema().Name());
    const Schema& schema = child->GetSchema();
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const Constraint& constraint = schema.GetColumn(i).GetConstraint();
      if (constraint.ctype != Constraint::kForeign) {
        continue;
      }
      std::string parent_table;
      std::vector<std::string> parent_columns;
      if (!ParseForeignKeyReference(constraint, &parent_table,
                                    &parent_columns) ||
          parent_columns.size() != 1 ||
          !IdentifierEquals(parent_table, target_name)) {
        continue;
      }
      const int parent_offset =
          target.GetSchema().Offset(ColumnName("", parent_columns[0]));
      if (parent_offset < 0) {
        continue;
      }
      checks.push_back(ReferencedByCheck{
          .child = child,
          .child_offset = i,
          .parent_offset = static_cast<size_t>(parent_offset)});
    }
  }
  RETURN_IF_FAIL(append_session_temp_children());
  return checks;
}

Status ValidateNarrowInteger(const Column& column, const Value& value) {
  if (!column.IntegerValueFits(value)) {
    return {Status::kInvalidArgument,
            "assignment out of range for column " + column.Name().name};
  }
  return Status::kSuccess;
}

namespace {

// Decodes one JSON string token (surrounding quotes included) into a plain
// string.  Handles every escape the engine's canonical JSON validator accepts
// (expression/json_text.hpp): \" \\ \/ \b \f \n \r \t and \uXXXX, the latter
// joining a high/low surrogate pair into its code point and emitting UTF-8.
// Returns false on a malformed escape so the caller can decline the value
// instead of storing the escape's literal text (dropping only the backslash
// is what silently turned "caf\u00e9" into the stored "cafu00e9").
bool JsonUnescapeString(const std::string& token, std::string* out) {
  if (token.size() < 2 || token.front() != '"' || token.back() != '"') {
    return false;
  }
  out->clear();
  out->reserve(token.size());
  const auto hex_digit = [](char h) noexcept -> int {
    if (h >= '0' && h <= '9') {
      return h - '0';
    }
    if (h >= 'a' && h <= 'f') {
      return h - 'a' + 10;
    }
    if (h >= 'A' && h <= 'F') {
      return h - 'A' + 10;
    }
    return -1;
  };
  // Reads four hex digits at `at`; they must be content characters, so the
  // closing quote (the last byte of the token) can never be part of them.
  const auto read_hex4 = [&token, &hex_digit](size_t at,
                                              uint32_t* code) noexcept -> bool {
    if (at + 4 >= token.size()) {
      return false;
    }
    uint32_t value = 0;
    for (size_t k = 0; k < 4; ++k) {
      const int digit = hex_digit(token[at + k]);
      if (digit < 0) {
        return false;
      }
      value = (value << 4) | static_cast<uint32_t>(digit);
    }
    *code = value;
    return true;
  };
  const auto push_utf8 = [&out](uint32_t code_point) {
    if (code_point < 0x80) {
      out->push_back(static_cast<char>(code_point));
      return;
    }
    if (code_point < 0x800) {
      out->push_back(static_cast<char>(0xC0 | (code_point >> 6)));
      out->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
      return;
    }
    if (code_point < 0x10000) {
      out->push_back(static_cast<char>(0xE0 | (code_point >> 12)));
      out->push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
      out->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
      return;
    }
    out->push_back(static_cast<char>(0xF0 | (code_point >> 18)));
    out->push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
    out->push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
    out->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
  };
  for (size_t i = 1; i + 1 < token.size(); ++i) {
    const char c = token[i];
    if (c != '\\') {
      out->push_back(c);
      continue;
    }
    if (i + 1 >= token.size() - 1) {
      return false;
    }
    ++i;
    switch (token[i]) {
      case '"':
      case '\\':
      case '/':
        out->push_back(token[i]);
        break;
      case 'b':
        out->push_back('\b');
        break;
      case 'f':
        out->push_back('\f');
        break;
      case 'n':
        out->push_back('\n');
        break;
      case 'r':
        out->push_back('\r');
        break;
      case 't':
        out->push_back('\t');
        break;
      case 'u': {
        uint32_t code = 0;
        if (!read_hex4(i + 1, &code)) {
          return false;
        }
        i += 4;  // the loop's ++i steps onto the byte after the last digit
        if (code >= 0xD800 && code <= 0xDBFF) {
          // A high surrogate must be followed by its low half, spelled as a
          // second \uXXXX escape exactly like the canonical validator.
          if (i + 1 + 2 >= token.size() || token[i + 1] != '\\' ||
              token[i + 2] != 'u') {
            return false;
          }
          uint32_t low = 0;
          if (!read_hex4(i + 3, &low) || low < 0xDC00 || low > 0xDFFF) {
            return false;
          }
          i += 6;
          push_utf8(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00));
          break;
        }
        if (code >= 0xDC00 && code <= 0xDFFF) {
          return false;  // lone low surrogate
        }
        push_utf8(code);
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

bool ExpandStructInsertValue(const Value& single, size_t width,
                             std::vector<Value>* out) {
  if (width <= 1) {
    return false;
  }
  if (single.IsNull()) {
    *out = std::vector<Value>(width);
    return true;
  }
  if (single.type == ValueType::kStruct) {
    const auto& fields = single.StructFields();
    if (fields.size() != width) {
      return false;
    }
    out->clear();
    out->reserve(width);
    for (const auto& [name, val] : fields) {
      (void)name;
      out->push_back(val);
    }
    return true;
  }
  const auto json_value_to_value = [](const std::string& token,
                                      Value* parsed) -> bool {
    const std::string trimmed = [&] {
      size_t b = token.find_first_not_of(" \t\r\n");
      if (b == std::string::npos) {
        return std::string();
      }
      size_t e = token.find_last_not_of(" \t\r\n");
      return token.substr(b, e - b + 1);
    }();
    if (trimmed == "null") {
      *parsed = Value();
      return true;
    }
    if (trimmed == "true") {
      *parsed = Value(int64_t{1});
      return true;
    }
    if (trimmed == "false") {
      *parsed = Value(int64_t{0});
      return true;
    }
    if (trimmed.size() >= 2 && trimmed.front() == '"' &&
        trimmed.back() == '"') {
      std::string unescaped;
      if (!JsonUnescapeString(trimmed, &unescaped)) {
        return false;  // malformed escape: decline rather than store the
                       // escape's literal text
      }
      *parsed = Value(std::move(unescaped));
      return true;
    }
    if (!trimmed.empty()) {
      try {
        size_t consumed = 0;
        const int64_t as_int = std::stoll(trimmed, &consumed);
        if (consumed == trimmed.size()) {
          *parsed = Value(as_int);
          return true;
        }
        const double as_double = std::stod(trimmed, &consumed);
        if (consumed == trimmed.size()) {
          *parsed = Value(as_double);
          return true;
        }
      } catch (const std::exception& error) {
        (void)error;
      }
    }
    // Nested structs / arrays stay as their raw JSON text.
    if (!trimmed.empty() &&
        ((trimmed.front() == '{' && trimmed.back() == '}') ||
         (trimmed.front() == '[' && trimmed.back() == ']'))) {
      *parsed = Value(std::string(trimmed));
      return true;
    }
    return false;
  };

  const auto split_top_level = [](const std::string& body) {
    std::vector<std::string> parts;
    parts.reserve(std::min<size_t>(body.size(), 16));
    int depth = 0;
    bool in_str = false;
    char quote = '\0';
    std::string current;
    current.reserve(body.size());
    for (size_t i = 0; i < body.size(); ++i) {
      const char c = body[i];
      if (in_str) {
        current.push_back(c);
        if (c == '\\' && i + 1 < body.size()) {
          current.push_back(body[++i]);
        } else if (c == quote) {
          in_str = false;
        }
        continue;
      }
      if (c == '"' || c == '\'') {
        in_str = true;
        quote = c;
        current.push_back(c);
      } else if (c == '{' || c == '[' || c == '(') {
        ++depth;
        current.push_back(c);
      } else if (c == '}' || c == ']' || c == ')') {
        --depth;
        current.push_back(c);
      } else if (c == ',' && depth == 0) {
        parts.push_back(std::move(current));
        current.clear();
      } else {
        current.push_back(c);
      }
    }
    if (!current.empty()) {
      parts.push_back(std::move(current));
    }
    return parts;
  };

  if (single.type != ValueType::kVarChar) {
    return false;
  }
  const std::string text(single.value.varchar_value);
  if (text.size() < 2 || text.front() != '{' || text.back() != '}') {
    return false;
  }
  const std::vector<std::string> members =
      split_top_level(text.substr(1, text.size() - 2));
  if (members.size() != width) {
    return false;
  }
  std::vector<Value> expanded;
  expanded.reserve(width);
  for (const std::string& member : members) {
    // Each member is `"name":value`; the value starts after the first colon
    // outside quotes / nesting.
    size_t colon = std::string::npos;
    int depth = 0;
    bool in_str = false;
    char quote = '\0';
    for (size_t i = 0; i < member.size(); ++i) {
      const char c = member[i];
      if (in_str) {
        if (c == '\\') {
          ++i;
        } else if (c == quote) {
          in_str = false;
        }
        continue;
      }
      if (c == '"' || c == '\'') {
        in_str = true;
        quote = c;
      } else if (c == '{' || c == '[' || c == '(') {
        ++depth;
      } else if (c == '}' || c == ']' || c == ')') {
        --depth;
      } else if (c == ':' && depth == 0) {
        colon = i;
        break;
      }
    }
    std::string value_text =
        colon == std::string::npos ? member : member.substr(colon + 1);
    if (colon == std::string::npos) {
      // Anonymous positional shape: the member itself is the value.
      value_text = member;
    }
    Value parsed;
    if (!json_value_to_value(value_text, &parsed)) {
      return false;
    }
    expanded.push_back(std::move(parsed));
  }
  *out = std::move(expanded);
  return true;
}

class PlannedExplainExecutor final : public ExecutorBase {
 public:
  PlannedExplainExecutor(Executor inner, Plan plan)
      : plan_(std::move(plan)), inner_(std::move(inner)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    return inner_->NextBatch(destination, max_rows);
  }
  void Dump(std::ostream& output, int indent) const override {
    inner_->Dump(output, indent);
  }
  void Explain(std::ostream& output, int indent) const override {
    inner_->Explain(output, indent);
    if (plan_ == nullptr) {
      return;
    }
    const PlanExplainInfo& info = plan_->ExplainInfo();
    if (info.rule_name.empty() && info.physical_operator.empty() &&
        info.required_properties.empty() && info.provided_properties.empty() &&
        info.applied_rules.empty() && info.fallback_reason.empty()) {
      return;
    }
    const std::string pad(static_cast<size_t>(std::max(indent, 0)), ' ');
    output << "\n"
           << pad << "Rule: " << info.rule_name << "\n"
           << pad << "Physical operator: " << info.physical_operator << "\n"
           << pad << "Required properties: " << info.required_properties << "\n"
           << pad << "Provided properties: " << info.provided_properties;
    if (!info.applied_rules.empty()) {
      output << "\n" << pad << "Applied rules: " << info.applied_rules;
    }
    if (info.rule_name != "relational_ir") {
      output << "\n" << pad << "Estimated rows: rows~" << plan_->EmitRowCount();
    }
    if (!info.fallback_reason.empty()) {
      output << "\n" << pad << "Optimizer fallback: " << info.fallback_reason;
    }
  }
  Status GetStatus() const override { return inner_->GetStatus(); }
  [[nodiscard]] const Executor& Inner() const noexcept { return inner_; }

 private:
  Plan plan_;
  Executor inner_;
};

}  // namespace

std::vector<ValueType> SchemaColumnTypes(const Schema& schema) {
  std::vector<ValueType> types;
  types.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    types.push_back(schema.GetColumn(i).Type());
  }
  return types;
}

std::vector<Column> SchemaColumns(const Schema& schema) {
  std::vector<Column> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    cols.push_back(schema.GetColumn(i));
  }
  return cols;
}

Executor WithPlanExplain(Executor executor, Plan plan,
                         std::vector<ValueType>* output_types,
                         std::vector<Column>* output_columns) {
  if (executor == nullptr || plan == nullptr) {
    return executor;
  }
  if (output_types != nullptr) {
    // The plan's output schema carries the declared column types; capture
    // them before `plan` moves into the explain wrapper so wire consumers
    // (e.g. pgwire RowDescription) see real types even for empty results.
    *output_types = SchemaColumnTypes(plan->GetSchema());
  }
  if (output_columns != nullptr) {
    *output_columns = SchemaColumns(plan->GetSchema());
  }
  return std::make_shared<PlannedExplainExecutor>(std::move(executor),
                                                  std::move(plan));
}

std::optional<ExplainRequest> ParseExplain(std::string_view sql) {
  auto trim = [](std::string_view value) {
    // Skip leading whitespace and SQL comments so a trace header before
    // EXPLAIN does not bypass this Prepare-level string-prefix detection.
    for (;;) {
      while (!value.empty() &&
             std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
      }
      if (value.starts_with("--") || value.starts_with("#")) {
        const size_t nl = value.find_first_of("\r\n");
        if (nl == std::string_view::npos) {
          return std::string_view{};
        }
        value.remove_prefix(nl + 1);
        continue;
      }
      if (value.starts_with("/*")) {
        size_t pos = 2;
        int depth = 1;
        while (pos + 1 < value.size() && depth > 0) {
          if (value[pos] == '/' && value[pos + 1] == '*') {
            ++depth;
            pos += 2;
          } else if (value[pos] == '*' && value[pos + 1] == '/') {
            --depth;
            pos += 2;
          } else {
            ++pos;
          }
        }
        if (depth > 0) {
          return std::string_view{};
        }
        value.remove_prefix(pos);
        continue;
      }
      break;
    }
    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.back()))) {
      value.remove_suffix(1);
    }
    return value;
  };
  auto consume = [&](std::string_view* input, std::string_view keyword) {
    *input = trim(*input);
    if (input->size() < keyword.size()) {
      return false;
    }
    for (size_t i = 0; i < keyword.size(); ++i) {
      if (AsciiToUpper((*input)[i]) != keyword[i]) {
        return false;
      }
    }
    if (input->size() != keyword.size()) {
      const auto next = static_cast<unsigned char>((*input)[keyword.size()]);
      // A comment begins a new token just like whitespace or ';', so
      // EXPLAIN/*c*/ANALYZE and EXPLAIN/**/SELECT stay recognisable.
      const bool comment_boundary =
          next == '#' ||
          (keyword.size() + 1 < input->size() &&
           ((next == '/' && (*input)[keyword.size() + 1] == '*') ||
            (next == '-' && (*input)[keyword.size() + 1] == '-')));
      if (!std::isspace(next) && next != ';' && next != '(' &&
          !comment_boundary) {
        return false;
      }
    }
    input->remove_prefix(keyword.size());
    return true;
  };

  std::string_view remainder = sql;
  if (!consume(&remainder, "EXPLAIN")) {
    return std::nullopt;
  }
  bool analyze = false;
  bool pipeline = false;
  remainder = trim(remainder);
  // PostgreSQL-style parenthesized options: EXPLAIN (ANALYZE [TRUE|FALSE], ...)
  // Distinguish from a parenthesized query such as EXPLAIN (SELECT 1) or
  // EXPLAIN ((SELECT 1)) by peeking at the first token inside '('.
  auto read_word = [](std::string_view* input) {
    size_t len = 0;
    while (len < input->size() &&
           (std::isalnum(static_cast<unsigned char>((*input)[len])) ||
            (*input)[len] == '_')) {
      ++len;
    }
    std::string word;
    word.reserve(len);
    for (size_t i = 0; i < len; ++i) {
      word.push_back(AsciiToUpper((*input)[i]));
    }
    input->remove_prefix(len);
    return word;
  };
  bool parsed_parenthesized_options = false;
  if (!remainder.empty() && remainder.front() == '(') {
    std::string_view inner = remainder.substr(1);
    inner = trim(inner);
    std::string_view peek = inner;
    const std::string first_word = read_word(&peek);
    const bool is_parenthesized_query =
        (!inner.empty() && inner.front() == '(') || first_word == "SELECT" ||
        first_word == "WITH";
    if (!is_parenthesized_query) {
      parsed_parenthesized_options = true;
      bool saw_option = false;
      for (;;) {
        inner = trim(inner);
        if (inner.empty()) {
          return ExplainRequest{.query = {},
                                .error = "unterminated EXPLAIN option list"};
        }
        if (inner.front() == ')') {
          if (!saw_option) {
            return ExplainRequest{.query = {},
                                  .error = "empty EXPLAIN option list"};
          }
          inner.remove_prefix(1);
          remainder = inner;
          break;
        }
        const std::string option = read_word(&inner);
        if (option.empty()) {
          return ExplainRequest{.query = {},
                                .error = "invalid EXPLAIN option list"};
        }
        saw_option = true;
        inner = trim(inner);
        bool flag_value = true;
        if (!inner.empty() && inner.front() != ',' && inner.front() != ')') {
          const std::string value = read_word(&inner);
          if (value == "TRUE" || value == "ON" || value == "1") {
            flag_value = true;
          } else if (value == "FALSE" || value == "OFF" || value == "0") {
            flag_value = false;
          } else if (option == "ANALYZE" || option == "PIPELINE") {
            return ExplainRequest{
                .query = {},
                .error = "invalid boolean value for EXPLAIN option '" + option +
                         "'"};
          } else {
            return ExplainRequest{
                .query = {},
                .error = "EXPLAIN option '" + option + "' is not supported"};
          }
        }
        if (option == "ANALYZE") {
          analyze = flag_value;
        } else if (option == "PIPELINE") {
          pipeline = flag_value;
        } else {
          return ExplainRequest{
              .query = {},
              .error = "EXPLAIN option '" + option + "' is not supported"};
        }
        inner = trim(inner);
        if (!inner.empty() && inner.front() == ',') {
          inner.remove_prefix(1);
          inner = trim(inner);
          if (!inner.empty() && inner.front() == ')') {
            return ExplainRequest{.query = {},
                                  .error = "invalid EXPLAIN option list"};
          }
          continue;
        }
        if (!inner.empty() && inner.front() == ')') {
          inner.remove_prefix(1);
          remainder = inner;
          break;
        }
        return ExplainRequest{.query = {},
                              .error = "invalid EXPLAIN option list"};
      }
    }
  }
  if (!parsed_parenthesized_options) {
    analyze = consume(&remainder, "ANALYZE");
    pipeline = consume(&remainder, "PIPELINE");
    if (!analyze && !pipeline) {  // NOLINT(bugprone-branch-clone) reviewed
                                  // intentional pattern
      // Also accept the reversed keyword order EXPLAIN PIPELINE ANALYZE.
      analyze = consume(&remainder, "ANALYZE");
    } else if (pipeline && !analyze) {
      analyze = consume(&remainder, "ANALYZE");
    }
  }
  remainder = trim(remainder);
  if (remainder.empty()) {
    return ExplainRequest{
        .analyze = analyze, .pipeline = pipeline, .query = {}, .error = {}};
  }
  return ExplainRequest{.analyze = analyze,
                        .pipeline = pipeline,
                        .query = remainder,
                        .error = {}};
}

std::vector<Row> ExplainRows(std::string_view plan) {
  std::vector<Row> rows;
  size_t begin = 0;
  while (begin <= plan.size()) {
    const size_t end = plan.find('\n', begin);
    const std::string_view line = end == std::string_view::npos
                                      ? plan.substr(begin)
                                      : plan.substr(begin, end - begin);
    if (!line.empty()) {
      rows.emplace_back(std::vector<Value>{Value(std::string(line))});
    }
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
  }
  return rows;
}

std::optional<AnalyzeRequest> ParseAnalyze(std::string_view sql) {
  auto trim = [](std::string_view value) {
    // Skip leading whitespace and SQL comments, mirroring ParseExplain's
    // trim: `ANALYZE/*c*/TABLE t` must recognize both keywords even though
    // consume only removes the keyword bytes themselves.
    for (;;) {
      while (!value.empty() &&
             std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
      }
      if (value.starts_with("--") || value.starts_with("#")) {
        const size_t nl = value.find_first_of("\r\n");
        if (nl == std::string_view::npos) {
          return std::string_view{};
        }
        value.remove_prefix(nl + 1);
        continue;
      }
      if (value.starts_with("/*")) {
        size_t pos = 2;
        int depth = 1;
        while (pos + 1 < value.size() && depth > 0) {
          if (value[pos] == '/' && value[pos + 1] == '*') {
            ++depth;
            pos += 2;
          } else if (value[pos] == '*' && value[pos + 1] == '/') {
            --depth;
            pos += 2;
          } else {
            ++pos;
          }
        }
        if (depth > 0) {
          return std::string_view{};
        }
        value.remove_prefix(pos);
        continue;
      }
      break;
    }
    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.back()))) {
      value.remove_suffix(1);
    }
    return value;
  };
  // Strip trailing comments and every trailing semicolon, not just one: a
  // trace prefix such as `ANALYZE t;;` or `ANALYZE t; --c` must still parse.
  auto strip_tail = [&](std::string_view value) {
    for (;;) {
      value = trim(value);
      // A `--` only opens a trailing line comment when it is outside any
      // quoted identifier (`"t --x"`) and outside a block comment
      // (`/* note -- keep */`). Scan from the front with quote/comment
      // state instead of relying on rfind("--") + preceding whitespace.
      bool in_single = false;
      bool in_double = false;
      bool in_backtick = false;
      bool in_block = false;
      size_t line_comment = std::string_view::npos;
      for (size_t i = 0; i < value.size(); ++i) {
        const char c = value[i];
        const char next = i + 1 < value.size() ? value[i + 1] : '\0';
        if (in_block) {
          if (c == '*' && next == '/') {
            in_block = false;
            ++i;
          }
          continue;
        }
        if (in_single || in_double || in_backtick) {
          if (c == '\\') {
            ++i;
            continue;
          }
          if ((in_single && c == '\'') || (in_double && c == '"') ||
              (in_backtick && c == '`')) {
            in_single = in_double = in_backtick = false;
          }
          continue;
        }
        if (c == '\'') {
          in_single = true;
        } else if (c == '"') {
          in_double = true;
        } else if (c == '`') {
          in_backtick = true;
        } else if (c == '/' && next == '*') {
          in_block = true;
          ++i;
        } else if ((c == '-' && next == '-') || c == '#') {
          const size_t comment_start = i;
          // The rest of this line is comment text; skip it.
          while (i + 1 < value.size() && value[i + 1] != '\n' &&
                 value[i + 1] != '\r') {
            ++i;
          }
          // Only a trailing line comment (reaching the end of `value` with no
          // following line) can be removed from the suffix; a mid-statement
          // line comment followed by another line (e.g. `ANALYZE t -- note\n,
          // u`) is skipped in place by `trim` during token scanning.
          // Outside quoted identifiers and block comments, `--` and `#` open a
          // SQL line comment regardless of the preceding token (e.g. `ANALYZE
          // t;--c` or `ANALYZE t;#c`).
          if (i + 1 >= value.size()) {
            line_comment = comment_start;
          }
        }
      }
      if (line_comment != std::string_view::npos) {
        value.remove_suffix(value.size() - line_comment);
        continue;
      }
      if (value.size() >= 2 && value.back() == '/' &&
          value[value.size() - 2] == '*') {
        const size_t open = value.rfind("/*", value.size() - 2);
        if (open != std::string_view::npos) {
          value.remove_suffix(value.size() - open);
          continue;
        }
      }
      if (!value.empty() && value.back() == ';') {
        value.remove_suffix(1);
        continue;
      }
      break;
    }
    return trim(value);
  };
  auto consume = [&](std::string_view* input, std::string_view keyword) {
    *input = trim(*input);
    if (input->size() < keyword.size()) {
      return false;
    }
    for (size_t i = 0; i < keyword.size(); ++i) {
      if (AsciiToUpper((*input)[i]) != keyword[i]) {
        return false;
      }
    }
    if (input->size() != keyword.size()) {
      const auto next = static_cast<unsigned char>((*input)[keyword.size()]);
      // A comment begins a new token just like whitespace or ';', so
      // ANALYZE/*c*/TABLE and ANALYZE/**/t stay recognisable.
      const bool comment_boundary =
          next == '#' ||
          (keyword.size() + 1 < input->size() &&
           ((next == '/' && (*input)[keyword.size() + 1] == '*') ||
            (next == '-' && (*input)[keyword.size() + 1] == '-')));
      if (!std::isspace(next) && next != ';' && !comment_boundary) {
        return false;
      }
    }
    input->remove_prefix(keyword.size());
    return true;
  };

  std::string_view remainder = sql;
  if (!consume(&remainder, "ANALYZE")) {
    return std::nullopt;
  }
  remainder = strip_tail(remainder);
  // A bare TABLE may itself be the requested relation.
  auto after_table = remainder;
  if (consume(&after_table, "TABLE") && !trim(after_table).empty() &&
      trim(after_table).front() != ',') {
    remainder = after_table;
  }
  remainder = trim(remainder);

  AnalyzeRequest request;
  if (remainder.empty()) {
    return request;
  }

  while (!remainder.empty()) {
    remainder = trim(remainder);
    if (remainder.empty()) {
      return std::nullopt;
    }
    if (remainder.front() == '`') {
      size_t pos = 1;
      std::string unquoted;
      bool closed = false;
      while (pos < remainder.size()) {
        const char ch = remainder[pos];
        if (ch == '\\' && pos + 1 < remainder.size()) {
          unquoted.push_back(remainder[pos + 1]);
          pos += 2;
          continue;
        }
        if (ch == '`') {
          ++pos;
          closed = true;
          break;
        }
        unquoted.push_back(ch);
        ++pos;
      }
      if (!closed || unquoted.empty()) {
        return std::nullopt;
      }
      request.tables.push_back(std::move(unquoted));
      remainder.remove_prefix(pos);
    } else {
      if (std::isalpha(static_cast<unsigned char>(remainder.front())) == 0 &&
          remainder.front() != '_') {
        return std::nullopt;
      }
      size_t length = 1;
      while (
          length < remainder.size() &&
          (std::isalnum(static_cast<unsigned char>(remainder[length])) != 0 ||
           remainder[length] == '_')) {
        ++length;
      }
      request.tables.emplace_back(remainder.substr(0, length));
      remainder.remove_prefix(length);
    }
    remainder = trim(remainder);
    if (remainder.empty()) {
      break;
    }
    if (remainder.front() != ',') {
      return std::nullopt;
    }
    remainder.remove_prefix(1);
    remainder = trim(remainder);
    if (remainder.empty()) {
      return std::nullopt;
    }
  }
  return request;
}

StatusOr<Executor> ExecuteAnalyze(Database& database, TransactionContext& ctx,
                                  const AnalyzeRequest& request) {
  std::vector<std::string> tables = request.tables;
  if (tables.empty()) {
    ASSIGN_OR_RETURN(std::vector<std::string>, all_tables,
                     database.TryListTables(ctx));
    tables = std::move(all_tables);
  }
  std::vector<Row> rows;
  rows.reserve(tables.size());
  bool any_compacted = false;
  for (const std::string& table : tables) {
    const std::optional<std::string> temp_phys =
        ResolveSessionTempTable(database.CatalogInstanceId(), table);
    const std::string& physical = temp_phys.has_value() ? *temp_phys : table;
    if (!temp_phys.has_value() &&
        database.AutoCompactTableForAnalyze(ctx, physical)) {
      any_compacted = true;
    }
    const Status refreshed = database.RefreshStatistics(ctx, physical);
    if (refreshed != Status::kSuccess) {
      if (refreshed == Status::kNotExists && refreshed.GetMessage().empty()) {
        return StatusError(StatusCode::kNotExists,
                           "table " + table + " not found");
      }
      return refreshed;
    }
    ctx.EraseCachedRelation(table);
    if (temp_phys.has_value()) {
      ctx.EraseCachedRelation(physical);
    }
    StatusOr<std::shared_ptr<TableStatistics>> stats = ctx.GetStats(table);
    if (!stats.HasValue()) {
      return stats.GetStatus();
    }
    rows.emplace_back(std::vector<Value>{
        Value(std::string("ANALYZE")), Value(std::string(table)),
        Value(static_cast<int64_t>(stats.Value()->Rows()))});
  }
  if (any_compacted) {
    RETURN_IF_FAIL(database.WriteCheckpoint().GetStatus());
  }
  return Executor(std::make_shared<ConstantExecutor>(std::move(rows)));
}

std::optional<Executor> ServeCompiledInsert(TransactionContext& ctx,
                                            const CompiledPlan& compiled,
                                            std::vector<Value> parameters) {
  const CompiledPlan::InsertShape& shape = *compiled.insert_shape;
  auto values = std::make_shared<const PreparedValues>(std::move(parameters));
  std::vector<Row> rows;
  rows.reserve(shape.cells.size());
  for (const auto& cells : shape.cells) {
    std::vector<Value> evaluated;
    evaluated.reserve(cells.size());
    for (const Expression& cell : cells) {
      // Slots receive this execution's values; slot-free subtrees are shared
      // immutable nodes, so cloning cost is proportional to literals only.
      StatusOr<Value> value =
          CloneWithPreparedValues(cell, values)->TryEvaluate(Row(), Schema());
      if (!value.HasValue()) {
        // The slow path re-evaluates and surfaces the diagnostic.
        return std::nullopt;
      }
      evaluated.push_back(value.MoveValue());
    }
    if (shape.has_named_columns) {
      // Destination offsets were validated at fill time; replay them.
      std::vector<Value> reordered(shape.schema.ColumnCount());
      // Seed omitted columns with their declared DEFAULT, exactly like the
      // slow INSERT path: only the first execution was applying it, so a
      // replayed statement stored NULL in those columns.
      for (size_t i = 0; i < reordered.size(); ++i) {
        const Column& col = shape.schema.GetColumn(static_cast<slot_t>(i));
        if (auto def = col.DefaultValue(); def.has_value()) {
          reordered[i] = std::move(*def);
        }
      }
      for (size_t i = 0; i < evaluated.size(); ++i) {
        reordered[shape.reorder[i]] = evaluated[i];
      }
      evaluated = std::move(reordered);
    }
    for (size_t i = 0; i < evaluated.size(); ++i) {
      // Same coercion and type-parameter validation rules as the legacy INSERT
      // path so behavior is identical for every parameter combination.
      const auto& col = shape.schema.GetColumn(i);
      const ValueType expected = col.Type();
      if (!evaluated[i].IsNull() && expected == ValueType::kDate &&
          evaluated[i].type == ValueType::kVarChar) {
        StatusOr<Value> parsed =
            Value::TryDate(evaluated[i].value.varchar_value);
        if (!parsed.HasValue()) {
          return std::nullopt;
        }
        evaluated[i] = parsed.MoveValue();
      }
      if (col.ValidateAndCoerceValue(&evaluated[i]) != Status::kSuccess) {
        // The slow path re-validates and surfaces the diagnostic.
        return std::nullopt;
      }
      if (!evaluated[i].IsNull() && evaluated[i].type != expected) {
        return std::nullopt;  // Legacy path reports the precise error.
      }
    }
    rows.emplace_back(std::move(evaluated));
  }
  StatusOr<std::vector<ForeignKeyCheck>> fk_checks =
      ResolveForeignKeyChecks(ctx, *shape.table);
  if (!fk_checks.HasValue()) {
    return std::nullopt;
  }
  return Executor(std::make_shared<Insert>(
      ctx.txn_, shape.table.get(),
      std::make_shared<ConstantExecutor>(std::move(rows)),
      InsertExecutionMode::kDefault, /*enforce_primary_key=*/false,
      /*upsert_offsets=*/std::vector<size_t>{},
      /*assert_rows_modified=*/-1, fk_checks.MoveValue()));
}

std::vector<Expression> InstallPlanSlots(const Plan& plan,
                                         const std::vector<Value>& parameters) {
  if (!plan || parameters.empty()) {
    return {};
  }
  std::vector<Expression> slots;
  size_t cursor = 0;
  if (!plan->InstallParameterSlots(parameters, &cursor, &slots)) {
    return {};
  }
  std::vector<char> seen(parameters.size(), 0);
  for (const Expression& expression : slots) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(expression.get());
    if (slot == nullptr || slot->Index() >= parameters.size() ||
        slot->GetValue() != parameters[slot->Index()]) {
      return {};
    }
    seen[slot->Index()] = 1;
  }
  if (std::find(seen.begin(), seen.end(), 0) != seen.end()) {
    return {};
  }
  return slots;
}

CompiledPlanPtr RememberSpecializedPlan(
    const std::string& fingerprint, uint64_t epoch,
    std::vector<Value> parameters, CompiledPlan::Kind kind, Plan plan,
    std::shared_ptr<Table> table, const Database* database,
    const TransactionContext& ctx, std::vector<Expression> slots) {
  if (fingerprint.empty()) {
    return nullptr;
  }
  if (!slots.empty() && (plan == nullptr || !plan->ContainsParameterSlots())) {
    slots.clear();
  }
  auto compiled = std::make_shared<CompiledPlan>();
  compiled->kind = kind;
  compiled->database = database;
  compiled->epoch = epoch;
  compiled->opt_bits = CurrentPlanOptToggleBits();
  compiled->parameters = std::move(parameters);
  compiled->parameter_slots = std::move(slots);
  compiled->plan = std::move(plan);
  compiled->table = std::move(table);
  // The plan tree borrows fill-time Tables (and their indexes) whose
  // shared_ptrs live only in ctx.tables_; pin them so cache hits after this
  // transaction ends do not replay freed memory (e.g. subquery scans inside
  // UPDATE/DELETE predicates).
  compiled->retained_tables.reserve(ctx.tables_.size());
  for (const auto& entry : ctx.tables_) {
    compiled->retained_tables.push_back(entry.second);
  }
  // The plan tree borrows fill-time TableStatistics whose shared_ptr lives
  // only in ctx.stats_; pin them so ANALYZE/DROP invalidation cannot leave
  // replayed scans reading freed memory.
  compiled->retained_stats.reserve(ctx.stats_.size());
  for (const auto& entry : ctx.stats_) {
    compiled->retained_stats.push_back(entry.second);
  }
  StoreThreadCompiledPlan(fingerprint, compiled);
  return compiled;
}

namespace {

// Nested per-row array DML (UPDATE ... SET (DELETE/UPDATE/INSERT ...)).
// Each matching row is rewritten in place: the target column holds an ARRAY,
// and every nested item filters / transforms / appends its elements. The
// element variable visible to item predicates is the last component of the
// target path; outer row columns stay reachable through the scope chain so
// correlated references and subqueries keep working.
StatusOr<Executor> ExecuteNestedArrayUpdate(TransactionContext& ctx,
                                            const UpdateStatement& update,
                                            Table* table) {
  const Schema& schema = table->GetSchema();
  struct ResolvedItem {
    size_t offset;
    std::string element_name;
    std::vector<std::string> proto_path;
    const NestedDmlItem* item;
  };
  std::vector<ResolvedItem> resolved;
  resolved.reserve(update.NestedItems().size());
  for (const NestedDmlItem& item : update.NestedItems()) {
    std::vector<std::string> path;
    path.reserve(item.target_path.size() + 1);
    size_t start = 0;
    for (size_t pos = 0; pos <= item.target_path.size(); ++pos) {
      if (pos == item.target_path.size() || item.target_path[pos] == '.') {
        path.push_back(item.target_path.substr(start, pos - start));
        start = pos + 1;
      }
    }
    if (path.empty() || path.front().empty()) {
      return Status(Status::kInvalidArgument,
                    "nested DML target not found: " + item.target_path);
    }
    const int offset = schema.Offset(ColumnName(path.front()));
    if (offset < 0) {
      return Status(Status::kInvalidArgument,
                    "nested DML target not found: " + item.target_path);
    }
    std::vector<std::string> proto_path;
    if (path.size() > 1) {
      proto_path.assign(path.begin() + 1, path.end());
    }
    resolved.push_back(ResolvedItem{.offset = static_cast<size_t>(offset),
                                    .element_name = path.back(),
                                    .proto_path = std::move(proto_path),
                                    .item = &item});
  }

  QueryData query;
  query.from_ = {update.TableName()};
  query.where_ = update.WhereClause() ? update.WhereClause()
                                      : ConstantValueExp(Value(true));
  query.select_.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const std::string& col_name = schema.GetColumn(i).Name().name;
    query.select_.emplace_back(
        col_name, ColumnValueExp(ColumnName(update.TableName(), col_name)));
  }
  query.require_row_position_ = true;
  if (const Status rewrite_st = query.Rewrite(ctx);
      rewrite_st != Status::kSuccess) {
    if (rewrite_st == Status::kNotExists && rewrite_st.GetMessage().empty()) {
      return StatusError(StatusCode::kNotExists, "column not found");
    }
    return rewrite_st;
  }
  ASSIGN_OR_RETURN(Plan, plan, Optimizer::Optimize(query, ctx));
  Executor source = plan->EmitExecutor(ctx);

  int64_t modified_rows = 0;
  Row new_row;
  RowPosition position;
  while (source->Next(&new_row, &position)) {
    // Per-cell array edit state: UPDATE predicates match against the array
    // as of the last DELETE / INSERT (or the original contents), so writes
    // from sibling nested UPDATEs never see one another, while DELETEs take
    // effect immediately in order.
    struct ArrayEditState {
      std::vector<Value> working;
      std::vector<Value> update_baseline;
      // Flags marking elements already rewritten by a nested UPDATE: a
      // second UPDATE touching the same element is a conflict.
      std::vector<bool> update_touched;
      bool loaded{false};
    };
    std::map<size_t, ArrayEditState> edit_state;
    for (const ResolvedItem& entry : resolved) {
      const NestedDmlItem& item = *entry.item;
      Value& cell = new_row.values_[entry.offset];
      const bool proto_target = !entry.proto_path.empty();
      Value array_cell = cell;
      std::string proto_type;
      if (proto_target) {
        if (cell.IsNull() || cell.type != ValueType::kVarChar) {
          return Status(Status::kInvalidArgument,
                        "Cannot execute nested DML on a NULL protocol message");
        }
        proto_type = InferProtoTypeName(
            std::string_view(cell.value.varchar_value), entry.proto_path);
        Value extracted;
        // T3665: read through the FULL path like the SetField side does;
        // passing only .back() extracted a top-level field named after the
        // leaf, so nested repeated fields (msg.a.b) were never found.
        StatusOr<bool> found = TryProtoTextGetFieldPath(
            cell.value.varchar_value, entry.proto_path, &extracted);
        if (!found.HasValue()) {
          return found.GetStatus();
        }
        if (!found.Value() || !extracted.IsArray()) {
          return Status(Status::kInvalidArgument,
                        "nested DML target is not a repeated "
                        "protocol field: " +
                            item.target_path);
        }
        array_cell = std::move(extracted);
      }
      Value& edit_cell = proto_target ? array_cell : cell;
      // The element column's declared type must come from the array's real
      // elements, not a hardcoded INT64: ARRAY<STRING>/<DOUBLE>/<STRUCT> all
      // flowed into an INT64 scope and mis-resolved the element expression.
      ValueType element_type = ValueType::kNull;
      if (!edit_cell.IsNull()) {
        if (edit_cell.IsArray()) {
          for (const Value& element : edit_cell.ArrayElements()) {
            if (!element.IsNull()) {
              element_type = element.type;
              break;
            }
          }
        } else {
          element_type = edit_cell.type;
        }
      }
      const Column element_column(ColumnName("", entry.element_name),
                                  element_type);
      Schema element_schema("", {element_column});
      relational_detail::Scope outer_scope{
          .row = &new_row, .schema = &schema, .outer = nullptr};
      auto eval_on_element = [&](const Expression& expr,
                                 const Value& element) -> StatusOr<Value> {
        if (!expr) {
          return Value(true);
        }
        Row element_row({element});
        relational_detail::Scope element_scope{.row = &element_row,
                                               .schema = &element_schema,
                                               .outer = &outer_scope};
        return relational_detail::TryEvaluate(expr, element_scope, nullptr, ctx,
                                              relational_detail::CteMap{});
      };
      ArrayEditState& state = edit_state[entry.offset];
      auto load_working = [&]() {
        if (!state.loaded) {
          state.working = edit_cell.ArrayElements();
          state.update_baseline = state.working;
          state.update_touched.assign(state.working.size(), false);
          state.loaded = true;
        }
      };
      switch (item.kind) {
        case NestedDmlItem::Kind::kDelete: {
          if (edit_cell.IsNull()) {
            return Status(
                Status::kInvalidArgument,
                "Cannot execute a nested DELETE statement on a NULL array "
                "value");
          }
          if (!edit_cell.IsArray()) {
            return Status(Status::kInvalidArgument,
                          "nested DELETE requires an ARRAY value "
                          "in column " +
                              item.target_path);
          }
          load_working();
          std::vector<Value> kept;
          kept.reserve(state.working.size());
          int64_t touched = 0;
          for (Value& element : state.working) {
            ASSIGN_OR_RETURN(Value, matches,
                             (eval_on_element(item.predicate, element)));
            if (!matches.IsNull() && relational_detail::Truthy(matches)) {
              ++touched;
            } else {
              kept.push_back(std::move(element));
            }
          }
          if (item.assert_rows_modified >= 0 &&
              touched != item.assert_rows_modified) {
            std::ostringstream message;
            message << "ASSERT_ROWS_MODIFIED expected "
                    << item.assert_rows_modified
                    << " array elements modified, but found " << touched;
            return Status(Status::kInvalidArgument, message.str());
          }
          state.working = std::move(kept);
          state.update_baseline = state.working;
          state.update_touched.assign(state.working.size(), false);
          edit_cell =
              Value::Array(state.working, edit_cell.ArrayElementSqlType());
          break;
        }
        case NestedDmlItem::Kind::kUpdate: {
          if (edit_cell.IsNull()) {
            return Status(
                Status::kInvalidArgument,
                "Cannot execute a nested UPDATE statement on a NULL array "
                "value");
          }
          if (!edit_cell.IsArray()) {
            return Status(Status::kInvalidArgument,
                          "nested UPDATE requires an ARRAY value "
                          "in column " +
                              item.target_path);
          }
          load_working();
          int64_t touched = 0;
          for (size_t i = 0; i < state.working.size(); ++i) {
            ASSIGN_OR_RETURN(
                Value, matches,
                (eval_on_element(item.predicate, state.update_baseline[i])));
            if (!matches.IsNull() && relational_detail::Truthy(matches)) {
              if (i < state.update_touched.size() && state.update_touched[i]) {
                return Status(
                    Status::kInvalidArgument,
                    "Attempted to modify an array element with multiple "
                    "nested UPDATE statements");
              }
              ++touched;
              if (i < state.update_touched.size()) {
                state.update_touched[i] = true;
              }
              ASSIGN_OR_RETURN(
                  Value, assigned,
                  (eval_on_element(item.set_value, state.update_baseline[i])));
              state.working[i] = std::move(assigned);
            }
          }
          if (item.assert_rows_modified >= 0 &&
              touched != item.assert_rows_modified) {
            std::ostringstream message;
            message << "ASSERT_ROWS_MODIFIED expected "
                    << item.assert_rows_modified
                    << " array elements modified, but found " << touched;
            return Status(Status::kInvalidArgument, message.str());
          }
          edit_cell =
              Value::Array(state.working, edit_cell.ArrayElementSqlType());
          break;
        }
        case NestedDmlItem::Kind::kInsert: {
          if (edit_cell.IsNull()) {
            return Status(
                Status::kInvalidArgument,
                "Cannot execute a nested INSERT statement on a NULL array "
                "value");
          }
          if (!edit_cell.IsArray()) {
            return Status(Status::kInvalidArgument,
                          "nested INSERT requires an ARRAY value "
                          "in column " +
                              item.target_path);
          }
          load_working();
          int64_t inserted = 0;
          if (item.insert_query != nullptr) {
            StatusOr<relational_detail::Relation> produced_query =
                relational_detail::ExecuteQuery(ctx, *item.insert_query,
                                                &outer_scope, {});
            if (!produced_query.HasValue()) {
              return Status(
                  Status::kInvalidArgument,
                  std::string(produced_query.GetStatus().GetMessage()));
            }
            relational_detail::Relation produced = produced_query.MoveValue();
            RETURN_IF_FAIL(produced.ForEachRow([&](const Row& row) {
              if (!row.values_.empty()) {
                state.working.push_back(row.values_.front());
                ++inserted;
              }
            }));
          } else {
            for (const auto& values : item.insert_values) {
              if (values.empty()) {
                continue;
              }
              ASSIGN_OR_RETURN(Value, item_value,
                               (relational_detail::TryEvaluate(
                                   values.front(), outer_scope, nullptr, ctx,
                                   relational_detail::CteMap{})));
              state.working.push_back(std::move(item_value));
              ++inserted;
            }
          }
          if (item.assert_rows_modified >= 0 &&
              inserted != item.assert_rows_modified) {
            std::ostringstream message;
            message << "ASSERT_ROWS_MODIFIED expected "
                    << item.assert_rows_modified
                    << " array elements modified, but found " << inserted;
            return Status(Status::kInvalidArgument, message.str());
          }
          state.update_baseline = state.working;
          edit_cell =
              Value::Array(state.working, edit_cell.ArrayElementSqlType());
          break;
        }
      }
      if (proto_target) {
        ASSIGN_OR_RETURN(
            std::optional<std::string>, rewritten,
            TryProtoTextSetField(std::string(cell.value.varchar_value),
                                 entry.proto_path, edit_cell, proto_type));
        if (!rewritten.has_value()) {
          return Status(
              Status::kInvalidArgument,
              "failed to write nested DML update to protocol field: " +
                  item.target_path);
        }
        cell = Value(std::string(*rewritten));
      }
    }
    StatusOr<RowPosition> updated = table->Update(ctx.txn_, position, new_row);
    if (updated.GetStatus() != Status::kSuccess) {
      // Preserve the storage/MVCC status code so retryable conflicts and
      // no-space errors are distinguishable from schema errors.
      return StatusError(updated.GetStatus().GetCode(),
                         "update failed on table " +
                             std::string(schema.Name()) + ": " +
                             ToString(updated.GetStatus()));
    }
    ++modified_rows;
  }
  // Next()==false reads as EOF, so a scan that failed mid-drain (an overflow
  // inside the WHERE conjuncts, a corrupt page) would otherwise report the
  // rows applied so far as a successful UPDATE.
  RETURN_IF_FAIL(source->GetStatus());
  if (update.HasAssert() && modified_rows != update.AssertRowsModified()) {
    return Status(Status::kInvalidArgument,
                  "ASSERT_ROWS_MODIFIED was specified with " +
                      std::to_string(update.AssertRowsModified()) +
                      " rows, but " + std::to_string(modified_rows) +
                      " rows were modified");
  }
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("Update Rows"), Value(modified_rows)})));
}

namespace {

namespace {

std::string EscapeStructKey(std::string_view text) {
  std::string escaped;
  escaped.reserve(text.size() * 2);
  for (const char c : text) {
    switch (c) {
      case '"':
        escaped += "\\\"";
        break;
      case '\\':
        escaped += "\\\\";
        break;
      default:
        escaped.push_back(c);
    }
  }
  return escaped;
}

}  // namespace

// Decodes one struct-member token. Legacy constructor storage embeds nested
// objects/arrays as *quoted* raw JSON (the writer did not escape inner
// quotes); unwrap those so navigation sees real objects.
Value DecodeStructMember(const std::string& text) {
  std::string trimmed = text;
  size_t b = trimmed.find_first_not_of(" \t\r\n");
  if (b == std::string::npos) {
    return {};
  }
  size_t e = trimmed.find_last_not_of(" \t\r\n");
  trimmed = trimmed.substr(b, e - b + 1);
  if (trimmed.size() >= 4 && trimmed.front() == '"' && trimmed.back() == '"') {
    const std::string inner = trimmed.substr(1, trimmed.size() - 2);
    if (!inner.empty() && ((inner.front() == '{' && inner.back() == '}') ||
                           (inner.front() == '[' && inner.back() == ']'))) {
      return Value(std::string(inner));
    }
  }
  Value parsed;
  if (!JsonTextToValue(trimmed, &parsed)) {
    parsed = Value(std::move(trimmed));
  }
  return parsed;
}

// Resolves `segs` member positions inside `json` by name; returns the index
// at every level or an empty optional when the path does not exist here.
// Resolves a dotted STRUCT path against either a native ValueType::kStruct
// or a legacy JSON string object, returning field ordinals per segment (with
// trailing -1 slots once traversal enters an embedded proto TEXT field).
std::optional<std::vector<int>> FindStructPathOrdinals(
    const Value& root, const std::vector<std::string>& segs) {
  std::vector<int> ordinals;
  ordinals.reserve(segs.size());
  Value current = root;
  for (const std::string& seg : segs) {
    if (current.IsNull()) {
      return std::nullopt;
    }
    int index = -1;
    Value decoded;
    if (current.type == ValueType::kStruct) {
      const auto& fields = current.StructFields();
      for (size_t i = 0; i < fields.size(); ++i) {
        if (IdentifierEquals(fields[i].first, seg)) {
          index = static_cast<int>(i);
          decoded = fields[i].second;
          break;
        }
      }
    } else if (current.type == ValueType::kVarChar &&
               current.value.varchar_value.size() >= 2 &&
               current.value.varchar_value.front() == '{' &&
               current.value.varchar_value.back() == '}') {
      const std::string_view json = current.value.varchar_value;
      const auto members =
          SplitJsonObjectMembers(std::string(json.substr(1, json.size() - 2)));
      for (size_t i = 0; i < members.size(); ++i) {
        if (IdentifierEquals(members[i].first, seg)) {
          index = static_cast<int>(i);
          decoded = DecodeStructMember(members[i].second);
          break;
        }
      }
    } else {
      return std::nullopt;
    }
    if (index < 0) {
      return std::nullopt;
    }
    ordinals.push_back(index);
    if (decoded.IsNull()) {
      return std::nullopt;
    }
    if (decoded.type == ValueType::kVarChar &&
        !std::string_view(decoded.value.varchar_value).starts_with("{")) {
      // A STRUCT may contain a protocol message encoded as a TEXT member.
      // The remaining path is resolved by the proto setter rather than by
      // looking for field ordinals.
      ordinals.resize(segs.size(), -1);
      return ordinals;
    }
    current = std::move(decoded);
  }
  return ordinals;
}

// Rewrites one dotted path inside either a native ValueType::kStruct or a
// legacy JSON string object, returning the updated container Value.
StatusOr<std::optional<Value>> SetStructPathByOrdinals(
    const Value& current, const std::vector<std::string>& segs,
    const std::vector<int>& ordinals, size_t depth, const Value& new_value) {
  if (current.IsNull()) {
    return Status(Status::kInvalidArgument, "Cannot set field of NULL STRUCT");
  }
  auto resolve_index = [&](const auto& entries) -> int {
    int idx = ordinals[depth];
    if (idx < 0) {
      for (size_t i = 0; i < entries.size(); ++i) {
        if (IdentifierEquals(entries[i].first, segs[depth])) {
          return static_cast<int>(i);
        }
      }
      return -1;
    }
    return static_cast<size_t>(idx) < entries.size() ? idx : -1;
  };
  auto update_nested_value =
      [&](const Value& nested_value) -> StatusOr<std::optional<Value>> {
    if (nested_value.type == ValueType::kVarChar &&
        !std::string_view(nested_value.value.varchar_value).starts_with("{")) {
      std::vector<std::string> proto_path(
          segs.begin() + static_cast<std::ptrdiff_t>(depth + 1), segs.end());
      const std::string_view proto_text(nested_value.value.varchar_value);
      const std::string proto_type = InferProtoTypeName(proto_text, proto_path);
      ASSIGN_OR_RETURN(
          std::optional<std::string>, proto,
          TryProtoTextSetField(proto_text, proto_path, new_value, proto_type));
      if (!proto.has_value()) {
        return std::nullopt;
      }
      return Value(std::string(*proto));
    }
    return SetStructPathByOrdinals(nested_value, segs, ordinals, depth + 1,
                                   new_value);
  };
  if (current.type == ValueType::kStruct) {
    std::vector<std::pair<std::string, Value>> fields = current.StructFields();
    const int index = resolve_index(fields);
    if (index < 0) {
      return std::nullopt;
    }
    Value& target_field = fields[static_cast<size_t>(index)].second;
    if (depth + 1 == segs.size()) {
      target_field = new_value;
    } else {
      ASSIGN_OR_RETURN(std::optional<Value>, nested,
                       update_nested_value(target_field));
      if (nested.has_value()) {
        target_field = std::move(*nested);
      }
    }
    return Value::Struct(std::move(fields));
  }
  const bool is_json_struct = current.type == ValueType::kVarChar &&
                              current.value.varchar_value.size() >= 2 &&
                              current.value.varchar_value.front() == '{' &&
                              current.value.varchar_value.back() == '}';
  if (!is_json_struct) {
    return Status(Status::kInvalidArgument,
                  depth == 0 ? "Cannot set field of non-STRUCT column"
                             : "Cannot set field of NULL STRUCT");
  }
  const std::string_view json = current.value.varchar_value;
  const auto members =
      SplitJsonObjectMembers(std::string(json.substr(1, json.size() - 2)));
  const int index = resolve_index(members);
  if (index < 0) {
    return std::nullopt;
  }
  std::string rebuilt = "{";
  for (size_t i = 0; i < members.size(); ++i) {
    if (i > 0) {
      rebuilt += ",";
    }
    rebuilt += "\"";
    rebuilt += EscapeStructKey(members[i].first);
    rebuilt += "\":";
    if (std::cmp_equal(i, index)) {
      if (depth + 1 == segs.size()) {
        ASSIGN_OR_RETURN(std::string, encoded_new,
                         TryEncodeStructMemberJson(new_value));
        rebuilt += encoded_new;
      } else {
        ASSIGN_OR_RETURN(
            std::optional<Value>, nested,
            update_nested_value(DecodeStructMember(members[i].second)));
        if (!nested.has_value()) {
          rebuilt += members[i].second;
        } else if (nested->type == ValueType::kVarChar &&
                   nested->value.varchar_value.size() >= 2 &&
                   nested->value.varchar_value.front() == '{' &&
                   nested->value.varchar_value.back() == '}') {
          rebuilt += nested->value.varchar_value;
        } else {
          ASSIGN_OR_RETURN(std::string, encoded_nested,
                           TryEncodeStructMemberJson(*nested));
          rebuilt += encoded_nested;
        }
      }
    } else {
      rebuilt += members[i].second;
    }
  }
  rebuilt += "}";
  return Value(std::move(rebuilt));
}
}  // namespace

// UPDATE with dotted SET targets over STRUCT-typed columns ("SET s.f = ...").
// Struct JSON carries no schema-level field names/positions, so the ordinal
// of each top-level field is resolved against the matched rows themselves;
// rows whose stored keys differ positionally still update correctly.
StatusOr<Executor> ExecuteStructFieldUpdate(TransactionContext& ctx,
                                            const UpdateStatement& update,
                                            Table* table) {
  const Schema& schema = table->GetSchema();
  auto column_index = [&](std::string_view name) -> int {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
        return static_cast<int>(i);
      }
    }
    return -1;
  };
  struct FieldTarget {
    size_t offset;
    std::vector<std::string> segments;
    const Expression* value;
    std::vector<int> ordinals;
  };
  std::vector<FieldTarget> field_targets;
  field_targets.reserve(update.SetClause().size());
  std::vector<std::pair<ColumnName, const Expression*>> plain_targets;
  plain_targets.reserve(update.SetClause().size());
  for (const auto& [target, expression] : update.SetClause()) {
    if (!target.schema.empty() && !target.name.empty()) {
      const int base = column_index(target.schema);
      if (base >= 0) {
        std::vector<std::string> segments;
        segments.reserve(target.name.size() + 1);
        size_t start = 0;
        for (size_t pos = 0; pos <= target.name.size(); ++pos) {
          if (pos == target.name.size() || target.name[pos] == '.') {
            segments.push_back(target.name.substr(start, pos - start));
            start = pos + 1;
          }
        }
        field_targets.push_back(FieldTarget{.offset = static_cast<size_t>(base),
                                            .segments = std::move(segments),
                                            .value = &expression,
                                            .ordinals = {}});
        continue;
      }
    }
    int offset = -1;
    if (!target.name.empty()) {
      offset = column_index(target.name);
    }
    if (offset < 0) {
      return Status(Status::kInvalidArgument,
                    "UPDATE SET target not found: " + target.ToString());
    }
    plain_targets.emplace_back(
        ColumnName(update.TableName(),
                   schema.GetColumn(static_cast<size_t>(offset)).Name().name),
        &expression);
  }
  // A qualifier that names neither the table, the alias, nor a column does
  // not address any target of this table; applying the bare-name match
  // would silently update a different column than the one addressed.
  if (!plain_targets.empty()) {
    return Status(Status::kInvalidArgument,
                  "UPDATE SET target not found: " +
                      plain_targets.front().first.ToString());
  }

  // Dotted references inside WHERE and SET RHS resolve as STRUCT/PROTO field
  // reads against the base column named by the first path component.
  const std::string& update_alias = update.Alias();
  auto map_struct_expr = [&](const Expression& root) -> Expression {
    std::function<Expression(const Expression&)> rewrite =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        ColumnName name = expr->AsColumnValue().GetColumnName();
        if (!update_alias.empty() && !name.schema.empty() &&
            IdentifierEquals(name.schema, update_alias)) {
          const size_t dot = name.name.find('.');
          name = dot == std::string::npos
                     ? ColumnName(std::string(), name.name)
                     : ColumnName(name.name.substr(0, dot),
                                  name.name.substr(dot + 1));
        } else if (!name.schema.empty() &&
                   IdentifierEquals(name.schema, update.TableName()) &&
                   column_index(name.name) < 0) {
          const size_t dot = name.name.find('.');
          if (dot != std::string::npos) {
            name =
                ColumnName(name.name.substr(0, dot), name.name.substr(dot + 1));
          }
        }
        if (!name.schema.empty() &&
            !IdentifierEquals(name.schema, update.TableName()) &&
            !name.name.empty() && name.name != "*") {
          const size_t first_dot = name.schema.find('.');
          const std::string head = first_dot == std::string::npos
                                       ? name.schema
                                       : name.schema.substr(0, first_dot);
          const int base = column_index(head);
          if (base >= 0) {
            Expression current = ColumnValueExp(ColumnName(
                update.TableName(),
                schema.GetColumn(static_cast<size_t>(base)).Name().name));
            auto push_segments = [&](std::string_view path_text) {
              while (!path_text.empty()) {
                const size_t dot = path_text.find('.');
                const std::string_view part = dot == std::string_view::npos
                                                  ? path_text
                                                  : path_text.substr(0, dot);
                if (!part.empty()) {
                  current = FunctionCallExp(
                      "__get_field_safe",
                      {std::move(current),
                       ConstantValueExp(Value(std::string(part)))});
                }
                if (dot == std::string_view::npos) {
                  break;
                }
                path_text.remove_prefix(dot + 1);
              }
            };
            if (first_dot != std::string::npos) {
              push_segments(
                  std::string_view(name.schema).substr(first_dot + 1));
            }
            push_segments(name.name);
            return current;
          }
        }
        if (name.schema != expr->AsColumnValue().GetColumnName().schema ||
            name.name != expr->AsColumnValue().GetColumnName().name) {
          return ColumnValueExp(std::move(name));
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = rewrite(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    return rewrite(root);
  };
  Expression where_clause = update.WhereClause();
  if (where_clause) {
    where_clause = map_struct_expr(where_clause);
  }
  std::vector<Expression> rewritten_target_values;
  rewritten_target_values.reserve(field_targets.size());
  for (auto& target : field_targets) {
    rewritten_target_values.push_back(map_struct_expr(*target.value));
    target.value = &rewritten_target_values.back();
  }
  std::vector<std::pair<Row, RowPosition>> pending;
  auto source = table->BeginFullScan(ctx.txn_);
  while (source.IsValid()) {
    Row row = *source;
    relational_detail::Scope scope{
        .row = &row, .schema = &schema, .outer = nullptr};
    bool matches_where = true;
    if (where_clause) {
      ASSIGN_OR_RETURN(
          Value, where_value,
          (relational_detail::TryEvaluate(where_clause, scope, nullptr, ctx,
                                          relational_detail::CteMap{})));
      matches_where = relational_detail::Truthy(where_value);
    }
    if (matches_where) {
      pending.emplace_back(std::move(row), source.Position());
    }
    ++source;
  }

  RETURN_IF_FAIL(source.GetStatus());

  // Resolve each path segment's positional index from any matched row that
  // carries the segment names explicitly (anonymous tuples store fN keys).
  for (auto& target : field_targets) {
    target.ordinals.assign(target.segments.size(), -1);
    for (const auto& [candidate, candidate_position] : pending) {
      const Value& cell = candidate.values_[target.offset];
      if (cell.IsNull()) {
        continue;
      }
      auto found = FindStructPathOrdinals(cell, target.segments);
      if (found.has_value()) {
        target.ordinals = *found;
        break;
      }
    }
  }

  int64_t modified_rows = 0;
  for (auto& [new_row, row_position] : pending) {
    // Re-read the physical row before editing it.  The generic executor may
    // reuse its batch-backed VARCHAR storage between calls to Next(); a
    // direct table read gives dotted STRUCT/PROTO updates an owning payload.
    ASSIGN_OR_RETURN(Row, fresh_row, table->Read(ctx.txn_, row_position));
    new_row = std::move(fresh_row);
    for (const auto& target : field_targets) {
      Value& cell = new_row.values_[target.offset];
      // Native kStruct values and legacy struct JSON objects ('{...') handle
      // struct paths directly; proto TEXT payloads never start with '{'.
      // Proto cells (and NULLs whose target addresses a modeled proto
      // field) rewrite through the shared dotted-field setter; required-
      // field and enum-member violations surface as errors.
      const bool json_cell = !cell.IsNull() &&
                             cell.type == ValueType::kVarChar &&
                             !cell.value.varchar_value.empty() &&
                             cell.value.varchar_value.front() == '{';
      const bool struct_cell =
          !cell.IsNull() && (cell.type == ValueType::kStruct || json_cell);
      std::string_view payload =
          !json_cell && !cell.IsNull() && cell.type == ValueType::kVarChar
              ? std::string_view(cell.value.varchar_value)
              : std::string_view();
      const std::string proto_type =
          (struct_cell || (!cell.IsNull() && cell.type != ValueType::kVarChar))
              ? std::string()
              : InferProtoTypeName(payload, target.segments);
      const bool proto_cell = !struct_cell && !proto_type.empty();
      if (proto_cell) {
        if (cell.IsNull()) {
          return Status(Status::kInvalidArgument,
                        "Cannot set field of NULL `" + proto_type + "`");
        }
        relational_detail::Scope row_scope{
            .row = &new_row, .schema = &schema, .outer = nullptr};
        ASSIGN_OR_RETURN(
            Value, assigned,
            (relational_detail::TryEvaluate(*target.value, row_scope, nullptr,
                                            ctx, relational_detail::CteMap{})));
        RETURN_IF_FAIL(TryValidateEnumFieldValue(
            proto_type,
            target.segments.empty() ? std::string() : target.segments.back(),
            assigned));
        ASSIGN_OR_RETURN(std::optional<std::string>, rewritten,
                         TryProtoTextSetField(payload, target.segments,
                                              assigned, proto_type));
        if (rewritten.has_value()) {
          // Mirror CAST(... AS PROTO): normalize the rewritten TEXT before it
          // is stored, so a wire-decoded payload keeps one canonical spelling
          // instead of being persisted as raw binary in a VARCHAR cell.
          std::string stored = std::move(*rewritten);
          if (auto normalized = NormalizeProtoText(stored);
              normalized.has_value()) {
            stored = std::move(*normalized);
          }
          cell = Value(std::move(stored));
        }
        continue;
      }
      if (cell.IsNull()) {
        return Status(Status::kInvalidArgument,
                      "Cannot set field of NULL STRUCT");
      }
      relational_detail::Scope row_scope{
          .row = &new_row, .schema = &schema, .outer = nullptr};
      ASSIGN_OR_RETURN(
          Value, assigned,
          (relational_detail::TryEvaluate(*target.value, row_scope, nullptr,
                                          ctx, relational_detail::CteMap{})));
      // Rows may store the same STRUCT members in different orders; resolve
      // the path against this row's own member names first and only fall
      // back to the shared ordinals for rows whose keys are anonymous (fN).
      const std::optional<std::vector<int>> own_ordinals =
          FindStructPathOrdinals(cell, target.segments);
      ASSIGN_OR_RETURN(
          std::optional<Value>, rewritten,
          (SetStructPathByOrdinals(
              cell, target.segments,
              own_ordinals.has_value() ? *own_ordinals : target.ordinals, 0,
              assigned)));
      if (rewritten.has_value()) {
        cell = std::move(*rewritten);
      }
    }
    StatusOr<RowPosition> updated =
        table->Update(ctx.txn_, row_position, new_row);
    if (updated.GetStatus() != Status::kSuccess) {
      // Preserve the storage/MVCC status code so retryable conflicts and
      // no-space errors are distinguishable from schema errors.
      return StatusError(updated.GetStatus().GetCode(),
                         "update failed on table " +
                             std::string(schema.Name()) + ": " +
                             ToString(updated.GetStatus()));
    }
    ++modified_rows;
  }
  if (update.HasAssert() && modified_rows != update.AssertRowsModified()) {
    return Status(Status::kInvalidArgument,
                  "ASSERT_ROWS_MODIFIED was specified with " +
                      std::to_string(update.AssertRowsModified()) +
                      " rows, but " + std::to_string(modified_rows) +
                      " rows were modified");
  }
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("Update Rows"), Value(modified_rows)})));
}

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteMerge(TransactionContext& ctx,
                                           const MergeStatement& merge) {
  const auto& clauses = merge.Clauses();
  const MergeWhenClause* insert_clause = nullptr;
  const MergeWhenClause* by_source_clause = nullptr;
  for (const MergeWhenClause& clause : clauses) {
    if (clause.match_type == MergeWhenClause::MatchType::kNotMatchedByTarget) {
      if (insert_clause != nullptr) {
        return Status(Status::kInvalidArgument,
                      "MERGE allows at most one WHEN NOT MATCHED [BY TARGET] "
                      "clause");
      }
      insert_clause = &clause;
    } else if (clause.match_type ==
               MergeWhenClause::MatchType::kNotMatchedBySource) {
      if (by_source_clause != nullptr) {
        return Status(Status::kInvalidArgument,
                      "MERGE allows at most one WHEN NOT MATCHED BY SOURCE "
                      "clause");
      }
      by_source_clause = &clause;
    }
  }

  ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                   ctx.GetTable(merge.TargetTable()));
  const Schema& schema = table->GetSchema();
  last_dml_table_ = merge.TargetTable();
  ScopedEagerExecutionTimer eager_timer(*this);
  const std::string& target_qualifier =
      merge.TargetAlias().empty() ? merge.TargetTable() : merge.TargetAlias();

  // ---- source materialization ------------------------------------------
  ASSIGN_OR_RETURN(
      relational_detail::Relation, source_rel,
      (relational_detail::ExecuteQuery(ctx, *merge.Source(), nullptr, {})));
  RETURN_IF_FAIL(source_rel.GetStatus());
  const std::string source_alias =
      merge.SourceAlias().empty()
          ? (IdentifierEquals(target_qualifier, "__merge_source")
                 ? "__merge_source_src"
                 : "__merge_source")
          : merge.SourceAlias();
  const Schema source_schema =
      relational_detail::QualifySchema(source_rel.schema, source_alias);
  std::vector<Row> source_rows;
  QueryMemoryCharge source_charge;
  if (!source_rel.HasSpill() && source_rel.columnar == nullptr &&
      source_rel.shared_rows == nullptr) {
    source_rows = std::move(source_rel.rows);
    source_rel.ResetContents();
    for (const Row& row : source_rows) {
      if (!source_charge.TryAdd(EstimateRowBytes(row))) {
        return MaterializeFailure(
            StatusError(StatusCode::kMemoryLimitExceeded,
                        "MERGE source exceeds query memory budget"),
            &last_error_);
      }
    }
  } else {
    Status source_mem_status = Status::kSuccess;
    RETURN_IF_FAIL(source_rel.ForEachRowBounded(
        std::numeric_limits<size_t>::max(), [&](const Row& row) -> bool {
          if (!source_charge.TryAdd(EstimateRowBytes(row))) {
            source_mem_status = MaterializeFailure(
                StatusError(StatusCode::kMemoryLimitExceeded,
                            "MERGE source exceeds query memory budget"),
                &last_error_);
            return false;
          }
          source_rows.push_back(row);
          return true;
        }));
    RETURN_IF_FAIL(source_mem_status);
    source_rel.ResetContents();
  }

  auto target_column_index = [&](std::string_view name) -> int {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
        return static_cast<int>(i);
      }
    }
    return -1;
  };
  auto source_column_index = [&](std::string_view name) -> int {
    for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
      if (IdentifierEquals(source_schema.GetColumn(i).Name().name, name)) {
        return static_cast<int>(i);
      }
    }
    return -1;
  };

  // ---- reference re-binding --------------------------------------------
  // Qualified source references keep their alias (they resolve through the
  // outer Scope during evaluation); target-qualified and bare names bind to
  // the plain target column.  A bare name present in both relations is
  // ambiguous and rejected.
  std::function<StatusOr<Expression>(const Expression&)> rebind =
      [&](const Expression& expr) -> StatusOr<Expression> {
    if (!expr) {
      return expr;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = expr->AsColumnValue().GetColumnName();
      if (!name.schema.empty()) {
        if (IdentifierEquals(name.schema, source_alias) &&
            IdentifierEquals(name.schema, target_qualifier)) {
          return Status(Status::kInvalidArgument,
                        "MERGE column qualifier " + name.schema +
                            " is ambiguous (matches both the target and the "
                            "source)");
        }
        if (IdentifierEquals(name.schema, source_alias)) {
          return expr;
        }
        if (IdentifierEquals(name.schema, target_qualifier)) {
          return ColumnValueExp(ColumnName("", name.name));
        }
        return expr;  // inner subquery scope; leave untouched
      }
      const int source_index =
          name.name.empty() ? -1 : source_column_index(name.name);
      const int target_index =
          name.name.empty() ? -1 : target_column_index(name.name);
      if (source_index >= 0 && target_index >= 0) {
        return Status(Status::kInvalidArgument,
                      "MERGE condition column " + name.name +
                          " is ambiguous (present in both the target and the "
                          "source)");
      }
      if (source_index >= 0) {
        return ColumnValueExp(ColumnName(source_alias, name.name));
      }
      return expr;
    }
    std::vector<Expression> children = ExpressionChildren(expr);
    bool changed = false;
    for (Expression& child : children) {
      ASSIGN_OR_RETURN(Expression, mapped, rebind(child));
      changed |= child->ToString() != mapped->ToString();
      child = std::move(mapped);
    }
    return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
  };

  Expression on_condition;
  ASSIGN_OR_RETURN(Expression, hv_on_condition, rebind(merge.OnCondition()));
  on_condition = std::move(hv_on_condition);
  std::vector<MergeWhenClause> bound_clauses;
  bound_clauses.reserve(clauses.size());
  for (const MergeWhenClause& clause : clauses) {
    MergeWhenClause bound;
    bound.match_type = clause.match_type;
    if (clause.condition) {
      ASSIGN_OR_RETURN(Expression, bound_condition, rebind(clause.condition));
      bound.condition = std::move(bound_condition);
    }
    bound.action.kind = clause.action.kind;
    bound.action.insert_columns = clause.action.insert_columns;
    std::vector<bool> seen_set_targets(schema.ColumnCount(), false);
    for (const auto& [target, value] : clause.action.set_clause) {
      const int target_index = target_column_index(target.name);
      if (target_index < 0) {
        return Status(Status::kNotExists,
                      "MERGE UPDATE SET target not found: " + target.name);
      }
      if (seen_set_targets[static_cast<size_t>(target_index)]) {
        return Status(
            Status::kInvalidArgument,
            "UPDATE SET target appears more than once: " + target.name);
      }
      seen_set_targets[static_cast<size_t>(target_index)] = true;
      Expression bound_value;
      ASSIGN_OR_RETURN(Expression, hv_bound_value, rebind(value));
      bound_value = std::move(hv_bound_value);
      bound.action.set_clause.emplace_back(
          ColumnName(
              "",
              schema.GetColumn(static_cast<size_t>(target_index)).Name().name),
          std::move(bound_value));
    }
    for (const Expression& value : clause.action.insert_values) {
      Expression bound_value;
      ASSIGN_OR_RETURN(Expression, hv_insert_value, rebind(value));
      bound_value = std::move(hv_insert_value);
      bound.action.insert_values.push_back(std::move(bound_value));
    }
    bound_clauses.push_back(std::move(bound));
  }

  // ---- equality keys from the ON conjuncts -----------------------------
  std::vector<std::pair<size_t, size_t>> join_keys;  // (target, source)
  {
    std::vector<Expression> conjuncts;
    std::function<void(const Expression&)> collect =
        [&](const Expression& expr) {
          if (expr && expr->Type() == TypeTag::kBinaryExp &&
              expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
            collect(expr->AsBinaryExpression().Left());
            collect(expr->AsBinaryExpression().Right());
            return;
          }
          conjuncts.push_back(expr);
        };
    collect(on_condition);
    for (const Expression& conjunct : conjuncts) {
      if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp ||
          conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
        continue;
      }
      const Expression& left = conjunct->AsBinaryExpression().Left();
      const Expression& right = conjunct->AsBinaryExpression().Right();
      if (left->Type() != TypeTag::kColumnValue ||
          right->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName left_name = left->AsColumnValue().GetColumnName();
      const ColumnName right_name = right->AsColumnValue().GetColumnName();
      const int left_target =
          left_name.schema.empty() ? target_column_index(left_name.name) : -1;
      const int left_source =
          !left_name.schema.empty() &&
                  IdentifierEquals(left_name.schema, source_alias)
              ? source_column_index(left_name.name)
              : -1;
      const int right_target =
          right_name.schema.empty() ? target_column_index(right_name.name) : -1;
      const int right_source =
          !right_name.schema.empty() &&
                  IdentifierEquals(right_name.schema, source_alias)
              ? source_column_index(right_name.name)
              : -1;
      if (left_target >= 0 && right_source >= 0) {
        join_keys.emplace_back(static_cast<size_t>(left_target),
                               static_cast<size_t>(right_source));
      } else if (left_source >= 0 && right_target >= 0) {
        join_keys.emplace_back(static_cast<size_t>(right_target),
                               static_cast<size_t>(left_source));
      }
    }
    // A type-, collation-, or signedness-mismatched key makes the raw
    // memcomparable hash encoding unequal for values the `=` comparison would
    // consider equal; fall back to the linear matcher rather than silently
    // missing matches.
    for (const auto& [target_index, source_index] : join_keys) {
      const Column& target_col = schema.GetColumn(target_index);
      const Column& source_col = source_schema.GetColumn(source_index);
      if (target_col.Type() != source_col.Type() ||
          target_col.IsUnsigned() != source_col.IsUnsigned() ||
          target_col.GetCollation() != 0 || source_col.GetCollation() != 0) {
        join_keys.clear();
        break;
      }
    }
  }

  std::unordered_map<std::string, std::vector<size_t>> source_index;
  auto composite_key = [](const std::vector<Value>& values) {
    std::string key;
    key.reserve(values.size() * 16);
    for (const Value& value : values) {
      // Use the memcomparable encoding, not AsString(): the latter renders
      // +0.0 and -0.0 differently (MERGE ON d = 0.0 must match -0.0), and
      // text encoding can collide across types. The canonical encoding folds
      // -0/+0, canonicalizes NaN and includes a type tag.
      key += value.EncodeMemcomparableFormat();
    }
    return key;
  };
  bool use_hash = !join_keys.empty();
  if (use_hash) {
    std::vector<Value> key_values(join_keys.size());
    for (size_t row_index = 0; row_index < source_rows.size(); ++row_index) {
      bool null_key = false;
      bool incompatible_key = false;
      for (size_t k = 0; k < join_keys.size(); ++k) {
        const Value& value =
            source_rows[row_index].values_[join_keys[k].second];
        if (value.IsNull()) {
          null_key = true;
          continue;
        }
        const Column& target_col = schema.GetColumn(join_keys[k].first);
        if (value.type != target_col.Type() ||
            value.IsUnsigned() != target_col.IsUnsigned() ||
            (value.type == ValueType::kVarChar && value.Collation() != 0)) {
          incompatible_key = true;
          break;
        }
        key_values[k] = value;
      }
      if (incompatible_key) {
        source_index.clear();
        use_hash = false;
        break;
      }
      if (null_key) {
        continue;  // NULL = NULL is UNKNOWN: never matches
      }
      source_index[composite_key(key_values)].push_back(row_index);
    }
  }

  // ---- classification ---------------------------------------------------
  std::vector<std::pair<RowPosition, Row>> pending_updates;
  std::vector<RowPosition> pending_deletes;
  std::vector<Row> pending_inserts;
  pending_inserts.reserve(source_rows.size());
  std::vector<bool> source_matched(source_rows.size(), false);

  auto eval_truth =
      [&](const Expression& expr,
          const relational_detail::Scope& scope) -> StatusOr<bool> {
    ASSIGN_OR_RETURN(
        Value, value,
        (relational_detail::TryEvaluate(expr, scope, nullptr, ctx,
                                        relational_detail::CteMap{})));
    return relational_detail::Truthy(value);
  };

  auto build_update_row =
      [&](const Row& current, const MergeAction& action,
          const relational_detail::Scope& scope) -> StatusOr<Row> {
    Row updated = current;
    std::vector<bool> seen_targets(schema.ColumnCount(), false);
    for (const auto& [column, expression] : action.set_clause) {
      const int target_index = target_column_index(column.name);
      if (target_index < 0) {
        return Status(Status::kNotExists,
                      "MERGE UPDATE SET target not found: " + column.name);
      }
      if (seen_targets[static_cast<size_t>(target_index)]) {
        return Status(
            Status::kInvalidArgument,
            "UPDATE SET target appears more than once: " + column.name);
      }
      seen_targets[static_cast<size_t>(target_index)] = true;
      if (expression && expression->Type() == TypeTag::kFunctionCallExp &&
          expression->AsFunctionCallExpression().FuncName() ==
              "__column_default") {
        const Column& col = schema.GetColumn(static_cast<slot_t>(target_index));
        updated.values_[static_cast<size_t>(target_index)] =
            col.DefaultValue().value_or(Value());
        continue;
      }
      ASSIGN_OR_RETURN(
          Value, value,
          (relational_detail::TryEvaluate(expression, scope, nullptr, ctx,
                                          relational_detail::CteMap{})));
      const Column& col = schema.GetColumn(static_cast<slot_t>(target_index));
      if (!value.IsNull() && col.Type() == ValueType::kDate &&
          value.type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(Value, parsed,
                         Value::TryDate(value.value.varchar_value));
        value = std::move(parsed);
      }
      RETURN_IF_FAIL(col.ValidateAndCoerceValue(&value));
      updated.values_[static_cast<size_t>(target_index)] = std::move(value);
    }
    return updated;
  };

  auto build_insert_row =
      [&](const MergeAction& action,
          const relational_detail::Scope& scope) -> StatusOr<Row> {
    std::vector<Value> values(schema.ColumnCount(), Value());
    std::vector<bool> specified(schema.ColumnCount(), false);
    const auto& columns = action.insert_columns;
    if (!columns.empty() && columns.size() != action.insert_values.size()) {
      return Status(Status::kInvalidArgument,
                    "MERGE INSERT column list and VALUES count differ");
    }
    if (columns.size() > schema.ColumnCount()) {
      return Status(Status::kInvalidArgument,
                    "MERGE INSERT column list exceeds the target schema");
    }
    if (columns.empty() && action.insert_values.size() > schema.ColumnCount()) {
      return Status(Status::kInvalidArgument,
                    "MERGE INSERT value count exceeds the target schema");
    }
    for (size_t i = 0; i < action.insert_values.size(); ++i) {
      size_t offset = i;
      if (!columns.empty()) {
        const int target_index = target_column_index(columns[i]);
        if (target_index < 0) {
          return Status(Status::kNotExists,
                        "MERGE INSERT target column not found: " + columns[i]);
        }
        offset = static_cast<size_t>(target_index);
        if (specified[offset]) {
          return Status(Status::kInvalidArgument,
                        "duplicate MERGE INSERT column: " + columns[i]);
        }
      }
      ASSIGN_OR_RETURN(Value, value,
                       (relational_detail::TryEvaluate(
                           action.insert_values[i], scope, nullptr, ctx,
                           relational_detail::CteMap{})));
      const Column& col = schema.GetColumn(static_cast<slot_t>(offset));
      if (!value.IsNull() && col.Type() == ValueType::kDate &&
          value.type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(Value, parsed,
                         Value::TryDate(value.value.varchar_value));
        value = std::move(parsed);
      }
      RETURN_IF_FAIL(col.ValidateAndCoerceValue(&value));
      values[offset] = std::move(value);
      specified[offset] = true;
    }
    // Columns the INSERT clause does not assign take their declared DEFAULT,
    // exactly like the INSERT statement path; columns without one stay NULL.
    for (size_t i = 0; i < values.size(); ++i) {
      if (specified[i]) {
        continue;
      }
      const Column& column = schema.GetColumn(static_cast<slot_t>(i));
      if (auto def = column.DefaultValue(); def.has_value()) {
        values[i] = std::move(*def);
      }
    }
    return Row(std::move(values));
  };

  std::vector<size_t> all_candidates;
  if (!use_hash) {
    all_candidates.reserve(source_rows.size());
    for (size_t i = 0; i < source_rows.size(); ++i) {
      all_candidates.push_back(i);
    }
  }
  auto source = table->BeginFullScan(ctx.txn_);
  while (source.IsValid()) {
    const Row row = *source;
    const RowPosition position = source.Position();
    ++source;
    relational_detail::Scope target_scope{
        .row = &row, .schema = &schema, .outer = nullptr};

    // Candidate source rows for this target row.
    std::span<const size_t> candidates = all_candidates;
    if (use_hash) {
      std::vector<Value> key_values(join_keys.size());
      bool null_key = false;
      for (size_t k = 0; k < join_keys.size(); ++k) {
        const Value& value = row.values_[join_keys[k].first];
        if (value.IsNull()) {
          null_key = true;
        }
        key_values[k] = value;
      }
      if (!null_key) {
        auto found = source_index.find(composite_key(key_values));
        if (found != source_index.end()) {
          candidates = found->second;
        }
      }
    }

    // Matching source rows: ON condition TRUE (source scope chained as the
    // outer of the target scope).
    std::vector<size_t> matches;
    matches.reserve(candidates.size());
    for (size_t row_index : candidates) {
      relational_detail::Scope source_scope{.row = &source_rows[row_index],
                                            .schema = &source_schema,
                                            .outer = nullptr};
      target_scope.outer = &source_scope;
      ASSIGN_OR_RETURN(bool, matched, (eval_truth(on_condition, target_scope)));
      if (matched) {
        matches.push_back(row_index);
      }
    }
    target_scope.outer = nullptr;

    if (matches.empty()) {
      // Candidate for WHEN NOT MATCHED BY SOURCE (target-only scope: source
      // references in its condition surface as evaluation errors).
      if (by_source_clause != nullptr) {
        bool apply = true;
        if (by_source_clause->condition) {
          ASSIGN_OR_RETURN(
              bool, hv_apply,
              (eval_truth(by_source_clause->condition, target_scope)));
          apply = hv_apply;
        }
        if (apply) {
          if (by_source_clause->action.kind == MergeActionKind::kUpdate) {
            ASSIGN_OR_RETURN(Row, updated,
                             (build_update_row(row, by_source_clause->action,
                                               target_scope)));
            pending_updates.emplace_back(position, std::move(updated));
          } else if (by_source_clause->action.kind ==
                     MergeActionKind::kDelete) {
            pending_deletes.push_back(position);
          }
        }
      }
      continue;
    }

    for (size_t row_index : matches) {
      source_matched[row_index] = true;
    }
    // Evaluate WHEN MATCHED clauses in declaration order for every matching
    // source row. Each (target, source) pair selects its first satisfied
    // MATCHED clause; if more than one matching source row triggers an
    // UPDATE or DELETE on the same target row, reject the statement.
    const MergeWhenClause* chosen_clause = nullptr;
    size_t chosen_source_index = 0;
    for (size_t row_index : matches) {
      relational_detail::Scope source_scope{.row = &source_rows[row_index],
                                            .schema = &source_schema,
                                            .outer = nullptr};
      target_scope.outer = &source_scope;
      for (const MergeWhenClause& clause : bound_clauses) {
        if (clause.match_type != MergeWhenClause::MatchType::kMatched) {
          continue;
        }
        if (clause.condition) {
          ASSIGN_OR_RETURN(bool, condition,
                           (eval_truth(clause.condition, target_scope)));
          if (!condition) {
            continue;
          }
        }
        if (clause.action.kind == MergeActionKind::kUpdate ||
            clause.action.kind == MergeActionKind::kDelete) {
          if (chosen_clause != nullptr) {
            target_scope.outer = nullptr;
            return Status(
                Status::kInvalidArgument,
                merge.DesugaredFromUpdate()
                    ? "UPDATE ... FROM attempted to update the same target row "
                      "more than once (matched multiple source rows)"
                    : "MERGE attempted to UPDATE or DELETE the same target row "
                      "more than once (matched multiple source rows)");
          }
          chosen_clause = &clause;
          chosen_source_index = row_index;
        }
        break;
      }
      target_scope.outer = nullptr;
    }
    if (chosen_clause != nullptr) {
      relational_detail::Scope source_scope{
          .row = &source_rows[chosen_source_index],
          .schema = &source_schema,
          .outer = nullptr};
      target_scope.outer = &source_scope;
      if (chosen_clause->action.kind == MergeActionKind::kUpdate) {
        ASSIGN_OR_RETURN(
            Row, updated,
            (build_update_row(row, chosen_clause->action, target_scope)));
        pending_updates.emplace_back(position, std::move(updated));
      } else if (chosen_clause->action.kind == MergeActionKind::kDelete) {
        pending_deletes.push_back(position);
      }
      target_scope.outer = nullptr;
    }
  }
  // A failed page read ends the scan like EOF; MERGE must not act on a
  // truncated target (unmatched rows would be inserted as duplicates).
  RETURN_IF_FAIL(source.GetStatus());

  // WHEN NOT MATCHED [BY TARGET]: one source-driven INSERT clause.
  if (insert_clause != nullptr) {
    for (size_t row_index = 0; row_index < source_rows.size(); ++row_index) {
      if (source_matched[row_index]) {
        continue;
      }
      relational_detail::Scope source_scope{.row = &source_rows[row_index],
                                            .schema = &source_schema,
                                            .outer = nullptr};
      if (insert_clause->condition) {
        ASSIGN_OR_RETURN(bool, condition,
                         (eval_truth(insert_clause->condition, source_scope)));
        if (!condition) {
          continue;
        }
      }
      ASSIGN_OR_RETURN(Row, insert_row,
                       (build_insert_row(insert_clause->action, source_scope)));
      pending_inserts.push_back(std::move(insert_row));
    }
  }
  // IsValid()==false can mean EOF or a scan failure; distinguish them before
  // applying anything collected so far, exactly like the UPDATE/DELETE paths.
  RETURN_IF_FAIL(source.GetStatus());

  // ---- application (deletes, then updates, then inserts) ----------------
  ASSIGN_OR_RETURN(std::vector<ReferencedByCheck>, ref_checks,
                   (ResolveReferencedByChecks(database_, ctx, *table)));
  const std::string target_lower = AsciiToLower(schema.Name());
  const auto is_same_table = [&target_lower, &table](const Table* other) {
    return other != nullptr &&
           (other == table.get() ||
            AsciiToLower(other->GetSchema().Name()) == target_lower);
  };
  // Pre-images of pending_updates are shared by the DELETE reverse-FK
  // survivor/cross-phase check, the UPDATE reverse-FK check, and the
  // self-referencing child-FK adjustment.
  std::vector<Row> update_preimages;
  if (!pending_updates.empty()) {
    update_preimages.reserve(pending_updates.size());
    for (const auto& [position, updated] : pending_updates) {
      ASSIGN_OR_RETURN(Row, current, (table->Read(ctx.txn_, position)));
      update_preimages.push_back(std::move(current));
    }
  }
  int64_t modified = 0;
  if (!pending_deletes.empty()) {
    if (!ref_checks.empty()) {
      std::vector<Row> delete_preimages;
      delete_preimages.reserve(pending_deletes.size());
      for (const RowPosition& position : pending_deletes) {
        ASSIGN_OR_RETURN(Row, current, (table->Read(ctx.txn_, position)));
        delete_preimages.push_back(std::move(current));
      }
      for (const ReferencedByCheck& check : ref_checks) {
        std::unordered_set<std::string> supplied_keys;
        std::unordered_map<std::string, size_t> vacated_keys;
        for (const Row& current : delete_preimages) {
          if (check.parent_offset < current.values_.size() &&
              !current.values_[check.parent_offset].IsNull()) {
            ++vacated_keys[ForeignKeyString(
                current.values_[check.parent_offset])];
          }
        }
        for (const auto& [position, updated] : pending_updates) {
          if (check.parent_offset < updated.values_.size() &&
              !updated.values_[check.parent_offset].IsNull()) {
            supplied_keys.insert(
                ForeignKeyString(updated.values_[check.parent_offset]));
          }
        }
        for (const Row& inserted : pending_inserts) {
          if (check.parent_offset < inserted.values_.size() &&
              !inserted.values_[check.parent_offset].IsNull()) {
            supplied_keys.insert(
                ForeignKeyString(inserted.values_[check.parent_offset]));
          }
        }
        for (auto it = vacated_keys.begin(); it != vacated_keys.end();) {
          if (supplied_keys.contains(it->first)) {
            it = vacated_keys.erase(it);
          } else {
            ++it;
          }
        }
        if (!vacated_keys.empty() &&
            check.parent_offset >= schema.ColumnCount()) {
          return StatusError(
              StatusCode::kCorrupt,
              "referenced key offset exceeds target schema width");
        }
        if (!vacated_keys.empty() &&
            !schema.GetColumn(check.parent_offset).GetConstraint().IsUnique()) {
          // Account for pending_updates whose pre-image also holds a key still
          // in vacated_keys (their post-images are not in supplied_keys, so
          // they do not survive with that key either).
          for (const Row& pre : update_preimages) {
            if (check.parent_offset < pre.values_.size() &&
                !pre.values_[check.parent_offset].IsNull()) {
              if (auto found = vacated_keys.find(
                      ForeignKeyString(pre.values_[check.parent_offset]));
                  found != vacated_keys.end()) {
                ++found->second;
              }
            }
          }
          const std::vector<slot_t> projection{
              static_cast<slot_t>(check.parent_offset)};
          auto current = table->BeginFullScan(ctx.txn_, projection);
          size_t steps = 0;
          for (; current.IsValid(); ++current) {
            if ((++steps & 255U) == 0 && ctx.txn_.HasStatementTimeout()) {
              RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
            }
            const Row& parent = *current;
            if (parent.values_.empty() || parent[0].IsNull()) {
              continue;
            }
            auto found = vacated_keys.find(ForeignKeyString(parent[0]));
            if (found == vacated_keys.end()) {
              continue;
            }
            if (found->second > 0) {
              --found->second;
              continue;
            }
            vacated_keys.erase(found);
            if (vacated_keys.empty()) {
              break;
            }
          }
          RETURN_IF_FAIL(current.GetStatus());
        }
        if (vacated_keys.empty()) {
          continue;
        }
        const bool self_ref = is_same_table(check.child);
        ASSIGN_OR_RETURN(
            std::optional<std::string>, referenced,
            FindReferencedParentKey(
                *check.child, ctx.txn_, check.child_offset,
                [&](const std::function<Status(const Value&)>& emit) -> Status {
                  for (const Row& current : delete_preimages) {
                    if (check.parent_offset < current.values_.size()) {
                      const Value& key = current.values_[check.parent_offset];
                      if (!key.IsNull() &&
                          vacated_keys.contains(ForeignKeyString(key))) {
                        RETURN_IF_FAIL(emit(key));
                      }
                    }
                  }
                  return Status::kSuccess;
                },
                [&](const std::function<Status(const RowPosition&)>& emit)
                    -> Status {
                  for (const RowPosition& position : pending_deletes) {
                    RETURN_IF_FAIL(emit(position));
                  }
                  if (self_ref) {
                    for (const auto& [position, updated] : pending_updates) {
                      RETURN_IF_FAIL(emit(position));
                    }
                  }
                  return Status::kSuccess;
                }));
        if (referenced.has_value()) {
          return Status(Status::kConflicts,
                        "MERGE DELETE on table " + std::string(schema.Name()) +
                            " violates foreign key constraint (referenced by " +
                            std::string(check.child->GetSchema().Name()) + ")");
        }
        if (self_ref) {
          for (const auto& [position, updated] : pending_updates) {
            if (check.child_offset >= updated.values_.size()) {
              continue;
            }
            const Value& child_key = updated.values_[check.child_offset];
            if (!child_key.IsNull() &&
                vacated_keys.contains(ForeignKeyString(child_key))) {
              return Status(
                  Status::kConflicts,
                  "MERGE DELETE on table " + std::string(schema.Name()) +
                      " violates foreign key constraint (referenced by " +
                      std::string(check.child->GetSchema().Name()) + ")");
            }
          }
          for (const Row& inserted : pending_inserts) {
            if (check.child_offset >= inserted.values_.size()) {
              continue;
            }
            const Value& child_key = inserted.values_[check.child_offset];
            if (!child_key.IsNull() &&
                vacated_keys.contains(ForeignKeyString(child_key))) {
              return Status(
                  Status::kConflicts,
                  "MERGE DELETE on table " + std::string(schema.Name()) +
                      " violates foreign key constraint (referenced by " +
                      std::string(check.child->GetSchema().Name()) + ")");
            }
          }
        }
      }
    }
    for (const RowPosition& position : pending_deletes) {
      if (const Status status = table->Delete(ctx.txn_, position);
          status != Status::kSuccess) {
        std::string message =
            "MERGE DELETE failed on table " + std::string(schema.Name());
        if (!status.GetMessage().empty()) {
          message += ": " + status.GetMessage();
        }
        return Status(status.GetCode(), std::move(message));
      }
      ++modified;
    }
  }
  ASSIGN_OR_RETURN(std::vector<ForeignKeyCheck>, fk_checks,
                   (ResolveForeignKeyChecks(ctx, *table)));
  std::vector<ForeignKeyCounts> fk_counts;
  fk_counts.reserve(fk_checks.size());
  for (const ForeignKeyCheck& check : fk_checks) {
    ASSIGN_OR_RETURN(
        ForeignKeyCounts, counts,
        (BuildForeignKeyCounts(*check.parent, ctx.txn_, check.parent_offset)));
    fk_counts.push_back(std::move(counts));
  }
  // A self-referencing edge (mgr REFERENCES t(k) on t itself) reads the
  // multiset this statement is changing, so the parent counts pinned at
  // statement start drift out of date the moment the first row lands.
  // Executor::Insert extends the same multiset (executor/insert.cpp
  // note_inserted_row) -- without it a statement inserting (2,1) then
  // (3,2) rejects the forward reference that INSERT INTO t VALUES (2,1),
  // (3,2) accepts -- and an UPDATE that rekeys a parent row drops the old
  // key from the table while the snapshot still counts it. Re-seed the
  // self-referencing multisets between the application phases (deletes →
  // updates → inserts) so every phase reads the table it actually sees.
  // Table handles resolved through the txn cache may be distinct objects
  // for the same table (case-variant lookups), so self-references compare
  // by canonical schema name, not pointer.
  const std::string target_name = std::string(schema.Name());
  const auto is_self_reference = [&target_name](const Table* other) {
    return other != nullptr &&
           std::string(other->GetSchema().Name()) == target_name;
  };
  const auto reseed_self_counts = [&]() -> Status {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks[c];
      if (!is_self_reference(check.parent)) {
        continue;
      }
      ASSIGN_OR_RETURN(ForeignKeyCounts, counts,
                       (BuildForeignKeyCounts(*check.parent, ctx.txn_,
                                              check.parent_offset)));
      fk_counts[c] = std::move(counts);
    }
    return Status::kSuccess;
  };
  // Reverse edge, same as Update::Execute (executor/update.cpp): an UPDATE
  // that rekeys a referenced parent row must be rejected while a child row
  // still references its old key. Apply the same supplied/vacated,
  // non-unique-survivor, and self-reference pre/post-image corrections as
  // Update::Execute so valid rekeys (duplicate survivors, key swaps, or
  // self-references updated in the same statement) succeed.
  if (!ref_checks.empty() && !pending_updates.empty()) {
    const std::vector<Row>& preimages = update_preimages;
    for (const ReferencedByCheck& check : ref_checks) {
      std::unordered_set<std::string> supplied_keys;
      std::unordered_map<std::string, size_t> vacated_keys;
      for (size_t i = 0; i < pending_updates.size(); ++i) {
        const Row& updated = pending_updates[i].second;
        const Row& current = preimages[i];
        if (check.parent_offset < updated.values_.size() &&
            !updated.values_[check.parent_offset].IsNull()) {
          supplied_keys.insert(
              ForeignKeyString(updated.values_[check.parent_offset]));
        }
        if (check.parent_offset >= updated.values_.size() ||
            check.parent_offset >= current.values_.size()) {
          continue;
        }
        const Value& new_key = updated.values_[check.parent_offset];
        const Value& old_key = current.values_[check.parent_offset];
        if (new_key == old_key || old_key.IsNull()) {
          continue;
        }
        ++vacated_keys[ForeignKeyString(old_key)];
      }
      for (const Row& inserted : pending_inserts) {
        if (check.parent_offset < inserted.values_.size() &&
            !inserted.values_[check.parent_offset].IsNull()) {
          supplied_keys.insert(
              ForeignKeyString(inserted.values_[check.parent_offset]));
        }
      }
      for (auto it = vacated_keys.begin(); it != vacated_keys.end();) {
        if (supplied_keys.contains(it->first)) {
          it = vacated_keys.erase(it);
        } else {
          ++it;
        }
      }
      if (!vacated_keys.empty() &&
          check.parent_offset >= schema.ColumnCount()) {
        return StatusError(StatusCode::kCorrupt,
                           "referenced key offset exceeds target schema width");
      }
      if (!vacated_keys.empty() &&
          !schema.GetColumn(check.parent_offset).GetConstraint().IsUnique()) {
        const std::vector<slot_t> projection{
            static_cast<slot_t>(check.parent_offset)};
        auto current = table->BeginFullScan(ctx.txn_, projection);
        size_t steps = 0;
        for (; current.IsValid(); ++current) {
          if ((++steps & 255U) == 0 && ctx.txn_.HasStatementTimeout()) {
            RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
          }
          const Row& parent = *current;
          if (parent.values_.empty() || parent[0].IsNull()) {
            continue;
          }
          auto found = vacated_keys.find(ForeignKeyString(parent[0]));
          if (found == vacated_keys.end()) {
            continue;
          }
          if (found->second > 0) {
            --found->second;
            continue;
          }
          vacated_keys.erase(found);
          if (vacated_keys.empty()) {
            break;
          }
        }
        RETURN_IF_FAIL(current.GetStatus());
      }
      if (vacated_keys.empty()) {
        continue;
      }
      const bool self_ref = is_same_table(check.child);
      ASSIGN_OR_RETURN(
          std::optional<std::string>, referenced,
          FindReferencedParentKey(
              *check.child, ctx.txn_, check.child_offset,
              [&](const std::function<Status(const Value&)>& emit) -> Status {
                for (size_t i = 0; i < pending_updates.size(); ++i) {
                  const Row& updated = pending_updates[i].second;
                  const Row& current = preimages[i];
                  if (check.parent_offset >= updated.values_.size() ||
                      check.parent_offset >= current.values_.size()) {
                    continue;
                  }
                  const Value& old_key = current.values_[check.parent_offset];
                  if (old_key.IsNull() ||
                      !vacated_keys.contains(ForeignKeyString(old_key))) {
                    continue;
                  }
                  RETURN_IF_FAIL(emit(old_key));
                }
                return Status::kSuccess;
              },
              [&](const std::function<Status(const RowPosition&)>& emit)
                  -> Status {
                if (!self_ref) {
                  return Status::kSuccess;
                }
                for (const auto& [position, updated] : pending_updates) {
                  RETURN_IF_FAIL(emit(position));
                }
                return Status::kSuccess;
              }));
      if (referenced.has_value()) {
        return Status(Status::kConflicts,
                      "MERGE UPDATE on table " + std::string(schema.Name()) +
                          " violates foreign key constraint (referenced by " +
                          std::string(check.child->GetSchema().Name()) + ")");
      }
      if (self_ref) {
        // The probe skipped this statement's own rows (pre-images); a
        // rewritten row whose post-image still references a vacated key is a
        // violation the scan cannot see.
        for (const auto& [position, updated] : pending_updates) {
          if (check.child_offset >= updated.values_.size()) {
            continue;
          }
          const Value& child_key = updated.values_[check.child_offset];
          if (!child_key.IsNull() &&
              vacated_keys.contains(ForeignKeyString(child_key))) {
            return Status(
                Status::kConflicts,
                "MERGE UPDATE on table " + std::string(schema.Name()) +
                    " violates foreign key constraint (referenced by " +
                    std::string(check.child->GetSchema().Name()) + ")");
          }
        }
      }
    }
  }
  // Adjust self-referencing parent multisets to the statement-end state
  // before probing in the UPDATE loop, mirroring Update::Execute
  // (executor/update.cpp): a self-supplied parent key or cross-row rekey/insert
  // in the same MERGE must satisfy the child FK check.
  if (!pending_updates.empty()) {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks[c];
      if (!is_self_reference(check.parent)) {
        continue;
      }
      for (size_t i = 0; i < pending_updates.size(); ++i) {
        const Row& old_row = update_preimages[i];
        const Row& new_row = pending_updates[i].second;
        if (check.parent_offset < old_row.values_.size() &&
            !old_row.values_[check.parent_offset].IsNull()) {
          RETURN_IF_FAIL(
              fk_counts[c].DecrementKey(old_row.values_[check.parent_offset]));
        }
        if (check.parent_offset < new_row.values_.size() &&
            !new_row.values_[check.parent_offset].IsNull()) {
          RETURN_IF_FAIL(
              fk_counts[c].IncrementKey(new_row.values_[check.parent_offset]));
        }
      }
      for (const Row& insert_row : pending_inserts) {
        if (check.parent_offset < insert_row.values_.size() &&
            !insert_row.values_[check.parent_offset].IsNull()) {
          RETURN_IF_FAIL(fk_counts[c].IncrementKey(
              insert_row.values_[check.parent_offset]));
        }
      }
    }
  }
  for (auto& [position, updated] : pending_updates) {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks[c];
      if (check.child_offset >= updated.values_.size()) {
        continue;
      }
      const Value& new_key = updated.values_[check.child_offset];
      ASSIGN_OR_RETURN(bool, viol,
                       (IsForeignKeyViolation(fk_counts[c], new_key)));
      if (viol) {
        return Status(Status::kConflicts,
                      "MERGE UPDATE on table " + std::string(schema.Name()) +
                          " violates foreign key constraint (references " +
                          std::string(check.parent->GetSchema().Name()) + ")");
      }
    }
    if (const StatusOr<RowPosition> new_position =
            table->Update(ctx.txn_, position, updated);
        !new_position.HasValue()) {
      const Status& status = new_position.GetStatus();
      std::string message =
          "MERGE UPDATE failed on table " + std::string(schema.Name());
      if (!status.GetMessage().empty()) {
        message += ": " + status.GetMessage();
      }
      return Status(status.GetCode(), std::move(message));
    }
    ++modified;
  }
  // The UPDATE phase may have rekeyed rows of this very table (the
  // self-referencing parent), so the counts the INSERT phase is about to
  // probe were pinned before those writes. Re-seed them from the table as
  // it now stands; without it an INSERT could keep referencing a parent key
  // this statement just removed (and, symmetrically, reject one the UPDATE
  // phase just created). Skipped when nothing changed: the post-delete seed
  // above is already the table's image.
  if (!pending_updates.empty()) {
    RETURN_IF_FAIL(reseed_self_counts());
  }
  for (const Row& insert_row : pending_inserts) {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks[c];
      if (check.child_offset >= insert_row.values_.size()) {
        continue;
      }
      const Value& key = insert_row.values_[check.child_offset];
      // A self-referencing row that supplies its own parent key satisfies the
      // FK at statement end, matching UPDATE's self-key handling.
      if (is_self_reference(check.parent) && !key.IsNull() &&
          check.parent_offset < insert_row.values_.size() &&
          !insert_row.values_[check.parent_offset].IsNull() &&
          ForeignKeyString(insert_row.values_[check.parent_offset]) ==
              ForeignKeyString(key)) {
        continue;
      }
      ASSIGN_OR_RETURN(bool, viol, (IsForeignKeyViolation(fk_counts[c], key)));
      if (viol) {
        return Status(Status::kConflicts,
                      "MERGE INSERT on table " + std::string(schema.Name()) +
                          " violates foreign key constraint (references " +
                          std::string(check.parent->GetSchema().Name()) + ")");
      }
    }
    ASSIGN_OR_RETURN(RowPosition, inserted,
                     (table->Insert(ctx.txn_, insert_row)));
    (void)inserted;
    ++modified;
    // Same as executor/insert.cpp's note_inserted_row: rows this statement
    // inserts extend the self-referencing parent multiset, so a later row of
    // the same statement may reference a key only this one publishes.
    // A non-NULL key only -- NULL keys never match under SQL semantics.
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks[c];
      if (!is_self_reference(check.parent) ||
          check.parent_offset >= insert_row.values_.size()) {
        continue;
      }
      const Value& key = insert_row.values_[check.parent_offset];
      if (key.IsNull()) {
        continue;
      }
      RETURN_IF_FAIL(fk_counts[c].IncrementKey(key));
    }
  }
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value(merge.DesugaredFromUpdate() ? "Update Rows" : "Merge Rows"),
           Value(modified)})));
}

// `x op ANY/ALL (SELECT ...)` over a non-correlated subquery: run the inner
// SELECT once at prepare time and fold the comparison into an AND/OR chain
// over the constant candidate list (ANY = OR-chain, ALL = AND-chain; empty
// ANY = FALSE, empty ALL = TRUE; the NOT wrapper is applied last). This is a
// DML-WHERE optimization only. The canonical row loop in
// expression/query_expression.cpp::TryEvaluateQuantifiedComparison additionally
// maps a per-candidate comparison failure to UNKNOWN; shapes where such a
// failure is possible are declined here and keep the legacy row loop.
StatusOr<Expression> SqlEngine::FoldQuantifiedComparison(
    TransactionContext& ctx, const QueryExpression& query) {
  auto inner = std::make_unique<SelectStatement>(*query.Query());
  NestedPrepareState nested(*this);
  StatusOr<Executor> exec = PrepareStatement(ctx, std::move(inner));
  if (!exec.HasValue()) {
    return std::make_shared<QueryExpression>(
        std::make_shared<SelectStatement>(*query.Query()), query.Test(),
        query.Exists(), query.Negated(), query.Op(),
        query.Mode());  // keep legacy route
  }
  std::vector<Value> candidates;
  bool failed = false;
  Row row;
  while (exec.Value()->Next(&row, nullptr)) {
    if (row.values_.size() != 1) {
      failed = true;
      break;
    }
    candidates.push_back(row[0]);
  }
  if (exec.Value()->GetStatus() != Status::kSuccess) {
    failed = true;
  }
  if (failed) {
    return std::make_shared<QueryExpression>(
        std::make_shared<SelectStatement>(*query.Query()), query.Test(),
        query.Exists(), query.Negated(), query.Op(), query.Mode());
  }
  // The fold's BinaryExpressionExp terms propagate a comparison error
  // instead of turning it into UNKNOWN as the canonical row loop does.
  // Decline the fold for candidate shapes where a comparison can fail:
  // arrays/structs, mixed types, and LIKE with pattern metacharacters.
  std::optional<ValueType> candidate_type;
  for (const Value& candidate : candidates) {
    if (candidate.IsNull()) {
      continue;
    }
    if (candidate.type == ValueType::kArray ||
        (candidate_type.has_value() && *candidate_type != candidate.type)) {
      return std::make_shared<QueryExpression>(
          std::make_shared<SelectStatement>(*query.Query()), query.Test(),
          query.Exists(), query.Negated(), query.Op(), query.Mode());
    }
    candidate_type = candidate.type;
  }
  if (query.Op() == BinaryOperation::kLike ||
      query.Op() == BinaryOperation::kNotLike) {
    for (const Value& candidate : candidates) {
      if (candidate.type != ValueType::kVarChar || candidate.IsNull()) {
        continue;
      }
      const std::string_view pattern = candidate.value.varchar_value;
      if (pattern.find('_') != std::string_view::npos ||
          pattern.find('%') != std::string_view::npos) {
        return std::make_shared<QueryExpression>(
            std::make_shared<SelectStatement>(*query.Query()), query.Test(),
            query.Exists(), query.Negated(), query.Op(), query.Mode());
      }
    }
  }
  dml_fold_applied_ = true;
  if (::tinylamb::platform::GetEnv("TINYLAMB_FOLD_TRACE") !=
      nullptr) {  // NOLINT(cert-err33-c)
    (void)fprintf(stderr, "[fold] quant cands=%zu neg=%d\n", candidates.size(),
                  (int)query.Negated());
  }
  const bool is_all = query.Mode() == QuantifierMode::kAll;
  if (candidates.empty()) {
    const bool value = query.Negated() ? !is_all : is_all;
    return ConstantValueExp(Value(value));
  }
  std::vector<Expression> terms;
  terms.reserve(candidates.size());
  for (const Value& candidate : candidates) {
    terms.push_back(BinaryExpressionExp(query.Test(), query.Op(),
                                        ConstantValueExp(candidate)));
  }
  Expression folded = is_all ? CombineConjuncts(terms)
                             : relational_detail::CombineDisjuncts(terms);
  if (query.Negated()) {
    folded = UnaryExpressionExp(std::move(folded), UnaryOperation::kNot);
  }
  return folded;
}

StatusOr<Expression> SqlEngine::DecorateDmlWhere(TransactionContext& ctx,
                                                 const Expression& expression) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    if (query.Query() && !query.Query()->WithQueries().empty()) {
      return StatusError(
          StatusCode::kNotImplemented,
          "WITH clauses under subquery in DML statement are not supported");
    }
    if (!relational_detail::ContainsOnlyUncorrelatedQueries(ctx, expression,
                                                            {})) {
      return expression;
    }

    if (!query.ArrayResult() && query.Test() &&
        (query.Mode() == QuantifierMode::kAny ||
         query.Mode() == QuantifierMode::kAll)) {
      return FoldQuantifiedComparison(ctx, query);
    }
    if (query.Exists()) {
      // Non-correlated EXISTS: run once, fold to a constant.  A correlated
      // inner cannot be prepared standalone and keeps the legacy route.
      auto inner = std::make_unique<SelectStatement>(*query.Query());
      NestedPrepareState nested(*this);
      StatusOr<Executor> exec = PrepareStatement(ctx, std::move(inner));
      if (exec.HasValue()) {
        Row probe;
        const bool any = exec.Value()->Next(&probe, nullptr);
        if (exec.Value()->GetStatus() != Status::kSuccess) {
          // Preserve the subquery so the checked DML evaluator reports its
          // error. Failure is never proof of an empty EXISTS result.
          return expression;
        }
        dml_fold_applied_ = true;
        return ConstantValueExp(Value(query.Negated() ? !any : any));
      }
      return expression;
    }
    if (!query.Test() && !query.ArrayResult()) {
      // Non-correlated scalar subquery: exactly one row folds to that
      // constant; 0/>1 rows keep the legacy route (which raises the
      // engine's own cardinality error).
      auto inner = std::make_unique<SelectStatement>(*query.Query());
      NestedPrepareState nested(*this);
      StatusOr<Executor> exec = PrepareStatement(ctx, std::move(inner));
      if (exec.HasValue()) {
        std::vector<Value> picked;
        bool failed = false;
        Row row;
        while (exec.Value()->Next(&row, nullptr)) {
          if (row.values_.size() != 1 || picked.size() >= 2) {
            failed = true;
            break;
          }
          picked.push_back(row[0]);
        }
        if (!failed && exec.Value()->GetStatus() == Status::kSuccess &&
            picked.size() == 1) {
          dml_fold_applied_ = true;
          return ConstantValueExp(picked[0]);
        }
      }
      return expression;
    }
    if (!query.Exists() && !query.ArrayResult() && query.Test() &&
        query.Mode() == QuantifierMode::kIn &&
        query.Op() == BinaryOperation::kEquals) {
      auto inner = std::make_unique<SelectStatement>(*query.Query());
      // The nested prepare must not steal the OUTER statement's armed
      // plan-cache candidate (the fill sites read the shared member), and
      // the fold itself must never populate the cache.
      NestedPrepareState nested(*this);
      StatusOr<Executor> exec = PrepareStatement(ctx, std::move(inner));
      if (exec.HasValue()) {
        std::vector<Expression> values;
        bool failed = false;
        Row row;
        while (exec.Value()->Next(&row, nullptr)) {
          if (row.values_.empty()) {
            failed = true;
            break;
          }
          bool as_struct = query.Query()->AsStruct();
          if (!as_struct && row.values_.size() != 1) {
            // `(a, b) IN (SELECT x, y ...)` folds to a struct-JSON IN list
            // when the probe is itself a row value; a scalar probe keeps
            // the single-output-column contract.
            const Expression& probe = query.Test();
            const bool row_value_probe =
                (probe->Type() == TypeTag::kArrayExp &&
                 !probe->AsArrayExpression().Elements().empty()) ||
                (probe->Type() == TypeTag::kFunctionCallExp &&
                 probe->AsFunctionCallExpression().FuncName() ==
                     "__struct_json__") ||
                (probe->Type() == TypeTag::kConstantValue &&
                 (probe->AsConstantValue().GetValue().type ==
                      ValueType::kStruct ||
                  (probe->AsConstantValue().GetValue().type ==
                       ValueType::kVarChar &&
                   probe->AsConstantValue()
                           .GetValue()
                           .value.varchar_value.size() >= 2 &&
                   probe->AsConstantValue()
                           .GetValue()
                           .value.varchar_value.front() == '{')));
            if (!row_value_probe) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "Subquery of type IN must have only one output column");
            }
            as_struct = true;
          }
          values.emplace_back(ConstantValueExp(
              relational_detail::ProjectSubqueryRow(row, as_struct, nullptr)));
        }
        if (exec.Value()->GetStatus() != Status::kSuccess) {
          failed = true;
        }
        if (!failed) {
          dml_fold_applied_ = true;
          if (values.empty()) {
            // `x IN ()` is FALSE for every x (NULL included);
            // `x NOT IN ()` is TRUE (GoogleSQL three-valued fold).
            return ConstantValueExp(Value(query.Negated()));
          }
          Expression folded = InExpressionExp(query.Test(), std::move(values));
          if (query.Negated()) {
            folded =
                UnaryExpressionExp(std::move(folded), UnaryOperation::kNot);
          }
          return folded;
        }
      }
      // Correlated or unprepared inner: leave the node for the existing
      // (legacy) route instead of guessing a semantics.
      return expression;
    }
    return expression;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    ASSIGN_OR_RETURN(Expression, rewritten, DecorateDmlWhere(ctx, child));
    if (rewritten->ToString() != child->ToString()) {
      child = std::move(rewritten);
      changed = true;
    }
  }
  if (!changed) {
    return expression;
  }
  return WithExpressionChildren(expression, std::move(children));
}

namespace {

struct UndoHookRegistry {
  struct TxnKey {
    uint64_t db_id;
    txn_id_t txn_id;
    bool operator==(const TxnKey& o) const = default;
  };
  struct TxnKeyHash {
    size_t operator()(const TxnKey& k) const noexcept {
      return std::hash<uint64_t>{}(k.db_id) ^
             (std::hash<txn_id_t>{}(k.txn_id) * 0x9e3779b97f4a7c15ULL);
    }
  };
  struct EntryKey {
    uint64_t session_scope;
    std::string logical_name;
    bool operator==(const EntryKey& o) const = default;
  };
  struct EntryKeyHash {
    size_t operator()(const EntryKey& k) const noexcept {
      return std::hash<uint64_t>{}(k.session_scope) ^
             (std::hash<std::string>{}(k.logical_name) * 0x9e3779b97f4a7c15ULL);
    }
  };
  std::mutex mu;
  std::unordered_map<
      TxnKey,
      std::unordered_map<EntryKey, std::weak_ptr<TransactionFinishHook>,
                         EntryKeyHash>,
      TxnKeyHash>
      by_txn;
};

UndoHookRegistry& SharedTempTableUndoHooks() {
  static auto* registry = new UndoHookRegistry();
  return *registry;
}

void EraseUndoHookEntry(UndoHookRegistry& registry, uint64_t db_id,
                        txn_id_t txn_id, uint64_t session_scope,
                        const std::string& key,
                        const TransactionFinishHook* self) {
  std::scoped_lock lk(registry.mu);
  const UndoHookRegistry::TxnKey txn_key{.db_id = db_id, .txn_id = txn_id};
  if (const auto tit = registry.by_txn.find(txn_key);
      tit != registry.by_txn.end()) {
    const UndoHookRegistry::EntryKey entry_key{.session_scope = session_scope,
                                               .logical_name = key};
    if (const auto kit = tit->second.find(entry_key);
        kit != tit->second.end()) {
      const auto locked = kit->second.lock();
      if (locked == nullptr || locked.get() == self) {
        tit->second.erase(kit);
      }
    }
    if (tit->second.empty()) {
      registry.by_txn.erase(tit);
    }
  }
}

void PruneExpiredUndoHooksLocked(UndoHookRegistry& registry) {
  if (registry.by_txn.size() < 64) {
    return;
  }
  for (auto it = registry.by_txn.begin(); it != registry.by_txn.end();) {
    for (auto kit = it->second.begin(); kit != it->second.end();) {
      if (kit->second.expired()) {
        kit = it->second.erase(kit);
      } else {
        ++kit;
      }
    }
    if (it->second.empty()) {
      it = registry.by_txn.erase(it);
    } else {
      ++it;
    }
  }
}

void RegisterTempTableTxnUndo(Database* db, Transaction& txn, uint64_t db_id,
                              const std::string& lowered_logical_name,
                              std::optional<std::string> prev_physical) {
  const uint64_t session_scope = TempTableSessionScope();
  std::shared_ptr<ZeroScopeRegistry> zero_scope_registry;
  if (session_scope == 0) {
    zero_scope_registry = CaptureZeroScopeTempRegistry();
  }
  const UndoHookRegistry::TxnKey txn_key{.db_id = db_id, .txn_id = txn.ID()};
  const UndoHookRegistry::EntryKey entry_key{
      .session_scope = session_scope, .logical_name = lowered_logical_name};

  class TempTableTxnUndoHook final : public TransactionFinishHook {
   public:
    TempTableTxnUndoHook(Database* db_in, uint64_t db_id_in, txn_id_t txn_id_in,
                         uint64_t session_scope_in,
                         std::shared_ptr<ZeroScopeRegistry> zero_scope_in,
                         std::string key, std::optional<std::string> orig)
        : db_(db_in),
          db_alive_(db_in != nullptr ? db_in->AliveToken()
                                     : std::weak_ptr<const uint8_t>{}),
          db_id_(db_id_in),
          txn_id_(txn_id_in),
          session_scope_(session_scope_in),
          zero_scope_registry_(std::move(zero_scope_in)),
          key_(std::move(key)),
          orig_(std::move(orig)) {}
    void OnTransactionFinished(TransactionStatus status) noexcept override {
      try {
        if (status == TransactionStatus::kAborted) {
          if (session_scope_ == 0) {
            if (orig_.has_value()) {
              SetZeroScopeTempTable(zero_scope_registry_, db_id_, key_, *orig_);
            } else {
              EraseZeroScopeTempTable(zero_scope_registry_, db_id_, key_);
            }
          } else {
            if (orig_.has_value()) {
              SetSessionTempTable(session_scope_, db_id_, key_, *orig_);
            } else {
              EraseSessionTempTable(session_scope_, db_id_, key_);
            }
          }
          if (db_ != nullptr && !db_alive_.expired()) {
            db_->BumpSchemaEpoch();
          }
        }
      } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
      }
      try {
        EraseUndoHookEntry(SharedTempTableUndoHooks(), db_id_, txn_id_,
                           session_scope_, key_, this);
      } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
      }
    }

   private:
    Database* db_;
    std::weak_ptr<const uint8_t> db_alive_;
    uint64_t db_id_;
    txn_id_t txn_id_;
    uint64_t session_scope_;
    std::shared_ptr<ZeroScopeRegistry> zero_scope_registry_;
    std::string key_;
    std::optional<std::string> orig_;
  };

  std::shared_ptr<TempTableTxnUndoHook> hook;
  {
    auto& registry = SharedTempTableUndoHooks();
    std::scoped_lock lk(registry.mu);
    auto& per_txn = registry.by_txn[txn_key];
    if (const auto it = per_txn.find(entry_key); it != per_txn.end()) {
      if (!it->second.expired()) {
        return;
      }
      per_txn.erase(it);
    }
    hook = std::make_shared<TempTableTxnUndoHook>(
        db, db_id, txn.ID(), session_scope, std::move(zero_scope_registry),
        lowered_logical_name, std::move(prev_physical));
    per_txn.emplace(entry_key, hook);
    PruneExpiredUndoHooksLocked(registry);
  }
  txn.AddFinishHook(std::move(hook));
}

void CopyDerivedColumnAttributes(const Column& source,
                                 const std::vector<Row>& rows, size_t col_idx,
                                 Column* target) {
  target->SetIntegerBits(source.IntegerBits());
  target->SetUnsigned(source.IsUnsigned());
  target->SetDeclaredNumericKind(source.GetDeclaredNumericKind());
  target->SetNumericParameters(source.NumericPrecision(),
                               source.NumericScale());
  target->SetTextDomain(source.GetTextDomain());
  target->SetCollation(source.GetCollation());
  target->SetMaxLength(source.MaxLength());
  if (source.IsVector()) {
    target->SetVectorDimension(source.VectorDimension());
  }
  target->SetInterval(source.IsInterval() ||
                      std::ranges::any_of(rows, [col_idx](const Row& row) {
                        return col_idx < row.Count() &&
                               row[col_idx].IsInterval();
                      }));
  if (std::ranges::any_of(rows, [col_idx](const Row& row) {
        return col_idx < row.Count() && row[col_idx].IsUnsigned();
      })) {
    target->SetUnsigned(true);
  }
}

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteCreateTable(
    TransactionContext& ctx, const CreateTableStatement& create) {
  last_dml_table_ = create.TableName();
  const std::string logical_lower = AsciiToLower(create.TableName());
  if (IsTempTablePhysicalName(logical_lower)) {
    last_error_ = "table name prefix " + std::string(kTempTablePhysicalPrefix) +
                  " is reserved for internal temporary tables";
    return StatusError(StatusCode::kInvalidArgument, last_error_);
  }
  const uint64_t db_id = database_->CatalogInstanceId();
  const bool is_temp = create.IsTemp();
  const std::string target_name =
      is_temp ? MakeTempTablePhysicalName(TempTableSessionScope(),
                                          create.TableName())
              : create.TableName();
  std::optional<std::string> existing_temp_physical;
  if (is_temp) {
    existing_temp_physical = ResolveSessionTempTable(db_id, create.TableName());
  }
  // GoogleSQL: IF NOT EXISTS turns "name already taken" into a no-op
  // success and OR REPLACE drops the existing table first. The visitor
  // rejects the two flags together, so the checks below never interleave.
  bool drop_existing_before_create = false;
  if (is_temp) {
    const bool temp_view_exists = [&]() {
      const auto* views = FindViewRegistry();
      if (views == nullptr) {
        return false;
      }
      const auto it = views->find(logical_lower);
      return it != views->end() && it->second.is_temp;
    }();
    if (temp_view_exists) {
      if (create.IfNotExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("CREATE TABLE"), Value(0)})));
      }
      last_error_ = "view " + create.TableName() + " already exists";
      return StatusError(StatusCode::kAlreadyExists, last_error_);
    }
    if (existing_temp_physical.has_value()) {
      if (create.IfNotExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("CREATE TABLE"), Value(0)})));
      }
      if (!create.OrReplace()) {
        last_error_ = "table " + create.TableName() + " already exists";
        return StatusError(StatusCode::kAlreadyExists, last_error_);
      }
      if (create.IsAsSelect()) {
        drop_existing_before_create = true;
      } else {
        RETURN_IF_FAIL(database_->DropTable(ctx, *existing_temp_physical));
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, logical_lower,
                                 existing_temp_physical);
        EraseSessionTempTable(db_id, logical_lower);
        ctx.EraseCachedRelation(create.TableName());
        ctx.EraseCachedRelation(*existing_temp_physical);
      }
    }
  } else if (create.IfNotExists() || create.OrReplace()) {
    const bool table_exists =
        database_->GetTable(ctx, create.TableName()).HasValue();
    const bool view_exists =
        !table_exists &&
        database_->GetViewDefinition(ctx, create.TableName()).HasValue();
    if (table_exists || view_exists) {
      if (create.IfNotExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("CREATE TABLE"), Value(0)})));
      }
      // OR REPLACE replaces a physical table; a name held by a view
      // (definition only, no table) keeps failing with the ordinary
      // "already exists" error instead of silently deleting the view.
      // For CTAS, defer the drop until after the source SELECT materializes
      // so self-referencing `CREATE OR REPLACE TABLE t AS SELECT * FROM t`
      // can still read the existing table.
      if (table_exists) {
        if (create.IsAsSelect()) {
          drop_existing_before_create = true;
        } else {
          RETURN_IF_FAIL(database_->DropTable(ctx, create.TableName()));
          RETURN_IF_FAIL(database_->DeleteMaterializedViewDefinition(
              ctx, create.TableName()));
          ctx.EraseCachedRelation(create.TableName());
        }
      }
    }
  }
  const auto validate_and_rewrite_fks =
      [&](std::vector<Column>* cols) -> Status {
    for (Column& col : *cols) {
      const Constraint& constraint = col.GetConstraint();
      if (constraint.ctype != Constraint::kForeign) {
        continue;
      }
      std::string parent_table;
      std::vector<std::string> parent_columns;
      if (!ParseForeignKeyReference(constraint, &parent_table,
                                    &parent_columns) ||
          parent_columns.size() != 1) {
        continue;
      }
      if (!is_temp) {
        if (ResolveSessionTempTable(db_id, parent_table).has_value()) {
          last_error_ =
              "persistent table cannot have FOREIGN KEY "
              "referencing temporary table " +
              parent_table;
          return StatusError(StatusCode::kInvalidArgument, last_error_);
        }
      } else {
        std::string resolved_parent;
        if (AsciiToLower(parent_table) == logical_lower) {
          resolved_parent = target_name;
        } else if (auto parent_phys =
                       ResolveSessionTempTable(db_id, parent_table);
                   parent_phys.has_value()) {
          resolved_parent = std::move(*parent_phys);
        }
        if (!resolved_parent.empty()) {
          col = col.WithConstraint(Constraint(
              Constraint::kForeign, Value(FormatForeignKeyReference(
                                        resolved_parent, parent_columns))));
        }
      }
    }
    return Status::kSuccess;
  };
  const auto maybe_create_composite_pk = [&](const Table& table) -> Status {
    if (create.PrimaryKeyColumns().size() <= 1) {
      return Status::kSuccess;
    }
    std::vector<slot_t> pk_slots;
    pk_slots.reserve(create.PrimaryKeyColumns().size());
    for (const std::string& col_name : create.PrimaryKeyColumns()) {
      const int offset = table.GetSchema().Offset(ColumnName(col_name));
      if (offset < 0) {
        last_error_ = "PRIMARY KEY column not found: " + col_name;
        return Status::kInvalidArgument;
      }
      pk_slots.push_back(static_cast<slot_t>(offset));
    }
    return database_->CreateIndex(
        ctx, target_name,
        IndexSchema("__pk_" + target_name, std::move(pk_slots), {},
                    IndexMode::kUnique));
  };
  const auto register_temp_table = [&]() {
    if (!is_temp) {
      return;
    }
    RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, logical_lower,
                             existing_temp_physical);
    SetSessionTempTable(db_id, logical_lower, target_name);
    ctx.EraseCachedRelation(create.TableName());
    ctx.EraseCachedRelation(target_name);
  };
  if (create.IsAsSelect()) {
    // Materialize through the relational engine so the star-expanded
    // output schema is available: a raw select list still holds the
    // literal "*" directive, whose width/name cannot define the catalog.
    StatusOr<relational_detail::Relation> materialized_query =
        relational_detail::ExecuteQuery(ctx, *create.AsQuery(), nullptr, {});
    if (!materialized_query.HasValue()) {
      return MaterializeFailure(materialized_query.GetStatus(), &last_error_);
    }
    relational_detail::Relation materialized = materialized_query.MoveValue();
    std::vector<Row> rows;
    RETURN_IF_FAIL(materialized.ForEachRow(
        [&rows](const Row& row) { rows.push_back(row); }));
    std::vector<Column> columns;
    if (!create.Columns().empty()) {
      if (materialized.schema.ColumnCount() != create.Columns().size()) {
        last_error_ = "CREATE TABLE column count (" +
                      std::to_string(create.Columns().size()) +
                      ") does not match SELECT column count (" +
                      std::to_string(materialized.schema.ColumnCount()) + ")";
        return Status::kInvalidArgument;
      }
      columns = create.Columns();
      if (CompliancePrimaryKeyMode() && !columns.empty() &&
          columns[0].GetConstraint().ctype == Constraint::kNothing) {
        columns[0] =
            columns[0].WithConstraint(Constraint(Constraint::kPrimaryKey));
      }
    } else {
      columns.reserve(materialized.schema.ColumnCount());
      std::unordered_set<std::string> seen_cols;
      for (size_t i = 0; i < materialized.schema.ColumnCount(); ++i) {
        const Column& schema_column = materialized.schema.GetColumn(i);
        std::string col_name = schema_column.Name().name;
        if (col_name.empty() || col_name == "*") {
          col_name = "col_" + std::to_string(i);
        }
        if (!seen_cols.insert(AsciiToLower(col_name)).second) {
          last_error_ = "duplicate column name: " + col_name;
          return StatusError(StatusCode::kInvalidArgument, last_error_);
        }
        ValueType vtype = schema_column.Type();
        if (vtype == ValueType::kNull) {
          vtype = ValueType::kVarChar;
          for (const auto& row : rows) {
            if (i < row.Count() && !row[i].IsNull() &&
                row[i].type != ValueType::kNull) {
              vtype = row[i].type;
              break;
            }
          }
        } else if (vtype == ValueType::kDouble) {
          bool saw_numeric = false;
          bool saw_double = false;
          for (const auto& row : rows) {
            if (i < row.Count() && !row[i].IsNull()) {
              if (row[i].type == ValueType::kNumeric) {
                saw_numeric = true;
              } else if (row[i].type == ValueType::kDouble) {
                saw_double = true;
              }
            }
          }
          if (saw_numeric && !saw_double) {
            vtype = ValueType::kNumeric;
          }
        }
        const Constraint constraint = CompliancePrimaryKeyMode() && i == 0
                                          ? Constraint(Constraint::kPrimaryKey)
                                          : Constraint();
        columns.emplace_back(col_name, vtype, constraint);
        CopyDerivedColumnAttributes(schema_column, rows, i, &columns.back());
      }
    }
    RETURN_IF_FAIL(validate_and_rewrite_fks(&columns));
    if (drop_existing_before_create) {
      if (is_temp) {
        RETURN_IF_FAIL(database_->DropTable(ctx, *existing_temp_physical));
        UnregisterProtoValueTable(db_id, *existing_temp_physical);
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, logical_lower,
                                 existing_temp_physical);
        EraseSessionTempTable(db_id, logical_lower);
        ctx.EraseCachedRelation(create.TableName());
        ctx.EraseCachedRelation(*existing_temp_physical);
      } else {
        RETURN_IF_FAIL(database_->DropTable(ctx, create.TableName()));
        UnregisterProtoValueTable(db_id, create.TableName());
        RETURN_IF_FAIL(database_->DeleteMaterializedViewDefinition(
            ctx, create.TableName()));
        ctx.EraseCachedRelation(create.TableName());
      }
    }
    ASSIGN_OR_RETURN(Table, table,
                     database_->CreateTable(ctx, Schema(target_name, columns)));
    RETURN_IF_FAIL(maybe_create_composite_pk(table));
    for (auto& row : rows) {
      // Coerce materialized values to the declared column types: the
      // SELECT output may carry narrower types (e.g. INT64 literals in
      // UNION ALL branches under a DOUBLE first row).
      for (size_t i = 0; i < row.Count() && i < columns.size(); ++i) {
        Value& cell = row.values_[i];
        const ValueType target = columns[i].Type();
        if (cell.IsNull() || target == ValueType::kNull) {
          continue;
        }
        if (Status st = columns[i].ValidateAndCoerceValue(&cell);
            st != Status::kSuccess) {
          last_error_ = st.GetMessage();
          return st;
        }
      }
      RETURN_IF_FAIL(table.Insert(ctx.txn_, row).GetStatus());
    }
    if (!rows.empty()) {
      table.RebuildLSTableStore(ctx.txn_);
    }
    if (columns.size() == 1 && create.AsQuery() != nullptr) {
      const std::string proto_type =
          ExtractProtoValueTableTypeFromSelect(*create.AsQuery(), db_id);
      if (!proto_type.empty()) {
        RegisterProtoValueTable(db_id, target_name, proto_type);
      }
    }
    register_temp_table();
    return Executor(std::make_shared<ConstantExecutor>(Row(
        {Value("CREATE TABLE"), Value(static_cast<int64_t>(rows.size()))})));
  }
  std::vector<Column> columns = create.Columns();
  RETURN_IF_FAIL(validate_and_rewrite_fks(&columns));
  ASSIGN_OR_RETURN(Table, table,
                   database_->CreateTable(ctx, Schema(target_name, columns)));
  RETURN_IF_FAIL(maybe_create_composite_pk(table));
  register_temp_table();
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("CREATE TABLE"), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteInsert(TransactionContext& ctx,
                                            InsertStatement& insert) {
  StatusOr<std::shared_ptr<Table>> table_or = ctx.GetTable(insert.TableName());
  if (!table_or.HasValue()) {
    if (table_or.GetStatus() == Status::kNotExists) {
      last_error_ = "table " + insert.TableName() + " not found";
    }
    return table_or.GetStatus();
  }
  std::shared_ptr<Table> table = table_or.MoveValue();
  last_dml_table_ = insert.TableName();
  std::vector<Row> rows;
  // Column mapping, computed before value evaluation so the DEFAULT
  // marker in VALUES cells can find its target column.
  std::vector<size_t> upsert_offsets;
  if (!insert.Columns().empty()) {
    upsert_offsets.reserve(insert.Columns().size());
    for (const std::string& column : insert.Columns()) {
      // Dedupe by the *resolved* offset, not by a hand-folded spelling:
      // Schema::Offset applies its own case/qualifier rules (e.g. "t.a"
      // and "a" both resolve to the same column), so a separate fold can
      // miss a duplicate target and let reordered[offset] = row[i] drop a
      // value silently.
      const int destination = table->GetSchema().Offset(ColumnName(column));
      if (destination < 0) {
        last_error_ = "unknown INSERT column: " + column;
        return Status::kNotExists;
      }
      if (std::find(upsert_offsets.begin(), upsert_offsets.end(),
                    static_cast<size_t>(destination)) != upsert_offsets.end()) {
        last_error_ = "duplicate INSERT column: " + column;
        return Status::kInvalidArgument;
      }
      upsert_offsets.push_back(static_cast<size_t>(destination));
    }
  }
  const size_t schema_width = table->GetSchema().ColumnCount();
  const auto validate_width = [&](size_t count, bool allow_struct) -> Status {
    if (!insert.Columns().empty()) {
      if (count != upsert_offsets.size()) {
        last_error_ = "INSERT column/value count mismatch";
        return Status::kInvalidArgument;
      }
    } else if (count != schema_width && (!allow_struct || count != 1)) {
      last_error_ = "INSERT value count does not match table schema (got " +
                    std::to_string(count) + ", expected " +
                    std::to_string(schema_width) + ")";
      return Status::kInvalidArgument;
    }
    return Status::kSuccess;
  };
  // Validate every VALUES tuple before folding expressions or binding a
  // DEFAULT marker to the column map. One unqualified expression may be a
  // STRUCT or whole-row NULL and is validated again after expansion.
  for (const auto& value_row : insert.Values()) {
    RETURN_IF_FAIL(validate_width(value_row.size(), /*allow_struct=*/true));
  }
  // VALUES entries fold non-correlated subqueries like the WHERE/SET
  // paths do.
  for (auto& value_row : insert.MutableValues()) {
    for (Expression& value : value_row) {
      ASSIGN_OR_RETURN(Expression, folded, DecorateDmlWhere(ctx, value));
      value = std::move(folded);
    }
  }
  const auto column_default = [&table](size_t column_index) -> Value {
    const Column& column = table->GetSchema().GetColumn(column_index);
    return column.DefaultValue().value_or(Value());
  };
  ScopedEagerExecutionTimer eager_timer(*this);
  if (insert.Query() != nullptr) {
    // A plain projection has a statically known arity. Reject an obvious
    // width mismatch before running the source SELECT, so a volatile or
    // expensive scan is not fully materialized just to fail validation
    // afterwards. Star/set-op/AS STRUCT shapes keep the later check.
    if (insert.Query()->Type() == StatementType::kSelect) {
      const auto* select = insert.Query().get();
      if (!select->AsStruct() && select->UnionAll().empty() &&
          select->GetSetOperationTree() == nullptr) {
        bool statically_sized = true;
        for (const auto& item : select->SelectList()) {
          const Expression* projected = &item.expression;
          if (*projected && (*projected)->Type() == TypeTag::kFunctionCallExp &&
              !(*projected)->AsFunctionCallExpression().Args().empty() &&
              (*projected)->AsFunctionCallExpression().FuncName() ==
                  "__value_table_value") {
            projected =
                &(*projected)->AsFunctionCallExpression().Args().front();
          }
          if (*projected && (*projected)->Type() == TypeTag::kColumnValue &&
              (*projected)->AsColumnValue().GetColumnName().name == "*") {
            statically_sized = false;
            break;
          }
        }
        if (statically_sized) {
          RETURN_IF_FAIL(validate_width(select->SelectList().size(),
                                        /*allow_struct=*/true));
        }
      }
    }
    // INSERT ... SELECT: materialize the source query, then feed its
    // rows through the same column mapping / coercion as VALUES rows.
    plan_cache_fingerprint_.clear();
    plan_cache_parameters_.clear();
    StatusOr<relational_detail::Relation> materialized_query =
        relational_detail::ExecuteQuery(ctx, *insert.Query(), nullptr, {});
    if (!materialized_query.HasValue()) {
      return MaterializeFailure(materialized_query.GetStatus(), &last_error_);
    }
    relational_detail::Relation materialized = materialized_query.MoveValue();
    RETURN_IF_FAIL(materialized.ForEachRow(
        [&rows](Row row) { rows.push_back(std::move(row)); }));
  }
  if (insert.Query() == nullptr) {
    if (insert.Values().empty()) {
      // Keep every INSERT validation failure diagnostic: callers surface
      // LastError(), and the other branches here already report
      // kInvalidArgument for malformed input.
      last_error_ = "INSERT requires at least one VALUES row or a query";
      return Status::kInvalidArgument;
    }
    // Batch INSERT VALUES evaluation; the chunk indices only bound the
    // evaluation loop (all rows are held in `rows` until the insert below).
    // kInsertChunkSize
    constexpr size_t kInsertChunkSize = 64;
    const size_t num_values = insert.Values().size();
    rows.reserve(num_values);
    for (size_t chunk_start = 0; chunk_start < num_values;
         chunk_start += kInsertChunkSize) {
      const size_t chunk_end =
          std::min(chunk_start + kInsertChunkSize, num_values);
      for (size_t v_idx = chunk_start; v_idx < chunk_end; ++v_idx) {
        const auto& values = insert.Values()[v_idx];
        std::vector<Value> row;
        row.reserve(values.size());
        for (size_t c_idx = 0; c_idx < values.size(); ++c_idx) {
          const Expression& value = values[c_idx];
          // The DEFAULT keyword rides a marker function call; the
          // visitor cannot see the target table, so the substitution
          // happens here against the mapped target column.
          if (value->Type() == TypeTag::kFunctionCallExp &&
              value->AsFunctionCallExpression().FuncName() ==
                  "__column_default") {
            // A column without a declared default has the implicit
            // default NULL (BigQuery semantics, pinned by the dml_*
            // compliance cases), so resolution never fails here.
            const size_t target =
                insert.Columns().empty() ? c_idx : upsert_offsets[c_idx];
            row.push_back(column_default(target));
            continue;
          }
          // Use the shared relational evaluator, not the AST-only path: the
          // batch builtin table implements functions (TO_BASE64, FROM_HEX,
          // PARSE_DATE, ARRAY_* ...) that the AST ground truth does not, and a
          // constant VALUES expression must accept every batch-supported
          // builtin regardless of which execution tier evaluates it.
          StatusOr<Value> item = relational_detail::TryEvaluate(
              value, relational_detail::Scope{}, nullptr, ctx,
              relational_detail::CteMap{});
          if (!item.HasValue()) {
            last_error_ = item.GetStatus().GetMessage();
            return item.GetStatus();
          }
          row.push_back(item.MoveValue());
        }
        rows.emplace_back(std::move(row));
      }
    }
  }
  for (auto& row : rows) {
    RETURN_IF_FAIL(validate_width(row.values_.size(), /*allow_struct=*/true));
    if (!insert.Columns().empty()) {
      std::vector<Value> reordered(table->GetSchema().ColumnCount());
      std::vector<bool> specified(table->GetSchema().ColumnCount(), false);
      for (size_t i = 0; i < insert.Columns().size(); ++i) {
        reordered[upsert_offsets[i]] = row[i];
        specified[upsert_offsets[i]] = true;
      }
      // Columns omitted from the target list take their declared
      // DEFAULT; columns without one stay NULL (the historical
      // behavior).
      for (size_t i = 0; i < reordered.size(); ++i) {
        if (!specified[i]) {
          reordered[i] = column_default(i);
        }
      }
      row = Row(std::move(reordered));
    } else if (row.values_.size() == 1 &&
               table->GetSchema().ColumnCount() > 1) {
      // INSERT t VALUES ((1, 'x')) / VALUES (NULL) / (DEFAULT): a single
      // STRUCT (or whole-row NULL) expands across every column.
      std::vector<Value> expanded;
      if (ExpandStructInsertValue(row[0], table->GetSchema().ColumnCount(),
                                  &expanded)) {
        row = Row(std::move(expanded));
      }
    }
    if (insert.Columns().empty()) {
      RETURN_IF_FAIL(
          validate_width(row.values_.size(), /*allow_struct=*/false));
    }
    for (size_t i = 0; i < row.values_.size(); ++i) {
      const auto& col = table->GetSchema().GetColumn(i);
      const ValueType expected = col.Type();
      if (!row[i].IsNull() && expected == ValueType::kDate &&
          row[i].type == ValueType::kVarChar) {
        StatusOr<Value> parsed = Value::TryDate(row[i].value.varchar_value);
        if (!parsed.HasValue()) {
          last_error_ = "invalid DATE value for column " + col.Name().name;
          if (!parsed.GetStatus().GetMessage().empty()) {
            last_error_ += ": " + parsed.GetStatus().GetMessage();
          }
          return Status(Status::kInvalidArgument, last_error_);
        }
        row[i] = parsed.MoveValue();
      }
      if (Status st = col.ValidateAndCoerceValue(&row[i]);
          st != Status::kSuccess) {
        last_error_ = st.GetMessage();
        return st;
      }
      if (!row[i].IsNull() && row[i].type != expected) {
        last_error_ = "INSERT type mismatch for column " + col.Name().name;
        return Status::kInvalidArgument;
      }
    }
  }
  // Compiled-plan fill: build the parametric INSERT artifact. Bindable
  // literals become ParameterSlot placeholders; runtime values are
  // injected per execution, so any literal combination hits.
  // Conflict-handling inserts (modes / PK emulation / row-count asserts)
  // always take the authoritative path so their semantics cannot be
  // lost in a replayed shape.
  if (!plan_cache_fingerprint_.empty() &&
      insert.Mode() == InsertMode::kDefault && !insert.HasAssert() &&
      !insert.HasOnConflict() && !insert.HasReturning() &&
      !CompliancePrimaryKeyMode()) {
    auto shape = std::make_shared<CompiledPlan::InsertShape>();
    bool ok = true;
    size_t slot_cursor = 0;
    shape->cells.reserve(insert.Values().size());
    for (const auto& values : insert.Values()) {
      // A one-value row into a wider table only works through the STRUCT /
      // struct-text expansion above (VALUES ('{"a", 1}')), which the
      // replayed shape does not repeat: the second identical-shape INSERT
      // failed with "row column count does not match table schema".
      if (insert.Columns().empty() && values.size() == 1 &&
          table->GetSchema().ColumnCount() > 1) {
        ok = false;
        break;
      }
      std::vector<Expression> cells;
      cells.reserve(values.size());
      for (const Expression& value : values) {
        // DEFAULT markers must resolve against the target table's
        // catalog (done above); a replayed shape would evaluate the
        // marker function and fail, so those statements stay on the
        // authoritative path.
        if (ContainsNonDeterministicCall(value) ||
            (value->Type() == TypeTag::kFunctionCallExp &&
             value->AsFunctionCallExpression().FuncName() ==
                 "__column_default")) {
          ok = false;
          break;
        }
        cells.push_back(SlotizeLiterals(value, &slot_cursor, &ok));
        if (!ok) {
          break;
        }
      }
      if (!ok) {
        break;
      }
      shape->cells.push_back(std::move(cells));
    }
    // Slot count must match the extracted parameter count exactly;
    // otherwise text-order alignment is broken and caching stays off.
    if (ok && slot_cursor == plan_cache_parameters_.size()) {
      shape->table = table;
      shape->schema = table->GetSchema();
      shape->has_named_columns = !insert.Columns().empty();
      if (shape->has_named_columns) {
        // Offsets were validated above (no duplicates, all known).
        shape->reorder.reserve(insert.Columns().size());
        for (const std::string& column : insert.Columns()) {
          shape->reorder.push_back(
              static_cast<size_t>(shape->schema.Offset(ColumnName(column))));
        }
      }
      auto compiled = std::make_shared<CompiledPlan>();
      compiled->kind = CompiledPlan::Kind::kInsert;
      compiled->database = database_;
      compiled->epoch = database_->SchemaEpoch();
      compiled->opt_bits = CurrentPlanOptToggleBits();
      compiled->parameters = plan_cache_parameters_;
      compiled->insert_shape = std::move(shape);
      // Bug 57: VALUES rows folded to prepare-time constants must not
      // be cached for reuse after the inner tables move on.
      if (!dml_fold_applied_ && ctx.txn_.SnapshotTimestamp() >=
                                    database_->LastCatalogCommitTimestamp()) {
        StoreCompiledPlan(plan_cache_fingerprint_, std::move(compiled));
      }
    }
  }
  InsertExecutionMode exec_mode = InsertExecutionMode::kDefault;
  switch (insert.Mode()) {
    case InsertMode::kDefault:
      exec_mode = InsertExecutionMode::kDefault;
      break;
    case InsertMode::kIgnore:
      exec_mode = InsertExecutionMode::kIgnore;
      break;
    case InsertMode::kUpdate:
      exec_mode = InsertExecutionMode::kUpsert;
      break;
    case InsertMode::kReplace:
      exec_mode = InsertExecutionMode::kReplace;
      break;
  }
  OnConflictConfig on_conflict_config;
  if (insert.HasOnConflict() || insert.HasReturning()) {
    on_conflict_config.eval_ctx = &ctx;
  }
  if (insert.HasOnConflict()) {
    const Schema& target_schema = table->GetSchema();
    std::vector<size_t> pk_offsets;
    if (CompliancePrimaryKeyMode()) {
      pk_offsets.push_back(0);
    } else {
      for (size_t i = 0; i < target_schema.ColumnCount(); ++i) {
        if (target_schema.GetColumn(i).GetConstraint().ctype ==
            Constraint::kPrimaryKey) {
          pk_offsets.push_back(i);
        }
      }
    }
    std::vector<std::vector<size_t>> unique_constraints;
    for (size_t i = 0; i < target_schema.ColumnCount(); ++i) {
      if (target_schema.GetColumn(i).GetConstraint().ctype ==
          Constraint::kUnique) {
        unique_constraints.push_back({i});
      }
    }
    for (size_t idx_i = 0; idx_i < table->IndexCount(); ++idx_i) {
      const Index& idx = table->GetIndex(idx_i);
      if (!idx.IsUnique()) {
        continue;
      }
      std::vector<size_t> idx_offsets;
      idx_offsets.reserve(idx.sc_.key_.size());
      for (const slot_t slot : idx.sc_.key_) {
        idx_offsets.push_back(static_cast<size_t>(slot));
      }
      unique_constraints.push_back(std::move(idx_offsets));
    }
    const auto sorted_copy = [](std::vector<size_t> v) {
      std::sort(v.begin(), v.end());
      return v;
    };
    const auto match_unique = [&](const std::vector<size_t>& requested,
                                  std::vector<size_t>* matched_offsets,
                                  bool* matched_is_pk) -> bool {
      const std::vector<size_t> sorted_req = sorted_copy(requested);
      if (!pk_offsets.empty() && sorted_copy(pk_offsets) == sorted_req) {
        *matched_offsets = pk_offsets;
        *matched_is_pk = true;
        return true;
      }
      const auto match =
          std::ranges::find_if(unique_constraints, [&](const auto& candidate) {
            return sorted_copy(candidate) == sorted_req;
          });
      if (match == unique_constraints.end()) {
        return false;
      }
      *matched_offsets = *match;
      *matched_is_pk = false;
      return true;
    };
    auto& oc = insert.MutableOnConflict();
    if (!oc.conflict_columns.empty()) {
      std::vector<size_t> resolved_targets;
      resolved_targets.reserve(oc.conflict_columns.size());
      for (const std::string& col : oc.conflict_columns) {
        const int off = target_schema.Offset(ColumnName(col));
        if (off < 0) {
          last_error_ = "unknown ON CONFLICT column: " + col;
          return StatusError(StatusCode::kInvalidArgument, last_error_);
        }
        const auto off_u = static_cast<size_t>(off);
        if (std::ranges::find(resolved_targets, off_u) !=
            resolved_targets.end()) {
          last_error_ = "duplicate ON CONFLICT column: " + col;
          return StatusError(StatusCode::kInvalidArgument, last_error_);
        }
        resolved_targets.push_back(off_u);
      }
      if (!match_unique(resolved_targets, &on_conflict_config.target_offsets,
                        &on_conflict_config.target_is_primary_key)) {
        last_error_ =
            "there is no unique or exclusion constraint matching the ON "
            "CONFLICT specification";
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
    } else if (oc.action == OnConflictAction::kDoUpdate) {
      if (pk_offsets.empty()) {
        last_error_ =
            "ON CONFLICT DO UPDATE requires a conflict target or a PRIMARY KEY";
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
      on_conflict_config.target_offsets = pk_offsets;
      on_conflict_config.target_is_primary_key = true;
    }
    if (oc.action == OnConflictAction::kDoNothing) {
      on_conflict_config.action = OnConflictExecAction::kDoNothing;
    } else if (oc.action == OnConflictAction::kDoUpdate) {
      on_conflict_config.action = OnConflictExecAction::kDoUpdate;
      if (oc.conflict_updates.empty()) {
        last_error_ = "ON CONFLICT DO UPDATE requires at least one assignment";
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
      std::vector<size_t> seen_update_cols;
      seen_update_cols.reserve(oc.conflict_updates.size());
      on_conflict_config.updates.reserve(oc.conflict_updates.size());
      for (auto& [col_name, value_expr] : oc.conflict_updates) {
        const int off = target_schema.Offset(ColumnName(col_name));
        if (off < 0) {
          last_error_ = "unknown ON CONFLICT DO UPDATE column: " + col_name;
          return StatusError(StatusCode::kNotExists, last_error_);
        }
        const auto off_u = static_cast<size_t>(off);
        if (std::ranges::find(seen_update_cols, off_u) !=
            seen_update_cols.end()) {
          last_error_ = "duplicate ON CONFLICT DO UPDATE column: " + col_name;
          return StatusError(StatusCode::kInvalidArgument, last_error_);
        }
        seen_update_cols.push_back(off_u);
        ASSIGN_OR_RETURN(Expression, folded, DecorateDmlWhere(ctx, value_expr));
        on_conflict_config.updates.emplace_back(off_u, std::move(folded));
      }
      if (oc.conflict_where) {
        ASSIGN_OR_RETURN(Expression, folded_where,
                         DecorateDmlWhere(ctx, oc.conflict_where));
        on_conflict_config.where_clause = std::move(folded_where);
      }
    }
  }
  std::vector<NamedExpression> returning_projections;
  if (insert.HasReturning()) {
    const Schema& target_schema = table->GetSchema();
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    for (NamedExpression& item : insert.MutableReturning()) {
      if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
          item.expression->AsColumnValue().GetColumnName().name == "*") {
        const std::string& qualifier =
            item.expression->AsColumnValue().GetColumnName().schema;
        if (!qualifier.empty() &&
            !IdentifierEquals(qualifier, target_schema.Name())) {
          last_error_ = "unknown table qualifier in THEN RETURN: " + qualifier;
          return StatusError(StatusCode::kNotExists, last_error_);
        }
        for (size_t c = 0; c < target_schema.ColumnCount(); ++c) {
          const Column& col = target_schema.GetColumn(c);
          returning_projections.emplace_back(
              col.Name().name,
              ColumnValueExp(ColumnName(std::string(target_schema.Name()),
                                        col.Name().name)));
          result_column_names_.push_back(col.Name().name);
          result_column_types_.push_back(col.Type());
          result_columns_.push_back(col);
        }
        continue;
      }
      ASSIGN_OR_RETURN(Expression, folded,
                       DecorateDmlWhere(ctx, item.expression));
      std::string out_name =
          !item.name.empty() ? item.name : folded->ToString();
      ValueType out_type = ValueType::kNull;
      Column out_col(ColumnName(out_name), ValueType::kNull);
      if (folded && folded->Type() == TypeTag::kColumnValue) {
        const int off =
            target_schema.Offset(folded->AsColumnValue().GetColumnName());
        if (off >= 0) {
          const Column& col = target_schema.GetColumn(static_cast<size_t>(off));
          out_type = col.Type();
          out_col = col;
        }
      } else if (folded) {
        try {
          switch (folded->ResultType(target_schema).GetType()) {
            case TypeTag::kInteger:
            case TypeTag::kBigInt:
              out_type = ValueType::kInt64;
              break;
            case TypeTag::kDouble:
              out_type = ValueType::kDouble;
              break;
            case TypeTag::kNumeric:
              out_type = ValueType::kNumeric;
              break;
            case TypeTag::kVarChar:
              out_type = ValueType::kVarChar;
              break;
            case TypeTag::kBytes:
              out_type = ValueType::kBytes;
              break;
            case TypeTag::kDate:
              out_type = ValueType::kDate;
              break;
            case TypeTag::kArray:
              out_type = ValueType::kArray;
              break;
            default:
              out_type = ValueType::kNull;
              break;
          }
        } catch (const std::exception&) {
          out_type = ValueType::kNull;
        }
        out_col = Column(ColumnName(out_name), out_type);
      }
      result_column_names_.push_back(out_name);
      result_column_types_.push_back(out_type);
      result_columns_.push_back(std::move(out_col));
      returning_projections.emplace_back(std::move(out_name),
                                         std::move(folded));
    }
  }
  ASSIGN_OR_RETURN(std::vector<ForeignKeyCheck>, fk_checks,
                   (ResolveForeignKeyChecks(ctx, *table)));
  std::vector<ReferencedByCheck> ref_checks;
  if (exec_mode == InsertExecutionMode::kUpsert ||
      exec_mode == InsertExecutionMode::kReplace ||
      on_conflict_config.action == OnConflictExecAction::kDoUpdate) {
    ASSIGN_OR_RETURN(std::vector<ReferencedByCheck>, resolved_ref_checks,
                     (ResolveReferencedByChecks(database_, ctx, *table)));
    ref_checks = std::move(resolved_ref_checks);
  }
  return Executor(std::make_shared<Insert>(
      ctx.txn_, table.get(),
      std::make_shared<ConstantExecutor>(std::move(rows)), exec_mode,
      CompliancePrimaryKeyMode(), upsert_offsets, insert.AssertRowsModified(),
      std::move(fk_checks), std::move(ref_checks),
      std::move(on_conflict_config), std::move(returning_projections)));
}

namespace {

bool ExprContainsQuery(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression), ExprContainsQuery);
}

Schema BuildDmlAliasSchema(const Schema& base, std::string_view alias) {
  std::vector<Column> cols;
  cols.reserve(base.ColumnCount());
  for (size_t i = 0; i < base.ColumnCount(); ++i) {
    const Column& c = base.GetColumn(i);
    cols.emplace_back(ColumnName(std::string(alias), c.Name().name), c.Type(),
                      c.GetConstraint());
  }
  return {alias, std::move(cols)};
}

// Locking DML source executor that evaluates predicates and projections through
// `relational_detail::TryEvaluate` when a non-foldable `QueryExpression`
// (e.g. a correlated EXISTS over a derived table or a non-singleton scalar
// subquery) remains after `DecorateDmlWhere`.
class RelationalDmlSourceExecutor : public ExecutorBase {
 public:
  RelationalDmlSourceExecutor(TransactionContext& ctx,
                              std::shared_ptr<Table> table,
                              std::string_view relation_alias,
                              Expression where_clause,
                              std::vector<NamedExpression> projection,
                              bool wait_for_write_intent)
      : ctx_(ctx),
        table_(std::move(table)),
        scan_(std::make_shared<FullScan>(
            ctx.txn_, *table_, std::numeric_limits<size_t>::max(),
            /*lock_rows=*/true, wait_for_write_intent)),
        has_alias_(
            !relation_alias.empty() &&
            !IdentifierEquals(relation_alias, table_->GetSchema().Name())),
        alias_schema_(has_alias_ ? BuildDmlAliasSchema(table_->GetSchema(),
                                                       relation_alias)
                                 : Schema()),
        where_clause_(std::move(where_clause)),
        projection_(std::move(projection)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    if (!ok() || max_rows == 0) {
      return 0;
    }
    while (destination->Size() < max_rows) {
      if (input_index_ >= input_chunk_.Size()) {
        input_index_ = 0;
        if (scan_->NextBatch(&input_chunk_, max_rows) == 0) {
          if (scan_->GetStatus() != Status::kSuccess) {
            FailWith(scan_->GetStatus());
          }
          break;
        }
      }
      const Row row = input_chunk_.RowAt(input_index_);
      const RowPosition pos = input_chunk_.PositionAt(input_index_);
      ++input_index_;
      const relational_detail::Scope base_scope{
          .row = &row, .schema = &table_->GetSchema(), .outer = nullptr};
      const relational_detail::Scope alias_scope{
          .row = &row, .schema = &alias_schema_, .outer = &base_scope};
      const relational_detail::Scope& scope =
          has_alias_ ? alias_scope : base_scope;
      if (where_clause_) {
        StatusOr<Value> match = relational_detail::TryEvaluate(
            where_clause_, scope, nullptr, ctx_, relational_detail::CteMap{});
        if (!match.HasValue()) {
          FailWith(match.GetStatus());
          destination->Reset();
          return 0;
        }
        if (!relational_detail::Truthy(match.Value())) {
          continue;
        }
      }
      if (projection_.empty()) {
        destination->Append(row, pos);
      } else {
        std::vector<Value> projected;
        projected.reserve(projection_.size());
        for (const NamedExpression& entry : projection_) {
          StatusOr<Value> val =
              relational_detail::TryEvaluate(entry.expression, scope, nullptr,
                                             ctx_, relational_detail::CteMap{});
          if (!val.HasValue()) {
            FailWith(val.GetStatus());
            destination->Reset();
            return 0;
          }
          projected.push_back(val.MoveValue());
        }
        destination->Append(Row(std::move(projected)), pos);
      }
    }
    return destination->Size();
  }

  void Dump(std::ostream& o, int indent) const override {
    o << std::string(indent, ' ') << "RelationalDmlSource("
      << table_->GetSchema().Name() << ")\n";
  }

 private:
  TransactionContext& ctx_;
  std::shared_ptr<Table> table_;
  std::shared_ptr<FullScan> scan_;
  bool has_alias_{false};
  Schema alias_schema_;
  Expression where_clause_;
  std::vector<NamedExpression> projection_;
  DataChunk input_chunk_;
  size_t input_index_{0};
};

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteUpdate(TransactionContext& ctx,
                                            UpdateStatement& update) {
  const uint64_t fill_epoch = database_->SchemaEpoch();
  StatusOr<std::shared_ptr<Table>> table_or = ctx.GetTable(update.TableName());
  if (!table_or.HasValue()) {
    if (table_or.GetStatus() == Status::kNotExists) {
      last_error_ = "table " + update.TableName() + " not found";
    }
    return table_or.GetStatus();
  }
  std::shared_ptr<Table> table = table_or.MoveValue();
  last_dml_table_ = update.TableName();
  if (!update.HasNestedDml()) {
    // SET values share the WHERE clause's prepare-time subquery fold;
    // a correlated or WITH-bearing inner keeps its legacy route.
    const Schema& update_schema = table->GetSchema();
    for (auto& [target, value] : update.MutableSetClause()) {
      ASSIGN_OR_RETURN(Expression, folded, DecorateDmlWhere(ctx, value));
      value = std::move(folded);
      // SET col = DEFAULT resolves to the column's declared default;
      // columns (and dotted STRUCT fields, which carry no declared
      // default) without one resolve to NULL (BigQuery semantics,
      // pinned by the dml_update* compliance cases).
      if (value->Type() == TypeTag::kFunctionCallExp &&
          value->AsFunctionCallExpression().FuncName() == "__column_default") {
        // Strip an optional table/alias qualifier before deciding whether the
        // target is a plain column (`f` / `t.f` / `alias.f`) or a dotted
        // STRUCT field (`s.f` / `t.s.f`). Dotted STRUCT fields have no
        // declared column default and must resolve to NULL rather than picking
        // up an unrelated column that happens to share the field name.
        ColumnName stripped = target;
        if (!stripped.schema.empty() && !stripped.name.empty() &&
            (IdentifierEquals(stripped.schema, update.TableName()) ||
             (!update.Alias().empty() &&
              IdentifierEquals(stripped.schema, update.Alias())))) {
          std::string name = std::move(stripped.name);
          const size_t dot = name.find('.');
          if (dot == std::string::npos) {
            stripped = ColumnName(std::string(), std::move(name));
          } else {
            stripped = ColumnName(name.substr(0, dot), name.substr(dot + 1));
          }
        }
        if (!stripped.schema.empty()) {
          value = ConstantValueExp(Value());
        } else {
          const int target_offset =
              update_schema.Offset(ColumnName(stripped.name));
          value = ConstantValueExp(
              target_offset >= 0
                  ? update_schema.GetColumn(static_cast<slot_t>(target_offset))
                        .DefaultValue()
                        .value_or(Value())
                  : Value());
        }
      }
    }
  }
  if (update.HasNestedDml()) {
    // Nested per-row array DML: rows are rewritten element-wise here
    // because array mutations are not expressible as plain projections.
    return ExecuteNestedArrayUpdate(ctx, update, table.get());
  }
  const Schema& schema = table->GetSchema();
  {
    // A SET target qualified by the table name or the UPDATE alias ("t.a",
    // "x.a" after "UPDATE t AS x") addresses a plain column of that table,
    // and a longer path ("x.s.f") addresses a STRUCT field through it.
    // Strip the relation qualifier (case-insensitively) before classifying:
    // comparing it with a raw != against the table name misread both
    // spellings as dotted STRUCT targets, which reported a modified-row
    // count and updated nothing.
    const std::string& update_alias = update.Alias();
    auto strip_relation_qualifier = [&](ColumnName* target) {
      if (target->schema.empty() || target->name.empty()) {
        return;
      }
      if (!IdentifierEquals(target->schema, update.TableName()) &&
          (update_alias.empty() ||
           !IdentifierEquals(target->schema, update_alias))) {
        return;
      }
      std::string name = std::move(target->name);
      const size_t dot = name.find('.');
      if (dot == std::string::npos) {
        *target = ColumnName(std::string(), std::move(name));
        return;
      }
      *target = ColumnName(name.substr(0, dot), name.substr(dot + 1));
    };
    bool dotted_target = false;
    bool plain_target = false;
    for (auto& [target, expression] : update.MutableSetClause()) {
      strip_relation_qualifier(&target);
      if (!target.schema.empty() && !target.name.empty()) {
        dotted_target = true;
      } else {
        plain_target = true;
      }
    }
    // A mixed SET list would silently lose the plain assignments (the
    // dotted path below only rewrites field_targets), so refuse the mixed
    // shape instead of committing a partial update.
    if (dotted_target && plain_target) {
      return Status(
          Status::kInvalidArgument,
          "UPDATE cannot mix dotted STRUCT field targets with plain column "
          "targets in one SET clause");
    }
    if (dotted_target) {
      return ExecuteStructFieldUpdate(ctx, update, table.get());
    }
  }
  std::vector<NamedExpression> output;
  // Value tables (single physical column) allow the FROM alias to stand
  // for the whole row: "UPDATE t AS v SET v = ... WHERE v = ..." binds
  // the alias to that column. Rewritten targets/expressions below.
  std::string value_table_alias = update.Alias();
  if (!value_table_alias.empty() && schema.ColumnCount() == 1) {
    bool alias_is_column = false;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name,
                           value_table_alias)) {
        alias_is_column = true;
      }
    }
    if (alias_is_column) {
      value_table_alias.clear();
    }
  } else {
    value_table_alias.clear();
  }
  std::vector<std::pair<ColumnName, Expression>> set_clause =
      update.SetClause();
  Expression where_clause = update.WhereClause();
  if (!value_table_alias.empty()) {
    const ColumnName only_column(update.TableName(),
                                 schema.GetColumn(0).Name().name);
    auto matches_alias = [&](const ColumnName& name) {
      return (name.schema.empty() ||
              IdentifierEquals(name.schema, value_table_alias)) &&
             IdentifierEquals(name.name, value_table_alias);
    };
    std::function<Expression(const Expression&)> bind_alias =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& name = expr->AsColumnValue().GetColumnName();
        if (matches_alias(name)) {
          return ColumnValueExp(only_column);
        }
        if (!name.schema.empty() &&
            IdentifierEquals(name.schema, value_table_alias)) {
          return ColumnValueExp(ColumnName(update.TableName(), name.name));
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = bind_alias(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    for (auto& [target, expression] : set_clause) {
      if (matches_alias(target)) {
        target = ColumnName(target.schema, only_column.name);
      }
      if (expression) {
        expression = bind_alias(expression);
      }
    }
    if (where_clause) {
      where_clause = bind_alias(where_clause);
    }
  }
  // Multi-column tables bind alias-qualified predicate references
  // ("UPDATE t AS x ... WHERE x.b = 1") by dropping the alias: it names the
  // scanned table, so the reference is the unqualified column, or a dotted
  // STRUCT field read (first path component promoted) that the
  // bind_struct_fields pass below rewrites.
  if (where_clause && schema.ColumnCount() > 1) {
    const std::string& update_alias = update.Alias();
    if (!update_alias.empty()) {
      std::function<Expression(const Expression&)> bind_update_alias =
          [&](const Expression& expr) -> Expression {
        if (!expr) {
          return expr;
        }
        if (expr->Type() == TypeTag::kColumnValue) {
          const ColumnName& name = expr->AsColumnValue().GetColumnName();
          if (!name.schema.empty() &&
              IdentifierEquals(name.schema, update_alias)) {
            const size_t dot = name.name.find('.');
            if (dot == std::string::npos) {
              return ColumnValueExp(ColumnName(std::string(), name.name));
            }
            return ColumnValueExp(ColumnName(name.name.substr(0, dot),
                                             name.name.substr(dot + 1)));
          }
          return expr;
        }
        std::vector<Expression> children = ExpressionChildren(expr);
        bool changed = false;
        for (Expression& child : children) {
          Expression mapped = bind_update_alias(child);
          changed |= child->ToString() != mapped->ToString();
          child = std::move(mapped);
        }
        return changed ? WithExpressionChildren(expr, std::move(children))
                       : expr;
      };
      where_clause = bind_update_alias(where_clause);
      // SET value expressions may reference the alias as well
      // ("SET x.a = x.b + 1"); rewrite them with the same binding.
      for (auto& [target, expression] : set_clause) {
        expression = bind_update_alias(expression);
      }
    }
  }
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && !update.HasAssert()) {
    SqlLiteralSlots literal_slots;
    literal_slots.parameters = &plan_cache_parameters_;
    std::vector<Expression> slotted_sets;
    slotted_sets.reserve(set_clause.size());
    for (const auto& clause : set_clause) {
      slotted_sets.push_back(literal_slots.Apply(clause.second));
    }
    const Expression slotted_where = literal_slots.Apply(where_clause);
    if (literal_slots.Complete()) {
      for (size_t i = 0; i < set_clause.size(); ++i) {
        set_clause[i].second = std::move(slotted_sets[i]);
      }
      where_clause = slotted_where;
    }
  }
  output.reserve(schema.ColumnCount());
  auto column_index = [&](std::string_view name) -> int {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
        return static_cast<int>(i);
      }
    }
    return -1;
  };
  // WHERE predicates may reference struct fields through dotted paths;
  // rewrite those references into get_field(column, "field.path") when
  // the path prefix names a column rather than a relation.  Single-column
  // (value / proto) tables additionally bind unresolved bare names to
  // field reads of that column.
  const bool single_column_table = schema.ColumnCount() == 1;
  if (where_clause) {
    std::function<Expression(const Expression&)> bind_struct_fields =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& name = expr->AsColumnValue().GetColumnName();
        if (!name.schema.empty() && name.schema != update.TableName()) {
          const int base_column = column_index(name.schema);
          if (base_column >= 0 && !name.name.empty() && name.name != "*") {
            return FunctionCallExp(
                "__get_field_safe",
                {ColumnValueExp(ColumnName(
                     update.TableName(),
                     schema.GetColumn(static_cast<size_t>(base_column))
                         .Name()
                         .name)),
                 ConstantValueExp(Value(std::string(name.name)))});
          }
        }
        if (single_column_table && name.schema.empty() && !name.name.empty() &&
            name.name != "*" &&
            !IdentifierEquals(name.name, schema.GetColumn(0).Name().name)) {
          return FunctionCallExp(
              "__get_field_safe",
              {ColumnValueExp(ColumnName(update.TableName(),
                                         schema.GetColumn(0).Name().name)),
               ConstantValueExp(Value(std::string(name.name)))});
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = bind_struct_fields(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    where_clause = bind_struct_fields(where_clause);
  }
  // SET targets may be qualified ("UPDATE t SET t.a = ..."); match the
  // full ColumnName instead of the bare name so qualified assignments are
  // not silently ignored.
  std::vector<bool> applied(set_clause.size(), false);
  // Unmatched targets on single-column (proto) tables address fields of
  // that column's TEXT payload ("SET int64_key_1 = 100").
  std::vector<std::pair<std::string, const Expression*>> proto_sets;
  proto_sets.reserve(applied.size());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& column = schema.GetColumn(i);
    Expression expression =
        ColumnValueExp(ColumnName(update.TableName(), column.Name().name));
    for (size_t j = 0; j < set_clause.size(); ++j) {
      const ColumnName& target = set_clause[j].first;
      if ((target.name == column.Name().name ||
           IdentifierEquals(target.name, column.Name().name)) &&
          (target.schema.empty() || target.schema == update.TableName())) {
        expression = set_clause[j].second;
        // Narrow/unsigned integers, FLOAT32, NUMERIC/BIGNUMERIC, and
        // parameterized STRING(N)/BYTES(N) columns re-validate and coerce the
        // assigned value through a CAST to the declared type.
        if (column.NeedsWriteValidation()) {
          expression = std::make_shared<CastExpression>(
              std::move(expression), column.CastTargetTypeName(), false);
        }
        applied[j] = true;
        break;
      }
    }
    output.emplace_back(column.Name().name, std::move(expression));
  }
  // A bare name that matches a schema column (case-insensitively). Used by
  // the residual check below to tell a duplicate assignment from a typo.
  const auto find_column = [&schema](const std::string& name) -> int {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
        return static_cast<int>(i);
      }
    }
    return -1;
  };
  for (size_t j = 0; j < applied.size(); ++j) {
    if (applied[j]) {
      continue;
    }
    const ColumnName& target = set_clause[j].first;
    const bool plain_or_local =
        target.schema.empty() || target.schema == update.TableName();
    // The column loop above adopts one SET entry per column (it stops at the
    // first match), so a second assignment to the same column lands here
    // unconsumed. Naming a REAL column that way is a duplicate target, not a
    // missing one: reporting "target not found: a" for an existing column is
    // a second-order lie, and on a single-column table it falls through to
    // the proto path and blames the TEXT payload instead. Say what happened
    // (SQLSTATE 42701 territory) with the matching status code.
    if (plain_or_local && !target.name.empty() && target.name != "*" &&
        find_column(target.name) >= 0) {
      const std::string shown =
          target.schema.empty() ? target.name : target.ToString();
      last_error_ = "UPDATE SET target appears more than once: " + shown;
      return Status::kInvalidArgument;
    }
    if (single_column_table && plain_or_local && !target.name.empty() &&
        target.name != "*") {
      std::string path = target.name;
      if (!target.schema.empty()) {
        path = target.schema + "." + target.name;
      }
      proto_sets.emplace_back(std::move(path), &set_clause[j].second);
      applied[j] = true;
      continue;
    }
    last_error_ =
        "UPDATE SET target not found: " +
        (set_clause[j].first.schema.empty() ? set_clause[j].first.name
                                            : set_clause[j].first.ToString());
    return Status::kNotExists;
  }
  if (!proto_sets.empty()) {
    // Wrap the column read with chained __proto_set calls so each field
    // assignment applies to the payload produced by the previous one.
    for (auto& entry : output) {
      if (!IdentifierEquals(entry.name, schema.GetColumn(0).Name().name)) {
        continue;
      }
      Expression current = std::move(entry.expression);
      for (const auto& [path, value_expr] : proto_sets) {
        current = FunctionCallExp(
            "__proto_set",
            {std::move(current), ConstantValueExp(Value(std::string(path))),
             *value_expr});
      }
      entry.expression = std::move(current);
    }
  }
  Expression decorated_where = where_clause;
  if (decorated_where) {
    ASSIGN_OR_RETURN(Expression, folded_where,
                     DecorateDmlWhere(ctx, decorated_where));
    decorated_where = std::move(folded_where);
  }
  bool has_remaining_subquery =
      ExprContainsQuery(decorated_where) &&
      !CanDecorrelateWhereClause(decorated_where, {update.TableName()});
  if (!has_remaining_subquery) {
    for (const NamedExpression& entry : output) {
      if (ExprContainsQuery(entry.expression)) {
        has_remaining_subquery = true;
        break;
      }
    }
  }
  // Compliance primary-key mode: UPDATEs assigning the first column must
  // keep the emulated key unique and duplicate-free.
  bool update_touches_primary_key = false;
  if (CompliancePrimaryKeyMode()) {
    for (const auto& [target, expression] : update.SetClause()) {
      if (schema.Offset(ColumnName(target.name)) == 0) {
        update_touches_primary_key = true;
        break;
      }
    }
  }
  ASSIGN_OR_RETURN(std::vector<ForeignKeyCheck>, fk_checks,
                   (ResolveForeignKeyChecks(ctx, *table)));
  ASSIGN_OR_RETURN(std::vector<ReferencedByCheck>, ref_checks,
                   (ResolveReferencedByChecks(database_, ctx, *table)));
  if (has_remaining_subquery) {
    Executor source_exec(std::make_shared<RelationalDmlSourceExecutor>(
        ctx, table, update.Alias(), std::move(decorated_where),
        std::move(output), /*wait_for_write_intent=*/true));
    return Executor(std::make_shared<Update>(
        ctx.txn_, table.get(), std::move(source_exec),
        update.AssertRowsModified(), update_touches_primary_key,
        std::move(fk_checks), std::move(ref_checks)));
  }
  QueryData query;
  query.from_ = {update.TableName()};
  query.where_ =
      decorated_where ? decorated_where : ConstantValueExp(Value(true));
  query.select_ = std::move(output);
  query.require_row_position_ = true;
  if (const Status rewrite_st = query.Rewrite(ctx);
      rewrite_st != Status::kSuccess) {
    if (rewrite_st == Status::kNotExists && rewrite_st.GetMessage().empty()) {
      last_error_ = "column not found";
    }
    return rewrite_st;
  }
  ASSIGN_OR_RETURN(Plan, plan, Optimizer::Optimize(query, ctx));
  std::vector<Expression> parameter_slots;
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !update.HasAssert() && !CompliancePrimaryKeyMode()) {
    parameter_slots = InstallPlanSlots(plan, plan_cache_parameters_);
  }
  CompiledPlanPtr cached_plan;
  if (!update.HasAssert() && !dml_fold_applied_ &&
      !CompliancePrimaryKeyMode() && database_->SchemaEpoch() == fill_epoch) {
    // Bug 57: a prepare-time subquery fold bakes the inner rows' values
    // into the plan; re-preparing the same text after those rows change
    // must not reuse the specialized plan.
    cached_plan = RememberSpecializedPlan(
        plan_cache_fingerprint_, fill_epoch, plan_cache_parameters_,
        CompiledPlan::Kind::kUpdate, plan, table, database_, ctx,
        std::move(parameter_slots));
  }
  Executor executor(std::make_shared<Update>(
      ctx.txn_, table.get(), plan->EmitExecutor(ctx),
      update.AssertRowsModified(), update_touches_primary_key,
      std::move(fk_checks), std::move(ref_checks)));
  if (cached_plan != nullptr) {
    executor = RetainCompiledPlan(std::move(executor), cached_plan);
  }
  return executor;
}

StatusOr<Executor> SqlEngine::ExecuteDelete(TransactionContext& ctx,
                                            const DeleteStatement& remove) {
  const uint64_t fill_epoch = database_->SchemaEpoch();
  StatusOr<std::shared_ptr<Table>> table_or = ctx.GetTable(remove.TableName());
  if (!table_or.HasValue()) {
    if (table_or.GetStatus() == Status::kNotExists) {
      last_error_ = "table " + remove.TableName() + " not found";
    }
    return table_or.GetStatus();
  }
  std::shared_ptr<Table> table = table_or.MoveValue();
  last_dml_table_ = remove.TableName();
  std::vector<NamedExpression> output;
  const Schema& schema = table->GetSchema();
  output.reserve(schema.ColumnCount());
  // Value tables: bind a FROM alias standing for the whole row to the
  // single physical column ("DELETE t AS v WHERE v = ...").
  Expression where_clause = remove.WhereClause();
  const std::string& delete_alias = remove.Alias();
  if (!delete_alias.empty() && schema.ColumnCount() == 1 &&
      !IdentifierEquals(schema.GetColumn(0).Name().name, delete_alias)) {
    const ColumnName only_column(remove.TableName(),
                                 schema.GetColumn(0).Name().name);
    std::function<Expression(const Expression&)> bind_alias =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& name = expr->AsColumnValue().GetColumnName();
        if ((name.schema.empty() ||
             IdentifierEquals(name.schema, delete_alias)) &&
            IdentifierEquals(name.name, delete_alias)) {
          return ColumnValueExp(only_column);
        }
        if (!name.schema.empty() &&
            IdentifierEquals(name.schema, delete_alias)) {
          return ColumnValueExp(ColumnName(remove.TableName(), name.name));
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = bind_alias(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    where_clause = bind_alias(where_clause);
  } else if (where_clause && !delete_alias.empty() &&
             schema.ColumnCount() > 1) {
    // Multi-column tables bind alias-qualified predicate references
    // ("DELETE FROM t AS v WHERE v.c2 = 3") by dropping the alias, mirroring
    // ExecuteUpdate's bind_update_alias pass.
    std::function<Expression(const Expression&)> bind_delete_alias =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& name = expr->AsColumnValue().GetColumnName();
        if (!name.schema.empty() &&
            IdentifierEquals(name.schema, delete_alias)) {
          const size_t dot = name.name.find('.');
          if (dot == std::string::npos) {
            return ColumnValueExp(ColumnName(std::string(), name.name));
          }
          return ColumnValueExp(
              ColumnName(name.name.substr(0, dot), name.name.substr(dot + 1)));
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = bind_delete_alias(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    where_clause = bind_delete_alias(where_clause);
  }
  // Single-column (proto) value tables: unresolved bare names in the
  // predicate address fields of the only column's TEXT payload.
  if (where_clause && schema.ColumnCount() == 1 &&
      !IdentifierEquals(schema.GetColumn(0).Name().name, delete_alias)) {
    const ColumnName only_column(remove.TableName(),
                                 schema.GetColumn(0).Name().name);
    std::function<Expression(const Expression&)> bind_proto_fields =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& name = expr->AsColumnValue().GetColumnName();
        if (name.schema.empty() && !name.name.empty() && name.name != "*" &&
            !IdentifierEquals(name.name, schema.GetColumn(0).Name().name)) {
          return FunctionCallExp(
              "__get_field_safe",
              {ColumnValueExp(only_column),
               ConstantValueExp(Value(std::string(name.name)))});
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = bind_proto_fields(child);
        changed |= child->ToString() != mapped->ToString();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    where_clause = bind_proto_fields(where_clause);
  }
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && !remove.HasAssert()) {
    SqlLiteralSlots literal_slots;
    literal_slots.parameters = &plan_cache_parameters_;
    const Expression slotted_where = literal_slots.Apply(where_clause);
    if (literal_slots.Complete()) {
      where_clause = slotted_where;
    }
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    output.emplace_back(
        ColumnName(remove.TableName(), schema.GetColumn(i).Name().name));
  }
  QueryData query;
  query.from_ = {remove.TableName()};
  query.where_ = where_clause ? where_clause : ConstantValueExp(Value(true));
  query.select_ = std::move(output);
  query.require_row_position_ = true;
  query.wait_for_write_intent_ = false;
  // ... and FALSE stays FALSE, deliberately. The scan holds the index
  // read guard (the structural-mutation gate) for its whole duration;
  // with a blocking wait, a delivery-style DELETE that races another
  // writer parks INSIDE the guard for as long as the holder needs to
  // finish its remaining statements -- which stalls every concurrent
  // index split behind the gate, stretches those transactions' own row
  // intents, and cascades into escape-hatch timeouts on unrelated hot
  // rows (measured on TPC-C W=1: the engine collapsed to ~12 tps with
  // 5 s wait-limit aborts everywhere). The try-lock policy converts the
  // overlap into an immediate statement-level conflict: the executor
  // unwinds, releases the guard and its intents at once, and the caller
  // retries. UPDATE keeps the waiting default because its conflicts
  // land on short-lived holders (single-row district/customer
  // updates), not on multi-statement delivery transactions.
  Expression decorated_where = where_clause;
  if (decorated_where) {
    ASSIGN_OR_RETURN(Expression, folded_where,
                     DecorateDmlWhere(ctx, decorated_where));
    decorated_where = std::move(folded_where);
  }
  ASSIGN_OR_RETURN(std::vector<ReferencedByCheck>, ref_checks,
                   (ResolveReferencedByChecks(database_, ctx, *table)));
  if (ExprContainsQuery(decorated_where) &&
      !CanDecorrelateWhereClause(decorated_where, {remove.TableName()})) {
    Executor source_exec(std::make_shared<RelationalDmlSourceExecutor>(
        ctx, table, remove.Alias(), std::move(decorated_where),
        std::vector<NamedExpression>{}, /*wait_for_write_intent=*/false));
    return Executor(std::make_shared<DeleteExecutor>(
        ctx.txn_, *table, std::move(source_exec), remove.AssertRowsModified(),
        std::move(ref_checks)));
  }
  query.where_ =
      decorated_where ? decorated_where : ConstantValueExp(Value(true));
  if (const Status rewrite_st = query.Rewrite(ctx);
      rewrite_st != Status::kSuccess) {
    if (rewrite_st == Status::kNotExists && rewrite_st.GetMessage().empty()) {
      last_error_ = "column not found";
    }
    return rewrite_st;
  }
  ASSIGN_OR_RETURN(Plan, plan, Optimizer::Optimize(query, ctx));
  std::vector<Expression> parameter_slots;
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !remove.HasAssert()) {
    parameter_slots = InstallPlanSlots(plan, plan_cache_parameters_);
  }
  CompiledPlanPtr cached_plan;
  if (!remove.HasAssert() && !dml_fold_applied_ &&
      database_->SchemaEpoch() == fill_epoch) {
    cached_plan = RememberSpecializedPlan(
        plan_cache_fingerprint_, fill_epoch, plan_cache_parameters_,
        CompiledPlan::Kind::kDelete, plan, table, database_, ctx,
        std::move(parameter_slots));
  }
  Executor executor(std::make_shared<DeleteExecutor>(
      ctx.txn_, *table, plan->EmitExecutor(ctx), remove.AssertRowsModified(),
      std::move(ref_checks)));
  if (cached_plan != nullptr) {
    executor = RetainCompiledPlan(std::move(executor), cached_plan);
  }
  return executor;
}

namespace {

Status CheckNoDependentViewsForDrop(Database& database, TransactionContext& ctx,
                                    std::string_view object_kind,
                                    std::string_view display_name,
                                    std::string_view canonical_lower,
                                    std::string* last_error) {
  if (const auto* views = FindViewRegistry(); views != nullptr) {
    for (const auto& [view_name, def] : *views) {
      if (def.is_temp && def.query != nullptr &&
          ast_visitor_detail::AstReferencesTable(*def.query, canonical_lower)) {
        *last_error = "cannot drop " + std::string(object_kind) + " " +
                      std::string(display_name) + " because view " + view_name +
                      " references it";
        return StatusError(StatusCode::kConflicts, *last_error);
      }
    }
  }
  ASSIGN_OR_RETURN(std::vector<std::string>, view_names,
                   database.ListViewDefinitions(ctx));
  for (const std::string& view_name : view_names) {
    const StatusOr<std::string> def =
        database.GetViewDefinition(ctx, view_name);
    if (def.GetStatus() == Status::kNotExists) {
      continue;
    }
    if (!def.HasValue()) {
      return def.GetStatus();
    }
    const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(def.Value());
    if (!parsed.ok) {
      *last_error = "cannot verify view dependencies for " + view_name + ": " +
                    parsed.error;
      return StatusError(StatusCode::kRuntimeError, *last_error);
    }
    const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
        GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue() || ast.Value() == nullptr) {
      *last_error = "cannot parse AST for view " + view_name + ": " +
                    (ast.HasValue() ? std::string("empty AST")
                                    : ast.GetStatus().GetMessage());
      return StatusError(
          ast.HasValue() ? StatusCode::kCorrupt : ast.GetStatus().GetCode(),
          *last_error);
    }
    const GoogleSqlAstNode* query_node = ast.Value()->Child("Query");
    if (query_node != nullptr &&
        ast_visitor_detail::AstReferencesTable(*query_node, canonical_lower)) {
      *last_error = "cannot drop " + std::string(object_kind) + " " +
                    std::string(display_name) + " because view " + view_name +
                    " references it";
      return StatusError(StatusCode::kConflicts, *last_error);
    }
  }
  return Status::kSuccess;
}

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteDropTable(TransactionContext& ctx,
                                               const DropTableStatement& drop) {
  last_dml_table_ = drop.TableName();
  const uint64_t db_id = database_->CatalogInstanceId();
  const std::string logical_lower = AsciiToLower(drop.TableName());
  const std::optional<std::string> temp_phys =
      ResolveSessionTempTable(db_id, drop.TableName());
  if (temp_phys.has_value()) {
    if (const auto* views = FindViewRegistry(); views != nullptr) {
      for (const auto& [view_name, def] : *views) {
        if (def.is_temp && def.query != nullptr &&
            ast_visitor_detail::AstReferencesTable(*def.query, logical_lower)) {
          last_error_ = "cannot drop table " + drop.TableName() +
                        " because view " + view_name + " references it";
          return StatusError(StatusCode::kConflicts, last_error_);
        }
      }
    }
    RETURN_IF_FAIL(database_->DropTable(ctx, *temp_phys));
    UnregisterProtoValueTable(db_id, *temp_phys);
    RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, logical_lower,
                             temp_phys);
    EraseSessionTempTable(db_id, logical_lower);
    ctx.EraseCachedRelation(drop.TableName());
    ctx.EraseCachedRelation(*temp_phys);
    return Executor(std::make_shared<ConstantExecutor>(
        Row({Value("DROP TABLE"), Value(0)})));
  }
  const StatusOr<Table> existing_table =
      database_->GetTable(ctx, drop.TableName());
  if (!existing_table.HasValue()) {
    if (drop.IfExists() && existing_table.GetStatus() == Status::kNotExists) {
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("DROP TABLE"), Value(0)})));
    }
    if (existing_table.GetStatus() == Status::kNotExists) {
      last_error_ = "table " + drop.TableName() + " not found";
      return StatusError(StatusCode::kNotExists, last_error_);
    }
    return existing_table.GetStatus();
  }
  const std::string canonical_lower =
      AsciiToLower(existing_table.Value().GetSchema().Name());
  RETURN_IF_FAIL(CheckNoDependentViewsForDrop(*database_, ctx, "table",
                                              drop.TableName(), canonical_lower,
                                              &last_error_));
  Status drop_status = database_->DropTable(ctx, drop.TableName());
  if (drop_status == Status::kSuccess) {
    UnregisterProtoValueTable(db_id, drop.TableName());
    UnregisterProtoValueTable(db_id, canonical_lower);
  }
  if (drop.IfExists() && drop_status == Status::kNotExists) {
    drop_status = Status::kSuccess;
  }
  RETURN_IF_FAIL(drop_status);
  // A materialized view is a physical table plus a defining-text record.
  // DROP TABLE must clear both, otherwise the stale definition makes a later
  // CREATE MATERIALIZED VIEW of the same name fail as "already exists" while
  // DROP MATERIALIZED VIEW fails as "does not exist".
  RETURN_IF_FAIL(
      database_->DeleteMaterializedViewDefinition(ctx, drop.TableName()));
  ctx.EraseCachedRelation(drop.TableName());
  return Executor(
      std::make_shared<ConstantExecutor>(Row({Value("DROP TABLE"), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteCreateMaterializedView(
    TransactionContext& ctx, const CreateMaterializedViewStatement& create) {
  last_dml_table_ = create.ViewName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  const bool view_exists =
      database_->GetTable(ctx, create.ViewName()).HasValue();
  if (view_exists ||
      database_->GetMaterializedViewDefinition(ctx, create.ViewName())
          .HasValue() ||
      database_->GetViewDefinition(ctx, create.ViewName()).HasValue()) {
    if (create.IfNotExists()) {
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("CREATE MATERIALIZED VIEW"), Value(0)})));
    }
    last_error_ = "materialized view " + create.ViewName() + " already exists";
    return Status::kAlreadyExists;
  }
  // Validate the defining query independently of row materialization: on an
  // empty base table, relational_detail::ExecuteQuery does not evaluate
  // projection expressions per row and would otherwise accept unknown columns.
  if (!create.QueryText().empty()) {
    SqlEngine validator(*database_);
    StatusOr<Executor> validated =
        validator.PrepareImpl(ctx, create.QueryText(), /*begin_timer=*/false);
    if (!validated.HasValue()) {
      last_error_ = validator.LastError();
      if (last_error_.empty()) {
        last_error_ = std::string(validated.GetStatus().GetMessage());
      }
      return validated.GetStatus();
    }
  }
  // Materialize through the relational engine so the star-expanded
  // output schema is available (same contract as CREATE TABLE AS SELECT).
  StatusOr<relational_detail::Relation> materialized_query =
      relational_detail::ExecuteQuery(ctx, *create.Query(), nullptr, {});
  if (!materialized_query.HasValue()) {
    return MaterializeFailure(materialized_query.GetStatus(), &last_error_);
  }
  relational_detail::Relation materialized = materialized_query.MoveValue();
  std::vector<Row> rows;
  RETURN_IF_FAIL(materialized.ForEachRow(
      [&rows](const Row& row) { rows.push_back(row); }));
  std::vector<Column> columns;
  columns.reserve(materialized.schema.ColumnCount());
  std::unordered_set<std::string> seen_cols;
  for (size_t i = 0; i < materialized.schema.ColumnCount(); ++i) {
    const Column& schema_column = materialized.schema.GetColumn(i);
    std::string col_name = schema_column.Name().name;
    if (col_name.empty() || col_name == "*") {
      col_name = "col_" + std::to_string(i);
    }
    if (!seen_cols.insert(AsciiToLower(col_name)).second) {
      last_error_ = "duplicate column name: " + col_name;
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    ValueType vtype = schema_column.Type();
    if (vtype == ValueType::kNull) {
      vtype = ValueType::kVarChar;
      for (const auto& row : rows) {
        if (i < row.Count() && !row[i].IsNull() &&
            row[i].type != ValueType::kNull) {
          vtype = row[i].type;
          break;
        }
      }
    } else if (vtype == ValueType::kDouble) {
      bool saw_numeric = false;
      bool saw_double = false;
      for (const auto& row : rows) {
        if (i < row.Count() && !row[i].IsNull()) {
          if (row[i].type == ValueType::kNumeric) {
            saw_numeric = true;
          } else if (row[i].type == ValueType::kDouble) {
            saw_double = true;
          }
        }
      }
      if (saw_numeric && !saw_double) {
        vtype = ValueType::kNumeric;
      }
    }
    columns.emplace_back(col_name, vtype, Constraint());
    CopyDerivedColumnAttributes(schema_column, rows, i, &columns.back());
  }
  ASSIGN_OR_RETURN(Table, table,
                   database_->CreateTable(
                       ctx, Schema(create.ViewName(), std::move(columns))));
  for (auto& row : rows) {
    for (size_t i = 0; i < row.Count() && i < table.GetSchema().ColumnCount();
         ++i) {
      RETURN_IF_FAIL(
          table.GetSchema().GetColumn(i).ValidateAndCoerceValue(&row[i]));
    }
    RETURN_IF_FAIL(table.Insert(ctx.txn_, row).GetStatus());
  }
  // Persist the defining text last: a CREATE that failed midway leaves
  // no definition behind, so the name stays creatable.
  RETURN_IF_FAIL(database_->PutMaterializedViewDefinition(
      ctx, create.ViewName(), create.QueryText()));
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("CREATE MATERIALIZED VIEW"),
           Value(static_cast<int64_t>(rows.size()))})));
}

StatusOr<Executor> SqlEngine::ExecuteDropMaterializedView(
    TransactionContext& ctx, const DropMaterializedViewStatement& drop) {
  last_dml_table_ = drop.ViewName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  StatusOr<std::string> definition =
      database_->GetMaterializedViewDefinition(ctx, drop.ViewName());
  if (!definition.HasValue()) {
    if (drop.IfExists() && definition.GetStatus() == Status::kNotExists) {
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("DROP MATERIALIZED VIEW"), Value(0)})));
    }
    // Preserve a real catalog failure (kCorrupt/kIOError/kConflicts) instead
    // of rewriting it into a misleading "does not exist".
    last_error_ = std::string(definition.GetStatus().GetMessage());
    return definition.GetStatus();
  }
  const StatusOr<Table> backing_table =
      database_->GetTable(ctx, drop.ViewName());
  const std::string canonical_lower =
      backing_table.HasValue()
          ? AsciiToLower(backing_table.Value().GetSchema().Name())
          : AsciiToLower(drop.ViewName());
  RETURN_IF_FAIL(CheckNoDependentViewsForDrop(
      *database_, ctx, "materialized view", drop.ViewName(), canonical_lower,
      &last_error_));
  RETURN_IF_FAIL(database_->DropTable(ctx, drop.ViewName()));
  RETURN_IF_FAIL(
      database_->DeleteMaterializedViewDefinition(ctx, drop.ViewName()));
  ctx.EraseCachedRelation(drop.ViewName());
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("DROP MATERIALIZED VIEW"), Value(0)})));
}

namespace {

UndoHookRegistry& SharedTempViewUndoHooks() {
  static auto* registry = new UndoHookRegistry();
  return *registry;
}

void RegisterTempViewTxnUndo(Database* db, Transaction& txn,
                             const std::string& lowered_name,
                             std::optional<StoredViewDefinition> prev_entry) {
  const uint64_t db_id = db != nullptr ? db->CatalogInstanceId() : 0;
  const uint64_t session_scope = UdfSessionScope();
  const UndoHookRegistry::TxnKey txn_key{.db_id = db_id, .txn_id = txn.ID()};
  const UndoHookRegistry::EntryKey entry_key{.session_scope = session_scope,
                                             .logical_name = lowered_name};

  class TempViewTxnUndoHook final : public TransactionFinishHook {
   public:
    TempViewTxnUndoHook(Database* db_in, uint64_t db_id_in, txn_id_t txn_id_in,
                        uint64_t session_scope_in, std::string key,
                        std::optional<StoredViewDefinition> orig)
        : db_(db_in),
          db_alive_(db_in != nullptr ? db_in->AliveToken()
                                     : std::weak_ptr<const uint8_t>{}),
          db_id_(db_id_in),
          txn_id_(txn_id_in),
          session_scope_(session_scope_in),
          key_(std::move(key)),
          orig_(std::move(orig)) {}
    void OnTransactionFinished(TransactionStatus status) noexcept override {
      try {
        if (status == TransactionStatus::kAborted) {
          struct ScopeGuard {
            uint64_t saved;
            explicit ScopeGuard(uint64_t target) : saved(UdfSessionScope()) {
              SetUdfSessionScope(target);
            }
            ScopeGuard(const ScopeGuard&) = delete;
            ScopeGuard& operator=(const ScopeGuard&) = delete;
            ScopeGuard(ScopeGuard&&) = delete;
            ScopeGuard& operator=(ScopeGuard&&) = delete;
            ~ScopeGuard() { SetUdfSessionScope(saved); }
          } scope_guard(session_scope_);
          if (orig_.has_value()) {
            ViewRegistry()[key_] = *orig_;
          } else if (FindViewRegistry() != nullptr) {
            ViewRegistry().erase(key_);
            EraseViewRegistryIfEmpty();
          }
          if (db_ != nullptr && !db_alive_.expired()) {
            db_->BumpSchemaEpoch();
          }
        }
      } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
      }
      try {
        EraseUndoHookEntry(SharedTempViewUndoHooks(), db_id_, txn_id_,
                           session_scope_, key_, this);
      } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
      }
    }

   private:
    Database* db_;
    std::weak_ptr<const uint8_t> db_alive_;
    uint64_t db_id_;
    txn_id_t txn_id_;
    uint64_t session_scope_;
    std::string key_;
    std::optional<StoredViewDefinition> orig_;
  };

  std::shared_ptr<TempViewTxnUndoHook> hook;
  {
    auto& registry = SharedTempViewUndoHooks();
    std::scoped_lock lk(registry.mu);
    auto& per_txn = registry.by_txn[txn_key];
    if (const auto it = per_txn.find(entry_key); it != per_txn.end()) {
      if (!it->second.expired()) {
        return;
      }
      per_txn.erase(it);
    }
    hook = std::make_shared<TempViewTxnUndoHook>(db, db_id, txn.ID(),
                                                 session_scope, lowered_name,
                                                 std::move(prev_entry));
    per_txn.emplace(entry_key, hook);
    PruneExpiredUndoHooksLocked(registry);
  }
  txn.AddFinishHook(std::move(hook));
}

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteCreateView(
    TransactionContext& ctx, const CreateViewStatement& create) {
  last_dml_table_ = create.ViewName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  // IF NOT EXISTS is a no-op when the name is already taken (mirroring
  // CREATE TABLE IF NOT EXISTS and the parser's is_if_not_exists flag).
  if (create.IfNotExists()) {
    if (database_->GetTable(ctx, create.ViewName()).HasValue() ||
        database_->GetViewDefinition(ctx, create.ViewName()).HasValue() ||
        database_->GetMaterializedViewDefinition(ctx, create.ViewName())
            .HasValue()) {
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("CREATE VIEW"), Value(0)})));
    }
  }
  // Validate the body BEFORE persisting it: a parser failure or a body with
  // no Query node must not leave a name occupied in the catalog with no AST
  // registered (DDL must be all-or-nothing).
  const GoogleSqlParseResult parsed_view =
      GoogleSqlFrontend::Parse(create.QueryText());
  if (!parsed_view.ok) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "CREATE VIEW: cannot parse query body: " + parsed_view.error);
  }
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> view_ast =
      GoogleSqlAstParser::Parse(parsed_view.ast);
  if (!view_ast.HasValue() || view_ast.Value() == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CREATE VIEW: invalid query body AST");
  }
  const GoogleSqlAstNode* query_node = view_ast.Value()->Child("Query");
  if (query_node == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CREATE VIEW: query body has no Query node");
  }
  // Issue 2553: SQL UDFs/TVFs exist only in the defining thread's registry
  // and are scoped to that session, but the view definition is cataloged and
  // re-expanded for every reader.  Capturing one leaves a permanently
  // unreadable view for every other session (and for read-worker offloads):
  // reject the capture at creation time instead.  CREATE TEMP VIEW is
  // exempt -- a TEMP view is a session object, exactly like the UDF it may
  // capture.
  if (!create.IsTemp()) {
    if (std::optional<std::string> capture =
            ast_visitor_detail::FirstSessionLocalUdfReference(*query_node);
        capture.has_value()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "CREATE VIEW: function " + *capture +
              " is a session-local SQL UDF; a persistent view cannot "
              "reference it");
    }
    if (std::optional<std::string> temp_view =
            ast_visitor_detail::FirstSessionTempViewReference(*query_node);
        temp_view.has_value()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "CREATE VIEW: view " + *temp_view +
              " is a session-local TEMP view; a persistent view cannot "
              "reference it");
    }
    if (std::optional<std::string> temp_table =
            ast_visitor_detail::FirstSessionTempTableReference(
                *query_node, database_->CatalogInstanceId());
        temp_table.has_value()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "CREATE VIEW: table " + *temp_table +
              " is a session-local TEMP table; a persistent view cannot "
              "reference it");
    }
  }
  // Validate the defining query at creation time (GoogleSQL/PostgreSQL
  // semantics) so missing base tables or unknown columns fail immediately
  // instead of persisting a broken view definition.
  {
    SqlEngine validator(*database_);
    StatusOr<Executor> validated =
        validator.PrepareImpl(ctx, create.QueryText(), /*begin_timer=*/false);
    if (!validated.HasValue()) {
      last_error_ = validator.LastError();
      if (last_error_.empty()) {
        last_error_ = std::string(validated.GetStatus().GetMessage());
      }
      return validated.GetStatus();
    }
  }
  if (!create.IsTemp()) {
    // Check and persist under the catalog lock before publishing the session
    // definition; a conflicting CREATE must not shadow the existing object.
    const Status stored = database_->PutViewDefinition(
        ctx, create.ViewName(), create.QueryText(), create.OrReplace());
    if (stored == Status::kAlreadyExists) {
      last_error_ = "view " + create.ViewName() + " already exists";
    }
    RETURN_IF_FAIL(stored);
    // Preserve session-local TEMP view shadowing (mirrors
    // EnsureViewsRegistered): persisting a same-named catalog view must not
    // clobber the active TEMP entry in this session.
    const std::string lowered_name = AsciiToLower(create.ViewName());
    const auto* registry = FindViewRegistry();
    const bool shadowed_by_temp = registry != nullptr && [&]() {
      const auto existing = registry->find(lowered_name);
      return existing != registry->end() && existing->second.is_temp;
    }();
    if (!shadowed_by_temp) {
      RegisterViewDefinition(create.ViewName(), *query_node,
                             create.QueryText());
    }
    // PutViewDefinition already marked the transaction catalog-dirty so
    // SchemaEpoch() advances atomically on commit (or on abort), not
    // pre-commit.
  } else {
    // CREATE TEMP VIEW is session-scoped only; never persist it into the
    // durable catalog so other sessions and restarts do not see it.
    if (ResolveSessionTempTable(database_->CatalogInstanceId(),
                                create.ViewName())
            .has_value()) {
      if (create.IfNotExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("CREATE VIEW"), Value(0)})));
      }
      last_error_ = "table " + create.ViewName() + " already exists";
      return StatusError(StatusCode::kAlreadyExists, last_error_);
    }
    const std::string lowered_name = AsciiToLower(create.ViewName());
    auto& registry = ViewRegistry();
    std::optional<StoredViewDefinition> prev_entry;
    if (auto it = registry.find(lowered_name); it != registry.end()) {
      if (it->second.is_temp) {
        if (create.IfNotExists()) {
          return Executor(std::make_shared<ConstantExecutor>(
              Row({Value("CREATE VIEW"), Value(0)})));
        }
        if (!create.OrReplace()) {
          last_error_ = "view " + create.ViewName() + " already exists";
          return Status::kAlreadyExists;
        }
      }
      prev_entry = it->second;
    }
    RegisterTempViewTxnUndo(database_, ctx.txn_, lowered_name,
                            std::move(prev_entry));
    RegisterViewDefinition(create.ViewName(), *query_node, create.QueryText(),
                           /*is_temp=*/true);
    // Conservatively bump the shared schema epoch so cached plans/templates
    // that previously bound a shadowed table name re-plan against this TEMP
    // view (trade-off: also invalidates other sessions' plan cache entries).
    database_->BumpSchemaEpoch();
  }
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value("CREATE VIEW"), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteCreateObject(
    TransactionContext& /*ctx*/, const CreateObjectStatement& create) {
  // T2552: run the deferred thread_local registry write (RegisterUdf /
  // session-constant publish) only now, at execute time -- the same
  // contract CREATE VIEW follows.  Rebuilding the ConstantExecutor row
  // from the visitor's result projection keeps the original CREATE's
  // single-cell result (function: unnamed 0; constant: the name row).
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  RETURN_IF_FAIL(create.RunSideEffect());
  // Scalar UDF / constant / TVF bodies are inlined at parse time; bump the
  // schema epoch so cached plans holding an older definition are invalidated.
  database_->BumpSchemaEpoch();
  std::vector<Value> cells;
  result_column_names_.clear();
  for (const NamedExpression& item : create.ResultProjection()) {
    Value cell;
    if (item.expression && item.expression->Type() == TypeTag::kConstantValue) {
      cell = item.expression->AsConstantValue().GetValue();
    }
    result_column_names_.push_back(item.name);
    cells.push_back(std::move(cell));
  }
  return Executor(std::make_shared<ConstantExecutor>(Row(std::move(cells))));
}

StatusOr<Executor> SqlEngine::ExecuteDropView(TransactionContext& ctx,
                                              const DropViewStatement& drop) {
  last_dml_table_ = drop.ViewName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  const std::string dropped_name = AsciiToLower(drop.ViewName());
  auto& registry = ViewRegistry();
  if (auto it = registry.find(dropped_name);
      it != registry.end() && it->second.is_temp) {
    StoredViewDefinition prev_entry = it->second;
    RegisterTempViewTxnUndo(database_, ctx.txn_, dropped_name,
                            std::move(prev_entry));
    registry.erase(it);
    database_->BumpSchemaEpoch();
    return Executor(std::make_shared<ConstantExecutor>(
        Row({Value("DROP VIEW"), Value(0)})));
  }
  StatusOr<std::string> definition =
      database_->GetViewDefinition(ctx, drop.ViewName());
  if (!definition.HasValue()) {
    if (definition.GetStatus() == Status::kNotExists) {
      if (drop.IfExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("DROP VIEW"), Value(0)})));
      }
      last_error_ = "view " + drop.ViewName() + " does not exist";
      return Status::kNotExists;
    }
    // Preserve a real catalog failure (kCorrupt/kIOError/kConflicts) instead
    // of rewriting it into a misleading "does not exist".
    last_error_ = std::string(definition.GetStatus().GetMessage());
    return definition.GetStatus();
  }
  RETURN_IF_FAIL(database_->DeleteViewDefinition(ctx, drop.ViewName()));
  registry.erase(dropped_name);
  // DeleteViewDefinition already marked the transaction catalog-dirty so
  // SchemaEpoch() advances atomically on commit (or on abort), not pre-commit.
  return Executor(
      std::make_shared<ConstantExecutor>(Row({Value("DROP VIEW"), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteCreateIndex(
    TransactionContext& ctx, const CreateIndexStatement& create) {
  last_dml_table_ = create.TableName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  StatusOr<std::shared_ptr<Table>> table_or = ctx.GetTable(create.TableName());
  if (!table_or.HasValue()) {
    last_error_ = table_or.GetStatus().GetMessage();
    if (last_error_.empty() && table_or.GetStatus() == Status::kNotExists) {
      last_error_ = "table " + create.TableName() + " not found";
    }
    return table_or.GetStatus();
  }
  std::shared_ptr<Table> table = table_or.MoveValue();
  const std::string lowered_index_name = AsciiToLower(create.Name());
  const auto name_taken = [&] {
    for (size_t i = 0; i < table->IndexCount(); ++i) {
      if (AsciiToLower(table->GetIndex(i).sc_.name_) == lowered_index_name) {
        return true;
      }
    }
    for (size_t i = 0; i < table->SearchIndexCount(); ++i) {
      if (AsciiToLower(table->GetSearchIndex(i).sc_.name_) ==
          lowered_index_name) {
        return true;
      }
    }
    for (size_t i = 0; i < table->VectorIndexCount(); ++i) {
      if (AsciiToLower(table->GetVectorIndex(i).sc.name_) ==
          lowered_index_name) {
        return true;
      }
    }
    return false;
  };
  const std::string_view tag = create.Vector()   ? "CREATE VECTOR INDEX"
                               : create.Search() ? "CREATE SEARCH INDEX"
                                                 : "CREATE INDEX";
  {
    if (name_taken()) {
      if (!create.IfNotExists()) {
        last_error_ = "index already exists: " + create.Name();
        return StatusError(StatusCode::kAlreadyExists, last_error_);
      }
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value(std::string(tag)), Value(0)})));
    }
  }
  std::vector<slot_t> keys, storing;
  std::unordered_set<slot_t> used_keys, used_storing;
  const auto resolve = [&](const std::vector<std::string>& names,
                           std::vector<slot_t>* slots,
                           std::unordered_set<slot_t>& used) -> Status {
    for (const auto& name : names) {
      const int offset = table->GetSchema().Offset(ColumnName("", name));
      if (offset < 0) {
        last_error_ = "unknown index column: " + name;
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
      if (!used.insert(static_cast<slot_t>(offset)).second) {
        last_error_ = "repeated index column: " + name;
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
      slots->push_back(static_cast<slot_t>(offset));
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(resolve(create.Keys(), &keys, used_keys));
  RETURN_IF_FAIL(resolve(create.Storing(), &storing, used_storing));
  const std::string physical_table(table->GetSchema().Name());
  Status created = Status::kSuccess;
  if (create.Vector()) {
    created = database_->CreateVectorIndex(
        ctx, physical_table,
        IndexSchema(create.Name(), std::move(keys), std::move(storing),
                    IndexMode::kNonUnique));
  } else {
    const IndexMode mode = create.Search()   ? IndexMode::kSearchBigram
                           : create.Unique() ? IndexMode::kUnique
                                             : IndexMode::kNonUnique;
    created = database_->CreateIndex(
        ctx, physical_table,
        IndexSchema(create.Name(), std::move(keys), std::move(storing), mode));
  }
  if (!created.ok()) {
    last_error_ = created.GetMessage();
    return created;
  }
  ctx.EraseCachedRelation(create.TableName());
  return Executor(std::make_shared<ConstantExecutor>(
      Row({Value(std::string(tag)), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteDropIndex(TransactionContext& ctx,
                                               const DropIndexStatement& drop) {
  last_dml_table_ =
      drop.TableName().empty() ? drop.IndexName() : drop.TableName();
  plan_cache_fingerprint_.clear();
  plan_cache_parameters_.clear();
  const std::string lowered_index = AsciiToLower(drop.IndexName());
  if (lowered_index.starts_with("__pk_")) {
    last_error_ = "cannot drop internal primary key index: " + drop.IndexName();
    return StatusError(StatusCode::kInvalidArgument, last_error_);
  }
  std::string target_table = drop.TableName();
  const uint64_t db_id = database_->CatalogInstanceId();
  if (!target_table.empty()) {
    if (const std::optional<std::string> temp_phys =
            ResolveSessionTempTable(db_id, target_table);
        temp_phys.has_value()) {
      target_table = *temp_phys;
    }
  } else {
    // Unqualified DROP INDEX: resolve only against visible persistent tables
    // first (excluding all sessions' internal TEMP tables), then fall back to
    // this session's TEMP tables if no persistent match exists. Passing an
    // empty table name to Database::DropIndex would scan raw catalog entries
    // including other sessions' TEMP tables.
    auto table_has_index = [&](const Table& tbl) {
      for (size_t i = 0; i < tbl.IndexCount(); ++i) {
        if (AsciiToLower(tbl.GetIndex(i).sc_.name_) == lowered_index) {
          return true;
        }
      }
      for (size_t i = 0; i < tbl.SearchIndexCount(); ++i) {
        if (AsciiToLower(tbl.GetSearchIndex(i).sc_.name_) == lowered_index) {
          return true;
        }
      }
      for (size_t i = 0; i < tbl.VectorIndexCount(); ++i) {
        if (AsciiToLower(tbl.GetVectorIndex(i).sc.name_) == lowered_index) {
          return true;
        }
      }
      return false;
    };
    ASSIGN_OR_RETURN(std::vector<std::string>, persistent_tables,
                     database_->TryListTables(ctx));
    std::vector<std::string> matched_tables;
    for (const std::string& tname : persistent_tables) {
      const StatusOr<Table> tbl_or = database_->GetTable(ctx, tname);
      if (tbl_or.HasValue() && table_has_index(tbl_or.Value())) {
        matched_tables.push_back(tname);
      }
    }
    if (matched_tables.empty()) {
      const TempTableRegistryMap temp_tables = SnapshotSessionTempTables(db_id);
      for (const auto& [logical_lower, phys_name] : temp_tables) {
        (void)logical_lower;
        const StatusOr<Table> tbl_or = database_->GetTable(ctx, phys_name);
        if (tbl_or.HasValue() && table_has_index(tbl_or.Value())) {
          matched_tables.push_back(phys_name);
        }
      }
    }
    if (matched_tables.empty()) {
      if (drop.IfExists()) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("DROP INDEX"), Value(0)})));
      }
      last_error_ = "index " + drop.IndexName() + " does not exist";
      return StatusError(StatusCode::kNotExists, last_error_);
    }
    if (matched_tables.size() > 1) {
      last_error_ = "index " + drop.IndexName() + " exists on multiple tables";
      return StatusError(StatusCode::kConflicts, last_error_);
    }
    target_table = std::move(matched_tables[0]);
  }
  const Status dropped =
      database_->DropIndex(ctx, drop.IndexName(), target_table);
  if (dropped == Status::kNotExists && drop.IfExists()) {
    return Executor(std::make_shared<ConstantExecutor>(
        Row({Value("DROP INDEX"), Value(0)})));
  }
  if (!dropped.ok()) {
    last_error_ = std::string(dropped.GetMessage());
    return dropped;
  }
  if (!drop.TableName().empty()) {
    ctx.EraseCachedRelation(drop.TableName());
  } else {
    ctx.EraseCachedRelation(target_table);
  }
  return Executor(
      std::make_shared<ConstantExecutor>(Row({Value("DROP INDEX"), Value(0)})));
}

StatusOr<Executor> SqlEngine::ExecuteAlterTable(
    TransactionContext& ctx, const AlterTableStatement& alter) {
  const AlterTableAction& action = alter.Action();
  last_dml_table_ = action.kind == AlterTableAction::Kind::kRenameTo
                        ? action.new_name
                        : alter.TableName();
  const uint64_t db_id = database_->CatalogInstanceId();
  const std::optional<std::string> temp_phys =
      ResolveSessionTempTable(db_id, alter.TableName());
  switch (action.kind) {
    case AlterTableAction::Kind::kRenameTo: {
      const std::string lowered_old = AsciiToLower(alter.TableName());
      const std::string lowered_target = AsciiToLower(action.new_name);
      if (IsTempTablePhysicalName(lowered_target)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "table name prefix " +
                               std::string(kTempTablePhysicalPrefix) +
                               " is reserved for internal temporary tables");
      }
      // Session-local TEMP views live in ViewRegistry(), invisible to
      // Database::RenameTable. Verify the source table exists first so
      // non-existent tables keep returning kNotExists, then reject target
      // collisions and base-table dependencies against session TEMP views.
      const std::string& source_physical =
          temp_phys.has_value() ? *temp_phys : alter.TableName();
      if (const Status table_st =
              database_->GetTable(ctx, source_physical).GetStatus();
          !table_st.ok()) {
        if (table_st == Status::kNotExists) {
          last_error_ = "table " + alter.TableName() + " not found";
          return StatusError(StatusCode::kNotExists, last_error_);
        }
        return table_st;
      }
      if (const auto* views = FindViewRegistry(); views != nullptr) {
        if (auto it = views->find(lowered_target);
            it != views->end() && it->second.is_temp) {
          return StatusError(StatusCode::kAlreadyExists,
                             "view " + action.new_name + " already exists");
        }
        for (const auto& [view_name, def] : *views) {
          if (def.is_temp && def.query != nullptr &&
              ast_visitor_detail::AstReferencesTable(*def.query, lowered_old)) {
            return StatusError(StatusCode::kConflicts,
                               "cannot rename table " + alter.TableName() +
                                   " because view " + view_name +
                                   " references it");
          }
        }
      }
      if (temp_phys.has_value()) {
        if (lowered_target == lowered_old) {
          return Executor(std::make_shared<ConstantExecutor>(
              Row({Value("ALTER TABLE"), Value(0)})));
        }
        if (ResolveSessionTempTable(db_id, action.new_name).has_value()) {
          return StatusError(StatusCode::kAlreadyExists,
                             "table " + action.new_name + " already exists");
        }
        const std::string new_physical =
            MakeTempTablePhysicalName(TempTableSessionScope(), action.new_name);
        RETURN_IF_FAIL(database_->RenameTable(ctx, *temp_phys, new_physical));
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, lowered_old,
                                 temp_phys);
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, lowered_target,
                                 std::nullopt);
        EraseSessionTempTable(db_id, lowered_old);
        SetSessionTempTable(db_id, lowered_target, new_physical);
        ctx.EraseCachedRelation(alter.TableName());
        ctx.EraseCachedRelation(action.new_name);
        ctx.EraseCachedRelation(*temp_phys);
        ctx.EraseCachedRelation(new_physical);
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("ALTER TABLE"), Value(0)})));
      }
      RETURN_IF_FAIL(
          database_->RenameTable(ctx, alter.TableName(), action.new_name));
      ctx.EraseCachedRelation(alter.TableName());
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("ALTER TABLE"), Value(0)})));
    }
    case AlterTableAction::Kind::kRenameColumn: {
      // Session-local TEMP views live in ViewRegistry(), invisible to
      // Database::RenameColumn. Reject non-case-only renames on tables
      // referenced by a session TEMP view so the view's stored AST is not
      // silently broken.
      const std::string& target_physical =
          temp_phys.has_value() ? *temp_phys : alter.TableName();
      StatusOr<Table> target_table = database_->GetTable(ctx, target_physical);
      if (!target_table.HasValue()) {
        if (target_table.GetStatus() == Status::kNotExists) {
          last_error_ = "table " + alter.TableName() + " not found";
          return StatusError(StatusCode::kNotExists, last_error_);
        }
        return target_table.GetStatus();
      }
      if (action.if_exists && target_table.Value().GetSchema().Offset(
                                  ColumnName("", action.old_column)) < 0) {
        return Executor(std::make_shared<ConstantExecutor>(
            Row({Value("ALTER TABLE"), Value(0)})));
      }
      if (AsciiToLower(action.old_column) != AsciiToLower(action.new_name)) {
        const std::string lowered_table = AsciiToLower(alter.TableName());
        if (const auto* views = FindViewRegistry(); views != nullptr) {
          for (const auto& [view_name, def] : *views) {
            if (def.is_temp && def.query != nullptr &&
                ast_visitor_detail::AstReferencesTable(*def.query,
                                                       lowered_table)) {
              return StatusError(StatusCode::kConflicts,
                                 "cannot rename column " + action.old_column +
                                     " because view " + view_name +
                                     " references it");
            }
          }
        }
      }
      RETURN_IF_FAIL(database_->RenameColumn(
          ctx, target_physical, action.old_column, action.new_name));
      ctx.EraseCachedRelation(alter.TableName());
      if (temp_phys.has_value()) {
        ctx.EraseCachedRelation(*temp_phys);
      }
      return Executor(std::make_shared<ConstantExecutor>(
          Row({Value("ALTER TABLE"), Value(0)})));
    }
  }
  last_error_ = "unsupported ALTER TABLE action";
  return Status::kNotImplemented;
}

Status SqlEngine::ExplainDmlPlanOnly(TransactionContext& ctx,
                                     const Statement& statement,
                                     std::string* plan_text, bool* has_pipeline,
                                     std::string* pipeline_text) {
  std::ostringstream oss;
  auto drop_qualifier_alias = [&](const Expression& root,
                                  std::string_view alias) -> Expression {
    if (!root || alias.empty()) {
      return root;
    }
    std::function<Expression(const Expression&)> rewrite =
        [&](const Expression& expr) -> Expression {
      if (!expr) {
        return expr;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& col = expr->AsColumnValue().GetColumnName();
        if (!col.schema.empty() && IdentifierEquals(col.schema, alias)) {
          return ColumnValueExp(ColumnName(std::string(), col.name));
        }
        return expr;
      }
      std::vector<Expression> children = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : children) {
        Expression mapped = rewrite(child);
        changed |= mapped.get() != child.get();
        child = std::move(mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
    };
    return rewrite(root);
  };
  const auto render_source_select = [&](const SelectStatement& source,
                                        int indent) -> Status {
    NestedPrepareState nested(*this);
    StatusOr<Executor> source_exec =
        PrepareStatement(ctx, std::make_unique<SelectStatement>(source));
    if (!source_exec.HasValue()) {
      return source_exec.GetStatus();
    }
    source_exec.Value()->Explain(oss, indent);
    if (pipeline_text != nullptr) {
      const ExecutorBase* root_exec = source_exec.Value().get();
      if (const auto* wrapped =
              dynamic_cast<const PlannedExplainExecutor*>(root_exec)) {
        root_exec = wrapped->Inner().get();
      }
      if (const auto* pipe = dynamic_cast<const PipelineExecutor*>(root_exec)) {
        *pipeline_text = pipe->ExplainPipeline();
        if (has_pipeline != nullptr) {
          *has_pipeline = true;
        }
      }
    }
    return Status::kSuccess;
  };
  switch (statement.Type()) {
    case StatementType::kInsert: {
      const auto& insert = dynamic_cast<const InsertStatement&>(statement);
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                       ctx.GetTable(insert.TableName()));
      const Schema& schema = table->GetSchema();
      std::vector<size_t> seen_offsets;
      for (const std::string& col : insert.Columns()) {
        const int offset = schema.Offset(ColumnName(col));
        if (offset < 0) {
          last_error_ = "unknown INSERT column: " + col;
          return Status::kNotExists;
        }
        if (std::find(seen_offsets.begin(), seen_offsets.end(),
                      static_cast<size_t>(offset)) != seen_offsets.end()) {
          last_error_ = "duplicate INSERT column: " + col;
          return Status::kInvalidArgument;
        }
        seen_offsets.push_back(static_cast<size_t>(offset));
      }
      if (insert.Query() == nullptr && insert.Values().empty()) {
        last_error_ = "INSERT requires at least one VALUES row or a query";
        return Status::kInvalidArgument;
      }
      const size_t expected_width =
          insert.Columns().empty() ? schema.ColumnCount() : seen_offsets.size();
      for (const auto& value_row : insert.Values()) {
        if (value_row.size() != expected_width &&
            !(insert.Columns().empty() && value_row.size() == 1)) {
          last_error_ = "INSERT value count does not match table schema";
          return Status::kInvalidArgument;
        }
      }
      oss << "Insert (table=" << insert.TableName();
      if (!insert.Columns().empty()) {
        oss << ", columns=" << insert.Columns().size();
      }
      oss << ")";
      if (insert.Query() != nullptr) {
        oss << "\n";
        RETURN_IF_FAIL(render_source_select(*insert.Query(), 2));
      } else {
        oss << "\n  Values (rows=" << insert.Values().size() << ")";
      }
      *plan_text = oss.str();
      return Status::kSuccess;
    }
    case StatementType::kUpdate: {
      const auto& update = dynamic_cast<const UpdateStatement&>(statement);
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                       ctx.GetTable(update.TableName()));
      const Schema& schema = table->GetSchema();
      oss << "Update (table=" << update.TableName()
          << ", assignments=" << update.SetClause().size() << ")";
      if (update.HasNestedDml()) {
        oss << "\n  NestedArrayUpdate";
        *plan_text = oss.str();
        return Status::kSuccess;
      }
      const std::string& update_alias = update.Alias();
      bool dotted_target = false;
      bool plain_target = false;
      std::vector<bool> seen_targets(schema.ColumnCount(), false);
      for (const auto& [raw_target, expr] : update.SetClause()) {
        (void)expr;
        ColumnName target = raw_target;
        if (!target.schema.empty() && !target.name.empty() &&
            (IdentifierEquals(target.schema, update.TableName()) ||
             (!update_alias.empty() &&
              IdentifierEquals(target.schema, update_alias)))) {
          const size_t dot = target.name.find('.');
          if (dot == std::string::npos) {
            target = ColumnName(std::string(), target.name);
          } else {
            target = ColumnName(target.name.substr(0, dot),
                                target.name.substr(dot + 1));
          }
        }
        if (!target.schema.empty() && !target.name.empty()) {
          dotted_target = true;
          continue;
        }
        plain_target = true;
        if (schema.ColumnCount() == 1 && !update_alias.empty() &&
            IdentifierEquals(target.name, update_alias)) {
          seen_targets[0] = true;
          continue;
        }
        const int off = schema.Offset(ColumnName(target.name));
        if (off < 0) {
          last_error_ = "unknown UPDATE column: " + target.name;
          return Status::kNotExists;
        }
        if (seen_targets[static_cast<size_t>(off)]) {
          last_error_ =
              "UPDATE SET target appears more than once: " + target.name;
          return Status::kInvalidArgument;
        }
        seen_targets[static_cast<size_t>(off)] = true;
      }
      if (dotted_target && plain_target) {
        last_error_ =
            "UPDATE cannot mix dotted STRUCT field targets with plain column "
            "targets in one SET clause";
        return Status::kInvalidArgument;
      }
      if (dotted_target) {
        oss << "\n  StructFieldUpdate";
        *plan_text = oss.str();
        return Status::kSuccess;
      }
      Expression where_clause = update.WhereClause();
      if (ExprContainsQuery(where_clause)) {
        oss << "\n  Filter: "
            << (where_clause ? where_clause->ToString() : "TRUE");
        *plan_text = oss.str();
        return Status::kSuccess;
      }
      QueryData query;
      query.from_ = {update.TableName()};
      if (where_clause && !update_alias.empty() && schema.ColumnCount() > 1) {
        where_clause = drop_qualifier_alias(where_clause, update_alias);
      }
      query.where_ =
          where_clause ? where_clause : ConstantValueExp(Value(true));
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        query.select_.emplace_back(
            ColumnName(update.TableName(), schema.GetColumn(i).Name().name));
      }
      query.require_row_position_ = false;
      if (query.Rewrite(ctx) == Status::kSuccess) {
        if (StatusOr<Plan> plan = Optimizer::Optimize(query, ctx);
            plan.HasValue()) {
          oss << "\n";
          plan.Value()->Explain(oss, 2);
          *plan_text = oss.str();
          return Status::kSuccess;
        }
      }
      oss << "\n  FullScan (table=" << update.TableName() << ")";
      *plan_text = oss.str();
      return Status::kSuccess;
    }
    case StatementType::kDelete: {
      const auto& remove = dynamic_cast<const DeleteStatement&>(statement);
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                       ctx.GetTable(remove.TableName()));
      const Schema& schema = table->GetSchema();
      oss << "Delete (table=" << remove.TableName() << ")";
      Expression where_clause = remove.WhereClause();
      if (ExprContainsQuery(where_clause)) {
        oss << "\n  Filter: "
            << (where_clause ? where_clause->ToString() : "TRUE");
        *plan_text = oss.str();
        return Status::kSuccess;
      }
      const std::string& delete_alias = remove.Alias();
      if (where_clause && !delete_alias.empty() && schema.ColumnCount() > 1) {
        where_clause = drop_qualifier_alias(where_clause, delete_alias);
      }
      QueryData query;
      query.from_ = {remove.TableName()};
      query.where_ =
          where_clause ? where_clause : ConstantValueExp(Value(true));
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        query.select_.emplace_back(
            ColumnName(remove.TableName(), schema.GetColumn(i).Name().name));
      }
      query.require_row_position_ = false;
      if (query.Rewrite(ctx) == Status::kSuccess) {
        if (StatusOr<Plan> plan = Optimizer::Optimize(query, ctx);
            plan.HasValue()) {
          oss << "\n";
          plan.Value()->Explain(oss, 2);
          *plan_text = oss.str();
          return Status::kSuccess;
        }
      }
      oss << "\n  FullScan (table=" << remove.TableName() << ")";
      *plan_text = oss.str();
      return Status::kSuccess;
    }
    case StatementType::kMerge: {
      const auto& merge = dynamic_cast<const MergeStatement&>(statement);
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                       ctx.GetTable(merge.TargetTable()));
      (void)table;
      bool has_insert = false;
      bool has_by_source = false;
      for (const MergeWhenClause& clause : merge.Clauses()) {
        if (clause.match_type ==
            MergeWhenClause::MatchType::kNotMatchedByTarget) {
          if (has_insert) {
            last_error_ =
                "MERGE allows at most one WHEN NOT MATCHED [BY TARGET] clause";
            return Status::kInvalidArgument;
          }
          has_insert = true;
        } else if (clause.match_type ==
                   MergeWhenClause::MatchType::kNotMatchedBySource) {
          if (has_by_source) {
            last_error_ =
                "MERGE allows at most one WHEN NOT MATCHED BY SOURCE clause";
            return Status::kInvalidArgument;
          }
          has_by_source = true;
        }
      }
      oss << "Merge (target=" << merge.TargetTable()
          << ", clauses=" << merge.Clauses().size() << ")";
      if (merge.Source() != nullptr) {
        oss << "\n  Source:\n";
        RETURN_IF_FAIL(render_source_select(*merge.Source(), 4));
      }
      *plan_text = oss.str();
      return Status::kSuccess;
    }
    default:
      last_error_ =
          "EXPLAIN currently supports SELECT, WITH, INSERT, UPDATE, DELETE, "
          "and MERGE statements";
      return Status::kNotImplemented;
  }
}

StatusOr<Executor> SqlEngine::ExecuteExplain(
    TransactionContext& ctx, std::string_view /*sql*/,
    const ExplainRequest& explain, std::unique_ptr<Statement> statement,
    std::chrono::steady_clock::time_point planning_start) {
  const StatementType stmt_type = statement->Type();
  const bool is_explainable_dml = stmt_type == StatementType::kInsert ||
                                  stmt_type == StatementType::kUpdate ||
                                  stmt_type == StatementType::kDelete ||
                                  stmt_type == StatementType::kMerge;
  if (stmt_type != StatementType::kSelect && !is_explainable_dml) {
    last_error_ =
        "EXPLAIN currently supports SELECT, WITH, INSERT, UPDATE, DELETE, and "
        "MERGE statements";
    return Status::kNotImplemented;
  }
  last_statement_type_ = StatementType::kSelect;
  last_dml_table_.clear();
  const auto* explain_select = dynamic_cast<const SelectStatement*>(
      statement
          .get());  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  // CTE names never resolve to catalog tables (materialized CTEs scan shared
  // row cells), so exclude them by name from the statement's own WITH list.
  // Enumerating database_->ListTables() instead was O(all tables), depended on
  // database_ being present, and missed tables created in this transaction.
  std::vector<std::string> explain_base_tables;
  bool explain_has_inner_join_source = false;
  if (explain_select != nullptr) {
    std::unordered_set<std::string> explain_cte_names;
    for (const auto& entry : explain_select->WithQueries()) {
      explain_cte_names.insert(AsciiToLower(entry.first));
    }
    for (const SelectSource& source : explain_select->Sources()) {
      if (source.table.empty() || source.unnest || source.query) {
        continue;
      }
      if (source.join_type == JoinType::kLeft ||
          source.join_type == JoinType::kRight ||
          source.join_type == JoinType::kFull) {
        continue;
      }
      if (explain_cte_names.contains(AsciiToLower(source.table))) {
        continue;
      }
      // Resolve through the transaction context: it sees tables created (but
      // not yet committed) in this transaction and needs no catalog handle.
      StatusOr<bool> exists_or = ctx.TableExists(source.table);
      if (!exists_or.HasValue()) {
        last_error_ = "failed to check table " + source.table + ": " +
                      exists_or.GetStatus().GetMessage();
        return exists_or.GetStatus();
      }
      if (!exists_or.Value()) {
        continue;
      }
      if (source.join_type == JoinType::kInner) {
        explain_has_inner_join_source = true;
      }
      // Explain() renders the FROM alias, not the physical name, so track the
      // name that can actually appear in the plan body.
      explain_base_tables.push_back(source.alias.empty() ? source.table
                                                         : source.alias);
    }
  }
  OocQueryMetrics ooc_metrics;
  PaxJitStats pax_jit_stats;
  eager_execution_duration_ = std::chrono::steady_clock::duration::zero();
  eager_execution_depth_ = 0;
  struct ScopedCapturePipelineExplain {
    SqlEngine& engine;
    bool prev;
    explicit ScopedCapturePipelineExplain(SqlEngine& target, bool enabled)
        : engine(target), prev(target.CapturePipelineExplain()) {
      engine.SetCapturePipelineExplain(enabled);
    }
    ScopedCapturePipelineExplain(const ScopedCapturePipelineExplain&) = delete;
    ScopedCapturePipelineExplain& operator=(
        const ScopedCapturePipelineExplain&) = delete;
    ScopedCapturePipelineExplain(ScopedCapturePipelineExplain&&) = delete;
    ScopedCapturePipelineExplain& operator=(ScopedCapturePipelineExplain&&) =
        delete;
    ~ScopedCapturePipelineExplain() { engine.SetCapturePipelineExplain(prev); }
  };
  if (!explain.analyze && is_explainable_dml) {
    std::string dml_plan;
    bool dml_has_pipeline = false;
    std::string dml_pipeline;
    {
      OocQueryScope ooc_scope(&ooc_metrics);
      PaxJitQueryScope pax_jit_scope(&pax_jit_stats);
      ScopedCapturePipelineExplain capture_explain_guard(*this, true);
      Transaction::ScopedThreadStatementDeadline deadline_guard(
          ctx.txn_.StatementDeadlineNs());
      RETURN_IF_FAIL(ExplainDmlPlanOnly(ctx, *statement, &dml_plan,
                                        &dml_has_pipeline, &dml_pipeline));
      if (ctx.txn_.HasStatementTimeout()) {
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      }
    }
    const auto planning_end = std::chrono::steady_clock::now();
    const double planning_ms =
        std::chrono::duration<double, std::milli>(planning_end - planning_start)
            .count();
    std::ostringstream output;
    output << dml_plan;
    if (explain.pipeline) {
      if (dml_has_pipeline) {
        output << "\n" << dml_pipeline;
      } else {
        output << "\nPipeline: (not lowered to pipeline executor)";
      }
    }
    output << "\nPlanning Time: " << planning_ms << " ms";
    last_statement_type_ = StatementType::kSelect;
    last_dml_table_.clear();
    result_column_names_ = {"QUERY PLAN"};
    result_column_types_ = {ValueType::kVarChar};
    result_columns_.clear();
    return Executor(
        std::make_shared<ConstantExecutor>(ExplainRows(output.str())));
  }
  const std::shared_ptr<const std::atomic<bool>> cancel_signal =
      ctx.txn_.CancelSignal();
  StatusOr<Executor> prepared = [&]() -> StatusOr<Executor> {
    OocQueryScope ooc_scope(&ooc_metrics);
    PaxJitQueryScope pax_jit_scope(&pax_jit_stats);
    ScopedCapturePipelineExplain capture_explain_guard(*this, true);
    // OPT-17: Snapshot containment proofs are already capped to tiny tables
    // (kMaxJoinEliminationProofRows = 256) and declared FK + NOT NULL proofs
    // run in O(1); keep EXPLAIN aligned with the actual SELECT plan.
    // Planning is part of EXPLAIN ANALYZE's statement budget: without a
    // deadline guard here, a complex plan could consume the whole timeout
    // before the drain loop below ever checks it.
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        ctx.txn_.StatementDeadlineNs(), cancel_signal.get());
    StatusOr<Executor> result = PrepareStatement(ctx, std::move(statement));
    if (ctx.txn_.HasStatementTimeout() || ctx.txn_.IsCanceled()) {
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    }
    return result;
  }();
  const auto planning_end = std::chrono::steady_clock::now();
  if (!prepared.HasValue()) {
    return prepared.GetStatus();
  }

  uint64_t rows = 0;
  std::chrono::steady_clock::time_point execution_end = planning_end;
  uint64_t initial_hits = 0;
  uint64_t initial_misses = 0;
  PageManager* pm = ctx.txn_.GetPageManager();
  if (pm != nullptr) {
    initial_hits = pm->CacheHits();
    initial_misses = pm->CacheMisses();
  } else if (database_ != nullptr) {
    initial_hits = database_->CacheHits();
    initial_misses = database_->CacheMisses();
  }
  if (explain.analyze) {
    OocQueryScope ooc_scope(&ooc_metrics);
    PaxJitQueryScope pax_jit_scope(&pax_jit_stats);
    // P440: the EXPLAIN path returns a raw Executor and never passes through
    // FinishPrepareWithTimeout, so this drain loop used to run the full
    // statement with neither timing nor deadline checks.  Mirror the
    // StatementTimeoutExecutor wrapper: publish the thread-local deadline for
    // deadline-aware operators and check the statement timeout between
    // batches.
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        ctx.txn_.StatementDeadlineNs(), cancel_signal.get());
    DataChunk chunk;
    while (prepared.Value()->NextBatch(&chunk) != 0) {
      rows += chunk.Size();
      if (ctx.txn_.HasStatementTimeout() || ctx.txn_.IsCanceled()) {
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      }
    }
    // A scan that failed mid-drain must fail the EXPLAIN ANALYZE too;
    // reporting runtime stats for a truncated execution misleads plans.
    RETURN_IF_FAIL(prepared.Value()->GetStatus());
    execution_end = std::chrono::steady_clock::now();
  }
  std::ostringstream output;
  prepared.Value()->Explain(output, 0);
  std::string body = output.str();
  // SQL identifiers are case-insensitive and plan renderings may normalize
  // table names, so compare in lower case when looking for survivors.
  std::string body_lower = AsciiToLower(body);
  if (explain.pipeline) {
    const ExecutorBase* root_exec = prepared.Value().get();
    if (const auto* wrapped =
            dynamic_cast<const PlannedExplainExecutor*>(root_exec)) {
      root_exec = wrapped->Inner().get();
    }
    if (const auto* pipe = dynamic_cast<const PipelineExecutor*>(root_exec)) {
      output << "\n" << pipe->ExplainPipeline();
    } else {
      output << "\nPipeline: (not lowered to pipeline executor)";
    }
    // The join-elimination annotation below must look at the complete
    // rendering: a table may be named only in the pipeline explanation.
    body = output.str();
    body_lower = AsciiToLower(body);
  }
  // An INNER-join FROM relation that vanished from a non-empty plan was
  // removed by provably-unused foreign-key join elimination. LEFT-join
  // elimination and full contradiction (EmptyResult) are left unannotated so
  // they keep the "no Join token" plan shape the corpus expects.
  const bool plan_scans_something =
      body.find("FullScan") != std::string::npos ||
      body.find("SeqScan") != std::string::npos ||
      body.find("IndexScan") != std::string::npos ||
      body.find("IndexOnlyScan") != std::string::npos;
  if (explain_has_inner_join_source && plan_scans_something) {
    // A plain substring match confuses `t` with `t2`/`tmp`/`list`; require a
    // whole-identifier match (alphanumeric/underscore boundaries) instead.
    const auto identifier_present = [](std::string_view haystack,
                                       std::string_view identifier) {
      if (identifier.empty()) {
        return false;
      }
      const auto is_ident_char = [](char c) {
        // '$' is a legal identifier byte (same set as the frontend's
        // IsIdentChar); omitting it makes "$t"/"t$col" match "t".
        return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
               c == '$';
      };
      size_t pos = 0;
      while ((pos = haystack.find(identifier, pos)) != std::string_view::npos) {
        const bool left_ok = pos == 0 || !is_ident_char(haystack[pos - 1]);
        const size_t end = pos + identifier.size();
        const bool right_ok =
            end == haystack.size() || !is_ident_char(haystack[end]);
        if (left_ok && right_ok) {
          return true;
        }
        ++pos;
      }
      return false;
    };
    bool any_survives = false;
    bool any_eliminated = false;
    for (const std::string& table : explain_base_tables) {
      if (identifier_present(body_lower, AsciiToLower(table))) {
        any_survives = true;
      } else {
        any_eliminated = true;
      }
    }
    if (any_eliminated && any_survives) {
      output << "\nJoinElimination";
    }
  }
  if (explain.analyze) {
    output << "\nRuntime: ";
    prepared.Value()->Dump(output, 0);
  }
  const auto total_prepare_duration = planning_end - planning_start;
  const auto eager_exec =
      std::min(eager_execution_duration_, total_prepare_duration);
  const auto planning_duration = total_prepare_duration - eager_exec;
  const double planning_ms =
      std::chrono::duration<double, std::milli>(planning_duration).count();
  output << "\nPlanning Time: " << planning_ms << " ms";
  if (explain.analyze) {
    const auto execution_duration = (execution_end - planning_end) + eager_exec;
    const double execution_ms =
        std::chrono::duration<double, std::milli>(execution_duration).count();
    output << "\nActual Rows: " << rows << "\nExecution Time: " << execution_ms
           << " ms";
    if (pm != nullptr) {
      const uint64_t hits = pm->CacheHits() - initial_hits;
      const uint64_t misses = pm->CacheMisses() - initial_misses;
      output << "\nBuffer Pool: " << hits << " hits, " << misses << " misses";
    } else if (database_ != nullptr) {
      const uint64_t hits = database_->CacheHits() - initial_hits;
      const uint64_t misses = database_->CacheMisses() - initial_misses;
      output << "\nBuffer Pool: " << hits << " hits, " << misses << " misses";
    }
    const ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
    const uint64_t rss = platform::CurrentProcessRssBytes();
    const uint64_t total_tracked = mem.TotalUsed();
    const uint64_t unaccounted = rss > total_tracked ? rss - total_tracked : 0;
    const OocTelemetrySnapshot ooc = ooc_metrics.Snapshot();
    output << "\nMemory: tracked=" << total_tracked
           << "B peak_tracked=" << mem.TotalPeak() << "B rss=" << rss
           << "B unaccounted_rss=" << unaccounted
           << "B pools(storage=" << mem.StorageUsed()
           << "B, columnar=" << mem.ColumnarUsed()
           << "B, query=" << mem.QueryUsed() << "B, tx=" << mem.TxUsed()
           << "B)";
    output << "\nOOC: op_peak=" << ooc.op_peak_bytes
           << "B spill_bytes=" << ooc.spill_bytes
           << "B spill_ops=" << ooc.spill_ops
           << " max_depth=" << ooc.max_partition_depth
           << " skew_fallbacks=" << ooc.skew_fallbacks
           << " reclaim_calls=" << ooc.reclaim_calls;
    if (pax_jit_stats.rgs_total > 0) {
      output << "\nPaxJit: " << pax_jit_stats.FormatSummary();
    }
  }
  last_statement_type_ = StatementType::kSelect;
  last_dml_table_.clear();
  result_column_names_ = {"QUERY PLAN"};
  result_column_types_ = {ValueType::kVarChar};
  result_columns_.clear();
  return Executor(
      std::make_shared<ConstantExecutor>(ExplainRows(output.str())));
}

size_t ActiveTempTableUndoHookCountForTest() {
  auto& registry = SharedTempTableUndoHooks();
  std::scoped_lock lk(registry.mu);
  return registry.by_txn.size();
}

}  // namespace tinylamb
