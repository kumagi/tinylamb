/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sql_udf.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr int kMaxUdfInvocationDepth = 64;
constexpr size_t kMaxTlsUdfCacheEntries = 16;

struct CompiledSqlUdf {
  SqlScalarFunction fn;
  bool has_duplicate_param = false;
  std::string duplicate_param;
  size_t required_args = 0;
  std::vector<Column> base_columns;
};

struct TransparentStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
  size_t operator()(const std::string& s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
};

std::shared_mutex& RegistryMutex() {
  static std::shared_mutex mutex;
  return mutex;
}

std::unordered_map<std::string, std::shared_ptr<const CompiledSqlUdf>,
                   TransparentStringHash, std::equal_to<>>&
ScalarRegistry() {
  static auto* registry =
      new std::unordered_map<std::string, std::shared_ptr<const CompiledSqlUdf>,
                             TransparentStringHash, std::equal_to<>>();
  return *registry;
}

// Incremented inside RegisterSqlScalarFunction under unique_lock. Starting at
// 0 gives non-UDF queries an empty-registry lock-free fast exit.
std::atomic<uint64_t> g_registry_epoch{0};

struct TlsUdfCacheEntry {
  std::string name;
  std::shared_ptr<const CompiledSqlUdf> compiled;  // null => cached miss
  std::vector<ValueType> last_arg_types;
  std::shared_ptr<const Schema> cached_schema;
};

struct TlsUdfCache {
  uint64_t epoch = 0;
  std::vector<TlsUdfCacheEntry> entries;

  TlsUdfCacheEntry* Find(std::string_view lower_name) {
    for (size_t i = 0; i < entries.size(); ++i) {
      if (entries[i].name == lower_name) {
        if (i != 0) {
          std::rotate(entries.begin(),
                      entries.begin() + static_cast<ptrdiff_t>(i),
                      entries.begin() + static_cast<ptrdiff_t>(i + 1));
        }
        return &entries[0];
      }
    }
    return nullptr;
  }

  TlsUdfCacheEntry& InsertFront(
      std::string_view lower_name,
      std::shared_ptr<const CompiledSqlUdf> compiled) {
    if (entries.size() >= kMaxTlsUdfCacheEntries) {
      entries.pop_back();
    }
    entries.insert(entries.begin(),
                   TlsUdfCacheEntry{.name = std::string(lower_name),
                                    .compiled = std::move(compiled),
                                    .last_arg_types = {},
                                    .cached_schema = {}});
    return entries.front();
  }
};

thread_local TlsUdfCache tls_udf_cache;
thread_local int tls_udf_depth = 0;

std::optional<std::string> FindDuplicateParamName(
    const std::vector<std::string>& params) {
  if (params.size() <= 8) {
    for (size_t i = 0; i < params.size(); ++i) {
      for (size_t j = i + 1; j < params.size(); ++j) {
        if (params[i] == params[j]) {
          return params[i];
        }
      }
    }
    return std::nullopt;
  }
  std::unordered_set<std::string_view> seen;
  seen.reserve(params.size());
  for (const std::string& p : params) {
    if (!seen.insert(p).second) {
      return p;
    }
  }
  return std::nullopt;
}

std::shared_ptr<const CompiledSqlUdf> BuildCompiledUdf(
    SqlScalarFunction function) {
  auto compiled = std::make_shared<CompiledSqlUdf>();
  if (auto dup = FindDuplicateParamName(function.params); dup.has_value()) {
    compiled->has_duplicate_param = true;
    compiled->duplicate_param = std::move(*dup);
  }
  compiled->required_args = function.RequiredArgs();
  compiled->base_columns.reserve(function.params.size());
  for (const std::string& param : function.params) {
    compiled->base_columns.emplace_back(param, ValueType::kNull);
  }
  compiled->fn = std::move(function);
  return compiled;
}

// Returns a pointer into tls_udf_cache (valid until the current thread performs
// another lookup/insert; copy `compiled` and `cached_schema` before recursing
// into UDF body evaluation).
TlsUdfCacheEntry* LookupUdfEntry(std::string_view lower_name) {
  const uint64_t epoch = g_registry_epoch.load(std::memory_order_acquire);
  if (epoch == 0) {
    return nullptr;
  }
  if (tls_udf_cache.epoch == epoch) {
    if (TlsUdfCacheEntry* hit = tls_udf_cache.Find(lower_name)) {
      return hit;
    }
  }

  std::shared_ptr<const CompiledSqlUdf> found_compiled;
  uint64_t locked_epoch = 0;
  {
    std::shared_lock lock(RegistryMutex());
    locked_epoch = g_registry_epoch.load(std::memory_order_relaxed);
    const auto& reg = ScalarRegistry();
    if (const auto it = reg.find(lower_name); it != reg.end()) {
      found_compiled = it->second;
    }
  }
  if (tls_udf_cache.epoch != locked_epoch) {
    tls_udf_cache.entries.clear();
    tls_udf_cache.epoch = locked_epoch;
  } else if (TlsUdfCacheEntry* hit = tls_udf_cache.Find(lower_name)) {
    hit->compiled = std::move(found_compiled);
    hit->last_arg_types.clear();
    hit->cached_schema.reset();
    return hit;
  }
  return &tls_udf_cache.InsertFront(lower_name, std::move(found_compiled));
}

}  // namespace

void RegisterSqlScalarFunction(SqlScalarFunction function) {
  std::string key = function.name;
  auto compiled = BuildCompiledUdf(std::move(function));
  std::unique_lock lock(RegistryMutex());
  ScalarRegistry().insert_or_assign(std::move(key), std::move(compiled));
  g_registry_epoch.fetch_add(1, std::memory_order_release);
}

std::optional<SqlScalarFunction> FindSqlScalarFunction(
    const std::string_view lower_name) {
  TlsUdfCacheEntry* entry = LookupUdfEntry(lower_name);
  if (entry == nullptr || !entry->compiled) {
    return std::nullopt;
  }
  return entry->compiled->fn;
}

StatusOr<SqlUdfBinding> BindSqlUdfArguments(const SqlScalarFunction& function,
                                            std::vector<Value> arguments,
                                            EvaluationContext* context) {
  if (auto dup = FindDuplicateParamName(function.params); dup.has_value()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "function " + function.name + " has duplicate parameter name: " + *dup);
  }
  const size_t required = function.RequiredArgs();
  if (arguments.size() < required ||
      arguments.size() > function.params.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "function " + function.name + " expects between " +
                           std::to_string(required) + " and " +
                           std::to_string(function.params.size()) +
                           " arguments but got " +
                           std::to_string(arguments.size()));
  }
  if (arguments.size() < function.params.size()) {
    std::vector<Column> scope_columns;
    scope_columns.reserve(function.params.size());
    for (size_t i = 0; i < arguments.size(); ++i) {
      scope_columns.emplace_back(function.params[i], arguments[i].type);
    }
    Row scope_row(std::move(arguments));
    while (scope_row.values_.size() < function.params.size()) {
      const size_t position = scope_row.values_.size();
      if (position >= function.defaults.size() ||
          !function.defaults[position]) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "missing required argument to function " + function.name);
      }
      const Schema scope_schema("", scope_columns);
      ASSIGN_OR_RETURN(Value, evaluated,
                       context != nullptr
                           ? function.defaults[position]->TryEvaluate(
                                 scope_row, scope_schema, *context)
                           : function.defaults[position]->TryEvaluate(
                                 scope_row, scope_schema));
      scope_columns.emplace_back(function.params[position], evaluated.type);
      scope_row.values_.push_back(std::move(evaluated));
    }
    return SqlUdfBinding{.row = std::move(scope_row),
                         .schema = Schema("", std::move(scope_columns))};
  }
  std::vector<Column> columns;
  columns.reserve(function.params.size());
  for (size_t i = 0; i < function.params.size(); ++i) {
    columns.emplace_back(function.params[i], arguments[i].type);
  }
  return SqlUdfBinding{.row = Row(std::move(arguments)),
                       .schema = Schema("", std::move(columns))};
}

std::optional<StatusOr<Value>> TryEvaluateSqlScalarFunction(
    const std::string_view lower_name, const std::span<const Value> arguments,
    EvaluationContext* context) {
  TlsUdfCacheEntry* entry = LookupUdfEntry(lower_name);
  if (entry == nullptr || !entry->compiled) {
    return std::nullopt;
  }
  const std::shared_ptr<const CompiledSqlUdf> compiled = entry->compiled;
  const SqlScalarFunction& fn = compiled->fn;

  if (compiled->has_duplicate_param) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "function " + fn.name +
            " has duplicate parameter name: " + compiled->duplicate_param);
  }
  if (arguments.size() < compiled->required_args ||
      arguments.size() > fn.params.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "function " + fn.name + " expects between " +
                           std::to_string(compiled->required_args) + " and " +
                           std::to_string(fn.params.size()) +
                           " arguments but got " +
                           std::to_string(arguments.size()));
  }
  if (const Status depth_status = SqlUdfDepthGuard::CheckAvailable();
      !depth_status.ok()) {
    return depth_status;
  }
  SqlUdfDepthGuard depth_guard;

  if (arguments.size() == fn.params.size()) {
    bool schema_matches = entry->cached_schema != nullptr &&
                          entry->last_arg_types.size() == arguments.size();
    if (schema_matches) {
      for (size_t i = 0; i < arguments.size(); ++i) {
        if (entry->last_arg_types[i] != arguments[i].type) {
          schema_matches = false;
          break;
        }
      }
    }
    std::shared_ptr<const Schema> schema_ptr;
    if (schema_matches) {
      schema_ptr = entry->cached_schema;
    } else {
      std::vector<Column> columns = compiled->base_columns;
      entry->last_arg_types.resize(arguments.size());
      for (size_t i = 0; i < arguments.size(); ++i) {
        entry->last_arg_types[i] = arguments[i].type;
        columns[i] = Column(fn.params[i], arguments[i].type);
      }
      schema_ptr = std::make_shared<const Schema>("", std::move(columns));
      entry->cached_schema = schema_ptr;
    }
    const Row scope_row(std::vector<Value>(arguments.begin(), arguments.end()));
    return context != nullptr
               ? fn.body->TryEvaluate(scope_row, *schema_ptr, *context)
               : fn.body->TryEvaluate(scope_row, *schema_ptr);
  }

  std::vector<Value> bound_values;
  bound_values.reserve(fn.params.size());
  bound_values.insert(bound_values.end(), arguments.begin(), arguments.end());
  std::vector<Column> scope_columns;
  scope_columns.reserve(fn.params.size());
  for (size_t i = 0; i < bound_values.size(); ++i) {
    scope_columns.emplace_back(fn.params[i], bound_values[i].type);
  }
  Row scope_row(std::move(bound_values));
  while (scope_row.values_.size() < fn.params.size()) {
    const size_t position = scope_row.values_.size();
    if (position >= fn.defaults.size() || !fn.defaults[position]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "missing required argument to function " + fn.name);
    }
    const Schema scope_schema("", scope_columns);
    auto evaluated = context != nullptr ? fn.defaults[position]->TryEvaluate(
                                              scope_row, scope_schema, *context)
                                        : fn.defaults[position]->TryEvaluate(
                                              scope_row, scope_schema);
    if (!evaluated.HasValue()) {
      return evaluated;
    }
    scope_columns.emplace_back(fn.params[position], evaluated.Value().type);
    scope_row.values_.push_back(std::move(evaluated.Value()));
  }
  const Schema body_schema("", std::move(scope_columns));
  return context != nullptr
             ? fn.body->TryEvaluate(scope_row, body_schema, *context)
             : fn.body->TryEvaluate(scope_row, body_schema);
}

// CheckAvailable() runs before construction (see the UDF path in
// function_call_expression.cpp), so tls_udf_depth counts the active *ancestor*
// invocations at check time and the Nth nested call sees N - 1.  `>=` thus
// rejects only the (kMaxUdfInvocationDepth + 1)-th call: exactly
// kMaxUdfInvocationDepth invocations are permitted.  Keep the check-before-
// increment order in mind before adjusting this comparison.
SqlUdfDepthGuard::SqlUdfDepthGuard() { ++tls_udf_depth; }

Status SqlUdfDepthGuard::CheckAvailable() {
  if (tls_udf_depth >= kMaxUdfInvocationDepth) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SQL UDF invocation depth exceeds " +
                           std::to_string(kMaxUdfInvocationDepth));
  }
  return Status::kSuccess;
}

SqlUdfDepthGuard::~SqlUdfDepthGuard() { --tls_udf_depth; }

int SqlUdfDepthGuard::CurrentDepth() { return tls_udf_depth; }

std::string EncodeStructJson(
    const std::vector<std::pair<std::string, Value>>& fields) {
  auto escape_into = [](std::string& out, std::string_view text) {
    for (const char c : text) {
      if (c == '"' || c == '\\') {
        out.push_back('\\');
        out.push_back(c);
      } else if (static_cast<unsigned char>(c) < 0x20) {
        std::array<char, 8> buf{};
        // Fixed-size escape output can neither fail nor truncate.
        // NOLINTNEXTLINE(cert-err33-c)
        (void)snprintf(buf.data(), buf.size(), "\\u%04x",
                       static_cast<unsigned char>(c));
        out += buf.data();
      } else {
        out.push_back(c);
      }
    }
  };

  std::string json_out = "{";
  // This runs per row for UDF STRUCT binding / equality: pre-size the buffer
  // from the field count so the += chain does not reallocate once per field.
  constexpr size_t kEstimatedFieldBytes = 32;
  if (fields.size() <= (json_out.max_size() - 2) / kEstimatedFieldBytes) {
    json_out.reserve(2 + (fields.size() * kEstimatedFieldBytes));
  }
  auto append_value = [&](auto&& self, std::string& out,
                          const Value& value) -> void {
    if (value.IsNull()) {
      out += "null";
      return;
    }
    if (value.type == ValueType::kArray) {
      out += '[';
      bool first_elem = true;
      for (const Value& elem : value.ArrayElements()) {
        if (!first_elem) {
          out += ',';
        }
        first_elem = false;
        self(self, out, elem);
      }
      out += ']';
      return;
    }
    if (value.type == ValueType::kStruct) {
      out += EncodeStructJson(value.StructFields());
      return;
    }
    switch (value.type) {
      case ValueType::kVarChar: {
        out += '"';
        // Fold only fields that actually carry a case-insensitive tag;
        // a CI sibling field must not change a binary field's text.
        if (value.IsCaseInsensitive()) {
          const std::string folded =
              FoldCaseForCollation(value.value.varchar_value);
          escape_into(out, folded);
        } else {
          // Proto value-table cells use the generic VARCHAR channel.  Keep
          // proto text as a quoted payload here: the compliance matcher
          // recognizes the payload as a nested proto, while retaining the
          // outer STRUCT's field boundaries even when repeated members occur.
          escape_into(out, value.value.varchar_value);
        }
        out += '"';
        break;
      }
      case ValueType::kInt64:
        // Respect the unsigned tag (UINT64_MAX must not fold to "-1" in a
        // STRUCT literal's text form).
        if (value.IsUnsigned()) {
          AppendInteger(out, static_cast<uint64_t>(value.value.int_value));
        } else {
          AppendInteger(out, value.value.int_value);
        }
        break;
      case ValueType::kDouble: {
        // Shortest round-trip representation so whole numbers render as "3"
        // rather than "3.000000" (matching the compliance goldens).
        const double d = value.value.double_value;
        // JSON has no NaN/Infinity literals and std::to_chars emits bare
        // "nan"/"inf"/"-inf". Quote the canonical spellings instead, the
        // same way json_text::ToJsonText and TryEncodeStructMemberJson do,
        // so a STRUCT's canonical text stays parseable JSON.
        if (std::isnan(d)) {
          out += "\"NaN\"";
        } else if (std::isinf(d)) {
          out += (d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
        } else {
          std::array<char, 32> buffer{};
          auto [end, ec] =
              std::to_chars(buffer.data(), buffer.data() + buffer.size(), d);
          if (ec == std::errc()) {
            out.append(buffer.data(), end);
          } else {
            out += std::to_string(d);
          }
        }
        break;
      }
      case ValueType::kNumeric:
        out += value.AsNumeric().ToString();
        break;
      case ValueType::kDate:
        out += '"';
        escape_into(out, value.AsString());
        out += '"';
        break;
      case ValueType::kBytes:
        // Struct text has no BYTES literal: store the raw bytes as a JSON
        // string, like STRING members (b"..." is not JSON).
        out += '"';
        escape_into(out, value.value.varchar_value);
        out += '"';
        break;
      default:
        out += value.AsString();
        break;
    }
  };
  bool first = true;
  for (const auto& [name, value] : fields) {
    if (!first) {
      json_out += ",";
    }
    first = false;
    json_out += '"';
    escape_into(json_out, name);
    json_out += "\":";
    append_value(append_value, json_out, value);
  }
  json_out += "}";
  return json_out;
}

}  // namespace tinylamb
