/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sql_udf.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cmath>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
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
  std::optional<std::string> duplicate_param;
  size_t required_args = 0;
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
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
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
        return entries.data();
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
  compiled->duplicate_param = FindDuplicateParamName(function.params);
  compiled->required_args = function.RequiredArgs();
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

Status ValidateUdfCall(const SqlScalarFunction& fn,
                       const std::optional<std::string>& dup, size_t required,
                       size_t got) {
  if (dup.has_value()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "function " + fn.name + " has duplicate parameter name: " + *dup);
  }
  if (got < required || got > fn.params.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "function " + fn.name + " expects between " +
                           std::to_string(required) + " and " +
                           std::to_string(fn.params.size()) +
                           " arguments but got " + std::to_string(got));
  }
  return Status::kSuccess;
}

StatusOr<Value> EvalWithContext(const Expression& expr, const Row& row,
                                const Schema& schema,
                                EvaluationContext* context) {
  return context != nullptr ? expr->TryEvaluate(row, schema, *context)
                            : expr->TryEvaluate(row, schema);
}

StatusOr<SqlUdfBinding> FillUdfBinding(const SqlScalarFunction& fn,
                                       std::vector<Value> arguments,
                                       EvaluationContext* context) {
  std::vector<Column> columns;
  columns.reserve(fn.params.size());
  for (size_t i = 0; i < arguments.size(); ++i) {
    columns.emplace_back(fn.params[i], arguments[i].type);
  }
  Row row(std::move(arguments));
  while (row.values_.size() < fn.params.size()) {
    const size_t pos = row.values_.size();
    if (pos >= fn.defaults.size() || !fn.defaults[pos]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "missing required argument to function " + fn.name);
    }
    const Schema scope_schema("", columns);
    ASSIGN_OR_RETURN(
        Value, evaluated,
        EvalWithContext(fn.defaults[pos], row, scope_schema, context));
    columns.emplace_back(fn.params[pos], evaluated.type);
    row.values_.push_back(std::move(evaluated));
  }
  return SqlUdfBinding{.row = std::move(row),
                       .schema = Schema("", std::move(columns))};
}

void AppendJsonQuoted(std::string& out, std::string_view text) {
  static constexpr std::string_view kHex = "0123456789abcdef";
  out.push_back('"');
  for (const char c : text) {
    const auto uc = static_cast<unsigned char>(c);
    if (c == '"' || c == '\\') {
      out.push_back('\\');
      out.push_back(c);
    } else if (uc < 0x20) {
      out.append("\\u00", 4);
      out.push_back(kHex[uc >> 4U]);
      out.push_back(kHex[uc & 0x0FU]);
    } else {
      out.push_back(c);
    }
  }
  out.push_back('"');
}

void AppendStructJsonValue(  // NOLINT(misc-no-recursion)
    std::string& out, const Value& value) {
  if (value.IsNull()) {
    out += "null";
    return;
  }
  switch (value.type) {
    case ValueType::kArray: {
      out += '[';
      bool first = true;
      for (const Value& elem : value.ArrayElements()) {
        if (!first) {
          out += ',';
        }
        first = false;
        AppendStructJsonValue(out, elem);
      }
      out += ']';
      return;
    }
    case ValueType::kStruct:
      out += EncodeStructJson(value.StructFields());
      return;
    case ValueType::kVarChar:
      if (value.IsCaseInsensitive()) {
        AppendJsonQuoted(out, FoldCaseForCollation(value.value.varchar_value));
      } else {
        AppendJsonQuoted(out, value.value.varchar_value);
      }
      return;
    case ValueType::kBytes:
      AppendJsonQuoted(out, value.value.varchar_value);
      return;
    case ValueType::kDate:
      AppendJsonQuoted(out, value.AsString());
      return;
    case ValueType::kInt64:
      if (value.IsUnsigned()) {
        AppendInteger(out, static_cast<uint64_t>(value.value.int_value));
      } else {
        AppendInteger(out, value.value.int_value);
      }
      return;
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      if (std::isnan(d)) {
        out += "\"NaN\"";
      } else if (std::isinf(d)) {
        out += (d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
      } else {
        std::array<char, 32> buf{};
        auto [end, ec] = std::to_chars(buf.data(), buf.data() + buf.size(), d);
        if (ec == std::errc()) {
          out.append(buf.data(), end);
        } else {
          out += std::to_string(d);
        }
      }
      return;
    }
    case ValueType::kNumeric:
      out += value.AsNumeric().ToString();
      return;
    default:
      out += value.AsString();
      return;
  }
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
  RETURN_IF_FAIL(ValidateUdfCall(function,
                                 FindDuplicateParamName(function.params),
                                 function.RequiredArgs(), arguments.size()));
  return FillUdfBinding(function, std::move(arguments), context);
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
  if (Status st = ValidateUdfCall(fn, compiled->duplicate_param,
                                  compiled->required_args, arguments.size());
      !st.ok()) {
    return st;
  }
  if (Status depth_status = SqlUdfDepthGuard::CheckAvailable();
      !depth_status.ok()) {
    return depth_status;
  }
  SqlUdfDepthGuard depth_guard;

  if (arguments.size() == fn.params.size()) {
    const bool matches = entry->cached_schema != nullptr &&
                         std::ranges::equal(entry->last_arg_types, arguments,
                                            {}, {}, &Value::type);
    std::shared_ptr<const Schema> schema_ptr = entry->cached_schema;
    if (!matches) {
      std::vector<Column> columns;
      columns.reserve(arguments.size());
      entry->last_arg_types.resize(arguments.size());
      for (size_t i = 0; i < arguments.size(); ++i) {
        entry->last_arg_types[i] = arguments[i].type;
        columns.emplace_back(fn.params[i], arguments[i].type);
      }
      schema_ptr = std::make_shared<const Schema>("", std::move(columns));
      entry->cached_schema = schema_ptr;
    }
    const Row scope_row(std::vector<Value>(arguments.begin(), arguments.end()));
    return EvalWithContext(fn.body, scope_row, *schema_ptr, context);
  }

  std::vector<Value> bound_values;
  bound_values.reserve(fn.params.size());
  bound_values.assign(arguments.begin(), arguments.end());
  auto binding = FillUdfBinding(fn, std::move(bound_values), context);
  if (!binding.HasValue()) {
    return binding.GetStatus();
  }
  return EvalWithContext(fn.body, binding.Value().row, binding.Value().schema,
                         context);
}

// CheckAvailable() runs before construction, so `>=` permits exactly
// kMaxUdfInvocationDepth nested invocations.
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
  std::string json_out = "{";
  constexpr size_t kEstimatedFieldBytes = 32;
  if (fields.size() <= (json_out.max_size() - 2) / kEstimatedFieldBytes) {
    json_out.reserve(2 + (fields.size() * kEstimatedFieldBytes));
  }
  bool first = true;
  for (const auto& [name, value] : fields) {
    if (!first) {
      json_out += ',';
    }
    first = false;
    AppendJsonQuoted(json_out, name);
    json_out += ':';
    AppendStructJsonValue(json_out, value);
  }
  json_out += '}';
  return json_out;
}

}  // namespace tinylamb
