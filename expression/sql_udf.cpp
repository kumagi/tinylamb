/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sql_udf.hpp"

#include <array>
#include <charconv>
#include <cmath>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/json_text.hpp"
#include "type/collation.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr int kMaxUdfInvocationDepth = 64;
thread_local int tls_udf_depth = 0;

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
        json_text::AppendJsonString(
            out, FoldCaseForCollation(value.value.varchar_value));
      } else {
        json_text::AppendJsonString(out, value.value.varchar_value);
      }
      return;
    case ValueType::kBytes:
      json_text::AppendJsonString(out, value.value.varchar_value);
      return;
    case ValueType::kDate:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
      json_text::AppendJsonString(out, value.AsString());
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

std::optional<SqlScalarFunction> FindSqlScalarFunction(
    std::string_view /*lower_name*/) {
  return std::nullopt;
}

std::optional<StatusOr<Value>> TryEvaluateSqlScalarFunction(
    std::string_view /*lower_name*/, std::span<const Value> /*arguments*/,
    EvaluationContext* /*context*/) {
  return std::nullopt;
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
    json_text::AppendJsonString(json_out, name);
    json_out += ':';
    AppendStructJsonValue(json_out, value);
  }
  json_out += '}';
  return json_out;
}

}  // namespace tinylamb
