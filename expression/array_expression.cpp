/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/array_expression.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <initializer_list>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/cast_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::string Upper(std::string text) {
  for (char& c : text) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return text;
}

bool InSet(std::string_view s, std::initializer_list<std::string_view> list) {
  return std::ranges::find(list, s) != list.end();
}

constexpr const char* kMismatchMsg =
    "array element type does not match the declared element type";

std::string CanonicalSqlElem(std::string_view s) {
  std::string u = Upper(std::string(s));
  if (InSet(u, {"FLOAT64", "FLOAT", "FLOAT32", "REAL"})) {
    return "DOUBLE";
  }
  if (InSet(u, {"BIGINT", "INT64", "INT", "INTEGER"})) {
    return "INT64";
  }
  if (InSet(u, {"VARCHAR", "TEXT", "CHAR"})) {
    return "STRING";
  }
  return u;
}

StatusOr<Value> TryCoerceArrayElement(Value value, std::string_view sql_type) {
  if (value.IsNull()) {
    return value;
  }
  const std::string type = Upper(std::string(sql_type));
  if ((type == "BOOL" || type == "BOOLEAN") &&
      (value.type == ValueType::kInt64 || value.type == ValueType::kDouble)) {
    if (value.type == ValueType::kInt64 &&
        (value.value.int_value == 0 || value.value.int_value == 1)) {
      return value;
    }
    if (value.type == ValueType::kDouble &&
        (value.value.double_value == 0.0 || value.value.double_value == 1.0)) {
      return Value(static_cast<int64_t>(value.value.double_value));
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "ARRAY<BOOL> element must be 0 or 1");
  }
  if (InSet(type, {"FLOAT", "FLOAT32", "FLOAT64", "DOUBLE"})) {
    if (value.type == ValueType::kInt64) {
      return Value(value.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(value.value.int_value))
                       : static_cast<double>(value.value.int_value));
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  }
  if (InSet(type, {"NUMERIC", "DECIMAL", "BIGNUMERIC", "BIGDECIMAL"}) &&
      value.type == ValueType::kInt64) {
    return Value::Numeric(
        value.IsUnsigned()
            ? Numeric128::FromUint64(
                  static_cast<uint64_t>(value.value.int_value), 0)
            : Numeric128::FromInt64(value.value.int_value, 0));
  }
  if (type == "DATE" && value.type == ValueType::kVarChar) {
    return Value::TryDate(value.value.varchar_value);
  }
  const std::string_view bare =
      std::string_view(type).substr(0, type.find('('));
  if (value.type == ValueType::kVarChar) {
    if (bare == "INTERVAL" && value.IsInterval()) {
      ASSIGN_OR_RETURN(IntervalValue, iv,
                       IntervalValue::TryParse(value.value.varchar_value));
      return Value::Interval(iv);
    }
    if (!value.IsInterval() && !value.IsJson()) {
      if (bare == "TIMESTAMP") {
        return TryCastScalarText(value.value.varchar_value,
                                 ValueType::kTimestamp);
      }
      if (bare == "DATETIME") {
        return TryCastScalarText(value.value.varchar_value,
                                 ValueType::kDatetime);
      }
      if (bare == "TIME") {
        return TryCastScalarText(value.value.varchar_value, ValueType::kTime);
      }
    }
  }
  if (type.starts_with("ARRAY<") && value.IsArray()) {
    const size_t close = type.rfind('>');
    if (close != std::string::npos && close > 6) {
      const std::string inner = type.substr(6, close - 6);
      const std::string actual = Upper(value.ArrayElementSqlType());
      if (!actual.empty() &&
          CanonicalSqlElem(actual) != CanonicalSqlElem(inner)) {
        return StatusError(StatusCode::kInvalidArgument, kMismatchMsg);
      }
      std::vector<Value> coerced_elements;
      coerced_elements.reserve(value.ArrayElements().size());
      for (const Value& elem : value.ArrayElements()) {
        ASSIGN_OR_RETURN(Value, coerced, TryCoerceArrayElement(elem, inner));
        coerced_elements.push_back(std::move(coerced));
      }
      return Value::Array(std::move(coerced_elements), inner);
    }
  }
  std::optional<ValueType> expected;
  if (InSet(bare, {"INT64", "INT32", "INT", "INTEGER", "INT16", "SMALLINT",
                   "INT8", "TINYINT", "BIGINT", "BOOL", "BOOLEAN", "UINT64",
                   "UINT32", "UINT16", "UINT8"})) {
    expected = ValueType::kInt64;
  } else if (InSet(bare, {"FLOAT64", "FLOAT", "FLOAT32", "DOUBLE", "REAL"})) {
    expected = ValueType::kDouble;
  } else if (InSet(bare, {"NUMERIC", "DECIMAL", "BIGNUMERIC", "BIGDECIMAL"})) {
    expected = ValueType::kNumeric;
  } else if (bare == "BYTES") {
    expected = ValueType::kBytes;
  } else if (InSet(bare,
                   {"STRING", "VARCHAR", "TEXT", "CHAR", "JSON", "PROTO"})) {
    expected = ValueType::kVarChar;
  } else if (type == "STRUCT" || type.starts_with("STRUCT<")) {
    expected = ValueType::kStruct;
  } else if (bare == "DATE") {
    expected = ValueType::kDate;
  } else if (bare == "TIMESTAMP") {
    expected = ValueType::kTimestamp;
  } else if (bare == "DATETIME") {
    expected = ValueType::kDatetime;
  } else if (bare == "TIME") {
    expected = ValueType::kTime;
  } else if (bare == "INTERVAL") {
    expected = ValueType::kInterval;
  } else if (bare.starts_with("ARRAY<")) {
    expected = ValueType::kArray;
  }
  if ((expected.has_value() && value.type != *expected) ||
      (bare == "INTERVAL" && !value.IsInterval()) ||
      (InSet(bare, {"STRING", "VARCHAR", "TEXT", "CHAR"}) &&
       value.IsInterval())) {
    return StatusError(StatusCode::kInvalidArgument, kMismatchMsg);
  }
  return value;
}

std::optional<std::string> InferValueSqlType(const Value& v, size_t depth = 0) {
  if (v.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return std::nullopt;
  }
  switch (v.type) {
    case ValueType::kVarChar:
      return v.IsInterval() ? "INTERVAL" : (v.IsJson() ? "JSON" : "STRING");
    case ValueType::kBytes:
      return "BYTES";
    case ValueType::kInt64:
      return v.IsUnsigned() ? "UINT64"
                            : (v.Collation() == 4 ? "BOOL" : "INT64");
    case ValueType::kNumeric:
      return "NUMERIC";
    case ValueType::kDouble:
      return "DOUBLE";
    case ValueType::kDate:
      return "DATE";
    case ValueType::kTimestamp:
      return "TIMESTAMP";
    case ValueType::kDatetime:
      return "DATETIME";
    case ValueType::kTime:
      return "TIME";
    case ValueType::kInterval:
      return "INTERVAL";
    case ValueType::kArray:
      return "ARRAY<" + v.ArrayElementSqlType() + ">";
    case ValueType::kStruct: {
      const auto& fields = v.StructFields();
      std::string out = "STRUCT<";
      for (size_t i = 0; i < fields.size(); ++i) {
        auto ft = InferValueSqlType(fields[i].second, depth + 1);
        if (!ft.has_value()) {
          return std::nullopt;
        }
        if (i != 0U) {
          out += ", ";
        }
        out += *ft;
      }
      out.push_back('>');
      return out;
    }
    case ValueType::kNull:
      return std::nullopt;
  }
  return std::nullopt;
}

template <typename... Args>
StatusOr<Value> TryBuildArray(const std::vector<Expression>& elements,
                              const std::string& declared_type,
                              Args&&... args) {
  std::vector<Value> values;
  values.reserve(elements.size());
  std::string inferred_type = declared_type;
  const bool refine_bare_struct =
      declared_type.empty() || Upper(declared_type) == "STRUCT";
  for (const Expression& element : elements) {
    if (element == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY element expression is null");
    }
    ASSIGN_OR_RETURN(Value, v, element->TryEvaluate(args...));
    if (declared_type.empty() && !v.IsNull()) {
      if (inferred_type.empty()) {
        inferred_type = v.type == ValueType::kVarChar
                            ? (v.IsInterval() ? "INTERVAL" : "STRING")
                            : (v.type == ValueType::kInt64
                                   ? (v.IsUnsigned() ? "UINT64" : "INT64")
                                   : InferValueSqlType(v).value_or("STRUCT"));
      } else if (v.type == ValueType::kInt64 && v.IsUnsigned() &&
                 inferred_type == "INT64") {
        inferred_type = "UINT64";
      } else if (v.type == ValueType::kNumeric &&
                 InSet(inferred_type, {"INT64", "UINT64"})) {
        inferred_type = "NUMERIC";
      } else if (v.type == ValueType::kDouble &&
                 InSet(inferred_type, {"INT64", "UINT64", "NUMERIC"})) {
        inferred_type = "DOUBLE";
      }
    } else if (refine_bare_struct && Upper(inferred_type) == "STRUCT" &&
               v.type == ValueType::kStruct) {
      if (auto refined = InferValueSqlType(v); refined.has_value()) {
        inferred_type = std::move(*refined);
      }
    }
    values.push_back(std::move(v));
  }
  if (inferred_type.empty()) {
    inferred_type = "INT64";
  }
  for (auto& val : values) {
    ASSIGN_OR_RETURN(Value, coerced,
                     TryCoerceArrayElement(std::move(val), inferred_type));
    val = std::move(coerced);
  }
  return Value::Array(std::move(values), inferred_type);
}
}  // namespace

StatusOr<Value> ArrayExpression::TryEvaluate(const Row& row,
                                             const Schema& schema) const {
  return TryBuildArray(elements_, element_sql_type_, row, schema);
}

StatusOr<Value> ArrayExpression::TryEvaluate(const Row* left,
                                             const Schema& left_schema,
                                             const Row* right,
                                             const Schema& right_schema) const {
  return TryBuildArray(elements_, element_sql_type_, left, left_schema, right,
                       right_schema);
}

StatusOr<Value> ArrayExpression::TryEvaluate(const Row& row,
                                             const Schema& schema,
                                             EvaluationContext& context) const {
  return TryBuildArray(elements_, element_sql_type_, row, schema, context);
}

// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
Value ArrayExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "ArrayExpression::Evaluate");
}

Value ArrayExpression::Evaluate(const Row* left, const Schema& left_schema,
                                const Row* right,
                                const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "ArrayExpression::Evaluate");
}

Value ArrayExpression::Evaluate(const Row& row, const Schema& schema,
                                EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "ArrayExpression::Evaluate");
}

std::string ArrayExpression::ToString() const {
  std::string out = "ARRAY<" + element_sql_type_ + ">[";
  for (size_t i = 0; i < elements_.size(); ++i) {
    if (i != 0) {
      out += ", ";
    }
    out += elements_[i] ? elements_[i]->ToString() : std::string("<null>");
  }
  return out + "]";
}

void ArrayExpression::Dump(std::ostream& o) const { o << ToString(); }

std::unordered_set<ColumnName> ArrayExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> columns;
  for (const Expression& element : elements_) {
    if (element) {
      columns.merge(element->TouchedColumns());
    }
  }
  return columns;
}

}  // namespace tinylamb
