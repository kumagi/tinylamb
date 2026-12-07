/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/array_expression.hpp"

#include <cctype>
#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

std::string Upper(std::string text) {
  for (char& c : text) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return text;
}

StatusOr<Value> TryCoerceArrayElement(Value value, std::string_view sql_type) {
  if (value.IsNull()) {
    return value;
  }
  const std::string type = Upper(std::string(sql_type));
  if (type == "BOOL" || type == "BOOLEAN") {
    if (value.type == ValueType::kInt64) {
      const int64_t v = value.value.int_value;
      if (v == 0 || v == 1) {
        return value;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY<BOOL> element must be 0 or 1");
    }
    if (value.type == ValueType::kDouble) {
      // Accept the numeric BOOL literals 0.0 / 1.0 just like 0 / 1 so the
      // spelling of a literal does not decide whether ARRAY<BOOL> parses.
      const double d = value.value.double_value;
      if (d == 0.0 || d == 1.0) {
        return Value(static_cast<int64_t>(d));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY<BOOL> element must be 0 or 1");
    }
  }
  if (type == "FLOAT" || type == "FLOAT32" || type == "FLOAT64" ||
      type == "DOUBLE") {
    if (value.type == ValueType::kInt64) {
      // An unsigned UINT64 shares the signed bit pattern; read it as uint64
      // so 2^64-1 becomes 18446744073709551616.0, not -1.0.
      return Value(value.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(value.value.int_value))
                       : static_cast<double>(value.value.int_value));
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  }
  if (type == "NUMERIC" || type == "DECIMAL" || type == "BIGNUMERIC" ||
      type == "BIGDECIMAL") {
    if (value.type == ValueType::kInt64) {
      return Value::Numeric(
          value.IsUnsigned()
              ? Numeric128::FromUint64(
                    static_cast<uint64_t>(value.value.int_value), 0)
              : Numeric128::FromInt64(value.value.int_value, 0));
    }
  }
  if (type == "DATE" && value.type == ValueType::kVarChar) {
    return Value::TryDate(value.value.varchar_value);
  }
  if (type.starts_with("ARRAY<") && value.IsArray()) {
    // Recursively validate and coerce nested arrays. In particular, an empty
    // array has no values to expose a wrong element type, so its declared tag
    // must be checked and an untyped empty array must inherit this context.
    const size_t close = type.rfind('>');
    if (close != std::string::npos && close > 6) {
      const std::string inner = type.substr(6, close - 6);
      auto canonical_sql_elem = [](std::string_view s) -> std::string {
        std::string u = Upper(std::string(s));
        if (u == "FLOAT64" || u == "FLOAT" || u == "FLOAT32" || u == "REAL") {
          return "DOUBLE";
        }
        if (u == "BIGINT" || u == "INT64" || u == "INT" || u == "INTEGER") {
          return "INT64";
        }
        if (u == "VARCHAR" || u == "TEXT" || u == "CHAR") {
          return "STRING";
        }
        return u;
      };
      const std::string actual_element_type =
          Upper(value.ArrayElementSqlType());
      if (!actual_element_type.empty() &&
          canonical_sql_elem(actual_element_type) !=
              canonical_sql_elem(inner)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "array element type does not match the declared element type");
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
  // The inferred/declared element type must actually hold: silently keeping
  // a mismatched storage type would diverge the array's element_sql_type tag
  // from its contents (GoogleSQL rejects these mixes).  Only the
  // unambiguous scalar tags are enforced; parameterized spellings
  // (STRING(10), NUMERIC(10,2), ...) stay unvalidated at rewrite time.
  const std::string bare = type.substr(0, type.find('('));
  std::optional<ValueType> expected;
  if (bare == "INT64" || bare == "INT32" || bare == "INT" ||
      bare == "INTEGER" || bare == "INT16" || bare == "SMALLINT" ||
      bare == "INT8" || bare == "TINYINT" || bare == "BIGINT" ||
      bare == "BOOL" || bare == "BOOLEAN" || bare == "UINT64" ||
      bare == "UINT32" || bare == "UINT16" || bare == "UINT8") {
    expected = ValueType::kInt64;
  } else if (bare == "FLOAT64" || bare == "FLOAT" || bare == "FLOAT32" ||
             bare == "DOUBLE" || bare == "REAL") {
    expected = ValueType::kDouble;
  } else if (bare == "NUMERIC" || bare == "DECIMAL" || bare == "BIGNUMERIC" ||
             bare == "BIGDECIMAL") {
    expected = ValueType::kNumeric;
  } else if (bare == "BYTES") {
    expected = ValueType::kBytes;
  } else if (bare == "STRING" || bare == "VARCHAR" || bare == "TEXT" ||
             bare == "CHAR" || bare == "JSON" || bare == "TIMESTAMP" ||
             bare == "TIME" || bare == "DATETIME" || bare == "INTERVAL" ||
             bare == "PROTO") {
    expected = ValueType::kVarChar;
  } else if (type == "STRUCT" || type.starts_with("STRUCT<")) {
    expected = ValueType::kStruct;
  } else if (bare == "DATE") {
    expected = ValueType::kDate;
  } else if (bare.starts_with("ARRAY<")) {
    expected = ValueType::kArray;
  }
  if (expected.has_value() && value.type != *expected) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  if (bare == "INTERVAL" && !value.IsInterval()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  if ((bare == "STRING" || bare == "VARCHAR" || bare == "TEXT" ||
       bare == "CHAR") &&
      value.IsInterval()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  return value;
}

}  // namespace

namespace {

std::optional<std::string> InferValueSqlType(const Value& v, size_t depth = 0) {
  if (v.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return std::nullopt;
  }
  switch (v.type) {
    case ValueType::kVarChar:
      if (v.IsInterval()) {
        return std::string("INTERVAL");
      }
      if (v.IsJson()) {
        return std::string("JSON");
      }
      return std::string("STRING");
    case ValueType::kBytes:
      return std::string("BYTES");
    case ValueType::kInt64:
      if (v.IsUnsigned()) {
        return std::string("UINT64");
      }
      if (v.Collation() == 4) {
        return std::string("BOOL");
      }
      return std::string("INT64");
    case ValueType::kNumeric:
      return std::string("NUMERIC");
    case ValueType::kDouble:
      return std::string("DOUBLE");
    case ValueType::kDate:
      return std::string("DATE");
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
      if (v.type == ValueType::kVarChar) {
        if (inferred_type.empty()) {
          inferred_type = v.IsInterval() ? "INTERVAL" : "STRING";
        }
      } else if (v.type == ValueType::kBytes) {
        if (inferred_type.empty()) {
          inferred_type = "BYTES";
        }
      } else if (v.type == ValueType::kInt64) {
        if (inferred_type.empty()) {
          inferred_type = v.IsUnsigned() ? "UINT64" : "INT64";
        } else if (inferred_type == "INT64" && v.IsUnsigned()) {
          inferred_type = "UINT64";
        }
      } else if (v.type == ValueType::kNumeric) {
        if (inferred_type.empty() || inferred_type == "INT64" ||
            inferred_type == "UINT64") {
          inferred_type = "NUMERIC";
        }
      } else if (v.type == ValueType::kDouble) {
        if (inferred_type.empty() || inferred_type == "INT64" ||
            inferred_type == "UINT64" || inferred_type == "NUMERIC") {
          inferred_type = "DOUBLE";
        }
      } else if (v.type == ValueType::kDate) {
        if (inferred_type.empty()) {
          inferred_type = "DATE";
        }
      } else if (v.IsArray()) {
        if (inferred_type.empty()) {
          inferred_type = "ARRAY<" + v.ArrayElementSqlType() + ">";
        }
      } else if (v.type == ValueType::kStruct) {
        if (inferred_type.empty()) {
          auto refined = InferValueSqlType(v);
          inferred_type = refined.value_or("STRUCT");
        }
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
  std::ostringstream out;
  out << "ARRAY<" << element_sql_type_ << ">[";
  for (size_t i = 0; i < elements_.size(); ++i) {
    if (i != 0) {
      out << ", ";
    }
    out << (elements_[i] ? elements_[i]->ToString() : std::string("<null>"));
  }
  out << "]";
  return out.str();
}

void ArrayExpression::Dump(std::ostream& o) const { o << ToString(); }

std::unordered_set<ColumnName> ArrayExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> columns;
  for (const Expression& element : elements_) {
    if (!element) {
      continue;
    }
    auto touched = element->TouchedColumns();
    columns.insert(touched.begin(), touched.end());
  }
  return columns;
}

}  // namespace tinylamb
