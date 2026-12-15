/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_SQL_UDF_HPP
#define TINYLAMB_EXPRESSION_SQL_UDF_HPP

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "expression/expression.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

struct SqlScalarFunction {
  std::string name;                 // lower-cased function name
  std::vector<std::string> params;  // lower-cased parameter names
  // Parallel to `params`; null entries are required parameters.
  std::vector<Expression> defaults;
  Expression body;

  [[nodiscard]] size_t RequiredArgs() const {
    size_t required = 0;
    for (size_t i = 0; i < params.size(); ++i) {
      if (i >= defaults.size() || !defaults[i]) {
        required = i + 1;
      }
    }
    return required;
  }
};

void RegisterSqlScalarFunction(SqlScalarFunction function);
[[nodiscard]] std::optional<SqlScalarFunction> FindSqlScalarFunction(
    std::string_view lower_name);

struct SqlUdfBinding {
  Row row;
  Schema schema;
};

[[nodiscard]] StatusOr<SqlUdfBinding> BindSqlUdfArguments(
    const SqlScalarFunction& function, std::vector<Value> arguments,
    EvaluationContext* context = nullptr);

[[nodiscard]] std::optional<StatusOr<Value>> TryEvaluateSqlScalarFunction(
    std::string_view lower_name, std::span<const Value> arguments,
    EvaluationContext* context = nullptr);

class SqlUdfDepthGuard {
 public:
  SqlUdfDepthGuard();
  ~SqlUdfDepthGuard();
  SqlUdfDepthGuard(const SqlUdfDepthGuard&) = delete;
  SqlUdfDepthGuard& operator=(const SqlUdfDepthGuard&) = delete;
  SqlUdfDepthGuard(SqlUdfDepthGuard&&) = delete;
  SqlUdfDepthGuard& operator=(SqlUdfDepthGuard&&) = delete;

  [[nodiscard]] static int CurrentDepth();
  [[nodiscard]] static Status CheckAvailable();
};

// Canonical JSON object serialization shared with __struct_json__.
[[nodiscard]] std::string EncodeStructJson(
    const std::vector<std::pair<std::string, Value>>& fields);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_SQL_UDF_HPP
