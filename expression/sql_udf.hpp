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

// A materialized SQL scalar UDF created by
//   CREATE [TEMP] FUNCTION name(p1 [, p2 ...]) [RETURNS T] AS (body)
// Parameter references inside `body` are ColumnValue nodes whose column name
// matches a parameter name; invocation evaluates the arguments once, binds the
// resulting values to a synthetic single-row scope and evaluates the body
// against it.  This gives GoogleSQL call semantics: every argument expression
// is evaluated exactly once per invocation, so volatile calls (RAND()) inside
// an argument observe one value at all reference sites.
struct SqlScalarFunction {
  std::string name;                 // lower-cased function name
  std::vector<std::string> params;  // lower-cased parameter names
  // Parallel to `params`; null entries are required parameters, non-null
  // entries are DEFAULT expressions evaluated left-to-right against already
  // bound preceding parameters when the call omits them.
  std::vector<Expression> defaults;
  Expression body;

  [[nodiscard]] size_t RequiredArgs() const {
    size_t required = 0;
    // Positional arguments may omit only a suffix consisting of defaults.
    // Missing metadata denotes a required parameter as well.
    for (size_t i = 0; i < params.size(); ++i) {
      if (i >= defaults.size() || !defaults[i]) {
        required = i + 1;
      }
    }
    return required;
  }
};

// Registers or replaces a scalar SQL UDF definition.  Thread-safe.
void RegisterSqlScalarFunction(SqlScalarFunction function);

// Looks a scalar SQL UDF up by lower-cased name.  Thread-safe; returns a copy
// so callers never hold references into the registry across evaluations.
[[nodiscard]] std::optional<SqlScalarFunction> FindSqlScalarFunction(
    std::string_view lower_name);

// Binds evaluated argument values to the parameter names of `function`,
// producing the synthetic single-row scope the body evaluates against.
// Trailing defaults are evaluated left-to-right with access to preceding
// bound parameters; wrong argument counts return InvalidArgument.
struct SqlUdfBinding {
  Row row;
  Schema schema;
};

[[nodiscard]] StatusOr<SqlUdfBinding> BindSqlUdfArguments(
    const SqlScalarFunction& function, std::vector<Value> arguments,
    EvaluationContext* context = nullptr);

// Looks up and evaluates a registered SQL scalar UDF without copying the
// function descriptor or re-acquiring the registry lock on repeated lookups
// within a thread.  Returns std::nullopt when no UDF matches `lower_name`.
[[nodiscard]] std::optional<StatusOr<Value>> TryEvaluateSqlScalarFunction(
    std::string_view lower_name, std::span<const Value> arguments,
    EvaluationContext* context = nullptr);

// RAII invocation-depth accounting shared by every evaluation path so a
// recursive UDF fails with a diagnostic instead of exhausting the C++ stack.
class SqlUdfDepthGuard {
 public:
  SqlUdfDepthGuard();
  ~SqlUdfDepthGuard();
  SqlUdfDepthGuard(const SqlUdfDepthGuard&) = delete;
  SqlUdfDepthGuard& operator=(const SqlUdfDepthGuard&) = delete;
  SqlUdfDepthGuard(SqlUdfDepthGuard&&) = delete;
  SqlUdfDepthGuard& operator=(SqlUdfDepthGuard&&) = delete;

  [[nodiscard]] static int CurrentDepth();
  // Depth precondition: check this before constructing the guard instead of
  // relying on a throwing ctor.
  [[nodiscard]] static Status CheckAvailable();
};

// Encodes one struct value as the engine's canonical struct text: a JSON
// object with one entry per field.  Shared by the AST evaluator and the
// relational interpreter so both produce byte-identical output for the
// deferred STRUCT(...) constructor (__struct_json__).
[[nodiscard]] std::string EncodeStructJson(
    const std::vector<std::pair<std::string, Value>>& fields);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_SQL_UDF_HPP
