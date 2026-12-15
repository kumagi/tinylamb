/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SQL_TEMPLATE_HPP
#define TINYLAMB_SQL_TEMPLATE_HPP

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/status_or.hpp"
#include "type/value.hpp"

namespace tinylamb {

class Statement;

struct SqlTemplate {
  std::string fingerprint;
  std::vector<Value> parameters;
  bool templatable{false};
};

struct ParameterizedTemplatePlan {
  std::string fingerprint;
  std::vector<Value> base_parameters;
  // Nullopt means an inline literal in the SQL text; otherwise the 0-based
  // index into the caller's parameter vector for that `$N` slot.
  std::vector<std::optional<size_t>> dollar_slot_indices;
  size_t required_parameter_count{0};
  bool templatable{false};
  // Parseable SQL with safe placeholder constants for bindable slots; differs
  // from `expanded_sql` e.g. when a negative scalar is normalized to `0` so
  // GoogleSQL produces a single ConstantValue leaf without UnaryMinus.
  std::string parse_sql;
  // Exact literal expansion of the input SQL with `$1..$N` substituted.
  std::string expanded_sql;
};

SqlTemplate ExtractSqlTemplate(std::string_view sql);

// Expands 1-based `$1..$N` placeholders outside strings, identifiers, and
// comments using 0-based `parameters[i]`. Returns kInvalidArgument when any
// `$N` placeholder is out of range (including `$0`).
StatusOr<ParameterizedTemplatePlan> ExpandDollarParameters(
    std::string_view sql, const std::vector<Value>& parameters);

// Materializes template slot values for a prepared parameterized plan using
// fresh 0-based `parameters` without re-scanning or re-formatting SQL text.
StatusOr<std::vector<Value>> BindParameterizedSlots(
    const ParameterizedTemplatePlan& plan,
    const std::vector<Value>& parameters);

// Rebinds literal slots without executing the statement.  Every failure,
// including an invalid DATE parameter, is kept inside the returned StatusOr:
// BindExpression uses Value::TryDate rather than letting Value::Date throw
// across this boundary.  Callers need no try/catch.
StatusOr<std::unique_ptr<Statement>> BindStatementLiterals(
    const Statement& statement, const std::vector<Value>& parameters);

}  // namespace tinylamb

#endif  // TINYLAMB_SQL_TEMPLATE_HPP
