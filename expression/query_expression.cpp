/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/query_expression.hpp"

#include <optional>
#include <ostream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb {

StatusOr<Value> TryEvaluateQuantifiedComparison(
    BinaryOperation op, QuantifierMode mode, const Value& test,
    const std::vector<Value>& rows) {
  const bool is_all = mode == QuantifierMode::kAll;
  // Collation resolution: an explicit case-insensitive collator on any
  // operand (test value or row) applies to the whole comparison set.
  bool any_ci = test.IsCaseInsensitive();
  for (const Value& candidate : rows) {
    any_ci = any_ci || candidate.IsCaseInsensitive();
  }
  const Value* active_test = &test;
  const std::vector<Value>* active_candidates = &rows;
  Value folded_test;
  std::vector<Value> folded_candidates;
  if (any_ci && test.type == ValueType::kVarChar) {
    folded_test = Value(FoldCase(test.value.varchar_value))
                      .WithCollation(test.Collation());
    folded_candidates = rows;
    for (Value& candidate : folded_candidates) {
      if (candidate.type == ValueType::kVarChar) {
        candidate = Value(FoldCase(candidate.value.varchar_value))
                        .WithCollation(candidate.Collation());
      }
    }
    active_test = &folded_test;
    active_candidates = &folded_candidates;
  }
  const Value& test_value = *active_test;
  const std::vector<Value>& candidates = *active_candidates;
  bool saw_unknown = false;
  // Collated LIKE rejects the '_' wildcard outright (validation error, not a
  // per-row UNKNOWN).
  if ((op == BinaryOperation::kLike || op == BinaryOperation::kNotLike) &&
      any_ci) {
    for (const Value& candidate : candidates) {
      if (!candidate.IsNull() && candidate.type == ValueType::kVarChar &&
          HasUnescapedLikeUnderscore(candidate.value.varchar_value)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "LIKE pattern has '_' which is not allowed when its operands "
            "have collation: " +
                std::string(candidate.value.varchar_value));
      }
    }
  }
  for (const Value& candidate : candidates) {
    Value result;
    if (!test_value.IsNull() && !candidate.IsNull()) {
      // Explicit collation conflict (e.g. `binary` vs `und:ci`) rejects, the
      // same gate the IN arm applies: silently folding both sides to CI would
      // contradict the ambiguity-rejects contract in type/collation.hpp.
      // Check it per candidate actually examined so that ANY's first TRUE
      // (ALL's first FALSE) short-circuits before a later conflicting row,
      // matching the `if (found) break;` rule of the IN arm.
      if (HaveConflictingCollations(test_value, candidate)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Collation conflict between the quantified "
                           "comparison operands");
      }
      ASSIGN_OR_RETURN(Value, compared,
                       TryEvaluateBinary(op, test_value, candidate));
      result = std::move(compared);
    }
    if (result.IsNull()) {
      saw_unknown = true;
      continue;
    }
    if (result.Truthy()) {
      if (!is_all) {
        return Value(true);
      }
    } else if (is_all) {
      return Value(false);
    }
  }
  return saw_unknown ? Value() : Value(is_all);
}

StatusOr<Value> QueryExpression::TryEvaluate(const Row& row,
                                             const Schema& schema) const {
  if (EvaluationContext* active = ActiveThreadEvaluationContext();
      active != nullptr) {
    return TryEvaluate(row, schema, *active);
  }
  return StatusError(StatusCode::kRuntimeError,
                     "query expression requires relational evaluation");
}

Value QueryExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "QueryExpression::Evaluate");
}

// Canonical subquery semantics, evaluated against the abstract context
// The shapes share one projection:
//   EXISTS        : emptiness of the projection (never UNKNOWN)
//   test IN (...) : SQL three-valued membership; a NULL test value or a NULL
//                   row value turns a miss into UNKNOWN, and negation applies
//                   three-valued NOT to that result
//   quantified    : x <op> ANY/ALL(...) with three-valued OR/AND combination
//   scalar        : first projected value, NULL when the subquery is empty
StatusOr<Value> QueryExpression::TryEvaluate(const Row& row,
                                             const Schema& schema,
                                             EvaluationContext& context) const {
  // AST ground truth (InExpression::TryMembership) evaluates the probe before
  // the candidate list. For the IN/quantified shapes consume test_ first so a
  // side-effecting probe is evaluated in the same order as on the AST path.
  std::optional<Value> test_value;
  if (test_ != nullptr) {
    ASSIGN_OR_RETURN(Value, probe, test_->TryEvaluate(row, schema, context));
    test_value = std::move(probe);
  }
  if (query_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "subquery expression has null query");
  }
  if (test_value && mode_ == QuantifierMode::kIn && !array_result_ &&
      !exists_) {
    if (auto hit = context.ProbeCachedIn(*query_, row, schema, *test_value)) {
      return negated_ && !hit->IsNull() ? Value(!hit->Truthy()) : *hit;
    }
  }
  StatusOr<EvaluationContext::SubqueryResult> rows =
      context.RunSubqueryWithSchema(*query_, &row, &schema);
  if (!rows.HasValue()) {
    return StatusError(rows.GetStatus().GetCode(),
                       "subquery execution failed: " +
                           std::string(tinylamb::ToString(rows.GetStatus())));
  }
  EvaluationContext::SubqueryResult subquery = std::move(rows).MoveValue();
  const size_t subquery_cols = subquery.column_count;
  const std::vector<Value> values = std::move(subquery.values);
  if (array_result_) {
    // Keep parity with the relational evaluator: an empty declared tag is
    // inferred from the produced elements first (a lambda-desugared
    // ARRAY_TRANSFORM returning strings must not be declared
    // ARRAY<INT64>), then the subquery's result schema, with INT64 as the
    // last resort for empty/all-NULL results.
    std::string element_type = array_element_sql_type_;
    if (element_type.empty()) {
      for (const Value& element : values) {
        if (!element.IsNull()) {
          element_type = std::string(ElementSqlTypeName(element.type));
          break;
        }
      }
      if (element_type.empty()) {
        element_type = std::move(subquery.element_type_hint);
      }
      if (element_type.empty()) {
        element_type = "INT64";
      }
    }
    return Value::Array(values, std::move(element_type));
  }
  if (exists_) {
    const bool any = !values.empty();
    return Value(negated_ ? !any : any);
  }
  if (test_) {
    if (!test_value.has_value()) {
      return StatusError(StatusCode::kRuntimeError,
                         "quantified comparison probe is missing");
    }
    Value probe = std::move(test_value.value());
    if (subquery_cols > 1 && !probe.IsStruct() && !probe.IsNull()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "Subquery of type IN must have only one output column");
    }
    if (mode_ != QuantifierMode::kIn) {
      return TryEvaluateQuantifiedComparison(op_, mode_, probe, values);
    }
    // Empty candidate set is decisive even when probe is NULL.
    bool saw_null = !values.empty() && probe.IsNull();
    for (const Value& candidate : values) {
      if (HaveConflictingCollations(probe, candidate)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Collation conflict between the IN operands");
      }
      if (candidate.IsNull()) {
        saw_null = true;
        continue;
      }
      if (!probe.IsNull()) {
        ASSIGN_OR_RETURN(
            Value, equal,
            TryEvaluateBinary(BinaryOperation::kEquals, probe, candidate));
        if (equal.IsNull()) {
          saw_null = true;
        } else if (equal.Truthy()) {
          return Value(!negated_);
        }
      }
    }
    return saw_null ? Value() : Value(negated_);
  }
  if (values.empty()) {
    return Value();
  }
  if (values.size() > 1) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Scalar subquery produced more than one row");
  }
  return values.front();
}

Value QueryExpression::Evaluate(const Row& row, const Schema& schema,
                                EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "QueryExpression::Evaluate");
}

// EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
Value EvaluateQuantifiedComparison(BinaryOperation op, QuantifierMode mode,
                                   const Value& test,
                                   const std::vector<Value>& rows) {
  return ExcShimUnwrap(TryEvaluateQuantifiedComparison(op, mode, test, rows),
                       "EvaluateQuantifiedComparison");
}

std::unordered_set<ColumnName> QueryExpression::TouchedColumns() const {
  return test_ ? test_->TouchedColumns() : std::unordered_set<ColumnName>{};
}

std::string QueryExpression::ToString() const {
  if (exists_) {
    return negated_ ? "NOT EXISTS(...)" : "EXISTS(...)";
  }
  if (test_) {
    if (mode_ == QuantifierMode::kAny || mode_ == QuantifierMode::kAll) {
      return test_->ToString() + " " + std::string(tinylamb::ToString(op_)) +
             (mode_ == QuantifierMode::kAny ? " ANY(...)" : " ALL(...)");
    }
    return test_->ToString() + (negated_ ? " NOT IN(...)" : " IN(...)");
  }
  if (array_result_) {
    return "ARRAY_SUBQUERY(...)";
  }
  return "SCALAR_SUBQUERY(...)";
}

void QueryExpression::Dump(std::ostream& output) const { output << ToString(); }

}  // namespace tinylamb
