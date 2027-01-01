/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/aggregate_expression.hpp"

#include <algorithm>
#include <ostream>
#include <string>
#include <unordered_set>

#include "expression/expression.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

template <typename... Schemas>
Type AggregateResultType(AggregationType type, const Expression& child,
                         PartialAggMode partial_mode,
                         const std::string& elem_type,
                         const Schemas&... schemas) {
  if (partial_mode == PartialAggMode::kPartial ||
      partial_mode == PartialAggMode::kCombine) {
    return {TypeTag::kBytes};
  }
  if (partial_mode == PartialAggMode::kFinal) {
    const bool is_numeric = elem_type == "NUMERIC" || elem_type == "BIGNUMERIC";
    if (type == AggregationType::kSum) {
      if (elem_type == "FLOAT64" || elem_type == "DOUBLE") {
        return {TypeTag::kDouble};
      }
      if (is_numeric) {
        return {TypeTag::kNumeric};
      }
      return {TypeTag::kBigInt};
    }
    if (type == AggregationType::kAvg) {
      return is_numeric ? Type{TypeTag::kNumeric} : Type{TypeTag::kDouble};
    }
  }
  if (type == AggregationType::kAvg && child &&
      child->ResultType(schemas...).GetType() == TypeTag::kNumeric) {
    return {TypeTag::kNumeric};
  }
  if (const auto kind = CanonicalAggregateResultKind(type); kind.has_value()) {
    switch (*kind) {
      case ValueType::kInt64:
        return {TypeTag::kBigInt};
      case ValueType::kDouble:
        return {TypeTag::kDouble};
      case ValueType::kNumeric:
        return {TypeTag::kNumeric};
      case ValueType::kVarChar:
        return {TypeTag::kVarChar};
      case ValueType::kArray:
        return {TypeTag::kArray};
      default:
        break;
    }
  }
  return child ? child->ResultType(schemas...) : Type{TypeTag::kBigInt};
}

}  // namespace

std::unordered_set<ColumnName> AggregateExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> columns;
  auto add = [&](const Expression& expr) {
    if (expr) {
      columns.merge(expr->TouchedColumns());
    }
  };
  add(child_);
  add(having_cond_);
  add(where_filter_);
  add(row_weight_);
  add(secondary_arg_);
  for (const auto& term : inner_order_by_) {
    add(term.expression);
  }
  for (const Expression& argument : trailing_args_) {
    add(argument);
  }
  for (const Expression& key : inner_group_by_) {
    add(key);
  }
  return columns;
}

StatusOr<Value> AggregateExpression::TryEvaluate(
    const Row& /*row*/, const Schema& /*schema*/) const {
  // This method must not be called directly: the value of an aggregate
  // expression is calculated by the aggregator.
  return StatusError(StatusCode::kRuntimeError,
                     "aggregate expression cannot be evaluated directly");
}

Value AggregateExpression::Evaluate(const Row& row,
                                    const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema),
                       "AggregateExpression::Evaluate");
}

Type AggregateExpression::ResultType(const Schema& schema) const {
  return AggregateResultType(type_, child_, partial_mode_,
                             array_element_sql_type_, schema);
}

Type AggregateExpression::ResultType(const Schema& left,
                                     const Schema& right) const {
  return AggregateResultType(type_, child_, partial_mode_,
                             array_element_sql_type_, left, right);
}

std::string AggregateExpression::ToString() const {
  std::string out = ::tinylamb::ToString(type_) + "(" +
                    (distinct_ ? "DISTINCT " : "") +
                    (child_ ? child_->ToString() : "*");
  for (const Expression& argument : trailing_args_) {
    if (argument) {
      out += ", " + argument->ToString();
    }
  }
  if (secondary_arg_) {
    // Quote a string delimiter so the rendered SQL is re-parseable.
    std::string delim = secondary_arg_->ToString();
    if (secondary_arg_->Type() == TypeTag::kConstantValue) {
      std::string quoted = "\"";
      quoted.reserve((delim.size() * 2) + 2);
      for (char c : delim) {
        if (c == '"' || c == '\\') {
          quoted += '\\';  // NOLINT(readability-braces-around-statements)
        }
        quoted += c;
      }
      quoted += '"';
      delim = std::move(quoted);
    }
    out += ", " + delim;
  }
  if (null_handling_ == NullHandling::kIgnore) {
    out += " IGNORE NULLS";
  } else if (null_handling_ == NullHandling::kRespect) {
    out += " RESPECT NULLS";
  }
  if (where_filter_) {
    out += " WHERE " + where_filter_->ToString();
  }
  if (row_weight_) {
    out += " WEIGHT " + row_weight_->ToString();
  }
  // A hand-built tree may carry a modifier before its condition is attached.
  // Do not emit a dangling HAVING clause for that incomplete node.
  if (having_ != AggregateHavingModifier::kNone && having_cond_) {
    out += having_ == AggregateHavingModifier::kMax ? " HAVING MAX "
                                                    : " HAVING MIN ";
    out += having_cond_->ToString();
  }
  if (inner_limit_.has_value()) {
    out += " LIMIT " + std::to_string(*inner_limit_);
  }
  // Keep inner GROUP BY / ORDER BY in the canonical dedup key, using "<null>"
  // placeholders so null slots do not collapse onto shorter lists (T4808).
  if (std::ranges::any_of(inner_group_by_,
                          [](const Expression& k) { return k != nullptr; })) {
    out += " GROUP BY ";
    for (size_t i = 0; i < inner_group_by_.size(); ++i) {
      out += (i == 0 ? "" : ", ");
      out += inner_group_by_[i] ? inner_group_by_[i]->ToString() : "<null>";
    }
  }
  if (std::ranges::any_of(inner_order_by_, [](const WindowOrderTerm& t) {
        return t.expression != nullptr;
      })) {
    out += " ORDER BY ";
    for (size_t i = 0; i < inner_order_by_.size(); ++i) {
      const WindowOrderTerm& term = inner_order_by_[i];
      out += (i == 0 ? "" : ", ");
      if (!term.expression) {
        out += "<null>";
        continue;
      }
      out += term.expression->ToString();
      if (!term.ascending) {
        out += " DESC";
      }
      if (term.nulls_first.has_value()) {
        out += *term.nulls_first ? " NULLS FIRST" : " NULLS LAST";
      }
    }
  }
  if (partial_mode_ == PartialAggMode::kPartial) {
    out += " PARTIAL";
  } else if (partial_mode_ == PartialAggMode::kCombine) {
    out += " COMBINE";
  } else if (partial_mode_ == PartialAggMode::kFinal) {
    out += " FINAL";
  }
  return out + ")";
}

void AggregateExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
