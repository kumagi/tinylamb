/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_EXPRESSION_HPP
#define TINYLAMB_EXPRESSION_HPP

#include <iosfwd>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Schema;
struct Row;
class ColumnValue;
class BinaryExpression;
class ConstantValue;
class UnaryExpression;
class AggregateExpression;
class CaseExpression;
class InExpression;
class FunctionCallExpression;
class QueryExpression;
class IntervalExpression;
class ArrayExpression;
class CastExpression;
class WindowFunctionCallExpression;
class LambdaExpression;
class SelectStatement;
class EvaluationContext;

// How a QueryExpression combines projected subquery rows against its test
// value: plain membership (IN), three-valued ANY/SOME, or ALL.
enum class QuantifierMode : uint8_t {
  kIn,
  kAny,
  kAll,
};

class ExpressionBase {
 public:
  ExpressionBase() = default;
  virtual ~ExpressionBase() = default;
  ExpressionBase(const ExpressionBase&) = delete;
  ExpressionBase(ExpressionBase&&) = delete;
  ExpressionBase& operator=(const ExpressionBase&) = delete;
  ExpressionBase& operator=(ExpressionBase&&) = delete;
  // Issue 1314: expression node kind (TypeTag encodes both node kinds and data
  // types); ResultType() returns the SQL data type.
  [[nodiscard]] virtual TypeTag NodeKind() const = 0;
  [[nodiscard]] TypeTag Type() const { return NodeKind(); }
  [[nodiscard]] const ColumnValue& AsColumnValue() const;
  [[nodiscard]] ColumnValue& AsColumnValue();
  [[nodiscard]] const BinaryExpression& AsBinaryExpression() const;
  [[nodiscard]] const ConstantValue& AsConstantValue() const;
  [[nodiscard]] const UnaryExpression& AsUnaryExpression() const;
  [[nodiscard]] const AggregateExpression& AsAggregateExpression() const;
  [[nodiscard]] const CaseExpression& AsCaseExpression() const;
  [[nodiscard]] const InExpression& AsInExpression() const;
  [[nodiscard]] const FunctionCallExpression& AsFunctionCallExpression() const;
  [[nodiscard]] const QueryExpression& AsQueryExpression() const;
  [[nodiscard]] const IntervalExpression& AsIntervalExpression() const;
  [[nodiscard]] const ArrayExpression& AsArrayExpression() const;
  [[nodiscard]] const CastExpression& AsCastExpression() const;
  [[nodiscard]] const WindowFunctionCallExpression&
  AsWindowFunctionCallExpression() const;
  [[nodiscard]] const LambdaExpression& AsLambdaExpression() const;

  [[nodiscard]] virtual std::unordered_set<ColumnName> TouchedColumns() const;
  // True when this expression is a bounded-depth, immutable, subquery-free
  // scalar expression safe to evaluate via TryEvaluate(row, schema) against a
  // planner-time row sample without an EvaluationContext.
  [[nodiscard]] virtual bool IsSafeForSampleEval(int max_depth = 16) const {
    (void)max_depth;
    return false;
  }
  [[nodiscard]] virtual Value Evaluate(const Row& row,
                                       const Schema& schema) const = 0;
  // Fallback two-row/context overloads delegate safely instead of throwing
  // across Status boundaries.
  [[nodiscard]] virtual Value Evaluate(const Row* left, const Schema& schema,
                                       const Row* /*unused*/,
                                       const Schema& /*unused*/) const {
    return left == nullptr ? Value() : Evaluate(*left, schema);
  }
  [[nodiscard]] virtual Value Evaluate(const Row& row, const Schema& schema,
                                       EvaluationContext& /*unused*/) const {
    return Evaluate(row, schema);
  }

  [[nodiscard]] virtual StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema) const {
    try {
      return Evaluate(row, schema);
    } catch (...) {
      return StatusError(StatusCode::kRuntimeError,
                         "Evaluate(row, schema) threw");
    }
  }
  [[nodiscard]] virtual StatusOr<Value> TryEvaluate(
      const Row* left, const Schema& left_schema, const Row* right,
      const Schema& right_schema) const {
    try {
      return Evaluate(left, left_schema, right, right_schema);
    } catch (...) {
      return StatusError(StatusCode::kRuntimeError, "two-row Evaluate threw");
    }
  }
  [[nodiscard]] virtual StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema, EvaluationContext& context) const {
    try {
      return Evaluate(row, schema, context);
    } catch (...) {
      return StatusError(StatusCode::kRuntimeError,
                         "context-aware Evaluate threw");
    }
  }
  [[nodiscard]] virtual tinylamb::Type ResultType(
      const Schema& /*unused*/) const {
    return {TypeTag::kInvalid};
  }
  [[nodiscard]] virtual tinylamb::Type ResultType(
      const Schema& /*unused*/, const Schema& /*unused*/) const {
    return {TypeTag::kInvalid};
  }
  virtual Status Validate(EvaluationContext& /*unused*/,
                          const Schema& /*unused*/) const {
    return Status::kSuccess;
  }
  [[nodiscard]] virtual std::string ToString() const = 0;
  virtual void Dump(std::ostream& o) const = 0;
  friend std::ostream& operator<<(std::ostream& o, const ExpressionBase& e) {
    e.Dump(o);
    return o;
  }
};

using Expression = std::shared_ptr<ExpressionBase>;
Expression ColumnValueExp(const ColumnName& col_name);
Expression ColumnValueExp(std::string_view col_name);
Expression ConstantValueExp(const Value& v);
Expression BinaryExpressionExp(Expression left, BinaryOperation op,
                               Expression right);
Expression UnaryExpressionExp(Expression child, UnaryOperation op);
Expression AggregateExpressionExp(AggregationType type, Expression child,
                                  bool distinct = false);
Expression CaseExpressionExp(
    std::vector<std::pair<Expression, Expression>> when_clauses,
    Expression else_clause);
Expression InExpressionExp(Expression child, std::vector<Expression> list);
Expression FunctionCallExp(std::string func_name, std::vector<Expression> args);
Expression QueryExpressionExp(std::shared_ptr<SelectStatement> query,
                              Expression test = nullptr, bool exists = false,
                              bool negated = false,
                              BinaryOperation op = BinaryOperation::kEquals,
                              QuantifierMode mode = QuantifierMode::kIn);
Expression IntervalExpressionExp(int64_t amount, std::string unit,
                                 std::string raw_amount = "");
Expression ArrayExpressionExp(std::vector<Expression> elements,
                              std::string element_sql_type);
Expression CastExpressionExp(Expression child, std::string target_type_name,
                             bool return_null_on_error = false);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_HPP
