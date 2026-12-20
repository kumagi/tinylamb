/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <cstddef>
#include <cstdint>
#include <exception>
#include <new>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

namespace {

StatusOr<Value> TryEvaluateProtected(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  try {
    return TryEvaluate(expression, scope, aggregates, context, ctes);
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  } catch (const std::exception& error) {
    return StatusError(StatusCode::kInvalidArgument, error.what());
  }
}

}  // namespace

TypeTag ResolveTypeTagInScope(const ExpressionBase& expr, const Scope& scope) {
  static const Schema kEmptySchema;
  const Schema& inner = scope.schema != nullptr ? *scope.schema : kEmptySchema;
  const Scope* first = scope.outer;
  while (first != nullptr && first->schema == nullptr) {
    first = first->outer;
  }
  if (first == nullptr) {
    return expr.ResultType(inner).GetType();
  }
  const Scope* second = first->outer;
  while (second != nullptr && second->schema == nullptr) {
    second = second->outer;
  }
  if (second == nullptr) {
    return expr.ResultType(inner, *first->schema).GetType();
  }
  std::vector<Column> outer_cols;
  for (const Scope* cur = first; cur != nullptr; cur = cur->outer) {
    if (cur->schema == nullptr) {
      continue;
    }
    for (size_t i = 0; i < cur->schema->ColumnCount(); ++i) {
      outer_cols.push_back(cur->schema->GetColumn(i));
    }
  }
  return expr.ResultType(inner, Schema("", std::move(outer_cols))).GetType();
}

TypeTag PromotedBranchType(const Scope& scope,
                           const std::vector<Expression>& exprs) {
  bool saw_numeric = false;
  for (const Expression& branch : exprs) {
    if (!branch) {
      continue;
    }
    try {
      const TypeTag tag = ResolveTypeTagInScope(*branch, scope);
      if (tag == TypeTag::kDouble) {
        return TypeTag::kDouble;
      }
      if (tag == TypeTag::kNumeric) {
        saw_numeric = true;
      }
    } catch (const std::exception&) {
      continue;
    }
  }
  return saw_numeric ? TypeTag::kNumeric : TypeTag::kInvalid;
}

Value NormalizeBranchValue(Value value, TypeTag target) {
  if (value.IsNull()) {
    return value;
  }
  if (target == TypeTag::kDouble) {
    if (value.type == ValueType::kInt64) {
      return Value(value.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(value.value.int_value))
                       : static_cast<double>(value.value.int_value));
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  } else if (target == TypeTag::kNumeric && value.type == ValueType::kInt64) {
    return Value::Numeric(
        value.IsUnsigned()
            ? Numeric128::FromUint64(
                  static_cast<uint64_t>(value.value.int_value), 0)
            : Numeric128::FromInt64(value.value.int_value, 0));
  }
  return value;
}

StatusOr<Value> TryEvaluateFunction(  // NOLINT(misc-no-recursion)
    const FunctionCallExpression& call, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  const std::string& name = call.FuncName();
  const std::string_view name_view(name);
  const ScalarFunctionId fn_id = call.FuncId();
  auto eval = [&](const Expression& e) {
    return TryEvaluate(e, scope, aggregates, context, ctes);
  };
  auto eval_prot = [&](const Expression& e) {
    return TryEvaluateProtected(e, scope, aggregates, context, ctes);
  };
  auto err_arg = [](const std::string& msg) {
    return StatusError(StatusCode::kInvalidArgument, msg);
  };

  switch (fn_id) {
    case ScalarFunctionId::kProtoRepeatedGuard: {
      if (call.Args().size() != 2) {
        return err_arg("$proto_repeated_guard requires 2 arguments");
      }
      ASSIGN_OR_RETURN(Value, arr, eval(call.Args()[0]));
      ASSIGN_OR_RETURN(Value, arg1_or_check,
                       (ExecuteFunction(name, {std::move(arr), Value(true)})));
      (void)arg1_or_check;
      return eval(call.Args()[1]);
    }
    case ScalarFunctionId::kProtoFieldGuard:
    case ScalarFunctionId::kProtoEnumGuard: {
      const auto& args = call.Args();
      const size_t expected =
          fn_id == ScalarFunctionId::kProtoFieldGuard ? 3 : 2;
      if (args.size() != expected) {
        return err_arg(name + " argument count mismatch");
      }
      ASSIGN_OR_RETURN(Value, value, eval(args[0]));
      if (!value.IsNull()) {
        ASSIGN_OR_RETURN(Value, type_value, eval(args[1]));
        std::vector<Value> check_args{value, std::move(type_value)};
        if (expected == 3) {
          check_args.emplace_back();
        }
        RETURN_IF_FAIL(ExecuteFunction(name, check_args).GetStatus());
      }
      return expected == 3 ? eval(args[2]) : StatusOr<Value>(std::move(value));
    }
    case ScalarFunctionId::kTimeAdd:
    case ScalarFunctionId::kTimeSub:
    case ScalarFunctionId::kDateAdd:
    case ScalarFunctionId::kDateSub:
    case ScalarFunctionId::kDatetimeAdd:
    case ScalarFunctionId::kDatetimeSub:
    case ScalarFunctionId::kTimestampAdd:
    case ScalarFunctionId::kTimestampSub:
    case ScalarFunctionId::kDateBucket:
    case ScalarFunctionId::kDatetimeBucket:
    case ScalarFunctionId::kTimestampBucket:
      return EvaluateTemporalIntervalFunction(call, eval);
    case ScalarFunctionId::kCoalesce:
    case ScalarFunctionId::kIfnull: {
      if (fn_id == ScalarFunctionId::kIfnull && call.Args().size() != 2) {
        return err_arg("IFNULL requires 2 arguments");
      }
      static const Schema empty_schema;
      const Schema& schema =
          (scope.schema != nullptr) ? *scope.schema : empty_schema;
      const Schema* outer =
          (scope.outer != nullptr) ? scope.outer->schema : nullptr;
      ASSIGN_OR_RETURN(TypeTag, common, (call.CoalesceType(schema, outer)));
      for (const Expression& argument : call.Args()) {
        ASSIGN_OR_RETURN(Value, value, eval(argument));
        if (!value.IsNull()) {
          return NormalizeBranchValue(std::move(value), common);
        }
      }
      return Value();
    }
    case ScalarFunctionId::kIf: {
      if (call.Args().size() != 3) {
        return err_arg("IF requires 3 arguments");
      }
      const TypeTag target =
          PromotedBranchType(scope, {call.Args()[1], call.Args()[2]});
      ASSIGN_OR_RETURN(Value, condition, eval(call.Args()[0]));
      const bool take_then = !condition.IsNull() && Truthy(condition);
      ASSIGN_OR_RETURN(Value, taken, eval(call.Args()[take_then ? 1 : 2]));
      return NormalizeBranchValue(std::move(taken), target);
    }
    case ScalarFunctionId::kIferror: {
      if (call.Args().size() != 2) {
        return err_arg("IFERROR requires 2 arguments");
      }
      const TypeTag target = PromotedBranchType(scope, call.Args());
      StatusOr<Value> attempt = eval_prot(call.Args()[0]);
      if (!attempt.HasValue() && MustAbortEvaluation(attempt.GetStatus()))
        return attempt.GetStatus();
      if (attempt.HasValue()) {
        return NormalizeBranchValue(attempt.MoveValue(), target);
      }
      ASSIGN_OR_RETURN(Value, fallback, eval_prot(call.Args()[1]));
      return NormalizeBranchValue(std::move(fallback), target);
    }
    case ScalarFunctionId::kIserror: {
      if (call.Args().size() != 1) {
        return err_arg("ISERROR requires 1 argument");
      }
      StatusOr<Value> attempt = eval_prot(call.Args()[0]);
      if (!attempt.HasValue() && MustAbortEvaluation(attempt.GetStatus()))
        return attempt.GetStatus();
      return Value(!attempt.HasValue());
    }
    case ScalarFunctionId::kNulliferror: {
      if (call.Args().size() != 1) {
        return err_arg("NULLIFERROR requires 1 argument");
      }
      StatusOr<Value> attempt = eval_prot(call.Args()[0]);
      if (!attempt.HasValue() && MustAbortEvaluation(attempt.GetStatus()))
        return attempt.GetStatus();
      return attempt.HasValue() ? std::move(attempt) : StatusOr<Value>(Value());
    }
    case ScalarFunctionId::kInternalBetween: {
      if (call.Args().size() != 3) {
        return err_arg("__between requires 3 arguments");
      }
      ASSIGN_OR_RETURN(Value, lhs, eval(call.Args()[0]));
      ASSIGN_OR_RETURN(Value, lo, eval(call.Args()[1]));
      ASSIGN_OR_RETURN(
          Value, lower,
          TryEvaluateBinary(BinaryOperation::kGreaterThanEquals, lhs, lo));
      if (!lower.IsNull() && lower.type == ValueType::kInt64 &&
          lower.value.int_value == 0) {
        return Value(int64_t{0});
      }
      ASSIGN_OR_RETURN(Value, hi, eval(call.Args()[2]));
      ASSIGN_OR_RETURN(
          Value, upper,
          TryEvaluateBinary(BinaryOperation::kLessThanEquals, lhs, hi));
      return TryEvaluateBinary(BinaryOperation::kAnd, lower, upper);
    }
    case ScalarFunctionId::kHllCountExtract: {
      if (call.Args().size() != 1) {
        return err_arg("HLL_COUNT.EXTRACT requires 1 argument");
      }
      ASSIGN_OR_RETURN(Value, sketch, eval(call.Args()[0]));
      if (sketch.IsNull()) {
        return Value(int64_t{0});
      }
      int typecode = 0;
      int64_t precision = 0;
      std::vector<std::string> entries;
      if (!DecodeSketch(SketchBytesOf(sketch), &typecode, &precision,
                        &entries)) {
        return err_arg("Invalid sketch in HLL_COUNT.EXTRACT");
      }
      return Value(static_cast<int64_t>(entries.size()));
    }
    default: {
      const bool truncates_civil_time =
          fn_id == ScalarFunctionId::kDateTrunc ||
          fn_id == ScalarFunctionId::kDatetimeTrunc ||
          fn_id == ScalarFunctionId::kTimestampTrunc ||
          fn_id == ScalarFunctionId::kTimeTrunc ||
          fn_id == ScalarFunctionId::kLastDay;
      const bool diffs_civil_time = fn_id == ScalarFunctionId::kDateDiff ||
                                    fn_id == ScalarFunctionId::kDatetimeDiff ||
                                    fn_id == ScalarFunctionId::kTimestampDiff ||
                                    fn_id == ScalarFunctionId::kTimeDiff;
      std::vector<Value> arguments;
      arguments.reserve(call.Args().size());
      for (const Expression& argument : call.Args()) {
        if (((truncates_civil_time && arguments.size() == 1) ||
             (diffs_civil_time && arguments.size() == 2)) &&
            argument != nullptr && argument->Type() == TypeTag::kColumnValue) {
          arguments.emplace_back(
              std::string(argument->AsColumnValue().GetColumnName().name));
          continue;
        }
        ASSIGN_OR_RETURN(Value, argument_value, eval(argument));
        arguments.push_back(std::move(argument_value));
      }
      if (name_view.starts_with("kll_quantiles.extract_")) {
        if (arguments.size() != 2) {
          return err_arg("KLL_QUANTILES.EXTRACT requires 2 arguments");
        }
        const Value& sketch = arguments[0];
        const Value& number = arguments[1];
        if (number.IsNull() ||
            (number.type == ValueType::kInt64 && number.value.int_value < 1)) {
          return err_arg(
              "The second argument to KLL_QUANTILES.EXTRACT must be positive");
        }
        if (number.type != ValueType::kInt64) {
          return err_arg(
              "The second argument to KLL_QUANTILES.EXTRACT must be an INT64");
        }
        return sketch.IsNull() ? Value()
                               : TryExtractSketchQuantilesStatic(
                                     sketch, number.value.int_value);
      }
      if (fn_id == ScalarFunctionId::kConcat && arguments.empty()) {
        return Value(std::string());
      }
      StatusOr<Value> delegated = ExecuteFunction(name, arguments);
      if (!delegated.HasValue() &&
          delegated.GetStatus() == Status::kInvalidArgument &&
          delegated.GetStatus().GetMessage() ==
              ("Function calls are not yet executable: " + name)) {
        return err_arg("unsupported function " + name);
      }
      return delegated;
    }
  }
}

}  // namespace tinylamb::relational_detail
