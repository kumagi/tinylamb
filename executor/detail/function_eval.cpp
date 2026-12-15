/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/timestamp_trunc_kernel.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

struct CivilTime {
  int year{1970};
  int month{1};
  int day{1};
  int hour{0};
  int minute{0};
  int second{0};
  int64_t subsecond_nanos{0};
};

bool ParseFixedCivilTime(std::string_view s, CivilTime* ct) noexcept {
  const bool date_only = s.size() == 10;
  const bool fixed_datetime =
      s.size() == 19 || (s.size() == 22 && s.substr(19) == "+00");
  if ((!date_only && !fixed_datetime) || s[4] != '-' || s[7] != '-' ||
      (!date_only &&
       ((s[10] != ' ' && s[10] != 'T') || s[13] != ':' || s[16] != ':'))) {
    return false;
  }
  const auto digits = [&](size_t offset, size_t count) {
    int value = 0;
    for (size_t i = offset; i < offset + count; ++i) {
      if (s[i] < '0' || s[i] > '9') {
        return -1;
      }
      value = (value * 10) + (s[i] - '0');
    }
    return value;
  };
  const CivilTime parsed{
      .year = digits(0, 4),
      .month = digits(5, 2),
      .day = digits(8, 2),
      .hour = date_only ? 0 : digits(11, 2),
      .minute = date_only ? 0 : digits(14, 2),
      .second = date_only ? 0 : digits(17, 2),
      .subsecond_nanos = 0,
  };
  if (parsed.year < 1 || parsed.month < 1 || parsed.month > 12 ||
      parsed.day < 1 || parsed.day > 31 || parsed.hour < 0 ||
      parsed.hour > 23 || parsed.minute < 0 || parsed.minute > 59 ||
      parsed.second < 0 || parsed.second > 59 ||
      !std::chrono::year_month_day{
          std::chrono::year{parsed.year},
          std::chrono::month{static_cast<unsigned>(parsed.month)},
          std::chrono::day{static_cast<unsigned>(parsed.day)}}
           .ok()) {
    return false;
  }
  *ct = parsed;
  return true;
}

std::string FormatCivilTime(const CivilTime& ct) {
  std::array<char, 64> buf{};
  (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d",
                 ct.year, ct.month, ct.day, ct.hour, ct.minute, ct.second);
  return {buf.data()};
}

StatusOr<Value> TryEvaluateProtected(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  try {
    return TryEvaluate(expression, scope, aggregates, context, ctes);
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

std::optional<UtcTimestampTruncUnit> CompileUtcTimestampTrunc(
    const FunctionCallExpression& call) {
  if (!IdentifierEquals(call.FuncName(), "timestamp_trunc") ||
      (call.Args().size() != 2 && call.Args().size() != 3) ||
      GetDefaultTimeZone() != "UTC" || !call.Args()[0] ||
      call.Args()[0]->Type() != TypeTag::kColumnValue || !call.Args()[1]) {
    return std::nullopt;
  }
  if (call.Args().size() == 3) {
    const auto& zone = call.Args()[2];
    if (!zone || zone->Type() != TypeTag::kConstantValue) {
      return std::nullopt;
    }
    const Value& v = zone->AsConstantValue().GetValue();
    if (v.type != ValueType::kVarChar || v.IsInterval() ||
        v.AsStringView() != "UTC") {
      return std::nullopt;
    }
  }
  const auto& arg = call.Args()[1];
  std::string_view unit;
  if (arg->Type() == TypeTag::kColumnValue) {
    unit = arg->AsColumnValue().GetColumnName().name;
  } else if (arg->Type() == TypeTag::kConstantValue) {
    const Value& v = arg->AsConstantValue().GetValue();
    if (v.type != ValueType::kVarChar || v.IsInterval()) {
      return std::nullopt;
    }
    unit = v.AsStringView();
  } else {
    return std::nullopt;
  }
  static constexpr std::array<
      std::pair<std::string_view, UtcTimestampTruncUnit>, 8>
      kUnits = {{
          {"second", UtcTimestampTruncUnit::kSecond},
          {"seconds", UtcTimestampTruncUnit::kSecond},
          {"minute", UtcTimestampTruncUnit::kMinute},
          {"minutes", UtcTimestampTruncUnit::kMinute},
          {"hour", UtcTimestampTruncUnit::kHour},
          {"hours", UtcTimestampTruncUnit::kHour},
          {"day", UtcTimestampTruncUnit::kDay},
          {"days", UtcTimestampTruncUnit::kDay},
      }};
  for (const auto& [name, val] : kUnits) {
    if (IdentifierEquals(unit, name)) {
      return val;
    }
  }
  return std::nullopt;
}

std::optional<int64_t> TryUtcTimestampTruncKey(
    std::string_view text, UtcTimestampTruncUnit unit) noexcept {
  if (text.size() != 19 && (text.size() != 22 || text.substr(19) != "+00")) {
    return std::nullopt;
  }
  CivilTime civil;
  if (!ParseFixedCivilTime(text, &civil)) {
    return std::nullopt;
  }
  switch (unit) {
    case UtcTimestampTruncUnit::kDay:
      civil.hour = 0;
      [[fallthrough]];
    case UtcTimestampTruncUnit::kHour:
      civil.minute = 0;
      [[fallthrough]];
    case UtcTimestampTruncUnit::kMinute:
      civil.second = 0;
      [[fallthrough]];
    case UtcTimestampTruncUnit::kSecond:
      break;
    default:
      return std::nullopt;
  }
  int64_t key = civil.year;
  for (const int part :
       {civil.month, civil.day, civil.hour, civil.minute, civil.second}) {
    key = (key * 100) + part;
  }
  return key;
}

std::optional<UtcTimestampTruncUnit> CompileUtcTimestampExtract(
    const FunctionCallExpression& call) {
  if (call.Args().size() != 1 || GetDefaultTimeZone() != "UTC" ||
      !call.Args()[0] || call.Args()[0]->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  if (IdentifierEquals(call.FuncName(), "extract_minute")) {
    return UtcTimestampTruncUnit::kMinute;
  }
  if (IdentifierEquals(call.FuncName(), "extract_hour")) {
    return UtcTimestampTruncUnit::kHour;
  }
  return std::nullopt;
}

std::optional<int64_t> TryUtcTimestampExtractKey(
    std::string_view text, UtcTimestampTruncUnit unit) noexcept {
  const auto key =
      TryUtcTimestampTruncKey(text, UtcTimestampTruncUnit::kSecond);
  if (!key) {
    return std::nullopt;
  }
  if (unit == UtcTimestampTruncUnit::kMinute) {
    return (*key / 100) % 100;
  }
  if (unit == UtcTimestampTruncUnit::kHour) {
    return (*key / 10000) % 100;
  }
  return std::nullopt;
}

StatusOr<Value> FormatUtcTimestampTruncKey(int64_t key) try {
  if (key < 10101000000LL || key > 99991231235959LL) {
    return Status::kInvalidArgument;
  }
  CivilTime civil;
  civil.second = static_cast<int>(key % 100);
  key /= 100;
  civil.minute = static_cast<int>(key % 100);
  key /= 100;
  civil.hour = static_cast<int>(key % 100);
  key /= 100;
  civil.day = static_cast<int>(key % 100);
  key /= 100;
  civil.month = static_cast<int>(key % 100);
  civil.year = static_cast<int>(key / 100);
  if (civil.hour > 23 || civil.minute > 59 || civil.second > 59 ||
      !std::chrono::year_month_day{
          std::chrono::year{civil.year},
          std::chrono::month{static_cast<unsigned>(civil.month)},
          std::chrono::day{static_cast<unsigned>(civil.day)}}
           .ok()) {
    return Status::kInvalidArgument;
  }
  return Value(FormatCivilTime(civil) + "+00");
} catch (const std::exception& error) {
  return StatusError(StatusCode::kRuntimeError, error.what());
} catch (...) {
  return StatusError(StatusCode::kRuntimeError,
                     "timestamp key formatting failed");
}

StatusOr<Value> TryEvaluateFunction(  // NOLINT(misc-no-recursion)
    const FunctionCallExpression& call, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  const std::string& name = call.FuncName();
  const std::string_view name_view(name);
  const ScalarFunctionId fn_id = call.FuncId();

  switch (fn_id) {
    case ScalarFunctionId::kProtoRepeatedGuard: {
      if (call.Args().size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "$proto_repeated_guard requires 2 arguments");
      }
      ASSIGN_OR_RETURN(
          Value, arr,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(Value, arg1_or_check,
                       (ExecuteFunction(name, {std::move(arr), Value(true)})));
      (void)arg1_or_check;
      return TryEvaluate(call.Args()[1], scope, aggregates, context, ctes);
    }
    case ScalarFunctionId::kProtoFieldGuard:
    case ScalarFunctionId::kProtoEnumGuard: {
      const auto& args = call.Args();
      const size_t expected =
          fn_id == ScalarFunctionId::kProtoFieldGuard ? 3 : 2;
      if (args.size() != expected) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " argument count mismatch");
      }
      ASSIGN_OR_RETURN(
          Value, value,
          (TryEvaluate(args[0], scope, aggregates, context, ctes)));
      if (!value.IsNull()) {
        ASSIGN_OR_RETURN(
            Value, type_value,
            (TryEvaluate(args[1], scope, aggregates, context, ctes)));
        std::vector<Value> check_args{value, std::move(type_value)};
        if (expected == 3) {
          check_args.emplace_back();
        }
        RETURN_IF_FAIL(ExecuteFunction(name, check_args).GetStatus());
      }
      return expected == 3
                 ? TryEvaluate(args[2], scope, aggregates, context, ctes)
                 : StatusOr<Value>(std::move(value));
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
      return EvaluateTemporalIntervalFunction(
          call, [&](const Expression& argument) {
            return TryEvaluate(argument, scope, aggregates, context, ctes);
          });
    case ScalarFunctionId::kCoalesce:
    case ScalarFunctionId::kIfnull: {
      if (fn_id == ScalarFunctionId::kIfnull && call.Args().size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IFNULL requires 2 arguments");
      }
      static const Schema empty_schema;
      const Schema& schema =
          (scope.schema != nullptr) ? *scope.schema : empty_schema;
      const Schema* outer =
          (scope.outer != nullptr) ? scope.outer->schema : nullptr;
      ASSIGN_OR_RETURN(TypeTag, common, (call.CoalesceType(schema, outer)));
      for (const Expression& argument : call.Args()) {
        ASSIGN_OR_RETURN(
            Value, value,
            (TryEvaluate(argument, scope, aggregates, context, ctes)));
        if (!value.IsNull()) {
          return NormalizeBranchValue(std::move(value), common);
        }
      }
      return Value();
    }
    case ScalarFunctionId::kIf: {
      if (call.Args().size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IF requires 3 arguments");
      }
      const TypeTag target =
          PromotedBranchType(scope, {call.Args()[1], call.Args()[2]});
      ASSIGN_OR_RETURN(
          Value, condition,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      const bool take_then = !condition.IsNull() && Truthy(condition);
      ASSIGN_OR_RETURN(Value, taken,
                       (TryEvaluate(call.Args()[take_then ? 1 : 2], scope,
                                    aggregates, context, ctes)));
      return NormalizeBranchValue(std::move(taken), target);
    }
    case ScalarFunctionId::kIferror: {
      if (call.Args().size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IFERROR requires 2 arguments");
      }
      const TypeTag target = PromotedBranchType(scope, call.Args());
      StatusOr<Value> attempt = TryEvaluateProtected(call.Args()[0], scope,
                                                     aggregates, context, ctes);
      if (attempt.HasValue()) {
        return NormalizeBranchValue(attempt.MoveValue(), target);
      }
      ASSIGN_OR_RETURN(Value, fallback,
                       (TryEvaluateProtected(call.Args()[1], scope, aggregates,
                                             context, ctes)));
      return NormalizeBranchValue(std::move(fallback), target);
    }
    case ScalarFunctionId::kIserror: {
      if (call.Args().size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ISERROR requires 1 argument");
      }
      return Value(!TryEvaluateProtected(call.Args()[0], scope, aggregates,
                                         context, ctes)
                        .HasValue());
    }
    case ScalarFunctionId::kNulliferror: {
      if (call.Args().size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NULLIFERROR requires 1 argument");
      }
      StatusOr<Value> attempt = TryEvaluateProtected(call.Args()[0], scope,
                                                     aggregates, context, ctes);
      if (!attempt.HasValue()) {
        return Value();
      }
      return attempt;
    }
    case ScalarFunctionId::kInternalBetween: {
      if (call.Args().size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__between requires 3 arguments");
      }
      ASSIGN_OR_RETURN(
          Value, lhs,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, lo,
          (TryEvaluate(call.Args()[1], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, lower,
          TryEvaluateBinary(BinaryOperation::kGreaterThanEquals, lhs, lo));
      if (!lower.IsNull() && lower.type == ValueType::kInt64 &&
          lower.value.int_value == 0) {
        return Value(int64_t{0});
      }
      ASSIGN_OR_RETURN(
          Value, hi,
          (TryEvaluate(call.Args()[2], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, upper,
          TryEvaluateBinary(BinaryOperation::kLessThanEquals, lhs, hi));
      return TryEvaluateBinary(BinaryOperation::kAnd, lower, upper);
    }
    case ScalarFunctionId::kHllCountExtract: {
      if (call.Args().size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "HLL_COUNT.EXTRACT requires 1 argument");
      }
      ASSIGN_OR_RETURN(
          Value, sketch,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      if (sketch.IsNull()) {
        return Value(int64_t{0});
      }
      int typecode = 0;
      int64_t precision = 0;
      std::vector<std::string> entries;
      if (!DecodeSketch(SketchBytesOf(sketch), &typecode, &precision,
                        &entries)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Invalid sketch in HLL_COUNT.EXTRACT");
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
        ASSIGN_OR_RETURN(
            Value, argument_value,
            (TryEvaluate(argument, scope, aggregates, context, ctes)));
        arguments.push_back(std::move(argument_value));
      }
      if (name_view.starts_with("kll_quantiles.extract_")) {
        if (arguments.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "KLL_QUANTILES.EXTRACT requires 2 arguments");
        }
        const Value& sketch = arguments[0];
        const Value& number = arguments[1];
        if (number.IsNull()) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "The second argument to KLL_QUANTILES.EXTRACT must be positive");
        }
        if (number.type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "The second argument to KLL_QUANTILES.EXTRACT "
                             "must be an INT64");
        }
        if (number.value.int_value < 1) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "The second argument to KLL_QUANTILES.EXTRACT must be positive");
        }
        if (sketch.IsNull()) {
          return Value();
        }
        return TryExtractSketchQuantilesStatic(sketch, number.value.int_value);
      }
      if (fn_id == ScalarFunctionId::kConcat && arguments.empty()) {
        return Value(std::string());
      }
      StatusOr<Value> delegated = ExecuteFunction(name, arguments);
      if (!delegated.HasValue() &&
          delegated.GetStatus() == Status::kInvalidArgument &&
          delegated.GetStatus().GetMessage() ==
              ("Function calls are not yet executable: " + name)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported function " + name);
      }
      return delegated;
    }
  }
}

}  // namespace tinylamb::relational_detail
