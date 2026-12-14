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
  // Fixed-width civil text is common in stored columns. Recognize only a
  // canonical subset here; the general parser in expression retains all other
  // input forms, fractional seconds and leap-second normalization.
  const bool date_only = s.size() == 10;
  const bool fixed_datetime =
      s.size() == 19 || (s.size() == 22 && s.substr(19) == "+00");
  if ((date_only || fixed_datetime) && s[4] == '-' && s[7] == '-' &&
      (date_only ||
       ((s[10] == ' ' || s[10] == 'T') && s[13] == ':' && s[16] == ':'))) {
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
    const int year = digits(0, 4);
    const int month = digits(5, 2);
    const int day = digits(8, 2);
    const int hour = date_only ? 0 : digits(11, 2);
    const int minute = date_only ? 0 : digits(14, 2);
    const int second = date_only ? 0 : digits(17, 2);
    if (year >= 1 && month >= 1 && month <= 12 && day >= 1 && day <= 31 &&
        hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59 && second >= 0 &&
        second <= 59 &&
        std::chrono::year_month_day{
            std::chrono::year{year},
            std::chrono::month{static_cast<unsigned>(month)},
            std::chrono::day{static_cast<unsigned>(day)}}
            .ok()) {
      *ct = {.year = year,
             .month = month,
             .day = day,
             .hour = hour,
             .minute = minute,
             .second = second,
             .subsecond_nanos = 0};
      return true;
    }
  }
  return false;
}

std::string FormatCivilTime(const CivilTime& ct) {
  std::array<char, 64> buf{};
  if (ct.year >= 1 && ct.year <= 9999 && ct.month >= 1 && ct.month <= 12 &&
      ct.day >= 1 && ct.day <= 31 && ct.hour >= 0 && ct.hour <= 23 &&
      ct.minute >= 0 && ct.minute <= 59 && ct.second >= 0 && ct.second <= 60) {
    std::array<char, 19> text{};
    const auto pair = [&](size_t offset, int value) {
      text[offset] = static_cast<char>('0' + (value / 10));
      text[offset + 1] = static_cast<char>('0' + (value % 10));
    };
    pair(0, ct.year / 100);
    pair(2, ct.year % 100);
    text[4] = '-';
    pair(5, ct.month);
    text[7] = '-';
    pair(8, ct.day);
    text[10] = ' ';
    pair(11, ct.hour);
    text[13] = ':';
    pair(14, ct.minute);
    text[16] = ':';
    pair(17, ct.second);
    return {text.data(), text.size()};
  }
  (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d",
                 ct.year, ct.month, ct.day, ct.hour, ct.minute, ct.second);
  return {buf.data()};
}

// Mutual recursion with Evaluate above; expression trees are the intended
// shape here.
// Error bridge: subquery,
// aggregate and lambda internals may still throw via throwing wrappers;
// error-free functions (IFERROR/ISERROR/NULLIFERROR) must observe those
// failures as Status instead of unwinding past them.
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

TypeTag PromotedBranchType(const Scope& scope,
                           const std::vector<Expression>& exprs) {
  auto resolve_scope_type = [&](const Expression& branch) -> Type {
    static const Schema kEmptySchema;
    const Schema& inner =
        scope.schema != nullptr ? *scope.schema : kEmptySchema;
    const Scope* first_outer = scope.outer;
    while (first_outer != nullptr && first_outer->schema == nullptr) {
      first_outer = first_outer->outer;
    }
    if (first_outer == nullptr) {
      return branch->ResultType(inner);
    }
    const Scope* second_outer = first_outer->outer;
    while (second_outer != nullptr && second_outer->schema == nullptr) {
      second_outer = second_outer->outer;
    }
    if (second_outer == nullptr) {
      return branch->ResultType(inner, *first_outer->schema);
    }
    std::vector<Column> outer_cols;
    for (const Scope* cur = first_outer; cur != nullptr; cur = cur->outer) {
      if (cur->schema == nullptr) {
        continue;
      }
      for (size_t i = 0; i < cur->schema->ColumnCount(); ++i) {
        outer_cols.push_back(cur->schema->GetColumn(i));
      }
    }
    const Schema combined_outer("", std::move(outer_cols));
    return branch->ResultType(inner, combined_outer);
  };
  bool saw_numeric = false;
  for (const Expression& branch : exprs) {
    try {
      const TypeTag tag = resolve_scope_type(branch).GetType();
      if (tag == TypeTag::kDouble) {
        return TypeTag::kDouble;
      }
      if (tag == TypeTag::kNumeric) {
        saw_numeric = true;
      }
    } catch (const std::exception&) {
      // Static types are unavailable for subqueries/aggregates; the runtime
      // value types then stand on their own.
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

}  // namespace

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
    const Value& value = zone->AsConstantValue().GetValue();
    if (value.type != ValueType::kVarChar || value.IsInterval() ||
        value.AsStringView() != "UTC") {
      return std::nullopt;
    }
  }
  const auto& argument = call.Args()[1];
  std::string_view unit;
  if (argument->Type() == TypeTag::kColumnValue) {
    unit = argument->AsColumnValue().GetColumnName().name;
  } else if (argument->Type() == TypeTag::kConstantValue) {
    const Value& value = argument->AsConstantValue().GetValue();
    if (value.type != ValueType::kVarChar || value.IsInterval()) {
      return std::nullopt;
    }
    unit = value.AsStringView();
  } else {
    return std::nullopt;
  }
  if (IdentifierEquals(unit, "second") || IdentifierEquals(unit, "seconds")) {
    return UtcTimestampTruncUnit::kSecond;
  }
  if (IdentifierEquals(unit, "minute") || IdentifierEquals(unit, "minutes")) {
    return UtcTimestampTruncUnit::kMinute;
  }
  if (IdentifierEquals(unit, "hour") || IdentifierEquals(unit, "hours")) {
    return UtcTimestampTruncUnit::kHour;
  }
  if (IdentifierEquals(unit, "day") || IdentifierEquals(unit, "days")) {
    return UtcTimestampTruncUnit::kDay;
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
      const auto& args = call.Args();
      if (args.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "$proto_repeated_guard requires 2 arguments");
      }
      ASSIGN_OR_RETURN(
          Value, arr, (TryEvaluate(args[0], scope, aggregates, context, ctes)));
      if (arr.IsArray()) {
        for (const Value& element : arr.ArrayElements()) {
          if (element.IsNull()) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "Cannot encode a null value in a repeated protocol message "
                "field");
          }
        }
      } else if (!arr.IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "repeated proto field requires an array");
      }
      return TryEvaluate(args[1], scope, aggregates, context, ctes);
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
        const std::string enum_type =
            type_value.type == ValueType::kVarChar
                ? std::string(type_value.value.varchar_value)
                : (type_value.IsNull() ? std::string()
                                       : std::string(type_value.AsString()));
        Row dummy_row;
        Schema dummy_schema;
        Expression checked =
            CastExpressionExp(ConstantValueExp(value), enum_type, false);
        ASSIGN_OR_RETURN(Value, validated,
                         (checked->TryEvaluate(dummy_row, dummy_schema)));
        (void)validated;
      }
      if (expected == 3) {
        return TryEvaluate(args[2], scope, aggregates, context, ctes);
      }
      return value;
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
