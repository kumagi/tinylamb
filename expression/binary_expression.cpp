/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "binary_expression.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <limits>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_set>

#include "common/literal_like_pattern.hpp"
#include "common/platform/time_format.hpp"
#include "common/value_type.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

std::unordered_set<ColumnName> BinaryExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> result;
  if (left_) {
    result = left_->TouchedColumns();
  }
  if (right_) {
    result.merge(right_->TouchedColumns());
  }
  return result;
}
namespace {

std::string_view TrimAsciiSpace(std::string_view text) {
  while (!text.empty() &&
         std::isspace(static_cast<unsigned char>(text.front())) != 0) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         std::isspace(static_cast<unsigned char>(text.back())) != 0) {
    text.remove_suffix(1);
  }
  return text;
}

Value EvalThreeWay(BinaryOperation op, int cmp) {
  switch (op) {
    case BinaryOperation::kEquals:
      return Value(cmp == 0);
    case BinaryOperation::kNotEquals:
      return Value(cmp != 0);
    case BinaryOperation::kLessThan:
      return Value(cmp < 0);
    case BinaryOperation::kLessThanEquals:
      return Value(cmp <= 0);
    case BinaryOperation::kGreaterThan:
      return Value(cmp > 0);
    case BinaryOperation::kGreaterThanEquals:
      return Value(cmp >= 0);
    default:
      return {};
  }
}

template <typename T>
Value EvalOrdered(BinaryOperation op, const T& l, const T& r) {
  switch (op) {
    case BinaryOperation::kEquals:
      return Value(l == r);
    case BinaryOperation::kNotEquals:
      return Value(l != r);
    case BinaryOperation::kLessThan:
      return Value(l < r);
    case BinaryOperation::kLessThanEquals:
      return Value(l <= r);
    case BinaryOperation::kGreaterThan:
      return Value(l > r);
    case BinaryOperation::kGreaterThanEquals:
      return Value(l >= r);
    default:
      return {};
  }
}

bool IsNanDouble(const Value& v) {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

bool IsValidBoolOperand(const Value& v) {
  return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned() &&
                        (v.value.int_value == 0 || v.value.int_value == 1));
}

double ToDouble(const Value& v) {
  if (v.type == ValueType::kDouble) {
    return v.value.double_value;
  }
  return v.IsUnsigned()
             ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
             : static_cast<double>(v.value.int_value);
}

StatusOr<Value> EvalDoubleArith(BinaryOperation op, double lhs, double rhs) {
  auto checked = [&](double res) -> StatusOr<Value> {
    if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
      return StatusError(StatusCode::kIsInfinity, "double overflow");
    }
    return Value(res);
  };
  switch (op) {
    case BinaryOperation::kAdd:
      return checked(lhs + rhs);
    case BinaryOperation::kSubtract:
      return checked(lhs - rhs);
    case BinaryOperation::kMultiply:
      return checked(lhs * rhs);
    case BinaryOperation::kDivide:
      if (rhs == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      return checked(lhs / rhs);
    case BinaryOperation::kModulo:
      if (rhs == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      return Value(std::fmod(lhs, rhs));
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported binary operation");
  }
}

bool HasTimestampShape(std::string_view text) {
  return text.size() >= 19 && text[4] == '-' && text[7] == '-' &&
         (text[10] == ' ' || text[10] == 'T') && text[13] == ':' &&
         text[16] == ':';
}

bool IsIntervalTextShape(std::string_view s) {
  const bool timestamp_shaped =
      s.size() >= 10 && s[4] == '-' && s[7] == '-' &&
      (s.size() == 10 || s[10] == ' ' || s[10] == 'T');
  return !timestamp_shaped && s.find('-') != std::string_view::npos &&
         s.find(' ') != std::string_view::npos && s.find('-') < s.find(' ');
}

StatusOr<IntervalValue> TryParseIntervalOperand(std::string_view text) {
  text = TrimAsciiSpace(text);
  const size_t space = text.find_last_of(' ');
  if (space != std::string_view::npos) {
    const std::string_view unit = text.substr(space + 1);
    const std::string_view amount = text.substr(0, space);
    const bool alphabetic =
        !unit.empty() && std::all_of(unit.begin(), unit.end(), [](char c) {
          return std::isalpha(static_cast<unsigned char>(c)) != 0;
        });
    const auto numeric_token = [](std::string_view token) {
      if (token.empty() || token == "-") {
        return false;
      }
      size_t pos = token.starts_with('-') ? 1 : 0;
      bool digits = false;
      bool dot = false;
      for (; pos < token.size(); ++pos) {
        const char c = token[pos];
        if (std::isdigit(static_cast<unsigned char>(c)) != 0) {
          digits = true;
        } else if (c == '.' && !dot) {
          dot = true;
        } else {
          return false;
        }
      }
      return digits;
    };
    if (alphabetic) {
      if (!numeric_token(amount)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid INTERVAL operand");
      }
      return IntervalValue::TryParse(amount, unit);
    }
  }
  return IntervalValue::TryParse(text);
}

StatusOr<Value> TryDateArithmetic(BinaryOperation op, const Value& left,
                                  const Value& right) {
  const bool add = op == BinaryOperation::kAdd;
  const bool sub = op == BinaryOperation::kSubtract;
  if (!add && !sub) {
    return StatusError(StatusCode::kInvalidArgument, "type mismatch");
  }
  const auto try_negate = [](int64_t x) -> StatusOr<int64_t> {
    int64_t neg = 0;
    if (__builtin_sub_overflow(int64_t{0}, x, &neg)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE arithmetic offset out of range");
    }
    return neg;
  };
  const auto apply = [](int64_t date_days, int64_t months,
                        int64_t day_count) -> StatusOr<Value> {
    int64_t shifted = date_days;
    if (months != 0) {
      ASSIGN_OR_RETURN(int64_t, m,
                       TryAddDateIntervalDays(shifted, months, "month"));
      shifted = m;
    }
    if (day_count != 0) {
      ASSIGN_OR_RETURN(int64_t, d,
                       TryAddDateIntervalDays(shifted, day_count, "day"));
      shifted = d;
    }
    return Value::DateFromDays(shifted);
  };
  if (left.type == ValueType::kDate && right.type == ValueType::kInt64) {
    int64_t delta = right.value.int_value;
    if (right.IsUnsigned()) {
      const auto u = static_cast<uint64_t>(delta);
      if (u > static_cast<uint64_t>(INT64_MAX)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE arithmetic offset out of range");
      }
      delta = static_cast<int64_t>(u);
    }
    if (!sub) {
      return apply(left.DateDays(), 0, delta);
    }
    ASSIGN_OR_RETURN(int64_t, neg_delta, try_negate(delta));
    return apply(left.DateDays(), 0, neg_delta);
  }
  if (left.type == ValueType::kInt64 && right.type == ValueType::kDate) {
    return add ? TryDateArithmetic(op, right, left)
               : StatusError(StatusCode::kInvalidArgument, "type mismatch");
  }
  const auto apply_interval = [&](int64_t date_days, const IntervalValue& iv,
                                  bool negate) -> StatusOr<Value> {
    if (iv.nanos != 0) {
      return StatusError(StatusCode::kInvalidArgument, "type mismatch");
    }
    int64_t months = iv.months;
    int64_t day_count = iv.days;
    if (negate) {
      ASSIGN_OR_RETURN(int64_t, neg_m, try_negate(months));
      months = neg_m;
      ASSIGN_OR_RETURN(int64_t, neg_d, try_negate(day_count));
      day_count = neg_d;
    }
    return apply(date_days, months, day_count);
  };
  if (left.type == ValueType::kDate && right.type == ValueType::kInterval) {
    return apply_interval(left.DateDays(), right.AsInterval(), sub);
  }
  if (left.type == ValueType::kInterval && right.type == ValueType::kDate &&
      add) {
    return apply_interval(right.DateDays(), left.AsInterval(), false);
  }
  if (left.type == ValueType::kDate && right.type == ValueType::kVarChar) {
    if (auto days = TryParseDateDays(right.value.varchar_value);
        days.HasValue() && sub) {
      return Value(left.DateDays() - days.Value());
    }
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     TryParseIntervalOperand(right.value.varchar_value));
    return apply_interval(left.DateDays(), iv, sub);
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kDate &&
      add) {
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     TryParseIntervalOperand(left.value.varchar_value));
    return apply_interval(right.DateDays(), iv, false);
  }
  return StatusError(StatusCode::kInvalidArgument, "type mismatch");
}

constexpr int64_t kSqlTemporalMinSeconds =
    std::chrono::sys_days{std::chrono::year{1} / 1 / 1}
        .time_since_epoch()
        .count() *
    kSecondsPerDay;
constexpr int64_t kSqlTemporalMaxSeconds =
    (std::chrono::sys_days{std::chrono::year{9999} / 12 / 31}
         .time_since_epoch()
         .count() *
     kSecondsPerDay) +
    (kSecondsPerDay - 1);

bool ParseFixedDigits(std::string_view s, size_t pos, size_t count,
                      int* out) noexcept {
  if (pos + count > s.size()) {
    return false;
  }
  int val = 0;
  for (size_t i = 0; i < count; ++i) {
    const char c = s[pos + i];
    if (c < '0' || c > '9') {
      return false;
    }
    val = (val * 10) + (c - '0');
  }
  *out = val;
  return true;
}

bool ParseIsoDatePrefix(std::string_view text, int* year, int* month, int* day,
                        int64_t* out_days) noexcept {
  if (text.size() < 10 || text[4] != '-' || text[7] != '-' ||
      !ParseFixedDigits(text, 0, 4, year) ||
      !ParseFixedDigits(text, 5, 2, month) ||
      !ParseFixedDigits(text, 8, 2, day) || *year < 1 || *year > 9999) {
    return false;
  }
  const std::chrono::year_month_day ymd{
      std::chrono::year{*year},
      std::chrono::month{static_cast<unsigned>(*month)},
      std::chrono::day{static_cast<unsigned>(*day)}};
  if (!ymd.ok()) {
    return false;
  }
  *out_days = std::chrono::sys_days{ymd}.time_since_epoch().count();
  return true;
}

bool ParseClockAt(std::string_view text, size_t* pos, bool allow_single_hour,
                  bool allow_leap_second, int* hour, int* minute, int* second,
                  int32_t* nanos) noexcept {
  size_t p = *pos;
  if (allow_single_hour && p + 1 < text.size() && text[p + 1] == ':') {
    if (!ParseFixedDigits(text, p, 1, hour)) {
      return false;
    }
    p += 1;
  } else {
    if (!ParseFixedDigits(text, p, 2, hour)) {
      return false;
    }
    p += 2;
  }
  if (p >= text.size() || text[p] != ':' ||
      !ParseFixedDigits(text, p + 1, 2, minute) || p + 3 >= text.size() ||
      text[p + 3] != ':' || !ParseFixedDigits(text, p + 4, 2, second)) {
    return false;
  }
  p += 6;
  if (*hour > 23 || *minute > 59 || *second > (allow_leap_second ? 60 : 59)) {
    return false;
  }
  int32_t frac = 0;
  if (p < text.size() && text[p] == '.') {
    ++p;
    size_t digits = 0;
    int32_t scale = 100'000'000;
    while (p < text.size() && text[p] >= '0' && text[p] <= '9') {
      if (digits >= 9) {
        return false;
      }
      frac += (text[p] - '0') * scale;
      scale /= 10;
      ++digits;
      ++p;
    }
    if (digits == 0) {
      return false;
    }
  }
  *nanos = frac;
  *pos = p;
  return true;
}

std::optional<TimestampValue> ParseTimestampTextForCompare(
    std::string_view text, bool allow_date_only) {
  text = TrimAsciiSpace(text);
  int year = 0, month = 0, day = 0;
  int64_t days = 0;
  if (!ParseIsoDatePrefix(text, &year, &month, &day, &days)) {
    return std::nullopt;
  }
  int hour = 0, minute = 0, second = 0;
  int32_t nanos = 0;
  size_t pos = 10;
  if (text.size() == 10) {
    if (!allow_date_only) {
      return std::nullopt;
    }
  } else {
    if (text[10] != ' ' && text[10] != 'T' && text[10] != 't') {
      return std::nullopt;
    }
    pos = 11;
    if (!ParseClockAt(text, &pos, /*allow_single_hour=*/false,
                      /*allow_leap_second=*/true, &hour, &minute, &second,
                      &nanos)) {
      return std::nullopt;
    }
  }
  int64_t seconds =
      (days * kSecondsPerDay) + (hour * 3600LL) + (minute * 60LL) + second;
  if (pos < text.size() && text[pos] != '+' && text[pos] != '-' &&
      text[pos] != 'Z' && text[pos] != 'z' &&
      std::isspace(static_cast<unsigned char>(text[pos])) == 0) {
    return std::nullopt;
  }
  const std::string_view zone = TrimAsciiSpace(text.substr(pos));
  const int tz_sec = second == 60 ? 59 : second;
  if (zone.empty()) {
    StatusOr<int> off = TryTimeZoneOffsetAtLocalTime(
        GetDefaultTimeZone(), year, static_cast<unsigned>(month),
        static_cast<unsigned>(day), hour, minute, tz_sec);
    if (!off.HasValue()) {
      return std::nullopt;
    }
    seconds -= off.Value();
  } else if (zone != "Z" && zone != "z") {
    StatusOr<int> off = TryTimeZoneOffsetAtLocalTime(
        zone, year, static_cast<unsigned>(month), static_cast<unsigned>(day),
        hour, minute, tz_sec);
    if (!off.HasValue()) {
      return std::nullopt;
    }
    seconds -= off.Value();
  }
  if (seconds < kSqlTemporalMinSeconds || seconds > kSqlTemporalMaxSeconds) {
    return std::nullopt;
  }
  return TimestampValue{.seconds = seconds, .nanos = nanos, .reserved = 0};
}

std::optional<TimestampValue> ParseDatetimeTextForCompare(
    std::string_view text) {
  text = TrimAsciiSpace(text);
  int year = 0, month = 0, day = 0;
  int64_t days = 0;
  if (!ParseIsoDatePrefix(text, &year, &month, &day, &days)) {
    return std::nullopt;
  }
  int hour = 0, minute = 0, second = 0;
  int32_t nanos = 0;
  if (text.size() > 10) {
    if (text[10] != ' ' && text[10] != 'T' && text[10] != 't') {
      return std::nullopt;
    }
    size_t pos = 11;
    if (!ParseClockAt(text, &pos, /*allow_single_hour=*/false,
                      /*allow_leap_second=*/true, &hour, &minute, &second,
                      &nanos) ||
        pos != text.size()) {
      return std::nullopt;
    }
  }
  const int64_t seconds =
      (days * kSecondsPerDay) + (hour * 3600LL) + (minute * 60LL) + second;
  if (seconds < kSqlTemporalMinSeconds || seconds > kSqlTemporalMaxSeconds) {
    return std::nullopt;
  }
  return TimestampValue{.seconds = seconds, .nanos = nanos, .reserved = 0};
}

std::optional<int64_t> ParseTimeTextForCompare(std::string_view text) {
  text = TrimAsciiSpace(text);
  int hour = 0, minute = 0, second = 0;
  int32_t nanos = 0;
  size_t pos = 0;
  if (!ParseClockAt(text, &pos, /*allow_single_hour=*/true,
                    /*allow_leap_second=*/false, &hour, &minute, &second,
                    &nanos) ||
      pos != text.size()) {
    return std::nullopt;
  }
  return (((hour * 3600LL) + (minute * 60LL) + second) *
          int64_t{kNanosPerSecond}) +
         nanos;
}

bool IsPlainVarChar(const Value& v) noexcept {
  return v.type == ValueType::kVarChar && !v.IsInterval() && !v.IsJson();
}

StatusOr<IntervalValue> TryExtractIntervalValue(const Value& v) {
  if (v.type == ValueType::kInterval) {
    return v.AsInterval();
  }
  if (v.type == ValueType::kVarChar && v.IsInterval()) {
    return IntervalValue::TryParse(v.value.varchar_value);
  }
  return StatusError(StatusCode::kInvalidArgument, "invalid INTERVAL operand");
}

std::optional<TimestampValue> ParseTimestampInstant(std::string_view text) {
  return ParseTimestampTextForCompare(text, /*allow_date_only=*/false);
}

StatusOr<Value> EvalDistinctBinary(BinaryOperation op, const Value& left,
                                   const Value& right) {
  const bool want_eq = op == BinaryOperation::kIsNotDistinctFrom;
  if (left.IsNull() || right.IsNull()) {
    return Value((left.IsNull() && right.IsNull()) == want_eq);
  }
  const auto is_num = [](const Value& v) {
    return v.type == ValueType::kInt64 || v.type == ValueType::kDouble ||
           v.type == ValueType::kNumeric;
  };
  if (IsNanDouble(left) || IsNanDouble(right)) {
    if (!is_num(left) || !is_num(right)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Cannot compare incompatible types with "
                         "IS [NOT] DISTINCT FROM");
    }
    return Value((IsNanDouble(left) && IsNanDouble(right)) == want_eq);
  }
  if (HaveConflictingCollations(left, right)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Collation conflict between comparison operands");
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    const auto& lf = left.StructFields();
    const auto& rf = right.StructFields();
    if (lf.size() != rf.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "cannot compare STRUCT values of different arity");
    }
    bool equal = true;
    for (size_t i = 0; equal && i < lf.size(); ++i) {
      ASSIGN_OR_RETURN(Value, elem_eq,
                       TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom,
                                         lf[i].second, rf[i].second));
      equal = !elem_eq.IsNull() && elem_eq.Truthy();
    }
    return Value(equal == want_eq);
  }
  ASSIGN_OR_RETURN(Value, eq_val,
                   TryEvaluateBinary(BinaryOperation::kEquals, left, right));
  const bool equal = !eq_val.IsNull() && eq_val.Truthy();
  return Value(equal == want_eq);
}

StatusOr<Value> EvalLogicalBinary(BinaryOperation op, const Value& left,
                                  const Value& right) {
  if (!IsValidBoolOperand(left) || !IsValidBoolOperand(right)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        op == BinaryOperation::kAnd
            ? "AND requires BOOL operands"
            : (op == BinaryOperation::kOr ? "OR requires BOOL operands"
                                          : "XOR requires BOOL operands"));
  }
  if (op == BinaryOperation::kXor) {
    return (left.IsNull() || right.IsNull())
               ? Value()
               : Value(left.Truthy() != right.Truthy());
  }
  const bool absorbing = op == BinaryOperation::kOr;
  if ((!left.IsNull() && left.Truthy() == absorbing) ||
      (!right.IsNull() && right.Truthy() == absorbing)) {
    return Value(absorbing);
  }
  if (left.IsNull() || right.IsNull()) {
    return Value();
  }
  return Value(!absorbing);
}

std::optional<int64_t> AsIsoDateDays(const Value& value) {
  if (value.type == ValueType::kDate) {
    return value.value.int_value;
  }
  if (value.type != ValueType::kVarChar) {
    return std::nullopt;
  }
  const std::string_view text = value.value.varchar_value;
  if (text.size() != 10 || text[4] != '-' || text[7] != '-') {
    return std::nullopt;
  }
  auto days = TryParseDateDays(text);
  return days.HasValue() ? std::optional<int64_t>(days.Value()) : std::nullopt;
}

}  // namespace

std::string FoldCase(std::string_view s) { return FoldCaseForCollation(s); }

bool PlainStringComparable(std::string_view s) {
  if (!s.empty() && (std::isspace(static_cast<unsigned char>(s.front())) != 0 ||
                     std::isspace(static_cast<unsigned char>(s.back())) != 0)) {
    return false;
  }
  if (s.find(' ') != std::string_view::npos) {
    const auto c0 = static_cast<unsigned char>(s.front());
    if (std::isdigit(c0) != 0 || c0 == '-' || c0 == '+') {
      return false;
    }
  }
  if (s.size() >= 19 && s[4] == '-' && s[7] == '-' &&
      (s[10] == 'T' || s[10] == 't')) {
    return false;
  }
  return true;
}

static StatusOr<Value> EvaluateTextLike(BinaryOperation op,
                                        std::string_view text,
                                        std::string_view pattern,
                                        bool case_insensitive) {
  if (HasTrailingUnescapedBackslash(pattern)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "generic::out_of_range: LIKE pattern ends with a backslash");
  }
  if (case_insensitive && HasUnescapedLikeUnderscore(pattern)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "LIKE pattern has '_' which is not allowed when its operands have "
        "collation: " +
            std::string(pattern));
  }
  const bool matched = EscapedLikeMatch(text, pattern);
  return Value(op == BinaryOperation::kLike ? matched : !matched);
}

StatusOr<Value> CompareUncollatedSlice(BinaryOperation op, bool bytes,
                                       std::string_view left,
                                       std::string_view right) {
  if (op == BinaryOperation::kLike || op == BinaryOperation::kNotLike)
    return EvaluateTextLike(op, left, right, false);
  if (bytes || (PlainStringComparable(left) && PlainStringComparable(right)))
    return EvalOrdered(op, left, right);
  // Keep the AST's timestamp and interval rules for ambiguous text.
  return TryEvaluateBinary(op, Value(std::string(left)),
                           Value(std::string(right)));
}

StatusOr<Value> TryEvaluateBinary(BinaryOperation op, const Value& left,
                                  const Value& right) {
  if (op == BinaryOperation::kIsDistinctFrom ||
      op == BinaryOperation::kIsNotDistinctFrom) {
    return EvalDistinctBinary(op, left, right);
  }
  if (op == BinaryOperation::kAnd || op == BinaryOperation::kOr ||
      op == BinaryOperation::kXor) {
    return EvalLogicalBinary(op, left, right);
  }
  if (left.IsNull() || right.IsNull()) {
    return Value();
  }
  if (IsComparisonBinaryOp(op) && HaveConflictingCollations(left, right)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Collation conflict between comparison operands");
  }
  // Homogeneous scalar comparison fast path before collation folding/ladder.
  // Use IsComparison (the 6 relational ops), not IsComparisonBinaryOp, so
  // LIKE/NOT LIKE fall through to their dedicated handler below.
  if (IsComparison(op) && left.type == right.type) [[likely]] {
    switch (left.type) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        if (!left.IsUnsigned() && !right.IsUnsigned()) [[likely]] {
          return EvalOrdered(op, left.value.int_value, right.value.int_value);
        }
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        return EvalOrdered(op, left.value.timestamp_value,
                           right.value.timestamp_value);
      case ValueType::kInterval:
        return EvalOrdered(op, left.AsInterval(), right.AsInterval());
      case ValueType::kDouble:
        if (std::isnan(left.value.double_value) ||
            std::isnan(right.value.double_value)) [[unlikely]] {
          return Value(op == BinaryOperation::kNotEquals);
        }
        return EvalOrdered(op, left.value.double_value,
                           right.value.double_value);
      case ValueType::kNumeric:
        return EvalThreeWay(op, Numeric128::Compare(left.value.numeric_value,
                                                    right.value.numeric_value));
      case ValueType::kVarChar: {
        const std::string_view l = left.value.varchar_value;
        const std::string_view r = right.value.varchar_value;
        if (!left.IsCaseInsensitive() && !right.IsCaseInsensitive() &&
            PlainStringComparable(l) && PlainStringComparable(r)) [[likely]] {
          return EvalOrdered(op, l, r);
        }
        break;
      }
      default:
        break;
    }
  }
  if (IsComparison(op)) {
    if (left.type == ValueType::kDate || right.type == ValueType::kDate) {
      if (const auto lhs = AsIsoDateDays(left), rhs = AsIsoDateDays(right);
          lhs && rhs) {
        return EvalOrdered(op, *lhs, *rhs);
      }
    }
    if ((left.type == ValueType::kTimestamp && IsPlainVarChar(right)) ||
        (right.type == ValueType::kTimestamp && IsPlainVarChar(left))) {
      const bool l_ts = left.type == ValueType::kTimestamp;
      const auto parsed = ParseTimestampTextForCompare(
          (l_ts ? right : left).value.varchar_value, /*allow_date_only=*/true);
      if (parsed) {
        return l_ts ? EvalOrdered(op, left.value.timestamp_value, *parsed)
                    : EvalOrdered(op, *parsed, right.value.timestamp_value);
      }
    }
    if ((left.type == ValueType::kDatetime && IsPlainVarChar(right)) ||
        (right.type == ValueType::kDatetime && IsPlainVarChar(left))) {
      const bool l_dt = left.type == ValueType::kDatetime;
      const auto parsed = ParseDatetimeTextForCompare(
          (l_dt ? right : left).value.varchar_value);
      if (parsed) {
        return l_dt ? EvalOrdered(op, left.value.timestamp_value, *parsed)
                    : EvalOrdered(op, *parsed, right.value.timestamp_value);
      }
    }
    if ((left.type == ValueType::kTime && IsPlainVarChar(right)) ||
        (right.type == ValueType::kTime && IsPlainVarChar(left))) {
      const bool l_tm = left.type == ValueType::kTime;
      const auto parsed =
          ParseTimeTextForCompare((l_tm ? right : left).value.varchar_value);
      if (parsed) {
        return l_tm ? EvalOrdered(op, left.value.int_value, *parsed)
                    : EvalOrdered(op, *parsed, right.value.int_value);
      }
    }
    if ((left.type == ValueType::kInterval &&
         right.type == ValueType::kVarChar) ||
        (right.type == ValueType::kInterval &&
         left.type == ValueType::kVarChar)) {
      if (!left.IsInterval() || !right.IsInterval()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "INTERVAL/STRING type mismatch");
      }
      ASSIGN_OR_RETURN(IntervalValue, lv, TryExtractIntervalValue(left));
      ASSIGN_OR_RETURN(IntervalValue, rv, TryExtractIntervalValue(right));
      return EvalOrdered(op, lv, rv);
    }
    if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
      const std::string_view lhs(left.value.varchar_value);
      const std::string_view rhs(right.value.varchar_value);
      if (LooksLikeTimestampText(lhs) && LooksLikeTimestampText(rhs)) {
        if (const auto a = ParseTimestampInstant(lhs),
            b = ParseTimestampInstant(rhs);
            a && b) {
          const int cmp =
              a->seconds != b->seconds
                  ? (a->seconds < b->seconds ? -1 : 1)
                  : (a->nanos != b->nanos ? (a->nanos < b->nanos ? -1 : 1) : 0);
          return EvalThreeWay(op, cmp);
        }
      }
    }
  }
  if (op == BinaryOperation::kShiftLeft || op == BinaryOperation::kShiftRight) {
    if (left.type != ValueType::kInt64 || right.type != ValueType::kInt64) {
      return StatusError(StatusCode::kInvalidArgument,
                         "bitwise shift requires integer operands");
    }
    auto with_u = [&](const Value& v) {
      return left.IsUnsigned() ? v.WithUnsigned() : v;
    };
    const int64_t amount = right.value.int_value;
    if (amount < 0 && !right.IsUnsigned()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Bitwise shift by negative offset.");
    }
    if (right.IsUnsigned() ? static_cast<uint64_t>(amount) >= 64
                           : amount >= 64) {
      return with_u(Value(static_cast<int64_t>(0)));
    }
    const auto bits = static_cast<uint64_t>(left.value.int_value);
    const uint64_t shifted =
        op == BinaryOperation::kShiftLeft ? bits << amount : bits >> amount;
    return with_u(Value(static_cast<int64_t>(shifted)));
  }
  std::optional<Value> folded_left_storage;
  std::optional<Value> folded_right_storage;
  const Value* folded_left = &left;
  const Value* folded_right = &right;
  if (IsComparisonBinaryOp(op) && left.type == ValueType::kVarChar &&
      right.type == ValueType::kVarChar &&
      (left.IsCaseInsensitive() || right.IsCaseInsensitive())) {
    folded_left_storage.emplace(Value(FoldCase(left.value.varchar_value))
                                    .WithCollation(left.Collation()));
    folded_right_storage.emplace(Value(FoldCase(right.value.varchar_value))
                                     .WithCollation(right.Collation()));
    folded_left = &*folded_left_storage;
    folded_right = &*folded_right_storage;
  }
  if (op == BinaryOperation::kLike || op == BinaryOperation::kNotLike) {
    if (folded_left->type != ValueType::kVarChar ||
        folded_right->type != ValueType::kVarChar) {
      return StatusError(StatusCode::kInvalidArgument,
                         "LIKE requires string operands");
    }
    const std::string_view pattern = folded_right->value.varchar_value;
    return EvaluateTextLike(
        op, folded_left->value.varchar_value, pattern,
        folded_left->IsCaseInsensitive() || folded_right->IsCaseInsensitive());
  }
  if ((left.type == ValueType::kNumeric || right.type == ValueType::kNumeric) &&
      (left.type == ValueType::kNumeric || left.type == ValueType::kInt64 ||
       left.type == ValueType::kDouble) &&
      (right.type == ValueType::kNumeric || right.type == ValueType::kInt64 ||
       right.type == ValueType::kDouble)) {
    const auto eval_numeric_arith =
        [&](const Numeric128& l, const Numeric128& r) -> StatusOr<Value> {
      if (op == BinaryOperation::kModulo && r.IsZero()) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      StatusOr<Numeric128> res = StatusError(StatusCode::kInvalidArgument,
                                             "unsupported binary operation");
      switch (op) {
        case BinaryOperation::kAdd:
          res = Numeric128::Add(l, r);
          break;
        case BinaryOperation::kSubtract:
          res = Numeric128::Subtract(l, r);
          break;
        case BinaryOperation::kMultiply:
          res = Numeric128::Multiply(l, r);
          break;
        case BinaryOperation::kDivide:
          res = Numeric128::Divide(l, r);
          break;
        case BinaryOperation::kModulo:
          res = Numeric128::Mod(l, r);
          break;
        default:
          return res.GetStatus();
      }
      if (!res.HasValue()) {
        return res.GetStatus();
      }
      return Value::Numeric(res.MoveValue());
    };
    if (left.type == ValueType::kDouble || right.type == ValueType::kDouble) {
      const bool l_dbl = left.type == ValueType::kDouble;
      const double d =
          l_dbl ? left.value.double_value : right.value.double_value;
      const Numeric128 num =
          l_dbl ? right.value.numeric_value : left.value.numeric_value;
      if (IsComparisonBinaryOp(op)) {
        if (std::isnan(d)) {
          return Value(op == BinaryOperation::kNotEquals);
        }
        const int num_vs_d = num.CompareWithDouble(d);
        return EvalThreeWay(op, l_dbl ? -num_vs_d : num_vs_d);
      }
      return EvalDoubleArith(op, l_dbl ? d : num.ToDouble(),
                             l_dbl ? num.ToDouble() : d);
    }
    if (left.type == ValueType::kInt64 || right.type == ValueType::kInt64) {
      const bool l_int = left.type == ValueType::kInt64;
      const Value& iv = l_int ? left : right;
      const Numeric128 num =
          l_int ? right.value.numeric_value : left.value.numeric_value;
      if (IsComparisonBinaryOp(op)) {
        const int num_vs_i =
            iv.IsUnsigned() ? num.CompareWithUint64(
                                  static_cast<uint64_t>(iv.value.int_value))
                            : num.CompareWithInt64(iv.value.int_value);
        return EvalThreeWay(op, l_int ? -num_vs_i : num_vs_i);
      }
      const Numeric128 promoted =
          iv.IsUnsigned() ? Numeric128::FromUint64(
                                static_cast<uint64_t>(iv.value.int_value), 0)
                          : Numeric128::FromInt64(iv.value.int_value, 0);
      return l_int ? eval_numeric_arith(promoted, num)
                   : eval_numeric_arith(num, promoted);
    }
    return IsComparisonBinaryOp(op)
               ? EvalThreeWay(op,
                              Numeric128::Compare(left.value.numeric_value,
                                                  right.value.numeric_value))
               : eval_numeric_arith(left.value.numeric_value,
                                    right.value.numeric_value);
  }
  const bool numeric =
      (left.type == ValueType::kInt64 || left.type == ValueType::kDouble) &&
      (right.type == ValueType::kInt64 || right.type == ValueType::kDouble);
  if (numeric && left.type == ValueType::kInt64 &&
      right.type == ValueType::kInt64 &&
      (left.IsUnsigned() || right.IsUnsigned())) {
    const bool mixed = left.IsUnsigned() != right.IsUnsigned();
    const auto lhs_u = static_cast<uint64_t>(left.value.int_value);
    const auto rhs_u = static_cast<uint64_t>(right.value.int_value);
    const bool lhs_neg = !left.IsUnsigned() && left.value.int_value < 0;
    const bool rhs_neg = !right.IsUnsigned() && right.value.int_value < 0;
    if (IsComparisonBinaryOp(op)) {
      int cmp = 0;
      if (mixed && (lhs_neg || rhs_neg)) {
        cmp = lhs_neg ? -1 : 1;
      } else {
        cmp = lhs_u < rhs_u ? -1 : (lhs_u > rhs_u ? 1 : 0);
      }
      return EvalThreeWay(op, cmp);
    }
    if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
        op == BinaryOperation::kMultiply || op == BinaryOperation::kModulo) {
      if (mixed && (lhs_neg || rhs_neg ||
                    (op == BinaryOperation::kSubtract && right.IsUnsigned()))) {
        return left.TryArithmetic(right, op);
      }
      constexpr auto kI64Max =
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
      const bool comm_mixed = mixed && (op == BinaryOperation::kAdd ||
                                        op == BinaryOperation::kMultiply);
      if (((left.IsUnsigned() && !right.IsUnsigned()) || comm_mixed) &&
          lhs_u <= kI64Max && rhs_u <= kI64Max &&
          (left.IsUnsigned() || left.value.int_value >= 0) &&
          (right.IsUnsigned() || right.value.int_value >= 0)) {
        const auto sl = static_cast<int64_t>(lhs_u);
        const auto sr = static_cast<int64_t>(rhs_u);
        if (op == BinaryOperation::kAdd && rhs_u <= kI64Max - lhs_u) {
          return Value(sl + sr);
        }
        if (op == BinaryOperation::kSubtract) {
          return Value(sl - sr);
        }
        if (op == BinaryOperation::kMultiply &&
            (rhs_u == 0 || lhs_u <= kI64Max / rhs_u)) {
          return Value(sl * sr);
        }
      }
      uint64_t res = 0;
      if (op == BinaryOperation::kAdd) {
        if (__builtin_add_overflow(lhs_u, rhs_u, &res)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '+'");
        }
      } else if (op == BinaryOperation::kSubtract) {
        if (__builtin_sub_overflow(lhs_u, rhs_u, &res)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '-'");
        }
      } else if (op == BinaryOperation::kMultiply) {
        if (__builtin_mul_overflow(lhs_u, rhs_u, &res)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '*'");
        }
      } else {
        if (rhs_u == 0) {
          return StatusError(StatusCode::kIsInfinity, "modulo by zero");
        }
        res = lhs_u % rhs_u;
      }
      return Value(static_cast<int64_t>(res)).WithUnsigned();
    }
  }
  if (op == BinaryOperation::kDivide && numeric) {
    return EvalDoubleArith(op, ToDouble(left), ToDouble(right));
  }
  if (numeric && left.type != right.type) {
    const double lhs = ToDouble(left);
    const double rhs = ToDouble(right);
    if (IsComparisonBinaryOp(op)) {
      if (IsNanDouble(*folded_left) || IsNanDouble(*folded_right)) {
        return Value(op == BinaryOperation::kNotEquals);
      }
      return EvalOrdered(op, lhs, rhs);
    }
    return EvalDoubleArith(op, lhs, rhs);
  }
  if (left.type != right.type) {
    if (op == BinaryOperation::kMultiply) {
      const auto try_scale_iv =
          [&](const Value& iv_val,
              const Value& scale_val) -> std::optional<StatusOr<Value>> {
        if (scale_val.type != ValueType::kInt64) {
          return std::nullopt;
        }
        const auto check_scale = [&]() -> Status {
          if (scale_val.IsUnsigned() &&
              static_cast<uint64_t>(scale_val.value.int_value) >
                  static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return StatusError(StatusCode::kInvalidArgument,
                               "INTERVAL scale factor out of range");
          }
          return Status::kSuccess;
        };
        if (iv_val.type == ValueType::kInterval) {
          RETURN_IF_FAIL(check_scale());
          ASSIGN_OR_RETURN(
              IntervalValue, scaled,
              iv_val.AsInterval().TryMultiply(scale_val.value.int_value));
          return Value::Interval(scaled);
        }
        if (iv_val.type != ValueType::kVarChar ||
            (!iv_val.IsInterval() &&
             !IsIntervalTextShape(iv_val.value.varchar_value))) {
          return std::nullopt;
        }
        auto parsed_iv = IntervalValue::TryParse(iv_val.value.varchar_value);
        if (!parsed_iv.HasValue()) {
          return iv_val.IsInterval()
                     ? std::optional<StatusOr<Value>>(parsed_iv.GetStatus())
                     : std::nullopt;
        }
        RETURN_IF_FAIL(check_scale());
        ASSIGN_OR_RETURN(
            IntervalValue, scaled,
            parsed_iv.MoveValue().TryMultiply(scale_val.value.int_value));
        return Value::Interval(scaled);
      };
      if (auto scaled = try_scale_iv(left, right); scaled.has_value()) {
        return std::move(*scaled);
      }
      if (auto scaled = try_scale_iv(right, left); scaled.has_value()) {
        return std::move(*scaled);
      }
    }
    if (left.type == ValueType::kDate && right.type == ValueType::kVarChar) {
      if (auto days = TryParseDateDays(right.value.varchar_value);
          days.HasValue()) {
        if (auto coerced = TryEvaluateBinary(
                op, left, Value::DateFromDays(days.MoveValue()));
            coerced.HasValue()) {
          return coerced;
        }
      }
    } else if (left.type == ValueType::kVarChar &&
               right.type == ValueType::kDate) {
      if (auto days = TryParseDateDays(left.value.varchar_value);
          days.HasValue()) {
        if (auto coerced = TryEvaluateBinary(
                op, Value::DateFromDays(days.MoveValue()), right);
            coerced.HasValue()) {
          return coerced;
        }
      }
    }
    if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract) {
      const auto is_ts_or_dt = [](const Value& v) {
        return v.type == ValueType::kTimestamp ||
               v.type == ValueType::kDatetime;
      };
      if ((is_ts_or_dt(left) && right.IsInterval()) ||
          (is_ts_or_dt(right) && left.IsInterval())) {
        return StatusError(StatusCode::kNotImplemented,
                           "timestamp/INTERVAL operators require TIMESTAMP_ADD "
                           "or TIMESTAMP_SUB");
      }
      if (left.IsInterval() && right.IsInterval()) {
        ASSIGN_OR_RETURN(IntervalValue, lv, TryExtractIntervalValue(left));
        ASSIGN_OR_RETURN(IntervalValue, rv, TryExtractIntervalValue(right));
        ASSIGN_OR_RETURN(
            IntervalValue, res,
            op == BinaryOperation::kAdd ? lv.TryPlus(rv) : lv.TryMinus(rv));
        return Value::Interval(res);
      }
    }
    if (left.type == ValueType::kDate || right.type == ValueType::kDate) {
      return TryDateArithmetic(op, left, right);
    }
    return StatusError(StatusCode::kInvalidArgument, "type mismatch");
  }
  if (left.type == ValueType::kInterval && right.type == ValueType::kInterval &&
      (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) {
    ASSIGN_OR_RETURN(IntervalValue, res,
                     op == BinaryOperation::kAdd
                         ? left.AsInterval().TryPlus(right.AsInterval())
                         : left.AsInterval().TryMinus(right.AsInterval()));
    return Value::Interval(res);
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
    if (left.IsInterval() != right.IsInterval() && IsComparisonBinaryOp(op)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INTERVAL/STRING type mismatch");
    }
    if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract) {
      if (!left.IsInterval() && !right.IsInterval() &&
          HasTimestampShape(left.value.varchar_value) &&
          HasTimestampShape(right.value.varchar_value)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported binary operation");
      }
      if (left.IsInterval() != right.IsInterval() &&
          HasTimestampShape(left.IsInterval() ? right.value.varchar_value
                                              : left.value.varchar_value)) {
        return StatusError(StatusCode::kNotImplemented,
                           "timestamp/INTERVAL operators require TIMESTAMP_ADD "
                           "or TIMESTAMP_SUB");
      }
    }
    if (((left.IsInterval() && right.IsInterval()) ||
         op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract) &&
        IsIntervalTextShape(left.value.varchar_value) &&
        IsIntervalTextShape(right.value.varchar_value)) {
      auto iv1 = IntervalValue::TryParse(left.value.varchar_value);
      auto iv2 = IntervalValue::TryParse(right.value.varchar_value);
      if (iv1.HasValue() && iv2.HasValue()) {
        if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract) {
          ASSIGN_OR_RETURN(IntervalValue, res,
                           op == BinaryOperation::kAdd
                               ? iv1.Value().TryPlus(iv2.Value())
                               : iv1.Value().TryMinus(iv2.Value()));
          return Value::Interval(res);
        }
        if (IsComparisonBinaryOp(op)) {
          return EvalOrdered(op, iv1.Value(), iv2.Value());
        }
      }
    }
  }
  if ((IsNanDouble(*folded_left) || IsNanDouble(*folded_right)) &&
      IsComparisonBinaryOp(op)) {
    return Value(op == BinaryOperation::kNotEquals);
  }
  if (left.type == ValueType::kDate && right.type == ValueType::kDate &&
      op == BinaryOperation::kSubtract) {
    int64_t days = 0;
    if (__builtin_sub_overflow(left.DateDays(), right.DateDays(), &days)) {
      return StatusError(StatusCode::kIsInfinity, "DATE difference overflow");
    }
    return Value(days);
  }
  if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
      op == BinaryOperation::kMultiply || op == BinaryOperation::kDivide ||
      op == BinaryOperation::kModulo) {
    StatusOr<Value> arithmetic = left.TryArithmetic(right, op);
    if (!arithmetic.HasValue()) {
      const Status& status = arithmetic.GetStatus();
      if (status.GetMessage().starts_with("Cannot do ")) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported binary operation");
      }
      return status;
    }
    const Value res = arithmetic.MoveValue();
    return (left.IsUnsigned() || right.IsUnsigned()) ? res.WithUnsigned() : res;
  }
  if (folded_left->type == ValueType::kStruct &&
      folded_right->type == ValueType::kStruct && IsComparisonBinaryOp(op)) {
    const auto& lf = folded_left->StructFields();
    const auto& rf = folded_right->StructFields();
    if (lf.size() != rf.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "cannot compare STRUCT values of different arity");
    }
    if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
      bool saw_null = false;
      for (size_t i = 0; i < lf.size(); ++i) {
        if (lf[i].second.IsNull() || rf[i].second.IsNull()) {
          saw_null = true;
          continue;
        }
        ASSIGN_OR_RETURN(Value, eq,
                         TryEvaluateBinary(BinaryOperation::kEquals,
                                           lf[i].second, rf[i].second));
        if (eq.IsNull()) {
          saw_null = true;
        } else if (!eq.Truthy()) {
          return Value(op == BinaryOperation::kNotEquals);
        }
      }
      return saw_null ? Value() : Value(op == BinaryOperation::kEquals);
    }
    int cmp = 0;
    for (size_t i = 0; i < lf.size(); ++i) {
      if (lf[i].second.IsNull() || rf[i].second.IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(Value, lt,
                       TryEvaluateBinary(BinaryOperation::kLessThan,
                                         lf[i].second, rf[i].second));
      if (lt.IsNull()) {
        return Value();
      }
      if (lt.Truthy()) {
        cmp = -1;
        break;
      }
      ASSIGN_OR_RETURN(Value, gt,
                       TryEvaluateBinary(BinaryOperation::kGreaterThan,
                                         lf[i].second, rf[i].second));
      if (gt.IsNull()) {
        return Value();
      }
      if (gt.Truthy()) {
        cmp = 1;
        break;
      }
    }
    return EvalThreeWay(op, cmp);
  }
  switch (op) {
    case BinaryOperation::kEquals:
      return Value(*folded_left == *folded_right);
    case BinaryOperation::kNotEquals:
      return Value(*folded_left != *folded_right);
    case BinaryOperation::kLessThan: {
      ASSIGN_OR_RETURN(bool, result, folded_left->TryLess(*folded_right));
      return Value(result);
    }
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThanEquals: {
      bool ordered = false;
      if (op == BinaryOperation::kLessThanEquals) {
        ASSIGN_OR_RETURN(bool, cmp, folded_left->TryLess(*folded_right));
        ordered = cmp;
      } else {
        ASSIGN_OR_RETURN(bool, cmp, folded_left->TryGreater(*folded_right));
        ordered = cmp;
      }
      return Value(ordered || *folded_left == *folded_right);
    }
    case BinaryOperation::kGreaterThan: {
      ASSIGN_OR_RETURN(bool, result, folded_left->TryGreater(*folded_right));
      return Value(result);
    }
    default:
      break;
  }
  return StatusError(StatusCode::kRuntimeError, "invalid binary operation");
}

// EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp) kept for the
// remaining planner/executor const-folding callers.
Value EvaluateBinary(BinaryOperation op, const Value& left,
                     const Value& right) {
  return ExcShimUnwrap(TryEvaluateBinary(op, left, right), "EvaluateBinary");
}

StatusOr<bool> NeedsBooleanRight(BinaryOperation op, const Value& left) {
  if (!IsValidBoolOperand(left))
    return StatusError(StatusCode::kInvalidArgument,
                       op == BinaryOperation::kAnd
                           ? "AND requires BOOL operands"
                           : "OR requires BOOL operands");
  return left.IsNull() || left.Truthy() == (op == BinaryOperation::kAnd);
}

namespace {

template <typename... Args>
StatusOr<Value> EvaluateMaybeShortCircuited(BinaryOperation op,
                                            const ExpressionBase& left,
                                            const ExpressionBase& right,
                                            Args&&... args) {
  if (op == BinaryOperation::kAnd || op == BinaryOperation::kOr) {
    ASSIGN_OR_RETURN(Value, left_value, left.TryEvaluate(args...));
    ASSIGN_OR_RETURN(bool, active, NeedsBooleanRight(op, left_value));
    if (!active) return Value(op == BinaryOperation::kOr);
    ASSIGN_OR_RETURN(Value, right_value, right.TryEvaluate(args...));
    return TryEvaluateBinary(op, left_value, right_value);
  }
  ASSIGN_OR_RETURN(Value, left_value, left.TryEvaluate(args...));
  ASSIGN_OR_RETURN(Value, right_value, right.TryEvaluate(args...));
  if (IsComparisonBinaryOp(op)) {
    if constexpr (sizeof...(Args) == 4) {
      auto resolve = [&](const Row* lr, const Schema& ls, const Row* rr,
                         const Schema& rs) {
        ResolveComparisonOperandCollations(&left, &right, lr != nullptr, ls,
                                           rr != nullptr, rs, &left_value,
                                           &right_value);
      };
      resolve(args...);
    } else {
      auto resolve = [&](const Row&, const Schema& s, auto&...) {
        ResolveComparisonOperandCollations(&left, &right, s, &left_value,
                                           &right_value);
      };
      resolve(args...);
    }
  }
  return TryEvaluateBinary(op, left_value, right_value);
}

Type PromotedDoubleOrNumeric(const Type& left, const Type& right,
                             TypeTag fallback) {
  if (left.GetType() == TypeTag::kDouble ||
      right.GetType() == TypeTag::kDouble) {
    return {TypeTag::kDouble};
  }
  if (left.GetType() == TypeTag::kNumeric ||
      right.GetType() == TypeTag::kNumeric) {
    return {TypeTag::kNumeric};
  }
  return {fallback};
}

Type BinaryResultType(BinaryOperation operation, const Expression& left_expr,
                      const Expression& right_expr, const Type& left,
                      const Type& right) {
  if (IsComparison(operation) || operation == BinaryOperation::kAnd ||
      operation == BinaryOperation::kOr || operation == BinaryOperation::kXor ||
      operation == BinaryOperation::kLike ||
      operation == BinaryOperation::kNotLike ||
      operation == BinaryOperation::kIsDistinctFrom ||
      operation == BinaryOperation::kIsNotDistinctFrom) {
    return {TypeTag::kBigInt};
  }
  if (operation == BinaryOperation::kDivide) {
    return PromotedDoubleOrNumeric(left, right, TypeTag::kDouble);
  }
  if (operation == BinaryOperation::kAdd ||
      operation == BinaryOperation::kSubtract) {
    const bool l_date = left.GetType() == TypeTag::kDate;
    const bool r_date = right.GetType() == TypeTag::kDate;
    if (l_date && r_date && operation == BinaryOperation::kSubtract) {
      return {TypeTag::kBigInt};
    }
    const auto is_const_date_varchar = [](const Type& type,
                                          const Expression& expr) {
      if (type.GetType() != TypeTag::kVarChar || !expr ||
          expr->Type() != TypeTag::kConstantValue) {
        return false;
      }
      const Value& val = expr->AsConstantValue().GetValue();
      return !val.IsNull() && val.type == ValueType::kVarChar &&
             !val.IsInterval() &&
             TryParseDateDays(val.value.varchar_value).HasValue();
    };
    if (operation == BinaryOperation::kSubtract &&
        ((l_date && is_const_date_varchar(right, right_expr)) ||
         (r_date && is_const_date_varchar(left, left_expr)))) {
      return {TypeTag::kBigInt};
    }
    if (l_date != r_date) {
      return {TypeTag::kDate};
    }
  }
  if (left.GetType() == TypeTag::kDouble ||
      right.GetType() == TypeTag::kDouble ||
      left.GetType() == TypeTag::kNumeric ||
      right.GetType() == TypeTag::kNumeric) {
    return PromotedDoubleOrNumeric(left, right, TypeTag::kBigInt);
  }
  if ((operation == BinaryOperation::kAdd ||
       operation == BinaryOperation::kSubtract) &&
      ((left.GetType() == TypeTag::kInterval &&
        (right.GetType() == TypeTag::kInterval ||
         right.GetType() == TypeTag::kVarChar)) ||
       (right.GetType() == TypeTag::kInterval &&
        left.GetType() == TypeTag::kVarChar))) {
    return {TypeTag::kInterval};
  }
  if ((operation == BinaryOperation::kAdd ||
       operation == BinaryOperation::kSubtract) &&
      left.GetType() == TypeTag::kVarChar &&
      right.GetType() == TypeTag::kVarChar) {
    if (operation == BinaryOperation::kSubtract) {
      return {TypeTag::kInterval};
    }
    const auto is_const_iv = [](const Expression& expr) {
      if (!expr || expr->Type() != TypeTag::kConstantValue) {
        return false;
      }
      const Value& val = expr->AsConstantValue().GetValue();
      return !val.IsNull() && val.IsInterval();
    };
    if (is_const_iv(left_expr) && is_const_iv(right_expr)) {
      return {TypeTag::kInterval};
    }
    return {TypeTag::kVarChar};
  }
  const auto is_int = [](const Type& t) {
    return t.GetType() == TypeTag::kInteger || t.GetType() == TypeTag::kBigInt;
  };
  if (operation == BinaryOperation::kMultiply &&
      (((left.GetType() == TypeTag::kInterval ||
         left.GetType() == TypeTag::kVarChar) &&
        is_int(right)) ||
       ((right.GetType() == TypeTag::kInterval ||
         right.GetType() == TypeTag::kVarChar) &&
        is_int(left)))) {
    return {TypeTag::kInterval};
  }
  return {TypeTag::kBigInt};
}

}  // namespace

StatusOr<Value> BinaryExpression::TryEvaluate(const Row& row,
                                              const Schema& schema) const {
  if (!left_ || !right_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "binary expression with missing operand");
  }
  return EvaluateMaybeShortCircuited(op_, *left_, *right_, row, schema);
}

StatusOr<Value> BinaryExpression::TryEvaluate(
    const Row* left, const Schema& left_schema, const Row* right,
    const Schema& right_schema) const {
  if (!left_ || !right_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "binary expression with missing operand");
  }
  return EvaluateMaybeShortCircuited(op_, *left_, *right_, left, left_schema,
                                     right, right_schema);
}

StatusOr<Value> BinaryExpression::TryEvaluate(
    const Row& row, const Schema& schema, EvaluationContext& context) const {
  if (!left_ || !right_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "binary expression with missing operand");
  }
  return EvaluateMaybeShortCircuited(op_, *left_, *right_, row, schema,
                                     context);
}

Value BinaryExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "BinaryExpression::Evaluate");
}

Value BinaryExpression::Evaluate(const Row* left, const Schema& left_schema,
                                 const Row* right,
                                 const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "BinaryExpression::Evaluate");
}

Value BinaryExpression::Evaluate(const Row& row, const Schema& schema,
                                 EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "BinaryExpression::Evaluate");
}

Type BinaryExpression::ResultType(const Schema& schema) const {
  if (!left_ || !right_) {
    return {TypeTag::kInvalid};
  }
  return BinaryResultType(op_, left_, right_, left_->ResultType(schema),
                          right_->ResultType(schema));
}

Type BinaryExpression::ResultType(const Schema& left,
                                  const Schema& right) const {
  if (!left_ || !right_) {
    return {TypeTag::kInvalid};
  }
  return BinaryResultType(op_, left_, right_, left_->ResultType(left, right),
                          right_->ResultType(left, right));
}

std::string BinaryExpression::ToString() const {
  const std::string left_text = left_ ? left_->ToString() : "<null>";
  const std::string right_text = right_ ? right_->ToString() : "<null>";
  return "(" + left_text + " " + std::string(tinylamb::ToString(op_)) + " " +
         right_text + ")";
}

void BinaryExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
