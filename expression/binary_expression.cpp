/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "binary_expression.hpp"

// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX timegm
#include <time.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <limits>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/json_string.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/platform/time_format.hpp"
#include "common/string_util.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

std::unordered_set<ColumnName> BinaryExpression::TouchedColumns() const {
  // Hand-built or rewrite-damaged nodes can carry null children; treat them
  // as touching nothing instead of dereferencing a null Expression.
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

bool IsStructJson(std::string_view s) {
  return s.size() >= 2 && s.front() == '{' && s.back() == '}';
}

std::vector<std::string> ExtractStructValues(std::string_view json) {
  std::vector<std::string> values;
  if (!IsStructJson(json)) {
    return values;
  }
  std::string_view inner = json.substr(1, json.size() - 2);
  int depth = 0;
  bool in_string = false;
  size_t start = 0;
  std::vector<std::string_view> parts;
  for (size_t i = 0; i < inner.size(); ++i) {
    char c = inner[i];
    if (in_string) {
      if (c == '\\' && i + 1 < inner.size()) {
        ++i;
        continue;
      }
      if (c == '"') {
        in_string = false;
      }
      continue;
    }
    if (c == '"') {
      in_string = true;
      continue;
    }
    if (c == '{' || c == '[' || c == '(') {
      ++depth;
      continue;
    }
    if (c == '}' || c == ']' || c == ')') {
      if (depth > 0) {
        --depth;
      }
      continue;
    }
    if (c == ',' && depth == 0) {
      parts.push_back(inner.substr(start, i - start));
      start = i + 1;
    }
  }
  if (start < inner.size()) {
    parts.push_back(inner.substr(start));
  }
  for (auto p : parts) {
    while (!p.empty() &&
           (std::isspace(static_cast<unsigned char>(p.front())) != 0)) {
      p.remove_prefix(1);
    }
    while (!p.empty() &&
           (std::isspace(static_cast<unsigned char>(p.back())) != 0)) {
      p.remove_suffix(1);
    }
    size_t colon = std::string_view::npos;
    {
      bool key_in_string = false;
      int key_depth = 0;
      for (size_t j = 0; j < p.size(); ++j) {
        const char ch = p[j];
        if (key_in_string) {
          if (ch == '\\' && j + 1 < p.size()) {
            ++j;
          } else if (ch == '"') {
            key_in_string = false;
          }
          continue;
        }
        if (ch == '"') {
          key_in_string = true;
        } else if (ch == '{' || ch == '[' || ch == '(') {
          ++key_depth;
        } else if ((ch == '}' || ch == ']' || ch == ')') && key_depth > 0) {
          --key_depth;
        } else if (ch == ':' && key_depth == 0) {
          colon = j;
          break;
        }
      }
    }
    if (colon != std::string_view::npos) {
      p = p.substr(colon + 1);
      while (!p.empty() &&
             (std::isspace(static_cast<unsigned char>(p.front())) != 0)) {
        p.remove_prefix(1);
      }
    }
    values.emplace_back(p);
  }
  return values;
}

// Row-comparison semantics for STRUCT equality (ANSI row value comparison):
// a pair of non-NULL, differing fields decides FALSE outright; any field
// pair involving NULL yields UNKNOWN unless another pair decided FALSE.
Value StructJsonCompare(std::string_view lhs, std::string_view rhs) {
  if (!IsStructJson(lhs) || !IsStructJson(rhs)) {
    return Value(lhs == rhs);
  }
  auto v1 = ExtractStructValues(lhs);
  auto v2 = ExtractStructValues(rhs);
  if (v1.empty() && v2.empty()) {
    return Value(lhs == rhs);
  }
  if (v1.empty() || v1.size() != v2.size()) {
    return Value(false);
  }
  bool saw_null = false;
  for (size_t i = 0; i < v1.size(); ++i) {
    if (v1[i] == "null" || v2[i] == "null") {
      saw_null = true;
      continue;
    }
    if (v1[i] != v2[i]) {
      return Value(false);
    }
  }
  return saw_null ? Value() : Value(true);
}

std::optional<int> StructJsonOrderCompare(std::string_view lhs,
                                          std::string_view rhs);

std::optional<int> CompareStructFieldToken(  // NOLINT(misc-no-recursion)
    std::string_view a, std::string_view b) {
  if (a == b) {
    return 0;
  }
  if (IsStructJson(a) && IsStructJson(b)) {
    return StructJsonOrderCompare(a, b);
  }
  if (a.size() >= 2 && a.front() == '"' && a.back() == '"' && b.size() >= 2 &&
      b.front() == '"' && b.back() == '"') {
    const auto da = json_text::DecodeJsonString(a);
    const auto db = json_text::DecodeJsonString(b);
    if (da.has_value() && db.has_value()) {
      return *da < *db ? -1 : (*da > *db ? 1 : 0);
    }
    return a < b ? -1 : 1;
  }
  if ((a == "true" || a == "false") && (b == "true" || b == "false")) {
    return a == "false" ? -1 : 1;
  }
  int64_t ia = 0;
  int64_t ib = 0;
  const auto [pa, eca] = std::from_chars(a.data(), a.data() + a.size(), ia);
  const auto [pb, ecb] = std::from_chars(b.data(), b.data() + b.size(), ib);
  if (eca == std::errc() && pa == a.data() + a.size() && ecb == std::errc() &&
      pb == b.data() + b.size()) {
    return ia < ib ? -1 : (ia > ib ? 1 : 0);
  }
  const std::string sa(a);
  const std::string sb(b);
  char* end_a = nullptr;
  char* end_b = nullptr;
  const double da = std::strtod(sa.c_str(), &end_a);
  const double db = std::strtod(sb.c_str(), &end_b);
  if (end_a == sa.c_str() + sa.size() && end_b == sb.c_str() + sb.size() &&
      !std::isnan(da) && !std::isnan(db)) {
    return da < db ? -1 : (da > db ? 1 : 0);
  }
  return a < b ? -1 : 1;
}

// Positional lexicographical ordering for STRUCT JSON values (ignoring field
// names so `<`, `<=`, `>`, `>=` satisfy trichotomy with `StructJsonCompare`).
std::optional<int> StructJsonOrderCompare(  // NOLINT(misc-no-recursion)
    std::string_view lhs, std::string_view rhs) {
  if (!IsStructJson(lhs) || !IsStructJson(rhs)) {
    return lhs < rhs ? -1 : (lhs > rhs ? 1 : 0);
  }
  auto v1 = ExtractStructValues(lhs);
  auto v2 = ExtractStructValues(rhs);
  if (v1.empty() && v2.empty()) {
    return lhs < rhs ? -1 : (lhs > rhs ? 1 : 0);
  }
  const size_t n = std::min(v1.size(), v2.size());
  for (size_t i = 0; i < n; ++i) {
    if (v1[i] == "null" || v2[i] == "null") {
      return std::nullopt;
    }
    const std::optional<int> cmp = CompareStructFieldToken(v1[i], v2[i]);
    if (!cmp.has_value()) {
      return std::nullopt;
    }
    if (*cmp != 0) {
      return cmp;
    }
  }
  if (v1.size() != v2.size()) {
    return v1.size() < v2.size() ? -1 : 1;
  }
  return 0;
}

bool IsComparisonOp(BinaryOperation op) {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
    case BinaryOperation::kLike:
    case BinaryOperation::kNotLike:
    case BinaryOperation::kIsDistinctFrom:
    case BinaryOperation::kIsNotDistinctFrom:
      return true;
    default:
      return false;
  }
}

// DATE arithmetic (GoogleSQL surface): DATE ± INTERVAL, DATE ± INT64 (days),
// INT64 + DATE, and DATE - DATE → INT64 day difference (a DATE_DIFF-like
// design choice; GoogleSQL `-` on dates yields INTERVAL). The INTERVAL operand
// arrives as one of two string shapes: the relational interpreter renders
// interval literals as "<amount> <unit>" ("3 day"), while the AST/bytecode
// layer carries the canonical IntervalValue text ("0-0 3 0:0:0").  Calendar
// months are applied first (clamped to month end) and then days, matching
// DATE_ADD semantics; a nonzero time component (`iv.nanos != 0`) is rejected
// with `StatusCode::kInvalidArgument` (GoogleSQL DATE arithmetic only accepts
// day-granularity intervals).
StatusOr<IntervalValue> TryParseIntervalOperand(std::string_view text) {
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.front())) != 0)) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.back())) != 0)) {
    text.remove_suffix(1);
  }
  // "<amount> <alphabetic-unit>" → parse with an explicit unit; anything else
  // (already-unit-less composite text) parses as a whole.  The amount side is
  // validated as a number so garbage like "not a date" is rejected instead of
  // silently parsing to a zero interval.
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
          continue;
        }
        if (c == '.' && !dot) {
          dot = true;
          continue;
        }
        return false;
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
  // T444 (P381): `-INT64_MIN` is UB in C++ even though two's-complement
  // hardware wraps "correctly"; Debug/UBSan/-ftrapv builds trap.  Negate
  // through checked 0 - x and surface the same range error the unsigned arm
  // below already uses (type/date.cpp's TryAddDateIntervalDays likewise
  // rejects via __builtin_*_overflow).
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
      ASSIGN_OR_RETURN(int64_t, month_shifted,
                       TryAddDateIntervalDays(shifted, months, "month"));
      shifted = month_shifted;
    }
    if (day_count != 0) {
      ASSIGN_OR_RETURN(int64_t, day_shifted,
                       TryAddDateIntervalDays(shifted, day_count, "day"));
      shifted = day_shifted;
    }
    return Value::DateFromDays(shifted);
  };
  if (left.type == ValueType::kDate && right.type == ValueType::kInt64) {
    int64_t delta = right.value.int_value;
    if (right.IsUnsigned()) {
      // An unsigned INT64 holds 2^63..2^64-1 in its signed bit pattern;
      // treating those bits as a signed day count reverses the direction.
      const auto unsigned_delta = static_cast<uint64_t>(delta);
      if (unsigned_delta > static_cast<uint64_t>(INT64_MAX)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE arithmetic offset out of range");
      }
      delta = static_cast<int64_t>(unsigned_delta);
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
  // INT64 - DATE is not a DATE (and not a GoogleSQL signature at all).
  if (left.type == ValueType::kDate && right.type == ValueType::kVarChar) {
    // A date-shaped operand is coerced by the caller into a DATE (the
    // comparison path above); reaching here with one means DATE - DATE under
    // the string-cell representation, i.e. the day difference.
    if (auto as_days = TryParseDateDays(right.value.varchar_value);
        as_days.HasValue() && sub) {
      return Value(left.DateDays() - as_days.Value());
    }
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     TryParseIntervalOperand(right.value.varchar_value));
    if (iv.nanos != 0) {
      // GoogleSQL: DATE arithmetic only accepts day-granularity intervals
      // (INTERVAL 24 HOUR against a DATE has no matching signature).
      return StatusError(StatusCode::kInvalidArgument, "type mismatch");
    }
    int64_t months = iv.months;
    int64_t day_count = iv.days;
    if (sub) {
      ASSIGN_OR_RETURN(int64_t, neg_months, try_negate(months));
      months = neg_months;
      ASSIGN_OR_RETURN(int64_t, neg_days, try_negate(day_count));
      day_count = neg_days;
    }
    return apply(left.DateDays(), months, day_count);
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kDate) {
    if (add) {
      // INTERVAL + DATE; a date-shaped string never reaches here for kAdd
      // (the caller's coercion turns it into an invalid DATE + DATE).
      ASSIGN_OR_RETURN(IntervalValue, iv,
                       TryParseIntervalOperand(left.value.varchar_value));
      if (iv.nanos != 0) {
        return StatusError(StatusCode::kInvalidArgument, "type mismatch");
      }
      return apply(right.DateDays(), iv.months, iv.days);
    }
    // date-string - DATE and interval - DATE are both invalid.
    return StatusError(StatusCode::kInvalidArgument, "type mismatch");
  }
  return StatusError(StatusCode::kInvalidArgument, "type mismatch");
}

}  // namespace

std::string FoldCase(std::string_view s) {
  // The single fold rule for case-insensitive collation: ordering (type/
  // collation.hpp) and grouping fold exactly the same way, so a predicate and
  // an ORDER BY can never disagree about which rows are peers.
  return FoldCaseForCollation(s);
}

namespace {

bool Like(std::string_view value, std::string_view pattern) {
  // Lean proofs: lean/TinylambOpt/LikeSegmentChain.lean (anchored_chain_iff),
  //   lean/TinylambOpt/LikeUnderscore.lean (raw_like_fast_sound),
  //   lean/TinylambOpt/LikeShiftAnd.lean (shiftAnd_iff)
  return EscapedLikeMatch(value, pattern);
}

}  // namespace

bool PlainStringComparable(std::string_view s) {
  if (!s.empty() && (std::isspace(static_cast<unsigned char>(s.front())) != 0 ||
                     std::isspace(static_cast<unsigned char>(s.back())) != 0)) {
    return false;
  }
  if (s.find(' ') != std::string_view::npos) {
    // Only interval-shaped text (leading digit / sign) or timestamp-shaped
    // text (YYYY-MM-DD ...) can coerce on comparison; ordinary multi-word
    // strings such as "Center Fielder" compare purely by bytes.
    const auto c0 = static_cast<unsigned char>(s.front());
    if (std::isdigit(c0) != 0 || c0 == '-' || c0 == '+') {
      return false;
    }
  }
  if (s.size() >= 19 && s[4] == '-' && s[7] == '-' &&
      (s[10] == 'T' || s[10] == 't')) {
    return false;
  }
  return !IsStructJson(s);
}

StatusOr<Value> TryEvaluateBinary(BinaryOperation op, const Value& left,
                                  const Value& right) {
  // These predicates are two-valued even when either operand is NULL.  Keep
  // them ahead of the ordinary comparison NULL propagation below.
  if (op == BinaryOperation::kIsDistinctFrom ||
      op == BinaryOperation::kIsNotDistinctFrom) {
    if (left.IsNull() || right.IsNull()) {
      const bool equal = left.IsNull() && right.IsNull();
      return Value(op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal);
    }
    const auto is_nan = [](const Value& v) {
      return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
    };
    const auto is_numeric = [](const Value& v) {
      return v.type == ValueType::kInt64 || v.type == ValueType::kDouble ||
             v.type == ValueType::kNumeric;
    };
    if (is_nan(left) || is_nan(right)) {
      if (!is_numeric(left) || !is_numeric(right)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Cannot compare incompatible types with "
                           "IS [NOT] DISTINCT FROM");
      }
      const bool equal = is_nan(left) && is_nan(right);
      return Value(op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal);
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
      return Value(op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal);
    }
    if ((left.type == ValueType::kStruct && right.type == ValueType::kVarChar &&
         IsStructJson(right.value.varchar_value)) ||
        (right.type == ValueType::kStruct && left.type == ValueType::kVarChar &&
         IsStructJson(left.value.varchar_value))) {
      const Value lhs_json =
          left.type == ValueType::kStruct ? Value(left.AsString()) : left;
      const Value rhs_json =
          right.type == ValueType::kStruct ? Value(right.AsString()) : right;
      return TryEvaluateBinary(op, lhs_json, rhs_json);
    }
    if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
        IsStructJson(left.value.varchar_value) &&
        IsStructJson(right.value.varchar_value)) {
      const bool ci = left.IsCaseInsensitive() || right.IsCaseInsensitive();
      const std::string folded_left_str =
          ci ? FoldCase(left.value.varchar_value) : std::string();
      const std::string folded_right_str =
          ci ? FoldCase(right.value.varchar_value) : std::string();
      const std::string_view lhs_json =
          ci ? std::string_view(folded_left_str)
             : std::string_view(left.value.varchar_value);
      const std::string_view rhs_json =
          ci ? std::string_view(folded_right_str)
             : std::string_view(right.value.varchar_value);
      auto v1 = ExtractStructValues(lhs_json);
      auto v2 = ExtractStructValues(rhs_json);
      bool equal = false;
      if (v1.empty() && v2.empty()) {
        equal = true;
      } else if (v1.size() == v2.size()) {
        equal = true;
        for (size_t i = 0; i < v1.size(); ++i) {
          if (v1[i] != v2[i]) {
            equal = false;
            break;
          }
        }
      }
      return Value(op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal);
    }
    ASSIGN_OR_RETURN(Value, eq_val,
                     TryEvaluateBinary(BinaryOperation::kEquals, left, right));
    const bool equal = !eq_val.IsNull() && eq_val.Truthy();
    return Value(op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal);
  }
  auto is_valid_bool_operand = [](const Value& v) {
    return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1));
  };
  if (op == BinaryOperation::kAnd) {
    if (!is_valid_bool_operand(left) || !is_valid_bool_operand(right)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "AND requires BOOL operands");
    }
    if ((!left.IsNull() && !left.Truthy()) ||
        (!right.IsNull() && !right.Truthy())) {
      return Value(false);
    }
    if (left.IsNull() || right.IsNull()) {
      return Value();
    }
    return Value(true);
  }
  if (op == BinaryOperation::kOr) {
    if (!is_valid_bool_operand(left) || !is_valid_bool_operand(right)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "OR requires BOOL operands");
    }
    if ((!left.IsNull() && left.Truthy()) ||
        (!right.IsNull() && right.Truthy())) {
      return Value(true);
    }
    if (left.IsNull() || right.IsNull()) {
      return Value();
    }
    return Value(false);
  }
  if (op == BinaryOperation::kXor) {
    if (!is_valid_bool_operand(left) || !is_valid_bool_operand(right)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "XOR requires BOOL operands");
    }
    if (left.IsNull() || right.IsNull()) {
      return Value();
    }
    return Value(left.Truthy() != right.Truthy());
  }
  if (left.IsNull() || right.IsNull()) {
    return Value();
  }
  // Explicit but incompatible string collations (binary vs
  // case-insensitive) make the comparison ambiguous: GoogleSQL rejects the
  // pair instead of silently folding one side, matching the IN-list guard
  // in in_expression.cpp.  Placed before every comparison fast path so the
  // byte-compare, timestamp-instant and fold routes all observe it.
  if (IsComparisonOp(op) && HaveConflictingCollations(left, right)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Collation conflict between comparison operands");
  }
  // Homogeneous scalar comparisons dominate scan/join/aggregation predicate
  // work, so resolve them before the canonical dispatch below (which copies
  // both operands for collation folding and walks the whole operator ladder).
  // Anything unusual — unsigned tags, case-insensitive collation, JSON or
  // interval-shaped text, timestamp strings — falls through unchanged.
  if (IsComparisonOp(op) && left.type == right.type) [[likely]] {
    switch (left.type) {
      case ValueType::kInt64:
      case ValueType::kDate: {
        if (left.IsUnsigned() || right.IsUnsigned()) [[unlikely]] {
          break;
        }
        const int64_t l = left.value.int_value;
        const int64_t r = right.value.int_value;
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
            break;
        }
        break;
      }
      case ValueType::kDouble: {
        const double l = left.value.double_value;
        const double r = right.value.double_value;
        if (std::isnan(l) || std::isnan(r)) [[unlikely]] {
          // IEEE unordered: equals is false, not-equals true, ordered false.
          switch (op) {
            case BinaryOperation::kEquals:
              return Value(false);
            case BinaryOperation::kNotEquals:
              return Value(true);
            case BinaryOperation::kLessThan:
            case BinaryOperation::kLessThanEquals:
            case BinaryOperation::kGreaterThan:
            case BinaryOperation::kGreaterThanEquals:
              return Value(false);
            default:
              break;
          }
          break;
        }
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
            break;
        }
        break;
      }
      case ValueType::kNumeric: {
        const int cmp = Numeric128::Compare(left.value.numeric_value,
                                            right.value.numeric_value);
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
            break;
        }
        break;
      }
      case ValueType::kVarChar: {
        if (left.IsCaseInsensitive() || right.IsCaseInsensitive())
            [[unlikely]] {
          break;
        }
        const std::string_view l = left.value.varchar_value;
        const std::string_view r = right.value.varchar_value;
        // Interval equivalence and timestamp coercion both require shape
        // markers (' ' for interval/timestamp text, 'T'-shaped timestamps),
        // and structured JSON requires '{'...'}'.  When neither operand
        // carries any such marker the SQL comparison is byte comparison.
        if (PlainStringComparable(l) && PlainStringComparable(r)) [[likely]] {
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
              break;
          }
        }
        break;
      }
      default:
        break;
    }
  }
  // Comparisons are symmetric: when either operand is a DATE, a
  // date-shaped STRING on the other side is coerced before comparing (the
  // AST represents a bare DATE literal as STRING).
  if (IsComparisonOp(op)) {
    auto as_date = [](const Value& value) -> std::optional<int64_t> {
      if (value.type == ValueType::kDate) {
        return value.value.int_value;
      }
      if (value.type != ValueType::kVarChar) {
        return std::nullopt;
      }
      // Shape gate before parsing: a 10-char ISO date candidate avoids the
      // heap allocation of materializing the text for every row compared.
      const std::string_view text = value.value.varchar_value;
      if (text.size() != 10 || text[4] != '-' || text[7] != '-') {
        return std::nullopt;
      }
      if (auto days = TryParseDateDays(text); days.HasValue()) {
        return days.Value();
      }
      return std::nullopt;
    };
    if (left.type == ValueType::kDate || right.type == ValueType::kDate) {
      const auto lhs = as_date(left);
      const auto rhs = as_date(right);
      if (lhs && rhs) {
        const int64_t a = *lhs;
        const int64_t b = *rhs;
        switch (op) {
          case BinaryOperation::kEquals:
            return Value(a == b);
          case BinaryOperation::kNotEquals:
            return Value(a != b);
          case BinaryOperation::kLessThan:
            return Value(a < b);
          case BinaryOperation::kLessThanEquals:
            return Value(a <= b);
          case BinaryOperation::kGreaterThan:
            return Value(a > b);
          case BinaryOperation::kGreaterThanEquals:
            return Value(a >= b);
          default:
            break;
        }
      }
    }
    // Timestamp-shaped text -> (UTC epoch seconds, fractional nanoseconds).
    // An explicit "+HH[:MM]" / "-HH" / "Z" suffix fixes the instant; a
    // zone-less civil text is read in the session default zone (UTC unless
    // SET), exactly like CAST(x AS TIMESTAMP).
    struct Instant {
      int64_t seconds{0};
      int64_t nanos{0};
    };
    auto timestamp_instant =
        [](std::string_view text) -> std::optional<Instant> {
      while (!text.empty() &&
             std::isspace(static_cast<unsigned char>(text.front())) != 0) {
        text.remove_prefix(1);
      }
      while (!text.empty() &&
             std::isspace(static_cast<unsigned char>(text.back())) != 0) {
        text.remove_suffix(1);
      }
      if (text.size() < 19 || text[4] != '-' || text[7] != '-' ||
          (text[10] != ' ' && text[10] != 'T' && text[10] != 't') ||
          text[13] != ':' || text[16] != ':') {
        return std::nullopt;
      }
      // Mirror CAST's ParseCivilTime strictness: every civil field must be
      // fixed-width ASCII digits (no leading signs or embedded whitespace).
      // Field ranges are validated explicitly below because std::tm/TimeGm
      // would otherwise normalize impossible values into a real instant.
      auto parse_digits = [](std::string_view sv, size_t offset,
                             size_t count) -> std::optional<int> {
        int val = 0;
        for (size_t i = 0; i < count; ++i) {
          const auto ch = static_cast<unsigned char>(sv[offset + i]);
          if (ch < '0' || ch > '9') {
            return std::nullopt;
          }
          val = (val * 10) + (ch - '0');
        }
        return val;
      };
      const auto year_opt = parse_digits(text, 0, 4);
      const auto month_opt = parse_digits(text, 5, 2);
      const auto day_opt = parse_digits(text, 8, 2);
      const auto hour_opt = parse_digits(text, 11, 2);
      const auto minute_opt = parse_digits(text, 14, 2);
      const auto second_opt = parse_digits(text, 17, 2);
      if (!year_opt || !month_opt || !day_opt || !hour_opt || !minute_opt ||
          !second_opt) {
        return std::nullopt;
      }
      const int year = *year_opt;
      const int month = *month_opt;
      const int day = *day_opt;
      const int hour = *hour_opt;
      const int minute = *minute_opt;
      const int second = *second_opt;
      // Mirror the CAST-side ParseCivilTime bounds: an out-of-range or
      // nonexistent calendar value is not a timestamp spelling. second == 60
      // is a leap second: both CAST (which normalizes it to the next
      // minute/hour/day) and TimeGm here carry it into the following instant,
      // so the same literal has the same value on either path.
      if (year < 1 || year > 9999 || month < 1 || month > 12 || day < 1 ||
          day > 31 || hour < 0 || hour > 23 || minute < 0 || minute > 59 ||
          second < 0 || second > 60 ||
          !std::chrono::year_month_day{
              std::chrono::year{year},
              std::chrono::month{static_cast<unsigned>(month)},
              std::chrono::day{static_cast<unsigned>(day)}}
               .ok()) {
        return std::nullopt;
      }
      std::tm tm{};
      tm.tm_year = year - 1900;
      tm.tm_mon = month - 1;
      tm.tm_mday = day;
      tm.tm_hour = hour;
      tm.tm_min = minute;
      tm.tm_sec = second;
      Instant instant;
      instant.seconds = platform::TimeGm(&tm);
      // Fractional seconds compare by VALUE (".5" == ".500000"), not as
      // digit strings. Canonical TIMESTAMP literals and CAST(... AS TIMESTAMP)
      // carry at most 9 fractional digits (nanoseconds); reject empty
      // fractions (".") and >9-digit sub-nanosecond strings so raw strings
      // with extra digits fall back to string comparison and agree with
      // GROUP BY / COUNT(DISTINCT) hashing.
      size_t pos = 19;
      if (pos < text.size() && text[pos] == '.') {
        ++pos;
        size_t digits = 0;
        int64_t scale = 100000000;
        while (pos < text.size() &&
               std::isdigit(static_cast<unsigned char>(text[pos])) != 0) {
          if (digits >= 9) {
            return std::nullopt;
          }
          instant.nanos += (text[pos] - '0') * scale;
          scale /= 10;
          ++digits;
          ++pos;
        }
        if (digits == 0) {
          return std::nullopt;
        }
      }
      // Only a fractional part and a zone marker may follow the 19-char
      // civil prefix. Trailing junk ("...00garbage") must not be silently
      // ignored as if it were a valid timestamp spelling.
      if (pos < text.size() && text[pos] != '+' && text[pos] != '-' &&
          text[pos] != 'Z' && text[pos] != 'z') {
        return std::nullopt;
      }
      const size_t zone = text.find_first_of("+-Zz", 19);
      if (zone == std::string_view::npos) {
        StatusOr<int> default_offset = TryTimeZoneOffsetAtLocalTime(
            GetDefaultTimeZone(), year, static_cast<unsigned>(month),
            static_cast<unsigned>(day), hour, minute, second);
        if (!default_offset.HasValue()) {
          return std::nullopt;
        }
        instant.seconds -= default_offset.Value();
      } else if (text[zone] == 'Z' || text[zone] == 'z') {
        if (zone + 1 != text.size()) {
          return std::nullopt;
        }
      } else {
        // An explicit numeric offset names the string's own zone: convert to
        // UTC instead of silently treating every offset as UTC.  "+05:30"
        // means local time is 5h30 AHEAD of UTC, so UTC = civil - offset.
        // The shared zone parser applies the same +HH:MM / +HHMM / +HH
        // grammar and bounds CAST enforces — a bare "+0530" is 5h30m, not
        // 530 hours — and a malformed suffix means this is not a timestamp
        // spelling at all.
        const std::string suffix(text.substr(zone));
        StatusOr<int> zone_offset = TryTimeZoneOffsetAtLocalTime(
            suffix, year, static_cast<unsigned>(month),
            static_cast<unsigned>(day), hour, minute, second);
        if (!zone_offset.HasValue()) {
          return std::nullopt;
        }
        instant.seconds -= zone_offset.Value();
      }
      return instant;
    };
    if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
      const std::string_view lhs(left.value.varchar_value);
      const std::string_view rhs(right.value.varchar_value);
      if (LooksLikeTimestampText(lhs) && LooksLikeTimestampText(rhs)) {
        const auto a = timestamp_instant(lhs);
        const auto b = timestamp_instant(rhs);
        if (a && b) {
          // One total order on instants for every operator: = and < can no
          // longer both hold for one pair (the former +-8h "equivalent
          // default zone" special case made equality non-transitive).
          const int cmp =
              a->seconds != b->seconds
                  ? (a->seconds < b->seconds ? -1 : 1)
                  : (a->nanos != b->nanos ? (a->nanos < b->nanos ? -1 : 1) : 0);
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
              break;
          }
        }
      }
    }
  }
  // Bit shifts operate on the two's-complement representation with logical
  // (unsigned) semantics, matching GoogleSQL: shift amounts >= 64 yield 0 and
  // negative amounts raise INVALID_ARGUMENT.
  if (op == BinaryOperation::kShiftLeft || op == BinaryOperation::kShiftRight) {
    if (left.type != ValueType::kInt64 || right.type != ValueType::kInt64) {
      return StatusError(StatusCode::kInvalidArgument,
                         "bitwise shift requires integer operands");
    }
    // GoogleSQL shifts return the LEFT operand's type; the right operand is
    // only a shift count and its signedness must not affect the result tag.
    const bool is_u = left.IsUnsigned();
    auto with_u = [&](const Value& v) { return is_u ? v.WithUnsigned() : v; };
    const int64_t amount = right.value.int_value;
    // An UNSIGNED shift count >= 2^63 is a huge positive amount (the result
    // is 0), not a negative offset; only a signed count can be negative.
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
  // Collation-aware normalization: when either operand carries a
  // case-insensitive collator, both sides fold to lowercase.  GoogleSQL
  // resolves an explicit COLLATE on one side for the whole comparison.
  // Only the case-insensitive path needs folded copies; building two deep
  // Value copies for every comparison would pay two heap round-trips per row
  // for the common (no collation) case.
  std::optional<Value> folded_left_storage;
  std::optional<Value> folded_right_storage;
  const Value* folded_left = &left;
  const Value* folded_right = &right;
  if (IsComparisonOp(op) && left.type == ValueType::kVarChar &&
      right.type == ValueType::kVarChar &&
      (left.IsCaseInsensitive() || right.IsCaseInsensitive())) {
    // Tags ride along so downstream LIKE validation still sees the collator.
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
    if (HasTrailingUnescapedBackslash(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "generic::out_of_range: LIKE pattern ends with a backslash");
    }
    if ((folded_left->IsCaseInsensitive() ||
         folded_right->IsCaseInsensitive()) &&
        HasUnescapedLikeUnderscore(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "LIKE pattern has '_' which is not allowed when its operands have "
          "collation: " +
              std::string(pattern));
    }
    const bool matched = Like(folded_left->value.varchar_value, pattern);
    return Value(op == BinaryOperation::kLike ? matched : !matched);
  }
  if ((left.type == ValueType::kNumeric || right.type == ValueType::kNumeric) &&
      (left.type == ValueType::kNumeric || left.type == ValueType::kInt64 ||
       left.type == ValueType::kDouble) &&
      (right.type == ValueType::kNumeric || right.type == ValueType::kInt64 ||
       right.type == ValueType::kDouble)) {
    const auto eval_cmp = [&](int cmp) -> StatusOr<Value> {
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
          return StatusError(StatusCode::kInvalidArgument,
                             "unsupported binary operation");
      }
    };
    const auto eval_numeric_arith =
        [&](const Numeric128& l, const Numeric128& r) -> StatusOr<Value> {
      switch (op) {
        case BinaryOperation::kAdd: {
          ASSIGN_OR_RETURN(Numeric128, res, Numeric128::Add(l, r));
          return Value::Numeric(res);
        }
        case BinaryOperation::kSubtract: {
          ASSIGN_OR_RETURN(Numeric128, res, Numeric128::Subtract(l, r));
          return Value::Numeric(res);
        }
        case BinaryOperation::kMultiply: {
          ASSIGN_OR_RETURN(Numeric128, res, Numeric128::Multiply(l, r));
          return Value::Numeric(res);
        }
        case BinaryOperation::kDivide: {
          ASSIGN_OR_RETURN(Numeric128, res, Numeric128::Divide(l, r));
          return Value::Numeric(res);
        }
        case BinaryOperation::kModulo: {
          if (r.IsZero()) {
            return StatusError(StatusCode::kIsInfinity, "division by zero");
          }
          ASSIGN_OR_RETURN(Numeric128, rem, Numeric128::Mod(l, r));
          return Value::Numeric(rem);
        }
        default:
          return StatusError(StatusCode::kInvalidArgument,
                             "unsupported binary operation");
      }
    };
    if (left.type == ValueType::kDouble || right.type == ValueType::kDouble) {
      const bool left_is_double = left.type == ValueType::kDouble;
      const double d =
          left_is_double ? left.value.double_value : right.value.double_value;
      const Numeric128 num =
          left_is_double ? right.value.numeric_value : left.value.numeric_value;
      if (IsComparisonOp(op)) {
        if (std::isnan(d)) {
          return Value(op == BinaryOperation::kNotEquals);
        }
        const int num_vs_d = num.CompareWithDouble(d);
        return eval_cmp(left_is_double ? -num_vs_d : num_vs_d);
      }
      const double lhs = left_is_double ? d : num.ToDouble();
      const double rhs = left_is_double ? num.ToDouble() : d;
      switch (op) {
        case BinaryOperation::kAdd: {
          const double res = lhs + rhs;
          if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
            return StatusError(StatusCode::kIsInfinity, "double overflow");
          }
          return Value(res);
        }
        case BinaryOperation::kSubtract: {
          const double res = lhs - rhs;
          if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
            return StatusError(StatusCode::kIsInfinity, "double overflow");
          }
          return Value(res);
        }
        case BinaryOperation::kMultiply: {
          const double res = lhs * rhs;
          if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
            return StatusError(StatusCode::kIsInfinity, "double overflow");
          }
          return Value(res);
        }
        case BinaryOperation::kDivide: {
          if (rhs == 0.0) {
            return StatusError(StatusCode::kIsInfinity, "division by zero");
          }
          const double res = lhs / rhs;
          if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
            return StatusError(StatusCode::kIsInfinity, "double overflow");
          }
          return Value(res);
        }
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
    if (left.type == ValueType::kInt64 || right.type == ValueType::kInt64) {
      const bool left_is_int = left.type == ValueType::kInt64;
      const Value& iv = left_is_int ? left : right;
      const Numeric128 num =
          left_is_int ? right.value.numeric_value : left.value.numeric_value;
      if (IsComparisonOp(op)) {
        const int num_vs_i =
            iv.IsUnsigned() ? num.CompareWithUint64(
                                  static_cast<uint64_t>(iv.value.int_value))
                            : num.CompareWithInt64(iv.value.int_value);
        return eval_cmp(left_is_int ? -num_vs_i : num_vs_i);
      }
      const Numeric128 promoted =
          iv.IsUnsigned() ? Numeric128::FromUint64(
                                static_cast<uint64_t>(iv.value.int_value), 0)
                          : Numeric128::FromInt64(iv.value.int_value, 0);
      return left_is_int ? eval_numeric_arith(promoted, num)
                         : eval_numeric_arith(num, promoted);
    }
    if (IsComparisonOp(op)) {
      return eval_cmp(Numeric128::Compare(left.value.numeric_value,
                                          right.value.numeric_value));
    }
    return eval_numeric_arith(left.value.numeric_value,
                              right.value.numeric_value);
  }
  const bool numeric =
      (left.type == ValueType::kInt64 || left.type == ValueType::kDouble) &&
      (right.type == ValueType::kInt64 || right.type == ValueType::kDouble);
  if (numeric && left.type == ValueType::kInt64 &&
      right.type == ValueType::kInt64 &&
      (left.IsUnsigned() || right.IsUnsigned())) {
    const bool mixed_signedness = left.IsUnsigned() != right.IsUnsigned();
    const auto lhs_unsigned = static_cast<uint64_t>(left.value.int_value);
    const auto rhs_unsigned = static_cast<uint64_t>(right.value.int_value);
    const bool lhs_negative = !left.IsUnsigned() && left.value.int_value < 0;
    const bool rhs_negative = !right.IsUnsigned() && right.value.int_value < 0;
    auto compare = [&]() {
      if (!mixed_signedness) {
        return lhs_unsigned < rhs_unsigned   ? -1
               : lhs_unsigned > rhs_unsigned ? 1
                                             : 0;
      }
      if (lhs_negative || rhs_negative) {
        return lhs_negative == rhs_negative
                   ? (lhs_negative
                          ? (left.value.int_value < right.value.int_value   ? -1
                             : left.value.int_value > right.value.int_value ? 1
                                                                            : 0)
                          : (right.value.int_value < left.value.int_value ? 1
                             : right.value.int_value > left.value.int_value
                                 ? -1
                                 : 0))
                   : (lhs_negative ? -1 : 1);
      }
      return lhs_unsigned < rhs_unsigned   ? -1
             : lhs_unsigned > rhs_unsigned ? 1
                                           : 0;
    };
    const int cmp = compare();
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
        break;
    }
    if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
        op == BinaryOperation::kMultiply || op == BinaryOperation::kModulo) {
      // NOTE: division is excluded from this unsigned fast path —
      // every type contract (BinaryResultType) declares kDivide to produce a
      // DOUBLE, and returning a kInt64 value under a declared-kDouble result
      // makes typed column appends abort.  It falls through to the double
      // path below.
      if (op == BinaryOperation::kModulo &&
          left.IsUnsigned() != right.IsUnsigned() &&
          ((!left.IsUnsigned() && left.value.int_value < 0) ||
           (!right.IsUnsigned() && right.value.int_value < 0))) {
        return left.TryArithmetic(right, op);
      }
      // Mixed INT64/UINT64 add/sub/mul whose exact result can be negative
      // must not take the raw uint64 wraparound below (-5 + 2u produced
      // 18446744073709551613, -5 * 3u likewise, 3 - 5u wrapped). The exact
      // 128-bit path in Value::TryArithmetic yields -3 / -15 / -2, or an
      // overflow error when no 64-bit type holds the result.
      if (op != BinaryOperation::kModulo &&
          left.IsUnsigned() != right.IsUnsigned() &&
          ((!left.IsUnsigned() && left.value.int_value < 0) ||
           (!right.IsUnsigned() && right.value.int_value < 0) ||
           (op == BinaryOperation::kSubtract && right.IsUnsigned()))) {
        return left.TryArithmetic(right, op);
      }
      const auto lhs = static_cast<uint64_t>(left.value.int_value);
      const auto rhs = static_cast<uint64_t>(right.value.int_value);
      // Keep ordinary signed-looking results signed when a UINT64 value is
      // still in INT64's range.  This preserves SQL's `0 - 1 == -1` behavior,
      // while values crossing the signed boundary use UINT64 wraparound.
      const bool commutative_mixed =
          (op == BinaryOperation::kAdd || op == BinaryOperation::kMultiply) &&
          left.IsUnsigned() != right.IsUnsigned();
      if (((left.IsUnsigned() && !right.IsUnsigned()) || commutative_mixed) &&
          lhs <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) &&
          rhs <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) &&
          (left.IsUnsigned() || left.value.int_value >= 0) &&
          (right.IsUnsigned() || right.value.int_value >= 0)) {
        const auto s_lhs = static_cast<int64_t>(lhs);
        const auto s_rhs = static_cast<int64_t>(rhs);
        bool fits_signed = false;
        int64_t signed_result = 0;
        switch (op) {
          case BinaryOperation::kAdd:
            fits_signed = rhs <= static_cast<uint64_t>(
                                     std::numeric_limits<int64_t>::max()) -
                                     lhs;
            if (fits_signed) {
              signed_result = s_lhs + s_rhs;
            }
            break;
          case BinaryOperation::kSubtract:
            fits_signed = true;
            signed_result = s_lhs - s_rhs;
            break;
          case BinaryOperation::kMultiply:
            fits_signed =
                rhs == 0 || lhs <= static_cast<uint64_t>(
                                       std::numeric_limits<int64_t>::max()) /
                                       rhs;
            if (fits_signed) {
              signed_result = s_lhs * s_rhs;
            }
            break;
          default:
            break;
        }
        if (fits_signed) {
          return Value(signed_result);
        }
      }
      uint64_t unsigned_result = 0;
      switch (op) {
        case BinaryOperation::kAdd:
          if (__builtin_add_overflow(lhs, rhs, &unsigned_result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '+'");
          }
          break;
        case BinaryOperation::kSubtract:
          if (__builtin_sub_overflow(lhs, rhs, &unsigned_result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '-'");
          }
          break;
        case BinaryOperation::kMultiply:
          if (__builtin_mul_overflow(lhs, rhs, &unsigned_result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '*'");
          }
          break;
        case BinaryOperation::kModulo:
          if (rhs == 0) {
            return StatusError(StatusCode::kIsInfinity, "modulo by zero");
          }
          unsigned_result = lhs % rhs;
          break;
        default:
          break;
      }
      return Value(static_cast<int64_t>(unsigned_result)).WithUnsigned();
    }
  }
  if (op == BinaryOperation::kDivide && numeric) {
    const double lhs =
        left.type == ValueType::kDouble
            ? left.value.double_value
            : (left.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                       left.value.int_value))
                                 : static_cast<double>(left.value.int_value));
    const double rhs =
        right.type == ValueType::kDouble
            ? right.value.double_value
            : (right.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                        right.value.int_value))
                                  : static_cast<double>(right.value.int_value));
    if (rhs == 0.0) {
      return StatusError(StatusCode::kIsInfinity, "division by zero");
    }
    const double result = lhs / rhs;
    if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(result)) {
      return StatusError(StatusCode::kIsInfinity, "double overflow");
    }
    return Value(result);
  }
  if (numeric && left.type != right.type) {
    const double lhs =
        left.type == ValueType::kDouble
            ? left.value.double_value
            : (left.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                       left.value.int_value))
                                 : static_cast<double>(left.value.int_value));
    const double rhs =
        right.type == ValueType::kDouble
            ? right.value.double_value
            : (right.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                        right.value.int_value))
                                  : static_cast<double>(right.value.int_value));
    // IEEE unordered comparisons: any ordered comparison against NaN is
    // FALSE (never NULL); equality falls through to the IEEE operators
    // below, so NaN != NaN as well.  This engine's unordered semantics
    // differ from GoogleSQL, where NaN = NaN is TRUE — only the ordered
    // FALSE results match its BETWEEN behavior.
    const auto is_nan = [](const Value& v) {
      return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
    };
    if (is_nan(*folded_left) || is_nan(*folded_right)) {
      switch (op) {
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
          return Value(false);
        default:
          break;
      }
    }
    switch (op) {
      case BinaryOperation::kAdd: {
        const double res = lhs + rhs;
        if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      case BinaryOperation::kSubtract: {
        const double res = lhs - rhs;
        if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      case BinaryOperation::kMultiply: {
        const double res = lhs * rhs;
        if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      case BinaryOperation::kDivide: {
        if (rhs == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        const double res = lhs / rhs;
        if (std::isfinite(lhs) && std::isfinite(rhs) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      case BinaryOperation::kModulo:
        if (rhs == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        return Value(std::fmod(lhs, rhs));
      case BinaryOperation::kEquals:
        return Value(lhs == rhs);
      case BinaryOperation::kNotEquals:
        return Value(lhs != rhs);
      case BinaryOperation::kLessThan:
        return Value(lhs < rhs);
      case BinaryOperation::kLessThanEquals:
        return Value(lhs <= rhs);
      case BinaryOperation::kGreaterThan:
        return Value(lhs > rhs);
      case BinaryOperation::kGreaterThanEquals:
        return Value(lhs >= rhs);
      default:
        break;
    }
  }
  auto is_interval_text = [](std::string_view s) {
    // Exclude timestamps ("YYYY-MM-DD HH:MM:SS" / "YYYY-MM-DD") whose dashes
    // precede spaces too.
    const bool timestamp_shaped =
        s.size() >= 10 && s[4] == '-' && s[7] == '-' &&
        (s.size() == 10 || s[10] == ' ' || s[10] == 'T');
    return !timestamp_shaped && s.find('-') != std::string_view::npos &&
           s.find(' ') != std::string_view::npos && s.find('-') < s.find(' ');
  };
  if (left.type != right.type) {
    if (op == BinaryOperation::kMultiply) {
      const auto try_scale_interval =
          [&](const Value& iv_val,
              const Value& scale_val) -> std::optional<StatusOr<Value>> {
        if (iv_val.type != ValueType::kVarChar ||
            (!iv_val.IsInterval() &&
             !is_interval_text(iv_val.value.varchar_value)) ||
            scale_val.type != ValueType::kInt64) {
          return std::nullopt;
        }
        auto parsed_iv = IntervalValue::TryParse(iv_val.value.varchar_value);
        if (!parsed_iv.HasValue()) {
          if (!iv_val.IsInterval()) {
            return std::nullopt;
          }
          return parsed_iv.GetStatus();
        }
        if (scale_val.IsUnsigned() &&
            static_cast<uint64_t>(scale_val.value.int_value) >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "INTERVAL scale factor out of range");
        }
        ASSIGN_OR_RETURN(
            IntervalValue, scaled,
            parsed_iv.MoveValue().TryMultiply(scale_val.value.int_value));
        ASSIGN_OR_RETURN(std::string, text, scaled.TryToString());
        return Value(std::move(text)).WithInterval();
      };
      if (auto scaled = try_scale_interval(left, right); scaled.has_value()) {
        return std::move(*scaled);
      }
      if (auto scaled = try_scale_interval(right, left); scaled.has_value()) {
        return std::move(*scaled);
      }
    }
    if (left.type == ValueType::kDate && right.type == ValueType::kVarChar) {
      auto days = TryParseDateDays(right.value.varchar_value);
      if (days.HasValue()) {
        auto coerced =
            TryEvaluateBinary(op, left, Value::DateFromDays(days.MoveValue()));
        if (coerced.HasValue()) {
          return coerced;
        }
      }
    } else if (left.type == ValueType::kVarChar &&
               right.type == ValueType::kDate) {
      auto days = TryParseDateDays(left.value.varchar_value);
      if (days.HasValue()) {
        auto coerced =
            TryEvaluateBinary(op, Value::DateFromDays(days.MoveValue()), right);
        if (coerced.HasValue()) {
          return coerced;
        }
      }
    }
    // DATE ± INTERVAL-text / DATE ± INT64 / INT64 + DATE (GoogleSQL DATE
    // arithmetic).  Only reached when the string-shaped operand above did not
    // coerce, so a date-string + DATE still reports a type error.
    if (left.type == ValueType::kDate || right.type == ValueType::kDate) {
      auto date_arith = TryDateArithmetic(op, left, right);
      if (date_arith.HasValue()) {
        return date_arith.MoveValue();
      }
      // T381 (bug 444): a failed DATE arithmetic attempt used to be laundered
      // into the generic "type mismatch" below, hiding the genuine range
      // errors ("DATE computation out of range", the checked-negation error)
      // from callers.  Propagate the actual status; combinations that are
      // truly unsupported already carry the identical "type mismatch" text
      // out of TryDateArithmetic, so nothing else rephrases it.
      return date_arith;
    }
    if (IsComparisonOp(op) && ((left.type == ValueType::kStruct &&
                                right.type == ValueType::kVarChar &&
                                IsStructJson(right.value.varchar_value)) ||
                               (right.type == ValueType::kStruct &&
                                left.type == ValueType::kVarChar &&
                                IsStructJson(left.value.varchar_value)))) {
      const Value lhs_json =
          left.type == ValueType::kStruct ? Value(left.AsString()) : left;
      const Value rhs_json =
          right.type == ValueType::kStruct ? Value(right.AsString()) : right;
      return TryEvaluateBinary(op, lhs_json, rhs_json);
    }
    return StatusError(StatusCode::kInvalidArgument, "type mismatch");
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
      left.IsInterval() != right.IsInterval() && IsComparisonOp(op)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "INTERVAL/STRING type mismatch");
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
      !left.IsInterval() && !right.IsInterval() &&
      (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) {
    // Two timestamp spellings: neither interval arithmetic nor text
    // concatenation is meaningful, so report the operation as unsupported.
    const auto timestamp_shaped = [](std::string_view text) {
      return text.size() >= 19 && text[4] == '-' && text[7] == '-' &&
             (text[10] == ' ' || text[10] == 'T') && text[13] == ':' &&
             text[16] == ':';
    };
    if (timestamp_shaped(left.value.varchar_value) &&
        timestamp_shaped(right.value.varchar_value)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported binary operation");
    }
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
      left.IsInterval() != right.IsInterval() &&
      (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) {
    const std::string_view text = left.IsInterval() ? right.value.varchar_value
                                                    : left.value.varchar_value;
    // The legacy text interval parser is permissive: a timestamp must not be
    // interpreted as an interval's year/month/day fields or concatenated.
    if (text.size() >= 19 && text[4] == '-' && text[7] == '-' &&
        (text[10] == ' ' || text[10] == 'T') && text[13] == ':' &&
        text[16] == ':') {
      return StatusError(StatusCode::kNotImplemented,
                         "timestamp/INTERVAL operators require TIMESTAMP_ADD "
                         "or TIMESTAMP_SUB");
    }
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar &&
      ((left.IsInterval() && right.IsInterval()) ||
       op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) {
    // The shape test admits strings that are not intervals ("P-100 model");
    // a failing parse must fall back to ordinary comparison, not throw out
    // of an equality on plain text (mirrors Value::operator==).
    auto parse_iv = [](std::string_view s) -> std::optional<IntervalValue> {
      auto parsed = IntervalValue::TryParse(s);
      if (parsed.HasValue()) {
        return parsed.MoveValue();
      }
      return std::nullopt;
    };
    if (is_interval_text(left.value.varchar_value) &&
        is_interval_text(right.value.varchar_value)) {
      const auto iv1 = parse_iv(left.value.varchar_value);
      const auto iv2 = parse_iv(right.value.varchar_value);
      if (iv1 && iv2) {
        switch (op) {
          case BinaryOperation::kAdd: {
            ASSIGN_OR_RETURN(IntervalValue, sum, iv1->TryPlus(*iv2));
            ASSIGN_OR_RETURN(std::string, text, sum.TryToString());
            return Value(std::move(text)).WithInterval();
          }
          case BinaryOperation::kSubtract: {
            ASSIGN_OR_RETURN(IntervalValue, diff, iv1->TryMinus(*iv2));
            ASSIGN_OR_RETURN(std::string, text, diff.TryToString());
            return Value(std::move(text)).WithInterval();
          }
          case BinaryOperation::kEquals:
            return Value(*iv1 == *iv2);
          case BinaryOperation::kNotEquals:
            return Value(*iv1 != *iv2);
          case BinaryOperation::kLessThan:
            return Value(*iv1 < *iv2);
          case BinaryOperation::kLessThanEquals:
            return Value(*iv1 <= *iv2);
          case BinaryOperation::kGreaterThan:
            return Value(*iv1 > *iv2);
          case BinaryOperation::kGreaterThanEquals:
            return Value(*iv1 >= *iv2);
          default:
            break;
        }
      }
    }
  }
  // IEEE unordered comparisons: every comparison against a NaN is decided
  // two-valued — ordered operators are FALSE and NaN != NaN.  This is the
  // engine's unordered semantics; GoogleSQL's NaN = NaN rule would make
  // kEquals TRUE here, and only the ordered FALSE results match its
  // BETWEEN behavior.
  {
    const auto operand_is_nan = [](const Value& v) {
      return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
    };
    if (operand_is_nan(*folded_left) || operand_is_nan(*folded_right)) {
      switch (op) {
        case BinaryOperation::kEquals:
          return Value(false);
        case BinaryOperation::kNotEquals:
          return Value(true);
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
          return Value(false);
        default:
          break;
      }
    }
  }
  // DATE - DATE is an INT64 day difference (DATE_DIFF-like design choice,
  // not GoogleSQL `-`); DATE + DATE has no
  // signature and keeps falling through to the "unsupported" error below.
  if (left.type == ValueType::kDate && right.type == ValueType::kDate &&
      op == BinaryOperation::kSubtract) {
    int64_t days = 0;
    if (__builtin_sub_overflow(left.DateDays(), right.DateDays(), &days)) {
      return StatusError(StatusCode::kIsInfinity, "DATE difference overflow");
    }
    return Value(days);
  }
  {
    auto preserve_unsigned = [&](const Value& result) {
      return (left.IsUnsigned() || right.IsUnsigned()) ? result.WithUnsigned()
                                                       : result;
    };
    switch (op) {
      case BinaryOperation::kAdd:
      case BinaryOperation::kSubtract:
      case BinaryOperation::kMultiply:
      case BinaryOperation::kDivide:
      case BinaryOperation::kModulo: {
        StatusOr<Value> arithmetic = left.TryArithmetic(right, op);
        if (!arithmetic.HasValue()) {
          const Status& status = arithmetic.GetStatus();
          // Value reports an operand mix it cannot handle with "Cannot do";
          // the canonical user-facing text is "unsupported binary
          // operation".
          if (status.GetMessage().starts_with("Cannot do ")) {
            return StatusError(StatusCode::kInvalidArgument,
                               "unsupported binary operation");
          }
          return status;
        }
        return preserve_unsigned(arithmetic.MoveValue());
      }
      default:
        break;
    }
  }
  if (folded_left->type == ValueType::kStruct &&
      folded_right->type == ValueType::kStruct) {
    const auto& lf = folded_left->StructFields();
    const auto& rf = folded_right->StructFields();
    if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
      if (lf.size() != rf.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "cannot compare STRUCT values of different arity");
      }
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
      if (saw_null) {
        return Value();
      }
      return Value(op == BinaryOperation::kEquals);
    }
    if (op == BinaryOperation::kLessThan ||
        op == BinaryOperation::kLessThanEquals ||
        op == BinaryOperation::kGreaterThan ||
        op == BinaryOperation::kGreaterThanEquals) {
      if (lf.size() != rf.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "cannot compare STRUCT values of different arity");
      }
      const size_t n = lf.size();
      int cmp = 0;
      for (size_t i = 0; i < n; ++i) {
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
      if (cmp == 0 && lf.size() != rf.size()) {
        cmp = lf.size() < rf.size() ? -1 : 1;
      }
      switch (op) {
        case BinaryOperation::kLessThan:
          return Value(cmp < 0);
        case BinaryOperation::kLessThanEquals:
          return Value(cmp <= 0);
        case BinaryOperation::kGreaterThan:
          return Value(cmp > 0);
        case BinaryOperation::kGreaterThanEquals:
          return Value(cmp >= 0);
        default:
          break;
      }
    }
  }
  switch (op) {
    case BinaryOperation::kEquals:
      if (folded_left->type == ValueType::kVarChar &&
          folded_right->type == ValueType::kVarChar &&
          IsStructJson(folded_left->value.varchar_value) &&
          IsStructJson(folded_right->value.varchar_value)) {
        return StructJsonCompare(folded_left->value.varchar_value,
                                 folded_right->value.varchar_value);
      }
      return Value(*folded_left == *folded_right);
    case BinaryOperation::kNotEquals:
      if (folded_left->type == ValueType::kVarChar &&
          folded_right->type == ValueType::kVarChar &&
          IsStructJson(folded_left->value.varchar_value) &&
          IsStructJson(folded_right->value.varchar_value)) {
        const Value equal =
            StructJsonCompare(folded_left->value.varchar_value,
                              folded_right->value.varchar_value);
        if (equal.IsNull()) {
          return Value();
        }
        return Value(!equal.Truthy());
      }
      return Value(*folded_left != *folded_right);
    case BinaryOperation::kLessThan: {
      if (folded_left->type == ValueType::kVarChar &&
          folded_right->type == ValueType::kVarChar &&
          IsStructJson(folded_left->value.varchar_value) &&
          IsStructJson(folded_right->value.varchar_value)) {
        const std::optional<int> cmp =
            StructJsonOrderCompare(folded_left->value.varchar_value,
                                   folded_right->value.varchar_value);
        return cmp.has_value() ? Value(*cmp < 0) : Value();
      }
      ASSIGN_OR_RETURN(bool, result, folded_left->TryLess(*folded_right));
      return Value(result);
    }
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThanEquals: {
      if (folded_left->type == ValueType::kVarChar &&
          folded_right->type == ValueType::kVarChar &&
          IsStructJson(folded_left->value.varchar_value) &&
          IsStructJson(folded_right->value.varchar_value)) {
        const std::optional<int> cmp =
            StructJsonOrderCompare(folded_left->value.varchar_value,
                                   folded_right->value.varchar_value);
        if (!cmp.has_value()) {
          return Value();
        }
        return Value(op == BinaryOperation::kLessThanEquals ? (*cmp <= 0)
                                                            : (*cmp >= 0));
      }
      bool lt = false;
      if (op == BinaryOperation::kLessThanEquals) {
        ASSIGN_OR_RETURN(bool, cmp, folded_left->TryLess(*folded_right));
        lt = cmp;
      } else {
        ASSIGN_OR_RETURN(bool, cmp, folded_left->TryGreater(*folded_right));
        lt = cmp;
      }
      return Value(lt || *folded_left == *folded_right);
    }
    case BinaryOperation::kGreaterThan: {
      if (folded_left->type == ValueType::kVarChar &&
          folded_right->type == ValueType::kVarChar &&
          IsStructJson(folded_left->value.varchar_value) &&
          IsStructJson(folded_right->value.varchar_value)) {
        const std::optional<int> cmp =
            StructJsonOrderCompare(folded_left->value.varchar_value,
                                   folded_right->value.varchar_value);
        return cmp.has_value() ? Value(*cmp > 0) : Value();
      }
      ASSIGN_OR_RETURN(bool, result, folded_left->TryGreater(*folded_right));
      return Value(result);
    }
    case BinaryOperation::kAdd:
    case BinaryOperation::kSubtract:
    case BinaryOperation::kMultiply:
    case BinaryOperation::kDivide:
    case BinaryOperation::kModulo:
    case BinaryOperation::kAnd:
    case BinaryOperation::kOr:
    case BinaryOperation::kXor:
    case BinaryOperation::kLike:
    case BinaryOperation::kNotLike:
    case BinaryOperation::kShiftLeft:
    case BinaryOperation::kShiftRight:
    case BinaryOperation::kIsDistinctFrom:
    case BinaryOperation::kIsNotDistinctFrom:
      // Already handled above; kept for -Wswitch completeness.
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

namespace {
template <typename... Args>
StatusOr<Value> EvaluateMaybeShortCircuited(BinaryOperation op,
                                            const ExpressionBase& left,
                                            const ExpressionBase& right,
                                            Args&&... args) {
  if (op == BinaryOperation::kAnd || op == BinaryOperation::kOr) {
    ASSIGN_OR_RETURN(Value, left_value, left.TryEvaluate(args...));
    if (!left_value.IsNull() &&
        (left_value.type != ValueType::kInt64 || left_value.IsUnsigned() ||
         left_value.value.int_value < 0 || left_value.value.int_value > 1)) {
      return StatusError(StatusCode::kInvalidArgument,
                         op == BinaryOperation::kAnd
                             ? "AND requires BOOL operands"
                             : "OR requires BOOL operands");
    }
    if (!left_value.IsNull() &&
        left_value.Truthy() != (op == BinaryOperation::kAnd)) {
      return Value(op == BinaryOperation::kOr);
    }
    ASSIGN_OR_RETURN(Value, right_value, right.TryEvaluate(args...));
    return TryEvaluateBinary(op, left_value, right_value);
  }
  ASSIGN_OR_RETURN(Value, left_value, left.TryEvaluate(args...));
  ASSIGN_OR_RETURN(Value, right_value, right.TryEvaluate(args...));
  return TryEvaluateBinary(op, left_value, right_value);
}
}  // namespace

StatusOr<Value> BinaryExpression::TryEvaluate(const Row& row,
                                              const Schema& schema) const {
  // AND/OR are short-circuited: the right child must not be evaluated when
  // the left operand already decides the result (three-valued logic).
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

// Context-aware form: identical dispatch to the plain evaluator, with the
// context threaded into both children (A1 stage 2).
StatusOr<Value> BinaryExpression::TryEvaluate(
    const Row& row, const Schema& schema, EvaluationContext& context) const {
  if (!left_ || !right_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "binary expression with missing operand");
  }
  return EvaluateMaybeShortCircuited(op_, *left_, *right_, row, schema,
                                     context);
}

// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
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

namespace {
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
    if (left.GetType() == TypeTag::kDouble ||
        right.GetType() == TypeTag::kDouble) {
      return {TypeTag::kDouble};
    }
    if (left.GetType() == TypeTag::kNumeric ||
        right.GetType() == TypeTag::kNumeric) {
      return {TypeTag::kNumeric};
    }
    return {TypeTag::kDouble};
  }
  if (operation == BinaryOperation::kAdd ||
      operation == BinaryOperation::kSubtract) {
    const bool left_date = left.GetType() == TypeTag::kDate;
    const bool right_date = right.GetType() == TypeTag::kDate;
    if (left_date && right_date && operation == BinaryOperation::kSubtract) {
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
        ((left_date && is_const_date_varchar(right, right_expr)) ||
         (right_date && is_const_date_varchar(left, left_expr)))) {
      return {TypeTag::kBigInt};
    }
    // DATE ± INT64 (days), DATE ± INTERVAL (VARCHAR cell), INT64 + DATE.
    if (left_date != right_date) {
      return {TypeTag::kDate};
    }
  }
  if (left.GetType() == TypeTag::kDouble ||
      right.GetType() == TypeTag::kDouble) {
    return {TypeTag::kDouble};
  }
  if (left.GetType() == TypeTag::kNumeric ||
      right.GetType() == TypeTag::kNumeric) {
    return {TypeTag::kNumeric};
  }

  if ((operation == BinaryOperation::kAdd ||
       operation == BinaryOperation::kSubtract) &&
      left.GetType() == TypeTag::kVarChar &&
      right.GetType() == TypeTag::kVarChar) {
    return {TypeTag::kVarChar};
  }
  if (operation == BinaryOperation::kMultiply &&
      ((left.GetType() == TypeTag::kVarChar &&
        (right.GetType() == TypeTag::kInteger ||
         right.GetType() == TypeTag::kBigInt)) ||
       (right.GetType() == TypeTag::kVarChar &&
        (left.GetType() == TypeTag::kInteger ||
         left.GetType() == TypeTag::kBigInt)))) {
    return {TypeTag::kVarChar};
  }
  return {TypeTag::kBigInt};
}
}  // namespace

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
  // Null operands only exist on hand-built or damaged trees; print a
  // placeholder instead of dereferencing null.
  const std::string left_text = left_ ? left_->ToString() : "<null>";
  const std::string right_text = right_ ? right_->ToString() : "<null>";
  return "(" + left_text + " " + std::string(tinylamb::ToString(op_)) + " " +
         right_text + ")";
}

void BinaryExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
