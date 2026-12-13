/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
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
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/digest.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/math_utils.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/platform/time_format.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/timestamp_trunc_kernel.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/json_text.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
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
  // canonical subset here; the general parser below retains all other input
  // forms, fractional seconds and leap-second normalization.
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

bool ParseCivilTime(std::string_view s, CivilTime* ct) {
  while (!s.empty() &&
         (std::isspace(static_cast<unsigned char>(s.front())) != 0)) {
    s.remove_prefix(1);
  }
  while (!s.empty() &&
         (std::isspace(static_cast<unsigned char>(s.back())) != 0)) {
    s.remove_suffix(1);
  }
  if (s.empty()) {
    return false;
  }
  if (ParseFixedCivilTime(s, ct)) {
    return true;
  }
  int Y = 0, M = 0, D = 0;
  if (s.size() == 10 &&
      sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
          std::string(s).c_str(), "%d-%d-%d", &Y, &M, &D) == 3) {
    if (Y < 1 || Y > 9999 || M < 1 || M > 12 || D < 1 || D > 31) {
      return false;
    }
    const std::chrono::year_month_day ymd{
        std::chrono::year{Y}, std::chrono::month{static_cast<unsigned>(M)},
        std::chrono::day{static_cast<unsigned>(D)}};
    if (!ymd.ok()) {
      return false;
    }
    ct->year = Y;
    ct->month = M;
    ct->day = D;
    ct->hour = 0;
    ct->minute = 0;
    ct->second = 0;
    ct->subsecond_nanos = 0;
    return true;
  }
  int h = 0, m = 0, sec = 0;
  char sep = ' ';
  bool matched = false;
  if (sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
          std::string(s).c_str(), "%d-%d-%d%c%d:%d:%d", &Y, &M, &D, &sep, &h,
          &m, &sec) >= 6) {
    ct->year = Y;
    ct->month = M;
    ct->day = D;
    ct->hour = h;
    ct->minute = m;
    ct->second = sec;
    ct->subsecond_nanos = 0;
    size_t dot = s.find('.', 11);
    if (dot != std::string_view::npos) {
      size_t end_digits = dot + 1;
      while (end_digits < s.size() && s[end_digits] >= '0' &&
             s[end_digits] <= '9') {
        ++end_digits;
      }
      std::string frac_str(s.substr(dot + 1, end_digits - (dot + 1)));
      while (frac_str.size() < 9) {
        frac_str.push_back('0');
      }
      if (frac_str.size() > 9) {
        frac_str = frac_str.substr(0, 9);
      }
      ct->subsecond_nanos = std::stoll(frac_str);
    }
    matched = true;
  } else if (sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
                 std::string(s).c_str(), "%d:%d:%d", &h, &m, &sec) >= 3) {
    ct->year = 1970;
    ct->month = 1;
    ct->day = 1;
    ct->hour = h;
    ct->minute = m;
    ct->second = sec;
    ct->subsecond_nanos = 0;
    size_t dot = s.find('.');
    if (dot != std::string_view::npos) {
      size_t end_digits = dot + 1;
      while (end_digits < s.size() && s[end_digits] >= '0' &&
             s[end_digits] <= '9') {
        ++end_digits;
      }
      std::string frac_str(s.substr(dot + 1, end_digits - (dot + 1)));
      while (frac_str.size() < 9) {
        frac_str.push_back('0');
      }
      if (frac_str.size() > 9) {
        frac_str = frac_str.substr(0, 9);
      }
      ct->subsecond_nanos = std::stoll(frac_str);
    }
    matched = true;
  }
  if (matched) {
    if (ct->year < 1 || ct->year > 9999 || ct->month < 1 || ct->month > 12 ||
        ct->day < 1 || ct->day > 31 || ct->hour < 0 || ct->hour > 23 ||
        ct->minute < 0 || ct->minute > 59 || ct->second < 0 ||
        ct->second > 60 || ct->subsecond_nanos < 0 ||
        ct->subsecond_nanos > 999999999) {
      return false;
    }
    const std::chrono::year_month_day ymd{
        std::chrono::year{ct->year},
        std::chrono::month{static_cast<unsigned>(ct->month)},
        std::chrono::day{static_cast<unsigned>(ct->day)}};
    if (!ymd.ok()) {
      return false;
    }
    if (ct->second == 60) {
      ct->second = 0;
      ct->subsecond_nanos = 0;
      ct->minute += 1;
      ct->hour += ct->minute / 60;
      ct->minute %= 60;
      if (ct->hour >= 24) {
        int extra_days = ct->hour / 24;
        ct->hour %= 24;
        int64_t days =
            std::chrono::sys_days{ymd}.time_since_epoch().count() + extra_days;
        std::chrono::sys_days new_sd{std::chrono::days{days}};
        std::chrono::year_month_day new_ymd{new_sd};
        if (int(new_ymd.year()) < 1 || int(new_ymd.year()) > 9999) {
          return false;
        }
        ct->year = int(new_ymd.year());
        ct->month = static_cast<int>(static_cast<unsigned>(new_ymd.month()));
        ct->day = static_cast<int>(static_cast<unsigned>(new_ymd.day()));
      }
    }
    return true;
  }
  return false;
}

// Static-audit triage (2026-11-22 "unchecked-decode" findings): parse/decode
// results in this file are *not* discarded. `ASSIGN_OR_RETURN(dst,
// (ParseX(...)))` passes the StatusOr as the macro's parenthesized third
// argument (the `(expr));` text the audit matched), and the decoders returning
// an optional/pointer (DecodeUtf8Pair, ParseTimestampTextNanos,
// platform::ParseTime) assign to a value explicitly tested with has_value() or
// nullptr before use. A lambda's `return ParseI64Strict(...)` propagates the
// StatusOr to an ASSIGN_OR_RETURN at its call site. Keep this note so the
// pattern scan is not re-reported against these already-checked call sites.
StatusOr<int> ParseTimeZoneOffset(std::string_view zone,
                                  const CivilTime* ct = nullptr,
                                  bool at_utc = false) {
  // Pass the real year through: the tz database carries the full historical
  // transition table (wartime DST, pre-1966 US standard time, LMT), so a
  // pre-epoch civil time must not be re-dated to 1970.
  return TryTimeZoneOffsetAtLocalTime(
      zone, ct != nullptr ? ct->year : 2000,
      ct != nullptr ? static_cast<unsigned>(ct->month) : 1,
      ct != nullptr ? static_cast<unsigned>(ct->day) : 1,
      ct != nullptr ? ct->hour : 0, ct != nullptr ? ct->minute : 0,
      ct != nullptr ? ct->second : 0, at_utc);
}

// Shifts a civil time by `delta_seconds` (day/month/year carries included).
// Mirrors the AST evaluator's helper of the same name.
CivilTime ShiftCivilTimeSeconds(const CivilTime& ct, int64_t delta_seconds) {
  const std::chrono::year_month_day ymd{
      std::chrono::year{ct.year},
      std::chrono::month{static_cast<unsigned>(ct.month)},
      std::chrono::day{static_cast<unsigned>(ct.day)}};
  const int64_t days = std::chrono::sys_days{ymd}.time_since_epoch().count();
  const int64_t secs = (days * 86400) + (int64_t{ct.hour} * 3600) +
                       (int64_t{ct.minute} * 60) + ct.second + delta_seconds;
  int64_t out_days = secs / 86400;
  int64_t day_secs = secs % 86400;
  if (day_secs < 0) {
    day_secs += 86400;
    --out_days;
  }
  const std::chrono::year_month_day out_ymd{
      std::chrono::sys_days{std::chrono::days{static_cast<int>(out_days)}}};
  CivilTime out = ct;
  out.year = int(out_ymd.year());
  out.month = static_cast<int>(static_cast<unsigned>(out_ymd.month()));
  out.day = static_cast<int>(static_cast<unsigned>(out_ymd.day()));
  out.hour = static_cast<int>(day_secs / 3600);
  out.minute = static_cast<int>((day_secs % 3600) / 60);
  out.second = static_cast<int>(day_secs % 60);
  return out;
}

// Parses `input` per `format` into `tm`, handling "%s"/"%Es"/"%Os" as
// timezone-independent UTC epoch seconds (via platform::GmTime) instead of
// letting strptime/PortableStrptime interpret them through the host's local
// timezone. When "%s" is present, it overrides all other format elements per
// GoogleSQL and sets `*saw_epoch = true`.
const char* ParseTimeWithUtcEpoch(const char* input, const char* format,
                                  struct tm* tm, bool* saw_epoch) {
  if (saw_epoch != nullptr) {
    *saw_epoch = false;
  }
  bool has_epoch = false;
  for (const char* fp = format; *fp != '\0'; ++fp) {
    if (*fp != '%' || fp[1] == '\0') {
      continue;
    }
    if (fp[1] == '%') {
      ++fp;
      continue;
    }
    const char* spec = fp + 1;
    if ((*spec == 'E' || *spec == 'O') && spec[1] == 's') {
      ++spec;
    }
    if (*spec == 's') {
      has_epoch = true;
      break;
    }
  }
  if (!has_epoch) {
    return platform::ParseTime(input, format, tm);
  }

  std::string piece;
  const char* rp = input;
  bool parsed_epoch = false;
  int64_t epoch_seconds = 0;
  auto flush = [&]() -> bool {
    if (piece.empty()) {
      return true;
    }
    rp = platform::ParseTime(rp, piece.c_str(), tm);
    piece.clear();
    return rp != nullptr;
  };
  for (const char* fp = format; *fp != '\0'; ++fp) {
    if (*fp != '%' || fp[1] == '\0') {
      piece.push_back(*fp);
      continue;
    }
    if (fp[1] == '%') {
      piece.append("%%");
      ++fp;
      continue;
    }
    const char* spec = fp + 1;
    if ((*spec == 'E' || *spec == 'O') && spec[1] == 's') {
      ++spec;
    }
    if (*spec == 's') {
      if (!flush()) {
        return nullptr;
      }
      while (*rp != '\0' &&
             std::isspace(static_cast<unsigned char>(*rp)) != 0) {
        ++rp;
      }
      bool neg = false;
      if (*rp == '-' || *rp == '+') {
        neg = (*rp == '-');
        ++rp;
      }
      if (*rp < '0' || *rp > '9') {
        return nullptr;
      }
      uint64_t mag = 0;
      constexpr auto kMaxPos =
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
      constexpr uint64_t kMaxNeg = kMaxPos + 1;
      const uint64_t limit = neg ? kMaxNeg : kMaxPos;
      while (*rp >= '0' && *rp <= '9') {
        const auto digit = static_cast<uint64_t>(*rp - '0');
        if (mag > (limit - digit) / 10) {
          return nullptr;
        }
        mag = (mag * 10) + digit;
        ++rp;
      }
      epoch_seconds =
          neg ? (mag == kMaxNeg ? std::numeric_limits<int64_t>::min()
                                : -static_cast<int64_t>(mag))
              : static_cast<int64_t>(mag);
      parsed_epoch = true;
      fp = spec;
      continue;
    }
    piece.push_back(*fp);
  }
  if (!flush()) {
    return nullptr;
  }
  if (parsed_epoch) {
    platform::GmTime(epoch_seconds, tm);
    if (tm->tm_mday == 0) {
      return nullptr;
    }
    if (saw_epoch != nullptr) {
      *saw_epoch = true;
    }
  }
  return rp;
}

// Strict civil-time parser matching expression/cast_expression.cpp's
// ParseCivilTime so TIMESTAMP(string) and CAST(string AS TIMESTAMP) accept
// and reject the exact same spellings (including trailing IANA zones and
// invalid trailing tokens).
bool ParseStrictCivilTimeWithZone(std::string_view s, CivilTime* ct,
                                  std::string_view* zone,
                                  bool allow_time_only) {
  const auto trim_ws = [](std::string_view text) {
    while (!text.empty() &&
           (std::isspace(static_cast<unsigned char>(text.front())) != 0)) {
      text.remove_prefix(1);
    }
    while (!text.empty() &&
           (std::isspace(static_cast<unsigned char>(text.back())) != 0)) {
      text.remove_suffix(1);
    }
    return text;
  };
  s = trim_ws(s);
  *ct = CivilTime{};
  *zone = {};
  const auto number = [&s](int* out, size_t max_digits) {
    size_t digits = 0;
    int result = 0;
    while (digits < s.size() && digits < max_digits && s[digits] >= '0' &&
           s[digits] <= '9') {
      result = (result * 10) + (s[digits++] - '0');
    }
    s.remove_prefix(digits);
    *out = result;
    return digits != 0;
  };
  const auto take = [&s](char ch) {
    if (s.empty() || s.front() != ch) {
      return false;
    }
    s.remove_prefix(1);
    return true;
  };

  int first = 0;
  const size_t before_year = s.size();
  if (!number(&first, 5)) {
    return false;
  }
  const size_t year_digits = before_year - s.size();
  bool has_clock = false;
  if (take('-')) {
    if ((year_digits < 4 || year_digits > 5) || s.size() < 5 || s[2] != '-' ||
        (std::isdigit(static_cast<unsigned char>(s[0])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[1])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[3])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[4])) == 0)) {
      return false;
    }
    int month = 0;
    int day = 0;
    if (first < 1 || first > static_cast<int>(std::chrono::year::max()) ||
        !number(&month, 2) || !take('-') || !number(&day, 2) || month < 1 ||
        month > 12 || day < 1 || day > 31) {
      return false;
    }
    ct->year = first;
    ct->month = month;
    ct->day = day;
    if (!s.empty()) {
      if (!take('T') && !take('t') && !take(' ')) {
        return false;
      }
      s = trim_ws(s);
      if (!number(&ct->hour, 2) || !take(':')) {
        return false;
      }
      has_clock = true;
    }
  } else {
    if (!allow_time_only || !take(':')) {
      return false;
    }
    ct->hour = first;
    has_clock = true;
  }

  if (has_clock) {
    if (!number(&ct->minute, 2) || !take(':') || !number(&ct->second, 2)) {
      return false;
    }
    if (take('.')) {
      size_t digits = 0;
      while (!s.empty() && s.front() >= '0' && s.front() <= '9') {
        if (digits < 9) {
          ct->subsecond_nanos = (ct->subsecond_nanos * 10) + (s.front() - '0');
        }
        ++digits;
        s.remove_prefix(1);
      }
      if (digits == 0) {
        return false;
      }
      while (digits++ < 9) {
        ct->subsecond_nanos *= 10;
      }
    }
    if (!s.empty()) {
      const bool zulu = (s == "Z" || s == "z");
      const bool numeric_offset = s.front() == '+' || s.front() == '-';
      if (!zulu && !numeric_offset &&
          (std::isspace(static_cast<unsigned char>(s.front())) == 0)) {
        return false;
      }
      if (numeric_offset) {
        for (size_t i = 1; i < s.size(); ++i) {
          const char ch = s[i];
          if ((std::isdigit(static_cast<unsigned char>(ch)) == 0) &&
              ch != ':' &&
              (std::isspace(static_cast<unsigned char>(ch)) == 0)) {
            return false;
          }
        }
        if (s.find_first_of("0123456789") == std::string_view::npos) {
          return false;
        }
      }
    }
    *zone = trim_ws(s);
  }

  const std::chrono::year_month_day ymd{
      std::chrono::year{ct->year},
      std::chrono::month{static_cast<unsigned>(ct->month)},
      std::chrono::day{static_cast<unsigned>(ct->day)}};
  if (!ymd.ok() || ct->hour > 23 || ct->minute > 59 || ct->second > 60) {
    return false;
  }
  if (ct->second == 60) {
    ct->second = 0;
    if (++ct->minute == 60) {
      ct->minute = 0;
      if (++ct->hour == 24) {
        ct->hour = 0;
        const std::chrono::year_month_day next{std::chrono::sys_days{ymd} +
                                               std::chrono::days{1}};
        ct->year = int(next.year());
        ct->month = static_cast<int>(unsigned(next.month()));
        ct->day = static_cast<int>(unsigned(next.day()));
      }
    }
  }
  return ct->year >= 1 &&
         ct->year <= static_cast<int>(std::chrono::year::max());
}

// Skip the two date separators before looking for a numeric UTC offset.
std::string_view ExplicitZoneSuffix(std::string_view text) {
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.front())) != 0)) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.back())) != 0)) {
    text.remove_suffix(1);
  }
  const size_t first_delimiter = text.find_first_of("-:");
  if (first_delimiter == std::string_view::npos) {
    return {};
  }
  size_t search_from = first_delimiter + 1;
  if (text[first_delimiter] == '-') {
    const size_t month_end = text.find('-', search_from);
    if (month_end == std::string_view::npos) {
      return {};
    }
    search_from = month_end + 1;
  }
  const size_t offset = text.find_first_of("+-", search_from);
  if (offset != std::string_view::npos) {
    return text.substr(offset);
  }
  for (std::string_view suffix : {" UTC", " utc", " GMT", " gmt", "Z", "z"}) {
    if (text.ends_with(suffix)) {
      return text.substr(text.size() - suffix.size() +
                         (suffix.front() == ' ' ? 1 : 0));
    }
  }
  return {};
}

// ParseCivilTime reads the wall time. Removing its explicit offset yields UTC.
StatusOr<CivilTime> ExplicitZoneTextToUtcCivil(std::string_view text,
                                               CivilTime ct) {
  const std::string_view zone = ExplicitZoneSuffix(text);
  if (zone.empty()) {
    return ct;
  }
  ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(zone, &ct)));
  return ShiftCivilTimeSeconds(ct, -int64_t{offset});
}

StatusOr<CivilTime> TryValueToCivilTime(const Value& val) {
  CivilTime ct;
  if (val.type == ValueType::kDate) {
    std::chrono::sys_days sys_d{std::chrono::days{val.DateDays()}};
    std::chrono::year_month_day ymd{sys_d};
    ct.year = int(ymd.year());
    ct.month = static_cast<int>(static_cast<unsigned>(ymd.month()));
    ct.day = static_cast<int>(static_cast<unsigned>(ymd.day()));
    return ct;
  }
  if (val.type != ValueType::kVarChar) {
    // The AST evaluator rejects other types outright; re-parsing AsString()
    // here accepted INT64/DOUBLE/ARRAY display text and diverged in both
    // accepted inputs and error messages.
    return StatusError(StatusCode::kInvalidArgument,
                       "requires DATE, DATETIME or TIMESTAMP");
  }
  if (ParseCivilTime(val.value.varchar_value, &ct)) {
    return ExplicitZoneTextToUtcCivil(val.value.varchar_value, ct);
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "invalid DATE, DATETIME or TIMESTAMP value: " +
                         std::string(val.value.varchar_value));
}

platform::Int128 CivilTimeToNanos(const CivilTime& ct) {
  std::chrono::year_month_day ymd{
      std::chrono::year{ct.year},
      std::chrono::month{static_cast<unsigned>(ct.month)},
      std::chrono::day{static_cast<unsigned>(ct.day)}};
  int64_t days = std::chrono::sys_days{ymd}.time_since_epoch().count();
  platform::Int128 secs = (static_cast<platform::Int128>(days) * 86400) +
                          (static_cast<platform::Int128>(ct.hour) * 3600) +
                          (static_cast<platform::Int128>(ct.minute) * 60) +
                          ct.second;
  return (secs * 1000000000) + ct.subsecond_nanos;
}

CivilTime NanosToCivilTime(platform::Int128 nanos) {
  auto floor_div = [](platform::Int128 a,
                      platform::Int128 b) -> platform::Int128 {
    const platform::Int128 q = a / b;
    return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
  };
  platform::Int128 secs = floor_div(nanos, 1000000000);
  auto sub_ns = static_cast<int64_t>(nanos - (secs * 1000000000));
  auto days = static_cast<int64_t>(floor_div(secs, 86400));
  auto day_secs = static_cast<int64_t>(
      secs - (static_cast<platform::Int128>(days) * 86400));

  std::chrono::sys_days sys_d{std::chrono::days{days}};
  std::chrono::year_month_day ymd{sys_d};

  CivilTime ct;
  ct.year = int(ymd.year());
  ct.month = static_cast<int>(static_cast<unsigned>(ymd.month()));
  ct.day = static_cast<int>(static_cast<unsigned>(ymd.day()));
  ct.hour = static_cast<int>(day_secs / 3600);
  ct.minute = static_cast<int>((day_secs % 3600) / 60);
  ct.second = static_cast<int>(day_secs % 60);
  ct.subsecond_nanos = sub_ns;
  return ct;
}

// TryValueToCivilTime has already converted explicitly zoned text to UTC.
StatusOr<CivilTime> ExplicitZoneTextToDefaultCivil(std::string_view text,
                                                   CivilTime utc_ct) {
  if (ExplicitZoneSuffix(text).empty()) {
    return utc_ct;
  }
  ASSIGN_OR_RETURN(int, default_sec,
                   (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                        /*at_utc=*/true)));
  return ShiftCivilTimeSeconds(utc_ct, default_sec);
}

std::string FormatCivilTime(const CivilTime& ct, bool include_subsecond = true,
                            bool is_date_only = false) {
  // Valid civil fields have fixed decimal widths. Avoid printf's format
  // interpreter without changing its padding or the 3/6/9-digit fractions.
  if (ct.year >= 1 && ct.year <= 9999 && ct.month >= 1 && ct.month <= 12 &&
      ct.day >= 1 && ct.day <= 31 && ct.hour >= 0 && ct.hour <= 23 &&
      ct.minute >= 0 && ct.minute <= 59 && ct.second >= 0 && ct.second <= 60 &&
      ct.subsecond_nanos >= 0 && ct.subsecond_nanos <= 999999999) {
    std::array<char, 29> text{};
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
    if (is_date_only) {
      return {text.data(), 10};
    }
    text[10] = ' ';
    pair(11, ct.hour);
    text[13] = ':';
    pair(14, ct.minute);
    text[16] = ':';
    pair(17, ct.second);
    size_t size = 19;
    if (include_subsecond && ct.subsecond_nanos != 0) {
      text[size++] = '.';
      const size_t digits = ct.subsecond_nanos % 1000000 == 0 ? 3
                            : ct.subsecond_nanos % 1000 == 0  ? 6
                                                              : 9;
      int64_t divisor = 100000000;
      for (size_t i = 0; i < digits; ++i) {
        text[size++] =
            static_cast<char>('0' + ((ct.subsecond_nanos / divisor) % 10));
        divisor /= 10;
      }
    }
    return {text.data(), size};
  }
  std::array<char, 64> buf{};
  if (is_date_only) {
    (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d", ct.year, ct.month,
                   ct.day);
    return {buf.data()};
  }
  if (include_subsecond && ct.subsecond_nanos != 0) {
    if (ct.subsecond_nanos % 1000000 == 0) {
      (void)snprintf(buf.data(), buf.size(),
                     "%04d-%02d-%02d %02d:%02d:%02d.%03ld", ct.year, ct.month,
                     ct.day, ct.hour, ct.minute, ct.second,
                     static_cast<long>(ct.subsecond_nanos / 1000000));
    } else if (ct.subsecond_nanos % 1000 == 0) {
      (void)snprintf(buf.data(), buf.size(),
                     "%04d-%02d-%02d %02d:%02d:%02d.%06ld", ct.year, ct.month,
                     ct.day, ct.hour, ct.minute, ct.second,
                     static_cast<long>(ct.subsecond_nanos / 1000));
    } else {
      (void)snprintf(buf.data(), buf.size(),
                     "%04d-%02d-%02d %02d:%02d:%02d.%09ld", ct.year, ct.month,
                     ct.day, ct.hour, ct.minute, ct.second,
                     static_cast<long>(ct.subsecond_nanos));
    }
    return {buf.data()};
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

// std::sto* raises std::invalid_argument/out_of_range on user-supplied text;
// DB logic must surface parse failures as Status instead of unwinding past
// the evaluation boundary. Both helpers consume the whole string.
StatusOr<int64_t> ParseI64Strict(const std::string& text) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  int64_t out = 0;
  const auto [parse_end, ec] = std::from_chars(begin, end, out);
  if (ec != std::errc() || parse_end != end) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid integer literal '" + text + "'");
  }
  return out;
}

StatusOr<double> ParseDoubleStrict(const std::string& text) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  double out = 0;
  const auto [parse_end, ec] = std::from_chars(begin, end, out);
  if (ec != std::errc() || parse_end != end) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid numeric literal '" + text + "'");
  }
  return out;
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
  auto raw_str = [](const Value& val) -> std::string {
    if (val.type == ValueType::kVarChar || val.type == ValueType::kBytes) {
      return std::string(val.value.varchar_value);
    }
    return val.AsString();
  };
  // Read-only view of a string argument. VARCHAR -- by far the common case in
  // the string functions below -- borrows the Value's storage with zero
  // allocation/copy; other types still need AsString()'s conversion, owned
  // here. Keep the wrapper as a NAMED local while using `view` (a temporary
  // would destroy `owned` and dangle the view).
  struct StringArgView {
    std::string owned;
    std::string_view view;
    explicit StringArgView(const Value& val) {
      if (val.type == ValueType::kVarChar || val.type == ValueType::kBytes) {
        view = val.value.varchar_value;
      } else {
        owned = val.AsString();
        view = owned;
      }
    }
  };
  // FunctionCallExpression lowercases its name at construction, so this
  // binds the stored copy directly: the per-row re-copy + re-lowercase ran
  // inside the residual-predicate loop of every AST-evaluated scan filter.
  const std::string& name = call.FuncName();
  // Compare with known-length literals without out-of-line string/char*
  // comparisons, which otherwise dominate scalar calls in dictionary folds.
  const std::string_view name_view(name);
  // Proto-field guards emitted by the GoogleSQL frontend: NEW constructors
  // and SELECT AS <proto> route non-constant repeated-field arrays and enum
  // values through them so invalid data fails execution instead of being
  // silently dropped from the text-format representation.
  if (name_view == "$proto_repeated_guard") {
    const auto& args = call.Args();
    if (args.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "$proto_repeated_guard requires 2 arguments");
    }
    ASSIGN_OR_RETURN(Value, arr,
                     (TryEvaluate(args[0], scope, aggregates, context, ctes)));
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
  if (name_view == "$proto_field_guard" || name_view == "$proto_enum_guard") {
    const auto& args = call.Args();
    const size_t expected = name_view == "$proto_field_guard" ? 3 : 2;
    if (args.size() != expected) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " argument count mismatch");
    }
    ASSIGN_OR_RETURN(Value, value,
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
      // Full CAST validation against the enum registry; throws on unknown
      // members or out-of-range ordinals.
      Row dummy_row;
      Schema dummy_schema;
      Expression checked =
          CastExpressionExp(ConstantValueExp(value), enum_type, false);
      // Match the AST canonical path: an invalid enum member/out-of-range
      // ordinal must fail the guard instead of being silently discarded.
      ASSIGN_OR_RETURN(Value, validated,
                       (checked->TryEvaluate(dummy_row, dummy_schema)));
      (void)validated;
    }
    if (expected == 3) {
      return TryEvaluate(args[2], scope, aggregates, context, ctes);
    }
    return value;
  }
  if (name_view == "time_add" || name_view == "time_sub") {
    if (call.Args().size() != 2 || call.Args()[0] == nullptr ||
        call.Args()[1] == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
    }
    auto unit_scale_nanos =
        [&](std::string_view unit) -> StatusOr<platform::Int128> {
      if (unit == "hour" || unit == "hours") {
        return platform::Int128{3'600'000'000'000LL};
      }
      if (unit == "minute" || unit == "minutes") {
        return platform::Int128{60'000'000'000LL};
      }
      if (unit == "second" || unit == "seconds") {
        return platform::Int128{1'000'000'000LL};
      }
      if (unit == "millisecond" || unit == "milliseconds") {
        return platform::Int128{1'000'000LL};
      }
      if (unit == "microsecond" || unit == "microseconds") {
        return platform::Int128{1'000LL};
      }
      return StatusError(
          StatusCode::kInvalidArgument,
          std::string(name_view) +
              " unsupported interval part: " + std::string(unit));
    };
    auto apply_time_delta =
        [&](const Value& base,
            platform::Int128 delta_nanos) -> StatusOr<Value> {
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(base)));
      if (name_view == "time_sub") {
        delta_nanos = -delta_nanos;
      }
      constexpr int64_t kNanosPerSec = 1'000'000'000LL;
      constexpr platform::Int128 kDayNanos =
          platform::Int128{86'400LL} * platform::Int128{kNanosPerSec};
      const platform::Int128 base_nanos =
          (platform::Int128{(ct.hour * 3600LL) + (ct.minute * 60LL) +
                            ct.second} *
           platform::Int128{kNanosPerSec}) +
          platform::Int128{ct.subsecond_nanos};
      platform::Int128 wrapped = (base_nanos + delta_nanos) % kDayNanos;
      if (wrapped < 0) {
        wrapped += kDayNanos;
      }
      const auto ns = static_cast<int64_t>(wrapped);
      const int64_t total_sec = ns / kNanosPerSec;
      const int h = static_cast<int>(total_sec / 3600);
      const int m = static_cast<int>((total_sec % 3600) / 60);
      const int s = static_cast<int>(total_sec % 60);
      const int64_t sub = ns % kNanosPerSec;
      std::array<char, 32> buf{};
      if (sub != 0) {
        if (sub % 1000000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld", h, m,
                         s, static_cast<long>(sub / 1000000));
        } else if (sub % 1000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld", h, m,
                         s, static_cast<long>(sub / 1000));
        } else {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld", h, m,
                         s, static_cast<long>(sub));
        }
      } else {
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", h, m, s);
      }
      return Value(std::string(buf.data()));
    };
    const Expression& iv_arg = call.Args()[1];
    if (iv_arg->Type() == TypeTag::kIntervalExp) {
      const auto& interval = iv_arg->AsIntervalExpression();
      std::string unit = std::string(interval.Unit());
      for (char& c : unit) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      ASSIGN_OR_RETURN(platform::Int128, scale, (unit_scale_nanos(unit)));
      ASSIGN_OR_RETURN(
          Value, base,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      if (base.IsNull()) {
        return Value();
      }
      const platform::Int128 delta_nanos =
          !interval.RawAmount().empty()
              ? platform::Int128{interval.GetIntervalValue().nanos}
              : platform::Int128{interval.Amount()} * scale;
      return apply_time_delta(base, delta_nanos);
    }
    if (iv_arg->Type() == TypeTag::kFunctionCallExp &&
        iv_arg->AsFunctionCallExpression().FuncName() == "make_interval" &&
        iv_arg->AsFunctionCallExpression().Args().size() == 2) {
      const auto& mi_args = iv_arg->AsFunctionCallExpression().Args();
      ASSIGN_OR_RETURN(
          Value, base,
          (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, amount_val,
          (TryEvaluate(mi_args[0], scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, unit_val,
          (TryEvaluate(mi_args[1], scope, aggregates, context, ctes)));
      if (unit_val.IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_ADD/TIME_SUB requires interval part");
      }
      std::string unit = unit_val.type == ValueType::kVarChar
                             ? std::string(unit_val.value.varchar_value)
                             : std::string{};
      for (char& c : unit) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      ASSIGN_OR_RETURN(platform::Int128, scale, (unit_scale_nanos(unit)));
      if (base.IsNull() || amount_val.IsNull()) {
        return Value();
      }
      if (amount_val.type != ValueType::kInt64 ||
          (amount_val.IsUnsigned() && amount_val.value.int_value < 0)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_ADD/TIME_SUB interval amount must be INT64");
      }
      return apply_time_delta(
          base, platform::Int128{amount_val.value.int_value} * scale);
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
  }
  if (name_view == "date_add" || name_view == "date_sub" ||
      name_view == "datetime_add" || name_view == "datetime_sub" ||
      name_view == "timestamp_add" || name_view == "timestamp_sub") {
    if (call.Args().size() != 2 ||
        call.Args()[1]->Type() != TypeTag::kIntervalExp) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE_ADD/DATE_SUB arity");
    }
    ASSIGN_OR_RETURN(
        Value, base,
        (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));

    if (base.IsNull()) {
      return Value();
    }
    const auto& interval = call.Args()[1]->AsIntervalExpression();
    const bool is_sub = name.ends_with("_sub");
    int64_t raw_amount = interval.Amount();
    std::string unit = std::string(interval.Unit());
    for (char& c : unit) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (name_view == "date_add" || name_view == "date_sub") {
      // Match AST AddOrSubInterval (expression/function_call_expression.cpp):
      // strict DATE parsing (no surrounding whitespace), full DATE domain
      // via TryAddDateIntervalDays (not clamped to 1..9999), and reject
      // sub-day units instead of truncating them.
      if (!interval.RawAmount().empty()) {
        const IntervalValue& iv = interval.GetIntervalValue();
        if (unit == "year" || unit == "years" || unit == "quarter" ||
            unit == "quarters" || unit == "month" || unit == "months") {
          raw_amount = iv.months;
          unit = "month";
        } else if (unit == "week" || unit == "weeks" || unit == "day" ||
                   unit == "days") {
          raw_amount = iv.days;
          unit = "day";
        }
      }
      if (is_sub) {
        if (raw_amount == std::numeric_limits<int64_t>::min()) {
          return StatusError(
              StatusCode::kInvalidArgument,
              std::string(name_view) + " interval amount out of range");
        }
        raw_amount = -raw_amount;
      }
      if (base.type != ValueType::kDate && base.type != ValueType::kVarChar) {
        return StatusError(
            StatusCode::kInvalidArgument,
            std::string(name_view) + " requires DATE or VARCHAR operand");
      }
      ASSIGN_OR_RETURN(int64_t, days,
                       base.type == ValueType::kDate
                           ? StatusOr<int64_t>(base.DateDays())
                           : TryParseDateDays(base.value.varchar_value));
      ASSIGN_OR_RETURN(int64_t, result,
                       TryAddDateIntervalDays(days, raw_amount, unit));
      if (base.type == ValueType::kDate) {
        return Value::DateFromDays(result);
      }
      ASSIGN_OR_RETURN(std::string, text, TryFormatDateDays(result));
      return Value(std::move(text));
    }
    if (!interval.RawAmount().empty()) {
      const IntervalValue& iv = interval.GetIntervalValue();
      if (unit == "year" || unit == "years" || unit == "quarter" ||
          unit == "quarters" || unit == "month" || unit == "months") {
        raw_amount = iv.months;
        unit = "month";
      } else if (unit == "week" || unit == "weeks" || unit == "day" ||
                 unit == "days") {
        raw_amount = iv.days;
        unit = "day";
      } else if (unit == "hour" || unit == "hours" || unit == "minute" ||
                 unit == "minutes" || unit == "second" || unit == "seconds" ||
                 unit == "millisecond" || unit == "milliseconds" ||
                 unit == "microsecond" || unit == "microseconds" ||
                 unit == "nanosecond" || unit == "nanoseconds") {
        raw_amount = iv.nanos;
        unit = "nanosecond";
      }
    }

    ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(base)));
    std::string base_s = raw_str(base);
    bool is_timestamp = (base_s.find('+') != std::string::npos ||
                         base_s.find('Z') != std::string::npos ||
                         base_s.find('z') != std::string::npos);
    int timestamp_offset_sec = 0;
    if (is_timestamp) {
      {
        ASSIGN_OR_RETURN(
            int, parsed_offset,
            (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct, /*at_utc=*/true)));
        timestamp_offset_sec = parsed_offset;
      }
      platform::Int128 ns =
          CivilTimeToNanos(ct) +
          (static_cast<platform::Int128>(timestamp_offset_sec) * 1000000000);
      ct = NanosToCivilTime(ns);
    }

    if (unit == "year" || unit == "years" || unit == "quarter" ||
        unit == "quarters" || unit == "month" || unit == "months") {
      const platform::Int128 amount =
          is_sub ? -static_cast<platform::Int128>(raw_amount) : raw_amount;
      platform::Int128 add_m = amount;
      if (unit.starts_with("year")) {
        add_m = amount * 12;
      } else if (unit.starts_with("quarter")) {
        add_m = amount * 3;
      }
      const platform::Int128 total_m =
          ((static_cast<platform::Int128>(ct.year) * 12) + (ct.month - 1)) +
          add_m;
      if (total_m < 12 || total_m >= 120000) {
        return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
      }
      int target_y = static_cast<int>(total_m / 12);
      int target_m = static_cast<int>((total_m % 12) + 1);
      if (target_m <= 0) {
        target_m += 12;
        target_y -= 1;
      }
      using std::chrono::month;
      using std::chrono::month_day_last;
      using std::chrono::year;
      using std::chrono::year_month_day_last;
      year_month_day_last last_of_target{
          year{target_y},
          month_day_last{month{static_cast<unsigned>(target_m)}}};
      auto target_d = static_cast<unsigned>(ct.day);
      target_d =
          std::min(target_d, static_cast<unsigned>(last_of_target.day()));
      ct.year = target_y;
      ct.month = target_m;
      ct.day = static_cast<int>(target_d);
      if (ct.year < 1 || ct.year > 9999) {
        return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
      }
      if (is_timestamp) {
        ASSIGN_OR_RETURN(int, tz_offset_sec,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct)));
        platform::Int128 ns =
            CivilTimeToNanos(ct) -
            (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
        CivilTime utc_ct = NanosToCivilTime(ns);
        return Value(FormatCivilTime(utc_ct) + "+00");
      }
      return Value(FormatCivilTime(ct));
    }

    int64_t delta_days = 0;
    int64_t delta_sub_ns = 0;
    if (raw_amount == std::numeric_limits<int64_t>::min()) {
      uint64_t uamount = 9223372036854775808ULL;
      if (unit == "nanosecond" || unit == "nanoseconds") {
        delta_days = static_cast<int64_t>(uamount / (86400ULL * 1000000000ULL));
        delta_sub_ns =
            static_cast<int64_t>(uamount % (86400ULL * 1000000000ULL));
      } else {
        return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
      }
      if (!is_sub) {
        delta_days = -delta_days;
        delta_sub_ns = -delta_sub_ns;
      }
    } else {
      int64_t amount = is_sub ? -raw_amount : raw_amount;
      if (unit == "day" || unit == "days") {
        delta_days = amount;
      } else if (unit == "week" || unit == "weeks") {
        if (__builtin_mul_overflow(amount, int64_t{7}, &delta_days)) {
          return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
        }
      } else if (unit == "hour" || unit == "hours") {
        delta_days = amount / 24;
        delta_sub_ns = (amount % 24) * 3600LL * 1000000000LL;
      } else if (unit == "minute" || unit == "minutes") {
        delta_days = amount / (24LL * 60LL);
        delta_sub_ns = (amount % (24LL * 60LL)) * 60LL * 1000000000LL;
      } else if (unit == "second" || unit == "seconds") {
        delta_days = amount / 86400LL;
        delta_sub_ns = (amount % 86400LL) * 1000000000LL;
      } else if (unit == "millisecond" || unit == "milliseconds") {
        delta_days = amount / (86400LL * 1000LL);
        delta_sub_ns = (amount % (86400LL * 1000LL)) * 1000000LL;
      } else if (unit == "microsecond" || unit == "microseconds") {
        delta_days = amount / (86400LL * 1000000LL);
        delta_sub_ns = (amount % (86400LL * 1000000LL)) * 1000LL;
      } else if (unit == "nanosecond" || unit == "nanoseconds") {
        delta_days = amount / (86400LL * 1000000000LL);
        delta_sub_ns = amount % (86400LL * 1000000000LL);
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported interval unit " + unit);
      }
    }

    int64_t day_nanos =
        ((ct.hour * 3600LL + ct.minute * 60LL + ct.second) * 1000000000LL) +
        ct.subsecond_nanos + delta_sub_ns;
    int64_t total_day_nanos = 86400LL * 1000000000LL;
    auto floor_div = [](int64_t a, int64_t b) -> int64_t {
      const int64_t q = a / b;
      return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
    };
    int64_t extra_days = floor_div(day_nanos, total_day_nanos);
    int64_t rem_day_nanos = day_nanos - (extra_days * total_day_nanos);

    std::chrono::year_month_day cur_ymd{
        std::chrono::year{ct.year},
        std::chrono::month{static_cast<unsigned>(ct.month)},
        std::chrono::day{static_cast<unsigned>(ct.day)}};
    int64_t cur_days =
        std::chrono::sys_days{cur_ymd}.time_since_epoch().count();
    const platform::Int128 target_days =
        static_cast<platform::Int128>(cur_days) + delta_days + extra_days;
    const auto min_days = std::chrono::sys_days{std::chrono::year{1} / 1 / 1}
                              .time_since_epoch()
                              .count();
    const auto max_days =
        std::chrono::sys_days{std::chrono::year{9999} / 12 / 31}
            .time_since_epoch()
            .count();
    if (target_days < min_days || target_days > max_days) {
      return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
    }
    std::chrono::sys_days target_sys_days{
        std::chrono::days{static_cast<int64_t>(target_days)}};
    std::chrono::year_month_day target_ymd{target_sys_days};

    CivilTime res_ct;
    res_ct.year = int(target_ymd.year());
    res_ct.month = static_cast<int>(static_cast<unsigned>(target_ymd.month()));
    res_ct.day = static_cast<int>(static_cast<unsigned>(target_ymd.day()));
    int64_t rem_secs = rem_day_nanos / 1000000000LL;
    res_ct.subsecond_nanos = rem_day_nanos % 1000000000LL;
    res_ct.hour = static_cast<int>(rem_secs / 3600);
    res_ct.minute = static_cast<int>((rem_secs % 3600) / 60);
    res_ct.second = static_cast<int>(rem_secs % 60);

    if (res_ct.year < 1 || res_ct.year > 9999) {
      return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
    }
    if (is_timestamp) {
      platform::Int128 ns =
          CivilTimeToNanos(res_ct) -
          (static_cast<platform::Int128>(timestamp_offset_sec) * 1000000000);
      CivilTime utc_ct = NanosToCivilTime(ns);
      return Value(FormatCivilTime(utc_ct) + "+00");
    }
    return Value(FormatCivilTime(res_ct));
  }
  // Control flow functions must observe conditional-evaluation semantics:
  // untaken branches (and error-handled operands) are never evaluated, so a
  // division by zero or an invalid cast inside them cannot surface.
  // Branch results are normalized to the common supertype of every branch
  // (GoogleSQL coerces INT64 branch arms to FLOAT64 when any arm is a
  // float), keeping downstream comparisons type-consistent.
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
  auto promoted_type = [&](const std::vector<Expression>& exprs) -> TypeTag {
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
        // Static types are unavailable for subqueries/aggregates; the
        // runtime value types then stand on their own.
        continue;
      }
    }
    return saw_numeric ? TypeTag::kNumeric : TypeTag::kInvalid;
  };
  auto normalize = [](Value value, TypeTag target) {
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
  };
  // COALESCE stops at the first non-NULL argument.
  if (name_view == "coalesce" || name_view == "ifnull") {
    if (name_view == "ifnull" && call.Args().size() != 2) {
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
        return normalize(std::move(value), common);
      }
    }
    return Value();
  }
  if (name_view == "if") {
    if (call.Args().size() != 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         "IF requires 3 arguments");
    }
    const TypeTag target = promoted_type({call.Args()[1], call.Args()[2]});
    ASSIGN_OR_RETURN(
        Value, condition,
        (TryEvaluate(call.Args()[0], scope, aggregates, context, ctes)));

    const bool take_then = !condition.IsNull() && Truthy(condition);
    ASSIGN_OR_RETURN(Value, taken,
                     (TryEvaluate(call.Args()[take_then ? 1 : 2], scope,
                                  aggregates, context, ctes)));
    return normalize(std::move(taken), target);
  }
  if (name_view == "iferror") {
    if (call.Args().size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "IFERROR requires 2 arguments");
    }
    const TypeTag target = promoted_type(call.Args());
    StatusOr<Value> attempt =
        TryEvaluateProtected(call.Args()[0], scope, aggregates, context, ctes);
    if (attempt.HasValue()) {
      return normalize(attempt.MoveValue(), target);
    }
    ASSIGN_OR_RETURN(Value, fallback,
                     (TryEvaluateProtected(call.Args()[1], scope, aggregates,
                                           context, ctes)));
    return normalize(std::move(fallback), target);
  }
  if (name_view == "iserror") {
    if (call.Args().size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ISERROR requires 1 argument");
    }
    return Value(
        !TryEvaluateProtected(call.Args()[0], scope, aggregates, context, ctes)
             .HasValue());
  }
  if (name_view == "nulliferror") {
    if (call.Args().size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NULLIFERROR requires 1 argument");
    }
    StatusOr<Value> attempt =
        TryEvaluateProtected(call.Args()[0], scope, aggregates, context, ctes);
    if (!attempt.HasValue()) {
      return Value();
    }
    return attempt;
  }
  if (name_view == "__between") {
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
  std::vector<Value> arguments;
  arguments.reserve(call.Args().size());
  const bool truncates_civil_time =
      name_view == "date_trunc" || name_view == "datetime_trunc" ||
      name_view == "timestamp_trunc" || name_view == "time_trunc" ||
      name_view == "last_day";
  const bool diffs_civil_time =
      name_view == "date_diff" || name_view == "datetime_diff" ||
      name_view == "timestamp_diff" || name_view == "time_diff";
  for (const Expression& argument : call.Args()) {
    // Convert date-part identifiers to their literal names before evaluation.
    if (((truncates_civil_time && arguments.size() == 1) ||
         (diffs_civil_time && arguments.size() == 2)) &&
        argument->Type() == TypeTag::kColumnValue) {
      arguments.emplace_back(
          std::string(argument->AsColumnValue().GetColumnName().name));
      continue;
    }
    ASSIGN_OR_RETURN(Value, argument_value,
                     (TryEvaluate(argument, scope, aggregates, context, ctes)));
    arguments.push_back(std::move(argument_value));
  }

  auto to_lower = [](std::string_view s) -> std::string {
    std::string out(s);
    for (char& c : out) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return out;
  };

  if (name.starts_with("extract_")) {
    if (arguments.empty() || arguments.size() > 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "EXTRACT requires 1 or 2 arguments");
    }
    if (arguments[0].IsNull() ||
        (arguments.size() == 2 && arguments[1].IsNull())) {
      return Value();
    }
    if (arguments[0].IsInterval()) {
      return ExecuteFunction(name, arguments);
    }
    ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(arguments[0])));
    if (arguments.size() == 2) {
      std::string tz_str = raw_str(arguments[1]);
      const bool has_explicit_zone =
          arguments[0].type == ValueType::kVarChar &&
          !ExplicitZoneSuffix(arguments[0].value.varchar_value).empty();
      if (has_explicit_zone) {
        // T4097: mirror of the AST arm -- the two-argument form renders a
        // TIMESTAMP instant, so resolve the zone's offset AT that instant
        // (FORMAT_TIMESTAMP semantics), not as local wall-clock fields.
        ASSIGN_OR_RETURN(int, tz_offset_sec,
                         (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/true)));
        // Apply the whole offset (minute *and* second residues) in one go so
        // historic LMT zones do not lose their sub-minute component; this is
        // the same rule the AST evaluator uses.
        ct = ShiftCivilTimeSeconds(ct, tz_offset_sec);
      } else {
        // DATE / DATETIME values are civil wall-clock times with no UTC instant
        // attached: validate the timezone argument and extract the wall-clock
        // fields without shifting.
        ASSIGN_OR_RETURN(int, unused_offset,
                         (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/false)));
        (void)unused_offset;
      }
    }
    if (name_view == "extract_date") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      return Value::DateFromDays(
          std::chrono::sys_days{ymd}.time_since_epoch().count());
    }
    if (name_view == "extract_time") {
      std::array<char, 64> buf{};
      if (ct.subsecond_nanos != 0) {
        if (ct.subsecond_nanos % 1000000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos / 1000000));
        } else if (ct.subsecond_nanos % 1000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos / 1000));
        } else {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos));
        }
      } else {
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ct.hour,
                       ct.minute, ct.second);
      }
      return Value(std::string(buf.data()));
    }
    if (name_view == "extract_datetime") {
      return Value(FormatCivilTime(ct));
    }
    if (name_view == "extract_year") {
      return Value(static_cast<int64_t>(ct.year));
    }
    if (name_view == "extract_quarter") {
      return Value(static_cast<int64_t>(((ct.month - 1) / 3) + 1));
    }
    if (name_view == "extract_month") {
      return Value(static_cast<int64_t>(ct.month));
    }
    if (name_view == "extract_day") {
      return Value(static_cast<int64_t>(ct.day));
    }
    if (name_view == "extract_hour") {
      return Value(static_cast<int64_t>(ct.hour));
    }
    if (name_view == "extract_minute") {
      return Value(static_cast<int64_t>(ct.minute));
    }
    if (name_view == "extract_second") {
      return Value(static_cast<int64_t>(ct.second));
    }
    if (name_view == "extract_millisecond") {
      return Value(static_cast<int64_t>(ct.subsecond_nanos / 1000000LL));
    }
    if (name_view == "extract_microsecond") {
      return Value(static_cast<int64_t>(ct.subsecond_nanos / 1000LL));
    }
    if (name_view == "extract_nanosecond") {
      return Value(ct.subsecond_nanos);
    }
    if (name_view == "extract_week") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      std::chrono::sys_days sd{ymd};
      std::chrono::year_month_day year_start{std::chrono::year{ct.year},
                                             std::chrono::month{1},
                                             std::chrono::day{1}};
      int start_wd = static_cast<int>(
          std::chrono::weekday{std::chrono::sys_days{year_start}}.c_encoding());
      int yday =
          static_cast<int>((sd - std::chrono::sys_days{year_start}).count());
      // GoogleSQL WEEK: days before the first Sunday are week 0.
      const int first_sunday = (7 - start_wd) % 7;
      int week_num =
          yday < first_sunday
              ? 0
              : ((yday -
                  first_sunday) /  // NOLINT(readability-math-missing-parentheses)
                 7) +   // NOLINT(readability-math-missing-parentheses)
                    1;  // NOLINT(readability-math-missing-parentheses)
      return Value(static_cast<int64_t>(week_num));
    }
    if (name_view.starts_with("extract_week(")) {
      // EXTRACT(WEEK(<weekday>) FROM d): the week number with weeks
      // starting on <weekday>. The first partial week of the year is week
      // 0, matching the plain extract_week formula above (which is the
      // Sunday-start spelling: offset folds to Jan 1's c_encoding there).
      static const std::unordered_map<std::string_view, int> kIsoWeekdayByName =
          {{"sunday", 7},   {"monday", 1}, {"tuesday", 2}, {"wednesday", 3},
           {"thursday", 4}, {"friday", 5}, {"saturday", 6}};
      const std::string weekday(
          name_view.substr(sizeof("extract_week(") - 1,
                           name_view.size() - sizeof("extract_week(")));
      const auto iso = kIsoWeekdayByName.find(weekday);
      if (iso == kIsoWeekdayByName.end()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "unsupported EXTRACT part " + std::string(name_view));
      }
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      std::chrono::sys_days sd{ymd};
      std::chrono::year_month_day year_start{std::chrono::year{ct.year},
                                             std::chrono::month{1},
                                             std::chrono::day{1}};
      const int jan1_iso = static_cast<int>(std::chrono::weekday{
          std::chrono::sys_days{year_start}}.iso_encoding());
      const int first_start = (iso->second - jan1_iso + 7) % 7;
      const int yday =
          static_cast<int>((sd - std::chrono::sys_days{year_start}).count());
      const int week_num =
          yday < first_start ? 0 : (((yday - first_start) / 7) + 1);
      return Value(static_cast<int64_t>(week_num));
    }
    if (name_view == "extract_dayofweek") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      int wd = static_cast<int>(
          std::chrono::weekday{std::chrono::sys_days{ymd}}.c_encoding());
      return Value(static_cast<int64_t>(wd + 1));
    }
    if (name_view == "extract_weekday") {
      // WEEKDAY: Monday = 1 ... Sunday = 7 (ISO encoding). DAYOFWEEK above is
      // the Sunday = 1 form; c_encoding() here returned Sunday = 0.
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      int wd = static_cast<int>(
          std::chrono::weekday{std::chrono::sys_days{ymd}}.iso_encoding());
      return Value(static_cast<int64_t>(wd));
    }
    if (name_view == "extract_dayofyear") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      std::chrono::year_month_day year_start{std::chrono::year{ct.year},
                                             std::chrono::month{1},
                                             std::chrono::day{1}};
      int yday = static_cast<int>((std::chrono::sys_days{ymd} -
                                   std::chrono::sys_days{year_start})
                                      .count()) +
                 1;
      return Value(static_cast<int64_t>(yday));
    }
    if (name_view == "extract_isoyear" || name_view == "extract_isoweek") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      std::chrono::sys_days sd{ymd};
      int iso_wd = static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
      std::chrono::sys_days thu = sd + std::chrono::days{4 - iso_wd};
      std::chrono::year_month_day thu_ymd{thu};
      int isoyear = int(thu_ymd.year());
      if (name_view == "extract_isoyear") {
        return Value(static_cast<int64_t>(isoyear));
      }
      std::chrono::year_month_day iso_start{std::chrono::year{isoyear},
                                            std::chrono::month{1},
                                            std::chrono::day{4}};
      int start_iso_wd = static_cast<int>(std::chrono::weekday{
          std::chrono::sys_days{iso_start}}.iso_encoding());
      std::chrono::sys_days first_mon = std::chrono::sys_days{iso_start} -
                                        std::chrono::days{start_iso_wd - 1};
      int isoweek = (static_cast<int>((sd - first_mon).count()) / 7) + 1;
      return Value(static_cast<int64_t>(isoweek));
    }
    std::string field(name_view.substr(sizeof("extract_") - 1));
    for (char& ch : field) {
      ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "unsupported EXTRACT field: " + field);
  }

  auto parse_date_val = [](const Value& val) -> StatusOr<int64_t> {
    if (val.type == ValueType::kDate) {
      return val.DateDays();
    }
    if (val.type == ValueType::kInt64) {
      return val.value.int_value;
    }
    if (val.type == ValueType::kVarChar) {
      std::string_view s = val.value.varchar_value;
      if (s.size() == 10 && s[4] == '-' && s[7] == '-') {
        return TryParseDateDays(s.substr(0, 10));
      }
      // Only a bare YYYY-MM-DD is a DATE; a timestamp spelling must fall
      // through to the caller's TIMESTAMP handling instead of being silently
      // truncated at the date part.
      return TryParseDateDays(s);
    }
    return StatusError(StatusCode::kInvalidArgument, "requires DATE");
  };

  if (name_view == "unix_date") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "UNIX_DATE requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    // Only a DATE value or a bare `YYYY-MM-DD` (exactly 10 chars) can take
    // this fast path. TIMESTAMP text with a time or timezone must fall through
    // to the canonical TIMESTAMP parser below, which applies the offset and
    // can move the UTC date by a day. INT64 is likewise not a DATE argument.
    if (arguments[0].type == ValueType::kDate) {
      return Value(arguments[0].DateDays());
    }
    if (arguments[0].type == ValueType::kVarChar) {
      const std::string_view s = arguments[0].value.varchar_value;
      if (s.size() == 10 && s[4] == '-' && s[7] == '-') {
        ASSIGN_OR_RETURN(int64_t, days, (TryParseDateDays(s)));
        return Value(days);
      }
    }
  }
  if (name_view == "date_from_unix_date") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE_FROM_UNIX_DATE requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(arguments[0])));
    if (days < -11000000 || days > 11000000) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE_FROM_UNIX_DATE: day count out of range");
    }
    return Value::DateFromDays(days);
  }
  if (name_view == "current_time") {
    if (arguments.size() > 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "CURRENT_TIME takes at most 1 argument");
    }
    if (arguments.size() == 1 && arguments[0].IsNull()) {
      return Value();
    }
    // T3882: resolve the zone offset at the current instant, not at the
    // one-argument ParseTimeZoneOffset default of 2000-01-01 (whose DST
    // state is fixed and wrong inside DST by an hour); same fix
    // CURRENT_DATETIME received under T1490.
    const time_t utc_now = time(nullptr);
    struct tm utc_tm = {};
    platform::GmTime(static_cast<int64_t>(utc_now), &utc_tm);
    const CivilTime utc_ct{.year = utc_tm.tm_year + 1900,
                           .month = utc_tm.tm_mon + 1,
                           .day = utc_tm.tm_mday,
                           .hour = utc_tm.tm_hour,
                           .minute = utc_tm.tm_min,
                           .second = utc_tm.tm_sec,
                           .subsecond_nanos = 0};
    int tz_offset_sec = 0;
    if (arguments.size() == 1 && !arguments[0].IsNull()) {
      ASSIGN_OR_RETURN(int, parsed_offset,
                       (ParseTimeZoneOffset(raw_str(arguments[0]), &utc_ct,
                                            /*at_utc=*/true)));
      tz_offset_sec = parsed_offset;
    } else {
      ASSIGN_OR_RETURN(int, parsed_offset,
                       (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                            /*at_utc=*/true)));
      tz_offset_sec = parsed_offset;
    }
    time_t now = utc_now + tz_offset_sec;
    struct tm t = {};
    platform::GmTime(static_cast<int64_t>(now), &t);
    std::array<char, 32> buf{};
    (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", t.tm_hour,
                   t.tm_min, t.tm_sec);
    return Value(std::string(buf.data()));
  }
  if (name_view == "date") {
    if (arguments.empty() || arguments.size() > 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE takes 1 or 2 arguments");
    }
    if (arguments[0].IsNull() ||
        (arguments.size() == 2 && arguments[1].IsNull())) {
      return Value();
    }
    if (arguments[0].type == ValueType::kDate && arguments.size() == 1) {
      return arguments[0];
    }
    std::string s = raw_str(arguments[0]);
    if (s.size() >= 10 && s[4] == '-' && s[7] == '-') {
      // A bare YYYY-MM-DD with a timezone argument is still a zoned instant
      // (UTC midnight rendered in that zone), so it takes the same
      // conversion as the timestamp form instead of dropping arguments[1].
      // Only the 1-argument call keeps the fast path below.
      if (s.size() > 10 || arguments.size() == 2) {
        int Y = 0, M = 0, D = 0, h = 0, m = 0;
        double sec = 0;
        const int fields =
            s.size() > 10
                ? sscanf(  // NOLINT(cert-err34-c) - conversion count is
                           // checked.
                      s.c_str(), "%d-%d-%d %d:%d:%lf", &Y, &M, &D, &h, &m, &sec)
                : sscanf(  // NOLINT(cert-err34-c) - conversion count is
                           // checked.
                      s.c_str(), "%d-%d-%d", &Y, &M, &D);
        if (fields >= (s.size() > 10 ? 5 : 3)) {
          const CivilTime ct_parsed{.year = Y,
                                    .month = M,
                                    .day = D,
                                    .hour = h,
                                    .minute = m,
                                    .second = static_cast<int>(sec)};
          const std::string_view zone = ExplicitZoneSuffix(s);
          const bool has_tz = !zone.empty();
          int tz_offset_sec = 0;
          if (has_tz) {
            ASSIGN_OR_RETURN(int, parsed_tz,
                             (ParseTimeZoneOffset(zone, &ct_parsed)));
            tz_offset_sec = parsed_tz;
          }
          if (arguments.size() == 2) {
            std::string tz2 = raw_str(arguments[1]);
            ASSIGN_OR_RETURN(int, tz2_sec,
                             (ParseTimeZoneOffset(tz2, &ct_parsed)));
            struct tm t = {};
            t.tm_year = Y - 1900;
            t.tm_mon = M - 1;
            t.tm_mday = D;
            t.tm_hour = h;
            t.tm_min = m;
            t.tm_sec = static_cast<int>(sec);
            const int64_t epoch =
                platform::TimeGm(&t) - tz_offset_sec + tz2_sec;
            struct tm target = {};
            platform::GmTime(epoch, &target);
            std::chrono::year_month_day ymd{
                std::chrono::year{target.tm_year + 1900},
                std::chrono::month{static_cast<unsigned>(target.tm_mon + 1)},
                std::chrono::day{static_cast<unsigned>(target.tm_mday)}};
            return Value::DateFromDays(
                std::chrono::sys_days{ymd}.time_since_epoch().count());
          }
          if (has_tz) {
            ASSIGN_OR_RETURN(
                int, default_tz_sec,
                (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct_parsed)));
            struct tm t = {};
            t.tm_year = Y - 1900;
            t.tm_mon = M - 1;
            t.tm_mday = D;
            t.tm_hour = h;
            t.tm_min = m;
            t.tm_sec = static_cast<int>(sec);
            const int64_t epoch =
                platform::TimeGm(&t) - tz_offset_sec + default_tz_sec;
            struct tm target = {};
            platform::GmTime(epoch, &target);
            std::chrono::year_month_day ymd{
                std::chrono::year{target.tm_year + 1900},
                std::chrono::month{static_cast<unsigned>(target.tm_mon + 1)},
                std::chrono::day{static_cast<unsigned>(target.tm_mday)}};
            return Value::DateFromDays(
                std::chrono::sys_days{ymd}.time_since_epoch().count());
          }
        }
      }
      return Value::TryDate(s.substr(0, 10));
    }
    return Value::TryDate(s);
  }
  if (name_view == "datetime") {
    if (arguments.empty() || arguments.size() > 7) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATETIME takes 1 to 7 arguments");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    if (arguments.size() == 1) {
      if (arguments[0].type == ValueType::kDate) {
        return Value(FormatDateDays(arguments[0].DateDays()) + " 00:00:00");
      }
      ASSIGN_OR_RETURN(CivilTime, parsed, (TryValueToCivilTime(arguments[0])));
      // DATETIME(timestamp) == DATETIME(timestamp, <session default zone>).
      ASSIGN_OR_RETURN(
          CivilTime, ct,
          (ExplicitZoneTextToDefaultCivil(raw_str(arguments[0]), parsed)));
      return Value(FormatCivilTime(ct));
    }
    if (arguments.size() == 2) {
      std::string arg1_str = raw_str(arguments[1]);
      if (arg1_str.find(':') != std::string::npos && arg1_str.size() <= 8 &&
          arg1_str[0] != '+' && arg1_str[0] != '-') {
        std::string d = raw_str(arguments[0]);
        if (d.size() > 10) {
          d = d.substr(0, 10);
        }
        return Value(d + " " + arg1_str);
      }
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(arguments[0])));
      // T5030: DATETIME(TIMESTAMP, zone) renders an instant, so resolve the
      // zone's offset AT that UTC instant (T4097 / FORMAT_TIMESTAMP family),
      // not against the UTC wall-clock fields as if they were local time.
      ASSIGN_OR_RETURN(int, tz_offset_sec,
                       (ParseTimeZoneOffset(arg1_str, &ct, /*at_utc=*/true)));
      if (tz_offset_sec != 0) {
        platform::Int128 ns =
            CivilTimeToNanos(ct) +
            (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
        ct = NanosToCivilTime(ns);
      }
      return Value(FormatCivilTime(ct));
    }
    if (arguments.size() == 3) {
      std::string components = raw_str(arguments[0]);
      components.resize(std::min<size_t>(components.size(), 10));
      components.push_back(' ');
      components.append(raw_str(arguments[1]));
      CivilTime ct;
      if (!ParseCivilTime(components, &ct)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid DATETIME components: " + components);
      }
      return Value(FormatCivilTime(ct));
    }
    if (arguments.size() >= 6) {
      const auto int_arg = [&](const Value& argument) -> StatusOr<int64_t> {
        if (argument.type == ValueType::kInt64) {
          return argument.value.int_value;
        }
        return ParseI64Strict(raw_str(argument));
      };
      ASSIGN_OR_RETURN(int64_t, year_val, int_arg(arguments[0]));
      ASSIGN_OR_RETURN(int64_t, month_val, int_arg(arguments[1]));
      ASSIGN_OR_RETURN(int64_t, day_val, int_arg(arguments[2]));
      ASSIGN_OR_RETURN(int64_t, hour_val, int_arg(arguments[3]));
      ASSIGN_OR_RETURN(int64_t, minute_val, int_arg(arguments[4]));
      ASSIGN_OR_RETURN(int64_t, second_val, int_arg(arguments[5]));
      if (year_val < 1 || year_val > 9999 || month_val < 1 || month_val > 12 ||
          day_val < 1 || day_val > 31 || hour_val < 0 || hour_val > 23 ||
          minute_val < 0 || minute_val > 59 || second_val < 0 ||
          second_val > 59) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATETIME field out of range");
      }
      CivilTime ct;
      ct.year = static_cast<int>(year_val);
      ct.month = static_cast<int>(month_val);
      ct.day = static_cast<int>(day_val);
      ct.hour = static_cast<int>(hour_val);
      ct.minute = static_cast<int>(minute_val);
      ct.second = static_cast<int>(second_val);
      if (arguments.size() == 7) {
        if (arguments[6].type == ValueType::kInt64) {
          ct.subsecond_nanos = arguments[6].value.int_value;
        } else {
          ASSIGN_OR_RETURN(int64_t, sub, ParseI64Strict(raw_str(arguments[6])));
          ct.subsecond_nanos = sub;
        }
        if (ct.subsecond_nanos < 0 || ct.subsecond_nanos >= 1000000000LL) {
          return StatusError(StatusCode::kInvalidArgument,
                             "DATETIME subsecond field out of range");
        }
      }
      std::string formatted = FormatCivilTime(ct);
      CivilTime validated;
      if (!ParseCivilTime(formatted, &validated)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid DATETIME: " + formatted);
      }
      return Value(std::move(formatted));
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "DATETIME takes 1, 2, 3, 6, or 7 arguments");
  }
  if (name_view == "timestamp") {
    if (arguments.empty() || arguments.size() > 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIMESTAMP takes 1 or 2 arguments");
    }
    if (arguments[0].IsNull() ||
        (arguments.size() == 2 && arguments[1].IsNull())) {
      return Value();
    }
    CivilTime ct;
    CivilTime utc_ct;
    if (arguments[0].type == ValueType::kDate) {
      ASSIGN_OR_RETURN(CivilTime, date_ct, (TryValueToCivilTime(arguments[0])));
      ct = date_ct;
      const std::string tz_str = (arguments.size() == 2) ? raw_str(arguments[1])
                                                         : GetDefaultTimeZone();
      ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(tz_str, &ct)));
      utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{offset});
    } else if (arguments[0].type == ValueType::kVarChar) {
      std::string_view zone;
      if (!ParseStrictCivilTimeWithZone(arguments[0].value.varchar_value, &ct,
                                        &zone, /*allow_time_only=*/true)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid TIMESTAMP string: " +
                               std::string(arguments[0].value.varchar_value));
      }
      if (!zone.empty()) {
        ASSIGN_OR_RETURN(int, input_offset, (ParseTimeZoneOffset(zone, &ct)));
        utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{input_offset});
        if (arguments.size() == 2) {
          ASSIGN_OR_RETURN(int, unused_offset,
                           (ParseTimeZoneOffset(raw_str(arguments[1]), &ct)));
          (void)unused_offset;
        }
      } else {
        const std::string tz_str = (arguments.size() == 2)
                                       ? raw_str(arguments[1])
                                       : GetDefaultTimeZone();
        ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(tz_str, &ct)));
        utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{offset});
      }
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "requires DATE, DATETIME or TIMESTAMP");
    }
    if (utc_ct.year < 1 || utc_ct.year > 9999) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIMESTAMP result is outside the valid year range");
    }
    return Value(FormatCivilTime(utc_ct) + "+00");
  }
  if (name_view == "time") {
    if (arguments.empty() || arguments.size() > 4) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIME takes 1 to 4 arguments");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    if (arguments.size() == 1) {
      std::string s = raw_str(arguments[0]);
      CivilTime ct;
      if (ParseCivilTime(s, &ct)) {
        ASSIGN_OR_RETURN(CivilTime, utc_ct,
                         (ExplicitZoneTextToUtcCivil(s, ct)));
        ASSIGN_OR_RETURN(CivilTime, local_ct,
                         (ExplicitZoneTextToDefaultCivil(s, utc_ct)));
        ct = local_ct;
        std::array<char, 64> buf{};
        if (ct.subsecond_nanos != 0) {
          if (ct.subsecond_nanos % 1000000 == 0) {
            (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld",
                           ct.hour, ct.minute, ct.second,
                           static_cast<long>(ct.subsecond_nanos / 1000000));
          } else if (ct.subsecond_nanos % 1000 == 0) {
            (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld",
                           ct.hour, ct.minute, ct.second,
                           static_cast<long>(ct.subsecond_nanos / 1000));
          } else {
            (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld",
                           ct.hour, ct.minute, ct.second,
                           static_cast<long>(ct.subsecond_nanos));
          }
        } else {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ct.hour,
                         ct.minute, ct.second);
        }
        return Value(std::string(buf.data()));
      }
      size_t space = s.find(' ');
      if (space == std::string::npos) {
        space = s.find('T');
      }
      if (space != std::string::npos) {
        s.erase(0, space + 1);
      }
      const size_t tz_pos = s.find_first_of("+-Zz");
      if (tz_pos != std::string::npos) {
        s.resize(tz_pos);
      }
      return Value(std::move(s));
    }
    if (arguments.size() == 2) {
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(arguments[0])));
      std::string tz_str = raw_str(arguments[1]);
      // T5030: TIME(TIMESTAMP, zone) renders an instant -- resolve the zone
      // offset at that UTC instant (T4097 / STRING(TIMESTAMP, zone) family).
      ASSIGN_OR_RETURN(int, tz_offset_sec,
                       (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/true)));
      if (tz_offset_sec != 0) {
        platform::Int128 ns =
            CivilTimeToNanos(ct) +
            (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
        ct = NanosToCivilTime(ns);
      }
      std::array<char, 64> buf{};
      if (ct.subsecond_nanos != 0) {
        if (ct.subsecond_nanos % 1000000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos / 1000000));
        } else if (ct.subsecond_nanos % 1000 == 0) {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos / 1000));
        } else {
          (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld",
                         ct.hour, ct.minute, ct.second,
                         static_cast<long>(ct.subsecond_nanos));
        }
      } else {
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ct.hour,
                       ct.minute, ct.second);
      }
      return Value(std::string(buf.data()));
    }
    if (arguments.size() >= 3) {
      const auto int_arg = [&](const Value& argument) -> StatusOr<int64_t> {
        if (argument.type == ValueType::kInt64) {
          return argument.value.int_value;
        }
        return ParseI64Strict(raw_str(argument));
      };
      ASSIGN_OR_RETURN(int64_t, hour_val, int_arg(arguments[0]));
      ASSIGN_OR_RETURN(int64_t, minute_val, int_arg(arguments[1]));
      ASSIGN_OR_RETURN(int64_t, second_val, int_arg(arguments[2]));
      if (hour_val < 0 || hour_val > 23 || minute_val < 0 || minute_val > 59 ||
          second_val < 0 || second_val > 59) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME field out of range");
      }
      const int h = static_cast<int>(hour_val);
      const int m = static_cast<int>(minute_val);
      const int s = static_cast<int>(second_val);
      std::array<char, 64> buf{};
      if (arguments.size() == 4) {
        int64_t sub_val = 0;
        if (arguments[3].type == ValueType::kInt64) {
          sub_val = arguments[3].value.int_value;
        } else {
          ASSIGN_OR_RETURN(int64_t, parsed_sub,
                           ParseI64Strict(raw_str(arguments[3])));
          sub_val = parsed_sub;
        }
        if (sub_val < 0 || sub_val >= 1000000000LL) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TIME subsecond field out of range");
        }
        const int sub = static_cast<int>(sub_val);
        // The 4th TIME() argument is nanoseconds, not microseconds.
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09d", h, m, s,
                       sub);
      } else {
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", h, m, s);
      }
      return Value(std::string(buf.data()));
    }
  }
  if (name_view == "__quantified__") {
    // __quantified__(lhs, array, op, ANY|ALL): three-valued SQL semantics.
    if (arguments.size() != 4) {
      return StatusError(StatusCode::kInvalidArgument,
                         "quantified comparison requires 4 arguments");
    }
    const Value& lhs = arguments[0];
    Value arr = arguments[1];
    const std::string op = raw_str(arguments[2]);
    const std::string mode = raw_str(arguments[3]);
    // UNNEST over a NULL array produces zero rows: the comparison is vacuous
    // (ALL -> TRUE, ANY -> FALSE), not UNKNOWN.
    if (arr.IsNull()) {
      if (mode == "ANY" || mode == "SOME") {
        return Value(int64_t{0});
      }
      return Value(int64_t{1});
    }
    if (!arr.IsArray()) {
      if (arr.IsNull()) {
        // Handled above; unreachable, kept for clarity.
        return StatusError(StatusCode::kInvalidArgument,
                           "quantified comparison requires an array");
      }
      // Field traversals collapse a single-occurrence repeated field to its
      // scalar; UNNEST iterates it as a one-element array.
      const std::string element_type(ElementSqlTypeName(arr.type));
      arr = Value::Array({std::move(arr)},
                         element_type.empty() ? "INT64" : element_type);
    }
    struct OpEntry {
      const char* text;
      BinaryOperation op;
    };
    static constexpr std::array<OpEntry, 7> kOps = {{
        {.text = "=", .op = BinaryOperation::kEquals},
        {.text = "!=", .op = BinaryOperation::kNotEquals},
        {.text = "<>", .op = BinaryOperation::kNotEquals},
        {.text = "<", .op = BinaryOperation::kLessThan},
        {.text = "<=", .op = BinaryOperation::kLessThanEquals},
        {.text = ">", .op = BinaryOperation::kGreaterThan},
        {.text = ">=", .op = BinaryOperation::kGreaterThanEquals},
    }};
    BinaryOperation operation = BinaryOperation::kEquals;
    bool found = false;
    for (const auto& entry : kOps) {
      if (op == entry.text) {
        operation = entry.op;
        found = true;
        break;
      }
    }
    if (!found) {
      return StatusError(StatusCode::kInvalidArgument,
                         "quantified comparison: unsupported operator " + op);
    }
    const bool is_any = mode == "ANY" || mode == "SOME";
    // Collation resolution: an explicit case-insensitive collator on any
    // element applies to the whole comparison set.
    bool any_ci = lhs.IsCaseInsensitive();
    for (const Value& element : arr.ArrayElements()) {
      any_ci = any_ci || element.IsCaseInsensitive();
    }
    Value test_value = lhs;
    if (any_ci && lhs.type == ValueType::kVarChar) {
      std::vector<Value> folded;
      folded.reserve(arr.ArrayElements().size());
      for (const Value& element : arr.ArrayElements()) {
        if (element.type == ValueType::kVarChar) {
          folded.push_back(Value(FoldCase(element.value.varchar_value))
                               .WithCollation(element.Collation()));
        } else {
          folded.push_back(element);
        }
      }
      arr = Value::Array(std::move(folded), arr.ArrayElementSqlType());
      test_value = Value(FoldCase(lhs.value.varchar_value))
                       .WithCollation(lhs.Collation());
    }
    bool saw_true = false;
    bool saw_null = false;
    // LIKE rejects a trailing unescaped backslash (and collated LIKE rejects
    // the '_' wildcard) outright as a validation error, not a per-row UNKNOWN.
    if (operation == BinaryOperation::kLike ||
        operation == BinaryOperation::kNotLike) {
      for (const Value& element : arr.ArrayElements()) {
        if (!element.IsNull() && element.type == ValueType::kVarChar &&
            HasTrailingUnescapedBackslash(element.value.varchar_value)) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "generic::out_of_range: LIKE pattern ends with a backslash");
        }
      }
      if (any_ci) {
        for (const Value& element : arr.ArrayElements()) {
          if (!element.IsNull() && element.type == ValueType::kVarChar &&
              HasUnescapedLikeUnderscore(element.value.varchar_value)) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "LIKE pattern has '_' which is not allowed when its operands "
                "have collation: " +
                    std::string(element.value.varchar_value));
          }
        }
      }
    }
    for (const Value& element : arr.ArrayElements()) {
      if (operation == BinaryOperation::kEquals ||
          operation == BinaryOperation::kNotEquals) {
        // Struct-encoded operands need positional three-valued equality;
        // raw string comparison would turn NULL fields into FALSE.
        ASSIGN_OR_RETURN(int, tri, ThreeValuedEquals(test_value, element));
        const bool is_null = tri < 0;
        const bool equal =
            operation == BinaryOperation::kEquals ? tri == 1 : tri == 0;
        if (is_null) {
          saw_null = true;
          continue;
        }
        if (equal) {
          saw_true = true;
          if (is_any) {
            return Value(int64_t{1});
          }
        } else if (!is_any) {
          return Value(int64_t{0});
        }
        continue;
      }
      ASSIGN_OR_RETURN(Value, result,
                       TryBinary(operation, test_value, element));
      if (result.IsNull()) {
        saw_null = true;
        continue;
      }
      if (Truthy(result)) {
        saw_true = true;
        if (is_any) {
          return Value(int64_t{1});
        }
      } else if (!is_any) {
        return Value(int64_t{0});
      }
    }
    if (is_any) {
      if (saw_true) {
        return Value(int64_t{1});
      }
      return saw_null ? Value() : Value(int64_t{0});
    }
    // ALL: true when nothing was false and no NULL blocked certainty.
    if (saw_null) {
      return Value();
    }
    return Value(int64_t{1});
  }
  if (name_view == "array_element_offset" ||
      name_view == "array_element_ordinal" ||
      name_view == "array_element_safe_offset" ||
      name_view == "array_element_safe_ordinal") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "array element access requires 2 arguments");
    }
    const bool safe = name.find("safe") != std::string::npos;
    const Value& arr = arguments[0];
    if (arr.IsNull()) {
      return Value();
    }
    if (!arr.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "array element access requires an array");
    }
    // A NULL index yields NULL rather than an error (even for non-SAFE).
    if (arguments[1].IsNull()) {
      return Value();
    }
    if (arguments[1].type != ValueType::kInt64 || arguments[1].IsUnsigned()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "array index requires INT64");
    }
    const auto& elements = arr.ArrayElements();
    const int64_t requested_index = arguments[1].value.int_value;
    int64_t index = requested_index;
    if (name.find("ordinal") != std::string::npos && index > 0) {
      --index;
    } else if (name.find("ordinal") != std::string::npos) {
      index = -1;
    }
    if (index < 0 || std::cmp_greater_equal(index, elements.size())) {
      // Out-of-range plain accesses are errors in GoogleSQL; only the SAFE
      // variants yield NULL.
      if (!safe) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Array index " + std::to_string(requested_index) +
                               " is out of bounds");
      }
      return Value();
    }
    return elements[static_cast<size_t>(index)];
  }
  if (diffs_civil_time) {
    if (arguments.size() != 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires 3 arguments");
    }
    const Value& d1 = arguments[0];
    const Value& d2 = arguments[1];
    if (d1.IsNull() || d2.IsNull()) {
      return Value();
    }
    const std::string unit =
        arguments[2].IsNull() ? "day" : to_lower(raw_str(arguments[2]));
    ASSIGN_OR_RETURN(CivilTime, parsed1, (TryValueToCivilTime(d1)));
    ASSIGN_OR_RETURN(CivilTime, parsed2, (TryValueToCivilTime(d2)));
    // Zoned (TIMESTAMP) operands are compared as civil time in the session
    // default zone (UTC by default), exactly like DATETIME(ts) would render
    // them; zone-less DATETIME/DATE operands are already civil time.
    ASSIGN_OR_RETURN(CivilTime, ct1,
                     (ExplicitZoneTextToDefaultCivil(raw_str(d1), parsed1)));
    ASSIGN_OR_RETURN(CivilTime, ct2,
                     (ExplicitZoneTextToDefaultCivil(raw_str(d2), parsed2)));
    if (unit == "year" || unit == "years") {
      return Value(static_cast<int64_t>(ct1.year - ct2.year));
    }
    if (unit == "quarter" || unit == "quarters") {
      return Value(
          static_cast<int64_t>(((ct1.year - ct2.year) * 4) +
                               ((ct1.month - 1) / 3 - (ct2.month - 1) / 3)));
    }
    if (unit == "month" || unit == "months") {
      return Value(static_cast<int64_t>(((ct1.year - ct2.year) * 12) +
                                        (ct1.month - ct2.month)));
    }
    if (unit == "isoyear" || unit == "isoyears") {
      // The ISO year is the calendar year of the Thursday of the date's ISO
      // week (the extract_isoyear implementation uses the same rule).
      const auto iso_year_of = [](const CivilTime& ct) {
        std::chrono::year_month_day ymd{
            std::chrono::year{ct.year},
            std::chrono::month{static_cast<unsigned>(ct.month)},
            std::chrono::day{static_cast<unsigned>(ct.day)}};
        const std::chrono::sys_days sd{ymd};
        const int wd =
            static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
        const std::chrono::sys_days thu = sd + std::chrono::days{4 - wd};
        return static_cast<int>(std::chrono::year_month_day{thu}.year());
      };
      return Value(static_cast<int64_t>(iso_year_of(ct1) - iso_year_of(ct2)));
    }

    auto trunc_to_unit = [](CivilTime ct, std::string_view u) -> CivilTime {
      if (u == "week" || u == "weeks") {
        std::chrono::year_month_day ymd{
            std::chrono::year{ct.year},
            std::chrono::month{static_cast<unsigned>(ct.month)},
            std::chrono::day{static_cast<unsigned>(ct.day)}};
        std::chrono::sys_days sd{ymd};
        int wd = static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
        int days_back = (wd == 7) ? 0 : wd;
        std::chrono::sys_days week_start = sd - std::chrono::days{days_back};
        std::chrono::year_month_day res_ymd{week_start};
        ct.year = int(res_ymd.year());
        ct.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
        ct.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
        ct.hour = 0;
        ct.minute = 0;
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (u == "isoweek" || u == "isoweeks" ||
                 (u.starts_with("week(") && u.ends_with(")"))) {
        // ISO weeks start Monday; WEEK(<weekday>) starts on the named day and
        // a bare WEEK starts Sunday. Truncate both operands to their week's
        // first day, then the day-difference below yields whole weeks.
        int start_iso = 7;  // Sunday
        if (u == "isoweek" || u == "isoweeks" || u == "week(monday)") {
          start_iso = 1;
        } else if (u == "week(tuesday)") {
          start_iso = 2;
        } else if (u == "week(wednesday)") {
          start_iso = 3;
        } else if (u == "week(thursday)") {
          start_iso = 4;
        } else if (u == "week(friday)") {
          start_iso = 5;
        } else if (u == "week(saturday)") {
          start_iso = 6;
        }
        std::chrono::year_month_day ymd{
            std::chrono::year{ct.year},
            std::chrono::month{static_cast<unsigned>(ct.month)},
            std::chrono::day{static_cast<unsigned>(ct.day)}};
        const std::chrono::sys_days sd{ymd};
        const int cur_iso =
            static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
        const int days_back = (cur_iso - start_iso + 7) % 7;
        const std::chrono::sys_days week_start =
            sd - std::chrono::days{days_back};
        const std::chrono::year_month_day res_ymd{week_start};
        ct.year = int(res_ymd.year());
        ct.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
        ct.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
        ct.hour = 0;
        ct.minute = 0;
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (u == "day" || u == "days") {
        ct.hour = 0;
        ct.minute = 0;
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (u == "hour" || u == "hours") {
        ct.minute = 0;
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (u == "minute" || u == "minutes") {
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (u == "second" || u == "seconds") {
        ct.subsecond_nanos = 0;
      } else if (u == "millisecond" || u == "milliseconds") {
        ct.subsecond_nanos = (ct.subsecond_nanos / 1000000LL) * 1000000LL;
      } else if (u == "microsecond" || u == "microseconds") {
        ct.subsecond_nanos = (ct.subsecond_nanos / 1000LL) * 1000LL;
      }
      return ct;
    };

    CivilTime t1 = trunc_to_unit(ct1, unit);
    CivilTime t2 = trunc_to_unit(ct2, unit);
    platform::Int128 ns1 = CivilTimeToNanos(t1);
    platform::Int128 ns2 = CivilTimeToNanos(t2);
    platform::Int128 diff_ns = ns1 - ns2;
    if (unit == "week" || unit == "weeks" || unit == "isoweek" ||
        unit == "isoweeks" ||
        (unit.starts_with("week(") && unit.ends_with(")"))) {
      return Value(
          static_cast<int64_t>(diff_ns / (static_cast<platform::Int128>(7) *
                                          86400LL * 1000000000LL)));
    }
    if (unit == "day" || unit == "days") {
      return Value(static_cast<int64_t>(
          diff_ns / (static_cast<platform::Int128>(86400) * 1000000000LL)));
    }
    if (unit == "hour" || unit == "hours") {
      return Value(static_cast<int64_t>(
          diff_ns / (static_cast<platform::Int128>(3600) * 1000000000LL)));
    }
    if (unit == "minute" || unit == "minutes") {
      return Value(static_cast<int64_t>(
          diff_ns / (static_cast<platform::Int128>(60) * 1000000000LL)));
    }
    if (unit == "second" || unit == "seconds") {
      return Value(static_cast<int64_t>(diff_ns / 1000000000LL));
    }
    if (unit == "millisecond" || unit == "milliseconds") {
      return Value(static_cast<int64_t>(diff_ns / 1000000LL));
    }
    if (unit == "microsecond" || unit == "microseconds") {
      return Value(static_cast<int64_t>(diff_ns / 1000LL));
    }
    if (unit == "nanosecond" || unit == "nanoseconds") {
      if (diff_ns < std::numeric_limits<int64_t>::min() ||
          diff_ns > std::numeric_limits<int64_t>::max()) {
        return StatusError(StatusCode::kIsInfinity,
                           "nanosecond diff out of int64 range");
      }
      return Value(static_cast<int64_t>(diff_ns));
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "unsupported unit in " + name + ": " + unit);
  }
  if (name_view == "date_trunc" || name_view == "datetime_trunc" ||
      name_view == "timestamp_trunc") {
    if (call.Args().size() < 2 || call.Args().size() > 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires 2 or 3 arguments");
    }
    // Ordinary arguments were evaluated once above, in source order.
    const Value& d = arguments[0];
    if (d.IsNull()) {
      return Value();
    }
    std::string unit = "day";
    if (call.Args()[1]->Type() == TypeTag::kColumnValue) {
      unit = to_lower(call.Args()[1]->AsColumnValue().GetColumnName().name);
    } else {
      const Value& uval = arguments[1];

      if (!uval.IsNull()) {
        unit = to_lower(raw_str(uval));
      }
    }
    const bool has_explicit_tz = !ExplicitZoneSuffix(raw_str(d)).empty();
    bool is_timestamp = (name_view == "timestamp_trunc" || has_explicit_tz);
    std::string trunc_tz = GetDefaultTimeZone();
    if (call.Args().size() == 3) {
      const Value& tz_val = arguments[2];

      if (tz_val.IsNull()) {
        return Value();
      }
      std::string tz_str = raw_str(tz_val);
      trunc_tz = tz_str;
    }

    auto apply_trunc = [&](CivilTime& target) -> Status {
      if (unit == "year" || unit == "years") {
        target.month = 1;
        target.day = 1;
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "isoyear") {
        std::chrono::year_month_day ymd{
            std::chrono::year{target.year},
            std::chrono::month{static_cast<unsigned>(target.month)},
            std::chrono::day{static_cast<unsigned>(target.day)}};
        std::chrono::sys_days sd{ymd};
        const int wd =
            static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
        const std::chrono::sys_days thu = sd + std::chrono::days{4 - wd};
        const std::chrono::year_month_day thu_ymd{thu};
        const std::chrono::year_month_day jan4{
            thu_ymd.year(), std::chrono::month{1}, std::chrono::day{4}};
        const std::chrono::sys_days jan4_sd{jan4};
        const int jan4_wd =
            static_cast<int>(std::chrono::weekday{jan4_sd}.iso_encoding());
        const std::chrono::sys_days iso_year_start =
            jan4_sd - std::chrono::days{jan4_wd - 1};
        const std::chrono::year_month_day res_ymd{iso_year_start};
        target.year = int(res_ymd.year());
        target.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
        target.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "quarter" || unit == "quarters") {
        target.month = (((target.month - 1) / 3) * 3) + 1;
        target.day = 1;
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "month" || unit == "months") {
        target.day = 1;
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      int week_start_iso = 0;
      if (unit == "week" || unit == "weeks" || unit == "week(sunday)") {
        week_start_iso = 7;
      } else if (unit == "isoweek" || unit == "week(monday)") {
        week_start_iso = 1;
      } else if (unit == "week(tuesday)") {
        week_start_iso = 2;
      } else if (unit == "week(wednesday)") {
        week_start_iso = 3;
      } else if (unit == "week(thursday)") {
        week_start_iso = 4;
      } else if (unit == "week(friday)") {
        week_start_iso = 5;
      } else if (unit == "week(saturday)") {
        week_start_iso = 6;
      }
      if (week_start_iso > 0) {
        std::chrono::year_month_day ymd{
            std::chrono::year{target.year},
            std::chrono::month{static_cast<unsigned>(target.month)},
            std::chrono::day{static_cast<unsigned>(target.day)}};
        std::chrono::sys_days sd{ymd};
        const int wd =
            static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
        const int days_back = (wd - week_start_iso + 7) % 7;
        const std::chrono::sys_days week_start =
            sd - std::chrono::days{days_back};
        const std::chrono::year_month_day res_ymd{week_start};
        target.year = int(res_ymd.year());
        target.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
        target.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "day" || unit == "days") {
        target.hour = 0;
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "hour" || unit == "hours") {
        target.minute = 0;
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "minute" || unit == "minutes") {
        target.second = 0;
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "second" || unit == "seconds") {
        target.subsecond_nanos = 0;
        return Status::kSuccess;
      }
      if (unit == "millisecond" || unit == "milliseconds") {
        target.subsecond_nanos =
            (target.subsecond_nanos / 1000000LL) * 1000000LL;
        return Status::kSuccess;
      }
      if (unit == "microsecond" || unit == "microseconds") {
        target.subsecond_nanos = (target.subsecond_nanos / 1000LL) * 1000LL;
        return Status::kSuccess;
      }
      if (unit == "nanosecond" || unit == "nanoseconds") {
        return Status::kSuccess;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported unit in " + name + ": " + unit);
    };

    ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(d)));
    if (is_timestamp) {
      CivilTime utc_ct = ct;
      if (!has_explicit_tz) {
        ASSIGN_OR_RETURN(int, parse_tz_sec,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct)));
        if (parse_tz_sec != 0) {
          utc_ct = NanosToCivilTime(
              CivilTimeToNanos(ct) -
              (static_cast<platform::Int128>(parse_tz_sec) * 1000000000));
        }
      }
      ASSIGN_OR_RETURN(
          int, trunc_tz_sec,
          (ParseTimeZoneOffset(trunc_tz, &utc_ct, /*at_utc=*/true)));
      CivilTime trunc_local_ct = utc_ct;
      if (trunc_tz_sec != 0) {
        trunc_local_ct = NanosToCivilTime(
            CivilTimeToNanos(utc_ct) +
            (static_cast<platform::Int128>(trunc_tz_sec) * 1000000000));
      }
      RETURN_IF_FAIL(apply_trunc(trunc_local_ct));
      ASSIGN_OR_RETURN(int, new_trunc_tz_sec,
                       (ParseTimeZoneOffset(trunc_tz, &trunc_local_ct)));
      CivilTime res_utc_ct = trunc_local_ct;
      if (new_trunc_tz_sec != 0) {
        const platform::Int128 res_utc_ns =
            CivilTimeToNanos(trunc_local_ct) -
            (static_cast<platform::Int128>(new_trunc_tz_sec) * 1000000000);
        res_utc_ct = NanosToCivilTime(res_utc_ns);
      }
      return Value(FormatCivilTime(res_utc_ct) + "+00");
    }
    RETURN_IF_FAIL(apply_trunc(ct));
    if (d.type == ValueType::kDate && name_view == "date_trunc") {
      std::chrono::year_month_day ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      return Value::DateFromDays(
          std::chrono::sys_days{ymd}.time_since_epoch().count());
    }
    return Value(FormatCivilTime(ct));
  }
  if (name_view == "date_bucket" || name_view == "timestamp_bucket" ||
      name_view == "datetime_bucket") {
    if (arguments.size() < 2 || arguments.size() > 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " takes 2 or 3 arguments");
    }
    const Value& d = arguments[0];
    if (d.IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(CivilTime, d_ct, (TryValueToCivilTime(d)));
    const bool d_has_tz = !ExplicitZoneSuffix(raw_str(d)).empty();
    bool is_ts = (name_view == "timestamp_bucket" || d_has_tz);

    CivilTime orig_ct{.year = 1970,
                      .month = 1,
                      .day = 1,
                      .hour = 0,
                      .minute = 0,
                      .second = 0,
                      .subsecond_nanos = 0};
    bool has_origin = false;
    bool orig_has_tz = false;
    if (arguments.size() == 3) {
      const Value& orig = arguments[2];
      if (orig.IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(CivilTime, orig_ct_next, (TryValueToCivilTime(orig)));
      orig_ct = orig_ct_next;
      orig_has_tz = !ExplicitZoneSuffix(raw_str(orig)).empty();
      if (orig_has_tz) {
        is_ts = true;
      }
      has_origin = true;
    }
    if (call.Args()[1]->Type() != TypeTag::kIntervalExp) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires an INTERVAL width");
    }
    {
      const auto& interval = call.Args()[1]->AsIntervalExpression();
      int64_t amount = interval.Amount();
      std::string unit = to_lower(std::string(interval.Unit()));
      if (!interval.RawAmount().empty()) {
        const IntervalValue& iv = interval.GetIntervalValue();
        if (unit == "year" || unit == "years" || unit == "quarter" ||
            unit == "quarters" || unit == "month" || unit == "months") {
          amount = iv.months;
          unit = "month";
        } else if (unit == "week" || unit == "weeks" || unit == "day" ||
                   unit == "days") {
          amount = iv.days;
          unit = "day";
        }
      }
      double sec_amount = 0.0;
      bool is_fractional_second = false;
      if (unit == "second" || unit == "seconds") {
        std::string raw_amount = interval.RawAmount();
        if (!raw_amount.empty() && raw_amount.find('.') != std::string::npos) {
          // Exception-free strict parse:
          // unlike the previous std::stod prefix parse, whitespace-padded
          // or trailing-garbage inputs are now rejected -- intended.
          ASSIGN_OR_RETURN(double, parsed_amount,
                           ParseDoubleStrict(raw_amount));
          sec_amount = parsed_amount;
          is_fractional_second = true;
        }
      }
      auto floor_div = [](int64_t a, int64_t b) -> int64_t {
        const int64_t q = a / b;
        return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
      };
      // A zero bucket width divides by zero (SIGFPE); GoogleSQL rejects it.
      if (amount == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + ": interval must not be zero");
      }
      if (unit == "month" || unit == "months" || unit == "quarter" ||
          unit == "quarters" || unit == "year" || unit == "years") {
        const int64_t month_scale = unit.starts_with("year")
                                        ? 12
                                        : (unit.starts_with("quarter") ? 3 : 1);
        int64_t step_m = 0;
        if (__builtin_mul_overflow(amount, month_scale, &step_m)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
        const int64_t origin_month =
            (static_cast<int64_t>(orig_ct.year) * 12) + orig_ct.month - 1;
        const int64_t m_diff = (static_cast<int64_t>(d_ct.year) * 12) +
                               d_ct.month - 1 - origin_month;
        const auto total_m =
            origin_month +
            (static_cast<platform::Int128>(floor_div(m_diff, step_m)) * step_m);
        if (total_m < 12 ||
            total_m >= static_cast<platform::Int128>(10000 * 12)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": bucket start out of range");
        }
        const auto month_index = static_cast<int>(total_m);
        const int bucket_y = month_index / 12;
        const int bucket_mon = (month_index % 12) + 1;
        CivilTime res_ct = orig_ct;
        res_ct.year = bucket_y;
        res_ct.month = bucket_mon;
        if (d.type == ValueType::kDate && name_view == "date_bucket") {
          std::chrono::year_month_day ymd{
              std::chrono::year{res_ct.year},
              std::chrono::month{static_cast<unsigned>(res_ct.month)},
              std::chrono::day{static_cast<unsigned>(res_ct.day)}};
          return Value::DateFromDays(
              std::chrono::sys_days{ymd}.time_since_epoch().count());
        }
        if (is_ts) {
          return Value(FormatCivilTime(res_ct) + "+00");
        }
        return Value(FormatCivilTime(res_ct));
      }

      int64_t step_ns = 0;
      if (is_fractional_second) {
        const double rounded = std::round(sec_amount * 1000000000.0);
        // The upper bound is exclusive: double(INT64_MAX) rounds to 2^63.
        if (!std::isfinite(rounded) || rounded < -0x1p63 || rounded >= 0x1p63) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
        step_ns = static_cast<int64_t>(rounded);
      } else if (unit == "nanosecond" || unit == "nanoseconds") {
        step_ns = amount;
      } else if (unit == "microsecond" || unit == "microseconds") {
        if (__builtin_mul_overflow(amount, 1000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
      } else if (unit == "millisecond" || unit == "milliseconds") {
        if (__builtin_mul_overflow(amount, 1000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
      } else if (unit == "second" || unit == "seconds") {
        if (__builtin_mul_overflow(amount, 1000000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
      } else if (unit == "minute" || unit == "minutes") {
        if (__builtin_mul_overflow(amount, 60000000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
      } else if (unit == "hour" || unit == "hours") {
        if (__builtin_mul_overflow(amount, 3600000000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
      } else if (unit == "day" || unit == "days") {
        if (__builtin_mul_overflow(amount, 86400000000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
        if (!has_origin && amount % 7 == 0) {
          orig_ct.year = 1970;
          orig_ct.month = 1;
          orig_ct.day = 4;  // Sunday
        }
      } else if (unit == "week" || unit == "weeks") {
        if (__builtin_mul_overflow(amount, 604800000000000LL, &step_ns)) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + ": interval width out of range");
        }
        if (!has_origin) {
          orig_ct.year = 1970;
          orig_ct.month = 1;
          orig_ct.day = 4;  // Sunday
        }
      } else {
        return StatusError(
            StatusCode::kInvalidArgument,
            "unsupported interval unit in " + name + ": " + unit);
      }

      if (step_ns == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + ": interval must not be zero");
      }
      platform::Int128 d_ns = CivilTimeToNanos(d_ct);
      if (is_ts && !d_has_tz) {
        ASSIGN_OR_RETURN(int, tz_sec,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &d_ct)));
        d_ns -= static_cast<platform::Int128>(tz_sec) * 1000000000;
      }
      platform::Int128 orig_ns = CivilTimeToNanos(orig_ct);
      if (is_ts && (!has_origin || !orig_has_tz)) {
        ASSIGN_OR_RETURN(int, tz_sec,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &orig_ct)));
        orig_ns -= static_cast<platform::Int128>(tz_sec) * 1000000000;
      }
      platform::Int128 diff_ns = d_ns - orig_ns;
      auto floor_div_128 = [](platform::Int128 a,
                              platform::Int128 b) -> platform::Int128 {
        const platform::Int128 q = a / b;
        return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
      };
      platform::Int128 bucket_ns =
          orig_ns + (floor_div_128(diff_ns, step_ns) * step_ns);
      CivilTime res_ct = NanosToCivilTime(bucket_ns);

      if (d.type == ValueType::kDate && name_view == "date_bucket") {
        std::chrono::year_month_day ymd{
            std::chrono::year{res_ct.year},
            std::chrono::month{static_cast<unsigned>(res_ct.month)},
            std::chrono::day{static_cast<unsigned>(res_ct.day)}};
        return Value::DateFromDays(
            std::chrono::sys_days{ymd}.time_since_epoch().count());
      }
      if (is_ts) {
        return Value(FormatCivilTime(res_ct) + "+00");
      }
      return Value(FormatCivilTime(res_ct));
    }
    return Value();
  }
  if (name_view == "parse_date") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "PARSE_DATE requires 2 arguments");
    }
    if (arguments[0].IsNull() || arguments[1].IsNull()) {
      return Value();
    }
    std::string fmt = raw_str(arguments[0]);
    std::string val = raw_str(arguments[1]);
    for (char c : val) {
      if (c == '\r' || c == '\n' || c == '\0') {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid character in PARSE_DATE: " + val);
      }
    }
    if (fmt.find(' ') == std::string::npos &&
        val.find(' ') != std::string::npos) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unexpected whitespace in PARSE_DATE: " + val);
    }
    for (size_t i = 0; i + 1 < fmt.size(); ++i) {
      if (fmt[i] != '%') {
        continue;
      }
      char spec = fmt[++i];
      if (spec == '%') {
        continue;
      }
      if ((spec == 'E' || spec == 'O') && i + 1 < fmt.size()) {
        ++i;
        while (i + 1 < fmt.size() &&
               (fmt[i] == '*' || (fmt[i] >= '0' && fmt[i] <= '9'))) {
          ++i;
        }
        spec = fmt[i];
      }
      if (spec == 'C' || spec == 'g') {
        return StatusError(StatusCode::kInvalidArgument,
                           "incomplete date format in PARSE_DATE");
      }
      if (spec == 'H' || spec == 'I' || spec == 'k' || spec == 'l' ||
          spec == 'M' || spec == 'S' || spec == 'p' || spec == 'P' ||
          spec == 'R' || spec == 'T' || spec == 'r' || spec == 'X' ||
          spec == 's' || spec == 'z' || spec == 'Z' || spec == 'c' ||
          spec == 'f') {
        return StatusError(StatusCode::kInvalidArgument,
                           "time format element not allowed in PARSE_DATE");
      }
    }
    if (fmt == "%W%y") {
      if (val.size() < 3 || val.size() > 4 ||
          !std::ranges::all_of(val,
                               [](char c) { return c >= '0' && c <= '9'; })) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Failed to parse input string " + Value(std::move(val)).AsString());
      }
      const int w = (10 * (val[0] - '0')) + (val[1] - '0');
      const int y = val.size() == 3 ? val[2] - '0'
                                    : (10 * (val[2] - '0')) + (val[3] - '0');
      if (w > 53) {
        return StatusError(StatusCode::kIsInfinity,
                           "week out of range in PARSE_DATE: " + val);
      }
      int full_year = y < 69 ? 2000 + y : 1900 + y;
      std::chrono::year_month_day jan1{std::chrono::year{full_year},
                                       std::chrono::month{1},
                                       std::chrono::day{1}};
      std::chrono::sys_days jan1_days{jan1};
      std::chrono::weekday wd{jan1_days};
      int jan1_wd =
          static_cast<int>(wd.iso_encoding());  // 1=Monday .. 7=Sunday
      int days_to_first_monday = (jan1_wd == 1) ? 0 : (8 - jan1_wd);
      std::chrono::sys_days target_days =
          jan1_days + std::chrono::days{days_to_first_monday + ((w - 1) * 7)};
      return Value::DateFromDays(target_days.time_since_epoch().count());
    }
    struct tm tm = {};
    tm.tm_year = 70;
    tm.tm_mday = 1;
    const char* res =
        ParseTimeWithUtcEpoch(val.c_str(), fmt.c_str(), &tm, nullptr);
    if (res == nullptr || *res != '\0') {
      return StatusError(StatusCode::kInvalidArgument,
                         "failed to parse date: " + val);
    }
    std::array<char, 32> buf{};
    (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d", tm.tm_year + 1900,
                   tm.tm_mon + 1, tm.tm_mday);
    return Value::TryDate(std::string(buf.data()));
  }
  if (name_view == "last_day") {
    if (arguments.empty() || arguments.size() > 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "LAST_DAY takes 1 or 2 arguments");
    }
    if (arguments[0].IsNull() ||
        (arguments.size() == 2 && arguments[1].IsNull())) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(arguments[0])));
    std::string part = "month";
    if (arguments.size() == 2) {
      part = to_lower(raw_str(arguments[1]));
    }
    using std::chrono::day;
    using std::chrono::month;
    using std::chrono::month_day_last;
    using std::chrono::sys_days;
    using std::chrono::year;
    using std::chrono::year_month_day;
    using std::chrono::year_month_day_last;

    year_month_day ymd{sys_days{std::chrono::days{days}}};
    int y = int(ymd.year());
    unsigned m = unsigned(ymd.month());

    if (part == "year" || part == "years") {
      year_month_day last_ymd{year{y}, month{12}, day{31}};
      return Value::DateFromDays(sys_days{last_ymd}.time_since_epoch().count());
    }
    if (part == "month" || part == "months") {
      year_month_day last_ymd{
          year_month_day_last{year{y}, month_day_last{month{m}}}};
      return Value::DateFromDays(sys_days{last_ymd}.time_since_epoch().count());
    }
    if (part == "quarter" || part == "quarters") {
      unsigned q_last_month = ((m - 1) / 3 + 1) * 3;
      year_month_day last_ymd{
          year_month_day_last{year{y}, month_day_last{month{q_last_month}}}};
      return Value::DateFromDays(sys_days{last_ymd}.time_since_epoch().count());
    }
    if (part == "week" || part == "weeks" || part == "isoweek" ||
        part.starts_with("week(")) {
      int last_day_iso = -1;
      if (part == "week" || part == "weeks" || part == "week(sunday)") {
        last_day_iso = 6;
      } else if (part == "week(monday)" || part == "isoweek") {
        last_day_iso = 7;
      } else if (part == "week(tuesday)") {
        last_day_iso = 1;
      } else if (part == "week(wednesday)") {
        last_day_iso = 2;
      } else if (part == "week(thursday)") {
        last_day_iso = 3;
      } else if (part == "week(friday)") {
        last_day_iso = 4;
      } else if (part == "week(saturday)") {
        last_day_iso = 5;
      }
      if (last_day_iso >= 0) {
        std::chrono::sys_days cur_days{std::chrono::days{days}};
        int cur_iso =
            static_cast<int>(std::chrono::weekday{cur_days}.iso_encoding());
        int add_days = (last_day_iso >= cur_iso) ? (last_day_iso - cur_iso)
                                                 : (7 + last_day_iso - cur_iso);
        return Value::DateFromDays(days + add_days);
      }
    }
    if (part == "isoyear") {
      year_month_day dec31{year{y}, month{12}, day{31}};
      sys_days dec31_days{dec31};
      int iso_wd =
          static_cast<int>(std::chrono::weekday{dec31_days}.iso_encoding());
      int days_to_sun =
          (iso_wd == 7) ? 0 : ((iso_wd >= 4) ? (7 - iso_wd) : -(iso_wd));
      return Value::DateFromDays((dec31_days + std::chrono::days{days_to_sun})
                                     .time_since_epoch()
                                     .count());
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "unsupported LAST_DAY date_part " + part);
  }
  if (name_view == "week" && arguments.size() == 1) {
    if (arguments[0].IsNull()) {
      return Value();  // NULL propagates, like every other date function here
    }
    return Value("week(" + to_lower(raw_str(arguments[0])) + ")");
  }
  if (name_view == "add_months") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ADD_MONTHS requires 2 arguments");
    }
    if (arguments[0].IsNull() || arguments[1].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(arguments[0])));
    int64_t n = 0;
    if (arguments[1].type == ValueType::kInt64) {
      n = arguments[1].value.int_value;
    } else {
      ASSIGN_OR_RETURN(int64_t, parsed_n,
                       ParseI64Strict(raw_str(arguments[1])));
      n = parsed_n;
    }
    using std::chrono::day;
    using std::chrono::month;
    using std::chrono::month_day_last;
    using std::chrono::sys_days;
    using std::chrono::year;
    using std::chrono::year_month_day;
    using std::chrono::year_month_day_last;

    year_month_day ymd{sys_days{std::chrono::days{days}}};
    year_month_day_last last_of_orig_month{ymd.year(),
                                           month_day_last{ymd.month()}};
    bool is_last_day_of_month = (ymd.day() == last_of_orig_month.day());

    const auto floor_div = [](int64_t a, int64_t b) -> int64_t {
      const int64_t q = a / b;
      return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
    };
    int64_t total_m = (static_cast<int64_t>(int(ymd.year())) * 12) +
                      unsigned(ymd.month()) - 1 + n;
    // Check the year while it is still int64_t: narrowing first could wrap a
    // huge month offset into the accepted [1, 9999] range.
    const int64_t target_y_64 = floor_div(total_m, 12);
    if (target_y_64 < 1 || target_y_64 > 9999) {
      return StatusError(StatusCode::kIsInfinity, "DATE value out of range");
    }
    const int target_y = static_cast<int>(target_y_64);
    int target_m =
        static_cast<int>(total_m - (static_cast<int64_t>(target_y) * 12) + 1);

    year_month_day_last last_of_target{
        year{target_y}, month_day_last{month{static_cast<unsigned>(target_m)}}};
    unsigned target_day = unsigned(ymd.day());
    if (is_last_day_of_month || target_day > unsigned(last_of_target.day())) {
      target_day = unsigned(last_of_target.day());
    }
    year_month_day target_ymd{year{target_y},
                              month{static_cast<unsigned>(target_m)},
                              day{target_day}};
    int64_t res_days = sys_days{target_ymd}.time_since_epoch().count();
    if (res_days < -719162 || res_days > 2932896) {
      return StatusError(StatusCode::kIsInfinity, "DATE value out of range");
    }

    if (arguments[0].type == ValueType::kDate) {
      return Value::DateFromDays(res_days);
    }
    std::string s0 = raw_str(arguments[0]);
    if (s0.size() > 10) {
      return Value(FormatDateDays(res_days) + s0.substr(10));
    }
    return Value::DateFromDays(res_days);
  }
  if (name_view == "next_day") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NEXT_DAY requires 2 arguments");
    }
    if (arguments[0].IsNull() || arguments[1].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(arguments[0])));
    std::string target_day_str = to_lower(raw_str(arguments[1]));
    int target_iso = 0;
    static const std::unordered_map<std::string, int> kWeekdays = {
        {"monday", 1}, {"tuesday", 2},  {"wednesday", 3}, {"thursday", 4},
        {"friday", 5}, {"saturday", 6}, {"sunday", 7},    {"mon", 1},
        {"tue", 2},    {"wed", 3},      {"thu", 4},       {"fri", 5},
        {"sat", 6},    {"sun", 7}};
    const auto wd = kWeekdays.find(target_day_str);
    if (wd != kWeekdays.end()) {
      target_iso = wd->second;
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid day name in NEXT_DAY: " + target_day_str);
    }

    std::chrono::sys_days cur_days{std::chrono::days{days}};
    int cur_iso =
        static_cast<int>(std::chrono::weekday{cur_days}.iso_encoding());
    int diff = target_iso - cur_iso;
    int add_days = (diff > 0) ? diff : (diff + 7);
    int64_t res_days = days + add_days;
    if (res_days < -719162 || res_days > 2932896) {
      return StatusError(StatusCode::kIsInfinity, "DATE value out of range");
    }

    return Value::DateFromDays(res_days);
  }
  if (name_view == "months_between") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "MONTHS_BETWEEN requires 2 arguments");
    }
    if (arguments[0].IsNull() || arguments[1].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, days1, (parse_date_val(arguments[0])));
    ASSIGN_OR_RETURN(int64_t, days2, (parse_date_val(arguments[1])));
    using std::chrono::month_day_last;
    using std::chrono::sys_days;
    using std::chrono::year_month_day;
    using std::chrono::year_month_day_last;

    year_month_day ymd1{sys_days{std::chrono::days{days1}}};
    year_month_day ymd2{sys_days{std::chrono::days{days2}}};
    year_month_day_last last1{ymd1.year(), month_day_last{ymd1.month()}};
    year_month_day_last last2{ymd2.year(), month_day_last{ymd2.month()}};

    int y1 = int(ymd1.year()), y2 = int(ymd2.year());
    // year_month_day built from sys_days always yields month in [1,12] and
    // day in [1,31], so these narrowing casts are value-preserving.
    int m1 = static_cast<int>(unsigned(ymd1.month()));
    int m2 = static_cast<int>(unsigned(ymd2.month()));
    int d1 = static_cast<int>(unsigned(ymd1.day()));
    int d2 = static_cast<int>(unsigned(ymd2.day()));

    auto full_months = static_cast<double>(((y1 - y2) * 12) + (m1 - m2));

    bool is_last1 = (std::cmp_equal(d1, unsigned(last1.day())));
    bool is_last2 = (std::cmp_equal(d2, unsigned(last2.day())));

    if ((d1 == d2) || (is_last1 && is_last2)) {
      return Value(full_months);
    }

    std::string s1 = raw_str(arguments[0]);
    std::string s2 = raw_str(arguments[1]);
    double time_frac1 = 0.0;
    double time_frac2 = 0.0;
    int h1 = 0;
    int min1 = 0;
    int s1_sec = 0;
    if (s1.size() > 11 &&
        sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
            s1.c_str() + 11, "%d:%d:%d", &h1, &min1, &s1_sec) >= 2) {
      time_frac1 = (h1 * 3600 + min1 * 60 + s1_sec) / 86400.0;
    }
    int h2 = 0;
    int min2 = 0;
    int s2_sec = 0;
    if (s2.size() > 11 &&
        sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
            s2.c_str() + 11, "%d:%d:%d", &h2, &min2, &s2_sec) >= 2) {
      time_frac2 = (h2 * 3600 + min2 * 60 + s2_sec) / 86400.0;
    }

    double day_diff = (d1 + time_frac1) - (d2 + time_frac2);
    return Value(full_months + (day_diff / 31.0));
  }

  auto utf8_offsets = [](std::string_view s) -> std::vector<size_t> {
    std::vector<size_t> offsets;
    offsets.reserve(s.size() + 1);
    for (size_t i = 0; i < s.size(); ++i) {
      const auto c = static_cast<unsigned char>(s[i]);
      if ((c & 0xC0) != 0x80) {
        // Every non-continuation byte starts a character, matching
        // LENGTH/CHAR_LENGTH even for truncated/malformed UTF-8 sequences.
        offsets.push_back(i);
      }
    }
    offsets.push_back(s.size());
    return offsets;
  };

  if (name_view == "translate") {
    if (arguments.size() != 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TRANSLATE requires 3 arguments");
    }
    if (arguments[0].IsNull() || arguments[1].IsNull() ||
        arguments[2].IsNull()) {
      return Value();
    }
    const StringArgView text(arguments[0]);
    const StringArgView src(arguments[1]);
    const StringArgView dst(arguments[2]);
    // P630: src/dst are constant across the rows of a batch, so decompose
    // them once and let the row loop probe a string_view table (ReplaceStr's
    // hoisted-pattern design) instead of rebuilding code-point vectors and
    // per-character std::string keys per row.
    struct TranslatePlan {
      std::string src;  // backing storage for the lookup keys
      std::string dst;  // backing storage for the replacement views
      std::vector<std::string_view> dst_chars;
      std::unordered_map<std::string_view, size_t> lookup;
      bool valid{false};  // false before the first build and after a
                          // duplicate-source error (which must re-raise)
    };
    static thread_local TranslatePlan plan;
    if (!plan.valid || plan.src != src.view || plan.dst != dst.view) {
      plan = TranslatePlan{};
      plan.src = std::string(src.view);
      plan.dst = std::string(dst.view);
      const auto src_offsets = utf8_offsets(plan.src);
      const auto dst_offsets = utf8_offsets(plan.dst);
      const size_t src_len = src_offsets.size() - 1;
      const size_t dst_len = dst_offsets.size() - 1;
      plan.dst_chars.reserve(dst_len);
      for (size_t i = 0; i < dst_len; ++i) {
        plan.dst_chars.emplace_back(plan.dst.data() + dst_offsets[i],
                                    dst_offsets[i + 1] - dst_offsets[i]);
      }
      plan.lookup.reserve(src_len);
      for (size_t i = 0; i < src_len; ++i) {
        const std::string_view source_char{plan.src.data() + src_offsets[i],
                                           src_offsets[i + 1] - src_offsets[i]};
        if (!plan.lookup.emplace(source_char, i).second) {
          // Leave `valid` false so the next row re-checks (and re-raises)
          // exactly like the per-row implementation did.
          return StatusError(StatusCode::kInvalidArgument,
                             "TRANSLATE source contains duplicate characters");
        }
      }
      plan.valid = true;
    }

    // Single monotonic walk of the row text with the same boundary rules as
    // utf8_offsets (orphan continuation bytes are dropped at the head and
    // fold into the preceding character elsewhere -- no separate vector).
    std::string res;
    res.reserve(text.view.size());
    size_t char_begin = 0;
    bool have_char = false;
    auto append_char = [&](size_t end) {
      if (!have_char) {
        return;
      }
      const std::string_view ch{text.view.data() + char_begin,
                                end - char_begin};
      const auto found = plan.lookup.find(ch);
      if (found == plan.lookup.end()) {
        res.append(ch);
      } else if (found->second < plan.dst_chars.size()) {
        res.append(plan.dst_chars[found->second]);
      }
    };
    for (size_t p = 0; p <= text.view.size();) {
      const bool at_end = p == text.view.size();
      const auto c = at_end ? 0U : static_cast<unsigned char>(text.view[p]);
      if (!at_end && (c & 0xC0U) == 0x80U) {
        p += 1;
        continue;  // orphan continuation byte: extends the pending character
      }
      append_char(p);
      if (at_end) {
        break;
      }
      char_begin = p;
      have_char = true;
      p += 1;
    }
    return Value(std::move(res));
  }

  // The JSON document family (JSON_TYPE/KEYS/ARRAY_LENGTH/SET/INSERT/REPLACE/
  // REMOVE/ARRAY/OBJECT, LAX_* coercions): one shared implementation with the
  // AST evaluator and the constant-fold rewrite, via expression/json_doc.hpp.
  if (json_doc::family::IsJsonFamilyFunction(name)) {
    return json_doc::family::Evaluate(name, arguments);
  }

  if (name_view == "justify_hours") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "JUSTIFY_HOURS requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     IntervalValue::TryParse(raw_str(arguments[0])));
    ASSIGN_OR_RETURN(IntervalValue, justified, iv.TryJustifyHours());
    ASSIGN_OR_RETURN(std::string, text, justified.TryToString());
    return Value(std::move(text)).WithInterval();
  }

  if (name_view == "justify_days") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "JUSTIFY_DAYS requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     IntervalValue::TryParse(raw_str(arguments[0])));
    ASSIGN_OR_RETURN(IntervalValue, justified, iv.TryJustifyDays());
    ASSIGN_OR_RETURN(std::string, text, justified.TryToString());
    return Value(std::move(text)).WithInterval();
  }

  if (name_view == "justify_interval") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "JUSTIFY_INTERVAL requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(IntervalValue, iv,
                     IntervalValue::TryParse(raw_str(arguments[0])));
    ASSIGN_OR_RETURN(IntervalValue, justified, iv.TryJustifyInterval());
    ASSIGN_OR_RETURN(std::string, text, justified.TryToString());
    return Value(std::move(text)).WithInterval();
  }

  if (name_view == "array_length") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_LENGTH requires 1 argument");
    }
    const Value& array = arguments[0];
    if (array.IsNull()) {
      return Value();
    }
    if (!array.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_LENGTH requires an array");
    }
    return Value(static_cast<int64_t>(array.ArrayElements().size()));
  }

  // the convention checked by the caller's bounds.
  if (name_view == "offset" || name_view == "ordinal") {
    if (arguments.size() != 1 || arguments[0].IsNull()) {
      return Value();
    }
    const Value& index = arguments[0];
    if (index.type == ValueType::kInt64) {
      return index;
    }
    if (index.type == ValueType::kDouble) {
      return Value(SaturatingDoubleToInt64(index.value.double_value));
    }
    // Reading double_value of a VARCHAR/DATE/ARRAY cell type-puns the union.
    return StatusError(StatusCode::kInvalidArgument,
                       std::string(name_view) + " requires an INT64 index");
  }

  if (name_view == "hll_count.extract") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HLL_COUNT.EXTRACT requires 1 argument");
    }
    const Value& sketch = arguments[0];
    if (sketch.IsNull()) {
      return Value(
          int64_t{0});  // GoogleSQL defines a NULL sketch's estimate as zero.
    }
    int typecode = 0;
    int64_t precision = 0;
    std::vector<std::string> entries;
    if (!DecodeSketch(SketchBytesOf(sketch), &typecode, &precision, &entries)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Invalid sketch in HLL_COUNT.EXTRACT");
    }
    return Value(static_cast<int64_t>(entries.size()));
  }

  if (name.starts_with("kll_quantiles.extract_")) {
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
      // Reading int_value of a DOUBLE/VARCHAR cell type-puns the union.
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

  if (name_view == "array_concat") {
    if (arguments.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_CONCAT requires at least 1 argument");
    }
    auto canonical_elem_type = [](std::string_view type) -> std::string {
      std::string upper(type);
      for (char& c : upper) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
      }
      const size_t paren = upper.find('(');
      const std::string_view bare =
          paren == std::string_view::npos
              ? std::string_view(upper)
              : std::string_view(upper).substr(0, paren);
      if (bare == "DOUBLE" || bare == "FLOAT" || bare == "FLOAT32" ||
          bare == "FLOAT64" || bare == "REAL") {
        return "FLOAT64";
      }
      if (bare == "BIGINT" || bare == "INT64" || bare == "INT" ||
          bare == "INTEGER" || bare == "INT32" || bare == "INT16" ||
          bare == "SMALLINT" || bare == "INT8" || bare == "TINYINT") {
        return "INT64";
      }
      if (bare == "VARCHAR" || bare == "TEXT" || bare == "CHAR" ||
          bare == "STRING") {
        return "STRING";
      }
      if (bare == "BOOLEAN" || bare == "BOOL") {
        return "BOOL";
      }
      return upper;
    };
    auto infer_from_elements =
        [](const std::vector<Value>& elems) -> std::string {
      for (const Value& el : elems) {
        if (el.IsNull()) {
          continue;
        }
        switch (el.type) {
          case ValueType::kInt64:
            return el.IsUnsigned() ? "UINT64" : "INT64";
          case ValueType::kDouble:
            return "FLOAT64";
          case ValueType::kNumeric:
            return "NUMERIC";
          case ValueType::kVarChar:
            return el.IsInterval() ? "INTERVAL" : "STRING";
          case ValueType::kDate:
            return "DATE";
          case ValueType::kArray:
            return "ARRAY<" + el.ArrayElementSqlType() + ">";
          default:
            return "";
        }
      }
      return "";
    };
    std::vector<Value> merged;
    merged.reserve(arguments.size());
    std::string element_type;
    std::string canonical_type;
    bool has_non_empty_type = false;
    for (const Value& arr : arguments) {
      if (arr.IsNull()) {
        return Value();
      }
      if (!arr.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_CONCAT requires ARRAY arguments");
      }
      const auto& elements = arr.ArrayElements();
      std::string arr_type = arr.ArrayElementSqlType();
      if (arr_type.empty() && !elements.empty()) {
        arr_type = infer_from_elements(elements);
      }
      if (!elements.empty()) {
        if (!arr_type.empty()) {
          std::string arr_canon = canonical_elem_type(arr_type);
          if (!has_non_empty_type) {
            element_type = arr_type;
            canonical_type = std::move(arr_canon);
            has_non_empty_type = true;
          } else if (canonical_type != arr_canon) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "ARRAY_CONCAT arguments must have matching element types");
          }
        }
      } else if (!has_non_empty_type && element_type.empty() &&
                 !arr_type.empty()) {
        element_type = arr_type;
      }
      merged.insert(merged.end(), elements.begin(), elements.end());
    }
    return Value::Array(std::move(merged), std::move(element_type));
  }

  if (name_view == "array_first" || name_view == "array_last") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires 1 argument");
    }
    const Value& arr = arguments[0];
    if (arr.IsNull()) {
      return Value();
    }
    if (!arr.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires an array");
    }
    const auto& elements = arr.ArrayElements();
    if (elements.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         name_view == "array_first"
                             ? "ARRAY_FIRST cannot get the first element "
                               "of an empty array"
                             : "ARRAY_LAST cannot get the last element of "
                               "an empty array");
    }
    return name_view == "array_first" ? elements.front() : elements.back();
  }

  if (name_view == "array_slice") {
    // ARRAY_SLICE(arr, offset[, size]): 1-based ORDINAL-style bounds; a
    // negative offset counts from the end. Out-of-range clamps to [].
    if (arguments.size() < 2 || arguments.size() > 3) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_SLICE requires 2 or 3 arguments");
    }
    const Value& arr = arguments[0];
    if (arr.IsNull()) {
      return Value();
    }
    if (!arr.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_SLICE requires an array");
    }
    if (arguments[1].IsNull() ||
        (arguments.size() == 3 && arguments[2].IsNull())) {
      return Value();
    }
    for (size_t i = 1; i < arguments.size(); ++i) {
      if (arguments[i].type != ValueType::kInt64 || arguments[i].IsUnsigned()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_SLICE bounds require INT64");
      }
    }
    const auto& elements = arr.ArrayElements();
    const auto n = static_cast<int64_t>(elements.size());
    int64_t offset = arguments[1].value.int_value;
    int64_t size = arguments.size() == 3 ? arguments[2].value.int_value : n;
    if (size <= 0 || n == 0) {
      return Value::Array({}, arr.ArrayElementSqlType());
    }
    if (offset == 0) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_SLICE offset must be non-zero (1-based)");
    }
    int64_t begin = offset > 0 ? offset - 1 : n + offset;
    const platform::Int128 wide_end =
        static_cast<platform::Int128>(begin) + size;
    int64_t end = static_cast<int64_t>(std::min<platform::Int128>(wide_end, n));
    begin = std::max<int64_t>(begin, 0);
    end = std::min<int64_t>(end, n);
    std::vector<Value> picked;
    picked.reserve(static_cast<size_t>(std::max<int64_t>(0, end - begin)));
    for (int64_t i = begin; i < end; ++i) {
      picked.push_back(elements[static_cast<size_t>(i)]);
    }
    return Value::Array(std::move(picked), arr.ArrayElementSqlType());
  }

  if (name_view == "array_is_distinct") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_IS_DISTINCT requires 1 argument");
    }
    const Value& arr = arguments[0];
    if (arr.IsNull()) {
      return Value();
    }
    if (!arr.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_IS_DISTINCT requires an array");
    }
    const auto& elements = arr.ArrayElements();
    auto same = [](const Value& a, const Value& b) -> StatusOr<bool> {
      if (a.IsNull() && b.IsNull()) {
        return true;
      }
      if (a.IsNull() || b.IsNull()) {
        return false;
      }
      // ARRAY equality (Value::EqualsSlow) folds every NaN into one peer
      // while TryBinary's IEEE '=' does not; match the array-equality
      // reading so [NaN, NaN] is not reported distinct.
      if (a.type == ValueType::kDouble && b.type == ValueType::kDouble &&
          std::isnan(a.value.double_value) &&
          std::isnan(b.value.double_value)) {
        return true;
      }
      ASSIGN_OR_RETURN(Value, cmp, TryBinary(BinaryOperation::kEquals, a, b));
      return cmp.Truthy();
    };
    for (size_t i = 0; i < elements.size(); ++i) {
      for (size_t j = i + 1; j < elements.size(); ++j) {
        ASSIGN_OR_RETURN(bool, is_same, same(elements[i], elements[j]));
        if (is_same) {
          return Value(int64_t{0});
        }
      }
    }
    return Value(int64_t{1});
  }
  if (name_view == "array_includes" || name_view == "array_includes_any" ||
      name_view == "array_includes_all") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires 2 arguments");
    }
    const Value& input = arguments[0];
    const Value& target = arguments[1];
    // GoogleSQL: a NULL array or NULL target yields NULL.
    if (input.IsNull() || target.IsNull()) {
      return Value();
    }
    if (!input.IsArray() ||
        (name_view != "array_includes" && !target.IsArray())) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires ARRAY arguments");
    }
    auto equals = [](const Value& left, const Value& right) -> StatusOr<bool> {
      ASSIGN_OR_RETURN(Value, cmp,
                       TryBinary(BinaryOperation::kEquals, left, right));
      return cmp.Truthy();
    };
    const auto& haystack = input.ArrayElements();
    bool matched = false;
    if (name_view == "array_includes") {
      matched = false;
      for (const Value& element : haystack) {
        if (!element.IsNull()) {
          ASSIGN_OR_RETURN(bool, eq, equals(element, target));
          if (eq) {
            matched = true;
            break;
          }
        }
      }
    } else {
      const auto& targets = target.ArrayElements();
      matched = name_view != "array_includes_any";
      for (const Value& wanted : targets) {
        if (wanted.IsNull()) {
          // NULL target elements match nothing: ANY cannot use them and ALL
          // fails outright.
          if (name_view == "array_includes_all") {
            matched = false;
          }
          continue;
        }
        bool found = false;
        for (const Value& element : haystack) {
          if (!element.IsNull()) {
            ASSIGN_OR_RETURN(bool, eq, equals(element, wanted));
            if (eq) {
              found = true;
              break;
            }
          }
        }
        if (name_view == "array_includes_any") {
          if (found) {
            matched = true;
            break;
          }
        } else if (!found) {
          matched = false;
          break;
        }
      }
    }
    return Value(matched);
  }
  if (name_view == "generate_uuid") {
    if (!arguments.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "GENERATE_UUID requires no arguments");
    }
    static thread_local std::mt19937_64 rng(
        std::random_device{}() ^
        static_cast<uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count()));
    const uint64_t r1 = rng();
    const uint64_t r2 = rng();
    std::string uuid;
    uuid.reserve(36);
    auto append_hex = [&uuid](uint64_t value, int nibbles) {
      static constexpr std::string_view kDigits = "0123456789abcdef";
      for (int i = nibbles - 1; i >= 0; --i) {
        uuid.push_back(kDigits[(value >> (4 * i)) & 0xF]);
      }
    };
    append_hex(r1 >> 32, 8);
    uuid.push_back('-');
    append_hex((r1 >> 16) & 0xFFFF, 4);
    uuid.push_back('-');
    uuid.push_back('4');  // RFC 4122 version 4 (random)
    append_hex(r1 & 0x0FFF, 3);
    uuid.push_back('-');
    append_hex(0x8 + (r2 >> 62), 1);  // variant 10xx
    append_hex((r2 >> 46) & 0x3FFF, 3);
    uuid.push_back('-');
    append_hex(r2 & 0xFFFFFFFFFFFFULL, 12);
    return Value(std::move(uuid));
  }
  if (name_view == "to_hex") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TO_HEX requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    return Value(digest::ToHex(raw_str(arguments[0])));
  }

  if (name_view == "to_base64") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TO_BASE64 requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const std::string input = raw_str(arguments[0]);
    std::string out;
    out.reserve((input.size() + 2) / 3 * 4);
    size_t i = 0;
    while (i + 3 <= input.size()) {
      const auto triple = static_cast<uint32_t>(
          (static_cast<unsigned char>(input[i]) << 16) |
          (static_cast<unsigned char>(input[i + 1]) << 8) |
          static_cast<unsigned char>(input[i + 2]));
      out.push_back(kAlphabet[(triple >> 18) & 0x3F]);
      out.push_back(kAlphabet[(triple >> 12) & 0x3F]);
      out.push_back(kAlphabet[(triple >> 6) & 0x3F]);
      out.push_back(kAlphabet[triple & 0x3F]);
      i += 3;
    }
    const size_t remainder = input.size() - i;
    if (remainder == 1) {
      const auto byte =
          static_cast<uint32_t>(static_cast<unsigned char>(input[i]));
      out.push_back(kAlphabet[(byte >> 2) & 0x3F]);
      out.push_back(kAlphabet[(byte & 0x03) << 4]);
      out += "==";
    } else if (remainder == 2) {
      const auto pair =
          static_cast<uint32_t>((static_cast<unsigned char>(input[i]) << 8) |
                                static_cast<unsigned char>(input[i + 1]));
      out.push_back(kAlphabet[(pair >> 10) & 0x3F]);
      out.push_back(kAlphabet[(pair >> 4) & 0x3F]);
      out.push_back(kAlphabet[(pair & 0x0F) << 2]);
      out.push_back('=');
    }
    return Value(std::move(out));
  }

  if (name_view == "from_base64") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FROM_BASE64 requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    const std::string input = raw_str(arguments[0]);
    auto value_of = [](char c) -> int {
      if (c >= 'A' && c <= 'Z') {
        return c - 'A';
      }
      if (c >= 'a' && c <= 'z') {
        return c - 'a' + 26;
      }
      if (c >= '0' && c <= '9') {
        return c - '0' + 52;
      }
      if (c == '+') {
        return 62;
      }
      if (c == '/') {
        return 63;
      }
      return -1;
    };
    std::string out;
    out.reserve(input.size() / 4 * 3);
    uint32_t buffer = 0;
    int bits = 0;
    size_t data_chars = 0;
    size_t pad_chars = 0;
    for (const char c : input) {
      if (std::isspace(static_cast<unsigned char>(c)) != 0) {
        continue;
      }
      if (c == '=') {
        ++pad_chars;
        if (pad_chars > 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FROM_BASE64: invalid padding");
        }
        continue;
      }
      if (pad_chars > 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE64: invalid character after padding");
      }
      const int decoded = value_of(c);
      if (decoded < 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE64: invalid character in input");
      }
      ++data_chars;
      buffer = (buffer << 6) | static_cast<uint32_t>(decoded);
      bits += 6;
      if (bits >= 8) {
        bits -= 8;
        out.push_back(static_cast<char>((buffer >> bits) & 0xFF));
      }
    }
    if (pad_chars > 0 && ((data_chars + pad_chars) % 4 != 0)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FROM_BASE64: invalid padding");
    }
    return Value::Bytes(std::move(out));
  }

  // T2239 / T2240: RFC 4648 base32 pair, mirroring the base64 arms'
  // leniency (whitespace skipped, padding ends the payload, lowercase
  // accepted) so FROM_/TO_ round-trip for any encoding we accept.
  if (name_view == "to_base32") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TO_BASE32 requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    static constexpr std::array<size_t, 5> kPadChars = {0, 6, 4, 3, 1};
    const std::string input = raw_str(arguments[0]);
    std::string out;
    out.reserve((input.size() + 4) / 5 * 8);
    uint64_t buffer = 0;
    int bits = 0;
    for (const char c : input) {
      buffer = (buffer << 8) | static_cast<unsigned char>(c);
      bits += 8;
      while (bits >= 5) {
        bits -= 5;
        out.push_back(kAlphabet[(buffer >> bits) & 0x1F]);
      }
    }
    if (bits > 0) {
      out.push_back(kAlphabet[(buffer << (5 - bits)) & 0x1F]);
    }
    out.append(kPadChars[input.size() % 5], '=');
    return Value(std::move(out));
  }

  if (name_view == "from_base32") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FROM_BASE32 requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    const std::string input = raw_str(arguments[0]);
    auto value_of = [](char c) -> int {
      if (c >= 'A' && c <= 'Z') {
        return c - 'A';
      }
      if (c >= 'a' && c <= 'z') {
        return c - 'a';
      }
      if (c >= '2' && c <= '7') {
        return c - '2' + 26;
      }
      return -1;
    };
    std::string out;
    out.reserve(input.size() / 8 * 5);
    uint32_t buffer = 0;
    int bits = 0;
    for (const char c : input) {
      if (std::isspace(static_cast<unsigned char>(c)) != 0) {
        continue;
      }
      if (c == '=') {
        break;
      }
      const int decoded = value_of(c);
      if (decoded < 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE32: invalid character in input");
      }
      buffer = (buffer << 5) | static_cast<uint32_t>(decoded);
      bits += 5;
      if (bits >= 8) {
        bits -= 8;
        out.push_back(static_cast<char>((buffer >> bits) & 0xFF));
      }
    }
    return Value::Bytes(std::move(out));
  }

  if (name_view == "from_hex") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FROM_HEX requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    std::string text = raw_str(arguments[0]);
    std::string out;
    out.reserve(text.size() / 2);
    auto nibble = [](char c) -> int {
      if (c >= '0' && c <= '9') {
        return c - '0';
      }
      if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
      }
      if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
      }
      return -1;
    };
    auto invalid_hex_error = [&](size_t bad_offset) {
      constexpr size_t kMaxPreview = 64;
      const std::string preview = text.size() > kMaxPreview
                                      ? (text.substr(0, kMaxPreview) + "...")
                                      : text;
      return StatusError(StatusCode::kInvalidArgument,
                         "FROM_HEX: invalid hex character at offset " +
                             std::to_string(bad_offset) + " in '" + preview +
                             "'");
    };
    size_t i = 0;
    if (text.size() % 2 != 0) {
      const int high = nibble(text[0]);
      if (high < 0) {
        return invalid_hex_error(0);
      }
      out.push_back(static_cast<char>(high));
      i = 1;
    }
    for (; i + 1 < text.size(); i += 2) {
      const int hi = nibble(text[i]);
      const int lo = nibble(text[i + 1]);
      if (hi < 0) {
        return invalid_hex_error(i);
      }
      if (lo < 0) {
        return invalid_hex_error(i + 1);
      }
      out.push_back(static_cast<char>((hi * 16) + lo));
    }
    return Value::Bytes(std::move(out));
  }
  if (name_view == "bit_cast_to_int64" || name_view == "bit_cast_to_uint64") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    const Value& input = arguments[0];
    uint64_t bits = 0;
    if (input.type == ValueType::kInt64) {
      bits = static_cast<uint64_t>(input.value.int_value);
    } else if (input.type == ValueType::kDouble) {
      std::memcpy(&bits, &input.value.double_value, sizeof(bits));
    } else if (input.type == ValueType::kVarChar) {
      // BYTES payloads carry little-endian 64-bit patterns.
      const std::string bytes = raw_str(input);
      if (bytes.size() > 8) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BIT_CAST requires at most 8 bytes");
      }
      for (size_t i = 0; i < bytes.size(); ++i) {
        bits |= static_cast<uint64_t>(static_cast<unsigned char>(bytes[i]))
                << (8 * i);
      }
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported BIT_CAST input type");
    }
    if (name_view == "bit_cast_to_int64") {
      return Value(static_cast<int64_t>(bits));
    }
    // UINT64 is exactly representable through the Value unsigned tag
    // (collation_ == 3): keep the full 64-bit pattern so values >= 2^63
    // stay precise and order above every signed INT64 instead of widening
    // to double.
    return Value(static_cast<int64_t>(bits)).WithUnsigned();
  }

  if (name_view == "array_reverse") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_REVERSE requires 1 argument");
    }
    const Value& array = arguments[0];
    if (array.IsNull()) {
      return Value();
    }
    if (!array.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY_REVERSE requires an ARRAY argument");
    }
    std::vector<Value> reversed(array.ArrayElements().rbegin(),
                                array.ArrayElements().rend());
    return Value::Array(std::move(reversed), array.ArrayElementSqlType());
  }

  if (name_view == "euclidean_distance") {
    if (arguments.size() != 2) {
      return StatusError(StatusCode::kInvalidArgument,
                         "EUCLIDEAN_DISTANCE requires 2 arguments");
    }
    const Value& left = arguments[0];
    const Value& right = arguments[1];
    if (left.IsNull() || right.IsNull()) {
      return Value();
    }
    if (!left.IsArray() || !right.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "EUCLIDEAN_DISTANCE requires ARRAY arguments");
    }
    const auto& a = left.ArrayElements();
    const auto& b = right.ArrayElements();
    if (a.size() != b.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "EUCLIDEAN_DISTANCE arrays must have equal sizes");
    }
    auto coordinate = [](const Value& v) -> StatusOr<double> {
      if (v.IsNull()) {
        return 0.0;
      }
      if (v.type == ValueType::kDouble) {
        return v.value.double_value;
      }
      if (v.type == ValueType::kInt64) {
        return v.IsUnsigned() ? static_cast<double>(
                                    static_cast<uint64_t>(v.value.int_value))
                              : static_cast<double>(v.value.int_value);
      }
      // ARRAY<STRUCT<key, value>> elements stay JSON-encoded: the distance
      // runs over the numeric payload (last member); the leading member is
      // only the pair key.
      if (v.type == ValueType::kStruct) {
        const auto& sfields = v.StructFields();
        if (!sfields.empty()) {
          const Value& payload = sfields.back().second;
          if (payload.IsNull()) {
            return 0.0;
          }
          if (payload.type == ValueType::kDouble) {
            return payload.value.double_value;
          }
          if (payload.type == ValueType::kInt64) {
            return payload.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(payload.value.int_value))
                       : static_cast<double>(payload.value.int_value);
          }
        }
      }
      if (v.type == ValueType::kVarChar) {
        const std::string text(v.value.varchar_value);
        if (text.size() >= 2 && text.front() == '{' && text.back() == '}') {
          const auto members =
              SplitJsonObjectMembers(text.substr(1, text.size() - 2));
          if (!members.empty()) {
            Value parsed;
            if (JsonTextToValue(members.back().second, &parsed)) {
              if (parsed.type == ValueType::kDouble) {
                return parsed.value.double_value;
              }
              if (parsed.type == ValueType::kInt64) {
                return static_cast<double>(parsed.value.int_value);
              }
            }
          }
        }
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "EUCLIDEAN_DISTANCE requires numeric array elements");
    };
    double total = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
      ASSIGN_OR_RETURN(double, ca, (coordinate(a[i])));
      ASSIGN_OR_RETURN(double, cb, (coordinate(b[i])));
      const double diff = ca - cb;
      total += diff * diff;
    }
    return Value(std::sqrt(total));
  }

  if (name_view == "element") {
    if (arguments.size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ELEMENT requires 1 argument");
    }
    const Value& array = arguments[0];
    if (array.IsNull()) {
      return Value();
    }
    if (!array.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ELEMENT requires an ARRAY argument");
    }
    if (array.ArrayElements().empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ELEMENT requires a non-empty array");
    }
    if (array.ArrayElements().size() != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ELEMENT requires exactly one array element");
    }
    return array.ArrayElements().front();
  }

  if (name_view == "concat" && arguments.empty()) {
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

}  // namespace tinylamb::relational_detail
