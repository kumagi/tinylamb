/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/date.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>

#include "common/platform/time_zone.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

namespace {

bool AsciiEqualsIgnoreCase(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    const unsigned char ca = static_cast<unsigned char>(a[i]);
    const unsigned char cb = static_cast<unsigned char>(b[i]);
    const unsigned char la = (ca >= 'A' && ca <= 'Z')
                                 ? static_cast<unsigned char>(ca + ('a' - 'A'))
                                 : ca;
    const unsigned char lb = (cb >= 'A' && cb <= 'Z')
                                 ? static_cast<unsigned char>(cb + ('a' - 'A'))
                                 : cb;
    if (la != lb) {
      return false;
    }
  }
  return true;
}

}  // namespace

StatusOr<int> TryTimeZoneOffsetAtLocalTime(std::string_view zone, int year,
                                           unsigned month, unsigned day,
                                           int hour, int minute, int second,
                                           bool at_utc) {
  const auto invalid = [&] {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid timezone: " + std::string(zone));
  };
  if (zone.empty()) {
    return invalid();
  }
  if (AsciiEqualsIgnoreCase(zone, "utc") ||
      AsciiEqualsIgnoreCase(zone, "gmt") || AsciiEqualsIgnoreCase(zone, "z") ||
      zone == "Etc/Greenwich" || zone == "Etc/UTC" || zone == "Etc/GMT") {
    return 0;
  }
  std::string_view offset = zone;
  if (offset.size() >= 4 && (offset[3] == '+' || offset[3] == '-') &&
      (AsciiEqualsIgnoreCase(offset.substr(0, 3), "utc") ||
       AsciiEqualsIgnoreCase(offset.substr(0, 3), "gmt"))) {
    offset.remove_prefix(3);
  }
  if (offset.front() == '+' || offset.front() == '-') {
    const int sign = offset.front() == '-' ? -1 : 1;
    offset.remove_prefix(1);
    if (offset.empty()) {
      return invalid();
    }
    const size_t colon = offset.find(':');
    std::string_view hours = offset;
    std::string_view minutes;
    std::string_view seconds;
    if (colon != std::string_view::npos) {
      hours = offset.substr(0, colon);
      minutes = offset.substr(colon + 1);
      // FormatTimeZoneOffset emits ±HH:MM:SS for historic LMT offsets; accept
      // that spelling so STRING(ts, zone) round-trips through a TIMESTAMP
      // literal's zone suffix.
      const size_t second_colon = minutes.find(':');
      if (second_colon != std::string_view::npos) {
        seconds = minutes.substr(second_colon + 1);
        minutes = minutes.substr(0, second_colon);
        if (seconds.size() != 2) {
          return invalid();
        }
      }
      if (minutes.size() != 2) {
        return invalid();
      }
    } else if (offset.size() == 4) {
      hours = offset.substr(0, 2);
      minutes = offset.substr(2);
    }
    // Accept 1-2 hour digits consistently with or without a colon; the
    // colon form already permitted 1 digit before this check was added.
    if (hours.empty() || hours.size() > 2) {
      return invalid();
    }
    const auto digits = [](std::string_view text) {
      int value = 0;
      for (char c : text) {
        if (c < '0' || c > '9') {
          return -1;
        }
        value = (value * 10) + (c - '0');
      }
      return value;
    };
    const int h = digits(hours), m = digits(minutes);
    const int sec = seconds.empty() ? 0 : digits(seconds);
    // Real IANA/GoogleSQL offsets never exceed 14 hours; reject implausible
    // numeric offsets instead of accepting a wall clock no zone can have.
    if (h < 0 || h > 14 || m < 0 || m > 59 || sec < 0 || sec > 59 ||
        (h == 14 && (m != 0 || sec != 0))) {
      return invalid();
    }
    return sign * (h * 3600 + m * 60 + sec);
  }
  if (zone == "NZ-CHAT") {
    zone = "Pacific/Chatham";
  }
  const auto result = platform::TimeZoneOffsetAtLocalTime(
      zone, year, month, day, hour, minute, second, at_utc);
  if (!result.has_value()) {
    return invalid();
  }
  return *result;
}

namespace {

using std::chrono::day;
using std::chrono::month_day_last;
using std::chrono::sys_days;
using std::chrono::year;
using std::chrono::year_month_day;
using std::chrono::year_month_day_last;

StatusOr<sys_days> ToSysDays(int64_t days) {
  if (days < kDateMinDays || kDateMaxDays < days) {
    return StatusError(StatusCode::kInvalidArgument, "DATE value out of range");
  }
  return sys_days{std::chrono::days{static_cast<int>(days)}};
}

// Floor division/modulo so negative offsets round the way calendars do
// (truncated C++ division would map January -1 month into the wrong year).
int64_t FloorDiv(int64_t a, int64_t b) {
  const int64_t q = a / b;
  return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
}

int64_t FloorMod(int64_t a, int64_t b) {
  const int64_t r = a % b;
  return (r != 0 && ((r < 0) != (b < 0))) ? r + b : r;
}

// Shift `base` by whole years plus extra months, computed in int64 because
// chrono::months/chrono::years truncate to their internal int representation.
// Day-of-month overflows are clamped to the last day of the target month,
// matching SQL interval semantics.
StatusOr<sys_days> ShiftYMDClamped(const year_month_day& base,
                                   int64_t add_years, int64_t add_months) {
  const int64_t base_year = static_cast<int>(base.year());
  const int64_t base_month =
      static_cast<int64_t>(static_cast<unsigned>(base.month())) - 1;
  // add_months stays small (see callers), so this cannot overflow.
  int64_t month_index = base_month + add_months;
  const int64_t carry_years = FloorDiv(month_index, 12);
  month_index -= carry_years * 12;
  int64_t stepped_year = 0;
  int64_t new_year = 0;
  if (__builtin_add_overflow(base_year, add_years, &stepped_year) ||
      __builtin_add_overflow(stepped_year, carry_years, &new_year)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DATE computation out of range");
  }
  if (new_year < static_cast<int>(year::min()) ||
      static_cast<int>(year::max()) < new_year) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DATE computation out of range");
  }
  const year y{static_cast<int>(new_year)};
  const std::chrono::month m{static_cast<unsigned>(month_index + 1)};
  year_month_day ymd{y, m, day{static_cast<unsigned>(base.day())}};
  if (!ymd.ok()) {
    // e.g. 2024-01-31 + 1 month: clamp Feb 31 down to the month end.
    ymd = year_month_day{year_month_day_last{y, month_day_last{m}}};
  }
  return ToSysDays(sys_days{ymd}.time_since_epoch().count());
}

Status InvalidDate() {
  return StatusError(StatusCode::kInvalidArgument, "invalid DATE value");
}

}  // namespace

StatusOr<int64_t> TryParseDateDays(std::string_view date) {
  // Strict "Y-M-D" scan: decimal fields separated by '-', nothing else. Unlike
  // sscanf this rejects surrounding whitespace and trailing garbage
  // ("2024-01-01xyz"), while still accepting single-digit fields ("2024-1-1").
  size_t pos = 0;
  const auto read_field = [&](int64_t* out, size_t max_digits) -> Status {
    if (pos >= date.size() || date[pos] < '0' || '9' < date[pos]) {
      return InvalidDate();
    }
    int64_t value = 0;
    size_t digits = 0;
    while (pos < date.size() && '0' <= date[pos] && date[pos] <= '9') {
      // Bound the field width: a value check alone cannot reject unlimited
      // leading zeros, and would let a 9-digit intermediate value through.
      if (digits >= max_digits) {
        return InvalidDate();
      }
      value = (value * 10) + (date[pos++] - '0');
      ++digits;
    }
    *out = value;
    return Status::kSuccess;
  };
  const auto expect = [&](char c) -> Status {
    if (pos >= date.size() || date[pos] != c) {
      return InvalidDate();
    }
    ++pos;
    return Status::kSuccess;
  };
  int64_t y = 0;
  int64_t m = 0;
  int64_t d = 0;
  // A year can use 5 digits (GoogleSQL accepts e.g. 10000-03-15); month and
  // day are at most 2 digits. Single-digit fields are still allowed.
  RETURN_IF_FAIL(read_field(&y, 5));
  RETURN_IF_FAIL(expect('-'));
  RETURN_IF_FAIL(read_field(&m, 2));
  RETURN_IF_FAIL(expect('-'));
  RETURN_IF_FAIL(read_field(&d, 2));
  if (pos != date.size()) {
    return InvalidDate();
  }
  // The formatter rejects non-positive years, so reject year 0 here as well
  // to keep parse -> format -> parse round-trips from failing downstream.
  if (y <= 0 || static_cast<int>(year::max()) < y) {
    return InvalidDate();
  }
  // Range-check before constructing month/day: their constructors truncate to
  // unsigned char, so an out-of-range value like month 257 would silently
  // wrap into a valid-looking month instead of failing validation.
  if (m < 1 || 12 < m || d < 1 || 31 < d) {
    return InvalidDate();
  }
  const year_month_day ymd{year{static_cast<int>(y)},
                           std::chrono::month{static_cast<unsigned>(m)},
                           day{static_cast<unsigned>(d)}};
  // ok() validates month 1..12, day 1..31 and leap-year February days.
  if (!ymd.ok()) {
    return InvalidDate();
  }
  const int64_t days = sys_days{ymd}.time_since_epoch().count();
  ASSIGN_OR_RETURN(sys_days, checked, ToSysDays(days));
  return checked.time_since_epoch().count();
}

StatusOr<std::string> TryFormatDateDays(int64_t days) {
  std::array<char, 16> buffer{};
  ASSIGN_OR_RETURN(sys_days, sd, ToSysDays(days));
  const year_month_day ymd{sd};
  // The strict parser rejects non-positive years; fail here rather than emit
  // a string that the same engine cannot read back.
  if (static_cast<int>(ymd.year()) <= 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DATE year out of representable range");
  }
  const int written = std::snprintf(buffer.data(), buffer.size(),
                                    "%04d-%02u-%02u", int(ymd.year()),
                                    unsigned(ymd.month()), unsigned(ymd.day()));
  if (written < 0 || static_cast<size_t>(written) >= buffer.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DATE value out of representable range");
  }
  return std::string(buffer.data());
}

std::string FormatDateDaysForDisplay(int64_t days) {
  StatusOr<std::string> formatted = TryFormatDateDays(days);
  if (formatted.HasValue()) {
    return formatted.MoveValue();
  }
  StatusOr<sys_days> sd = ToSysDays(days);
  if (sd.HasValue()) {
    const year_month_day ymd{sd.Value()};
    const int y = static_cast<int>(ymd.year());
    if (y <= 0) {
      // PostgreSQL proleptic Gregorian text format: astronomical year 0 is
      // 1 BC, -1 is 2 BC, matching the binary wire encoding of `pg_days`.
      const int bc_year = 1 - y;
      std::array<char, 24> buffer{};
      const int written =
          std::snprintf(buffer.data(), buffer.size(), "%04d-%02u-%02u BC",
                        bc_year, unsigned(ymd.month()), unsigned(ymd.day()));
      if (written > 0 && static_cast<size_t>(written) < buffer.size()) {
        return {buffer.data(), static_cast<size_t>(written)};
      }
    }
  }
  return "DATE(" + std::to_string(days) + ")";
}

StatusOr<int64_t> TryAddDateIntervalDays(int64_t days, int64_t amount,
                                         std::string_view unit) {
  using namespace std::chrono;
  ASSIGN_OR_RETURN(sys_days, head, ToSysDays(days));  // Reject unrepresentable
  std::ignore = head;                                 // inputs up front.
  if (unit == "day" || unit == "days") {
    int64_t result = 0;
    if (__builtin_add_overflow(days, amount, &result)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE computation out of range");
    }
    ASSIGN_OR_RETURN(sys_days, shifted, ToSysDays(result));
    return shifted.time_since_epoch().count();
  }
  if (unit == "week" || unit == "weeks") {
    int64_t delta_days = 0;
    if (__builtin_mul_overflow(amount, int64_t{7}, &delta_days)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE computation out of range");
    }
    int64_t result = 0;
    if (__builtin_add_overflow(days, delta_days, &result)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE computation out of range");
    }
    ASSIGN_OR_RETURN(sys_days, shifted, ToSysDays(result));
    return shifted.time_since_epoch().count();
  }
  if (unit == "month" || unit == "months") {
    const year_month_day ymd{head};
    // Split so both components stay small and no intermediate overflows.
    ASSIGN_OR_RETURN(
        sys_days, shifted,
        ShiftYMDClamped(ymd, FloorDiv(amount, 12), FloorMod(amount, 12)));
    return shifted.time_since_epoch().count();
  }
  if (unit == "quarter" || unit == "quarters") {
    const year_month_day ymd{head};
    ASSIGN_OR_RETURN(
        sys_days, shifted,
        ShiftYMDClamped(ymd, FloorDiv(amount, 4), FloorMod(amount, 4) * 3));
    return shifted.time_since_epoch().count();
  }
  if (unit == "year" || unit == "years") {
    const year_month_day ymd{head};
    ASSIGN_OR_RETURN(sys_days, shifted, ShiftYMDClamped(ymd, amount, 0));
    return shifted.time_since_epoch().count();
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unsupported interval unit " + std::string(unit));
}

namespace {
// std::string allocation at thread-local init is the accepted failure mode;
// a bad_alloc here is fatal for the engine regardless of how it surfaces.
// NOLINTNEXTLINE(cert-err58-cpp)
thread_local std::string tls_default_time_zone = "UTC";
}  // namespace

void SetDefaultTimeZone(std::string_view tz) {
  if (tz.empty()) {
    tls_default_time_zone = "UTC";
  } else {
    tls_default_time_zone = std::string(tz);
  }
}

std::string GetDefaultTimeZone() {
  return tls_default_time_zone.empty() ? "UTC" : tls_default_time_zone;
}

}  // namespace tinylamb
