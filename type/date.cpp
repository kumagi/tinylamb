/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/date.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>
#include <utility>

#include "common/platform/time_zone.hpp"
#include "common/status_or.hpp"

namespace tinylamb {
namespace {

namespace sc = std::chrono;

Status DateErr(std::string_view msg) {
  return StatusError(StatusCode::kInvalidArgument, std::string(msg));
}

StatusOr<int64_t> ValidateDateDays(int64_t days) {
  if (days < kDateMinDays || kDateMaxDays < days) {
    return DateErr("DATE value out of range");
  }
  return days;
}

sc::sys_days DaysToSysDays(int64_t days) noexcept {
  return sc::sys_days{sc::days{static_cast<int>(days)}};
}

std::pair<int64_t, int64_t> FloorDivMod(int64_t a, int64_t b) noexcept {
  int64_t q = a / b, r = a % b;
  if (r != 0 && ((r < 0) != (b < 0))) {
    --q;
    r += b;
  }
  return {q, r};
}

StatusOr<int64_t> ShiftYMDClamped(int64_t base_days, int64_t add_years,
                                  int64_t add_months) {
  const sc::year_month_day base{DaysToSysDays(base_days)};
  const auto [carry_years, month_index] =
      FloorDivMod(static_cast<int64_t>(static_cast<unsigned>(base.month())) -
                      1 + add_months,
                  12);
  int64_t stepped_year = 0, new_year = 0;
  if (__builtin_add_overflow(
          static_cast<int64_t>(static_cast<int>(base.year())), add_years,
          &stepped_year) ||
      __builtin_add_overflow(stepped_year, carry_years, &new_year) ||
      new_year < static_cast<int>(sc::year::min()) ||
      static_cast<int>(sc::year::max()) < new_year) {
    return DateErr("DATE computation out of range");
  }
  const sc::year y{static_cast<int>(new_year)};
  const sc::month m{static_cast<unsigned>(month_index + 1)};
  sc::year_month_day ymd{y, m, sc::day{static_cast<unsigned>(base.day())}};
  if (!ymd.ok()) {
    ymd = sc::year_month_day{sc::year_month_day_last{y, sc::month_day_last{m}}};
  }
  return ValidateDateDays(sc::sys_days{ymd}.time_since_epoch().count());
}

StatusOr<std::string> FormatYmdString(int64_t days, bool allow_bc) {
  ASSIGN_OR_RETURN(int64_t, checked, ValidateDateDays(days));
  const sc::year_month_day ymd{DaysToSysDays(checked)};
  const int y = static_cast<int>(ymd.year());
  if (!allow_bc && y <= 0) {
    return DateErr("DATE year out of representable range");
  }
  std::array<char, 20> buf{};
  const int n = std::snprintf(
      buf.data(), buf.size(), "%04d-%02u-%02u", y <= 0 ? 1 - y : y,
      static_cast<unsigned>(ymd.month()), static_cast<unsigned>(ymd.day()));
  if (n < 0 || static_cast<size_t>(n) >= buf.size()) {
    return DateErr("DATE value out of representable range");
  }
  std::string out(buf.data(), static_cast<size_t>(n));
  if (y <= 0) {
    out += " BC";
  }
  return out;
}

int ParseBoundedDigits(std::string_view sv, size_t min_len,
                       size_t max_len) noexcept {
  if (sv.size() < min_len || sv.size() > max_len) {
    return -1;
  }
  int value = 0;
  for (char c : sv) {
    if (c < '0' || c > '9') {
      return -1;
    }
    value = (value * 10) + (c - '0');
  }
  return value;
}

// NOLINTNEXTLINE(cert-err58-cpp)
thread_local std::string tls_default_time_zone = "UTC";

}  // namespace

StatusOr<int> TryTimeZoneOffsetAtLocalTime(std::string_view zone, int year,
                                           unsigned month, unsigned day,
                                           int hour, int minute, int second,
                                           bool at_utc) {
  const auto invalid = [&] {
    return DateErr("invalid timezone: " + std::string(zone));
  };
  if (zone.empty()) {
    return invalid();
  }
  if (zone == "UTC" || zone == "GMT" || zone == "utc" || zone == "gmt" ||
      zone == "Z" || zone == "z" || zone == "Etc/Greenwich" ||
      zone == "Etc/UTC" || zone == "Etc/GMT") {
    return 0;
  }
  std::string_view offset = zone;
  if ((offset.starts_with("UTC") || offset.starts_with("GMT")) &&
      offset.size() > 3 && (offset[3] == '+' || offset[3] == '-')) {
    offset.remove_prefix(3);
  }
  if (offset.front() == '+' || offset.front() == '-') {
    const int sign = offset.front() == '-' ? -1 : 1;
    offset.remove_prefix(1);
    int m = 0, s = 0;
    std::string_view h_sv = offset;
    if (const size_t c1 = offset.find(':'); c1 != std::string_view::npos) {
      h_sv = offset.substr(0, c1);
      std::string_view rest = offset.substr(c1 + 1);
      if (const size_t c2 = rest.find(':'); c2 != std::string_view::npos) {
        s = ParseBoundedDigits(rest.substr(c2 + 1), 2, 2);
        rest = rest.substr(0, c2);
      }
      m = ParseBoundedDigits(rest, 2, 2);
    } else if (offset.size() == 4) {
      h_sv = offset.substr(0, 2);
      m = ParseBoundedDigits(offset.substr(2), 2, 2);
    }
    const int h = ParseBoundedDigits(h_sv, 1, 2);
    if (h < 0 || h > 14 || m < 0 || m > 59 || s < 0 || s > 59 ||
        (h == 14 && (m != 0 || s != 0))) {
      return invalid();
    }
    return sign * ((h * 3600) + (m * 60) + s);
  }
  if (zone == "NZ-CHAT") {
    zone = "Pacific/Chatham";
  }
  const auto result = platform::TimeZoneOffsetAtLocalTime(
      zone, year, month, day, hour, minute, second, at_utc);
  return result.has_value() ? StatusOr<int>(*result) : invalid();
}

StatusOr<int64_t> TryParseDateDays(std::string_view date) {
  const size_t d1 = date.find('-');
  const size_t d2 = d1 == std::string_view::npos ? d1 : date.find('-', d1 + 1);
  const int y = d2 == std::string_view::npos
                    ? -1
                    : ParseBoundedDigits(date.substr(0, d1), 1, 5);
  const int m =
      y <= 0 ? -1 : ParseBoundedDigits(date.substr(d1 + 1, d2 - d1 - 1), 1, 2);
  const int d = m < 1 ? -1 : ParseBoundedDigits(date.substr(d2 + 1), 1, 2);
  if (y <= 0 || static_cast<int>(sc::year::max()) < y || m < 1 || m > 12 ||
      d < 1 || d > 31) {
    return DateErr("invalid DATE value");
  }
  const sc::year_month_day ymd{sc::year{y}, sc::month{static_cast<unsigned>(m)},
                               sc::day{static_cast<unsigned>(d)}};
  return ymd.ok()
             ? ValidateDateDays(sc::sys_days{ymd}.time_since_epoch().count())
             : DateErr("invalid DATE value");
}

StatusOr<std::string> TryFormatDateDays(int64_t days) {
  return FormatYmdString(days, false);
}

std::string FormatDateDaysForDisplay(int64_t days) {
  if (auto s = FormatYmdString(days, true); s.HasValue()) {
    return s.MoveValue();
  }
  return "DATE(" + std::to_string(days) + ")";
}

namespace {

// Formats HH:MM:SS with 3/6/9-digit fractional groups matching SQL display.
std::string FormatTimeOfDay(int64_t sec_of_day, int32_t nanos) {
  const int hour = static_cast<int>(sec_of_day / 3600);
  const int minute = static_cast<int>((sec_of_day / 60) % 60);
  const int second = static_cast<int>(sec_of_day % 60);
  std::array<char, 32> buf{};
  int n = std::snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", hour, minute,
                        second);
  if (nanos != 0 && n > 0 && static_cast<size_t>(n) < buf.size()) {
    const int32_t div = nanos % 1'000'000 == 0 ? 1'000'000
                        : nanos % 1'000 == 0   ? 1'000
                                               : 1;
    const int width = div == 1'000'000 ? 3 : (div == 1'000 ? 6 : 9);
    const int fn =
        std::snprintf(buf.data() + n, buf.size() - static_cast<size_t>(n),
                      ".%0*d", width, nanos / div);
    if (fn > 0) {
      n += fn;
    }
  }
  return std::string(buf.data(), n > 0 ? static_cast<size_t>(n) : size_t{0});
}

std::string FormatInstantForDisplay(TimestampValue ts, bool with_utc_suffix) {
  if (!ts.IsValid()) {
    return std::string(with_utc_suffix ? "TIMESTAMP(" : "DATETIME(") +
           std::to_string(ts.seconds) + "," + std::to_string(ts.nanos) + ")";
  }
  const auto [days, sec_of_day] = FloorDivMod(ts.seconds, kSecondsPerDay);
  std::string out = FormatDateDaysForDisplay(days);
  out.push_back(' ');
  out += FormatTimeOfDay(sec_of_day, ts.nanos);
  if (with_utc_suffix) {
    out += "+00";
  }
  return out;
}

}  // namespace

StatusOr<TimestampValue> TryMakeTimestamp(int64_t seconds, int64_t nanos) {
  const auto [carry, rem] = FloorDivMod(nanos, kNanosPerSecond);
  int64_t norm_seconds = 0;
  if (__builtin_add_overflow(seconds, carry, &norm_seconds) ||
      norm_seconds < kTimestampMinSeconds ||
      norm_seconds > kTimestampMaxSeconds) {
    return DateErr("TIMESTAMP value out of range");
  }
  return TimestampValue{.seconds = norm_seconds,
                        .nanos = static_cast<int32_t>(rem),
                        .reserved = 0};
}

std::string FormatTimestampForDisplay(TimestampValue ts) {
  return FormatInstantForDisplay(ts, true);
}

std::string FormatDatetimeForDisplay(TimestampValue dt) {
  return FormatInstantForDisplay(dt, false);
}

std::string FormatTimeNanosForDisplay(int64_t nanos) {
  if (!IsValidTimeNanos(nanos)) {
    return "TIME(" + std::to_string(nanos) + ")";
  }
  return FormatTimeOfDay(nanos / kNanosPerSecond,
                         static_cast<int32_t>(nanos % kNanosPerSecond));
}

StatusOr<int64_t> TryAddDateIntervalDays(int64_t days, int64_t amount,
                                         std::string_view unit) {
  ASSIGN_OR_RETURN(int64_t, checked, ValidateDateDays(days));
  std::string_view base = unit;
  if (base.size() > 1 && base.back() == 's') {
    base.remove_suffix(1);
  }
  if (base == "day" || base == "week") {
    const int64_t scale = base == "week" ? 7 : 1;
    int64_t delta = 0, result = 0;
    if (__builtin_mul_overflow(amount, scale, &delta) ||
        __builtin_add_overflow(checked, delta, &result)) {
      return DateErr("DATE computation out of range");
    }
    return ValidateDateDays(result);
  }
  if (base == "month" || base == "quarter") {
    const int64_t per_year = base == "month" ? 12 : 4;
    const auto [add_y, add_m] = FloorDivMod(amount, per_year);
    return ShiftYMDClamped(checked, add_y, add_m * (12 / per_year));
  }
  if (base == "year") {
    return ShiftYMDClamped(checked, amount, 0);
  }
  return DateErr("unsupported interval unit " + std::string(unit));
}

void SetDefaultTimeZone(std::string_view tz) {
  tls_default_time_zone = tz.empty() ? "UTC" : std::string(tz);
}
std::string GetDefaultTimeZone() {
  return tls_default_time_zone.empty() ? "UTC" : tls_default_time_zone;
}

}  // namespace tinylamb
