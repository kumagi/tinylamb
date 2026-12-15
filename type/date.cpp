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

// Floor division/modulo so negative offsets map into the previous year.
std::pair<int64_t, int64_t> FloorDivMod(int64_t a, int64_t b) noexcept {
  int64_t q = a / b;
  int64_t r = a % b;
  if (r != 0 && ((r < 0) != (b < 0))) {
    --q;
    r += b;
  }
  return {q, r};
}

// Shift `base` in int64 (chrono::months/years truncate at int), clamping
// day-of-month overflows to month end per SQL interval semantics.
StatusOr<int64_t> ShiftYMDClamped(int64_t base_days, int64_t add_years,
                                  int64_t add_months) {
  const sc::year_month_day base{DaysToSysDays(base_days)};
  const auto [carry_years, month_index] =
      FloorDivMod(static_cast<int64_t>(static_cast<unsigned>(base.month())) -
                      1 + add_months,
                  12);
  int64_t stepped_year = 0;
  int64_t new_year = 0;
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
    int m = 0;
    int s = 0;
    std::string_view h_sv = offset;
    if (const size_t c1 = offset.find(':'); c1 != std::string_view::npos) {
      h_sv = offset.substr(0, c1);
      std::string_view rest = offset.substr(c1 + 1);
      // Accept ±HH:MM:SS so FormatTimeZoneOffset's LMT offsets round-trip.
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
  // Strict "Y-M-D" scan: bounded decimal fields separated by '-', no extras.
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
  return FormatYmdString(days, /*allow_bc=*/false);
}

std::string FormatDateDaysForDisplay(int64_t days) {
  if (auto s = FormatYmdString(days, /*allow_bc=*/true); s.HasValue()) {
    return s.MoveValue();
  }
  return "DATE(" + std::to_string(days) + ")";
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
    int64_t delta = 0;
    int64_t result = 0;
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
