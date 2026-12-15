/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_DATE_HPP
#define TINYLAMB_TYPE_DATE_HPP

#include <cstdint>
#include <string>
#include <string_view>

#include "common/exc_shim.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// Kept inside both 32-bit sys_days and chrono::year (±32767).
inline constexpr int64_t kDateMinDays = -11000000;
inline constexpr int64_t kDateMaxDays = 11000000;

[[nodiscard]] StatusOr<int64_t> TryParseDateDays(std::string_view date);
[[nodiscard]] StatusOr<std::string> TryFormatDateDays(int64_t days);
[[nodiscard]] std::string FormatDateDaysForDisplay(int64_t days);
[[nodiscard]] StatusOr<int64_t> TryAddDateIntervalDays(int64_t days,
                                                       int64_t amount,
                                                       std::string_view unit);

[[nodiscard]] inline int64_t ParseDateDays(std::string_view date) {
  return ExcShimUnwrap(TryParseDateDays(date), "ParseDateDays");
}
[[nodiscard]] inline std::string FormatDateDays(int64_t days) {
  return ExcShimUnwrap(TryFormatDateDays(days), "FormatDateDays");
}
[[nodiscard]] inline int64_t AddDateIntervalDays(int64_t days, int64_t amount,
                                                 std::string_view unit) {
  return ExcShimUnwrap(TryAddDateIntervalDays(days, amount, unit),
                       "AddDateIntervalDays");
}

[[nodiscard]] StatusOr<int> TryTimeZoneOffsetAtLocalTime(
    std::string_view zone, int year, unsigned month, unsigned day, int hour,
    int minute, int second, bool at_utc = false);
void SetDefaultTimeZone(std::string_view tz);
[[nodiscard]] std::string GetDefaultTimeZone();

}  // namespace tinylamb

#endif
