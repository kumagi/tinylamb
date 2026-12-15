/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_TIME_ZONE_HPP
#define TINYLAMB_COMMON_PLATFORM_TIME_ZONE_HPP

#include <optional>
#include <string_view>

namespace tinylamb::platform {

// System IANA time-zone lookup (TZif on Linux, CFTimeZone on macOS, tzdb on
// Win).
bool IsKnownTimeZone(std::string_view name) noexcept;
std::optional<int> TimeZoneOffsetAtLocalTime(std::string_view name, int year,
                                             unsigned month, unsigned day,
                                             int hour, int minute, int second,
                                             bool at_utc = false);

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_TIME_ZONE_HPP
