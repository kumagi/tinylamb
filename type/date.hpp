/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_DATE_HPP
#define TINYLAMB_TYPE_DATE_HPP

#include <compare>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>

#include "common/exc_shim.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// Kept inside both 32-bit sys_days and chrono::year (±32767).
inline constexpr int64_t kDateMinDays = -11000000;
inline constexpr int64_t kDateMaxDays = 11000000;

inline constexpr int64_t kSecondsPerDay = 86400;
inline constexpr int32_t kNanosPerSecond = 1'000'000'000;
inline constexpr int64_t kTimeMinNanos = 0;
inline constexpr int64_t kTimeMaxNanos =
    (kSecondsPerDay * int64_t{kNanosPerSecond}) - 1;
inline constexpr int64_t kTimestampMinSeconds = kDateMinDays * kSecondsPerDay;
inline constexpr int64_t kTimestampMaxSeconds =
    (kDateMaxDays * kSecondsPerDay) + (kSecondsPerDay - 1);
inline constexpr size_t kTimestampSerializedSize =
    sizeof(int64_t) + sizeof(uint32_t);
inline constexpr size_t kIntervalSerializedSize = 3 * sizeof(int64_t);

// Normalized UTC/civil instant with nanos in [0, 999'999'999], so
// lexicographic (seconds, nanos) order matches chronological order even before
// 1970-01-01. Trailing 4 bytes are kept zero to fit cleanly in ValueStorage.
struct TimestampValue {
  int64_t seconds{0};
  int32_t nanos{0};
  uint32_t reserved{0};

  [[nodiscard]] constexpr bool IsValid() const noexcept {
    return reserved == 0 && nanos >= 0 && nanos < kNanosPerSecond &&
           seconds >= kTimestampMinSeconds && seconds <= kTimestampMaxSeconds;
  }
  [[nodiscard]] constexpr bool operator==(
      const TimestampValue& o) const noexcept {
    return seconds == o.seconds && nanos == o.nanos;
  }
  [[nodiscard]] constexpr std::strong_ordering operator<=>(
      const TimestampValue& o) const noexcept {
    if (const auto c = seconds <=> o.seconds;
        c != std::strong_ordering::equal) {
      return c;
    }
    return nanos <=> o.nanos;
  }
};
static_assert(sizeof(TimestampValue) == 16);
static_assert(std::is_trivially_copyable_v<TimestampValue>);
static_assert(std::is_standard_layout_v<TimestampValue>);

[[nodiscard]] constexpr bool IsValidTimeNanos(int64_t nanos) noexcept {
  return nanos >= kTimeMinNanos && nanos <= kTimeMaxNanos;
}

// Normalizes arbitrary signed `nanos` into [0, 999'999'999] and validates the
// resulting seconds against [kTimestampMinSeconds, kTimestampMaxSeconds].
[[nodiscard]] StatusOr<TimestampValue> TryMakeTimestamp(int64_t seconds,
                                                        int64_t nanos = 0);
[[nodiscard]] std::string FormatTimestampForDisplay(TimestampValue ts);
[[nodiscard]] std::string FormatDatetimeForDisplay(TimestampValue dt);
[[nodiscard]] std::string FormatTimeNanosForDisplay(int64_t nanos);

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
