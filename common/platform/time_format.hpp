/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_TIME_FORMAT_HPP
#define TINYLAMB_COMMON_PLATFORM_TIME_FORMAT_HPP

#include <cstddef>
#include <cstdint>
#include <ctime>

namespace tinylamb::platform {

// Arithmetic UTC timegm/gmtime without consulting the host zone.
int64_t TimeGm(struct tm* tm);
void GmTime(int64_t seconds, struct tm* out);
bool LocalTime(std::time_t seconds, struct tm* out);

// strptime/strftime with glibc %z/%Z semantics (stored in tm_gmtoff/tm_zone).
const char* ParseTime(const char* input, const char* format, struct tm* tm);
long TmGmtoff(const struct tm* tm) noexcept;
size_t FormatTime(char* out, size_t size, const char* format,
                  const struct tm* tm) noexcept;

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_TIME_FORMAT_HPP
