/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "common/platform/time_format.hpp"

#include <array>
#include <cctype>
#include <climits>
#include <clocale>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <new>
#include <string>
#include <utility>

#ifndef _WIN32
#ifdef __APPLE__
#include <xlocale.h>
#endif
#endif

#include "common/platform/os.hpp"
#include "common/string_util.hpp"

namespace tinylamb::platform {

namespace {

int64_t FloorDiv(int64_t a, int64_t b) {
  return (a / b) - ((a % b != 0) && ((a < 0) != (b < 0)) ? 1 : 0);
}

// Howard Hinnant's days_from_civil / civil_from_days.
int64_t DaysFromCivil(int64_t y, int64_t m, int64_t d) {
  y -= m <= 2 ? 1 : 0;
  const int64_t era = FloorDiv(y, 400);
  const int64_t yoe = y - (era * 400);
  const int64_t doy = ((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5) + d - 1;
  const int64_t doe = (yoe * 365) + (yoe / 4) - (yoe / 100) + doy;
  return (era * 146097) + doe - 719468;
}

void CivilFromDays(int64_t z, int64_t* y, int64_t* m, int64_t* d) {
  z += 719468;
  const int64_t era = FloorDiv(z, 146097);
  const int64_t doe = z - (era * 146097);
  const int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const int64_t mp = (5 * doy + 2) / 153;
  *d = doy - ((153 * mp + 2) / 5) + 1;
  *m = mp < 10 ? mp + 3 : mp - 9;
  *y = yoe + (era * 400) + (*m <= 2 ? 1 : 0);
}

#ifndef _WIN32
std::array<char, 4> kGmtZoneName = {'G', 'M', 'T', '\0'};
#else
struct WinTmZoneShadow {
  const struct tm* ptr = nullptr;
  long gmtoff = 0;
  const char* zone = "GMT";
};
thread_local WinTmZoneShadow tls_win_tm_shadow;
#endif

}  // namespace

void GmTime(int64_t seconds, struct tm* out) {
  int64_t days = seconds / 86400;
  int64_t rem = seconds % 86400;
  if (rem < 0) {
    --days;
    rem += 86400;
  }
  int64_t y = 0;
  int64_t m = 0;
  int64_t d = 0;
  CivilFromDays(days, &y, &m, &d);
  *out = {};
  const int64_t tm_year = y - 1900;
  // struct tm stores years in int even though the epoch API accepts int64
  // seconds. Leave the result zeroed when the civil year cannot be represented
  // instead of narrowing it into an unrelated date.
  if (tm_year < INT_MIN || tm_year > INT_MAX) {
    return;
  }
  out->tm_year = static_cast<int>(tm_year);
  out->tm_mon = static_cast<int>(m - 1);
  out->tm_mday = static_cast<int>(d);
  out->tm_hour = static_cast<int>(rem / 3600);
  out->tm_min = static_cast<int>((rem % 3600) / 60);
  out->tm_sec = static_cast<int>(rem % 60);
  out->tm_wday = static_cast<int>(((days % 7) + 11) % 7);  // 1970-01-01: Thu
  out->tm_yday = static_cast<int>(days - DaysFromCivil(y, 1, 1));
  out->tm_isdst = 0;
#ifndef _WIN32
  out->tm_gmtoff = 0;
  out->tm_zone = kGmtZoneName.data();
#else
  tls_win_tm_shadow = {.ptr = out, .gmtoff = 0, .zone = "GMT"};
#endif
}

int64_t TimeGm(struct tm* tm) {
  const int64_t month_index = tm->tm_mon;
  const int64_t year = int64_t{tm->tm_year} + 1900 + FloorDiv(month_index, 12);
  const int64_t month = month_index - (FloorDiv(month_index, 12) * 12) + 1;
  const int64_t days = DaysFromCivil(year, month, 1) + tm->tm_mday - 1;
  const int64_t seconds = (days * 86400) + (int64_t{tm->tm_hour} * 3600) +
                          (int64_t{tm->tm_min} * 60) + tm->tm_sec;
  GmTime(seconds, tm);
  return seconds;
}

bool LocalTime(std::time_t seconds, struct tm* out) {
  *out = {};
  struct tm tmp{};
#ifdef _WIN32
  if (::localtime_s(&tmp, &seconds) != 0) {
    return false;
  }
#else
  if (::localtime_r(&seconds, &tmp) == nullptr) {
    return false;
  }
#endif
  *out = tmp;
  return true;
}

namespace {

// Pin strftime formatting to the C/POSIX locale so SQL formatting
// (FORMAT_TIMESTAMP / FORMAT_DATETIME / FORMAT_DATE) is independent of any
// ambient LC_TIME set by an embedding host application.
size_t StrftimeCLocale(char* out, size_t size, const char* format,
                       const struct tm* tm) noexcept {
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wformat-nonliteral"
#endif
#ifdef _WIN32
  static const _locale_t kCLocale = ::_create_locale(LC_ALL, "C");
  if (kCLocale != nullptr) {
    return ::_strftime_l(out, size, format, tm, kCLocale);
  }
#else
  static const locale_t kCLocale =
      ::newlocale(LC_ALL_MASK, "C", static_cast<locale_t>(nullptr));
  if (kCLocale != static_cast<locale_t>(nullptr)) {
    return ::strftime_l(out, size, format, tm, kCLocale);
  }
#endif
  return std::strftime(out, size, format, tm);
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif
}

}  // namespace

#ifdef __GLIBC__

const char* ParseTime(const char* input, const char* format, struct tm* tm) {
  if (tm != nullptr) {
    tm->tm_gmtoff = 0;
  }
  return ::strptime(input, format, tm);
}

size_t FormatTime(char* out, size_t size, const char* format,
                  const struct tm* tm) noexcept {
  return StrftimeCLocale(out, size, format, tm);
}

long TmGmtoff(const struct tm* tm) noexcept { return tm->tm_gmtoff; }

#else

namespace {

bool IsSpace(char c) {
  return std::isspace(static_cast<unsigned char>(c)) != 0;
}
bool IsDigit(char c) { return c >= '0' && c <= '9'; }
void SkipSpaces(const char*& rp) {
  while (IsSpace(*rp)) {
    ++rp;
  }
}

#ifndef _WIN32
void SetTmGmtoff(struct tm* out, long offset) { out->tm_gmtoff = offset; }
long GetTmGmtoff(const struct tm* out) { return out->tm_gmtoff; }
const char* GetTmZone(const struct tm* out) { return out->tm_zone; }
#else
void SetTmGmtoff(struct tm* out, long offset) {
  tls_win_tm_shadow = {.ptr = out, .gmtoff = offset, .zone = "GMT"};
}
long GetTmGmtoff(const struct tm* out) {
  return tls_win_tm_shadow.ptr == out ? tls_win_tm_shadow.gmtoff : 0L;
}
const char* GetTmZone(const struct tm* out) {
  return tls_win_tm_shadow.ptr == out ? tls_win_tm_shadow.zone : "GMT";
}
#endif

bool ParseTwoDigits(const char*& rp, int& value, int* count_out = nullptr) {
  int n = 0;
  while (n < 2 && IsDigit(*rp)) {
    value = (value * 10) + (*rp++ - '0');
    ++n;
  }
  if (count_out != nullptr) {
    *count_out = n;
  }
  return n == 2;
}

// glibc's "%z": optional leading blanks, then "Z", or a sign followed by
// "hh", "hhmm" or "hh:mm" (minutes < 60). Stores the offset in tm_gmtoff.
const char* ParseOffset(const char* rp, struct tm* out) {
  SkipSpaces(rp);
  if (*rp == 'Z') {
    SetTmGmtoff(out, 0);
    return rp + 1;
  }
  if (*rp != '+' && *rp != '-') {
    return nullptr;
  }
  const bool negative = *rp++ == '-';
  int value = 0;
  if (!ParseTwoDigits(rp, value)) {
    return nullptr;
  }
  if (*rp == ':') {
    ++rp;
    if (!ParseTwoDigits(rp, value)) {
      return nullptr;
    }
  } else {
    int minute_digits = 0;
    if (!ParseTwoDigits(rp, value, &minute_digits)) {
      if (minute_digits != 0) {
        return nullptr;
      }
      value *= 100;  // Hour-only form ("+05").
    }
  }
  if (value % 100 >= 60) {
    return nullptr;
  }
  const long offset = ((value / 100) * 3600L) + ((value % 100) * 60L);
  SetTmGmtoff(out, negative ? -offset : offset);
  return rp;
}

// glibc's "%Z": skip blanks, then consume the name without interpreting it.
const char* SkipZoneName(const char* rp) {
  SkipSpaces(rp);
  while (*rp != '\0' && !IsSpace(*rp)) {
    ++rp;
  }
  return rp;
}

const char* ParseIntField(const char* rp, int max_digits, int min_val,
                          int max_val, int* out) {
  while (*rp == ' ' || *rp == '\t') {
    ++rp;
  }
  bool neg = false;
  if (min_val < 0 && (*rp == '+' || *rp == '-')) {
    neg = (*rp == '-');
    ++rp;
  }
  if (!IsDigit(*rp)) {
    return nullptr;
  }
  int val = 0;
  int count = 0;
  while (count < max_digits && IsDigit(*rp)) {
    val = (val * 10) + (*rp - '0');
    ++rp;
    ++count;
  }
  if (neg) {
    val = -val;
  }
  if (val < min_val || val > max_val) {
    return nullptr;
  }
  *out = val;
  return rp;
}

bool StartsWithIgnoreCase(const char* s, const char* prefix, size_t* len) {
  size_t i = 0;
  while (prefix[i] != '\0') {
    if (AsciiToLower(s[i]) != AsciiToLower(prefix[i])) {
      return false;
    }
    ++i;
  }
  *len = i;
  return true;
}

bool MatchNameTable(const char*& rp, const char* const* full,
                    const char* const* abbr, int count, int& out_idx) {
  SkipSpaces(rp);
  for (int i = 0; i < count; ++i) {
    size_t len = 0;
    if (StartsWithIgnoreCase(rp, full[i], &len) ||
        StartsWithIgnoreCase(rp, abbr[i], &len)) {
      out_idx = i;
      rp += len;
      return true;
    }
  }
  return false;
}

const char* SubFormatForSpec(char spec) {
  static constexpr std::array<std::pair<char, const char*>, 8> kSubs{
      {{'r', "%I:%M:%S %p"},
       {'c', "%a %b %e %H:%M:%S %Y"},
       {'x', "%m/%d/%y"},
       {'X', "%H:%M:%S"},
       {'F', "%Y-%m-%d"},
       {'T', "%H:%M:%S"},
       {'R', "%H:%M"},
       {'D', "%m/%d/%y"}}};
  for (const auto& [ch, fmt] : kSubs) {
    if (ch == spec) {
      return fmt;
    }
  }
  return nullptr;
}

struct StrptimeState {
  bool have_twelve_hour{false};
  int meridiem{-1};  // -1 none, 0 AM, 1 PM
  int century{-1};   // -1 none
};

const char* PortableStrptime(const char* rp, const char* fmt, struct tm* out,
                             StrptimeState* shared_state = nullptr) {
  static constexpr std::array<const char*, 12> kMonthsFull = {
      "January", "February", "March",     "April",   "May",      "June",
      "July",    "August",   "September", "October", "November", "December"};
  static constexpr std::array<const char*, 12> kMonthsAbbr = {
      "Jan", "Feb", "Mar", "Apr", "May", "Jun",
      "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
  static constexpr std::array<const char*, 7> kDaysFull = {
      "Sunday",   "Monday", "Tuesday", "Wednesday",
      "Thursday", "Friday", "Saturday"};
  static constexpr std::array<const char*, 7> kDaysAbbr = {
      "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};
  static constexpr std::array<const char*, 2> kAmPm = {"AM", "PM"};
  struct IntSpec {
    char spec;
    int max_digits;
    int min_val;
    int max_val;
    int std::tm::* field;
    int offset;
    constexpr IntSpec(char s, int md, int lo, int hi, int std::tm::* f, int off)
        : spec(s),
          max_digits(md),
          min_val(lo),
          max_val(hi),
          field(f),
          offset(off) {}
  };
  static constexpr std::array<IntSpec, 13> kIntSpecs{
      {{'Y', 4, -9999, 9999, &std::tm::tm_year, -1900},
       {'m', 2, 1, 12, &std::tm::tm_mon, -1},
       {'d', 2, 1, 31, &std::tm::tm_mday, 0},
       {'e', 2, 1, 31, &std::tm::tm_mday, 0},
       {'j', 3, 1, 366, &std::tm::tm_yday, -1},
       {'M', 2, 0, 59, &std::tm::tm_min, 0},
       {'S', 2, 0, 60, &std::tm::tm_sec, 0},
       {'w', 1, 0, 6, &std::tm::tm_wday, 0},
       {'U', 2, 0, 53, nullptr, 0},
       {'W', 2, 0, 53, nullptr, 0},
       {'V', 2, 0, 53, nullptr, 0},
       {'G', 4, 0, 9999, nullptr, 0},
       {'g', 2, 0, 99, nullptr, 0}}};

  StrptimeState local_state;
  StrptimeState& state = shared_state != nullptr ? *shared_state : local_state;
  for (const char* fp = fmt; *fp != '\0'; ++fp) {
    if (IsSpace(*fp)) {
      SkipSpaces(rp);
      continue;
    }
    if (*fp != '%') {
      if (*rp++ != *fp) {
        return nullptr;
      }
      continue;
    }
    ++fp;
    if (*fp == 'E' || *fp == 'O') {
      ++fp;
    }
    if (const char* sub = SubFormatForSpec(*fp); sub != nullptr) {
      rp = PortableStrptime(rp, sub, out, &state);
      if (rp == nullptr) {
        return nullptr;
      }
      continue;
    }
    bool handled_int = false;
    for (const IntSpec& s : kIntSpecs) {
      if (s.spec == *fp) {
        int val = 0;
        rp = ParseIntField(rp, s.max_digits, s.min_val, s.max_val, &val);
        if (rp == nullptr) {
          return nullptr;
        }
        if (s.field != nullptr) {
          out->*(s.field) = val + s.offset;
        }
        handled_int = true;
        break;
      }
    }
    if (handled_int) {
      continue;
    }
    switch (*fp) {
      case '%':
        if (*rp++ != '%') {
          return nullptr;
        }
        break;
      case 'n':
      case 't':
        SkipSpaces(rp);
        break;
      case 'z':
        rp = ParseOffset(rp, out);
        if (rp == nullptr) {
          return nullptr;
        }
        break;
      case 'Z':
        rp = SkipZoneName(rp);
        break;
      case 'y':
      case 'C': {
        int v = 0;
        rp = ParseIntField(rp, 2, 0, 99, &v);
        if (rp == nullptr) {
          return nullptr;
        }
        if (*fp == 'y') {
          out->tm_year = state.century >= 0 ? ((state.century - 19) * 100) + v
                                            : (v <= 68 ? v + 100 : v);
        } else {
          state.century = v;
          out->tm_year =
              ((v - 19) * 100) + (((out->tm_year % 100) + 100) % 100);
        }
        break;
      }
      case 'B':
      case 'b':
      case 'h':
        if (!MatchNameTable(rp, kMonthsFull.data(), kMonthsAbbr.data(), 12,
                            out->tm_mon)) {
          return nullptr;
        }
        break;
      case 'a':
      case 'A':
        if (!MatchNameTable(rp, kDaysFull.data(), kDaysAbbr.data(), 7,
                            out->tm_wday)) {
          return nullptr;
        }
        break;
      case 'H':
      case 'k':
      case 'I':
      case 'l': {
        const bool twelve = (*fp == 'I' || *fp == 'l');
        int h = 0;
        rp = ParseIntField(rp, 2, twelve ? 1 : 0, twelve ? 12 : 23, &h);
        if (rp == nullptr) {
          return nullptr;
        }
        out->tm_hour = (twelve && h == 12) ? 0 : h;
        state.have_twelve_hour = twelve;
        break;
      }
      case 'p':
        if (!MatchNameTable(rp, kAmPm.data(), kAmPm.data(), 2,
                            state.meridiem)) {
          return nullptr;
        }
        break;
      case 's': {
        SkipSpaces(rp);
        bool neg = false;
        if (*rp == '-' || *rp == '+') {
          neg = (*rp++ == '-');
        }
        if (!IsDigit(*rp)) {
          return nullptr;
        }
        long long secs = 0;
        while (IsDigit(*rp)) {
          if (secs > (LLONG_MAX - 9) / 10) {
            return nullptr;
          }
          secs = (secs * 10) + (*rp++ - '0');
        }
        if (!LocalTime(static_cast<std::time_t>(neg ? -secs : secs), out)) {
          return nullptr;
        }
        state.have_twelve_hour = false;
        break;
      }
      case 'u': {
        int u = 0;
        rp = ParseIntField(rp, 1, 1, 7, &u);
        if (rp == nullptr) {
          return nullptr;
        }
        out->tm_wday = u % 7;
        break;
      }
      default:
        return nullptr;
    }
  }
  if (shared_state == nullptr && state.have_twelve_hour &&
      state.meridiem == 1) {
    out->tm_hour += 12;
  }
  return rp;
}

}  // namespace

long TmGmtoff(const struct tm* tm) noexcept { return GetTmGmtoff(tm); }

const char* ParseTime(const char* input, const char* format, struct tm* tm) {
  if (tm != nullptr) {
    SetTmGmtoff(tm, 0);
  }
  return PortableStrptime(input, format, tm);
}

size_t FormatTime(char* out, size_t size, const char* format,
                  const struct tm* tm) noexcept try {
  std::string expanded;
  for (const char* fp = format; *fp != '\0'; ++fp) {
    if (*fp != '%' || fp[1] == '\0') {
      expanded.push_back(*fp);
      continue;
    }
    if (fp[1] == '%') {
      expanded.append("%%");
      ++fp;
      continue;
    }
    const char* spec = fp + 1;
    if ((*spec == 'E' || *spec == 'O') && (spec[1] == 'z' || spec[1] == 'Z')) {
      ++spec;
    }
    if (*spec == 'z') {
      const long offset = GetTmGmtoff(tm);
      const long magnitude = offset < 0 ? -offset : offset;
      std::array<char, 16> text{};
      (void)std::snprintf(text.data(), text.size(), "%c%02ld%02ld",
                          offset < 0 ? '-' : '+', magnitude / 3600,
                          (magnitude / 60) % 60);
      expanded.append(text.data());
      fp = spec;
    } else if (*spec == 'Z') {
      for (const char* zone = GetTmZone(tm); zone != nullptr && *zone != '\0';
           ++zone) {
        if (*zone == '%') {
          expanded.push_back('%');
        }
        expanded.push_back(*zone);
      }
      fp = spec;
    } else {
      expanded.push_back(*fp);
    }
  }
  if (expanded.empty()) {
    if (size > 0 && out != nullptr) {
      out[0] = '\0';
    }
    return 0;
  }
  return StrftimeCLocale(out, size, expanded.c_str(), tm);
} catch (const std::bad_alloc&) {
  if (size > 0 && out != nullptr) {
    out[0] = '\0';
  }
  return 0;
}

#endif

}  // namespace tinylamb::platform
