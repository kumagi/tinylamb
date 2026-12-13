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

#include "common/platform/time_zone.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/container_util.hpp"

#ifdef __APPLE__
#include <CoreFoundation/CoreFoundation.h>
#include <dirent.h>

#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#elif defined(__linux__)
#include <filesystem>
#include <fstream>
#include <memory>
#include <vector>
#endif

namespace tinylamb::platform {
namespace {

struct ZoneNameHash {
  using is_transparent = void;

  size_t operator()(std::string_view name) const noexcept {
    return std::hash<std::string_view>{}(name);
  }
};

// Seconds since the epoch of a local wall-clock time read as if it were UTC.
// T2094: invalid civil fields (month 0/13, day 0/32, Feb 30, years outside
// [-32767, 32767]) must not reach year_month_day -> sys_days, whose
// conversion result is unspecified there (silently normalizing to ANOTHER
// date and returning that day's offset); std::chrono::year<int> itself is
// UB beyond that range.  Callers already speak optional, so report "no
// offset" instead.
std::optional<int64_t> LocalSeconds(int year, unsigned month, unsigned day,
                                    int hour, int minute, int second) {
  if (year < -32767 || year > 32767) {
    return std::nullopt;
  }
  const std::chrono::year_month_day ymd{std::chrono::year{year},
                                        std::chrono::month{month},
                                        std::chrono::day{day}};
  if (!ymd.ok()) {
    return std::nullopt;
  }
  if (hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 ||
      second > 60) {  // 60 = leap second spelling
    return std::nullopt;
  }
  const std::chrono::sys_days days{ymd};
  return (static_cast<int64_t>(days.time_since_epoch().count()) * 86400) +
         (static_cast<int64_t>(hour) * 3600) +
         (static_cast<int64_t>(minute) * 60) + second;
}

#ifdef __APPLE__

struct CfRelease {
  void operator()(CFTypeRef ref) const {
    if (ref != nullptr) CFRelease(ref);
  }
};

// Resolved zones live for the whole process: CFTimeZone objects are
// immutable and thread-safe, and the set of distinct valid names is bounded
// by the tz database. Unknown names are negative-cached in a bounded cache
// to avoid repeated directory scans (Linux locate_zone does its own caching)
// without allowing arbitrary invalid SQL identifiers to grow memory unbounded.
// APFS is case-insensitive by default, so CoreFoundation happily resolves
// "asia/tokyo"; CoreFoundation also canonicalizes some names ("UTC" becomes
// "GMT"). The tz database, like libstdc++'s locate_zone, is exact and
// case-sensitive, so validate the identifier against the zoneinfo tree
// component by component with exact string comparison.
bool ZoneFileExistsExactCase(std::string_view name) {
  if (name.empty() || name.front() == '/' || name.back() == '/') return false;
  std::string dir = "/usr/share/zoneinfo";
  ReserveGeometric(dir, name.size() + 1);
  size_t begin = 0;
  while (begin <= name.size()) {
    const size_t slash = name.find('/', begin);
    const std::string_view part = name.substr(
        begin, slash == std::string_view::npos ? std::string_view::npos
                                               : slash - begin);
    if (part.empty() || part == "." || part == "..") return false;
    DIR* handle = ::opendir(dir.c_str());
    if (handle == nullptr) return false;
    bool found = false;
    while (const dirent* entry = ::readdir(handle)) {
      if (part == entry->d_name) {
        found = true;
        break;
      }
    }
    ::closedir(handle);
    if (!found) return false;
    dir += '/';
    dir += part;
    if (slash == std::string_view::npos) break;
    begin = slash + 1;
  }
  return true;
}

CFTimeZoneRef FindZone(std::string_view name) {
  // Intentionally function-local and process-wide: this mutex guards the two
  // caches below, so it must stay static for the caches to stay shared.
  static std::mutex mu;
  static std::unordered_map<std::string, CFTimeZoneRef, ZoneNameHash,
                            std::equal_to<>>
      cache;
  // Unknown names are cached too: otherwise each typo re-scans the whole
  // zoneinfo tree (opendir + readdir + exact-case compare). Because keys can
  // come from arbitrary SQL literals, cap both entry count and key length and
  // clear on overflow so memory stays bounded. Both the read below and the
  // emplace after the exact-case check hold `mu`, so this process-wide
  // negative cache is fully synchronized.
  constexpr size_t kMaxUnknownZones = 1024;
  constexpr size_t kMaxUnknownZoneNameBytes = 128;
  static std::unordered_set<std::string, ZoneNameHash, std::equal_to<>> unknown;
  {
    std::scoped_lock lock(mu);
    const auto found = cache.find(name);
    if (found != cache.end()) return found->second;
    if (unknown.contains(name)) return nullptr;
  }
  if (!ZoneFileExistsExactCase(name)) {
    if (name.size() <= kMaxUnknownZoneNameBytes) {
      std::scoped_lock lock(mu);
      if (unknown.size() >= kMaxUnknownZones) {
        unknown.clear();
      }
      unknown.emplace(name);
    }
    return nullptr;
  }
  // CFStringCreateWithBytes takes a byte pointer. The cast only re-labels the
  // char storage as UInt8 (unsigned char) -- the one type allowed to alias any
  // object representation -- and no value is read through UInt8 here, so
  // there is no strict-aliasing / alignment / endianness type punning.
  const std::unique_ptr<const void, CfRelease> cf_name(CFStringCreateWithBytes(
      kCFAllocatorDefault, reinterpret_cast<const UInt8*>(name.data()),
      static_cast<CFIndex>(name.size()), kCFStringEncodingUTF8, false));
  if (cf_name == nullptr) return nullptr;
  std::string key(name);
  std::unique_ptr<const void, CfRelease> zone(CFTimeZoneCreateWithName(
      kCFAllocatorDefault, static_cast<CFStringRef>(cf_name.get()),
      /*tryAbbrev=*/false));
  if (zone == nullptr) return nullptr;
  std::scoped_lock lock(mu);
  const auto [it, inserted] =
      cache.emplace(std::move(key), static_cast<CFTimeZoneRef>(zone.get()));
  if (inserted) {
    (void)zone.release();
  }
  return it->second;
}

int OffsetAtUtc(CFTimeZoneRef zone, int64_t unix_seconds) {
  const CFAbsoluteTime at = static_cast<CFAbsoluteTime>(unix_seconds) -
                            kCFAbsoluteTimeIntervalSince1970;
  // CFIndex is 64-bit on macOS. A real UTC offset is bounded to +/-1 day, but
  // clamp explicitly so a malformed value cannot wrap when narrowed to the
  // `int` the public optional<int> API returns.
  const int64_t offset =
      static_cast<int64_t>(CFTimeZoneGetSecondsFromGMT(zone, at));
  return static_cast<int>(std::clamp<int64_t>(offset,
                                              std::numeric_limits<int>::min(),
                                              std::numeric_limits<int>::max()));
}

#endif

}  // namespace

#ifdef __APPLE__

bool IsKnownTimeZone(std::string_view name) noexcept {
  try {
    return !name.empty() && FindZone(name) != nullptr;
  } catch (...) {
    return false;
  }
}

std::optional<int> TimeZoneOffsetAtLocalTime(std::string_view name, int year,
                                             unsigned month, unsigned day,
                                             int hour, int minute, int second,
                                             bool at_utc) {
  if (name.empty()) return std::nullopt;
  // T2095: the header contract is "Never throws." The Linux branch satisfies
  // it with try/catch(...); here the accumulating directory string in
  // ZoneFileExistsExactCase and the zone-cache
  // emplace can still leak std::bad_alloc out of a supposedly noexcept
  // lookup. Translate any escaping exception into the same "no offset"
  // result as an unknown zone.
  try {
    CFTimeZoneRef zone = FindZone(name);
    if (zone == nullptr) return std::nullopt;
    const std::optional<int64_t> local =
        LocalSeconds(year, month, day, hour, minute, second);
    if (!local.has_value()) return std::nullopt;  // T2094: invalid civil date
    if (at_utc) return OffsetAtUtc(zone, *local);
    // UTC offsets lie within +-1 day, so the instant `local` denotes falls in
    // (local - 1d, local + 1d); the offsets at both ends bracket any single
    // transition affecting it.
    const int before = OffsetAtUtc(zone, *local - 86400);
    const int after = OffsetAtUtc(zone, *local + 86400);
    if (before == after) return before;
    if (OffsetAtUtc(zone, *local - before) == before) {
      return before;  // unique in the earlier period, or ambiguous: earlier
    }
    if (OffsetAtUtc(zone, *local - after) == after) {
      return after;  // unique in the later period
    }
    return before;  // nonexistent (gap): offset in force before the gap
  } catch (...) {
    return std::nullopt;  // T2095: bad_alloc etc. -> "no offset", never throw
  }
}

#elif defined(__linux__)

namespace {

int64_t FloorDiv(int64_t a, int64_t b) noexcept {
  const int64_t q = a / b;
  const int64_t r = a % b;
  return (r != 0 && ((r < 0) != (b < 0))) ? q - 1 : q;
}

int YearFromUtcSeconds(int64_t utc_sec) noexcept {
  const int64_t z = FloorDiv(utc_sec, 86400) + 719468;
  const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const auto doe = static_cast<uint64_t>(z - (era * 146097));
  const uint64_t yoe =
      (doe - (doe / 1460) + (doe / 36524) - (doe / 146096)) / 365;
  int64_t y = static_cast<int64_t>(yoe) + (era * 400);
  const uint64_t doy = doe - ((365 * yoe) + (yoe / 4) - (yoe / 100));
  const uint64_t mp = ((5 * doy) + 2) / 153;
  const uint64_t m = mp < 10 ? mp + 3 : mp - 9;
  if (m <= 2) {
    ++y;
  }
  return static_cast<int>(std::clamp<int64_t>(y, -32766, 32766));
}

int64_t DaysFromCivil(int64_t y, unsigned m, unsigned d) noexcept {
  y -= (m <= 2) ? 1 : 0;
  const int64_t era = (y >= 0 ? y : y - 399) / 400;
  const auto yoe = static_cast<uint64_t>(y - (era * 400));
  const uint64_t doy = (((153 * (m + (m > 2 ? -3 : 9))) + 2) / 5) + d - 1;
  const uint64_t doe = (yoe * 365) + (yoe / 4) - (yoe / 100) + doy;
  return (era * 146097) + static_cast<int64_t>(doe) - 719468;
}

bool IsLeapYear(int64_t y) noexcept {
  return (y % 4 == 0) && ((y % 100 != 0) || (y % 400 == 0));
}

unsigned DaysInMonth(int64_t y, unsigned m) noexcept {
  static constexpr std::array<unsigned, 12> kDays = {31, 28, 31, 30, 31, 30,
                                                     31, 31, 30, 31, 30, 31};
  if (m == 2 && IsLeapYear(y)) {
    return 29;
  }
  return kDays[m - 1];
}

// 0 = Sunday .. 6 = Saturday. 1970-01-01 was Thursday (4).
int WeekdayFromDays(int64_t days) noexcept {
  const int64_t w = (days + 4) % 7;
  return static_cast<int>(w < 0 ? w + 7 : w);
}

struct PosixTransitionRule {
  enum class Kind : uint8_t { kJulianNoLeap, kJulianZeroBased, kMonthWeekDay };
  Kind kind{Kind::kMonthWeekDay};
  int month{1};    // 1..12 (kMonthWeekDay)
  int week{1};     // 1..5  (kMonthWeekDay)
  int weekday{0};  // 0..6  (kMonthWeekDay)
  int julian{0};   // 1..365 (kJulianNoLeap) or 0..365 (kJulianZeroBased)
  int time_sec{7200};
};

struct PosixTzRule {
  int std_utoff{0};
  int dst_utoff{0};
  bool has_dst{false};
  PosixTransitionRule start;
  PosixTransitionRule end;
};

struct TzifZone {
  std::vector<int64_t> transitions;
  std::vector<uint8_t> transition_types;
  std::vector<int> type_utoffs;
  std::optional<PosixTzRule> posix_rule;
};

bool IsAsciiAlpha(char c) noexcept {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

bool IsAsciiDigit(char c) noexcept { return c >= '0' && c <= '9'; }

bool SkipDesignation(std::string_view spec, size_t& pos) noexcept {
  if (pos >= spec.size()) {
    return false;
  }
  if (spec[pos] == '<') {
    ++pos;
    const size_t start = pos;
    while (pos < spec.size() && spec[pos] != '>') {
      ++pos;
    }
    if (pos == start || pos >= spec.size()) {
      return false;
    }
    ++pos;
    return true;
  }
  const size_t start = pos;
  while (pos < spec.size() && IsAsciiAlpha(spec[pos])) {
    ++pos;
  }
  return pos > start;
}

bool ParseUnsignedInt(std::string_view spec, size_t& pos, int max_digits,
                      int& out) noexcept {
  const size_t start = pos;
  int value = 0;
  while (pos < spec.size() && IsAsciiDigit(spec[pos]) &&
         std::cmp_less(pos - start, max_digits)) {
    value = (value * 10) + (spec[pos] - '0');
    ++pos;
  }
  if (pos == start) {
    return false;
  }
  out = value;
  return true;
}

// Parses [+|-]hh[:mm[:ss]] with hours in [0, max_hours].
bool ParsePosixOffset(std::string_view spec, size_t& pos, int max_hours,
                      int& out_seconds) noexcept {
  int sign = 1;
  if (pos < spec.size() && (spec[pos] == '+' || spec[pos] == '-')) {
    sign = (spec[pos] == '-') ? -1 : 1;
    ++pos;
  }
  int hours = 0;
  if (!ParseUnsignedInt(spec, pos, 3, hours) || hours > max_hours) {
    return false;
  }
  int minutes = 0;
  int seconds = 0;
  if (pos < spec.size() && spec[pos] == ':') {
    ++pos;
    if (!ParseUnsignedInt(spec, pos, 2, minutes) || minutes > 59) {
      return false;
    }
    if (pos < spec.size() && spec[pos] == ':') {
      ++pos;
      if (!ParseUnsignedInt(spec, pos, 2, seconds) || seconds > 59) {
        return false;
      }
    }
  }
  out_seconds = sign * ((hours * 3600) + (minutes * 60) + seconds);
  return true;
}

bool ParsePosixTransition(std::string_view spec, size_t& pos,
                          PosixTransitionRule& out) noexcept {
  if (pos >= spec.size()) {
    return false;
  }
  if (spec[pos] == 'M' || spec[pos] == 'm') {
    ++pos;
    int m = 0;
    int w = 0;
    int d = 0;
    if (!ParseUnsignedInt(spec, pos, 2, m) || m < 1 || m > 12 ||
        pos >= spec.size() || spec[pos] != '.') {
      return false;
    }
    ++pos;
    if (!ParseUnsignedInt(spec, pos, 1, w) || w < 1 || w > 5 ||
        pos >= spec.size() || spec[pos] != '.') {
      return false;
    }
    ++pos;
    if (!ParseUnsignedInt(spec, pos, 1, d) || d < 0 || d > 6) {
      return false;
    }
    out.kind = PosixTransitionRule::Kind::kMonthWeekDay;
    out.month = m;
    out.week = w;
    out.weekday = d;
  } else if (spec[pos] == 'J' || spec[pos] == 'j') {
    ++pos;
    int j = 0;
    if (!ParseUnsignedInt(spec, pos, 3, j) || j < 1 || j > 365) {
      return false;
    }
    out.kind = PosixTransitionRule::Kind::kJulianNoLeap;
    out.julian = j;
  } else {
    int j = 0;
    if (!ParseUnsignedInt(spec, pos, 3, j) || j < 0 || j > 365) {
      return false;
    }
    out.kind = PosixTransitionRule::Kind::kJulianZeroBased;
    out.julian = j;
  }
  out.time_sec = 7200;
  if (pos < spec.size() && spec[pos] == '/') {
    ++pos;
    if (!ParsePosixOffset(spec, pos, 167, out.time_sec)) {
      return false;
    }
  }
  return true;
}

std::optional<PosixTzRule> ParsePosixTz(std::string_view spec) noexcept {
  if (spec.empty()) {
    return std::nullopt;
  }
  size_t pos = 0;
  if (!SkipDesignation(spec, pos)) {
    return std::nullopt;
  }
  int std_posix_offset = 0;
  if (!ParsePosixOffset(spec, pos, 167, std_posix_offset)) {
    return std::nullopt;
  }
  PosixTzRule rule;
  // POSIX TZ offsets are west-positive; UTC offsets are east-positive.
  rule.std_utoff = -std_posix_offset;
  if (pos == spec.size()) {
    rule.has_dst = false;
    return rule;
  }
  if (!SkipDesignation(spec, pos)) {
    return std::nullopt;
  }
  if (pos < spec.size() && spec[pos] != ',') {
    int dst_posix_offset = 0;
    if (!ParsePosixOffset(spec, pos, 167, dst_posix_offset)) {
      return std::nullopt;
    }
    rule.dst_utoff = -dst_posix_offset;
  } else {
    rule.dst_utoff = rule.std_utoff + 3600;
  }
  if (pos >= spec.size() || spec[pos] != ',') {
    return std::nullopt;
  }
  ++pos;
  if (!ParsePosixTransition(spec, pos, rule.start)) {
    return std::nullopt;
  }
  if (pos >= spec.size() || spec[pos] != ',') {
    return std::nullopt;
  }
  ++pos;
  if (!ParsePosixTransition(spec, pos, rule.end) || pos != spec.size()) {
    return std::nullopt;
  }
  rule.has_dst = true;
  return rule;
}

int64_t TransitionUtcForYear(const PosixTransitionRule& r, int64_t year,
                             int base_utoff) noexcept {
  int64_t days = 0;
  switch (r.kind) {
    case PosixTransitionRule::Kind::kJulianNoLeap: {
      const int day_of_year =
          (r.julian <= 59 || !IsLeapYear(year)) ? (r.julian - 1) : r.julian;
      days = DaysFromCivil(year, 1, 1) + day_of_year;
      break;
    }
    case PosixTransitionRule::Kind::kJulianZeroBased:
      days = DaysFromCivil(year, 1, 1) + r.julian;
      break;
    case PosixTransitionRule::Kind::kMonthWeekDay: {
      const int64_t first_day =
          DaysFromCivil(year, static_cast<unsigned>(r.month), 1);
      const int first_wd = WeekdayFromDays(first_day);
      const int delta = (r.weekday - first_wd + 7) % 7;
      int dom = 1 + delta + ((r.week - 1) * 7);
      const int dim =
          static_cast<int>(DaysInMonth(year, static_cast<unsigned>(r.month)));
      if (dom > dim) {
        dom -= 7;
      }
      days = first_day + (dom - 1);
      break;
    }
  }
  return (days * 86400) + static_cast<int64_t>(r.time_sec) - base_utoff;
}

int EvaluatePosixTz(const PosixTzRule& rule, int64_t utc_sec) noexcept {
  if (!rule.has_dst) {
    return rule.std_utoff;
  }
  const int64_t year = YearFromUtcSeconds(utc_sec);
  const int64_t start_cur =
      TransitionUtcForYear(rule.start, year, rule.std_utoff);
  const int64_t end_cur = TransitionUtcForYear(rule.end, year, rule.dst_utoff);
  if (start_cur <= end_cur) {
    // Northern Hemisphere (or permanent DST): DST holds in [start(y), end(y)).
    // Check adjacent years so transitions with negative or >=24h times that
    // cross a calendar-year boundary are still classified accurately.
    for (int64_t y = year - 1; y <= year + 1; ++y) {
      const int64_t s = TransitionUtcForYear(rule.start, y, rule.std_utoff);
      const int64_t e = TransitionUtcForYear(rule.end, y, rule.dst_utoff);
      if (utc_sec >= s && utc_sec < e) {
        return rule.dst_utoff;
      }
    }
    return rule.std_utoff;
  }
  // Southern Hemisphere: standard time holds in [end(y), start(y)).
  for (int64_t y = year - 1; y <= year + 1; ++y) {
    const int64_t e = TransitionUtcForYear(rule.end, y, rule.dst_utoff);
    const int64_t s = TransitionUtcForYear(rule.start, y, rule.std_utoff);
    if (utc_sec >= e && utc_sec < s) {
      return rule.std_utoff;
    }
  }
  return rule.dst_utoff;
}

uint32_t ReadBeU32(const uint8_t* p) noexcept {
  return (static_cast<uint32_t>(p[0]) << 24) |
         (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
}

int32_t ReadBeI32(const uint8_t* p) noexcept {
  return static_cast<int32_t>(ReadBeU32(p));
}

int64_t ReadBeI64(const uint8_t* p) noexcept {
  const uint64_t hi = ReadBeU32(p);
  const uint64_t lo = ReadBeU32(p + 4);
  return static_cast<int64_t>((hi << 32) | lo);
}

struct TzifHeader {
  uint8_t version{0};
  uint32_t isutcnt{0};
  uint32_t isstdcnt{0};
  uint32_t leapcnt{0};
  uint32_t timecnt{0};
  uint32_t typecnt{0};
  uint32_t charcnt{0};
};

bool ParseTzifHeader(const std::vector<uint8_t>& data, size_t offset,
                     TzifHeader& out) noexcept {
  if (offset > data.size() || data.size() - offset < 44) {
    return false;
  }
  const uint8_t* p = data.data() + offset;
  if (p[0] != 'T' || p[1] != 'Z' || p[2] != 'i' || p[3] != 'f') {
    return false;
  }
  out.version = p[4];
  out.isutcnt = ReadBeU32(p + 20);
  out.isstdcnt = ReadBeU32(p + 24);
  out.leapcnt = ReadBeU32(p + 28);
  out.timecnt = ReadBeU32(p + 32);
  out.typecnt = ReadBeU32(p + 36);
  out.charcnt = ReadBeU32(p + 40);
  return out.typecnt >= 1;
}

uint64_t TzifBodySize(const TzifHeader& h, bool wide_times) noexcept {
  const uint64_t time_bytes = wide_times ? 8ULL : 4ULL;
  const uint64_t leap_bytes = wide_times ? 12ULL : 8ULL;
  return (static_cast<uint64_t>(h.timecnt) * (time_bytes + 1ULL)) +
         (static_cast<uint64_t>(h.typecnt) * 6ULL) +
         static_cast<uint64_t>(h.charcnt) +
         (static_cast<uint64_t>(h.leapcnt) * leap_bytes) +
         static_cast<uint64_t>(h.isstdcnt) + static_cast<uint64_t>(h.isutcnt);
}

std::shared_ptr<const TzifZone> ParseTzif(const std::vector<uint8_t>& data) {
  TzifHeader h1;
  if (!ParseTzifHeader(data, 0, h1)) {
    return nullptr;
  }
  size_t block_offset = 44;
  TzifHeader active = h1;
  bool wide_times = false;
  if (h1.version >= '2') {
    const uint64_t v1_body = TzifBodySize(h1, /*wide_times=*/false);
    if (v1_body > data.size() - 44) {
      return nullptr;
    }
    const size_t h2_offset = 44 + static_cast<size_t>(v1_body);
    if (!ParseTzifHeader(data, h2_offset, active)) {
      return nullptr;
    }
    block_offset = h2_offset + 44;
    wide_times = true;
  }
  const uint64_t body_size = TzifBodySize(active, wide_times);
  if (block_offset > data.size() || body_size > data.size() - block_offset) {
    return nullptr;
  }

  auto zone = std::make_shared<TzifZone>();
  zone->transitions.resize(active.timecnt);
  zone->transition_types.resize(active.timecnt);
  zone->type_utoffs.resize(active.typecnt);

  size_t cur = block_offset;
  if (wide_times) {
    for (uint32_t i = 0; i < active.timecnt; ++i) {
      zone->transitions[i] = ReadBeI64(data.data() + cur);
      cur += 8;
    }
  } else {
    for (uint32_t i = 0; i < active.timecnt; ++i) {
      zone->transitions[i] = ReadBeI32(data.data() + cur);
      cur += 4;
    }
  }
  for (uint32_t i = 0; i < active.timecnt; ++i) {
    const uint8_t idx = data[cur++];
    if (idx >= active.typecnt) {
      return nullptr;
    }
    zone->transition_types[i] = idx;
  }
  for (uint32_t i = 0; i < active.typecnt; ++i) {
    zone->type_utoffs[i] = ReadBeI32(data.data() + cur);
    cur += 6;  // int32 utoff + uint8 isdst + uint8 desigidx
  }

  if (wide_times) {
    const size_t footer_offset = block_offset + static_cast<size_t>(body_size);
    if (footer_offset + 2 <= data.size() && data[footer_offset] == '\n') {
      size_t end = footer_offset + 1;
      while (end < data.size() && data[end] != '\n') {
        ++end;
      }
      if (end < data.size() && end > footer_offset + 1) {
        const std::string_view footer(
            reinterpret_cast<const char*>(data.data() + footer_offset + 1),
            end - (footer_offset + 1));
        zone->posix_rule = ParsePosixTz(footer);
      }
    }
  }
  return zone;
}

bool IsValidZoneName(std::string_view name) noexcept {
  if (name.empty() || name.front() == '/' || name.back() == '/') {
    return false;
  }
  if (name == "localtime" || name == "posixrules" ||
      name.starts_with("posix/") || name.starts_with("right/")) {
    return false;
  }
  size_t begin = 0;
  while (begin <= name.size()) {
    const size_t slash = name.find('/', begin);
    const std::string_view part = name.substr(
        begin, slash == std::string_view::npos ? std::string_view::npos
                                               : slash - begin);
    if (part.empty() || part == "." || part == ".." ||
        part.find('\0') != std::string_view::npos) {
      return false;
    }
    if (slash == std::string_view::npos) {
      break;
    }
    begin = slash + 1;
  }
  return true;
}

std::string_view ResolveLegacyZoneAlias(std::string_view name) noexcept {
  // Standard IANA tzdb backward aliases (sorted lexicographically for binary
  // search) so environments without /usr/share/zoneinfo backward symlinks
  // still resolve legacy names consistently.
  static constexpr auto kLegacyAliases =
      std::to_array<std::pair<std::string_view, std::string_view>>({
          {"Africa/Asmera", "Africa/Nairobi"},
          {"Africa/Timbuktu", "Africa/Abidjan"},
          {"America/Argentina/ComodRivadavia", "America/Argentina/Catamarca"},
          {"America/Atka", "America/Adak"},
          {"America/Buenos_Aires", "America/Argentina/Buenos_Aires"},
          {"America/Catamarca", "America/Argentina/Catamarca"},
          {"America/Coral_Harbour", "America/Panama"},
          {"America/Cordoba", "America/Argentina/Cordoba"},
          {"America/Ensenada", "America/Tijuana"},
          {"America/Fort_Wayne", "America/Indiana/Indianapolis"},
          {"America/Godthab", "America/Nuuk"},
          {"America/Indianapolis", "America/Indiana/Indianapolis"},
          {"America/Jujuy", "America/Argentina/Jujuy"},
          {"America/Knox_IN", "America/Indiana/Knox"},
          {"America/Louisville", "America/Kentucky/Louisville"},
          {"America/Mendoza", "America/Argentina/Mendoza"},
          {"America/Montreal", "America/Toronto"},
          {"America/Nipigon", "America/Toronto"},
          {"America/Pangnirtung", "America/Iqaluit"},
          {"America/Porto_Acre", "America/Rio_Branco"},
          {"America/Rainy_River", "America/Winnipeg"},
          {"America/Rosario", "America/Argentina/Cordoba"},
          {"America/Santa_Isabel", "America/Tijuana"},
          {"America/Shiprock", "America/Denver"},
          {"America/Thunder_Bay", "America/Toronto"},
          {"America/Virgin", "America/Puerto_Rico"},
          {"America/Yellowknife", "America/Edmonton"},
          {"Antarctica/South_Pole", "Pacific/Auckland"},
          {"Arctic/Longyearbyen", "Europe/Berlin"},
          {"Asia/Ashkhabad", "Asia/Ashgabat"},
          {"Asia/Calcutta", "Asia/Kolkata"},
          {"Asia/Chongqing", "Asia/Shanghai"},
          {"Asia/Chungking", "Asia/Shanghai"},
          {"Asia/Dacca", "Asia/Dhaka"},
          {"Asia/Harbin", "Asia/Shanghai"},
          {"Asia/Istanbul", "Europe/Istanbul"},
          {"Asia/Kashgar", "Asia/Urumqi"},
          {"Asia/Katmandu", "Asia/Kathmandu"},
          {"Asia/Macao", "Asia/Macau"},
          {"Asia/Rangoon", "Asia/Yangon"},
          {"Asia/Saigon", "Asia/Ho_Chi_Minh"},
          {"Asia/Tel_Aviv", "Asia/Jerusalem"},
          {"Asia/Thimbu", "Asia/Thimphu"},
          {"Asia/Ujung_Pandang", "Asia/Makassar"},
          {"Asia/Ulan_Bator", "Asia/Ulaanbaatar"},
          {"Atlantic/Faeroe", "Atlantic/Faroe"},
          {"Atlantic/Jan_Mayen", "Europe/Berlin"},
          {"Australia/ACT", "Australia/Sydney"},
          {"Australia/Canberra", "Australia/Sydney"},
          {"Australia/Currie", "Australia/Hobart"},
          {"Australia/LHI", "Australia/Lord_Howe"},
          {"Australia/NSW", "Australia/Sydney"},
          {"Australia/North", "Australia/Darwin"},
          {"Australia/Queensland", "Australia/Brisbane"},
          {"Australia/South", "Australia/Adelaide"},
          {"Australia/Tasmania", "Australia/Hobart"},
          {"Australia/Victoria", "Australia/Melbourne"},
          {"Australia/West", "Australia/Perth"},
          {"Australia/Yancowinna", "Australia/Broken_Hill"},
          {"Brazil/Acre", "America/Rio_Branco"},
          {"Brazil/DeNoronha", "America/Noronha"},
          {"Brazil/East", "America/Sao_Paulo"},
          {"Brazil/West", "America/Manaus"},
          {"Canada/Atlantic", "America/Halifax"},
          {"Canada/Central", "America/Winnipeg"},
          {"Canada/Eastern", "America/Toronto"},
          {"Canada/Mountain", "America/Edmonton"},
          {"Canada/Newfoundland", "America/St_Johns"},
          {"Canada/Pacific", "America/Vancouver"},
          {"Canada/Saskatchewan", "America/Regina"},
          {"Canada/Yukon", "America/Whitehorse"},
          {"Chile/Continental", "America/Santiago"},
          {"Chile/EasterIsland", "Pacific/Easter"},
          {"Cuba", "America/Havana"},
          {"Egypt", "Africa/Cairo"},
          {"Eire", "Europe/Dublin"},
          {"Etc/GMT+0", "Etc/GMT"},
          {"Etc/GMT-0", "Etc/GMT"},
          {"Etc/GMT0", "Etc/GMT"},
          {"Etc/Greenwich", "Etc/GMT"},
          {"Etc/UCT", "Etc/UTC"},
          {"Etc/Universal", "Etc/UTC"},
          {"Etc/Zulu", "Etc/UTC"},
          {"Europe/Kiev", "Europe/Kyiv"},
          {"Europe/Nicosia", "Asia/Nicosia"},
          {"Europe/Tiraspol", "Europe/Chisinau"},
          {"Europe/Uzhgorod", "Europe/Kyiv"},
          {"Europe/Zaporozhye", "Europe/Kyiv"},
          {"GB", "Europe/London"},
          {"GB-Eire", "Europe/London"},
          {"GMT+0", "Etc/GMT"},
          {"GMT-0", "Etc/GMT"},
          {"GMT0", "Etc/GMT"},
          {"Greenwich", "Etc/GMT"},
          {"Hongkong", "Asia/Hong_Kong"},
          {"Iceland", "Africa/Abidjan"},
          {"Iran", "Asia/Tehran"},
          {"Israel", "Asia/Jerusalem"},
          {"Jamaica", "America/Jamaica"},
          {"Japan", "Asia/Tokyo"},
          {"Kwajalein", "Pacific/Kwajalein"},
          {"Libya", "Africa/Tripoli"},
          {"Mexico/BajaNorte", "America/Tijuana"},
          {"Mexico/BajaSur", "America/Mazatlan"},
          {"Mexico/General", "America/Mexico_City"},
          {"NZ", "Pacific/Auckland"},
          {"NZ-CHAT", "Pacific/Chatham"},
          {"Navajo", "America/Denver"},
          {"PRC", "Asia/Shanghai"},
          {"Pacific/Enderbury", "Pacific/Kanton"},
          {"Pacific/Johnston", "Pacific/Honolulu"},
          {"Pacific/Ponape", "Pacific/Guadalcanal"},
          {"Pacific/Samoa", "Pacific/Pago_Pago"},
          {"Pacific/Truk", "Pacific/Port_Moresby"},
          {"Pacific/Yap", "Pacific/Port_Moresby"},
          {"Poland", "Europe/Warsaw"},
          {"Portugal", "Europe/Lisbon"},
          {"ROC", "Asia/Taipei"},
          {"ROK", "Asia/Seoul"},
          {"Singapore", "Asia/Singapore"},
          {"Turkey", "Europe/Istanbul"},
          {"UCT", "Etc/UTC"},
          {"US/Alaska", "America/Anchorage"},
          {"US/Aleutian", "America/Adak"},
          {"US/Arizona", "America/Phoenix"},
          {"US/Central", "America/Chicago"},
          {"US/East-Indiana", "America/Indiana/Indianapolis"},
          {"US/Eastern", "America/New_York"},
          {"US/Hawaii", "Pacific/Honolulu"},
          {"US/Indiana-Starke", "America/Indiana/Knox"},
          {"US/Michigan", "America/Detroit"},
          {"US/Mountain", "America/Denver"},
          {"US/Pacific", "America/Los_Angeles"},
          {"US/Samoa", "Pacific/Pago_Pago"},
          {"Universal", "Etc/UTC"},
          {"W-SU", "Europe/Moscow"},
          {"Zulu", "Etc/UTC"},
      });
  const auto* const it =
      std::lower_bound(kLegacyAliases.begin(), kLegacyAliases.end(), name,
                       [](const auto& entry, std::string_view key) {
                         return entry.first < key;
                       });
  if (it != kLegacyAliases.end() && it->first == name) {
    return it->second;
  }
  return {};
}

std::shared_ptr<const TzifZone> LoadTzifZone(std::string_view name) {
  if (!IsValidZoneName(name)) {
    return nullptr;
  }
  std::string path = "/usr/share/zoneinfo/";
  ReserveGeometric(path, name.size());
  path.append(name);
  std::error_code ec;
  if (!std::filesystem::is_regular_file(path, ec) || ec) {
    const std::string_view canonical = ResolveLegacyZoneAlias(name);
    if (canonical.empty()) {
      return nullptr;
    }
    path = "/usr/share/zoneinfo/";
    path.append(canonical);
    ec.clear();
    if (!std::filesystem::is_regular_file(path, ec) || ec) {
      return nullptr;
    }
  }
  constexpr uintmax_t kMaxTzifBytes = uintmax_t{1} << 20;
  const uintmax_t file_size = std::filesystem::file_size(path, ec);
  if (ec || file_size < 44 || file_size > kMaxTzifBytes) {
    return nullptr;
  }
  std::ifstream in(path, std::ios::binary);
  if (!in.is_open()) {
    return nullptr;
  }
  std::vector<uint8_t> bytes(static_cast<size_t>(file_size));
  in.read(reinterpret_cast<char*>(bytes.data()),
          static_cast<std::streamsize>(bytes.size()));
  if (!in || static_cast<size_t>(in.gcount()) != bytes.size()) {
    return nullptr;
  }
  return ParseTzif(bytes);
}

std::shared_ptr<const TzifZone> FindTzifZoneCached(std::string_view name) {
  if (!IsValidZoneName(name)) {
    return nullptr;
  }
  static std::mutex mu;
  static std::unordered_map<std::string, std::shared_ptr<const TzifZone>,
                            ZoneNameHash, std::equal_to<>>
      cache;
  // Cap the negative cache for unknown names just like the macOS branch:
  // SQL literals can supply arbitrary syntactically valid unknown zone names,
  // so storing them unboundedly in `cache` would leak memory over time.
  constexpr size_t kMaxUnknownZones = 1024;
  constexpr size_t kMaxUnknownZoneNameBytes = 128;
  static std::unordered_set<std::string, ZoneNameHash, std::equal_to<>> unknown;
  {
    std::scoped_lock lock(mu);
    const auto it = cache.find(name);
    if (it != cache.end()) {
      return it->second;
    }
    if (unknown.contains(name)) {
      return nullptr;
    }
  }
  // Never hold the cache mutex while reading/parsing TZif from disk (T2104).
  std::shared_ptr<const TzifZone> loaded = LoadTzifZone(name);
  if (loaded == nullptr) {
    if (name.size() <= kMaxUnknownZoneNameBytes) {
      std::scoped_lock lock(mu);
      if (unknown.size() >= kMaxUnknownZones) {
        unknown.clear();
      }
      unknown.emplace(name);
    }
    return nullptr;
  }
  std::scoped_lock lock(mu);
  return cache.emplace(std::string(name), std::move(loaded)).first->second;
}

int OffsetAtUtc(const TzifZone& zone, int64_t utc_sec) noexcept {
  if (zone.transitions.empty()) {
    if (zone.posix_rule.has_value()) {
      return EvaluatePosixTz(*zone.posix_rule, utc_sec);
    }
    return zone.type_utoffs[0];
  }
  if (utc_sec < zone.transitions.front()) {
    return zone.type_utoffs[0];
  }
  if (utc_sec >= zone.transitions.back() && zone.posix_rule.has_value()) {
    return EvaluatePosixTz(*zone.posix_rule, utc_sec);
  }
  const auto it = std::upper_bound(zone.transitions.begin(),
                                   zone.transitions.end(), utc_sec);
  const size_t idx = static_cast<size_t>((it - zone.transitions.begin()) - 1);
  return zone.type_utoffs[zone.transition_types[idx]];
}

}  // namespace

bool IsKnownTimeZone(std::string_view name) noexcept {
  try {
    return !name.empty() && FindTzifZoneCached(name) != nullptr;
  } catch (...) {
    return false;
  }
}

std::optional<int> TimeZoneOffsetAtLocalTime(std::string_view name, int year,
                                             unsigned month, unsigned day,
                                             int hour, int minute, int second,
                                             bool at_utc) {
  if (name.empty()) {
    return std::nullopt;
  }
  try {
    const std::shared_ptr<const TzifZone> zone = FindTzifZoneCached(name);
    if (zone == nullptr) {
      return std::nullopt;
    }
    const std::optional<int64_t> local =
        LocalSeconds(year, month, day, hour, minute, second);
    if (!local.has_value()) {
      return std::nullopt;  // T2094: invalid civil date, not a zone miss
    }
    if (at_utc) {
      return OffsetAtUtc(*zone, *local);
    }
    // UTC offsets lie within +-1 day, so the instant `local` denotes falls in
    // (local - 1d, local + 1d); the offsets at both ends bracket any single
    // transition affecting it.
    const int before = OffsetAtUtc(*zone, *local - 86400);
    const int after = OffsetAtUtc(*zone, *local + 86400);
    if (before == after) {
      return before;
    }
    if (OffsetAtUtc(*zone, *local - before) == before) {
      return before;  // unique in the earlier period, or ambiguous: earlier
    }
    if (OffsetAtUtc(*zone, *local - after) == after) {
      return after;  // unique in the later period
    }
    return before;  // nonexistent (gap): offset in force before the gap
  } catch (...) {
    return std::nullopt;
  }
}

#else

namespace {
// T2093: mirror the macOS branch's name cache. std::chrono::tzdb is a
// process-wide singleton; unknown names cache as nullptr so repeated lookups
// of a bad name cost a hash probe instead of another locate_zone search.
//
// T2096: only std::runtime_error from locate_zone means "unknown zone".
// Anything else (bad_alloc, tzdb load failure) is a transient/infra error
// and now propagates instead of being laundered into kInvalidArgument by
// callers such as type/date.cpp.
//
// reload_tzdb() leaves an equal-version database untouched and prepends a
// new version without invalidating old pointers. Invalidate cached lookups on
// version changes so callers see the new zone rules.
//
// T2104: never hold the cache mutex while resolving a miss -- locate_zone
// may load and parse the tzdb from disk on first use, so unrelated lookups
// must not queue up behind it (double-checked locking below).
const std::chrono::time_zone* FindZoneCached(std::string_view name) {
  // Intentionally function-local and process-wide: guards the cache and its
  // version (cf. the macOS branch's static mutex).
  static std::mutex mu;
  static std::unordered_map<std::string, const std::chrono::time_zone*,
                            ZoneNameHash, std::equal_to<>>
      cache;
  static std::string cached_version;
  const auto current_version = []() -> std::string {
    try {
      return std::chrono::get_tzdb().version;
    } catch (const std::runtime_error&) {
      return {};  // tzdb unavailable; locate_zone reports "unknown zone"
    }
  };
  for (;;) {
    const std::string version = current_version();
    {
      std::lock_guard<std::mutex> lock(
          mu);  // NOLINT(modernize-use-scoped-lock)
      if (version != cached_version) {
        cache.clear();
        cached_version = version;
      }
      const auto it = cache.find(name);
      if (it != cache.end()) {
        return it->second;
      }
    }
    const std::chrono::time_zone* zone = nullptr;
    try {
      zone = std::chrono::locate_zone(name);
    } catch (const std::runtime_error&) {
      zone = nullptr;  // unknown zone name
    }
    std::lock_guard<std::mutex> lock(mu);  // NOLINT(modernize-use-scoped-lock)
    if (current_version() != version) {
      // A reload raced with resolution; the pointer belongs to the old db,
      // so discard it and start over against the new one.
      continue;
    }
    constexpr size_t kMaxCachedUnknownZones = 1024;
    if (zone == nullptr && cache.size() >= kMaxCachedUnknownZones) {
      return nullptr;
    }
    return cache.emplace(std::string(name), zone).first->second;
  }
}
}  // namespace

bool IsKnownTimeZone(std::string_view name) noexcept {
  try {
    return !name.empty() && FindZoneCached(name) != nullptr;
  } catch (...) {
    return false;
  }
}

std::optional<int> TimeZoneOffsetAtLocalTime(std::string_view name, int year,
                                             unsigned month, unsigned day,
                                             int hour, int minute, int second,
                                             bool at_utc) {
  if (name.empty()) {
    return std::nullopt;
  }
  try {
    const std::chrono::time_zone* zone = FindZoneCached(name);
    if (zone == nullptr) {
      return std::nullopt;
    }
    const std::optional<int64_t> local_epoch =
        LocalSeconds(year, month, day, hour, minute, second);
    if (!local_epoch.has_value()) {
      return std::nullopt;  // T2094: invalid civil date, not a zone miss
    }
    const std::chrono::seconds seconds{*local_epoch};
    if (at_utc) {
      return static_cast<int>(
          zone->get_info(std::chrono::sys_seconds{seconds}).offset.count());
    }
    const std::chrono::local_seconds local{seconds};
    return static_cast<int>(zone->get_info(local).first.offset.count());
  } catch (...) {
    // time_zone.hpp promises "Never throws" for this API (T2095), matching
    // the macOS branch. T2096's "only runtime_error means an unknown zone"
    // rule applies one level down in FindZoneCached/IsKnownTimeZone, which
    // still let genuine infra failures (bad_alloc, tzdb load errors)
    // propagate; here they must become the documented "no offset" result
    // instead of escaping to callers such as type/date.cpp.
    return std::nullopt;
  }
}

#endif

}  // namespace tinylamb::platform
