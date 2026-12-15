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
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/container_util.hpp"
#include "common/platform/endian.hpp"

#ifdef __APPLE__
#include <CoreFoundation/CoreFoundation.h>
#include <dirent.h>
#elif defined(__linux__)
#include <filesystem>
#include <fstream>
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

// Seconds since epoch of a local wall-clock time read as UTC. T2094: reject
// invalid civil fields and years outside [-32767, 32767] before sys_days.
std::optional<int64_t> LocalSeconds(int year, unsigned month, unsigned day,
                                    int hour, int minute, int second) {
  if (year < -32767 || year > 32767 || hour < 0 || hour > 23 || minute < 0 ||
      minute > 59 || second < 0 || second > 60) {
    return std::nullopt;
  }
  const std::chrono::year_month_day ymd{std::chrono::year{year},
                                        std::chrono::month{month},
                                        std::chrono::day{day}};
  if (!ymd.ok()) {
    return std::nullopt;
  }
  const std::chrono::sys_days days{ymd};
  return (static_cast<int64_t>(days.time_since_epoch().count()) * 86400) +
         (static_cast<int64_t>(hour) * 3600) +
         (static_cast<int64_t>(minute) * 60) + second;
}

#if defined(__APPLE__) || defined(__linux__)

template <typename OnPart>
bool WalkZoneComponents(std::string_view name, OnPart&& on_part) {
  if (name.empty() || name.front() == '/' || name.back() == '/') {
    return false;
  }
  size_t begin = 0;
  while (begin <= name.size()) {
    const size_t slash = name.find('/', begin);
    const std::string_view part = name.substr(
        begin, slash == std::string_view::npos ? std::string_view::npos
                                               : slash - begin);
    if (part.empty() || part == "." || part == ".." ||
        part.find('\0') != std::string_view::npos || !on_part(part)) {
      return false;
    }
    if (slash == std::string_view::npos) {
      break;
    }
    begin = slash + 1;
  }
  return true;
}

template <typename ZonePtr, typename LoadFn>
ZonePtr LookupZoneCached(std::string_view name, LoadFn&& load) {
  static std::mutex mu;
  static std::unordered_map<std::string, ZonePtr, ZoneNameHash, std::equal_to<>>
      cache;
  constexpr size_t kMaxUnknownZones = 1024;
  constexpr size_t kMaxUnknownZoneNameBytes = 128;
  static std::unordered_set<std::string, ZoneNameHash, std::equal_to<>> unknown;
  {
    std::scoped_lock lock(mu);
    if (const auto it = cache.find(name); it != cache.end()) {
      return it->second;
    }
    if (unknown.contains(name)) {
      return {};
    }
  }
  // Never hold `mu` across filesystem/CoreFoundation zone loading.
  ZonePtr loaded = load(name);
  if (loaded == nullptr) {
    if (name.size() <= kMaxUnknownZoneNameBytes) {
      std::scoped_lock lock(mu);
      if (unknown.size() >= kMaxUnknownZones) {
        unknown.clear();
      }
      unknown.emplace(name);
    }
    return {};
  }
  std::scoped_lock lock(mu);
  if (const auto it = cache.find(name); it != cache.end()) {
#ifdef __APPLE__
    CFRelease(loaded);
#endif
    return it->second;
  }
  return cache.emplace(std::string(name), std::move(loaded)).first->second;
}

#endif

#ifdef __APPLE__

struct CfRelease {
  void operator()(CFTypeRef ref) const {
    if (ref != nullptr) {
      CFRelease(ref);
    }
  }
};

// APFS is case-insensitive and CoreFoundation canonicalizes names ("UTC" ->
// "GMT"), so validate components case-sensitively against /usr/share/zoneinfo.
bool ZoneFileExistsExactCase(std::string_view name) {
  std::string dir = "/usr/share/zoneinfo";
  ReserveGeometric(dir, name.size() + 1);
  return WalkZoneComponents(name, [&](std::string_view part) {
    DIR* handle = ::opendir(dir.c_str());
    if (handle == nullptr) {
      return false;
    }
    bool found = false;
    while (const dirent* entry = ::readdir(handle)) {
      if (part == entry->d_name) {
        found = true;
        break;
      }
    }
    ::closedir(handle);
    if (!found) {
      return false;
    }
    dir += '/';
    dir += part;
    return true;
  });
}

CFTimeZoneRef ResolveZone(std::string_view name) {
  return LookupZoneCached<CFTimeZoneRef>(
      name, [](std::string_view zone_name) -> CFTimeZoneRef {
        if (!ZoneFileExistsExactCase(zone_name)) {
          return nullptr;
        }
        const std::unique_ptr<const void, CfRelease> cf_name(
            CFStringCreateWithBytes(
                kCFAllocatorDefault,
                reinterpret_cast<const UInt8*>(zone_name.data()),
                static_cast<CFIndex>(zone_name.size()), kCFStringEncodingUTF8,
                false));
        if (cf_name == nullptr) {
          return nullptr;
        }
        return CFTimeZoneCreateWithName(kCFAllocatorDefault,
                                        static_cast<CFStringRef>(cf_name.get()),
                                        /*tryAbbrev=*/false);
      });
}

int ZoneOffsetAtUtc(CFTimeZoneRef zone, int64_t unix_seconds) {
  const CFAbsoluteTime at = static_cast<CFAbsoluteTime>(unix_seconds) -
                            kCFAbsoluteTimeIntervalSince1970;
  const int64_t offset =
      static_cast<int64_t>(CFTimeZoneGetSecondsFromGMT(zone, at));
  return static_cast<int>(std::clamp<int64_t>(offset,
                                              std::numeric_limits<int>::min(),
                                              std::numeric_limits<int>::max()));
}

#elif defined(__linux__)

int YearFromUtcSeconds(int64_t utc_sec) noexcept {
  constexpr int64_t kMinDays =
      std::chrono::sys_days{std::chrono::year{-32766} / 1 / 1}
          .time_since_epoch()
          .count();
  constexpr int64_t kMaxDays =
      std::chrono::sys_days{std::chrono::year{32766} / 12 / 31}
          .time_since_epoch()
          .count();
  const int64_t raw_days = (utc_sec / 86400) - (utc_sec % 86400 < 0 ? 1 : 0);
  const std::chrono::sys_days sd{std::chrono::days{
      static_cast<int>(std::clamp(raw_days, kMinDays, kMaxDays))}};
  return static_cast<int>(std::chrono::year_month_day{sd}.year());
}

struct PosixTransitionRule {
  enum class Kind : uint8_t { kJulianNoLeap, kJulianZeroBased, kMonthWeekDay };
  Kind kind{Kind::kMonthWeekDay};
  int month{1};
  int week{1};
  int weekday{0};
  int julian{0};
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

bool SkipDesignation(std::string_view spec, size_t& pos) noexcept {
  if (pos >= spec.size()) {
    return false;
  }
  if (spec[pos] == '<') {
    const size_t close = spec.find('>', pos + 1);
    if (close == std::string_view::npos || close == pos + 1) {
      return false;
    }
    pos = close + 1;
    return true;
  }
  const size_t start = pos;
  while (pos < spec.size() && ((spec[pos] >= 'A' && spec[pos] <= 'Z') ||
                               (spec[pos] >= 'a' && spec[pos] <= 'z'))) {
    ++pos;
  }
  return pos > start;
}

bool ParseBoundedInt(std::string_view spec, size_t& pos, int max_digits,
                     int min_val, int max_val, int& out) noexcept {
  const size_t start = pos;
  int value = 0;
  while (pos < spec.size() && spec[pos] >= '0' && spec[pos] <= '9' &&
         std::cmp_less(pos - start, max_digits)) {
    value = (value * 10) + (spec[pos] - '0');
    ++pos;
  }
  if (pos == start || value < min_val || value > max_val) {
    return false;
  }
  out = value;
  return true;
}

bool ExpectChar(std::string_view spec, size_t& pos, char ch) noexcept {
  if (pos >= spec.size() || spec[pos] != ch) {
    return false;
  }
  ++pos;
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
  int minutes = 0;
  int seconds = 0;
  if (!ParseBoundedInt(spec, pos, 3, 0, max_hours, hours)) {
    return false;
  }
  for (int* field : {&minutes, &seconds}) {
    if (!ExpectChar(spec, pos, ':')) {
      break;
    }
    if (!ParseBoundedInt(spec, pos, 2, 0, 59, *field)) {
      return false;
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
    if (!ParseBoundedInt(spec, pos, 2, 1, 12, out.month) ||
        !ExpectChar(spec, pos, '.') ||
        !ParseBoundedInt(spec, pos, 1, 1, 5, out.week) ||
        !ExpectChar(spec, pos, '.') ||
        !ParseBoundedInt(spec, pos, 1, 0, 6, out.weekday)) {
      return false;
    }
    out.kind = PosixTransitionRule::Kind::kMonthWeekDay;
  } else {
    const bool no_leap = (spec[pos] == 'J' || spec[pos] == 'j');
    if (no_leap) {
      ++pos;
    }
    if (!ParseBoundedInt(spec, pos, 3, no_leap ? 1 : 0, 365, out.julian)) {
      return false;
    }
    out.kind = no_leap ? PosixTransitionRule::Kind::kJulianNoLeap
                       : PosixTransitionRule::Kind::kJulianZeroBased;
  }
  out.time_sec = 7200;
  return !ExpectChar(spec, pos, '/') ||
         ParsePosixOffset(spec, pos, 167, out.time_sec);
}

std::optional<PosixTzRule> ParsePosixTz(std::string_view spec) noexcept {
  size_t pos = 0;
  int std_posix_offset = 0;
  if (spec.empty() || !SkipDesignation(spec, pos) ||
      !ParsePosixOffset(spec, pos, 167, std_posix_offset)) {
    return std::nullopt;
  }
  PosixTzRule rule;
  // POSIX TZ offsets are west-positive; UTC offsets are east-positive.
  rule.std_utoff = -std_posix_offset;
  if (pos == spec.size()) {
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
  if (!ExpectChar(spec, pos, ',') ||
      !ParsePosixTransition(spec, pos, rule.start) ||
      !ExpectChar(spec, pos, ',') ||
      !ParsePosixTransition(spec, pos, rule.end) || pos != spec.size()) {
    return std::nullopt;
  }
  rule.has_dst = true;
  return rule;
}

int64_t TransitionUtcForYear(const PosixTransitionRule& r, int year,
                             int base_utoff) noexcept {
  const std::chrono::year y{year};
  std::chrono::sys_days sd{};
  if (r.kind == PosixTransitionRule::Kind::kMonthWeekDay) {
    const std::chrono::month m{static_cast<unsigned>(r.month)};
    const std::chrono::weekday wd{static_cast<unsigned>(r.weekday)};
    const std::chrono::year_month_weekday ymw{
        y, m, wd[static_cast<unsigned>(r.week)]};
    sd = ymw.ok() ? std::chrono::sys_days{ymw}
                  : std::chrono::sys_days{y / m / wd[std::chrono::last]};
  } else {
    const int doy = (r.kind == PosixTransitionRule::Kind::kJulianNoLeap &&
                     (r.julian <= 59 || !y.is_leap()))
                        ? (r.julian - 1)
                        : r.julian;
    sd = std::chrono::sys_days{y / 1 / 1} + std::chrono::days{doy};
  }
  return (static_cast<int64_t>(sd.time_since_epoch().count()) * 86400) +
         r.time_sec - base_utoff;
}

int EvaluatePosixTz(const PosixTzRule& rule, int64_t utc_sec) noexcept {
  if (!rule.has_dst) {
    return rule.std_utoff;
  }
  const int year = YearFromUtcSeconds(utc_sec);
  const bool north = TransitionUtcForYear(rule.start, year, rule.std_utoff) <=
                     TransitionUtcForYear(rule.end, year, rule.dst_utoff);
  const auto& a = north ? rule.start : rule.end;
  const auto& b = north ? rule.end : rule.start;
  const int a_off = north ? rule.std_utoff : rule.dst_utoff;
  const int b_off = north ? rule.dst_utoff : rule.std_utoff;
  for (int y = year - 1; y <= year + 1; ++y) {
    if (utc_sec >= TransitionUtcForYear(a, y, a_off) &&
        utc_sec < TransitionUtcForYear(b, y, b_off)) {
      return b_off;
    }
  }
  return a_off;
}

template <typename T>
T ReadBe(const uint8_t* p) noexcept {
  std::make_unsigned_t<T> raw{};
  std::memcpy(&raw, p, sizeof(raw));
  if constexpr (sizeof(T) == 4) {
    return static_cast<T>(be32toh(raw));
  } else {
    return static_cast<T>(be64toh(raw));
  }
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
  if (std::memcmp(p, "TZif", 4) != 0) {
    return false;
  }
  out.version = p[4];
  out.isutcnt = ReadBe<uint32_t>(p + 20);
  out.isstdcnt = ReadBe<uint32_t>(p + 24);
  out.leapcnt = ReadBe<uint32_t>(p + 28);
  out.timecnt = ReadBe<uint32_t>(p + 32);
  out.typecnt = ReadBe<uint32_t>(p + 36);
  out.charcnt = ReadBe<uint32_t>(p + 40);
  return out.typecnt >= 1;
}

uint64_t TzifBodySize(const TzifHeader& h, bool wide_times) noexcept {
  return (static_cast<uint64_t>(h.timecnt) *
          ((wide_times ? 8ULL : 4ULL) + 1ULL)) +
         (static_cast<uint64_t>(h.typecnt) * 6ULL) + h.charcnt +
         (static_cast<uint64_t>(h.leapcnt) * (wide_times ? 12ULL : 8ULL)) +
         h.isstdcnt + h.isutcnt;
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
    const size_t h2_offset = 44 + static_cast<size_t>(v1_body);
    if (v1_body > data.size() - 44 ||
        !ParseTzifHeader(data, h2_offset, active)) {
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
  for (uint32_t i = 0; i < active.timecnt; ++i) {
    zone->transitions[i] = wide_times ? ReadBe<int64_t>(data.data() + cur)
                                      : ReadBe<int32_t>(data.data() + cur);
    cur += wide_times ? 8 : 4;
  }
  for (uint32_t i = 0; i < active.timecnt; ++i) {
    const uint8_t idx = data[cur++];
    if (idx >= active.typecnt) {
      return nullptr;
    }
    zone->transition_types[i] = idx;
  }
  for (uint32_t i = 0; i < active.typecnt; ++i) {
    zone->type_utoffs[i] = ReadBe<int32_t>(data.data() + cur);
    cur += 6;
  }
  if (wide_times) {
    const size_t footer_offset = block_offset + static_cast<size_t>(body_size);
    if (footer_offset + 2 <= data.size() && data[footer_offset] == '\n') {
      size_t end = footer_offset + 1;
      while (end < data.size() && data[end] != '\n') {
        ++end;
      }
      if (end < data.size() && end > footer_offset + 1) {
        zone->posix_rule = ParsePosixTz(std::string_view(
            reinterpret_cast<const char*>(data.data() + footer_offset + 1),
            end - (footer_offset + 1)));
      }
    }
  }
  return zone;
}

bool IsValidZoneName(std::string_view name) noexcept {
  if (name == "localtime" || name == "posixrules" ||
      name.starts_with("posix/") || name.starts_with("right/")) {
    return false;
  }
  return WalkZoneComponents(name, [](std::string_view) { return true; });
}

std::string_view ResolveLegacyZoneAlias(std::string_view name) noexcept {
  // Standard IANA tzdb backward aliases packed as "alias=canonical\n".
  static constexpr std::string_view kLegacyAliases =
      "Africa/Asmera=Africa/Nairobi\nAfrica/Timbuktu=Africa/Abidjan\n"
      "America/Argentina/ComodRivadavia=America/Argentina/Catamarca\n"
      "America/Atka=America/Adak\n"
      "America/Buenos_Aires=America/Argentina/Buenos_Aires\n"
      "America/Catamarca=America/Argentina/Catamarca\n"
      "America/Coral_Harbour=America/Panama\n"
      "America/Cordoba=America/Argentina/Cordoba\n"
      "America/Ensenada=America/Tijuana\n"
      "America/Fort_Wayne=America/Indiana/Indianapolis\n"
      "America/Godthab=America/Nuuk\n"
      "America/Indianapolis=America/Indiana/Indianapolis\n"
      "America/Jujuy=America/Argentina/Jujuy\n"
      "America/Knox_IN=America/Indiana/Knox\n"
      "America/Louisville=America/Kentucky/Louisville\n"
      "America/Mendoza=America/Argentina/Mendoza\n"
      "America/Montreal=America/Toronto\nAmerica/Nipigon=America/Toronto\n"
      "America/Pangnirtung=America/Iqaluit\n"
      "America/Porto_Acre=America/Rio_Branco\n"
      "America/Rainy_River=America/Winnipeg\n"
      "America/Rosario=America/Argentina/Cordoba\n"
      "America/Santa_Isabel=America/Tijuana\nAmerica/Shiprock=America/Denver\n"
      "America/Thunder_Bay=America/Toronto\n"
      "America/Virgin=America/Puerto_Rico\n"
      "America/Yellowknife=America/Edmonton\n"
      "Antarctica/South_Pole=Pacific/Auckland\n"
      "Arctic/Longyearbyen=Europe/Berlin\nAsia/Ashkhabad=Asia/Ashgabat\n"
      "Asia/Calcutta=Asia/Kolkata\nAsia/Chongqing=Asia/Shanghai\n"
      "Asia/Chungking=Asia/Shanghai\nAsia/Dacca=Asia/Dhaka\n"
      "Asia/Harbin=Asia/Shanghai\nAsia/Istanbul=Europe/Istanbul\n"
      "Asia/Kashgar=Asia/Urumqi\nAsia/Katmandu=Asia/Kathmandu\n"
      "Asia/Macao=Asia/Macau\nAsia/Rangoon=Asia/Yangon\n"
      "Asia/Saigon=Asia/Ho_Chi_Minh\nAsia/Tel_Aviv=Asia/Jerusalem\n"
      "Asia/Thimbu=Asia/Thimphu\nAsia/Ujung_Pandang=Asia/Makassar\n"
      "Asia/Ulan_Bator=Asia/Ulaanbaatar\nAtlantic/Faeroe=Atlantic/Faroe\n"
      "Atlantic/Jan_Mayen=Europe/Berlin\nAustralia/ACT=Australia/Sydney\n"
      "Australia/Canberra=Australia/Sydney\n"
      "Australia/Currie=Australia/Hobart\nAustralia/LHI=Australia/Lord_Howe\n"
      "Australia/NSW=Australia/Sydney\nAustralia/North=Australia/Darwin\n"
      "Australia/Queensland=Australia/Brisbane\n"
      "Australia/South=Australia/Adelaide\n"
      "Australia/Tasmania=Australia/Hobart\n"
      "Australia/Victoria=Australia/Melbourne\n"
      "Australia/West=Australia/Perth\n"
      "Australia/Yancowinna=Australia/Broken_Hill\n"
      "Brazil/Acre=America/Rio_Branco\nBrazil/DeNoronha=America/Noronha\n"
      "Brazil/East=America/Sao_Paulo\nBrazil/West=America/Manaus\n"
      "Canada/Atlantic=America/Halifax\nCanada/Central=America/Winnipeg\n"
      "Canada/Eastern=America/Toronto\nCanada/Mountain=America/Edmonton\n"
      "Canada/Newfoundland=America/St_Johns\n"
      "Canada/Pacific=America/Vancouver\nCanada/Saskatchewan=America/Regina\n"
      "Canada/Yukon=America/Whitehorse\nChile/Continental=America/Santiago\n"
      "Chile/EasterIsland=Pacific/Easter\nCuba=America/Havana\n"
      "Egypt=Africa/Cairo\nEire=Europe/Dublin\nEtc/GMT+0=Etc/GMT\n"
      "Etc/GMT-0=Etc/GMT\nEtc/GMT0=Etc/GMT\nEtc/Greenwich=Etc/GMT\n"
      "Etc/UCT=Etc/UTC\nEtc/Universal=Etc/UTC\nEtc/Zulu=Etc/UTC\n"
      "Europe/Kiev=Europe/Kyiv\nEurope/Nicosia=Asia/Nicosia\n"
      "Europe/Tiraspol=Europe/Chisinau\nEurope/Uzhgorod=Europe/Kyiv\n"
      "Europe/Zaporozhye=Europe/Kyiv\nGB=Europe/London\n"
      "GB-Eire=Europe/London\nGMT+0=Etc/GMT\nGMT-0=Etc/GMT\nGMT0=Etc/GMT\n"
      "Greenwich=Etc/GMT\nHongkong=Asia/Hong_Kong\nIceland=Africa/Abidjan\n"
      "Iran=Asia/Tehran\nIsrael=Asia/Jerusalem\nJamaica=America/Jamaica\n"
      "Japan=Asia/Tokyo\nKwajalein=Pacific/Kwajalein\nLibya=Africa/Tripoli\n"
      "Mexico/BajaNorte=America/Tijuana\nMexico/BajaSur=America/Mazatlan\n"
      "Mexico/General=America/Mexico_City\nNZ=Pacific/Auckland\n"
      "NZ-CHAT=Pacific/Chatham\nNavajo=America/Denver\nPRC=Asia/Shanghai\n"
      "Pacific/Enderbury=Pacific/Kanton\nPacific/Johnston=Pacific/Honolulu\n"
      "Pacific/Ponape=Pacific/Guadalcanal\nPacific/Samoa=Pacific/Pago_Pago\n"
      "Pacific/Truk=Pacific/Port_Moresby\nPacific/Yap=Pacific/Port_Moresby\n"
      "Poland=Europe/Warsaw\nPortugal=Europe/Lisbon\nROC=Asia/Taipei\n"
      "ROK=Asia/Seoul\nSingapore=Asia/Singapore\nTurkey=Europe/Istanbul\n"
      "UCT=Etc/UTC\nUS/Alaska=America/Anchorage\nUS/Aleutian=America/Adak\n"
      "US/Arizona=America/Phoenix\nUS/Central=America/Chicago\n"
      "US/East-Indiana=America/Indiana/Indianapolis\n"
      "US/Eastern=America/New_York\nUS/Hawaii=Pacific/Honolulu\n"
      "US/Indiana-Starke=America/Indiana/Knox\nUS/Michigan=America/Detroit\n"
      "US/Mountain=America/Denver\nUS/Pacific=America/Los_Angeles\n"
      "US/Samoa=Pacific/Pago_Pago\nUniversal=Etc/UTC\nW-SU=Europe/Moscow\n"
      "Zulu=Etc/UTC\n";
  size_t pos = 0;
  while (pos < kLegacyAliases.size()) {
    const size_t nl = kLegacyAliases.find('\n', pos);
    const std::string_view line = kLegacyAliases.substr(pos, nl - pos);
    const size_t eq = line.find('=');
    if (eq != std::string_view::npos && line.substr(0, eq) == name) {
      return line.substr(eq + 1);
    }
    pos = nl + 1;
  }
  return {};
}

std::shared_ptr<const TzifZone> LoadTzifZone(std::string_view name) {
  if (!IsValidZoneName(name)) {
    return nullptr;
  }
  std::string path = "/usr/share/zoneinfo/";
  path.append(name);
  std::error_code ec;
  if (!std::filesystem::is_regular_file(path, ec) || ec) {
    const std::string_view alias = ResolveLegacyZoneAlias(name);
    if (alias.empty()) {
      return nullptr;
    }
    path.assign("/usr/share/zoneinfo/").append(alias);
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

std::shared_ptr<const TzifZone> ResolveZone(std::string_view name) {
  return IsValidZoneName(name)
             ? LookupZoneCached<std::shared_ptr<const TzifZone>>(name,
                                                                 LoadTzifZone)
             : nullptr;
}

int ZoneOffsetAtUtc(const std::shared_ptr<const TzifZone>& zone_ptr,
                    int64_t utc_sec) noexcept {
  const TzifZone& zone = *zone_ptr;
  if (zone.transitions.empty()) {
    return zone.posix_rule.has_value()
               ? EvaluatePosixTz(*zone.posix_rule, utc_sec)
               : zone.type_utoffs[0];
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

#else

const std::chrono::time_zone* ResolveZone(std::string_view name) {
  static std::mutex mu;
  static std::unordered_map<std::string, const std::chrono::time_zone*,
                            ZoneNameHash, std::equal_to<>>
      cache;
  static std::string cached_version;
  const auto current_version = []() -> std::string {
    try {
      return std::chrono::get_tzdb().version;
    } catch (const std::runtime_error&) {
      return {};
    }
  };
  for (;;) {
    const std::string version = current_version();
    {
      std::scoped_lock lock(mu);
      if (version != cached_version) {
        cache.clear();
        cached_version = version;
      }
      if (const auto it = cache.find(name); it != cache.end()) {
        return it->second;
      }
    }
    const std::chrono::time_zone* zone = nullptr;
    try {
      zone = std::chrono::locate_zone(name);
    } catch (const std::runtime_error&) {
      zone = nullptr;
    }
    std::scoped_lock lock(mu);
    if (current_version() != version) {
      continue;
    }
    constexpr size_t kMaxCachedUnknownZones = 1024;
    if (zone == nullptr && cache.size() >= kMaxCachedUnknownZones) {
      return nullptr;
    }
    return cache.emplace(std::string(name), zone).first->second;
  }
}

#endif

}  // namespace

bool IsKnownTimeZone(std::string_view name) noexcept {
  try {
    return !name.empty() && ResolveZone(name) != nullptr;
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
    const auto zone = ResolveZone(name);
    if (zone == nullptr) {
      return std::nullopt;
    }
    const std::optional<int64_t> local =
        LocalSeconds(year, month, day, hour, minute, second);
    if (!local.has_value()) {
      return std::nullopt;
    }
#if defined(__APPLE__) || defined(__linux__)
    if (at_utc) {
      return ZoneOffsetAtUtc(zone, *local);
    }
    const int before = ZoneOffsetAtUtc(zone, *local - 86400);
    const int after = ZoneOffsetAtUtc(zone, *local + 86400);
    if (before == after || ZoneOffsetAtUtc(zone, *local - before) == before) {
      return before;
    }
    return ZoneOffsetAtUtc(zone, *local - after) == after ? after : before;
#else
    const std::chrono::seconds seconds{*local};
    if (at_utc) {
      return static_cast<int>(
          zone->get_info(std::chrono::sys_seconds{seconds}).offset.count());
    }
    return static_cast<int>(zone->get_info(std::chrono::local_seconds{seconds})
                                .first.offset.count());
#endif
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace tinylamb::platform
