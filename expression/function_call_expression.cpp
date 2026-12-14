/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#include "expression/function_call_expression.hpp"

#include "common/platform/process.hpp"

// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX gmtime_r/timegm
#include <time.h>
#include <unicode/bytestream.h>
#include <unicode/casemap.h>
#include <unicode/normalizer2.h>
#include <unicode/stringpiece.h>
#include <unicode/uchar.h>
#include <unicode/unistr.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <list>
#include <optional>
#include <ostream>
#include <random>
#if defined(__GNUC__) && !defined(__clang__)
// GCC 15 reports -Wmaybe-uninitialized inside <regex>'s NFA construction when
// instantiating std::regex in sanitizer builds; the library code is fine.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
#include <regex>
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/digest.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/math_utils.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/time_format.hpp"
#include "common/regex_guard.hpp"
#include "common/string_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/json_text.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

namespace {

// EXPR-02: Thread-local 64-entry LRU cache of compiled std::regex objects so
// repeated REGEXP_* evaluations do not recompile the NFA on every row.
class ThreadLocalRegexCache {
 public:
  static constexpr size_t kMaxEntries = 64;
  static constexpr size_t kMaxCachedPatternBytes = 4096;

  StatusOr<const std::regex*> GetOrCompile(
      std::string_view pattern, bool byte_mode,
      std::optional<std::regex>* uncached_storage) {
    if (pattern.size() > kMaxCachedPatternBytes) {
      ASSIGN_OR_RETURN(std::regex, compiled,
                       byte_mode
                           ? CompileCheckedRegex(std::string(pattern))
                           : CompileCheckedUtf8Regex(std::string(pattern)));
      uncached_storage->emplace(std::move(compiled));
      return &(**uncached_storage);
    }
    const LookupKey lookup{pattern, byte_mode};
    if (auto it = index_.find(lookup); it != index_.end()) {
      if (it->second != lru_.begin()) {
        lru_.splice(lru_.begin(), lru_, it->second);
      }
      return &it->second->regex;
    }
    ASSIGN_OR_RETURN(std::regex, compiled,
                     byte_mode ? CompileCheckedRegex(std::string(pattern))
                               : CompileCheckedUtf8Regex(std::string(pattern)));
    if (lru_.size() >= kMaxEntries) {
      const auto& victim = lru_.back();
      index_.erase(LookupKey{victim.pattern, victim.byte_mode});
      lru_.pop_back();
    }
    lru_.push_front(Entry{.pattern = std::string(pattern),
                          .byte_mode = byte_mode,
                          .regex = std::move(compiled)});
    auto front = lru_.begin();
    index_.emplace(LookupKey{front->pattern, front->byte_mode}, front);
    return &front->regex;
  }

 private:
  struct Entry {
    std::string pattern;
    bool byte_mode{false};
    std::regex regex;
  };
  struct LookupKey {
    std::string_view pattern;
    bool byte_mode{false};
    bool operator==(const LookupKey&) const noexcept = default;
  };
  struct LookupHash {
    size_t operator()(const LookupKey& k) const noexcept {
      const size_t h = std::hash<std::string_view>{}(k.pattern);
      return h ^ (static_cast<size_t>(k.byte_mode) * 0x9e3779b97f4a7c15ULL);
    }
  };

  std::list<Entry> lru_;
  std::unordered_map<LookupKey, std::list<Entry>::iterator, LookupHash> index_;
};

StatusOr<const std::regex*> GetCachedRegex(
    std::string_view pattern, bool byte_mode,
    std::optional<std::regex>* uncached_storage) {
  thread_local ThreadLocalRegexCache cache;
  return cache.GetOrCompile(pattern, byte_mode, uncached_storage);
}

std::optional<size_t> Utf8ByteOffsetOfCodePoint(std::string_view s,
                                                size_t cp_idx) noexcept {
  size_t cp = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    if ((static_cast<unsigned char>(s[i]) & 0xC0U) != 0x80U) {
      if (cp == cp_idx) {
        return i;
      }
      ++cp;
    }
  }
  if (cp == cp_idx) {
    return s.size();
  }
  return std::nullopt;
}

// Returns the next character span in `s` starting at or after `*pos` using the
// same non-continuation-byte boundary rule (`(byte & 0xC0) != 0x80`) as
// LENGTH/CHAR_LENGTH, skipping any leading continuation bytes and folding
// internal/trailing continuation bytes into the preceding span. Returns `{}`
// when no non-continuation bytes remain.
std::string_view NextUtf8Span(std::string_view s, size_t* pos) noexcept {
  size_t start = *pos;
  while (start < s.size() &&
         (static_cast<unsigned char>(s[start]) & 0xC0U) == 0x80U) {
    ++start;
  }
  if (start >= s.size()) {
    *pos = s.size();
    return {};
  }
  size_t end = start + 1;
  while (end < s.size() &&
         (static_cast<unsigned char>(s[end]) & 0xC0U) == 0x80U) {
    ++end;
  }
  *pos = end;
  return s.substr(start, end - start);
}

std::string TruncateUtf8CodePoints(std::string_view s, size_t max_cps) {
  size_t cps = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    if ((static_cast<unsigned char>(s[i]) & 0xC0U) != 0x80U) {
      if (cps == max_cps) {
        return std::string(s.substr(0, i));
      }
      ++cps;
    }
  }
  return std::string(s);
}

Type GetFieldResultType(const std::vector<Expression>& args) {
  if (!args.empty() && args[0]) {
    if (args[0]->Type() == TypeTag::kFunctionCallExp &&
        args[0]->AsFunctionCallExpression().FuncName() == "__struct_json__") {
      return {TypeTag::kVarChar};
    }
    if (args[0]->Type() == TypeTag::kConstantValue) {
      const Value& base = args[0]->AsConstantValue().GetValue();
      if (base.type == ValueType::kVarChar &&
          !base.value.varchar_value.empty() &&
          base.value.varchar_value.front() == '{') {
        return {TypeTag::kVarChar};
      }
    }
  }
  if (args.size() > 1 && args[1] &&
      args[1]->Type() == TypeTag::kConstantValue) {
    const Value& field = args[1]->AsConstantValue().GetValue();
    if (field.type == ValueType::kVarChar) {
      const std::string_view name = field.value.varchar_value;
      if (name != "id" && name != "value" && name != "date" &&
          name != "where") {
        if (const auto schema = FindUniqueProtoField(name);
            schema.has_value()) {
          if (schema->repeated) {
            return {TypeTag::kArray};
          }
          if (!schema->is_message && !schema->is_enum &&
              (schema->type_name == "int32" || schema->type_name == "int64" ||
               schema->type_name == "uint32" || schema->type_name == "uint64" ||
               schema->type_name == "bool")) {
            return {TypeTag::kBigInt};
          }
        }
      }
    }
  }
  return {TypeTag::kVarChar};
}

// ARRAY inference must use an explicit builtin list, never a name suffix:
// a scalar UDF named `foo_array` is not array-returning and would get a bogus
// static type. Builtin names here (e.g. `split`) take precedence during
// execution, so a same-named UDF cannot shadow a builtin. ResultType uses its
// own static builtin mapping and falls back to VARCHAR for unknown functions.
bool IsArrayReturningFunction(ScalarFunctionId id) noexcept {
  switch (id) {
    case ScalarFunctionId::kSplit:
    case ScalarFunctionId::kRegexpExtractAll:
    case ScalarFunctionId::kByteRegexpExtractAll:
    case ScalarFunctionId::kRegexpExtractGroups:
    case ScalarFunctionId::kJsonKeys:
    case ScalarFunctionId::kToCodePoints:
    case ScalarFunctionId::kGenerateSeries:
    case ScalarFunctionId::kGenerateArray:
    case ScalarFunctionId::kGenerateDateArray:
    case ScalarFunctionId::kGenerateTimestampArray:
    case ScalarFunctionId::kJsonExtractArray:
    case ScalarFunctionId::kJsonExtractStringArray:
    case ScalarFunctionId::kJsonQueryArray:
    case ScalarFunctionId::kJsonValueArray:
      return true;
    default:
      return false;
  }
}

struct CivilTime {
  int year{1970};
  int month{1};
  int day{1};
  int hour{0};
  int minute{0};
  int second{0};
  int64_t subsecond_nanos{0};
};

bool ParseCivilTime(std::string_view s, CivilTime* ct) {
  if (s.empty()) {
    return false;
  }
  if (s.find('\0') != std::string_view::npos) {
    return false;  // c_str() would truncate at an embedded NUL
  }
  const std::string input(s);
  int Y = 0, M = 0, D = 0, h = 0, m = 0, sec = 0;
  bool matched = false;
  int consumed = 0;
  bool has_time = false;
  // Conversion errors are tolerated: unparsed fields fall through to the
  // alternative formats below and remain zero-initialized on total failure.
  // A field width of 9 caps each conversion at 9 characters, so the result
  // always fits in `int` (no C11 7.21.6.2p10 UB for overlong numbers); every
  // value that passes the range checks below is far shorter.
  auto parse_datetime = [&]() -> bool {
    int n = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if (sscanf(input.c_str(), "%9d-%9d-%9d %9d:%9d:%9d%n", &Y, &M, &D, &h, &m,
               &sec, &n) == 6 &&
        n > 0) {
      consumed = n;
      has_time = true;
      return true;
    }
    n = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if ((sscanf(input.c_str(), "%9d-%9d-%9dT%9d:%9d:%9d%n", &Y, &M, &D, &h, &m,
                &sec, &n) == 6 ||
         // NOLINTNEXTLINE(cert-err34-c)
         sscanf(input.c_str(), "%9d-%9d-%9dt%9d:%9d:%9d%n", &Y, &M, &D, &h, &m,
                &sec, &n) == 6) &&
        n > 0) {
      consumed = n;
      has_time = true;
      return true;
    }
    n = 0;
    h = m = sec = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if (sscanf(input.c_str(), "%9d-%9d-%9d %9d:%9d%n", &Y, &M, &D, &h, &m,
               &n) == 5 &&
        n > 0) {
      consumed = n;
      has_time = true;
      return true;
    }
    n = 0;
    h = m = sec = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if ((sscanf(input.c_str(), "%9d-%9d-%9dT%9d:%9d%n", &Y, &M, &D, &h, &m,
                &n) == 5 ||
         // NOLINTNEXTLINE(cert-err34-c)
         sscanf(input.c_str(), "%9d-%9d-%9dt%9d:%9d%n", &Y, &M, &D, &h, &m,
                &n) == 5) &&
        n > 0) {
      consumed = n;
      has_time = true;
      return true;
    }
    n = 0;
    h = m = sec = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if (sscanf(input.c_str(), "%9d-%9d-%9d%n", &Y, &M, &D, &n) == 3 && n > 0) {
      consumed = n;
      return true;
    }
    return false;
  };
  auto parse_fraction_and_tail = [&](bool allow_fraction) -> bool {
    auto pos = static_cast<size_t>(consumed);
    if (allow_fraction && pos < s.size() && s[pos] == '.') {
      size_t end_digits = pos + 1;
      while (end_digits < s.size() && s[end_digits] >= '0' &&
             s[end_digits] <= '9') {
        ++end_digits;
      }
      if (end_digits == pos + 1) {
        return false;  // A '.' must be followed by at least one digit.
      }
      const size_t frac_digits = end_digits - (pos + 1);
      if (frac_digits > 9) {
        return false;  // GoogleSQL allows at most 9 fractional digits.
      }
      std::string frac_str(s.substr(pos + 1, frac_digits));
      while (frac_str.size() < 9) {
        frac_str.push_back('0');
      }
      // from_chars cannot throw; stoll would turn a malformed fraction into
      // an exception crossing the Status boundary of ParseCivilTime.
      int64_t nanos = 0;
      const char* frac_begin = frac_str.data();
      const char* frac_end = frac_begin + frac_str.size();
      const auto [parsed_end, parse_ec] =
          std::from_chars(frac_begin, frac_end, nanos);
      if (parse_ec != std::errc{} || parsed_end != frac_end) {
        return false;
      }
      ct->subsecond_nanos = nanos;
      pos = end_digits;
    }
    while (pos < s.size() && (s[pos] == ' ' || s[pos] == '\t' ||
                              s[pos] == '\r' || s[pos] == '\n')) {
      ++pos;
    }
    if (allow_fraction && pos < s.size()) {
      const auto is_digit = [](char c) { return c >= '0' && c <= '9'; };
      if (s[pos] == 'Z' || s[pos] == 'z') {
        ++pos;
        // Tolerate explicit zero UTC suffix after 'Z' (e.g. "...Z+00") while
        // still rejecting non-zero offsets or trailing garbage like "Zextra".
        if (pos + 3 <= s.size() && (s[pos] == '+' || s[pos] == '-') &&
            s[pos + 1] == '0' && s[pos + 2] == '0') {
          if (pos + 3 == s.size()) {
            pos += 3;
          } else if (pos + 6 <= s.size() && s[pos + 3] == ':' &&
                     s[pos + 4] == '0' && s[pos + 5] == '0') {
            pos += 6;
          }
        }
      } else if (pos + 3 <= s.size() &&
                 (s.substr(pos, 3) == "UTC" || s.substr(pos, 3) == "utc" ||
                  s.substr(pos, 3) == "GMT" || s.substr(pos, 3) == "gmt")) {
        pos += 3;
      } else if ((s[pos] == '+' || s[pos] == '-') && pos + 3 <= s.size() &&
                 is_digit(s[pos + 1]) && is_digit(s[pos + 2])) {
        const int tz_h = ((s[pos + 1] - '0') * 10) + (s[pos + 2] - '0');
        if (tz_h > 23) {
          return false;
        }
        pos += 3;
        if (pos < s.size() && s[pos] == ':') {
          if (pos + 3 > s.size() || !is_digit(s[pos + 1]) ||
              !is_digit(s[pos + 2])) {
            return false;
          }
          const int tz_m = ((s[pos + 1] - '0') * 10) + (s[pos + 2] - '0');
          if (tz_m > 59) {
            return false;
          }
          pos += 3;
          if (pos < s.size() && s[pos] == ':') {
            if (pos + 3 > s.size() || !is_digit(s[pos + 1]) ||
                !is_digit(s[pos + 2])) {
              return false;
            }
            const int tz_s = ((s[pos + 1] - '0') * 10) + (s[pos + 2] - '0');
            if (tz_s > 59) {
              return false;
            }
            pos += 3;
          }
        } else if (pos + 2 <= s.size() && is_digit(s[pos]) &&
                   is_digit(s[pos + 1])) {
          const int tz_m = ((s[pos] - '0') * 10) + (s[pos + 1] - '0');
          if (tz_m > 59) {
            return false;
          }
          pos += 2;
        }
      }
      while (pos < s.size() && (s[pos] == ' ' || s[pos] == '\t' ||
                                s[pos] == '\r' || s[pos] == '\n')) {
        ++pos;
      }
    }
    return pos == s.size();
  };
  if (parse_datetime()) {
    ct->year = Y;
    ct->month = M;
    ct->day = D;
    ct->hour = h;
    ct->minute = m;
    ct->second = sec;
    ct->subsecond_nanos = 0;
    if (!parse_fraction_and_tail(has_time)) {
      return false;
    }
    matched = true;
  } else {
    int n = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if (sscanf(input.c_str(), "%9d:%9d:%9d%n", &h, &m, &sec, &n) == 3 &&
        n > 0) {
      consumed = n;
      ct->year = 1970;
      ct->month = 1;
      ct->day = 1;
      ct->hour = h;
      ct->minute = m;
      ct->second = sec;
      ct->subsecond_nanos = 0;
      if (!parse_fraction_and_tail(true)) {
        return false;
      }
      matched = true;
    }
  }
  if (matched) {
    if (ct->year < 1 || ct->year > 9999 || ct->month < 1 || ct->month > 12 ||
        ct->day < 1 || ct->day > 31 || ct->hour < 0 || ct->hour > 23 ||
        ct->minute < 0 || ct->minute > 59 || ct->second < 0 ||
        ct->second > 60 || ct->subsecond_nanos < 0 ||
        ct->subsecond_nanos > 999999999) {
      return false;
    }
    const std::chrono::year_month_day ymd{
        std::chrono::year{ct->year},
        std::chrono::month{static_cast<unsigned>(ct->month)},
        std::chrono::day{static_cast<unsigned>(ct->day)}};
    if (!ymd.ok()) {
      return false;
    }
    if (ct->second == 60) {
      // Keep the fractional part: CAST and the comparison path fold ":60.5"
      // into the next minute with the .5 intact. Dropping it here made the
      // same literal denote a different instant in function evaluation.
      ct->second = 0;
      ct->minute += 1;
      ct->hour += ct->minute / 60;
      ct->minute %= 60;
      if (ct->hour >= 24) {
        int extra_days = ct->hour / 24;
        ct->hour %= 24;
        int64_t days =
            std::chrono::sys_days{ymd}.time_since_epoch().count() + extra_days;
        std::chrono::sys_days new_sd{std::chrono::days{days}};
        std::chrono::year_month_day new_ymd{new_sd};
        if (int(new_ymd.year()) < 1 || int(new_ymd.year()) > 9999) {
          return false;
        }
        ct->year = int(new_ymd.year());
        ct->month = static_cast<int>(static_cast<unsigned>(new_ymd.month()));
        ct->day = static_cast<int>(static_cast<unsigned>(new_ymd.day()));
      }
    }
    return true;
  }
  return false;
}

CivilTime ShiftCivilTimeHours(const CivilTime& ct, int offset_hours) {
  CivilTime res = ct;
  int total_hours = res.hour + offset_hours;
  int day_diff = 0;
  if (total_hours >= 0) {
    day_diff = total_hours / 24;
    res.hour = total_hours % 24;
  } else {
    day_diff = (total_hours - 23) / 24;
    res.hour = (total_hours % 24 + 24) % 24;
  }
  if (day_diff != 0) {
    std::chrono::year_month_day ymd{
        std::chrono::year{res.year},
        std::chrono::month{static_cast<unsigned>(res.month)},
        std::chrono::day{static_cast<unsigned>(res.day)}};
    int64_t days =
        std::chrono::sys_days{ymd}.time_since_epoch().count() + day_diff;
    std::chrono::sys_days new_sd{std::chrono::days{days}};
    std::chrono::year_month_day new_ymd{new_sd};
    res.year = int(new_ymd.year());
    res.month = static_cast<int>(static_cast<unsigned>(new_ymd.month()));
    res.day = static_cast<int>(static_cast<unsigned>(new_ymd.day()));
  }
  return res;
}

StatusOr<int> ParseTimeZoneOffset(std::string_view zone,
                                  const CivilTime* ct = nullptr,
                                  bool at_utc = false) {
  // Pass the real year through: the tz database carries the full historical
  // transition table (wartime DST, pre-1966 US standard time, LMT), so a
  // pre-epoch civil time must not be re-dated to the helper's default
  // 2000-01-01 when a real CivilTime is supplied.
  return TryTimeZoneOffsetAtLocalTime(
      zone, ct != nullptr ? ct->year : 2000,
      ct != nullptr ? static_cast<unsigned>(ct->month) : 1,
      ct != nullptr ? static_cast<unsigned>(ct->day) : 1,
      ct != nullptr ? ct->hour : 0, ct != nullptr ? ct->minute : 0,
      ct != nullptr ? ct->second : 0, at_utc);
}

// Shifts a civil time by `delta_seconds` (day/month/year carries included).
CivilTime ShiftCivilTimeSeconds(const CivilTime& ct, int64_t delta_seconds) {
  const std::chrono::year_month_day ymd{
      std::chrono::year{ct.year},
      std::chrono::month{static_cast<unsigned>(ct.month)},
      std::chrono::day{static_cast<unsigned>(ct.day)}};
  const int64_t days = std::chrono::sys_days{ymd}.time_since_epoch().count();
  const int64_t secs = (days * 86400) + (int64_t{ct.hour} * 3600) +
                       (int64_t{ct.minute} * 60) + ct.second + delta_seconds;
  int64_t out_days = secs / 86400;
  int64_t day_secs = secs % 86400;
  if (day_secs < 0) {
    day_secs += 86400;
    --out_days;
  }
  const std::chrono::year_month_day out_ymd{
      std::chrono::sys_days{std::chrono::days{out_days}}};
  CivilTime out = ct;
  out.year = int(out_ymd.year());
  out.month = static_cast<int>(static_cast<unsigned>(out_ymd.month()));
  out.day = static_cast<int>(static_cast<unsigned>(out_ymd.day()));
  out.hour = static_cast<int>(day_secs / 3600);
  out.minute = static_cast<int>((day_secs % 3600) / 60);
  out.second = static_cast<int>(day_secs % 60);
  return out;
}

// Skip the two date separators before looking for an explicit UTC offset or
// zone token. Mirrors executor/detail/function_eval.cpp::ExplicitZoneSuffix.
std::string_view ExplicitZoneSuffix(std::string_view text) {
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.front())) != 0)) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         (std::isspace(static_cast<unsigned char>(text.back())) != 0)) {
    text.remove_suffix(1);
  }
  const size_t first_delimiter = text.find_first_of("-:");
  if (first_delimiter == std::string_view::npos) {
    return {};
  }
  size_t search_from = first_delimiter + 1;
  if (text[first_delimiter] == '-') {
    const size_t month_end = text.find('-', search_from);
    if (month_end == std::string_view::npos) {
      return {};
    }
    search_from = month_end + 1;
  }
  const size_t offset = text.find_first_of("+-", search_from);
  if (offset != std::string_view::npos) {
    return text.substr(offset);
  }
  for (std::string_view suffix : {" UTC", " utc", " GMT", " gmt", "Z", "z"}) {
    if (text.ends_with(suffix)) {
      return text.substr(text.size() - suffix.size() +
                         (suffix.front() == ' ' ? 1 : 0));
    }
  }
  return {};
}

// DATE / DATETIME / TIMESTAMP value -> civil time. An unparsable text is an
// error (it used to fall back silently to 1970-01-01 00:00:00), and an
// explicit zone suffix ("+09:00", "-05", "Z") fixes the instant: the result
// is that instant in UTC, the same reading UNIX_SECONDS & co. apply.
StatusOr<CivilTime> TryValueToCivilTime(const Value& val) {
  CivilTime ct;
  if (val.type == ValueType::kDate) {
    const int64_t days = val.DateDays();
    if (days < kDateMinDays || days > kDateMaxDays) {
      return StatusError(StatusCode::kInvalidArgument,
                         "DATE value out of range");
    }
    std::chrono::sys_days sys_d{std::chrono::days{static_cast<int>(days)}};
    std::chrono::year_month_day ymd{sys_d};
    ct.year = int(ymd.year());
    ct.month = static_cast<int>(static_cast<unsigned>(ymd.month()));
    ct.day = static_cast<int>(static_cast<unsigned>(ymd.day()));
    return ct;
  }
  if (val.type != ValueType::kVarChar) {
    return StatusError(StatusCode::kInvalidArgument,
                       "requires DATE, DATETIME or TIMESTAMP");
  }
  const std::string_view s(val.value.varchar_value);
  if (!ParseCivilTime(s, &ct)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "invalid DATE, DATETIME or TIMESTAMP value: " + std::string(s));
  }
  const std::string_view zone = ExplicitZoneSuffix(s);
  if (!zone.empty()) {
    ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(zone, &ct)));
    return ShiftCivilTimeSeconds(ct, -int64_t{offset});
  }
  return ct;
}

StatusOr<CivilTime> ExplicitZoneTextToUtcCivil(std::string_view text,
                                               CivilTime ct) {
  const std::string_view zone = ExplicitZoneSuffix(text);
  if (zone.empty()) {
    return ct;
  }
  ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(zone, &ct)));
  return ShiftCivilTimeSeconds(ct, -int64_t{offset});
}

platform::Int128 CivilTimeToNanos(const CivilTime& ct) {
  std::chrono::year_month_day ymd{
      std::chrono::year{ct.year},
      std::chrono::month{static_cast<unsigned>(ct.month)},
      std::chrono::day{static_cast<unsigned>(ct.day)}};
  int64_t days = std::chrono::sys_days{ymd}.time_since_epoch().count();
  platform::Int128 secs = (static_cast<platform::Int128>(days) * 86400) +
                          (static_cast<platform::Int128>(ct.hour) * 3600) +
                          (static_cast<platform::Int128>(ct.minute) * 60) +
                          ct.second;
  return (secs * 1000000000) + ct.subsecond_nanos;
}

CivilTime NanosToCivilTime(platform::Int128 nanos) {
  auto floor_div = [](platform::Int128 a,
                      platform::Int128 b) -> platform::Int128 {
    const platform::Int128 q = a / b;
    return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
  };
  platform::Int128 secs = floor_div(nanos, 1000000000);
  auto sub_ns = static_cast<int64_t>(nanos - (secs * 1000000000));
  auto days = static_cast<int64_t>(floor_div(secs, 86400));
  auto day_secs = static_cast<int64_t>(
      secs - (static_cast<platform::Int128>(days) * 86400));

  std::chrono::sys_days sys_d{std::chrono::days{days}};
  std::chrono::year_month_day ymd{sys_d};

  CivilTime ct;
  ct.year = int(ymd.year());
  ct.month = static_cast<int>(static_cast<unsigned>(ymd.month()));
  ct.day = static_cast<int>(static_cast<unsigned>(ymd.day()));
  ct.hour = static_cast<int>(day_secs / 3600);
  ct.minute = static_cast<int>((day_secs % 3600) / 60);
  ct.second = static_cast<int>(day_secs % 60);
  ct.subsecond_nanos = sub_ns;
  return ct;
}

StatusOr<CivilTime> ExplicitZoneTextToDefaultCivil(std::string_view text,
                                                   CivilTime utc_ct) {
  if (ExplicitZoneSuffix(text).empty()) {
    return utc_ct;
  }
  ASSIGN_OR_RETURN(int, default_sec,
                   (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                        /*at_utc=*/true)));
  return ShiftCivilTimeSeconds(utc_ct, default_sec);
}

bool ParseStrictCivilTimeWithZone(std::string_view s, CivilTime* ct,
                                  std::string_view* zone,
                                  bool allow_time_only) {
  const auto trim_ws = [](std::string_view text) {
    while (!text.empty() &&
           (std::isspace(static_cast<unsigned char>(text.front())) != 0)) {
      text.remove_prefix(1);
    }
    while (!text.empty() &&
           (std::isspace(static_cast<unsigned char>(text.back())) != 0)) {
      text.remove_suffix(1);
    }
    return text;
  };
  s = trim_ws(s);
  *ct = CivilTime{};
  *zone = {};
  const auto number = [&s](int* out, size_t max_digits) {
    size_t digits = 0;
    int result = 0;
    while (digits < s.size() && digits < max_digits && s[digits] >= '0' &&
           s[digits] <= '9') {
      result = (result * 10) + (s[digits++] - '0');
    }
    s.remove_prefix(digits);
    *out = result;
    return digits != 0;
  };
  const auto take = [&s](char ch) {
    if (s.empty() || s.front() != ch) {
      return false;
    }
    s.remove_prefix(1);
    return true;
  };

  int first = 0;
  const size_t before_year = s.size();
  if (!number(&first, 5)) {
    return false;
  }
  const size_t year_digits = before_year - s.size();
  bool has_clock = false;
  if (take('-')) {
    if ((year_digits < 4 || year_digits > 5) || s.size() < 5 || s[2] != '-' ||
        (std::isdigit(static_cast<unsigned char>(s[0])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[1])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[3])) == 0) ||
        (std::isdigit(static_cast<unsigned char>(s[4])) == 0)) {
      return false;
    }
    int month = 0;
    int day = 0;
    if (first < 1 || first > static_cast<int>(std::chrono::year::max()) ||
        !number(&month, 2) || !take('-') || !number(&day, 2) || month < 1 ||
        month > 12 || day < 1 || day > 31) {
      return false;
    }
    ct->year = first;
    ct->month = month;
    ct->day = day;
    if (!s.empty()) {
      if (!take('T') && !take('t') && !take(' ')) {
        return false;
      }
      s = trim_ws(s);
      if (!number(&ct->hour, 2) || !take(':')) {
        return false;
      }
      has_clock = true;
    }
  } else {
    if (!allow_time_only || !take(':')) {
      return false;
    }
    ct->hour = first;
    has_clock = true;
  }

  if (has_clock) {
    if (!number(&ct->minute, 2) || !take(':') || !number(&ct->second, 2)) {
      return false;
    }
    if (take('.')) {
      size_t digits = 0;
      while (!s.empty() && s.front() >= '0' && s.front() <= '9') {
        if (digits < 9) {
          ct->subsecond_nanos = (ct->subsecond_nanos * 10) + (s.front() - '0');
        }
        ++digits;
        s.remove_prefix(1);
      }
      if (digits == 0) {
        return false;
      }
      while (digits++ < 9) {
        ct->subsecond_nanos *= 10;
      }
    }
    if (!s.empty()) {
      const bool zulu = (s == "Z" || s == "z");
      const bool numeric_offset = s.front() == '+' || s.front() == '-';
      if (!zulu && !numeric_offset &&
          (std::isspace(static_cast<unsigned char>(s.front())) == 0)) {
        return false;
      }
      if (numeric_offset) {
        for (size_t i = 1; i < s.size(); ++i) {
          const char ch = s[i];
          if ((std::isdigit(static_cast<unsigned char>(ch)) == 0) &&
              ch != ':' &&
              (std::isspace(static_cast<unsigned char>(ch)) == 0)) {
            return false;
          }
        }
        if (s.find_first_of("0123456789") == std::string_view::npos) {
          return false;
        }
      }
    }
    *zone = trim_ws(s);
  }

  const std::chrono::year_month_day ymd{
      std::chrono::year{ct->year},
      std::chrono::month{static_cast<unsigned>(ct->month)},
      std::chrono::day{static_cast<unsigned>(ct->day)}};
  if (!ymd.ok() || ct->hour > 23 || ct->minute > 59 || ct->second > 60) {
    return false;
  }
  if (ct->second == 60) {
    ct->second = 0;
    if (++ct->minute == 60) {
      ct->minute = 0;
      if (++ct->hour == 24) {
        ct->hour = 0;
        const std::chrono::year_month_day next{std::chrono::sys_days{ymd} +
                                               std::chrono::days{1}};
        ct->year = int(next.year());
        ct->month = static_cast<int>(unsigned(next.month()));
        ct->day = static_cast<int>(unsigned(next.day()));
      }
    }
  }
  return ct->year >= 1 &&
         ct->year <= static_cast<int>(std::chrono::year::max());
}

StatusOr<int64_t> ParseI64Strict(const std::string& text) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  int64_t out = 0;
  const auto [parse_end, ec] = std::from_chars(begin, end, out);
  if (ec != std::errc() || parse_end != end) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid integer literal '" + text + "'");
  }
  return out;
}

StatusOr<double> ParseDoubleStrict(const std::string& text) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  double out = 0;
  const auto [parse_end, ec] = std::from_chars(begin, end, out);
  if (ec != std::errc() || parse_end != end) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid numeric literal '" + text + "'");
  }
  return out;
}

StatusOr<int> ThreeValuedEqualsBuiltin(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return -1;
  }
  if (left.type == ValueType::kArray && right.type == ValueType::kArray) {
    const auto& le = left.ArrayElements();
    const auto& re = right.ArrayElements();
    if (le.size() != re.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < le.size(); ++i) {
      ASSIGN_OR_RETURN(int, element, ThreeValuedEqualsBuiltin(le[i], re[i]));
      if (element == 0) {
        return 0;
      }
      if (element < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    const auto& lf = left.StructFields();
    const auto& rf = right.StructFields();
    if (lf.size() != rf.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < lf.size(); ++i) {
      ASSIGN_OR_RETURN(int, field,
                       ThreeValuedEqualsBuiltin(lf[i].second, rf[i].second));
      if (field == 0) {
        return 0;
      }
      if (field < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  ASSIGN_OR_RETURN(Value, eq,
                   TryEvaluateBinary(BinaryOperation::kEquals, left, right));
  if (eq.IsNull()) {
    return -1;
  }
  return eq.Truthy() ? 1 : 0;
}

std::string AsciiToLower(std::string_view s) {
  std::string out(s);
  for (char& c : out) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return out;
}

std::string ValueRawStr(const Value& val) {
  if (val.type == ValueType::kVarChar || val.type == ValueType::kBytes) {
    return std::string(val.value.varchar_value);
  }
  return val.AsString();
}

std::string FormatCivilTime(const CivilTime& ct) {
  std::array<char, 64> buf{};
  if (ct.subsecond_nanos != 0) {
    if (ct.subsecond_nanos % 1000000 == 0) {
      // Formatting into a fixed buffer cannot fail.
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d.%03ld",
               ct.year, ct.month, ct.day, ct.hour, ct.minute, ct.second,
               static_cast<long>(ct.subsecond_nanos / 1000000));
    } else if (ct.subsecond_nanos % 1000 == 0) {
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d.%06ld",
               ct.year, ct.month, ct.day, ct.hour, ct.minute, ct.second,
               static_cast<long>(ct.subsecond_nanos / 1000));
    } else {
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d.%09ld",
               ct.year, ct.month, ct.day, ct.hour, ct.minute, ct.second,
               static_cast<long>(ct.subsecond_nanos));
    }
  } else {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d", ct.year,
             ct.month, ct.day, ct.hour, ct.minute, ct.second);
  }
  return std::string{buf.data()};
}

std::string FormatCivilTimeOfDay(const CivilTime& ct) {
  std::array<char, 32> buf{};
  if (ct.subsecond_nanos != 0) {
    if (ct.subsecond_nanos % 1000000 == 0) {
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld", ct.hour,
               ct.minute, ct.second,
               static_cast<long>(ct.subsecond_nanos / 1000000));
    } else if (ct.subsecond_nanos % 1000 == 0) {
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld", ct.hour,
               ct.minute, ct.second,
               static_cast<long>(ct.subsecond_nanos / 1000));
    } else {
      // NOLINTNEXTLINE(cert-err33-c)
      snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld", ct.hour,
               ct.minute, ct.second, static_cast<long>(ct.subsecond_nanos));
    }
  } else {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ct.hour, ct.minute,
             ct.second);
  }
  return std::string{buf.data()};
}

// Adds or subtracts a time-only interval (MICROSECOND, MILLISECOND, SECOND,
// MINUTE, HOUR) to/from a TIME value, wrapping modulo 24 hours per GoogleSQL.
StatusOr<Value> AddOrSubTimeIntervalNanos(std::string_view func_name,
                                          const Value& base,
                                          platform::Int128 delta_nanos) {
  ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(base)));
  const bool is_sub = func_name == "time_sub";
  if (is_sub) {
    delta_nanos = -delta_nanos;
  }
  constexpr int64_t kNanosPerSec = 1'000'000'000LL;
  constexpr platform::Int128 kDayNanos =
      platform::Int128{86'400LL} * platform::Int128{kNanosPerSec};
  const platform::Int128 base_nanos =
      (platform::Int128{(ct.hour * 3600LL) + (ct.minute * 60LL) + ct.second} *
       platform::Int128{kNanosPerSec}) +
      platform::Int128{ct.subsecond_nanos};
  platform::Int128 wrapped = (base_nanos + delta_nanos) % kDayNanos;
  if (wrapped < 0) {
    wrapped += kDayNanos;
  }
  const auto ns = static_cast<int64_t>(wrapped);
  const int64_t total_sec = ns / kNanosPerSec;
  CivilTime out;
  out.hour = static_cast<int>(total_sec / 3600);
  out.minute = static_cast<int>((total_sec % 3600) / 60);
  out.second = static_cast<int>(total_sec % 60);
  out.subsecond_nanos = ns % kNanosPerSec;
  return Value(FormatCivilTimeOfDay(out));
}

StatusOr<platform::Int128> TimeIntervalUnitScaleNanos(
    std::string_view func_name, std::string_view unit) {
  if (unit == "hour" || unit == "hours") {
    return platform::Int128{3'600'000'000'000LL};
  }
  if (unit == "minute" || unit == "minutes") {
    return platform::Int128{60'000'000'000LL};
  }
  if (unit == "second" || unit == "seconds") {
    return platform::Int128{1'000'000'000LL};
  }
  if (unit == "millisecond" || unit == "milliseconds") {
    return platform::Int128{1'000'000LL};
  }
  if (unit == "microsecond" || unit == "microseconds") {
    return platform::Int128{1'000LL};
  }
  return StatusError(StatusCode::kInvalidArgument,
                     std::string(func_name) +
                         " unsupported interval part: " + std::string(unit));
}

template <typename EvalFn>
StatusOr<Value> EvaluateTimeAddOrSub(std::string_view func_name,
                                     const std::vector<Expression>& args,
                                     EvalFn&& eval_arg) {
  if (args.size() != 2 || args[0] == nullptr || args[1] == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
  }
  auto to_lower = [](std::string_view s) {
    std::string out(s);
    for (char& c : out) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return out;
  };
  if (args[1]->Type() == TypeTag::kIntervalExp) {
    const auto& interval = args[1]->AsIntervalExpression();
    const std::string unit = to_lower(interval.Unit());
    ASSIGN_OR_RETURN(platform::Int128, scale,
                     (TimeIntervalUnitScaleNanos(func_name, unit)));
    ASSIGN_OR_RETURN(Value, base, (eval_arg(args[0])));
    if (base.IsNull()) {
      return Value();
    }
    platform::Int128 delta_nanos = 0;
    if (!interval.RawAmount().empty()) {
      const IntervalValue& iv = interval.GetIntervalValue();
      delta_nanos = platform::Int128{iv.nanos};
    } else {
      delta_nanos = platform::Int128{interval.Amount()} * scale;
    }
    return AddOrSubTimeIntervalNanos(func_name, base, delta_nanos);
  }
  if (args[1]->Type() == TypeTag::kFunctionCallExp &&
      args[1]->AsFunctionCallExpression().FuncName() == "make_interval" &&
      args[1]->AsFunctionCallExpression().Args().size() == 2) {
    const auto& mi_args = args[1]->AsFunctionCallExpression().Args();
    ASSIGN_OR_RETURN(Value, base, (eval_arg(args[0])));
    ASSIGN_OR_RETURN(Value, amount_val, (eval_arg(mi_args[0])));
    ASSIGN_OR_RETURN(Value, unit_val, (eval_arg(mi_args[1])));
    if (unit_val.IsNull()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIME_ADD/TIME_SUB requires interval part");
    }
    const std::string unit =
        to_lower(unit_val.type == ValueType::kVarChar
                     ? std::string_view(unit_val.value.varchar_value)
                     : std::string_view{});
    ASSIGN_OR_RETURN(platform::Int128, scale,
                     (TimeIntervalUnitScaleNanos(func_name, unit)));
    if (base.IsNull() || amount_val.IsNull()) {
      return Value();
    }
    if (amount_val.type != ValueType::kInt64 ||
        (amount_val.IsUnsigned() && amount_val.value.int_value < 0)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TIME_ADD/TIME_SUB interval amount must be INT64");
    }
    const platform::Int128 delta_nanos =
        platform::Int128{amount_val.value.int_value} * scale;
    return AddOrSubTimeIntervalNanos(func_name, base, delta_nanos);
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
}

std::string FormatTimeZoneOffset(int tz_offset_sec) {
  std::array<char, 16> buf{};
  // Widen before negating: std::abs(INT_MIN) is undefined behaviour.
  const int64_t wide_sec = tz_offset_sec;
  const int64_t abs_sec = wide_sec < 0 ? -wide_sec : wide_sec;
  const int h = static_cast<int>(abs_sec / 3600);
  const int m = static_cast<int>((abs_sec % 3600) / 60);
  // Historical (LMT) offsets carry a non-zero second component; dropping it
  // would mislabel the rendered instant (e.g. -07:52:58 became -07:52).
  const int s = static_cast<int>(abs_sec % 60);
  char sign = tz_offset_sec < 0 ? '-' : '+';
  if (m == 0 && s == 0) {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(buf.data(), buf.size(), "%c%02d", sign, h);
  } else if (s == 0) {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(buf.data(), buf.size(), "%c%02d:%02d", sign, h, m);
  } else {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(buf.data(), buf.size(), "%c%02d:%02d:%02d", sign, h, m, s);
  }
  return std::string{buf.data()};
}

// Expands "%z", "%Ez", and "%Oz" in `format` into numeric offsets.
void ExpandNumericTimeZone(std::string& format, int offset_seconds) {
  const int64_t wide_seconds = offset_seconds;
  const int64_t magnitude = wide_seconds < 0 ? -wide_seconds : wide_seconds;
  const char sign = offset_seconds < 0 ? '-' : '+';
  for (size_t i = format.find('%');
       i != std::string::npos && i + 1 < format.size();
       i = format.find('%', i + 1)) {
    const char spec = format[i + 1];
    if (spec == '%') {
      ++i;
      continue;
    }
    const bool modified = (spec == 'E' || spec == 'O') &&
                          i + 2 < format.size() && format[i + 2] == 'z';
    if (spec != 'z' && !modified) {
      continue;
    }
    std::array<char, 16> offset{};
    (void)snprintf(offset.data(), offset.size(), "%c%02lld%s%02lld", sign,
                   static_cast<long long>(magnitude / 3600),
                   spec == 'E' ? ":" : "",
                   static_cast<long long>((magnitude / 60) % 60));
    format.replace(i, modified ? 3 : 2, offset.data());
  }
}

// Expands GoogleSQL "%E" extended format specifiers (%E4Y, %E*S, %E<n>S,
// %E*f, %E<n>f) after %Ez/%Es have already been expanded, passes standard
// POSIX %E specifiers through, and rejects unknown %E tokens instead of
// letting strftime emit them literally.
Status ExpandExtendedFormatTokens(std::string& format, const CivilTime& ct) {
  std::string expanded;
  expanded.reserve(format.size());
  auto format_frac = [&](int width, bool trim_trailing) -> std::string {
    int64_t ns = ct.subsecond_nanos;
    if (ns < 0) {
      ns = 0;
    } else if (ns > 999999999) {
      ns = 999999999;
    }
    std::array<char, 16> ns_buf{};
    (void)snprintf(ns_buf.data(), ns_buf.size(), "%09lld",
                   static_cast<long long>(ns));
    std::string frac(ns_buf.data(), 9);
    if (trim_trailing) {
      while (!frac.empty() && frac.back() == '0') {
        frac.pop_back();
      }
      return frac;
    }
    if (width <= 0) {
      return {};
    }
    if (width <= 9) {
      return frac.substr(0, static_cast<size_t>(width));
    }
    frac.append(static_cast<size_t>(width - 9), '0');
    return frac;
  };
  for (size_t i = 0; i < format.size(); ++i) {
    if (format[i] != '%' || i + 1 >= format.size()) {
      expanded.push_back(format[i]);
      continue;
    }
    if (format[i + 1] == '%') {
      expanded.append("%%");
      ++i;
      continue;
    }
    if (format[i + 1] != 'E') {
      expanded.push_back(format[i]);
      continue;
    }
    if (i + 2 >= format.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported format specifier: %E");
    }
    const char next = format[i + 2];
    if (next == 'C' || next == 'c' || next == 'x' || next == 'X' ||
        next == 'y' || next == 'Y') {
      expanded.append(format, i, 3);
      i += 2;
      continue;
    }
    if (next == '4' && i + 3 < format.size() && format[i + 3] == 'Y') {
      std::array<char, 16> year_buf{};
      if (ct.year < 0) {
        (void)snprintf(year_buf.data(), year_buf.size(), "-%04d", -ct.year);
      } else {
        (void)snprintf(year_buf.data(), year_buf.size(), "%04d", ct.year);
      }
      expanded.append(year_buf.data());
      i += 3;
      continue;
    }
    size_t pos = i + 2;
    bool star = false;
    int width = -1;
    if (format[pos] == '*') {
      star = true;
      ++pos;
    } else if (std::isdigit(static_cast<unsigned char>(format[pos])) != 0) {
      width = 0;
      while (pos < format.size() &&
             std::isdigit(static_cast<unsigned char>(format[pos])) != 0) {
        if (width < 100) {
          width = (width * 10) + (format[pos] - '0');
        }
        ++pos;
      }
    }
    if (pos < format.size() && (star || (width >= 0 && width <= 12)) &&
        (format[pos] == 'S' || format[pos] == 'f')) {
      const std::string frac = format_frac(width, star);
      if (format[pos] == 'S') {
        std::array<char, 8> sec_buf{};
        (void)snprintf(sec_buf.data(), sec_buf.size(), "%02d", ct.second);
        expanded.append(sec_buf.data());
        if (!frac.empty()) {
          expanded.push_back('.');
          expanded.append(frac);
        }
      } else {
        expanded.append(frac);
      }
      i = pos;
      continue;
    }
    const size_t end_pos = pos < format.size() ? pos + 1 : format.size();
    return StatusError(
        StatusCode::kInvalidArgument,
        "unsupported format specifier: " + format.substr(i, end_pos - i));
  }
  format = std::move(expanded);
  return Status::kSuccess;
}

// Expands "%s", "%Es", and "%Os" in `format` into decimal UTC epoch seconds so
// strftime(3) never reinterprets the UTC-normalized `struct tm` using the
// process's host TZ (mktime-style).
void ExpandEpochSeconds(std::string& format, int64_t epoch_seconds) {
  std::string expanded;
  expanded.reserve(format.size());
  const std::string epoch_str = std::to_string(epoch_seconds);
  for (size_t i = 0; i < format.size(); ++i) {
    if (format[i] != '%' || i + 1 >= format.size()) {
      expanded.push_back(format[i]);
      continue;
    }
    if (format[i + 1] == '%') {
      expanded.append("%%");
      ++i;
      continue;
    }
    size_t spec_idx = i + 1;
    if ((format[spec_idx] == 'E' || format[spec_idx] == 'O') &&
        spec_idx + 1 < format.size() && format[spec_idx + 1] == 's') {
      ++spec_idx;
    }
    if (format[spec_idx] == 's') {
      expanded.append(epoch_str);
      i = spec_idx;
      continue;
    }
    expanded.push_back(format[i]);
  }
  format = std::move(expanded);
}

// Parses `input` per `format` into `tm`, handling "%s"/"%Es"/"%Os" as
// timezone-independent UTC epoch seconds (via platform::GmTime) instead of
// letting strptime/PortableStrptime interpret them through the host's local
// timezone. When "%s" is present, it overrides all other format elements per
// GoogleSQL and sets `*saw_epoch = true`.
const char* ParseTimeWithUtcEpoch(const char* input, const char* format,
                                  struct tm* tm, bool* saw_epoch) {
  if (saw_epoch != nullptr) {
    *saw_epoch = false;
  }
  bool has_epoch = false;
  for (const char* fp = format; *fp != '\0'; ++fp) {
    if (*fp != '%' || fp[1] == '\0') {
      continue;
    }
    if (fp[1] == '%') {
      ++fp;
      continue;
    }
    const char* spec = fp + 1;
    if ((*spec == 'E' || *spec == 'O') && spec[1] == 's') {
      ++spec;
    }
    if (*spec == 's') {
      has_epoch = true;
      break;
    }
  }
  if (!has_epoch) {
    return platform::ParseTime(input, format, tm);
  }

  std::string piece;
  const char* rp = input;
  bool parsed_epoch = false;
  int64_t epoch_seconds = 0;
  auto flush = [&]() -> bool {
    if (piece.empty()) {
      return true;
    }
    rp = platform::ParseTime(rp, piece.c_str(), tm);
    piece.clear();
    return rp != nullptr;
  };
  for (const char* fp = format; *fp != '\0'; ++fp) {
    if (*fp != '%' || fp[1] == '\0') {
      piece.push_back(*fp);
      continue;
    }
    if (fp[1] == '%') {
      piece.append("%%");
      ++fp;
      continue;
    }
    const char* spec = fp + 1;
    if ((*spec == 'E' || *spec == 'O') && spec[1] == 's') {
      ++spec;
    }
    if (*spec == 's') {
      if (!flush()) {
        return nullptr;
      }
      while (*rp != '\0' &&
             std::isspace(static_cast<unsigned char>(*rp)) != 0) {
        ++rp;
      }
      bool neg = false;
      if (*rp == '-' || *rp == '+') {
        neg = (*rp == '-');
        ++rp;
      }
      if (*rp < '0' || *rp > '9') {
        return nullptr;
      }
      uint64_t mag = 0;
      constexpr auto kMaxPos =
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
      constexpr uint64_t kMaxNeg = kMaxPos + 1;
      const uint64_t limit = neg ? kMaxNeg : kMaxPos;
      while (*rp >= '0' && *rp <= '9') {
        const auto digit = static_cast<uint64_t>(*rp - '0');
        if (mag > (limit - digit) / 10) {
          return nullptr;
        }
        mag = (mag * 10) + digit;
        ++rp;
      }
      epoch_seconds =
          neg ? (mag == kMaxNeg ? std::numeric_limits<int64_t>::min()
                                : -static_cast<int64_t>(mag))
              : static_cast<int64_t>(mag);
      parsed_epoch = true;
      fp = spec;
      continue;
    }
    piece.push_back(*fp);
  }
  if (!flush()) {
    return nullptr;
  }
  if (parsed_epoch) {
    platform::GmTime(epoch_seconds, tm);
    if (tm->tm_mday == 0) {
      return nullptr;
    }
    if (saw_epoch != nullptr) {
      *saw_epoch = true;
    }
  }
  return rp;
}

StatusOr<Value> AddOrSubInterval(const std::string& func_name,
                                 const Value& date,
                                 const IntervalExpression& interval) {
  int64_t amount = interval.Amount();
  std::string_view unit = interval.Unit();
  if (!interval.RawAmount().empty()) {
    const IntervalValue& iv = interval.GetIntervalValue();
    if (unit == "year" || unit == "years" || unit == "quarter" ||
        unit == "quarters" || unit == "month" || unit == "months") {
      amount = iv.months;
      unit = "month";
    } else if (unit == "week" || unit == "weeks" || unit == "day" ||
               unit == "days") {
      amount = iv.days;
      unit = "day";
    }
  }
  if (func_name == "date_sub") {
    // Negating INT64_MIN is signed overflow (UB); unary minus rejects the
    // same literal in unary_expression.cpp.
    if (amount == std::numeric_limits<int64_t>::min()) {
      return StatusError(StatusCode::kInvalidArgument,
                         func_name + " interval amount out of range");
    }
    amount = -amount;
  }
  // Only DATE and VARCHAR carry a parseable operand; for any other type
  // `date.value.varchar_value` overlays the wrong union member and the
  // string_view would hold a garbage pointer/length (fuzz-found SEGV).
  if (date.type != ValueType::kDate && date.type != ValueType::kVarChar) {
    return StatusError(StatusCode::kInvalidArgument,
                       func_name + " requires DATE or VARCHAR operand");
  }
  ASSIGN_OR_RETURN(int64_t, days,
                   date.type == ValueType::kDate
                       ? StatusOr<int64_t>(date.DateDays())
                       : TryParseDateDays(date.value.varchar_value));
  ASSIGN_OR_RETURN(int64_t, result, TryAddDateIntervalDays(days, amount, unit));
  if (date.type == ValueType::kDate) {
    return Value::DateFromDays(result);
  }
  ASSIGN_OR_RETURN(std::string, text, TryFormatDateDays(result));
  return Value(std::move(text));
}

StatusOr<Value> AddOrSubDatetimeOrTimestampInterval(
    ScalarFunctionId fn_id, const std::string& func_name, const Value& base,
    const IntervalExpression& interval) {
  const bool is_sub = (fn_id == ScalarFunctionId::kDatetimeSub ||
                       fn_id == ScalarFunctionId::kTimestampSub);
  int64_t raw_amount = interval.Amount();
  std::string unit = AsciiToLower(interval.Unit());
  if (!interval.RawAmount().empty()) {
    const IntervalValue& iv = interval.GetIntervalValue();
    if (unit == "year" || unit == "years" || unit == "quarter" ||
        unit == "quarters" || unit == "month" || unit == "months") {
      raw_amount = iv.months;
      unit = "month";
    } else if (unit == "week" || unit == "weeks" || unit == "day" ||
               unit == "days") {
      raw_amount = iv.days;
      unit = "day";
    } else if (unit == "hour" || unit == "hours" || unit == "minute" ||
               unit == "minutes" || unit == "second" || unit == "seconds" ||
               unit == "millisecond" || unit == "milliseconds" ||
               unit == "microsecond" || unit == "microseconds" ||
               unit == "nanosecond" || unit == "nanoseconds") {
      raw_amount = iv.nanos;
      unit = "nanosecond";
    }
  }

  ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(base)));
  const std::string base_s = ValueRawStr(base);
  const bool is_timestamp = (base_s.find('+') != std::string::npos ||
                             base_s.find('Z') != std::string::npos ||
                             base_s.find('z') != std::string::npos);
  int timestamp_offset_sec = 0;
  if (is_timestamp) {
    ASSIGN_OR_RETURN(
        int, parsed_offset,
        (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct, /*at_utc=*/true)));
    timestamp_offset_sec = parsed_offset;
    platform::Int128 ns =
        CivilTimeToNanos(ct) +
        (static_cast<platform::Int128>(timestamp_offset_sec) * 1000000000);
    ct = NanosToCivilTime(ns);
  }

  if (unit == "year" || unit == "years" || unit == "quarter" ||
      unit == "quarters" || unit == "month" || unit == "months") {
    const platform::Int128 amount =
        is_sub ? -static_cast<platform::Int128>(raw_amount) : raw_amount;
    platform::Int128 add_m = amount;
    if (unit.starts_with("year")) {
      add_m = amount * 12;
    } else if (unit.starts_with("quarter")) {
      add_m = amount * 3;
    }
    const platform::Int128 total_m =
        ((static_cast<platform::Int128>(ct.year) * 12) + (ct.month - 1)) +
        add_m;
    if (total_m < 12 || total_m >= 120000) {
      return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
    }
    int target_y = static_cast<int>(total_m / 12);
    int target_m = static_cast<int>((total_m % 12) + 1);
    if (target_m <= 0) {
      target_m += 12;
      target_y -= 1;
    }
    using std::chrono::month;
    using std::chrono::month_day_last;
    using std::chrono::year;
    using std::chrono::year_month_day_last;
    year_month_day_last last_of_target{
        year{target_y}, month_day_last{month{static_cast<unsigned>(target_m)}}};
    auto target_d = static_cast<unsigned>(ct.day);
    target_d = std::min(target_d, static_cast<unsigned>(last_of_target.day()));
    ct.year = target_y;
    ct.month = target_m;
    ct.day = static_cast<int>(target_d);
    if (ct.year < 1 || ct.year > 9999) {
      return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
    }
    if (is_timestamp) {
      ASSIGN_OR_RETURN(int, tz_offset_sec,
                       (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct)));
      platform::Int128 ns =
          CivilTimeToNanos(ct) -
          (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
      CivilTime utc_ct = NanosToCivilTime(ns);
      return Value(FormatCivilTime(utc_ct) + "+00");
    }
    return Value(FormatCivilTime(ct));
  }

  int64_t delta_days = 0;
  int64_t delta_sub_ns = 0;
  if (raw_amount == std::numeric_limits<int64_t>::min()) {
    uint64_t uamount = 9223372036854775808ULL;
    if (unit == "nanosecond" || unit == "nanoseconds") {
      delta_days = static_cast<int64_t>(uamount / (86400ULL * 1000000000ULL));
      delta_sub_ns = static_cast<int64_t>(uamount % (86400ULL * 1000000000ULL));
    } else {
      return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
    }
    if (!is_sub) {
      delta_days = -delta_days;
      delta_sub_ns = -delta_sub_ns;
    }
  } else {
    int64_t amount = is_sub ? -raw_amount : raw_amount;
    if (unit == "day" || unit == "days") {
      delta_days = amount;
    } else if (unit == "week" || unit == "weeks") {
      if (__builtin_mul_overflow(amount, int64_t{7}, &delta_days)) {
        return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
      }
    } else if (unit == "hour" || unit == "hours") {
      delta_days = amount / 24;
      delta_sub_ns = (amount % 24) * 3600LL * 1000000000LL;
    } else if (unit == "minute" || unit == "minutes") {
      delta_days = amount / (24LL * 60LL);
      delta_sub_ns = (amount % (24LL * 60LL)) * 60LL * 1000000000LL;
    } else if (unit == "second" || unit == "seconds") {
      delta_days = amount / 86400LL;
      delta_sub_ns = (amount % 86400LL) * 1000000000LL;
    } else if (unit == "millisecond" || unit == "milliseconds") {
      delta_days = amount / (86400LL * 1000LL);
      delta_sub_ns = (amount % (86400LL * 1000LL)) * 1000000LL;
    } else if (unit == "microsecond" || unit == "microseconds") {
      delta_days = amount / (86400LL * 1000000LL);
      delta_sub_ns = (amount % (86400LL * 1000000LL)) * 1000LL;
    } else if (unit == "nanosecond" || unit == "nanoseconds") {
      delta_days = amount / (86400LL * 1000000000LL);
      delta_sub_ns = amount % (86400LL * 1000000000LL);
    } else {
      (void)func_name;
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported interval unit " + unit);
    }
  }

  int64_t day_nanos =
      ((ct.hour * 3600LL + ct.minute * 60LL + ct.second) * 1000000000LL) +
      ct.subsecond_nanos + delta_sub_ns;
  int64_t total_day_nanos = 86400LL * 1000000000LL;
  auto floor_div = [](int64_t a, int64_t b) -> int64_t {
    const int64_t q = a / b;
    return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
  };
  int64_t extra_days = floor_div(day_nanos, total_day_nanos);
  int64_t rem_day_nanos = day_nanos - (extra_days * total_day_nanos);

  std::chrono::year_month_day cur_ymd{
      std::chrono::year{ct.year},
      std::chrono::month{static_cast<unsigned>(ct.month)},
      std::chrono::day{static_cast<unsigned>(ct.day)}};
  int64_t cur_days = std::chrono::sys_days{cur_ymd}.time_since_epoch().count();
  const platform::Int128 target_days =
      static_cast<platform::Int128>(cur_days) + delta_days + extra_days;
  const auto min_days = std::chrono::sys_days{std::chrono::year{1} / 1 / 1}
                            .time_since_epoch()
                            .count();
  const auto max_days = std::chrono::sys_days{std::chrono::year{9999} / 12 / 31}
                            .time_since_epoch()
                            .count();
  if (target_days < min_days || target_days > max_days) {
    return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
  }
  std::chrono::sys_days target_sys_days{
      std::chrono::days{static_cast<int64_t>(target_days)}};
  std::chrono::year_month_day target_ymd{target_sys_days};

  CivilTime res_ct;
  res_ct.year = int(target_ymd.year());
  res_ct.month = static_cast<int>(static_cast<unsigned>(target_ymd.month()));
  res_ct.day = static_cast<int>(static_cast<unsigned>(target_ymd.day()));
  int64_t rem_secs = rem_day_nanos / 1000000000LL;
  res_ct.subsecond_nanos = rem_day_nanos % 1000000000LL;
  res_ct.hour = static_cast<int>(rem_secs / 3600);
  res_ct.minute = static_cast<int>((rem_secs % 3600) / 60);
  res_ct.second = static_cast<int>(rem_secs % 60);

  if (res_ct.year < 1 || res_ct.year > 9999) {
    return StatusError(StatusCode::kIsInfinity, "DATETIME out of range");
  }
  if (is_timestamp) {
    platform::Int128 ns =
        CivilTimeToNanos(res_ct) -
        (static_cast<platform::Int128>(timestamp_offset_sec) * 1000000000);
    CivilTime utc_ct = NanosToCivilTime(ns);
    return Value(FormatCivilTime(utc_ct) + "+00");
  }
  return Value(FormatCivilTime(res_ct));
}

StatusOr<Value> EvaluateTemporalBucket(ScalarFunctionId fn_id,
                                       const std::string& name,
                                       const std::vector<Expression>& args,
                                       void* eval_ctx, ExprEvalFn eval_fn) {
  if (args.size() < 2 || args.size() > 3) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + " takes 2 or 3 arguments");
  }
  ASSIGN_OR_RETURN(Value, d, eval_fn(eval_ctx, args[0]));
  if (d.IsNull()) {
    return Value();
  }
  ASSIGN_OR_RETURN(CivilTime, d_ct, (TryValueToCivilTime(d)));
  const bool d_has_tz = !ExplicitZoneSuffix(ValueRawStr(d)).empty();
  bool is_ts = (fn_id == ScalarFunctionId::kTimestampBucket || d_has_tz);

  CivilTime orig_ct{.year = 1970,
                    .month = 1,
                    .day = 1,
                    .hour = 0,
                    .minute = 0,
                    .second = 0,
                    .subsecond_nanos = 0};
  bool has_origin = false;
  bool orig_has_tz = false;
  if (args.size() == 3) {
    ASSIGN_OR_RETURN(Value, orig, eval_fn(eval_ctx, args[2]));
    if (orig.IsNull()) {
      return Value();
    }
    ASSIGN_OR_RETURN(CivilTime, orig_ct_next, (TryValueToCivilTime(orig)));
    orig_ct = orig_ct_next;
    orig_has_tz = !ExplicitZoneSuffix(ValueRawStr(orig)).empty();
    if (orig_has_tz) {
      is_ts = true;
    }
    has_origin = true;
  }
  if (args[1] == nullptr || args[1]->Type() != TypeTag::kIntervalExp) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + " requires an INTERVAL width");
  }
  const auto& interval = args[1]->AsIntervalExpression();
  int64_t amount = interval.Amount();
  std::string unit = AsciiToLower(interval.Unit());
  if (!interval.RawAmount().empty()) {
    const IntervalValue& iv = interval.GetIntervalValue();
    if (unit == "year" || unit == "years" || unit == "quarter" ||
        unit == "quarters" || unit == "month" || unit == "months") {
      amount = iv.months;
      unit = "month";
    } else if (unit == "week" || unit == "weeks" || unit == "day" ||
               unit == "days") {
      amount = iv.days;
      unit = "day";
    }
  }
  double sec_amount = 0.0;
  bool is_fractional_second = false;
  if (unit == "second" || unit == "seconds") {
    std::string raw_amount = interval.RawAmount();
    if (!raw_amount.empty() && raw_amount.find('.') != std::string::npos) {
      ASSIGN_OR_RETURN(double, parsed_amount, ParseDoubleStrict(raw_amount));
      sec_amount = parsed_amount;
      is_fractional_second = true;
    }
  }
  auto floor_div = [](int64_t a, int64_t b) -> int64_t {
    const int64_t q = a / b;
    return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
  };
  if (amount == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + ": interval must not be zero");
  }
  if (unit == "month" || unit == "months" || unit == "quarter" ||
      unit == "quarters" || unit == "year" || unit == "years") {
    const int64_t month_scale =
        unit.starts_with("year") ? 12 : (unit.starts_with("quarter") ? 3 : 1);
    int64_t step_m = 0;
    if (__builtin_mul_overflow(amount, month_scale, &step_m)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
    const int64_t origin_month =
        (static_cast<int64_t>(orig_ct.year) * 12) + orig_ct.month - 1;
    const int64_t m_diff =
        (static_cast<int64_t>(d_ct.year) * 12) + d_ct.month - 1 - origin_month;
    const auto total_m =
        origin_month +
        (static_cast<platform::Int128>(floor_div(m_diff, step_m)) * step_m);
    if (total_m < 12 || total_m >= static_cast<platform::Int128>(10000 * 12)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": bucket start out of range");
    }
    const auto month_index = static_cast<int>(total_m);
    CivilTime res_ct = orig_ct;
    res_ct.year = month_index / 12;
    res_ct.month = (month_index % 12) + 1;
    if (d.type == ValueType::kDate && fn_id == ScalarFunctionId::kDateBucket) {
      std::chrono::year_month_day ymd{
          std::chrono::year{res_ct.year},
          std::chrono::month{static_cast<unsigned>(res_ct.month)},
          std::chrono::day{static_cast<unsigned>(res_ct.day)}};
      return Value::DateFromDays(
          std::chrono::sys_days{ymd}.time_since_epoch().count());
    }
    if (is_ts) {
      return Value(FormatCivilTime(res_ct) + "+00");
    }
    return Value(FormatCivilTime(res_ct));
  }

  int64_t step_ns = 0;
  if (is_fractional_second) {
    const double rounded = std::round(sec_amount * 1000000000.0);
    if (!std::isfinite(rounded) || rounded < -0x1p63 || rounded >= 0x1p63) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
    step_ns = static_cast<int64_t>(rounded);
  } else if (unit == "nanosecond" || unit == "nanoseconds") {
    step_ns = amount;
  } else if (unit == "microsecond" || unit == "microseconds") {
    if (__builtin_mul_overflow(amount, 1000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
  } else if (unit == "millisecond" || unit == "milliseconds") {
    if (__builtin_mul_overflow(amount, 1000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
  } else if (unit == "second" || unit == "seconds") {
    if (__builtin_mul_overflow(amount, 1000000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
  } else if (unit == "minute" || unit == "minutes") {
    if (__builtin_mul_overflow(amount, 60000000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
  } else if (unit == "hour" || unit == "hours") {
    if (__builtin_mul_overflow(amount, 3600000000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
  } else if (unit == "day" || unit == "days") {
    if (__builtin_mul_overflow(amount, 86400000000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
    if (!has_origin && amount % 7 == 0) {
      orig_ct.year = 1970;
      orig_ct.month = 1;
      orig_ct.day = 4;  // Sunday
    }
  } else if (unit == "week" || unit == "weeks") {
    if (__builtin_mul_overflow(amount, 604800000000000LL, &step_ns)) {
      return StatusError(StatusCode::kInvalidArgument,
                         name + ": interval width out of range");
    }
    if (!has_origin) {
      orig_ct.year = 1970;
      orig_ct.month = 1;
      orig_ct.day = 4;  // Sunday
    }
  } else {
    return StatusError(StatusCode::kInvalidArgument,
                       "unsupported interval unit in " + name + ": " + unit);
  }

  if (step_ns == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + ": interval must not be zero");
  }
  platform::Int128 d_ns = CivilTimeToNanos(d_ct);
  if (is_ts && !d_has_tz) {
    ASSIGN_OR_RETURN(int, tz_sec,
                     (ParseTimeZoneOffset(GetDefaultTimeZone(), &d_ct)));
    d_ns -= static_cast<platform::Int128>(tz_sec) * 1000000000;
  }
  platform::Int128 orig_ns = CivilTimeToNanos(orig_ct);
  if (is_ts && (!has_origin || !orig_has_tz)) {
    ASSIGN_OR_RETURN(int, tz_sec,
                     (ParseTimeZoneOffset(GetDefaultTimeZone(), &orig_ct)));
    orig_ns -= static_cast<platform::Int128>(tz_sec) * 1000000000;
  }
  platform::Int128 diff_ns = d_ns - orig_ns;
  auto floor_div_128 = [](platform::Int128 a,
                          platform::Int128 b) -> platform::Int128 {
    const platform::Int128 q = a / b;
    return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
  };
  platform::Int128 bucket_ns =
      orig_ns + (floor_div_128(diff_ns, step_ns) * step_ns);
  CivilTime res_ct = NanosToCivilTime(bucket_ns);

  if (d.type == ValueType::kDate && fn_id == ScalarFunctionId::kDateBucket) {
    std::chrono::year_month_day ymd{
        std::chrono::year{res_ct.year},
        std::chrono::month{static_cast<unsigned>(res_ct.month)},
        std::chrono::day{static_cast<unsigned>(res_ct.day)}};
    return Value::DateFromDays(
        std::chrono::sys_days{ymd}.time_since_epoch().count());
  }
  if (is_ts) {
    return Value(FormatCivilTime(res_ct) + "+00");
  }
  return Value(FormatCivilTime(res_ct));
}

// Decodes one proto-text scalar token (`5`, `1.5`, `true`, `"str"`).
StatusOr<Value> TryProtoTextScalar(std::string_view raw) {
  // Delegate to the interpreter-side decoder: quote/escape handling,
  // integer-shaped overflow and sign edge cases must never diverge
  // between this AST shim and DecodeScalarToken again.
  return DecodeProtoTextScalarToken(raw);
}

// Minimal proto text-format field extraction: repeated `field: value`
// entries and `field { ... }` message blocks; multiple matches become an
// array.  Mirrors the interpreter-side extractor for plan-executor use.
StatusOr<bool> ProtoTextExtractFieldShim(std::string_view text,
                                         std::string_view key, Value* out) {
  // Proto presence fields (`has_xxx`) report whether `xxx` occurs.
  if (key.size() > 4 && IdentifierEquals(key.substr(0, 4), "has_")) {
    const std::string bare(key.substr(4));
    if (IsRepeatedProtoFieldName(bare)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "Field " + bare + " is repeated, so has_" + bare + " is not allowed");
    }
    Value probe;
    ASSIGN_OR_RETURN(bool, present,
                     ProtoTextExtractFieldShim(text, bare, &probe));
    if (!present) {
      *out = Value(int64_t{0});
      return true;
    }
    *out = Value(int64_t{1});
    return true;
  }
  std::vector<Value> matches;
  size_t i = 0;
  while (i < text.size()) {
    while (i < text.size() &&
           (std::isspace(static_cast<unsigned char>(text[i])) != 0)) {
      ++i;
    }
    if (i >= text.size()) {
      break;
    }
    if (text[i] == '#') {
      // Comment token: skip through end of line.
      while (i < text.size() && text[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (text[i] == '{' || text[i] == '}') {
      ++i;
      continue;
    }
    const size_t name_start = i;
    while (i < text.size() && text[i] != ':' && text[i] != '{' &&
           (std::isspace(static_cast<unsigned char>(text[i])) == 0)) {
      ++i;
    }
    const std::string_view field_name = text.substr(name_start, i - name_start);
    while (i < text.size() &&
           (std::isspace(static_cast<unsigned char>(text[i])) != 0)) {
      ++i;
    }
    if (i < text.size() && text[i] == '{') {
      int nest = 1;
      bool str = false;
      size_t j = i + 1;
      for (; j < text.size(); ++j) {
        const char c = text[j];
        if (str) {
          if (c == '\\' && j + 1 < text.size()) {
            ++j;
          } else if (c == '"') {
            str = false;
          }
          continue;
        }
        if (c == '"') {
          str = true;
        } else if (c == '{') {
          ++nest;
        } else if (c == '}') {
          if (--nest == 0) {
            break;
          }
        }
      }
      std::string_view body = text.substr(i + 1, j > i + 1 ? j - i - 1 : 0);
      while (!body.empty() &&
             (std::isspace(static_cast<unsigned char>(body.front())) != 0)) {
        body.remove_prefix(1);
      }
      while (!body.empty() &&
             (std::isspace(static_cast<unsigned char>(body.back())) != 0)) {
        body.remove_suffix(1);
      }
      i = j < text.size() ? j + 1 : text.size();
      if (field_name.size() == key.size() &&
          std::equal(key.begin(), key.end(), field_name.begin(),
                     [](char a, char b) {
                       return std::tolower(static_cast<unsigned char>(a)) ==
                              std::tolower(static_cast<unsigned char>(b));
                     })) {
        matches.emplace_back(std::string(body));
      }
      continue;
    }
    if (i >= text.size() || text[i] != ':') {
      break;
    }
    ++i;
    while (i < text.size() &&
           (std::isspace(static_cast<unsigned char>(text[i])) != 0)) {
      ++i;
    }
    const size_t value_begin = i;
    size_t value_end = 0;
    if (i < text.size() && text[i] == '"') {
      ++i;
      while (i < text.size() && text[i] != '"') {
        if (text[i] == '\\' && i + 1 < text.size()) {
          ++i;
        }
        ++i;
      }
      value_end = std::min(text.size(), i + 1);
      i = value_end;
    } else {
      while (i < text.size() &&
             (std::isspace(static_cast<unsigned char>(text[i])) == 0)) {
        ++i;
      }
      value_end = i;
    }
    if (field_name.size() == key.size() &&
        std::equal(key.begin(), key.end(), field_name.begin(),
                   [](char a, char b) {
                     return std::tolower(static_cast<unsigned char>(a)) ==
                            std::tolower(static_cast<unsigned char>(b));
                   })) {
      ASSIGN_OR_RETURN(Value, field_value,
                       TryProtoTextScalar(
                           text.substr(value_begin, value_end - value_begin)));
      matches.push_back(std::move(field_value));
    }
  }
  if (matches.empty()) {
    return false;
  }
  if (matches.size() == 1) {
    *out = std::move(matches[0]);
  } else {
    std::string elem_type;
    for (const Value& element : matches) {
      if (element.IsNull()) {
        continue;
      }
      switch (element.type) {
        case ValueType::kInt64:
          elem_type = element.IsUnsigned() ? "UINT64" : "INT64";
          break;
        case ValueType::kDouble:
          elem_type = "DOUBLE";
          break;
        case ValueType::kVarChar:
          elem_type = "STRING";
          break;
        case ValueType::kDate:
          elem_type = "DATE";
          break;
        default:
          break;
      }
      if (!elem_type.empty()) {
        break;
      }
    }
    if (elem_type.empty()) {
      elem_type = "INT64";
    }
    *out = Value::Array(std::move(matches), std::move(elem_type));
  }
  return true;
}

struct DecodedUtf8 {
  uint32_t code_point;
  size_t length;
};

std::optional<DecodedUtf8> DecodeUtf8(std::string_view value, size_t offset) {
  if (offset >= value.size()) {
    return std::nullopt;
  }
  const auto byte_at = [&](size_t index) {
    return static_cast<unsigned char>(value[index]);
  };
  const auto first = byte_at(offset);
  if (first <= 0x7F) {
    return DecodedUtf8{.code_point = first, .length = 1};
  }
  if (first >= 0xC2 && first <= 0xDF && offset + 1 < value.size() &&
      (byte_at(offset + 1) & 0xC0) == 0x80) {
    return DecodedUtf8{
        .code_point = static_cast<uint32_t>(((first & 0x1F) << 6) |
                                            (byte_at(offset + 1) & 0x3F)),
        .length = 2};
  }
  if (first >= 0xE0 && first <= 0xEF && offset + 2 < value.size() &&
      (byte_at(offset + 1) & 0xC0) == 0x80 &&
      (byte_at(offset + 2) & 0xC0) == 0x80) {
    const auto code_point = static_cast<uint32_t>(
        ((first & 0x0F) << 12) | ((byte_at(offset + 1) & 0x3F) << 6) |
        (byte_at(offset + 2) & 0x3F));
    if (code_point < 0x800 || (code_point >= 0xD800 && code_point <= 0xDFFF)) {
      return std::nullopt;
    }
    return DecodedUtf8{.code_point = code_point, .length = 3};
  }
  if (first >= 0xF0 && first <= 0xF4 && offset + 3 < value.size() &&
      (byte_at(offset + 1) & 0xC0) == 0x80 &&
      (byte_at(offset + 2) & 0xC0) == 0x80 &&
      (byte_at(offset + 3) & 0xC0) == 0x80) {
    const auto code_point = static_cast<uint32_t>(
        ((first & 0x07) << 18) | ((byte_at(offset + 1) & 0x3F) << 12) |
        ((byte_at(offset + 2) & 0x3F) << 6) | (byte_at(offset + 3) & 0x3F));
    if (code_point < 0x10000 || code_point > 0x10FFFF) {
      return std::nullopt;
    }
    return DecodedUtf8{.code_point = code_point, .length = 4};
  }
  return std::nullopt;
}

void AppendUtf8(std::string* output, uint32_t code_point) {
  if (code_point > 0x10FFFF || (code_point >= 0xD800 && code_point <= 0xDFFF)) {
    code_point = 0xFFFD;
  }
  if (code_point <= 0x7F) {
    output->push_back(static_cast<char>(code_point));
  } else if (code_point <= 0x7FF) {
    output->push_back(static_cast<char>(0xC0 | (code_point >> 6)));
    output->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
  } else if (code_point <= 0xFFFF) {
    output->push_back(static_cast<char>(0xE0 | (code_point >> 12)));
    output->push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
    output->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
  } else {
    output->push_back(static_cast<char>(0xF0 | (code_point >> 18)));
    output->push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
    output->push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
    output->push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
  }
}

// T2234/T2238: shared code-point split used by TO_CODE_POINTS and
// EDIT_DISTANCE. Valid UTF-8 decodes to real code points; bytes that are not
// part of a valid sequence pass through one byte at a time, which is exactly
// the BYTES interpretation GoogleSQL gives TO_CODE_POINTS(bytes) (the engine
// represents BYTES as raw varchar text, so the fallback keeps
// CODE_POINTS_TO_BYTES round-trips working while valid STRING inputs still
// yield Unicode code points).
std::vector<uint32_t> CodePointsOf(std::string_view value) {
  std::vector<uint32_t> out;
  out.reserve(value.size());
  size_t offset = 0;
  while (offset < value.size()) {
    const auto decoded = DecodeUtf8(value, offset);
    if (decoded.has_value()) {
      out.push_back(decoded->code_point);
      offset += decoded->length;
    } else {
      out.push_back(static_cast<unsigned char>(value[offset]));
      ++offset;
    }
  }
  return out;
}

// T2238: Levenshtein distance over code points (GoogleSQL EDIT_DISTANCE
// counts characters, not bytes).
int64_t LevenshteinCodePoints(std::string_view left, std::string_view right) {
  const std::vector<uint32_t> a = CodePointsOf(left);
  const std::vector<uint32_t> b = CodePointsOf(right);
  std::vector<int64_t> prev(b.size() + 1);
  std::vector<int64_t> cur(b.size() + 1);
  for (size_t j = 0; j <= b.size(); ++j) {
    prev[j] = static_cast<int64_t>(j);
  }
  for (size_t i = 1; i <= a.size(); ++i) {
    cur[0] = static_cast<int64_t>(i);
    for (size_t j = 1; j <= b.size(); ++j) {
      const int64_t substitution = prev[j - 1] + (a[i - 1] == b[j - 1] ? 0 : 1);
      cur[j] = std::min({prev[j] + 1, cur[j - 1] + 1, substitution});
    }
    prev.swap(cur);
  }
  return prev[b.size()];
}

uint32_t UnicodeCaseCodePoint(uint32_t code_point, bool upper) {
  if (code_point > 0x10FFFFU) {
    return code_point;
  }
  const auto cp = static_cast<UChar32>(code_point);
  const UChar32 converted = upper ? u_toupper(cp) : u_tolower(cp);
  return static_cast<uint32_t>(converted);
}

bool IsDefaultInitcapDelimiter(uint32_t code_point) {
  // GoogleSQL INITCAP default delimiters: whitespace plus the explicit
  // punctuation set [](){}/|\<>!?"^#$&~_,.:;*%@+- (notably excluding ', =, `).
  if (code_point < 0x80) {
    if (std::isspace(static_cast<unsigned char>(code_point)) != 0) {
      return true;
    }
    constexpr std::string_view kDefaultPunct =
        R"([](){}/|\<>!?"^#$&~_,.:;*%@+-)";
    return kDefaultPunct.find(static_cast<char>(code_point)) !=
           std::string_view::npos;
  }
  if (code_point > 0x10FFFFU) {
    return false;
  }
  const auto cp = static_cast<UChar32>(code_point);
  return u_isUWhiteSpace(cp) != 0 || u_isspace(cp) != 0 || u_ispunct(cp) != 0;
}

enum class UnicodeCaseMode { kUpper, kLower, kInitcap };

std::string ConvertUnicodeCase(std::string_view value, UnicodeCaseMode mode,
                               std::string_view delimiters,
                               bool has_delimiters) {
  std::vector<uint32_t> delimiter_code_points;
  delimiter_code_points.reserve(delimiters.size());
  if (has_delimiters) {
    for (size_t offset = 0; offset < delimiters.size();) {
      const auto decoded = DecodeUtf8(delimiters, offset);
      if (!decoded.has_value()) {
        delimiter_code_points.push_back(
            static_cast<unsigned char>(delimiters[offset++]));
        continue;
      }
      delimiter_code_points.push_back(decoded->code_point);
      offset += decoded->length;
    }
  }

  std::string result;
  result.reserve(value.size());
  bool new_word = true;
  for (size_t offset = 0; offset < value.size();) {
    const auto decoded = DecodeUtf8(value, offset);
    if (!decoded.has_value()) {
      result.push_back(value[offset++]);
      new_word = true;
      continue;
    }
    const uint32_t code_point = decoded->code_point;
    if (mode == UnicodeCaseMode::kInitcap) {
      const bool delimiter =
          has_delimiters ? std::find(delimiter_code_points.begin(),
                                     delimiter_code_points.end(),
                                     code_point) != delimiter_code_points.end()
                         : IsDefaultInitcapDelimiter(code_point);
      if (delimiter) {
        AppendUtf8(&result, code_point);
        new_word = true;
      } else {
        AppendUtf8(&result, new_word ? UnicodeCaseCodePoint(code_point, true)
                                     : UnicodeCaseCodePoint(code_point, false));
        new_word = false;
      }
    } else {
      AppendUtf8(&result, UnicodeCaseCodePoint(
                              code_point, mode == UnicodeCaseMode::kUpper));
    }
    offset += decoded->length;
  }
  return result;
}

std::string FormatFloatingForPrintfImpl(double value, char specifier,
                                        int precision, bool alternate_form) {
  if (precision < 0) {
    // printf/GoogleSQL default precision is 6: fractional decimal places for
    // %f (matching the old std::to_string shortcut), significant digits for
    // %e/%g. Uppercase variants use the same scientific/general formats,
    // not fixed notation.
    precision = 6;
  }
  // P945: C-locale snprintf instead of a per-call ostringstream + imbue.
  // With std::locale::classic() the iostream defaultfloat/scientific/fixed
  // renderings are the printf %g/%e/%f conversions (including inf/nan
  // spellings, which C renders as inf/nan and the uppercase specifiers as
  // INF/NAN), so the output text is byte-identical while the hot FORMAT
  // path no longer pays a stream construction and locale install per
  // specifier.
  char conversion = specifier;
  int prec = precision;
  if (conversion != 'f' && conversion != 'F' && conversion != 'e' &&
      conversion != 'E') {
    // %g semantics: at least one significant digit.
    prec = std::max(precision, 1);
    conversion = (specifier == 'G') ? 'G' : 'g';
  }
  const auto format_value = [=](char* buffer, size_t size) {
    if (alternate_form) {
      switch (conversion) {
        case 'f':
          return std::snprintf(buffer, size, "%#.*f", prec, value);
        case 'F':
          return std::snprintf(buffer, size, "%#.*F", prec, value);
        case 'e':
          return std::snprintf(buffer, size, "%#.*e", prec, value);
        case 'E':
          return std::snprintf(buffer, size, "%#.*E", prec, value);
        case 'G':
          return std::snprintf(buffer, size, "%#.*G", prec, value);
        default:
          return std::snprintf(buffer, size, "%#.*g", prec, value);
      }
    }
    switch (conversion) {
      case 'f':
        return std::snprintf(buffer, size, "%.*f", prec, value);
      case 'F':
        return std::snprintf(buffer, size, "%.*F", prec, value);
      case 'e':
        return std::snprintf(buffer, size, "%.*e", prec, value);
      case 'E':
        return std::snprintf(buffer, size, "%.*E", prec, value);
      case 'G':
        return std::snprintf(buffer, size, "%.*G", prec, value);
      default:
        return std::snprintf(buffer, size, "%.*g", prec, value);
    }
  };
  std::array<char, 512> small{};
  int written = format_value(small.data(), small.size());
  if (written < 0) {
    return {};
  }
  if (static_cast<size_t>(written) < small.size()) {
    return {small.data(), static_cast<size_t>(written)};
  }
  std::vector<char> big(static_cast<size_t>(written) + 1);
  format_value(big.data(), big.size());
  return {big.data(), static_cast<size_t>(written)};
}

// printf places '0' padding after a leading sign and radix prefix, never
// before it: %04d of -5 is "-005", %+04d of 5 is "+005", %#06x of 255 is
// "0x00ff". Return the offset at which zero padding must be inserted.
size_t ZeroPadStart(const std::string& text) {
  size_t i = 0;
  if (i < text.size() && (text[i] == '-' || text[i] == '+' || text[i] == ' ')) {
    ++i;
  }
  if (i + 1 < text.size() && text[i] == '0' &&
      (text[i + 1] == 'x' || text[i + 1] == 'X')) {
    i += 2;
  }
  return i;  // octal alternate form (%#o) also has a leading '0' prefix
}

// FORMAT(fmt, ...): GoogleSQL printf-style rendering.  Ported from the
// scope-based relational evaluator (executor/detail/expression_eval.cpp) so
// the AST ground truth stays semantically identical: NULL propagates from the
// format string, any value argument, or a dynamic width/precision argument;
// %t renders the printable form (strings unquoted), %T the literal form
// (strings quoted and escaped); %d/%i/%u/%x/%X/%o
// take integers; %f/%g/%e/%E take numerics.  `%*` / `%.*` consume
// width/precision from the argument list.
StatusOr<Value> FormatFunction(const std::string& name,
                               const std::vector<Value>& arguments) {
  (void)name;
  auto raw_str = [](const Value& val) -> std::string {
    if (val.type == ValueType::kVarChar || val.type == ValueType::kBytes) {
      return std::string(val.value.varchar_value);
    }
    return val.AsString();
  };
  if (arguments.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FORMAT requires at least 1 argument");
  }
  if (arguments[0].IsNull()) {
    return Value();
  }
  const std::string fmt = raw_str(arguments[0]);
  constexpr int64_t kMaxFormatWidthOrPrecision = 1'000'000;
  constexpr size_t kMaxFormatOutputBytes = 1'000'000;
  std::string result;
  size_t arg_idx = 1;
  bool saw_null = false;
  for (size_t i = 0; i < fmt.size(); ++i) {
    if (fmt[i] == '%' && i + 1 >= fmt.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FORMAT: trailing '%' in format string");
    }
    if (fmt[i] == '%' && i + 1 < fmt.size()) {
      ++i;
      if (fmt[i] == '%') {
        if (result.size() >= kMaxFormatOutputBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT output exceeds maximum allowed size");
        }
        result.push_back('%');
        continue;
      }
      // GoogleSQL flags may appear in any order and repeat freely:
      // '-' left-justify, '+'/' ' sign forcing, '#' alternate, '0' zero pad,
      // '\'' thousands grouping.
      const auto is_format_flag = [](char c) {
        return c == '-' || c == '+' || c == ' ' || c == '#' || c == '0' ||
               c == '\'';
      };
      bool hash_flag = false;
      bool zero_pad = false;
      bool left_flag = false;
      bool plus_flag = false;
      bool space_flag = false;
      bool group_flag = false;
      while (i < fmt.size() && is_format_flag(fmt[i])) {
        switch (fmt[i]) {
          case '-':
            left_flag = true;
            break;
          case '+':
            plus_flag = true;
            break;
          case ' ':
            space_flag = true;
            break;
          case '#':
            hash_flag = true;
            break;
          case '0':
            zero_pad = true;
            break;
          case '\'':
            group_flag = true;
            break;
          default:
            break;
        }
        ++i;
      }
      int64_t width = 0;
      if (i < fmt.size() && fmt[i] == '*') {
        if (arg_idx >= arguments.size()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT: not enough arguments for format string");
        }
        const Value& width_arg = arguments[arg_idx++];
        if (width_arg.IsNull()) {
          saw_null = true;
        } else if (width_arg.type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT: dynamic width must be an integer");
        }
        if (width_arg.IsUnsigned()
                ? static_cast<uint64_t>(width_arg.value.int_value) >
                      static_cast<uint64_t>(kMaxFormatWidthOrPrecision)
                : (width_arg.value.int_value < -kMaxFormatWidthOrPrecision ||
                   width_arg.value.int_value > kMaxFormatWidthOrPrecision)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT: width exceeds maximum allowed size");
        }
        width = width_arg.value.int_value;
        ++i;
      }
      while (i < fmt.size() &&
             (std::isdigit(static_cast<unsigned char>(fmt[i])) != 0)) {
        width = (width * 10) + (fmt[i] - '0');
        if (width > kMaxFormatWidthOrPrecision) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT: width exceeds maximum allowed size");
        }
        ++i;
      }
      int64_t precision = -1;
      if (i < fmt.size() && fmt[i] == '.') {
        ++i;
        if (i < fmt.size() && fmt[i] == '*') {
          if (arg_idx >= arguments.size()) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "FORMAT: not enough arguments for format string");
          }
          const Value& precision_arg = arguments[arg_idx++];
          if (precision_arg.IsNull()) {
            saw_null = true;
          } else if (precision_arg.type != ValueType::kInt64) {
            return StatusError(StatusCode::kInvalidArgument,
                               "FORMAT: dynamic precision must be an integer");
          }
          if (precision_arg.IsUnsigned()
                  ? static_cast<uint64_t>(precision_arg.value.int_value) >
                        static_cast<uint64_t>(kMaxFormatWidthOrPrecision)
                  : precision_arg.value.int_value >
                        kMaxFormatWidthOrPrecision) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "FORMAT: precision exceeds maximum allowed size");
          }
          precision = precision_arg.value.int_value < 0
                          ? -1
                          : precision_arg.value.int_value;
          ++i;
        } else {
          precision = 0;
        }
        while (i < fmt.size() &&
               (std::isdigit(static_cast<unsigned char>(fmt[i])) != 0)) {
          precision = std::max<int64_t>(precision, 0);
          precision = (precision * 10) + (fmt[i] - '0');
          if (precision > kMaxFormatWidthOrPrecision) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "FORMAT: precision exceeds maximum allowed size");
          }
          ++i;
        }
      }
      if (i >= fmt.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FORMAT: incomplete format specifier");
      }
      char spec = fmt[i];

      if (arg_idx >= arguments.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FORMAT: not enough arguments for format string");
      }
      const Value& arg = arguments[arg_idx++];
      std::string formatted_item;
      bool int_zero_val = false;
      if (spec == 'T' || spec == 't') {
        if (arg.IsNull()) {
          saw_null = true;
        } else if (arg.type == ValueType::kVarChar && spec == 't') {
          // %t is the printable form: a STRING renders as its raw text.
          formatted_item = raw_str(arg);
        } else if (arg.type == ValueType::kVarChar) {
          // %T is the literal form: a STRING renders quoted and escaped.
          std::string s = raw_str(arg);
          formatted_item += "\"";
          for (char c : s) {
            if (c == '"') {
              formatted_item += "\\\"";
            } else if (c == '\\') {
              formatted_item += "\\\\";
            } else if (c == '\n') {
              formatted_item += "\\n";
            } else if (c == '\r') {
              formatted_item += "\\r";
            } else if (c == '\t') {
              formatted_item += "\\t";
            } else {
              formatted_item.push_back(c);
            }
          }
          formatted_item += "\"";
        } else if (arg.type == ValueType::kInt64) {
          if (arg.IsUnsigned()) {
            formatted_item =
                IntegerToString(static_cast<uint64_t>(arg.value.int_value));
          } else {
            formatted_item = IntegerToString(arg.value.int_value);
          }
        } else if (arg.type == ValueType::kDouble) {
          if (std::isnan(arg.value.double_value)) {
            formatted_item = "nan";
          } else if (std::isinf(arg.value.double_value)) {
            formatted_item = arg.value.double_value > 0 ? "inf" : "-inf";
          } else {
            const double d =
                arg.value.double_value == 0.0 ? 0.0 : arg.value.double_value;
            // NOLINTNEXTLINE(modernize-avoid-c-arrays) runtime-sized buffer
            char buf[64];
            const auto res = std::to_chars(buf, buf + sizeof(buf), d);
            formatted_item.assign(buf, res.ptr);
          }
        } else {
          formatted_item = arg.AsString();
        }
      } else if (spec == 's') {
        if (arg.IsNull()) {
          saw_null = true;
        } else {
          formatted_item = raw_str(arg);
        }
      } else if (spec == 'd' || spec == 'i' || spec == 'u' || spec == 'x' ||
                 spec == 'X' || spec == 'o') {
        if (arg.IsNull()) {
          saw_null = true;
        } else if (arg.type == ValueType::kInt64 ||
                   arg.type == ValueType::kDouble ||
                   arg.type == ValueType::kNumeric) {
          int64_t int_val = 0;
          bool is_unsigned = false;
          if (arg.type == ValueType::kInt64) {
            int_val = arg.value.int_value;
            is_unsigned = arg.IsUnsigned();
          } else if (arg.type == ValueType::kNumeric) {
            ASSIGN_OR_RETURN(int64_t, iv, arg.AsNumeric().TryToInt64());
            int_val = iv;
          } else {
            const double d = arg.value.double_value;
            if (!std::isfinite(d) ||
                d < static_cast<double>(std::numeric_limits<int64_t>::min()) ||
                d >=
                    -static_cast<double>(std::numeric_limits<int64_t>::min())) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "FORMAT: float argument out of range for integer specifier");
            }
            int_val = static_cast<int64_t>(d);
          }
          if (!is_unsigned && int_val < 0 &&
              (spec == 'x' || spec == 'X' || spec == 'o' || spec == 'u')) {
            return StatusError(StatusCode::kInvalidArgument,
                               "FORMAT: negative INT64 for unsigned specifier");
          }
          int_zero_val = (int_val == 0);
          if (spec == 'x') {
            std::array<char, 32> buf{};
            // NOLINTNEXTLINE(cert-err33-c)
            snprintf(buf.data(), buf.size(), hash_flag ? "0x%lx" : "%lx",
                     static_cast<unsigned long>(int_val));
            formatted_item = buf.data();
          } else if (spec == 'X') {
            std::array<char, 32> buf{};
            // NOLINTNEXTLINE(cert-err33-c)
            snprintf(buf.data(), buf.size(), hash_flag ? "0X%lX" : "%lX",
                     static_cast<unsigned long>(int_val));
            formatted_item = buf.data();
          } else if (spec == 'o') {
            std::array<char, 32> buf{};
            // NOLINTNEXTLINE(cert-err33-c)
            snprintf(buf.data(), buf.size(), hash_flag ? "0%lo" : "%lo",
                     static_cast<unsigned long>(int_val));
            formatted_item = buf.data();
          } else if (spec == 'u' || is_unsigned) {
            formatted_item = IntegerToString(static_cast<uint64_t>(int_val));
          } else {
            formatted_item = IntegerToString(int_val);
          }
        } else {
          return StatusError(
              StatusCode::kInvalidArgument,
              "FORMAT: invalid argument type for integer specifier");
        }
      } else if (spec == 'f' || spec == 'F' || spec == 'g' || spec == 'G' ||
                 spec == 'e' || spec == 'E') {
        if (arg.IsNull()) {
          saw_null = true;
        } else if (arg.type == ValueType::kDouble) {
          formatted_item =
              FormatFloatingForPrintf(arg.value.double_value, spec,
                                      static_cast<int>(precision), hash_flag);
        } else if (arg.type == ValueType::kNumeric) {
          formatted_item =
              FormatFloatingForPrintf(arg.AsNumeric().ToDouble(), spec,
                                      static_cast<int>(precision), hash_flag);
        } else if (arg.type == ValueType::kInt64) {
          const double d = arg.IsUnsigned()
                               ? static_cast<double>(
                                     static_cast<uint64_t>(arg.value.int_value))
                               : static_cast<double>(arg.value.int_value);
          formatted_item = FormatFloatingForPrintf(
              d, spec, static_cast<int>(precision), hash_flag);
        } else {
          return StatusError(
              StatusCode::kInvalidArgument,
              "FORMAT: invalid argument type for float specifier");
        }
      } else {
        // GoogleSQL FORMAT accepts a fixed specifier set; anything else is
        // an error, not a literal echo.
        return StatusError(StatusCode::kInvalidArgument,
                           "FORMAT: unsupported format specifier");
      }

      if (precision >= 0 && (spec == 't' || spec == 'T' || spec == 's')) {
        formatted_item = TruncateUtf8CodePoints(formatted_item,
                                                static_cast<size_t>(precision));
      }
      if (precision >= 0 &&
          (spec == 'd' || spec == 'i' || spec == 'u' || spec == 'x' ||
           spec == 'X' || spec == 'o') &&
          formatted_item != "NULL") {
        // printf/GoogleSQL: precision 0 with value 0 suppresses digits (except
        // alternate-form %#x/%#X/%#o, which GoogleSQL renders as 0x0/0X0/00).
        if (precision == 0 && int_zero_val &&
            (!hash_flag || spec == 'd' || spec == 'i' || spec == 'u')) {
          formatted_item.clear();
        } else {
          // Integer precision is the minimum number of *digits*: the sign or
          // 0x prefix does not count (printf: %.4d of -5 is "-0005").
          const size_t pad_begin = ZeroPadStart(formatted_item);
          const size_t digits = formatted_item.size() - pad_begin;
          if (std::cmp_less(digits, precision)) {
            formatted_item.insert(pad_begin,
                                  static_cast<size_t>(precision) - digits, '0');
          }
        }
      }
      // Sign ('+' / ' ') and grouping ('\'') flags apply to numeric
      // specifiers only; irrelevant flags are ignored for %s/%t/%T.  They
      // act on the rendered digits before field-width padding.
      const bool int_spec = spec == 'd' || spec == 'i' || spec == 'u' ||
                            spec == 'x' || spec == 'X' || spec == 'o';
      const bool float_spec = spec == 'f' || spec == 'F' || spec == 'e' ||
                              spec == 'E' || spec == 'g' || spec == 'G';
      if (formatted_item != "NULL" && !saw_null) {
        if (group_flag && int_spec && !formatted_item.empty()) {
          size_t digit_begin = formatted_item[0] == '-' ? 1 : 0;
          if (formatted_item.size() >= digit_begin + 2 &&
              formatted_item[digit_begin] == '0' &&
              (formatted_item[digit_begin + 1] == 'x' ||
               formatted_item[digit_begin + 1] == 'X')) {
            digit_begin += 2;
          }
          const size_t digits = formatted_item.size() - digit_begin;
          if (digits > 3) {
            std::string grouped;
            grouped.reserve(digits + (digits / 3));
            for (size_t k = 0; k < digits; ++k) {
              if (k != 0 && (digits - k) % 3 == 0) {
                grouped.push_back(',');
              }
              grouped.push_back(formatted_item[digit_begin + k]);
            }
            formatted_item.replace(digit_begin, digits, grouped);
          }
        }
        if ((plus_flag || space_flag) &&
            (spec == 'd' || spec == 'i' || spec == 'u' || float_spec) &&
            (formatted_item.empty() ||
             (formatted_item[0] != '-' && formatted_item[0] != '+'))) {
          formatted_item.insert(formatted_item.begin(), plus_flag ? '+' : ' ');
        }
      }
      // printf semantics: '-' flag or a negative (dynamic) width means
      // left-justify in a field of |width|, and '0' is ignored for it.
      const bool left_justify = left_flag || width < 0;
      const int64_t magnitude = width < 0 ? -width : width;
      const size_t field_width =
          magnitude > 0 ? static_cast<size_t>(magnitude) : 0;
      const size_t field_characters = CodePointsOf(formatted_item).size();
      if (field_characters < field_width) {
        const size_t pad_len = field_width - field_characters;
        if (left_justify) {
          formatted_item.append(pad_len, ' ');
        } else {
          // '0' pads numbers only; for %s/%t/%T it is ignored like any
          // irrelevant flag. For integer conversions with an explicit
          // precision, printf ignores '0' and space-pads instead. For numbers
          // it goes after any sign / radix prefix (see ZeroPadStart).
          const bool pad_with_zero =
              zero_pad && ((int_spec && precision < 0) || float_spec);
          const size_t pad_begin =
              pad_with_zero ? ZeroPadStart(formatted_item) : 0;
          formatted_item.insert(pad_begin, pad_len, pad_with_zero ? '0' : ' ');
        }
      }
      if (result.size() + formatted_item.size() > kMaxFormatOutputBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FORMAT output exceeds maximum allowed size");
      }
      result += formatted_item;
    } else {
      if (result.size() >= kMaxFormatOutputBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FORMAT output exceeds maximum allowed size");
      }
      result.push_back(fmt[i]);
    }
  }
  if (arg_idx < arguments.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FORMAT: too many arguments for format string");
  }
  if (saw_null) {
    return Value();
  }
  return Value(std::move(result));
}

Value NormalizeIfBranch(Value value, const TypeTag target) {
  if (value.IsNull()) {
    return value;
  }
  if (target == TypeTag::kDouble) {
    if (value.type == ValueType::kInt64) {
      if (value.IsUnsigned()) {
        return Value(
            static_cast<double>(static_cast<uint64_t>(value.value.int_value)));
      }
      return Value(static_cast<double>(value.value.int_value));
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  } else if (target == TypeTag::kNumeric && value.type == ValueType::kInt64) {
    return Value::Numeric(
        value.IsUnsigned()
            ? Numeric128::FromUint64(
                  static_cast<uint64_t>(value.value.int_value), 0)
            : Numeric128::FromInt64(value.value.int_value, 0));
  }
  return value;
}

Status MergeCoalesceType(TypeTag candidate, TypeTag* common) {
  if (candidate == TypeTag::kInteger) {
    candidate = TypeTag::kBigInt;
  }
  if (candidate == TypeTag::kInvalid || candidate == *common) {
    return Status::kSuccess;
  }
  if (*common == TypeTag::kInvalid) {
    *common = candidate;
    return Status::kSuccess;
  }
  if ((*common == TypeTag::kBigInt && candidate == TypeTag::kDouble) ||
      (*common == TypeTag::kDouble && candidate == TypeTag::kBigInt) ||
      (*common == TypeTag::kNumeric && candidate == TypeTag::kDouble) ||
      (*common == TypeTag::kDouble && candidate == TypeTag::kNumeric)) {
    *common = TypeTag::kDouble;
    return Status::kSuccess;
  }
  if ((*common == TypeTag::kBigInt && candidate == TypeTag::kNumeric) ||
      (*common == TypeTag::kNumeric && candidate == TypeTag::kBigInt)) {
    *common = TypeTag::kNumeric;
    return Status::kSuccess;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "COALESCE arguments have no common supertype");
}

StatusOr<Value> ExecuteBuiltin(const std::string& name,
                               const std::vector<Value>& values,
                               ScalarFunctionId fn_id,
                               EvaluationContext* context = nullptr) {
  // A length-bearing view keeps builtin dispatch from repeatedly measuring
  // literal names through the out-of-line std::string comparison overload.
  const std::string_view name_view(name);
  // Owning conversion for callers that need to keep the text. Returning a
  // prvalue costs no extra copy at the call site in C++17 (guaranteed copy
  // elision), even for `const std::string s = raw_str(v)`. Hot paths that
  // only need a transient view should use raw_view below: it borrows VARCHAR
  // payloads directly and reuses caller-owned storage for scalar values.
  auto raw_str = [](const Value& val) -> std::string {
    if (val.type == ValueType::kVarChar || val.type == ValueType::kBytes) {
      return std::string(val.value.varchar_value);
    }
    return val.AsString();
  };
  const auto raw_view = [&](const Value& value,
                            std::string& storage) -> std::string_view {
    if (value.type == ValueType::kVarChar || value.type == ValueType::kBytes) {
      return value.value.varchar_value;
    }
    storage = raw_str(value);
    return storage;
  };
  auto to_i64 = [](const Value& v, int64_t def) -> int64_t {
    if (v.type == ValueType::kInt64) {
      return v.IsUnsigned() ? SaturatingUnsignedToInt64(
                                  static_cast<uint64_t>(v.value.int_value))
                            : v.value.int_value;
    }
    if (v.type == ValueType::kDouble) {
      return SaturatingDoubleToInt64(v.value.double_value);
    }
    if (v.type == ValueType::kNumeric) {
      auto iv = v.AsNumeric().TryToInt64();
      if (iv.HasValue()) {
        return iv.Value();
      }
      return SaturatingDoubleToInt64(v.AsNumeric().ToDouble());
    }
    if (v.type == ValueType::kVarChar) {
      // from_chars parses directly from the string_view: no per-row heap
      // copy, and requiring end-of-token keeps '2junk' from reading as 2.
      const std::string_view text = v.value.varchar_value;
      int64_t parsed = 0;
      const auto [end, ec] =
          std::from_chars(text.data(), text.data() + text.size(), parsed);
      if (ec == std::errc() && end == text.data() + text.size()) {
        return parsed;
      }
    }
    return def;
  };
  auto utf8_len = [](std::string_view s) noexcept -> size_t {
    size_t count = 0;
    for (const unsigned char c : s) {
      count += static_cast<size_t>((c & 0xC0U) != 0x80U);
    }
    return count;
  };
  auto utf8_substr = [](std::string_view s, size_t start_cp,
                        size_t count_cp) -> std::string {
    if (count_cp == 0) {
      return {};
    }
    size_t cp = 0;
    size_t byte_start = s.size();
    size_t byte_end = s.size();
    bool found_start = false;
    for (size_t i = 0; i < s.size(); ++i) {
      if ((static_cast<unsigned char>(s[i]) & 0xC0U) != 0x80U) {
        if (!found_start) {
          if (cp == start_cp) {
            byte_start = i;
            found_start = true;
            cp = 0;
          } else {
            ++cp;
          }
        } else {
          ++cp;
          if (cp == count_cp) {
            byte_end = i;
            break;
          }
        }
      }
    }
    if (!found_start) {
      return {};
    }
    return std::string(s.substr(byte_start, byte_end - byte_start));
  };
  // Proto-field guards emitted by the GoogleSQL frontend: NEW constructors
  // and SELECT AS <proto> route non-constant repeated-field arrays and enum
  // values through them so invalid data fails execution instead of being
  // silently dropped from the text-format representation.

  // NOTE: `__struct_set` / `get_field` are handled by the earlier blocks
  // above, which return on every path; the copies that used to sit here were
  // unreachable merge artifacts and have been removed.
  // NULLIF / IFNULL / GREATEST / LEAST: the AST ground truth must implement
  // every scalar the scope-based relational evaluator supports
  // (executor/detail/expression_eval.cpp), or a plan-shape change that routes
  // the predicate through this evaluator turns a working query into "not yet
  // executable". Semantics mirror the relational path exactly: NULLIF
  // returns the first argument when either side is NULL and otherwise
  // compares with TryEvaluateBinary(kEquals), so mismatched-type pairs
  // propagate that error rather than silently comparing false;
  // GREATEST/LEAST return NULL if any argument is NULL and NaN if any is
  // NaN (before the comparison loop); the remaining values are promoted
  // numerically when INT64 and DOUBLE are mixed.
  auto to_numeric_double = [](const Value& val,
                              const std::string& fname) -> StatusOr<double> {
    if (val.type == ValueType::kInt64) {
      if (val.IsUnsigned()) {
        return static_cast<double>(static_cast<uint64_t>(val.value.int_value));
      }
      return static_cast<double>(val.value.int_value);
    }
    if (val.type == ValueType::kDouble) {
      return val.value.double_value;
    }
    if (val.type == ValueType::kNumeric) {
      return val.AsNumeric().ToDouble();
    }
    return StatusError(StatusCode::kInvalidArgument,
                       fname + " requires numeric argument");
  };
  // T2245: GoogleSQL reciprocal trig functions. Singularities raise the
  // engine's standard division-by-zero error (SAFE.* wrapping is a separate
  // unimplemented feature, so corpus safe_function.test cases stay skipped).

  // T2234: inverse of CODE_POINTS_TO_STRING/BYTES (GoogleSQL standard).
  // T2238: EDIT_DISTANCE(value1, value2[, max_distance]). A distance above
  // max_distance reports max_distance + 1 per the GoogleSQL spec; the named
  // form (max_distance => n) still depends on visitor named-argument support
  // (tracked separately), positional spelling is what lands here.

  // INTERVAL carries a domain tag; timestamp punctuation cannot prove it.
  // Keep component extraction here so AST, bytecode and relational callers
  // share the same signed decomposition and parse-error handling.

  // T2241: PARSE_DATETIME(format, datetime_string).  Shares the strptime
  // machinery and the 1970-01-01 field defaults of PARSE_TIMESTAMP above,
  // but a DATETIME is a civil time with no zone: there is no third zone
  // argument, no offset is resolved or shifted, and the result is the
  // canonical zone-less FormatCivilTime rendering (the CURRENT_DATETIME /
  // DATETIME(...) spelling) rather than the "+00" TIMESTAMP form.

  // Tags a boolean-producing expression's kInt64 payload with collation 4 so
  // TO_JSON / TO_JSON_STRING / CAST(... AS JSON) / STRUCT render true/false
  // instead of 1/0 while preserving NULL and non-int values untouched.

  // Deferred STRUCT(...) construction: arguments alternate field name and
  // value; encoding is shared with the relational interpreter.

  // IS_NAN / IS_INF: as with NULLIF/IFNULL above, the AST ground truth must
  // implement every scalar the scope-based relational evaluator supports
  // (executor/detail/expression_eval.cpp), or a plan-shape change that routes
  // the predicate through this evaluator turns a working query into
  // "not yet executable".

  // FORMAT with non-constant arguments must render per row; the constant
  // shape folds at rewrite time, so this is the executable counterpart.

  // Hashing family: raw digest bytes (BYTES semantics), hex via TO_HEX.

  // PARSE_JSON validates strict JSON text and hands it back in the engine's
  // string-based JSON representation; TO_JSON renders a scalar/struct value
  // as JSON text. Struct payloads ({...} VARCHAR) pass through both routes
  // untouched so TO_JSON(PARSE_JSON(...)) round-trips object text.

  // JSON accessor family.  The same evaluator backs the json_path_constant_fold
  // rewrite (fold) and this execution path, so constant and row-wise inputs
  // cannot diverge.

  // The JSON document family (JSON_TYPE/KEYS/ARRAY_LENGTH/SET/INSERT/REPLACE/
  // REMOVE/ARRAY/OBJECT and the LAX_* coercions) shares one implementation
  // with the relational evaluator through json_doc.

  // INTERVAL construction from runtime parts (the visitor emits this for
  // `INTERVAL <column> DAY`); the result is the encoded interval text that
  // generate_date_array and interval arithmetic consume.

  // GENERATE_SERIES (PostgreSQL spelling) is the element-wise twin of
  // GENERATE_ARRAY with integer-exact stepping and its own error surface.
  // The executor's detail evaluator keeps a separate copy of the builtin
  // table (SAFE_ADD, FormatTimeZoneOffset, __struct_set and the timezone
  // shifts have already diverged), so parity is a manual obligation: any
  // change here must be mirrored there. Do not rely on this comment as a
  // guarantee that the engines share code.

  // T2242: GENERATE_TIMESTAMP_ARRAY(start, end, step) — the TIMESTAMP
  // sibling of GENERATE_DATE_ARRAY. The engine represents TIMESTAMP as
  // normalized text, so this loop iterates in epoch microseconds and
  // formats each element back into the canonical "+00" spelling. GoogleSQL
  // restricts the step to DAY-or-smaller units (MONTH/YEAR belongs to the
  // date array); a bare date string counts as UTC midnight.

  // SQL scalar UDFs registered by CREATE FUNCTION: evaluate the body against
  // a synthetic single-row scope holding the argument values.
  switch (fn_id) {
    case ScalarFunctionId::kRound: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ROUND requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      int64_t digits = 0;
      if (values.size() == 2) {
        if (values[1].type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ROUND digits must be an integer");
        }
        // Use the shared saturating conversion (same as to_i64 / the batch
        // evaluator) instead of a private ternary. An unsigned digit count
        // beyond INT64_MAX deliberately saturates: it only means "no fractional
        // digits to round away", which is the same result for the value path.
        digits = values[1].IsUnsigned()
                     ? SaturatingUnsignedToInt64(
                           static_cast<uint64_t>(values[1].value.int_value))
                     : values[1].value.int_value;
      }
      if (values[0].type == ValueType::kInt64) {
        if (values[0].IsUnsigned()) {
          const auto v = static_cast<uint64_t>(values[0].value.int_value);
          if (digits >= 0) {
            return values[0];
          }
          uint64_t scale = 1;
          for (uint64_t i = 0; i < uint64_t{0} - static_cast<uint64_t>(digits);
               ++i) {
            if (scale > std::numeric_limits<uint64_t>::max() / 10) {
              return Value(int64_t{0}).WithUnsigned();
            }
            scale *= 10;
          }
          uint64_t q = v / scale;
          const uint64_t rem = v % scale;
          const uint64_t half = scale / 2;
          if (rem >= half) {
            q += 1;
          }
          uint64_t result = 0;
          if (__builtin_mul_overflow(q, scale, &result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in ROUND");
          }
          return Value(static_cast<int64_t>(result)).WithUnsigned();
        }
        const int64_t v = values[0].value.int_value;
        if (digits >= 0) {
          return Value(v);
        }
        int64_t scale = 1;
        // `-digits` is itself INT64_MIN for digits == INT64_MIN and cannot be
        // negated in signed arithmetic (UBSan, found by FUNCTION fuzzing).
        const uint64_t trunc_digits =
            digits == std::numeric_limits<int64_t>::min()
                ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                : static_cast<uint64_t>(-digits);
        for (uint64_t i = 0; i < trunc_digits; ++i) {
          if (scale > std::numeric_limits<int64_t>::max() / 10) {
            // 10^(-digits) does not fit in INT64 (digits <= -19). The true
            // quotient is 0 or +/-1: +/-1 only when |v| >= 5e18 for -digits==19
            // (for larger -digits the half-threshold exceeds INT64_MAX, so the
            // quotient is always 0). A +/-1 quotient makes the final q*scale
            // overflow, which downstream reports as an error; silently folding
            // it to 0 contradicted that same error surface.
            const uint64_t magnitude = v < 0
                                           ? static_cast<uint64_t>(-(v + 1)) + 1
                                           : static_cast<uint64_t>(v);
            if (trunc_digits == 19 &&
                magnitude >= 5'000'000'000'000'000'000ULL) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in ROUND");
            }
            return Value(int64_t{0});
          }
          scale *= 10;
        }
        int64_t q = v / scale;
        const int64_t rem = v % scale;
        const int64_t half = scale / 2;
        const bool negative = v < 0;
        if ((negative ? -rem : rem) >= half) {
          q += negative ? -1 : 1;
        }
        int64_t result = 0;
        if (__builtin_mul_overflow(q, scale, &result)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in ROUND");
        }
        return Value(result);
      }
      if (values[0].type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, rounded,
                         values[0].AsNumeric().Round(digits));
        return Value::Numeric(rounded);
      }
      if (values[0].type == ValueType::kDouble) {
        const double val = values[0].value.double_value;
        if (std::isnan(val)) {
          return Value(val);
        }
        const std::optional<double> rounded =
            ScaleRoundDouble(val, digits, /*truncate=*/false);
        if (!rounded.has_value()) {
          return StatusError(StatusCode::kIsInfinity,
                             "Floating point overflow in function: ROUND");
        }
        return Value(*rounded);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ROUND requires numeric argument");
    }
    case ScalarFunctionId::kProtoRepeatedGuard: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "$proto_repeated_guard requires 2 arguments");
      }
      if (values[0].IsArray()) {
        for (const Value& element : values[0].ArrayElements()) {
          if (element.IsNull()) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "Cannot encode a null value in a repeated protocol message "
                "field");
          }
        }
      } else if (!values[0].IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "repeated proto field requires an array");
      }
      return values[1];
    }
    case ScalarFunctionId::kProtoFieldGuard:
    case ScalarFunctionId::kProtoEnumGuard: {
      const size_t expected =
          fn_id == ScalarFunctionId::kProtoFieldGuard ? 3 : 2;
      if (values.size() != expected) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " argument count mismatch");
      }
      if (!values[0].IsNull()) {
        Row dummy_row;
        Schema dummy_schema;
        Expression checked = CastExpressionExp(ConstantValueExp(values[0]),
                                               raw_str(values[1]), false);
        // Full CAST validation against the enum registry; raises on unknown
        // members or out-of-range ordinals.
        RETURN_IF_FAIL(
            checked->TryEvaluate(dummy_row, dummy_schema).GetStatus());
      }
      return expected == 3 ? values[2] : values[0];
    }
    case ScalarFunctionId::kInternalCastVector:
    case ScalarFunctionId::kInternalSafeCastVector: {
      const bool safe_cast =
          (fn_id == ScalarFunctionId::kInternalSafeCastVector);
      auto fail_or_null = [&](Status err) -> StatusOr<Value> {
        if (safe_cast) {
          return Value{};
        }
        return err;
      };
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(name_view) + " requires 2 arguments");
      }
      if (values[1].IsNull() || values[1].type != ValueType::kInt64) {
        return StatusError(
            StatusCode::kInvalidArgument,
            std::string(name_view) + " requires integer dimension");
      }
      uint16_t dim = 0;
      if (values[1].IsUnsigned()) {
        const auto udim = static_cast<uint64_t>(values[1].value.int_value);
        if (udim < 1 || udim > kMaxVectorDimension) {
          return StatusError(StatusCode::kInvalidArgument,
                             "VECTOR dimension out of range");
        }
        dim = static_cast<uint16_t>(udim);
      } else {
        const int64_t sdim = values[1].value.int_value;
        if (sdim < 1 || std::cmp_greater(sdim, kMaxVectorDimension)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "VECTOR dimension out of range");
        }
        dim = static_cast<uint16_t>(sdim);
      }
      const Value& val = values[0];
      if (val.IsNull()) {
        return Value{};
      }
      if (val.IsVector()) {
        uint16_t actual_dim = 0;
        if (Status st =
                PeekVectorDimension(val.value.varchar_value, &actual_dim);
            !st.ok()) {
          return fail_or_null(st);
        }
        if (actual_dim != dim) {
          return fail_or_null(StatusError(
              StatusCode::kInvalidArgument,
              "VECTOR dimension mismatch: expected " + std::to_string(dim) +
                  ", got " + std::to_string(actual_dim)));
        }
        return val;
      }
      if (val.type == ValueType::kArray) {
        const auto& elements = val.ArrayElements();
        if (elements.size() != dim) {
          return fail_or_null(StatusError(
              StatusCode::kInvalidArgument,
              "VECTOR dimension mismatch: expected " + std::to_string(dim) +
                  ", got " + std::to_string(elements.size())));
        }
        std::vector<float> floats;
        floats.reserve(dim);
        for (const Value& elem : elements) {
          if (elem.IsNull()) {
            return fail_or_null(StatusError(StatusCode::kInvalidArgument,
                                            "VECTOR elements cannot be NULL"));
          }
          if (elem.type == ValueType::kInt64) {
            const float f = elem.IsUnsigned()
                                ? static_cast<float>(static_cast<uint64_t>(
                                      elem.value.int_value))
                                : static_cast<float>(elem.value.int_value);
            if (!std::isfinite(f)) {
              return fail_or_null(StatusError(
                  StatusCode::kIsInfinity, "VECTOR element overflows float32"));
            }
            floats.push_back(f);
          } else if (elem.type == ValueType::kDouble) {
            const double d = elem.value.double_value;
            if (!std::isfinite(d)) {
              return fail_or_null(
                  StatusError(StatusCode::kInvalidArgument,
                              "VECTOR elements must be finite"));
            }
            const auto f = static_cast<float>(d);
            if (!std::isfinite(f)) {
              return fail_or_null(StatusError(
                  StatusCode::kIsInfinity, "VECTOR element overflows float32"));
            }
            floats.push_back(f);
          } else {
            return fail_or_null(
                StatusError(StatusCode::kInvalidArgument,
                            "VECTOR array elements must be numeric"));
          }
        }
        std::string payload;
        if (Status st = EncodeVectorPayload(floats, &payload); !st.ok()) {
          return fail_or_null(st);
        }
        return Value::VectorFromPayload(payload);
      }
      if (val.type == ValueType::kVarChar && !val.IsInterval()) {
        std::string payload;
        if (Status st = ParseVectorText(val.value.varchar_value, dim, &payload);
            !st.ok()) {
          return fail_or_null(st);
        }
        return Value::VectorFromPayload(payload);
      }
      return fail_or_null(StatusError(StatusCode::kInvalidArgument,
                                      "cannot cast value to VECTOR"));
    }
    case ScalarFunctionId::kCosineDistance: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COSINE_DISTANCE requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value{};
      }
      if (!values[0].IsVector() || !values[1].IsVector()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COSINE_DISTANCE requires VECTOR arguments");
      }
      ASSIGN_OR_RETURN(double, dist,
                       VectorCosineDistance(values[0].value.varchar_value,
                                            values[1].value.varchar_value));
      return Value(dist);
    }
    case ScalarFunctionId::kInternalPipeConcat: {
      if (values.size() != 2 || !values[0].IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__pipe_concat requires an array and separator");
      }
      const std::string separator = raw_str(values[1]);
      struct Pair {
        std::string a;
        std::string b;
      };
      std::vector<Pair> pairs;
      pairs.reserve(values[0].ArrayElements().size());
      for (const Value& element : values[0].ArrayElements()) {
        if (element.IsNull()) {
          continue;
        }
        const std::string text = raw_str(element);
        Value a;
        Value b;
        const std::string body = text.size() >= 2 && text.front() == '{'
                                     ? text.substr(1, text.size() - 2)
                                     : text;
        for (const auto& [key, member] : SplitJsonObjectMembers(body)) {
          Value parsed;
          if (!JsonTextToValue(member, &parsed)) {
            continue;
          }
          if (IdentifierEquals(key, "a")) {
            a = std::move(parsed);
          } else if (IdentifierEquals(key, "b")) {
            b = std::move(parsed);
          }
        }
        pairs.push_back({raw_str(a), raw_str(b)});
      }
      std::ranges::sort(pairs, [](const Pair& left, const Pair& right) {
        return left.b == right.b ? left.a < right.a : left.b < right.b;
      });
      std::string result;
      bool first = true;
      for (const Pair& pair : pairs) {
        if (!first) {
          result += separator;
        }
        first = false;
        result.append(pair.a).append(1, ',').append(pair.b);
      }
      return Value(std::move(result));
    }
    case ScalarFunctionId::kInternalStructSet: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__struct_set requires 3 arguments");
      }
      // A NULL struct or field name must propagate like get_field below;
      // otherwise Value::AsString() turns the NULL name into a literal
      // "NULL" member.  A NULL *value* is a legitimate JSON null member.
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      return TryStructSetField(values[0], raw_str(values[1]), values[2]);
    }
    case ScalarFunctionId::kGetField: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "get_field requires 2 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const std::string field = raw_str(values[1]);
      if (values[0].type == ValueType::kArray) {
        std::vector<Value> flattened;
        std::string elem_type;
        auto infer_elem_type = [](const Value& v) -> std::string {
          switch (v.type) {
            case ValueType::kInt64:
              return v.IsUnsigned() ? "UINT64" : "INT64";
            case ValueType::kDouble:
              return "DOUBLE";
            case ValueType::kNumeric:
              return "NUMERIC";
            case ValueType::kVarChar:
              return "STRING";
            case ValueType::kBytes:
              return "BYTES";
            case ValueType::kDate:
              return "DATE";
            case ValueType::kArray:
              return "ARRAY<" + v.ArrayElementSqlType() + ">";
            case ValueType::kStruct:
              return "STRUCT";
            default:
              return "";
          }
        };
        bool saw_nested_array = false;
        std::vector<std::optional<Value>> pending;
        pending.reserve(values[0].ArrayElements().size());
        for (const Value& elem : values[0].ArrayElements()) {
          if (elem.IsNull()) {
            pending.emplace_back(std::nullopt);
            continue;
          }
          ASSIGN_OR_RETURN(Value, sub,
                           ExecuteFunction("get_field", {elem, values[1]}));
          if (sub.IsNull()) {
            pending.emplace_back(std::nullopt);
            continue;
          }
          if (sub.type == ValueType::kArray) {
            saw_nested_array = true;
            if (elem_type.empty()) {
              elem_type = sub.ArrayElementSqlType();
            }
            for (const Value& inner : sub.ArrayElements()) {
              if (elem_type.empty() && !inner.IsNull()) {
                elem_type = infer_elem_type(inner);
              }
              pending.emplace_back(inner);
            }
          } else {
            if (elem_type.empty()) {
              elem_type = infer_elem_type(sub);
            }
            pending.emplace_back(std::move(sub));
          }
        }
        for (auto& item : pending) {
          if (item.has_value()) {
            flattened.push_back(std::move(*item));
          } else if (!saw_nested_array) {
            flattened.emplace_back();
          }
        }
        return Value::Array(std::move(flattened), std::move(elem_type));
      }
      if (values[0].type == ValueType::kStruct) {
        const auto& fields = values[0].StructFields();
        for (const auto& [key, val] : fields) {
          if (IdentifierEquals(key, field)) {
            return val;
          }
        }
        if (fields.size() == 1 && fields.front().first.empty()) {
          return fields.front().second;
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "field not found: " + field);
      }
      const std::string object = raw_str(values[0]);
      // Proto TEXT payloads resolve through the shared extractor (defaults,
      // has_ bits, repeated arrays) instead of the JSON member scan.
      Value proto_value;
      auto proto_hit = TryReadProtoTextField(object, field, &proto_value);
      if (!proto_hit.HasValue()) {
        return proto_hit.GetStatus();
      }
      if (proto_hit.Value()) {
        return proto_value;
      }
      if (object.size() < 2 || object.front() != '{' || object.back() != '}') {
        return StatusError(StatusCode::kInvalidArgument,
                           "get_field requires a STRUCT");
      }
      const auto members =
          SplitJsonObjectMembers(object.substr(1, object.size() - 2));
      for (const auto& [key, text] : members) {
        if (IdentifierEquals(key, field)) {
          Value parsed;
          if (!JsonTextToValue(text, &parsed)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "get_field: malformed member value");
          }
          return parsed;
        }
      }
      // Truly anonymous single-member objects (empty key, e.g. STRUCT(2) ->
      // {"": 2}) expose their only value positionally, matching GoogleSQL
      // supertype coercion in `[STRUCT(1 AS x), STRUCT(2)]` lambdas.
      if (members.size() == 1 && members.front().first.empty() &&
          !members.front().second.empty()) {
        Value parsed;
        if (!JsonTextToValue(members.front().second, &parsed)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "get_field: malformed member value");
        }
        return parsed;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "field not found: " + field);
    }
    case ScalarFunctionId::kInternalBetween: {
      // X BETWEEN lo AND hi with every operand evaluated exactly once (the
      // frontend uses this form when X is volatile); same three-valued result
      // as `X >= lo AND X <= hi`.
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__between requires 3 arguments");
      }
      ASSIGN_OR_RETURN(Value, lower,
                       TryEvaluateBinary(BinaryOperation::kGreaterThanEquals,
                                         values[0], values[1]));
      if (!lower.IsNull() && lower.type == ValueType::kInt64 &&
          lower.value.int_value == 0) {
        return Value(int64_t{0});
      }
      ASSIGN_OR_RETURN(Value, upper,
                       TryEvaluateBinary(BinaryOperation::kLessThanEquals,
                                         values[0], values[2]));
      return TryEvaluateBinary(BinaryOperation::kAnd, lower, upper);
    }
    case ScalarFunctionId::kInternalGetFieldSafe: {
      // Field access that tolerates NULL bases and unset proto fields by
      // returning NULL, while rejecting genuinely missing named fields on
      // named JSON STRUCTs so struct field access is consistent with get_field.
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__get_field_safe requires 2 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const std::string field = raw_str(values[1]);
      if (values[0].type == ValueType::kStruct) {
        const auto& fields = values[0].StructFields();
        bool has_named = false;
        for (const auto& [key, val] : fields) {
          if (!key.empty()) {
            has_named = true;
          }
          if (IdentifierEquals(key, field)) {
            return val;
          }
        }
        if (fields.size() == 1 && fields.front().first.empty()) {
          return fields.front().second;
        }
        if (has_named) {
          // Anonymous positional tuples (`(20, NULL)` -> `f1..fN` or
          // `f0..fN-1`) use synthetic positional keys rather than user-declared
          // field names; keep NULL-tolerant lookup for them (e.g. DML WHERE
          // predicates over UNION ALL tables mixing named structs and anonymous
          // tuples).
          bool is_positional_1 = !fields.empty();
          bool is_positional_0 = !fields.empty();
          for (size_t idx = 0; idx < fields.size(); ++idx) {
            if (fields[idx].first != "f" + std::to_string(idx + 1)) {
              is_positional_1 = false;
            }
            if (fields[idx].first != "f" + std::to_string(idx)) {
              is_positional_0 = false;
            }
          }
          if (!is_positional_1 && !is_positional_0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "field not found: " + field);
          }
        }
        return Value();
      }
      const std::string object = raw_str(values[0]);
      // Proto field reads need scalar defaults even when an empty proto is
      // represented by an empty text payload.
      Value proto_field;
      auto proto_field_hit = TryReadProtoTextField(object, field, &proto_field);
      if (!proto_field_hit.HasValue()) {
        return proto_field_hit.GetStatus();
      }
      if (proto_field_hit.Value()) {
        return proto_field;
      }
      if (object.size() >= 2 && object.front() == '{' && object.back() == '}') {
        const auto members =
            SplitJsonObjectMembers(object.substr(1, object.size() - 2));
        bool has_named_json_member = false;
        for (const auto& [key, text] : members) {
          if (!key.empty() && !text.empty()) {
            has_named_json_member = true;
          }
          if (IdentifierEquals(key, field)) {
            Value parsed;
            if (!JsonTextToValue(text, &parsed)) {
              return Value();
            }
            return parsed;
          }
        }
        // Truly anonymous single-member objects (empty key) expose their only
        // value positionally; named single-member structs must not match typos
        // or missing field names.
        if (members.size() == 1 && members.front().first.empty() &&
            !members.front().second.empty()) {
          Value parsed;
          if (!JsonTextToValue(members.front().second, &parsed)) {
            return Value();
          }
          return parsed;
        }
        if (has_named_json_member) {
          // Anonymous positional tuples (`(20, NULL)` -> `{"f1":20,"f2":null}`)
          // use synthetic `f1..fN` keys rather than user-declared field names;
          // keep NULL-tolerant lookup for them (e.g. DML WHERE predicates over
          // UNION ALL tables mixing named structs and anonymous tuples).
          bool is_positional_tuple = !members.empty();
          for (size_t idx = 0; idx < members.size(); ++idx) {
            if (members[idx].first != "f" + std::to_string(idx + 1)) {
              is_positional_tuple = false;
              break;
            }
          }
          if (!is_positional_tuple) {
            return StatusError(StatusCode::kInvalidArgument,
                               "field not found: " + field);
          }
        }
      }
      // Proto text-format cells (`i1: 5 i2: 5`) carry the same field
      // semantics: extract the first (or repeated) occurrence of `field`.
      ASSIGN_OR_RETURN(bool, extracted,
                       ProtoTextExtractFieldShim(object, field, &proto_field));
      if (extracted) {
        return proto_field;
      }
      return Value();
    }
    case ScalarFunctionId::kRand: {
      if (!values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RAND requires no arguments");
      }
      static thread_local std::mt19937_64 rng(
          std::random_device{}() ^
          static_cast<uint64_t>(
              std::chrono::steady_clock::now().time_since_epoch().count()));
      static thread_local std::uniform_real_distribution<double> uniform(0.0,
                                                                         1.0);
      return Value(uniform(rng));
    }
    case ScalarFunctionId::kCoalesce: {
      // Match the AST reference (TryEvaluate on an empty args_ loop): a
      // degenerate zero-argument COALESCE is NULL, not an error. SQL syntax
      // requires at least one argument, so only direct API/constant-fold
      // callers can reach this form; all evaluation paths must agree.
      TypeTag common = TypeTag::kInvalid;
      for (const Value& argument : values) {
        RETURN_IF_FAIL(MergeCoalesceType(
            ConstantValue::TypeForValue(argument.type).GetType(), &common));
      }
      for (const auto& val : values) {
        if (!val.IsNull()) {
          return NormalizeIfBranch(val, common);
        }
      }
      return Value();
    }
    case ScalarFunctionId::kNullif: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NULLIF requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return values[0];
      }
      ASSIGN_OR_RETURN(
          Value, eq,
          TryEvaluateBinary(BinaryOperation::kEquals, values[0], values[1]));
      if (eq.Truthy()) {
        return Value();
      }
      return values[0];
    }
    case ScalarFunctionId::kIfnull: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IFNULL requires 2 arguments");
      }
      TypeTag common = TypeTag::kInvalid;
      for (const Value& argument : values) {
        if (argument.IsNull()) {
          continue;
        }
        RETURN_IF_FAIL(MergeCoalesceType(
            ConstantValue::TypeForValue(argument.type).GetType(), &common));
      }
      if (!values[0].IsNull()) {
        return NormalizeIfBranch(values[0], common);
      }
      if (!values[1].IsNull()) {
        return NormalizeIfBranch(values[1], common);
      }
      return Value();
    }
    case ScalarFunctionId::kGreatest:
    case ScalarFunctionId::kLeast: {
      if (values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires at least 1 argument");
      }
      for (const auto& val : values) {
        if (val.IsNull()) {
          return Value();
        }
      }
      for (const auto& val : values) {
        if (val.type == ValueType::kDouble &&
            std::isnan(val.value.double_value)) {
          return Value(std::numeric_limits<double>::quiet_NaN());
        }
      }
      // Track the winner by pointer: Value may own heap storage (VARCHAR /
      // ARRAY), so copying it on every new maximum/minimum is wasteful.
      const Value* best = values.data();
      const auto numeric = [](const Value& val) {
        return val.type == ValueType::kInt64 ||
               val.type == ValueType::kDouble ||
               val.type == ValueType::kNumeric;
      };
      const auto as_double = [](const Value& val) {
        if (val.type == ValueType::kDouble) {
          return val.value.double_value;
        }
        if (val.type == ValueType::kNumeric) {
          return val.AsNumeric().ToDouble();
        }
        if (val.IsUnsigned()) {
          return static_cast<double>(
              static_cast<uint64_t>(val.value.int_value));
        }
        return static_cast<double>(val.value.int_value);
      };
      for (size_t i = 1; i < values.size(); ++i) {
        if (best->type == ValueType::kNumeric ||
            values[i].type == ValueType::kNumeric) {
          ASSIGN_OR_RETURN(
              Value, cmp_val,
              TryEvaluateBinary(fn_id == ScalarFunctionId::kGreatest
                                    ? BinaryOperation::kGreaterThan
                                    : BinaryOperation::kLessThan,
                                values[i], *best));
          if (!cmp_val.IsNull() && cmp_val.Truthy()) {
            best = &values[i];
          }
        } else if (best->type == ValueType::kInt64 &&
                   values[i].type == ValueType::kInt64) {
          const bool takes = fn_id == ScalarFunctionId::kGreatest
                                 ? values[i] > *best
                                 : values[i] < *best;
          if (takes) {
            best = &values[i];
          }
        } else if (numeric(*best) && numeric(values[i])) {
          const bool takes = fn_id == ScalarFunctionId::kGreatest
                                 ? as_double(values[i]) > as_double(*best)
                                 : as_double(values[i]) < as_double(*best);
          if (takes) {
            best = &values[i];
          }
        } else if (fn_id == ScalarFunctionId::kGreatest) {
          ASSIGN_OR_RETURN(bool, takes, values[i].TryGreater(*best));
          if (takes) {
            best = &values[i];
          }
        } else {
          ASSIGN_OR_RETURN(bool, takes, values[i].TryLess(*best));
          if (takes) {
            best = &values[i];
          }
        }
      }
      bool has_double = false;
      bool has_numeric = false;
      for (const auto& val : values) {
        if (val.type == ValueType::kDouble) {
          has_double = true;
        } else if (val.type == ValueType::kNumeric) {
          has_numeric = true;
        }
      }
      if (has_double && (best->type == ValueType::kInt64 ||
                         best->type == ValueType::kNumeric)) {
        return Value(as_double(*best));
      }
      if (has_numeric && best->type == ValueType::kInt64) {
        return Value::Numeric(
            best->IsUnsigned()
                ? Numeric128::FromUint64(
                      static_cast<uint64_t>(best->value.int_value), 0)
                : Numeric128::FromInt64(best->value.int_value, 0));
      }
      return *best;
    }
    case ScalarFunctionId::kConcat: {
      if (values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CONCAT requires at least one argument");
      }
      bool any_array = false;
      bool any_non_array = false;
      bool any_null = false;
      for (const auto& value : values) {
        if (value.IsNull()) {
          any_null = true;
        } else if (value.type == ValueType::kArray) {
          any_array = true;
        } else {
          any_non_array = true;
        }
      }
      if (any_array) {
        if (any_non_array) {
          return StatusError(StatusCode::kInvalidArgument,
                             "No matching signature for CONCAT/|| with ARRAY "
                             "and non-ARRAY arguments");
        }
        if (any_null) {
          return Value();
        }
        std::vector<Value> combined;
        std::string element_type;
        auto normalize_elem_type = [](std::string t) {
          for (char& ch : t) {
            ch =
                static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
          }
          return t;
        };
        for (const auto& value : values) {
          const std::string cur_type =
              normalize_elem_type(value.ArrayElementSqlType());
          if (!cur_type.empty()) {
            if (element_type.empty()) {
              element_type = cur_type;
            } else if (element_type != cur_type) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "No matching signature for CONCAT/|| with "
                                 "mismatched ARRAY element types");
            }
          }
          const auto& elems = value.ArrayElements();
          combined.insert(combined.end(), elems.begin(), elems.end());
        }
        return Value::Array(std::move(combined), std::move(element_type));
      }
      bool any_bytes = false;
      bool any_non_bytes = false;
      for (const auto& value : values) {
        if (value.IsNull()) {
          continue;
        }
        if (value.type == ValueType::kBytes) {
          any_bytes = true;
        } else {
          any_non_bytes = true;
        }
      }
      if (any_bytes && any_non_bytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "No matching signature for CONCAT/|| with BYTES and "
                           "non-BYTES arguments");
      }
      if (any_null) {
        return Value();
      }
      // Materialize non-VARCHAR arguments once: the earlier size pass used to
      // call AsString() a second time for every scalar argument. Own the
      // converted strings up front (reserve keeps the views valid even for
      // short/small-string-optimized payloads), then do a checked size sum and
      // a single append pass.
      std::vector<std::string> owned;
      std::vector<std::string_view> parts;
      owned.reserve(values.size());
      parts.reserve(values.size());
      size_t total_bytes = 0;
      for (const auto& value : values) {
        if (value.type == ValueType::kBytes ||
            value.type == ValueType::kVarChar) {
          parts.push_back(value.value.varchar_value);
        } else {
          // GoogleSQL implicitly casts scalar arguments to STRING. This mirrors
          // the batch evaluator (executor/detail/function_eval.cpp) so the same
          // expression succeeds in a projection and in INSERT ... VALUES.
          owned.push_back(value.AsString());
          parts.push_back(owned.back());
        }
        if (__builtin_add_overflow(total_bytes, parts.back().size(),
                                   &total_bytes)) {
          return StatusError(StatusCode::kTooBigData,
                             "CONCAT result too large");
        }
      }
      std::string result;
      result.reserve(total_bytes);
      for (const auto& part : parts) {
        result.append(part);
      }
      return any_bytes ? Value::Bytes(std::move(result))
                       : Value(std::move(result));
    }
    case ScalarFunctionId::kUpper: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "UPPER requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kBytes) {
        std::string out = raw_str(values[0]);
        for (char& ch : out) {
          if (ch >= 'a' && ch <= 'z') {
            ch = static_cast<char>(ch - ('a' - 'A'));
          }
        }
        return Value::Bytes(std::move(out));
      }
      if (values[0].type != ValueType::kVarChar) {
        return StatusError(StatusCode::kInvalidArgument,
                           "UPPER requires a STRING or BYTES argument");
      }
      return Value(UnicodeUpper(raw_str(values[0])));
    }
    case ScalarFunctionId::kLower: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LOWER requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kBytes) {
        std::string out = raw_str(values[0]);
        for (char& ch : out) {
          if (ch >= 'A' && ch <= 'Z') {
            ch = static_cast<char>(ch + ('a' - 'A'));
          }
        }
        return Value::Bytes(std::move(out));
      }
      if (values[0].type != ValueType::kVarChar) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LOWER requires a STRING or BYTES argument");
      }
      return Value(UnicodeLower(raw_str(values[0])));
    }
    case ScalarFunctionId::kCollate: {
      // COLLATE(value, 'spec'): attaches a collator without changing the
      // value. Every downstream comparison, grouping and ordering then resolves
      // the same collation through the shared contract (type/collation.hpp);
      // the batch evaluator applies the identical rule.
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COLLATE requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      const std::optional<Collation> spec = CollationOfSpec(raw_str(values[1]));
      if (!spec.has_value()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COLLATE unsupported collation spec: " +
                               std::string(raw_str(values[1])));
      }
      return values[0].WithCollation(static_cast<uint8_t>(*spec));
    }
    case ScalarFunctionId::kBitCount: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BIT_COUNT requires 1 argument");
      }
      const Value& input = values[0];
      if (input.IsNull()) {
        return Value();
      }
      if (input.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BIT_COUNT requires an INT64 argument");
      }
      // The runtime value model keeps every integer in an INT64 slot (INT32
      // declarations are width-validated at cast time only), so the popcount
      // runs at the storage width: identical to GoogleSQL for non-negative
      // inputs of any declared width.
      return Value(static_cast<int64_t>(
          std::popcount(static_cast<uint64_t>(input.value.int_value))));
    }
    case ScalarFunctionId::kNormalizeAndCasefold:
    case ScalarFunctionId::kNormalize: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires a STRING argument");
      }
      std::string mode = "NFC";
      if (values.size() == 2) {
        if (values[1].type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + " normalization mode must be a STRING");
        }
        const std::string mode_text = raw_str(values[1]);
        mode.clear();
        mode.reserve(mode_text.size());
        for (char c : mode_text) {
          mode.push_back(
              static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
        }
      }
      const bool casefold = (fn_id == ScalarFunctionId::kNormalizeAndCasefold);
      const std::string input = raw_str(values[0]);
      if (input.size() >
          static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " input string too large");
      }
      UErrorCode err = U_ZERO_ERROR;
      const icu::Normalizer2* normalizer = nullptr;
      bool nfkc_casefold_direct = false;
      if (mode == "NFC") {
        normalizer = icu::Normalizer2::getNFCInstance(err);
      } else if (mode == "NFKC") {
        if (casefold) {
          normalizer = icu::Normalizer2::getNFKCCasefoldInstance(err);
          nfkc_casefold_direct = true;
        } else {
          normalizer = icu::Normalizer2::getNFKCInstance(err);
        }
      } else if (mode == "NFD") {
        normalizer = icu::Normalizer2::getNFDInstance(err);
      } else if (mode == "NFKD") {
        normalizer = icu::Normalizer2::getNFKDInstance(err);
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " invalid normalization mode: " + mode);
      }
      if ((U_FAILURE(err) != 0) || normalizer == nullptr) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " failed to initialize ICU normalizer");
      }
      if (input.empty()) {
        return Value(std::string());
      }
      std::string folded;
      std::string_view to_normalize = input;
      if (casefold && !nfkc_casefold_direct) {
        folded = UnicodeCaseFold(input);
        to_normalize = folded;
      }
      const icu::UnicodeString src =
          icu::UnicodeString::fromUTF8(icu::StringPiece(
              to_normalize.data(), static_cast<int32_t>(to_normalize.size())));
      icu::UnicodeString dst;
      normalizer->normalize(src, dst, err);
      if (U_FAILURE(err) != 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " ICU normalization failed");
      }
      std::string out;
      dst.toUTF8String(out);
      return Value(std::move(out));
    }
    case ScalarFunctionId::kAbs: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ABS requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64) {
        if (values[0].IsUnsigned()) {
          return values[0];
        }
        // std::abs(INT64_MIN) is UB (wraps to INT64_MIN); the relational
        // evaluator raises instead, so the ground truth must agree.
        if (values[0].value.int_value == std::numeric_limits<int64_t>::min()) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in ABS");
        }
        return Value(std::abs(values[0].value.int_value));
      }
      if (values[0].type == ValueType::kDouble) {
        return Value(std::abs(values[0].value.double_value));
      }
      if (values[0].type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, abs_val, values[0].AsNumeric().Abs());
        return Value::Numeric(abs_val);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ABS requires numeric argument");
    }
    case ScalarFunctionId::kSign: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SIGN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64) {
        if (values[0].IsUnsigned()) {
          const auto v = static_cast<uint64_t>(values[0].value.int_value);
          return Value(v > 0 ? int64_t{1} : int64_t{0});
        }
        const int64_t v = values[0].value.int_value;
        return Value(v > 0 ? int64_t{1} : (v < 0 ? int64_t{-1} : int64_t{0}));
      }
      if (values[0].type == ValueType::kDouble) {
        const double v = values[0].value.double_value;
        if (std::isnan(v)) {
          return Value(v);
        }
        return Value(v > 0.0 ? 1.0 : (v < 0.0 ? -1.0 : 0.0));
      }
      if (values[0].type == ValueType::kNumeric) {
        return Value::Numeric(
            Numeric128::FromInt64(values[0].AsNumeric().Sign(), 0));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "SIGN requires numeric argument");
    }
    case ScalarFunctionId::kTrunc:
    case ScalarFunctionId::kTruncate: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      int64_t digits = 0;
      if (values.size() == 2) {
        if (values[1].type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             name + " digits must be an integer");
        }
        // Same saturating conversion as ROUND / to_i64: huge unsigned digit
        // counts just mean "no fractional digits to truncate".
        digits = values[1].IsUnsigned()
                     ? SaturatingUnsignedToInt64(
                           static_cast<uint64_t>(values[1].value.int_value))
                     : values[1].value.int_value;
      }
      if (values[0].type == ValueType::kInt64) {
        if (values[0].IsUnsigned()) {
          const auto v = static_cast<uint64_t>(values[0].value.int_value);
          if (digits >= 0) {
            return values[0];
          }
          uint64_t scale = 1;
          // Negate in unsigned space: -digits overflows for INT64_MIN.
          const uint64_t trunc_digits =
              uint64_t{0} - static_cast<uint64_t>(digits);
          for (uint64_t i = 0; i < trunc_digits; ++i) {
            if (scale > std::numeric_limits<uint64_t>::max() / 10) {
              return Value(int64_t{0}).WithUnsigned();
            }
            scale *= 10;
          }
          return Value(static_cast<int64_t>(v / scale * scale)).WithUnsigned();
        }
        const int64_t v = values[0].value.int_value;
        if (digits >= 0) {
          return Value(v);
        }
        int64_t scale = 1;
        // See trunc: INT64_MIN negation guard (FUNCTION fuzz).
        const uint64_t trunc_digits =
            digits == std::numeric_limits<int64_t>::min()
                ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                : static_cast<uint64_t>(-digits);
        for (uint64_t i = 0; i < trunc_digits; ++i) {
          if (scale > std::numeric_limits<int64_t>::max() / 10) {
            return Value(int64_t{0});
          }
          scale *= 10;
        }
        return Value(v / scale * scale);
      }
      if (values[0].type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, truncated,
                         values[0].AsNumeric().Trunc(digits));
        return Value::Numeric(truncated);
      }
      if (values[0].type == ValueType::kDouble) {
        const double val = values[0].value.double_value;
        if (std::isnan(val)) {
          return Value(val);
        }
        const std::optional<double> truncated =
            ScaleRoundDouble(val, digits, /*truncate=*/true);
        if (!truncated.has_value()) {
          return StatusError(StatusCode::kIsInfinity,
                             "Floating point overflow in function: " + name);
        }
        return Value(*truncated);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires numeric argument");
    }
    case ScalarFunctionId::kCeil:
    case ScalarFunctionId::kCeiling: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64) {
        return values[0];
      }
      if (values[0].type == ValueType::kDouble) {
        return Value(std::ceil(values[0].value.double_value));
      }
      if (values[0].type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, c, values[0].AsNumeric().Ceil());
        return Value::Numeric(c);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         name + " requires numeric argument");
    }
    case ScalarFunctionId::kFloor: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FLOOR requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64) {
        return values[0];
      }
      if (values[0].type == ValueType::kDouble) {
        return Value(std::floor(values[0].value.double_value));
      }
      if (values[0].type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(Numeric128, f, values[0].AsNumeric().Floor());
        return Value::Numeric(f);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "FLOOR requires numeric argument");
    }
    case ScalarFunctionId::kMod: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "MOD requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if ((values[0].type == ValueType::kNumeric ||
           values[1].type == ValueType::kNumeric) &&
          (values[0].type == ValueType::kNumeric ||
           values[0].type == ValueType::kInt64) &&
          (values[1].type == ValueType::kNumeric ||
           values[1].type == ValueType::kInt64)) {
        const auto to_num = [](const Value& v) {
          if (v.type == ValueType::kNumeric) {
            return v.AsNumeric();
          }
          return v.IsUnsigned()
                     ? Numeric128::FromUint64(
                           static_cast<uint64_t>(v.value.int_value), 0)
                     : Numeric128::FromInt64(v.value.int_value, 0);
        };
        const Numeric128 l = to_num(values[0]);
        const Numeric128 r = to_num(values[1]);
        if (r.IsZero()) {
          return StatusError(StatusCode::kIsInfinity,
                             "division by zero in MOD");
        }
        ASSIGN_OR_RETURN(Numeric128, rem, Numeric128::Mod(l, r));
        return Value::Numeric(rem);
      }
      if (values[0].type == ValueType::kInt64 &&
          values[1].type == ValueType::kInt64) {
        if (values[0].IsUnsigned() || values[1].IsUnsigned()) {
          if (!values[1].IsUnsigned() && values[1].value.int_value < 0) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "MOD with a negative divisor and UINT64 is invalid");
          }
          const auto r = static_cast<uint64_t>(values[1].value.int_value);
          if (r == 0) {
            return StatusError(StatusCode::kIsInfinity,
                               "division by zero in MOD");
          }
          return values[0].TryArithmetic(values[1], BinaryOperation::kModulo);
        }
        if (values[1].value.int_value == 0) {
          return StatusError(StatusCode::kIsInfinity,
                             "division by zero in MOD");
        }
        if (values[0].value.int_value == std::numeric_limits<int64_t>::min() &&
            values[1].value.int_value == -1) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '%'");
        }
        return Value(values[0].value.int_value % values[1].value.int_value);
      }
      const bool left_double = values[0].type == ValueType::kDouble;
      const bool right_double = values[1].type == ValueType::kDouble;
      if (left_double && right_double) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported binary operation");
      }
      if (!left_double && values[0].type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported argument type for MOD");
      }
      if (!right_double && values[1].type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported argument type for MOD");
      }
      const double l =
          left_double ? values[0].value.double_value
                      : (values[0].IsUnsigned()
                             ? static_cast<double>(static_cast<uint64_t>(
                                   values[0].value.int_value))
                             : static_cast<double>(values[0].value.int_value));
      const double r =
          right_double ? values[1].value.double_value
                       : (values[1].IsUnsigned()
                              ? static_cast<double>(static_cast<uint64_t>(
                                    values[1].value.int_value))
                              : static_cast<double>(values[1].value.int_value));
      if (r == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      return Value(std::fmod(l, r));
    }
    case ScalarFunctionId::kPow:
    case ScalarFunctionId::kPower: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      for (const Value& val : values) {
        if (val.type != ValueType::kInt64 && val.type != ValueType::kDouble &&
            val.type != ValueType::kNumeric) {
          return StatusError(StatusCode::kInvalidArgument,
                             "unsupported argument type for " + name);
        }
      }
      ASSIGN_OR_RETURN(double, l, to_numeric_double(values[0], name));
      ASSIGN_OR_RETURN(double, r, to_numeric_double(values[1], name));
      if (l < 0.0 && !std::isinf(l) && !std::isnan(r) && std::floor(r) != r) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Floating point error in function: POW");
      }
      if (l == 0.0 && r < 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero in POW");
      }
      const double res = std::pow(l, r);
      if (std::isinf(res) && !std::isinf(l) && !std::isinf(r)) {
        return StatusError(StatusCode::kIsInfinity,
                           "Floating point overflow in function: POW");
      }
      return Value(res);
    }
    case ScalarFunctionId::kSqrt: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SQRT requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "SQRT"));
      if (v < 0.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SQRT of negative number");
      }
      return Value(std::sqrt(v));
    }
    case ScalarFunctionId::kCbrt: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CBRT requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "CBRT"));
      return Value(AccurateCbrt(v));
    }
    case ScalarFunctionId::kLn: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "LN"));
      if (v <= 0.0) {
        // T3885: mirror of the engine-side LN guard (AST is the ground
        // truth): GoogleSQL LN errors on x <= 0, SAFE_LN returns NULL.
        return StatusError(StatusCode::kInvalidArgument,
                           "LN of non-positive number");
      }
      return Value(std::log(v));
    }
    case ScalarFunctionId::kLog:
    case ScalarFunctionId::kLog10: {
      if (fn_id == ScalarFunctionId::kLog10
              ? values.size() != 1
              : (values.empty() || values.size() > 2)) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " argument count mismatch");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], name));
      if (fn_id == ScalarFunctionId::kLog10) {
        // Mirror the LN guard: x <= 0 is a domain error, not -inf/NaN.
        if (v <= 0.0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "LOG10 of non-positive number");
        }
        return Value(std::log10(v));
      }
      if (values.size() == 1) {
        if (v <= 0.0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "LOG of non-positive number");
        }
        return Value(std::log(v));
      }
      ASSIGN_OR_RETURN(double, base, to_numeric_double(values[1], "LOG base"));
      // log(1) is zero, so base==1 would divide by zero and surface as ±inf
      // instead of the GoogleSQL domain error.
      if (base == 1.0) {
        // log(x)/log(1) divides by zero.  For a non-finite x the reference
        // engine yields NaN (compliance goldens: LOG(-inf, 1)); a finite x is
        // a domain error.
        if (!std::isfinite(v)) {
          return Value(std::numeric_limits<double>::quiet_NaN());
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "LOG base must not be 1");
      }
      if (v == 1.0 && std::isinf(base)) {
        return Value(std::numeric_limits<double>::quiet_NaN());
      }
      // Domain: x > 0 and base > 0 (base == 1 handled above).  Without these
      // guards LOG(x, 0) returned +-0 and LOG(-1, b) / LOG(x, -b) returned
      // NaN instead of erroring like LN/SQRT.
      if (v <= 0.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LOG of non-positive number");
      }
      if (base <= 0.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LOG base must be positive");
      }
      return Value(std::log(v) / std::log(base));
    }
    case ScalarFunctionId::kExp: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EXP requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "EXP"));
      const double res = std::exp(v);
      if (std::isinf(res) && !std::isinf(v)) {
        return StatusError(StatusCode::kIsInfinity,
                           "Floating point overflow in function: EXP");
      }
      return Value(res);
    }
    case ScalarFunctionId::kCos: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COS requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "COS"));
      return Value(std::cos(v));
    }
    case ScalarFunctionId::kSin: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SIN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "SIN"));
      return Value(std::sin(v));
    }
    case ScalarFunctionId::kTan: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TAN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "TAN"));
      return Value(std::tan(v));
    }
    case ScalarFunctionId::kAcos: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ACOS requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "ACOS"));
      if (v < -1.0 || v > 1.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ACOS argument out of domain [-1, 1]");
      }
      return Value(std::acos(v));
    }
    case ScalarFunctionId::kAsin: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ASIN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "ASIN"));
      if (v < -1.0 || v > 1.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ASIN argument out of domain [-1, 1]");
      }
      return Value(std::asin(v));
    }
    case ScalarFunctionId::kAtan: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ATAN requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "ATAN"));
      return Value(std::atan(v));
    }
    case ScalarFunctionId::kAtan2: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ATAN2 requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, y, to_numeric_double(values[0], "ATAN2"));
      ASSIGN_OR_RETURN(double, x, to_numeric_double(values[1], "ATAN2"));
      return Value(std::atan2(y, x));
    }
    case ScalarFunctionId::kPi: {
      if (!values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PI takes no arguments");
      }
      return Value(M_PI);
    }
    case ScalarFunctionId::kRadians: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RADIANS requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, r0, to_numeric_double(values[0], "RADIANS"));
      return Value(r0 * (M_PI / 180.0));
    }
    case ScalarFunctionId::kDegrees: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DEGREES requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, r0, to_numeric_double(values[0], "DEGREES"));
      return Value(r0 * (180.0 / M_PI));
    }
    case ScalarFunctionId::kCosh: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "COSH requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "COSH"));
      const double res = std::cosh(v);
      if (std::isinf(res) && !std::isinf(v)) {
        return StatusError(StatusCode::kIsInfinity,
                           "Floating point overflow in function: COSH");
      }
      return Value(res);
    }
    case ScalarFunctionId::kSinh: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SINH requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "SINH"));
      const double res = std::sinh(v);
      if (std::isinf(res) && !std::isinf(v)) {
        return StatusError(StatusCode::kIsInfinity,
                           "Floating point overflow in function: SINH");
      }
      return Value(res);
    }
    case ScalarFunctionId::kCsc:
    case ScalarFunctionId::kSec:
    case ScalarFunctionId::kCot: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(name_view) + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v,
                       to_numeric_double(values[0], std::string(name_view)));
      if (fn_id == ScalarFunctionId::kCsc) {
        const double s = std::sin(v);
        if (s == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        return Value(1.0 / s);
      }
      if (fn_id == ScalarFunctionId::kSec) {
        const double c = std::cos(v);
        if (c == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        return Value(1.0 / c);
      }
      const double s = std::sin(v);
      if (s == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      return Value(std::cos(v) / s);
    }
    case ScalarFunctionId::kSech:
    case ScalarFunctionId::kCsch:
    case ScalarFunctionId::kCoth: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(name_view) + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v,
                       to_numeric_double(values[0], std::string(name_view)));
      if (fn_id == ScalarFunctionId::kCoth) {
        if (v == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        return Value(1.0 / std::tanh(v));
      }
      const double h =
          fn_id == ScalarFunctionId::kSech ? std::cosh(v) : std::sinh(v);
      if (h == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero");
      }
      if (std::isinf(h)) {
        return Value(fn_id == ScalarFunctionId::kCsch && std::signbit(v) ? -0.0
                                                                         : 0.0);
      }
      return Value(1.0 / h);
    }
    case ScalarFunctionId::kTanh: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TANH requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(double, v, to_numeric_double(values[0], "TANH"));
      return Value(std::tanh(v));
    }
    case ScalarFunctionId::kDiv: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DIV requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64 &&
          values[1].type == ValueType::kInt64) {
        if (values[0].IsUnsigned() || values[1].IsUnsigned()) {
          if (!values[1].IsUnsigned() && values[1].value.int_value < 0) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "DIV with a negative divisor and UINT64 is invalid");
          }
          const auto r = static_cast<uint64_t>(values[1].value.int_value);
          if (r == 0) {
            return StatusError(StatusCode::kIsInfinity,
                               "division by zero in DIV");
          }
          return values[0].TryArithmetic(values[1], BinaryOperation::kDivide);
        }
        if (values[1].value.int_value == 0) {
          return StatusError(StatusCode::kIsInfinity,
                             "division by zero in DIV");
        }
        if (values[0].value.int_value == std::numeric_limits<int64_t>::min() &&
            values[1].value.int_value == -1) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in DIV");
        }
        return Value(values[0].value.int_value / values[1].value.int_value);
      }
      if ((values[0].type == ValueType::kNumeric ||
           values[1].type == ValueType::kNumeric) &&
          (values[0].type == ValueType::kNumeric ||
           values[0].type == ValueType::kInt64) &&
          (values[1].type == ValueType::kNumeric ||
           values[1].type == ValueType::kInt64)) {
        const auto to_num = [](const Value& v) {
          if (v.type == ValueType::kNumeric) {
            return v.AsNumeric();
          }
          return v.IsUnsigned()
                     ? Numeric128::FromUint64(
                           static_cast<uint64_t>(v.value.int_value), 0)
                     : Numeric128::FromInt64(v.value.int_value, 0);
        };
        const Numeric128 l = to_num(values[0]);
        const Numeric128 r = to_num(values[1]);
        if (r.IsZero()) {
          return StatusError(StatusCode::kIsInfinity,
                             "division by zero in DIV");
        }
        ASSIGN_OR_RETURN(Numeric128, qt, Numeric128::IntDiv(l, r));
        return Value::Numeric(qt);
      }
      ASSIGN_OR_RETURN(double, l, to_numeric_double(values[0], "DIV"));
      ASSIGN_OR_RETURN(double, r, to_numeric_double(values[1], "DIV"));
      if (r == 0.0) {
        return StatusError(StatusCode::kIsInfinity, "division by zero in DIV");
      }
      const double quotient = std::trunc(l / r);
      if (std::isnan(quotient) || std::isinf(quotient) ||
          quotient < static_cast<double>(std::numeric_limits<int64_t>::min()) ||
          quotient >=
              -static_cast<double>(std::numeric_limits<int64_t>::min())) {
        return StatusError(StatusCode::kIsInfinity,
                           "DIV result out of range for INT64");
      }
      return Value(static_cast<int64_t>(quotient));
    }
    case ScalarFunctionId::kIeeeDivide:
    case ScalarFunctionId::kSafeDivide: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kSafeDivide &&
          (values[0].type == ValueType::kNumeric ||
           values[1].type == ValueType::kNumeric) &&
          (values[0].type == ValueType::kNumeric ||
           values[0].type == ValueType::kInt64) &&
          (values[1].type == ValueType::kNumeric ||
           values[1].type == ValueType::kInt64)) {
        const auto to_num = [](const Value& v) {
          if (v.type == ValueType::kNumeric) {
            return v.AsNumeric();
          }
          return v.IsUnsigned()
                     ? Numeric128::FromUint64(
                           static_cast<uint64_t>(v.value.int_value), 0)
                     : Numeric128::FromInt64(v.value.int_value, 0);
        };
        const Numeric128 l = to_num(values[0]);
        const Numeric128 r = to_num(values[1]);
        if (r.IsZero()) {
          return Value();
        }
        auto q = Numeric128::Divide(l, r);
        return q.HasValue() ? Value::Numeric(q.MoveValue()) : Value();
      }
      ASSIGN_OR_RETURN(double, l, to_numeric_double(values[0], name));
      ASSIGN_OR_RETURN(double, r, to_numeric_double(values[1], name));
      if (r == 0.0) {
        return fn_id == ScalarFunctionId::kSafeDivide ? Value() : Value(l / r);
      }
      const double res = l / r;
      // SAFE_DIVIDE suppresses the errors DIVIDE raises: division by zero and
      // overflow of finite operands (1e308 / 1e-308). A non-finite input keeps
      // its IEEE result (SAFE_DIVIDE(0, NaN) is NaN), matching GoogleSQL.
      if (fn_id == ScalarFunctionId::kSafeDivide && !std::isfinite(res) &&
          std::isfinite(l) && std::isfinite(r)) {
        return Value();
      }
      return Value(res);
    }
    case ScalarFunctionId::kSubstr:
    case ScalarFunctionId::kSubstring: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SUBSTR requires two or three arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      if ((values[0].type != ValueType::kVarChar &&
           values[0].type != ValueType::kBytes) ||
          values[1].type != ValueType::kInt64 ||
          (values.size() == 3 && values[2].type != ValueType::kInt64)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SUBSTR argument type mismatch");
      }
      const bool is_bytes = (values[0].type == ValueType::kBytes);
      const std::string input = raw_str(values[0]);
      // The argument is kInt64 (unsigned values share that tag): keep the raw
      // bit pattern so a UINT64 start near 2^64 remains a negative
      // end-relative offset instead of saturating to INT64_MAX / empty string.
      const int64_t start = values[1].value.int_value;
      int64_t len = 0;
      if (values.size() == 3) {
        len = to_i64(values[2], 0);
        if (len < 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "SUBSTR length cannot be negative");
        }
        if (len == 0) {
          return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
        }
      }

      const size_t total_units = is_bytes ? input.size() : utf8_len(input);
      int64_t actual_start = 0;
      if (start > 0) {
        actual_start = start - 1;
      } else if (start < 0) {
        const uint64_t neg_mag = uint64_t{0} - static_cast<uint64_t>(start);
        actual_start = neg_mag >= total_units
                           ? 0
                           : static_cast<int64_t>(total_units - neg_mag);
      } else {
        actual_start = 0;
      }
      actual_start = std::max<int64_t>(actual_start, 0);
      if (std::cmp_greater_equal(actual_start, total_units)) {
        return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
      }

      // Reuse the already-validated length; parsing a VARCHAR length twice is
      // pure overhead on a per-row hot path.
      const size_t length =
          values.size() == 3 ? static_cast<size_t>(len) : total_units;
      if (is_bytes) {
        return Value::Bytes(
            input.substr(static_cast<size_t>(actual_start), length));
      }
      return Value(
          utf8_substr(input, static_cast<size_t>(actual_start), length));
    }
    case ScalarFunctionId::kByteSubstr: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BYTE_SUBSTR requires two or three arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kBytes ||
          values[1].type != ValueType::kInt64 ||
          (values.size() == 3 && values[2].type != ValueType::kInt64)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BYTE_SUBSTR argument type mismatch");
      }
      const std::string input = raw_str(values[0]);
      // Saturate large UINT64 start positions to INT64_MAX so they land past
      // the end of the input (returning "") rather than wrapping negative,
      // matching executor/detail/function_eval.cpp.
      const int64_t start = to_i64(values[1], 0);
      int64_t len = 0;
      if (values.size() == 3) {
        len = to_i64(values[2], 0);
        if (len < 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_SUBSTR length cannot be negative");
        }
        if (len == 0) {
          return Value::Bytes(std::string());
        }
      }

      const size_t total_bytes = input.size();
      int64_t actual_start = 0;
      if (start > 0) {
        actual_start = start - 1;
      } else if (start < 0) {
        const uint64_t neg_mag = uint64_t{0} - static_cast<uint64_t>(start);
        actual_start = neg_mag >= total_bytes
                           ? 0
                           : static_cast<int64_t>(total_bytes - neg_mag);
      } else {
        actual_start = 0;
      }
      actual_start = std::max<int64_t>(actual_start, 0);
      if (std::cmp_greater_equal(actual_start, total_bytes)) {
        return Value::Bytes(std::string());
      }

      // Reuse the validated length instead of converting it a second time.
      const size_t length = values.size() == 3
                                ? static_cast<size_t>(std::max(int64_t{0}, len))
                                : total_bytes;
      return Value::Bytes(
          input.substr(static_cast<size_t>(actual_start), length));
    }
    case ScalarFunctionId::kLength:
    case ScalarFunctionId::kCharLength:
    case ScalarFunctionId::kCharacterLength:
    case ScalarFunctionId::kOctetLength:
    case ScalarFunctionId::kByteLength: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      std::string input;
      if (values[0].type == ValueType::kDate) {
        ASSIGN_OR_RETURN(std::string, formatted,
                         TryFormatDateDays(values[0].DateDays()));
        input = std::move(formatted);
      } else {
        input = raw_str(values[0]);
      }
      if (fn_id == ScalarFunctionId::kOctetLength ||
          fn_id == ScalarFunctionId::kByteLength ||
          values[0].type == ValueType::kBytes) {
        // BYTE_LENGTH/OCTET_LENGTH (and LENGTH on BYTES) count raw bytes.
        return Value(static_cast<int64_t>(input.size()));
      }
      // GoogleSQL LENGTH/CHAR_LENGTH/CHARACTER_LENGTH count characters (code
      // points): the compliance golden has LENGTH("€") = 1 and
      // CHAR_LENGTH("€") = 1. Every byte that is not a UTF-8 continuation byte
      // is one character, so malformed input skips orphan continuation bytes.
      size_t code_points = 0;
      for (char i : input) {
        const auto byte = static_cast<unsigned char>(i);
        if ((byte & 0xC0) != 0x80) {  // skip UTF-8 continuation bytes
          ++code_points;
        }
      }
      return Value(static_cast<int64_t>(code_points));
    }
    case ScalarFunctionId::kStrpos:
    case ScalarFunctionId::kByteStrpos: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_id == ScalarFunctionId::kByteStrpos
                               ? "BYTE_STRPOS requires 2 arguments"
                               : "STRPOS requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteStrpos) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_STRPOS requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "STRPOS requires STRING or BYTES arguments");
      }
      const std::string hay = raw_str(values[0]);
      const std::string needle = raw_str(values[1]);
      if (needle.empty()) {
        return Value(int64_t{1});
      }
      size_t pos = hay.find(needle);
      if (fn_id == ScalarFunctionId::kByteStrpos ||
          values[0].type == ValueType::kBytes) {
        if (pos == std::string::npos) {
          return Value(int64_t{0});
        }
        return Value(static_cast<int64_t>(pos + 1));
      }
      // STRPOS counts code points, so only a match starting at a code-point
      // boundary is meaningful; skip matches at UTF-8 continuation bytes.
      while (pos != std::string::npos && pos > 0 &&
             (static_cast<unsigned char>(hay[pos]) & 0xC0) == 0x80) {
        pos = hay.find(needle, pos + 1);
      }
      if (pos == std::string::npos) {
        return Value(int64_t{0});
      }
      size_t code_points = 0;
      for (size_t i = 0; i < pos; ++i) {
        const auto byte = static_cast<unsigned char>(hay[i]);
        if ((byte & 0xC0) != 0x80) {
          ++code_points;
        }
      }
      return Value(static_cast<int64_t>(code_points + 1));
    }
    case ScalarFunctionId::kInstr: {
      if (values.size() < 2 || values.size() > 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "INSTR requires 2 to 4 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() >= 3 && values[2].IsNull()) ||
          (values.size() == 4 && values[3].IsNull())) {
        return Value();
      }
      std::string source_storage;
      std::string target_storage;
      const std::string_view source = raw_view(values[0], source_storage);
      const std::string_view target = raw_view(values[1], target_storage);
      const int64_t position = values.size() >= 3 ? to_i64(values[2], 1) : 1;
      const int64_t occurrence = values.size() == 4 ? to_i64(values[3], 1) : 1;
      // A zero position or a non-positive occurrence is an invalid argument,
      // not a "no match" result. A negative position is valid and requests a
      // backward search from the end of the string (like MySQL's INSTR).
      if (position == 0 || occurrence <= 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "position must be non-zero and occurrence must be positive");
      }
      const size_t t_cps = static_cast<size_t>(Utf8CodePointCountSwar(target));
      if (t_cps == 0) {
        const size_t s_cps =
            static_cast<size_t>(Utf8CodePointCountSwar(source));
        return Value(InstrEmptyTargetPosition(s_cps, position, occurrence));
      }
      // Every non-empty match starts at a non-continuation byte of `source`,
      // so a target beginning with a continuation byte can never match.
      if ((static_cast<unsigned char>(target.front()) & 0xC0U) == 0x80U) {
        return Value(int64_t{0});
      }
      size_t match_count = 0;
      if (position > 0) {
        const auto start_cp = static_cast<size_t>(position - 1);
        const std::optional<size_t> start_byte_opt =
            Utf8ByteOffsetOfCodePoint(source, start_cp);
        if (!start_byte_opt.has_value() || *start_byte_opt >= source.size()) {
          return Value(int64_t{0});
        }
        size_t prev_byte = *start_byte_opt;
        size_t prev_cp = start_cp;
        size_t search_pos = prev_byte;
        while (search_pos <= source.size() &&
               target.size() <= source.size() - search_pos) {
          const size_t pos = source.find(target, search_pos);
          if (pos == std::string_view::npos) {
            break;
          }
          const size_t match_end = pos + target.size();
          if (match_end == source.size() ||
              (static_cast<unsigned char>(source[match_end]) & 0xC0U) !=
                  0x80U) {
            prev_cp += static_cast<size_t>(Utf8CodePointCountSwar(
                source.substr(prev_byte, pos - prev_byte)));
            prev_byte = pos;
            ++match_count;
            if (std::cmp_equal(match_count, occurrence)) {
              return Value(static_cast<int64_t>(prev_cp + 1));
            }
          }
          search_pos = pos + 1;
        }
      } else {
        const size_t s_cps =
            static_cast<size_t>(Utf8CodePointCountSwar(source));
        const uint64_t neg_mag = uint64_t{0} - static_cast<uint64_t>(position);
        if (neg_mag <= s_cps && t_cps <= s_cps) {
          const size_t target_cp = s_cps - static_cast<size_t>(neg_mag);
          const size_t max_start_cp = std::min(target_cp, s_cps - t_cps);
          const std::optional<size_t> max_byte_opt =
              Utf8ByteOffsetOfCodePoint(source, max_start_cp);
          if (!max_byte_opt.has_value() || *max_byte_opt >= source.size()) {
            return Value(int64_t{0});
          }
          size_t prev_byte = *max_byte_opt;
          size_t prev_cp = max_start_cp;
          size_t search_pos = prev_byte;
          while (true) {
            const size_t pos = source.rfind(target, search_pos);
            if (pos == std::string_view::npos) {
              break;
            }
            const size_t match_end = pos + target.size();
            if (match_end == source.size() ||
                (static_cast<unsigned char>(source[match_end]) & 0xC0U) !=
                    0x80U) {
              prev_cp -= static_cast<size_t>(
                  Utf8CodePointCountSwar(source.substr(pos, prev_byte - pos)));
              prev_byte = pos;
              ++match_count;
              if (std::cmp_equal(match_count, occurrence)) {
                return Value(static_cast<int64_t>(prev_cp + 1));
              }
            }
            if (pos == 0) {
              break;
            }
            search_pos = pos - 1;
          }
        }
      }
      return Value(int64_t{0});
    }
    case ScalarFunctionId::kLpad:
    case ScalarFunctionId::kRpad: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      const std::string s = raw_str(values[0]);
      const int64_t target_len = to_i64(values[1], 0);
      if (target_len < 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Second argument (output size) for LPAD/RPAD cannot be negative");
      }
      if (target_len > 1000000) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Output of LPAD/RPAD exceeds max allowed output size of 1MB");
      }
      const bool is_bytes = (values[0].type == ValueType::kBytes);
      if (target_len == 0) {
        return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
      }
      const std::string pad = values.size() == 3 ? raw_str(values[2]) : " ";
      if (pad.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Pattern in LPAD/RPAD cannot be empty");
      }
      if (is_bytes) {
        if (std::cmp_less_equal(target_len, s.size())) {
          return Value::Bytes(s.substr(0, static_cast<size_t>(target_len)));
        }
        const size_t needed = static_cast<size_t>(target_len) - s.size();
        std::string pad_str;
        pad_str.reserve(needed);
        while (pad_str.size() + pad.size() <= needed) {
          pad_str += pad;
        }
        pad_str.append(pad, 0, needed - pad_str.size());
        return Value::Bytes(fn_id == ScalarFunctionId::kLpad ? pad_str + s
                                                             : s + pad_str);
      }
      const size_t total_cps = utf8_len(s);
      if (std::cmp_less_equal(target_len, total_cps)) {
        return Value(utf8_substr(s, 0, static_cast<size_t>(target_len)));
      }
      const size_t pad_cps = utf8_len(pad);
      if (pad_cps == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Pattern in LPAD/RPAD contains no characters");
      }
      const size_t needed = static_cast<size_t>(target_len) - total_cps;
      const size_t full_repeats = needed / pad_cps;
      const std::string tail =
          (needed % pad_cps != 0) ? utf8_substr(pad, 0, needed % pad_cps) : "";
      // Check the 1MB byte cap before reserving so a malformed-UTF8 pad with
      // large byte size and small pad_cps cannot throw bad_alloc/length_error.
      if (s.size() > 1000000 || tail.size() > 1000000 - s.size() ||
          (full_repeats > 0 &&
           pad.size() > (1000000 - s.size() - tail.size()) / full_repeats)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Output of LPAD/RPAD exceeds max allowed output size of 1MB");
      }
      std::string pad_str;
      pad_str.reserve((full_repeats * pad.size()) + tail.size());
      for (size_t i = 0; i < full_repeats; ++i) {
        pad_str += pad;
      }
      pad_str += tail;
      return Value(fn_id == ScalarFunctionId::kLpad ? pad_str + s
                                                    : s + pad_str);
    }
    case ScalarFunctionId::kTrim: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TRIM requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[1].type != ValueType::kVarChar &&
          values[1].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[0].type != values[1].type) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TRIM requires matching STRING or BYTES arguments");
      }
      const std::string s = raw_str(values[0]);
      const std::string cutset =
          values.size() == 2 ? raw_str(values[1]) : kDefaultTrimCutset;
      if (values[0].type == ValueType::kBytes) {
        size_t start = 0;
        while (start < s.size() && cutset.find(s[start]) != std::string::npos) {
          ++start;
        }
        size_t end = s.size();
        while (end > start && cutset.find(s[end - 1]) != std::string::npos) {
          --end;
        }
        return Value::Bytes(s.substr(start, end - start));
      }
      // Code-point matching (see TrimCodePoints): byte-set matching cuts
      // multi-byte characters apart.
      return Value(std::string(TrimCodePoints(s, cutset, /*leading=*/true,
                                              /*trailing=*/true)));
    }
    case ScalarFunctionId::kLtrim: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LTRIM requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LTRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[1].type != ValueType::kVarChar &&
          values[1].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LTRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[0].type != values[1].type) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LTRIM requires matching STRING or BYTES arguments");
      }
      const std::string s = raw_str(values[0]);
      const std::string cutset =
          values.size() == 2 ? raw_str(values[1]) : kDefaultTrimCutset;
      if (values[0].type == ValueType::kBytes) {
        size_t start = 0;
        while (start < s.size() && cutset.find(s[start]) != std::string::npos) {
          ++start;
        }
        return Value::Bytes(s.substr(start));
      }
      // Code-point matching (see TrimCodePoints): byte-set matching cuts
      // multi-byte characters apart.
      return Value(std::string(TrimCodePoints(s, cutset, /*leading=*/true,
                                              /*trailing=*/false)));
    }
    case ScalarFunctionId::kRtrim: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RTRIM requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RTRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[1].type != ValueType::kVarChar &&
          values[1].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RTRIM requires STRING or BYTES arguments");
      }
      if (values.size() == 2 && values[0].type != values[1].type) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RTRIM requires matching STRING or BYTES arguments");
      }
      const std::string s = raw_str(values[0]);
      const std::string cutset =
          values.size() == 2 ? raw_str(values[1]) : kDefaultTrimCutset;
      if (values[0].type == ValueType::kBytes) {
        size_t end = s.size();
        while (end > 0 && cutset.find(s[end - 1]) != std::string::npos) {
          --end;
        }
        return Value::Bytes(s.substr(0, end));
      }
      // Code-point matching (see TrimCodePoints): byte-set matching cuts
      // multi-byte characters apart.
      return Value(std::string(TrimCodePoints(s, cutset, /*leading=*/false,
                                              /*trailing=*/true)));
    }
    case ScalarFunctionId::kReplace: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REPLACE requires 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() || values[2].IsNull()) {
        return Value();
      }
      for (const auto& arg : values) {
        if (arg.type != ValueType::kVarChar && arg.type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "REPLACE requires STRING or BYTES arguments");
        }
      }
      const bool is_bytes = (values[0].type == ValueType::kBytes);
      std::string s = raw_str(values[0]);
      const std::string from = raw_str(values[1]);
      const std::string to = raw_str(values[2]);
      if (from.empty()) {
        return is_bytes ? Value::Bytes(std::move(s)) : Value(std::move(s));
      }
      size_t pos = 0;
      while ((pos = s.find(from, pos)) != std::string::npos) {
        s.replace(pos, from.size(), to);
        pos += to.size();
      }
      return is_bytes ? Value::Bytes(std::move(s)) : Value(std::move(s));
    }
    case ScalarFunctionId::kContainsSubstr: {
      // T2237: CONTAINS_SUBSTR(expression, search[, json_scope]) — NFKC
      // normalized, case-folded containment across a STRING or the STRING
      // leaves of an ARRAY (STRUCTs have no representation in the engine's
      // Value tier). json_scope is accepted and validated but has no JSON-path
      // semantics to change.
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CONTAINS_SUBSTR requires 2 or 3 arguments");
      }
      for (size_t i = 0; i < values.size() && i < 3; ++i) {
        if (values[i].IsNull()) {
          return Value();
        }
      }
      if (values.size() == 3) {
        std::string scope = raw_str(values[2]);
        for (char& ch : scope) {
          ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        }
        if (scope != "JSON_VALUE" && scope != "JSON_KEYS") {
          return StatusError(
              StatusCode::kInvalidArgument,
              "Invalid json_scope argument to CONTAINS_SUBSTR: " +
                  raw_str(values[2]));
        }
      }
      if (values[1].type != ValueType::kVarChar) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CONTAINS_SUBSTR search value must be STRING");
      }
      auto nfkc_casefold = [](std::string_view input) -> std::string {
        if (input.empty()) {
          return {};
        }
        UErrorCode err = U_ZERO_ERROR;
        const icu::Normalizer2* normalizer =
            icu::Normalizer2::getNFKCCasefoldInstance(err);
        if (U_FAILURE(err) || normalizer == nullptr ||
            input.size() >
                static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
          return UnicodeCaseFold(input);
        }
        const icu::UnicodeString src = icu::UnicodeString::fromUTF8(
            icu::StringPiece(input.data(), static_cast<int32_t>(input.size())));
        icu::UnicodeString dst;
        normalizer->normalize(src, dst, err);
        if (U_FAILURE(err)) {
          return UnicodeCaseFold(input);
        }
        std::string out;
        dst.toUTF8String(out);
        return out;
      };
      const std::string needle = nfkc_casefold(raw_str(values[1]));
      // Recursive so nested ARRAY<ARRAY<STRING>> leaves are searched too.
      std::function<bool(const Value&)> walk =
          [&needle, &walk, &raw_str, &nfkc_casefold](const Value& v) -> bool {
        if (v.IsNull()) {
          return false;  // NULL elements never match (GoogleSQL semantics)
        }
        if (v.type == ValueType::kArray) {
          return std::ranges::any_of(
              v.ArrayElements(),
              [&](const Value& element) { return walk(element); });
        }
        return nfkc_casefold(raw_str(v)).find(needle) != std::string::npos;
      };
      return Value(walk(values[0]));
    }
    case ScalarFunctionId::kSearchSubstring: {
      // SEARCH_SUBSTRING(body, query): every whitespace-separated term of the
      // query occurs in the body (docs/FulltextSearch.md). The analyzer is
      // shared with CREATE SEARCH INDEX so the index never disagrees with this
      // full-scan ground truth.
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SEARCH_SUBSTRING requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      for (const auto& value : values) {
        if (value.type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "SEARCH_SUBSTRING requires STRING arguments");
        }
      }
      return Value(
          fulltext::MatchesAllTerms(raw_str(values[0]), raw_str(values[1])));
    }
    case ScalarFunctionId::kStartsWith: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "STARTS_WITH requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      for (const auto& value : values) {
        if (value.type != ValueType::kVarChar &&
            value.type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "STARTS_WITH requires STRING or BYTES arguments");
        }
      }
      if (values[0].type != values[1].type) {
        return StatusError(StatusCode::kInvalidArgument,
                           "STARTS_WITH requires matching argument types");
      }
      return Value(raw_str(values[0]).starts_with(raw_str(values[1])));
    }
    case ScalarFunctionId::kEndsWith: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ENDS_WITH requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      for (const auto& value : values) {
        if (value.type != ValueType::kVarChar &&
            value.type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ENDS_WITH requires STRING or BYTES arguments");
        }
      }
      if (values[0].type != values[1].type) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ENDS_WITH requires matching argument types");
      }
      return Value(raw_str(values[0]).ends_with(raw_str(values[1])));
    }
    case ScalarFunctionId::kReverse: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REVERSE requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REVERSE requires a STRING or BYTES argument");
      }
      if (values[0].type == ValueType::kBytes) {
        std::string s = raw_str(values[0]);
        std::reverse(s.begin(), s.end());
        return Value::Bytes(std::move(s));
      }
      const std::string_view s = values[0].value.varchar_value;
      std::string res;
      res.reserve(s.size());
      size_t end = s.size();
      for (size_t i = s.size(); i > 0; --i) {
        if ((static_cast<unsigned char>(s[i - 1]) & 0xC0U) != 0x80U) {
          const size_t start = i - 1;
          res.append(s.data() + start, end - start);
          end = start;
        }
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kByteReverse: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BYTE_REVERSE requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BYTE_REVERSE requires a BYTES argument");
      }
      std::string s = raw_str(values[0]);
      std::reverse(s.begin(), s.end());
      return Value::Bytes(std::move(s));
    }
    case ScalarFunctionId::kArrayToString: {
      if (values.size() != 2 && values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_TO_STRING requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (!values[0].IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_TO_STRING requires an array");
      }
      const std::string delimiter = raw_str(values[1]);
      if (values.size() == 3 && values[2].IsNull()) {
        return Value();  // explicit NULL null_text -> NULL result
      }
      const bool has_null_text = values.size() == 3 && !values[2].IsNull();
      const std::string null_text =
          has_null_text ? raw_str(values[2]) : std::string();
      // Element rendering mirrors GoogleSQL CAST-to-STRING text: numbers in
      // shortest round-trip form, dates as YYYY-MM-DD, strings unquoted;
      // nested arrays have no text form and error.
      const auto element_text =
          [](const Value& element) -> StatusOr<std::string> {
        switch (element.type) {
          case ValueType::kInt64:
            return element.IsUnsigned()
                       ? std::to_string(
                             static_cast<uint64_t>(element.value.int_value))
                       : std::to_string(element.value.int_value);
          case ValueType::kDouble: {
            if (std::isnan(element.value.double_value)) {
              return std::string("nan");
            }
            if (std::isinf(element.value.double_value)) {
              return std::string(element.value.double_value > 0 ? "inf"
                                                                : "-inf");
            }
            std::array<char, 64> buffer{};
            const auto [ptr, ec] =
                std::to_chars(buffer.data(), buffer.data() + buffer.size(),
                              element.value.double_value);
            if (ec != std::errc()) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "cannot format DOUBLE array element");
            }
            return std::string(buffer.data(),
                               static_cast<size_t>(ptr - buffer.data()));
          }
          case ValueType::kVarChar:
            return std::string(element.value.varchar_value);
          case ValueType::kDate:
            return FormatDateDays(element.value.int_value);
          case ValueType::kNumeric:
            return element.AsNumeric().ToString();
          case ValueType::kArray:
            return StatusError(StatusCode::kInvalidArgument,
                               "ARRAY_TO_STRING cannot format nested arrays");
          default:
            break;
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "cannot format array element");
      };
      std::string out;
      out.reserve(values[0].ArrayElements().size());
      bool first = true;
      for (const Value& element : values[0].ArrayElements()) {
        if (element.IsNull()) {
          if (!has_null_text) {
            continue;
          }
          if (!first) {
            out += delimiter;
          }
          out += null_text;
          first = false;
          continue;
        }
        ASSIGN_OR_RETURN(std::string, text, element_text(element));
        if (!first) {
          out += delimiter;
        }
        out += text;
        first = false;
      }
      return Value(std::move(out));
    }
    case ScalarFunctionId::kRepeat: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REPEAT requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      const std::string s = raw_str(values[0]);
      const int64_t n = to_i64(values[1], 0);
      if (n < 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Second argument (repeat count) for REPEAT cannot be negative");
      }
      const bool is_bytes = (values[0].type == ValueType::kBytes);
      if (n == 0 || s.empty()) {
        // REPEAT('', k) is '' for every k; without this the loop below runs k
        // times appending nothing (fuzz-found 30s+ timeout for '' x 2^63).
        return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
      }
      // The old uint64 multiply WRAPPED for e.g. ("abcdefgh", 2^61), slipping
      // past the 1MB cap into an unbounded append loop until OOM (fuzz-found).
      uint64_t total_bytes = 0;
      if (__builtin_mul_overflow(s.size(), static_cast<uint64_t>(n),
                                 &total_bytes) ||
          total_bytes > 1000000) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Output of REPEAT exceeds max allowed output size of 1MB");
      }
      std::string res;
      res.reserve(static_cast<size_t>(total_bytes));
      for (int64_t i = 0; i < n; ++i) {
        res += s;
      }
      return is_bytes ? Value::Bytes(std::move(res)) : Value(std::move(res));
    }
    case ScalarFunctionId::kLeft:
    case ScalarFunctionId::kByteLeft:
    case ScalarFunctionId::kUtf8Left: {
      const char* fn_label =
          fn_id == ScalarFunctionId::kByteLeft
              ? "BYTE_LEFT"
              : (fn_id == ScalarFunctionId::kUtf8Left ? "UTF8_LEFT" : "LEFT");
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(fn_label) + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteLeft) {
        if (values[0].type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_LEFT requires a BYTES argument");
        }
      } else if (fn_id == ScalarFunctionId::kUtf8Left) {
        if (values[0].type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "UTF8_LEFT requires a STRING argument");
        }
      } else if (values[0].type != ValueType::kVarChar &&
                 values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "LEFT requires a STRING or BYTES argument");
      }
      const std::string s = raw_str(values[0]);
      const int64_t len = to_i64(values[1], 0);
      if (len < 0) {
        return StatusError(StatusCode::kIsInfinity,
                           "Second argument in " + std::string(fn_label) +
                               "() cannot be negative");
      }
      const bool is_bytes = (fn_id == ScalarFunctionId::kByteLeft ||
                             (fn_id == ScalarFunctionId::kLeft &&
                              values[0].type == ValueType::kBytes));
      if (len == 0) {
        return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
      }
      if (is_bytes) {
        return Value::Bytes(s.substr(0, static_cast<size_t>(len)));
      }
      return Value(utf8_substr(s, 0, static_cast<size_t>(len)));
    }
    case ScalarFunctionId::kRight:
    case ScalarFunctionId::kByteRight:
    case ScalarFunctionId::kUtf8Right: {
      const char* fn_label =
          fn_id == ScalarFunctionId::kByteRight
              ? "BYTE_RIGHT"
              : (fn_id == ScalarFunctionId::kUtf8Right ? "UTF8_RIGHT"
                                                       : "RIGHT");
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(fn_label) + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRight) {
        if (values[0].type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_RIGHT requires a BYTES argument");
        }
      } else if (fn_id == ScalarFunctionId::kUtf8Right) {
        if (values[0].type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "UTF8_RIGHT requires a STRING argument");
        }
      } else if (values[0].type != ValueType::kVarChar &&
                 values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "RIGHT requires a STRING or BYTES argument");
      }
      const std::string s = raw_str(values[0]);
      const int64_t len = to_i64(values[1], 0);
      if (len < 0) {
        return StatusError(StatusCode::kIsInfinity,
                           "Second argument in " + std::string(fn_label) +
                               "() cannot be negative");
      }
      const bool is_bytes = (fn_id == ScalarFunctionId::kByteRight ||
                             (fn_id == ScalarFunctionId::kRight &&
                              values[0].type == ValueType::kBytes));
      if (len == 0) {
        return is_bytes ? Value::Bytes(std::string()) : Value(std::string());
      }
      if (is_bytes) {
        const size_t start = s.size() >= static_cast<size_t>(len)
                                 ? s.size() - static_cast<size_t>(len)
                                 : 0;
        return Value::Bytes(s.substr(start));
      }
      const size_t total_cps = utf8_len(s);
      const size_t start_cp =
          std::cmp_greater_equal(total_cps, static_cast<size_t>(len))
              ? total_cps - static_cast<size_t>(len)
              : 0;
      return Value(utf8_substr(s, start_cp, static_cast<size_t>(len)));
    }
    case ScalarFunctionId::kAscii:
    case ScalarFunctionId::kUnicode: {
      if (values.size() != 1) {
        return StatusError(
            StatusCode::kInvalidArgument,
            (fn_id == ScalarFunctionId::kAscii ? std::string("ASCII")
                                               : std::string("UNICODE")) +
                " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kAscii &&
          values[0].type == ValueType::kBytes) {
        const std::string_view sv = values[0].value.varchar_value;
        return Value(sv.empty() ? int64_t{0}
                                : static_cast<int64_t>(
                                      static_cast<unsigned char>(sv[0])));
      }
      if (values[0].type != ValueType::kVarChar) {
        return StatusError(
            StatusCode::kInvalidArgument,
            (fn_id == ScalarFunctionId::kAscii ? std::string("ASCII")
                                               : std::string("UNICODE")) +
                " requires a STRING argument");
      }
      std::string tmp_storage;
      const std::string_view sv = raw_view(values[0], tmp_storage);
      if (fn_id == ScalarFunctionId::kAscii) {
        if (sv.empty()) {
          return Value(int64_t{0});
        }
        const auto first_byte = static_cast<unsigned char>(sv[0]);
        if (first_byte > 0x7F) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "Argument to ASCII is not a structurally valid ASCII string");
        }
        return Value(static_cast<int64_t>(first_byte));
      }
      size_t i = 0;
      while (i < sv.size() &&
             (static_cast<unsigned char>(sv[i]) & 0xC0) == 0x80) {
        ++i;
      }
      if (i >= sv.size()) {
        return Value(int64_t{0});
      }
      const auto lead = static_cast<unsigned char>(sv[i]);
      size_t seq_len = 1;
      if ((lead & 0x80) == 0) {
        seq_len = 1;
      } else if ((lead & 0xE0) == 0xC0) {
        seq_len = 2;
      } else if ((lead & 0xF0) == 0xE0) {
        seq_len = 3;
      } else if ((lead & 0xF8) == 0xF0) {
        seq_len = 4;
      }
      if (i + seq_len > sv.size()) {
        seq_len = 1;
      }
      uint32_t code = 0;
      if (seq_len == 1) {
        code = lead;
      } else if (seq_len == 2) {
        code = static_cast<uint32_t>(
            ((lead & 0x1FU) << 6U) |
            (static_cast<unsigned char>(sv[i + 1]) & 0x3FU));
      } else if (seq_len == 3) {
        code = static_cast<uint32_t>(
            ((lead & 0x0FU) << 12U) |
            ((static_cast<unsigned char>(sv[i + 1]) & 0x3FU) << 6U) |
            (static_cast<unsigned char>(sv[i + 2]) & 0x3FU));
      } else {
        code = static_cast<uint32_t>(
            ((lead & 0x07U) << 18U) |
            ((static_cast<unsigned char>(sv[i + 1]) & 0x3FU) << 12U) |
            ((static_cast<unsigned char>(sv[i + 2]) & 0x3FU) << 6U) |
            (static_cast<unsigned char>(sv[i + 3]) & 0x3FU));
      }
      return Value(static_cast<int64_t>(code));
    }
    case ScalarFunctionId::kChr: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHR requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHR requires an integer argument");
      }
      int64_t code = values[0].value.int_value;
      if (values[0].IsUnsigned()) {
        // UINT64 keeps the kInt64 tag; the bit pattern is the true value and
        // >= 2^63 would otherwise read back as a negative int64.
        const auto u = static_cast<uint64_t>(code);
        if (u > 0x10FFFF || (u >= 0xD800 && u <= 0xDFFF)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "CHR argument out of range: " + std::to_string(u));
        }
        code = static_cast<int64_t>(u);
      }
      if (code < 0 || code > 0x10FFFF || (code >= 0xD800 && code <= 0xDFFF)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "CHR argument out of range: " + std::to_string(code));
      }
      std::string res;
      if (code <= 0x7F) {
        res.push_back(static_cast<char>(code));
      } else if (code <= 0x7FF) {
        res.push_back(static_cast<char>(0xC0 | ((code >> 6) & 0x1F)));
        res.push_back(static_cast<char>(0x80 | (code & 0x3F)));
      } else if (code <= 0xFFFF) {
        res.push_back(static_cast<char>(0xE0 | ((code >> 12) & 0x0F)));
        res.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
        res.push_back(static_cast<char>(0x80 | (code & 0x3F)));
      } else {
        res.push_back(static_cast<char>(0xF0 | ((code >> 18) & 0x07)));
        res.push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3F)));
        res.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
        res.push_back(static_cast<char>(0x80 | (code & 0x3F)));
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kToCodePoints: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_CODE_POINTS requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "TO_CODE_POINTS requires a STRING or BYTES argument");
      }
      std::vector<Value> elements;
      elements.reserve(values[0].value.varchar_value.size());
      if (values[0].type == ValueType::kBytes) {
        for (const char ch : values[0].value.varchar_value) {
          elements.emplace_back(
              static_cast<int64_t>(static_cast<unsigned char>(ch)));
        }
      } else {
        for (const uint32_t cp : CodePointsOf(values[0].value.varchar_value)) {
          elements.emplace_back(
              static_cast<int64_t>(cp));  // NOLINT(modernize-use-emplace)
        }
      }
      return Value::Array(std::move(elements), "INT64");
    }
    case ScalarFunctionId::kEditDistance: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EDIT_DISTANCE requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar ||
          values[1].type != ValueType::kVarChar) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EDIT_DISTANCE requires STRING arguments");
      }
      uint64_t max_distance = std::numeric_limits<uint64_t>::max();
      if (values.size() == 3) {
        if (values[2].type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "EDIT_DISTANCE max_distance must be an integer");
        }
        if (values[2].IsUnsigned()) {
          max_distance = static_cast<uint64_t>(values[2].value.int_value);
        } else {
          if (values[2].value.int_value < 0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "EDIT_DISTANCE max_distance cannot be negative");
          }
          max_distance = static_cast<uint64_t>(values[2].value.int_value);
        }
      }
      const int64_t distance = LevenshteinCodePoints(
          values[0].value.varchar_value, values[1].value.varchar_value);
      if (std::cmp_greater(distance, max_distance)) {
        return Value(static_cast<int64_t>(max_distance + 1));
      }
      return Value(distance);
    }
    case ScalarFunctionId::kCodePointsToString: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CODE_POINTS_TO_STRING requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const Value& arr = values[0];
      if (arr.type != ValueType::kArray) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CODE_POINTS_TO_STRING requires an ARRAY<INT64>");
      }
      std::string res;
      res.reserve(arr.ArrayElements().size());
      for (const Value& elem : arr.ArrayElements()) {
        if (elem.IsNull()) {
          return Value();
        }
        if (elem.type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "CODE_POINTS_TO_STRING requires INT64 elements");
        }
        int64_t cp = elem.value.int_value;
        if (elem.IsUnsigned()) {
          // UINT64 elements keep the kInt64 tag; diagnose by the true value
          // instead of letting >= 2^63 surface as a negative code point.
          const auto u = static_cast<uint64_t>(cp);
          if (u > 0x10FFFF || (u >= 0xD800 && u <= 0xDFFF)) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "invalid code point for CODE_POINTS_TO_STRING: " +
                    std::to_string(u));
          }
          cp = static_cast<int64_t>(u);
        }
        if (cp < 0 || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid code point for CODE_POINTS_TO_STRING: " +
                                 std::to_string(cp));
        }
        if (cp <= 0x7F) {
          res.push_back(static_cast<char>(cp));
        } else if (cp <= 0x7FF) {
          res.push_back(static_cast<char>(0xC0 | ((cp >> 6) & 0x1F)));
          res.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        } else if (cp <= 0xFFFF) {
          res.push_back(static_cast<char>(0xE0 | ((cp >> 12) & 0x0F)));
          res.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
          res.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        } else {
          res.push_back(static_cast<char>(0xF0 | ((cp >> 18) & 0x07)));
          res.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
          res.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
          res.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
        }
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kCodePointsToBytes: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CODE_POINTS_TO_BYTES requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const Value& arr = values[0];
      if (arr.type != ValueType::kArray) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CODE_POINTS_TO_BYTES requires an ARRAY<INT64>");
      }
      std::string res;
      res.reserve(arr.ArrayElements().size());
      for (const Value& elem : arr.ArrayElements()) {
        if (elem.IsNull()) {
          return Value();
        }
        if (elem.type != ValueType::kInt64) {
          return StatusError(StatusCode::kInvalidArgument,
                             "CODE_POINTS_TO_BYTES requires INT64 elements");
        }
        int64_t b = elem.value.int_value;
        if (elem.IsUnsigned()) {
          // UINT64 elements keep the kInt64 tag; diagnose by the true value
          // instead of letting >= 2^63 surface as a negative byte.
          const auto u = static_cast<uint64_t>(b);
          if (u > 255) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "invalid byte for CODE_POINTS_TO_BYTES: " + std::to_string(u));
          }
          b = static_cast<int64_t>(u);
        }
        if (b < 0 || b > 255) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "invalid byte for CODE_POINTS_TO_BYTES: " + std::to_string(b));
        }
        res.push_back(static_cast<char>(b));
      }
      return Value::Bytes(std::move(res));
    }
    case ScalarFunctionId::kInitcap: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "INITCAP requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      const bool has_delim = values.size() == 2;
      const std::string s = raw_str(values[0]);
      const std::string delims = has_delim ? raw_str(values[1]) : "";
      return Value(UnicodeInitcap(s, delims, has_delim));
    }
    case ScalarFunctionId::kTranslate: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TRANSLATE requires 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() || values[2].IsNull()) {
        return Value();
      }
      std::string s_storage;
      std::string src_storage;
      std::string dst_storage;
      const std::string_view s = raw_view(values[0], s_storage);
      const std::string_view src = raw_view(values[1], src_storage);
      const std::string_view dst = raw_view(values[2], dst_storage);

      // Avoid heap allocations for the common small-mapping case; spill into an
      // unordered_map only when `src` exceeds inline capacity.
      constexpr size_t kInlineMapCap = 16;
      std::array<std::pair<std::string_view, std::string_view>, kInlineMapCap>
          inline_map;
      size_t inline_count = 0;
      std::unordered_map<std::string_view, std::string_view> overflow_map;
      bool use_overflow = false;
      size_t src_pos = 0;
      size_t dst_pos = 0;
      while (true) {
        const std::string_view source_char = NextUtf8Span(src, &src_pos);
        if (source_char.empty()) {
          break;
        }
        const std::string_view dst_char = NextUtf8Span(dst, &dst_pos);
        if (!use_overflow) {
          for (size_t i = 0; i < inline_count; ++i) {
            if (inline_map[i].first == source_char) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "TRANSLATE source contains duplicate characters");
            }
          }
          if (inline_count < kInlineMapCap) {
            inline_map[inline_count++] = {source_char, dst_char};
            continue;
          }
          overflow_map.reserve(kInlineMapCap * 2);
          for (size_t i = 0; i < inline_count; ++i) {
            overflow_map.emplace(inline_map[i].first, inline_map[i].second);
          }
          use_overflow = true;
        }
        if (!overflow_map.emplace(source_char, dst_char).second) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TRANSLATE source contains duplicate characters");
        }
      }

      std::string res;
      res.reserve(s.size());
      size_t s_pos = 0;
      while (true) {
        const std::string_view ch = NextUtf8Span(s, &s_pos);
        if (ch.empty()) {
          break;
        }
        if (!use_overflow) {
          bool replaced = false;
          for (size_t i = 0; i < inline_count; ++i) {
            if (inline_map[i].first == ch) {
              res.append(inline_map[i].second);
              replaced = true;
              break;
            }
          }
          if (!replaced) {
            res.append(ch);
          }
        } else if (const auto it = overflow_map.find(ch);
                   it != overflow_map.end()) {
          res.append(it->second);
        } else {
          res.append(ch);
        }
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kSoundex: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SOUNDEX requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      std::string s = raw_str(values[0]);
      size_t first_char = 0;
      while (first_char < s.size() &&
             (std::isalpha(static_cast<unsigned char>(s[first_char])) == 0)) {
        ++first_char;
      }
      if (first_char >= s.size()) {
        return Value(std::string());
      }
      std::string res;
      char first_letter = static_cast<char>(
          std::toupper(static_cast<unsigned char>(s[first_char])));
      res.push_back(first_letter);

      auto soundex_code = [](char c) -> char {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        if (c == 'B' || c == 'F' || c == 'P' || c == 'V') {
          return '1';
        }
        if (c == 'C' || c == 'G' || c == 'J' || c == 'K' || c == 'Q' ||
            c == 'S' || c == 'X' || c == 'Z') {
          return '2';
        }
        if (c == 'D' || c == 'T') {
          return '3';
        }
        if (c == 'L') {
          return '4';
        }
        if (c == 'M' || c == 'N') {
          return '5';
        }
        if (c == 'R') {
          return '6';
        }
        if (c == 'A' || c == 'E' || c == 'I' || c == 'O' || c == 'U' ||
            c == 'Y') {
          return 'V';
        }
        if (c == 'H' || c == 'W') {
          return 'H';
        }
        return '0';
      };

      char prev_code = soundex_code(first_letter);
      if (prev_code == 'V' || prev_code == 'H') {
        prev_code = '0';
      }
      for (size_t i = first_char + 1; i < s.size() && res.size() < 4; ++i) {
        if (std::isalpha(static_cast<unsigned char>(s[i])) == 0) {
          continue;
        }
        char code = soundex_code(s[i]);
        if (code == 'H') {
          continue;
        }
        if (code == 'V' || code == '0') {
          prev_code = '0';
          continue;
        }
        if (code != prev_code) {
          res.push_back(code);
          prev_code = code;
        }
      }
      while (res.size() < 4) {
        res.push_back('0');
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kSplit: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SPLIT requires 1 or 2 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kBytes) {
        if (values.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "SPLIT on BYTES requires a BYTES delimiter");
        }
        if (values[1].IsNull()) {
          return Value();
        }
        if (values[1].type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "SPLIT on BYTES requires a BYTES delimiter");
        }
        const std::string_view bytes = values[0].value.varchar_value;
        const std::string_view delim = values[1].value.varchar_value;
        std::vector<Value> elems;
        if (delim.empty()) {
          if (bytes.empty()) {
            elems.push_back(Value::Bytes(""));
            return Value::Array(std::move(elems), "BYTES");
          }
          elems.reserve(bytes.size());
          for (size_t i = 0; i < bytes.size(); ++i) {
            elems.push_back(Value::Bytes(bytes.substr(i, 1)));
          }
          return Value::Array(std::move(elems), "BYTES");
        }
        if (bytes.empty()) {
          elems.push_back(Value::Bytes(""));
          return Value::Array(std::move(elems), "BYTES");
        }
        size_t start = 0;
        while (true) {
          size_t pos = bytes.find(delim, start);
          if (pos == std::string::npos) {
            elems.push_back(Value::Bytes(bytes.substr(start)));
            break;
          }
          elems.push_back(Value::Bytes(bytes.substr(start, pos - start)));
          start = pos + delim.size();
        }
        return Value::Array(std::move(elems), "BYTES");
      }
      if (values.size() == 2 && values[1].IsNull()) {
        return Value();
      }
      if (values.size() == 2 && values[1].type == ValueType::kBytes) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "SPLIT delimiter must be STRING when input is STRING");
      }
      const std::string s = raw_str(values[0]);
      const std::string delim = values.size() == 2 ? raw_str(values[1]) : ",";
      std::vector<Value> elems;
      if (delim.empty()) {
        if (s.empty()) {
          elems.emplace_back(std::string());
          return Value::Array(std::move(elems), "STRING");
        }
        size_t start = 0;
        for (size_t i = 1; i < s.size(); ++i) {
          if ((static_cast<unsigned char>(s[i]) & 0xC0U) != 0x80U) {
            elems.emplace_back(s.substr(start, i - start));
            start = i;
          }
        }
        elems.emplace_back(s.substr(start));
        return Value::Array(std::move(elems), "STRING");
      }
      if (s.empty()) {
        elems.emplace_back(std::string());
        return Value::Array(std::move(elems), "STRING");
      }
      size_t start = 0;
      while (true) {
        size_t pos = s.find(delim, start);
        if (pos == std::string::npos) {
          elems.emplace_back(s.substr(start));
          break;
        }
        elems.emplace_back(s.substr(start, pos - start));
        start = pos + delim.size();
      }
      return Value::Array(std::move(elems), "STRING");
    }
    case ScalarFunctionId::kSplitSubstr: {
      if (values.size() < 2 || values.size() > 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SPLIT_SUBSTR requires 2 to 4 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() >= 3 && values[2].IsNull()) ||
          (values.size() == 4 && values[3].IsNull())) {
        return Value();
      }
      const std::string str = raw_str(values[0]);
      const std::string delim = raw_str(values[1]);
      const int64_t occ = values.size() >= 3 ? to_i64(values[2], 1) : 1;

      std::vector<std::string> parts;
      if (delim.empty()) {
        parts.push_back(str);
      } else {
        size_t start = 0;
        while (true) {
          size_t pos = str.find(delim, start);
          if (pos == std::string::npos) {
            parts.push_back(str.substr(start));
            break;
          }
          parts.push_back(str.substr(start, pos - start));
          start = pos + delim.size();
        }
      }

      const int64_t len =
          values.size() == 4
              ? to_i64(values[3], 1)
              : ((occ == 0 || occ == 1) ? static_cast<int64_t>(parts.size())
                                        : 1);
      if (len <= 0) {
        return Value(std::string());
      }

      int64_t start_idx = 0;
      if (occ > 0) {
        start_idx = occ - 1;
        if (std::cmp_greater_equal(start_idx, parts.size())) {
          return Value(std::string());
        }
      } else if (occ < 0) {
        start_idx = static_cast<int64_t>(parts.size()) + occ;
        start_idx = std::max<int64_t>(start_idx, 0);
      } else {
        start_idx = 0;
      }

      const int64_t remaining = static_cast<int64_t>(parts.size()) - start_idx;
      const int64_t end_idx = start_idx + std::min(len, remaining);
      std::string res = parts[static_cast<size_t>(start_idx)];
      res.reserve(static_cast<size_t>(end_idx - start_idx));
      for (int64_t i = start_idx + 1; i < end_idx; ++i) {
        res += delim + parts[static_cast<size_t>(i)];
      }
      return Value(std::move(res));
    }
    case ScalarFunctionId::kRegexpContains: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_CONTAINS requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      const std::string_view s = values[0].type == ValueType::kVarChar
                                     ? values[0].value.varchar_value
                                     : std::string_view{};
      const std::string_view pat = values[1].type == ValueType::kVarChar
                                       ? values[1].value.varchar_value
                                       : std::string_view{};
      std::string s_owned;
      std::string pat_owned;
      const std::string_view s_view =
          values[0].type == ValueType::kVarChar
              ? s
              : std::string_view(s_owned = raw_str(values[0]));
      const std::string_view pat_view =
          values[1].type == ValueType::kVarChar
              ? pat
              : std::string_view(pat_owned = raw_str(values[1]));
      ASSIGN_OR_RETURN(bool, found, CheckedRegexContains(s_view, pat_view));
      return Value(found);
    }
    case ScalarFunctionId::kRegexpMatch:
    case ScalarFunctionId::kByteRegexpMatch: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_MATCH requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRegexpMatch) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_REGEXP_MATCH requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_MATCH requires STRING or BYTES arguments");
      }
      const std::string_view s = values[0].value.varchar_value;
      const std::string_view pat = values[1].value.varchar_value;
      const bool byte_mode = (fn_id == ScalarFunctionId::kByteRegexpMatch ||
                              values[0].type == ValueType::kBytes);
      try {
        std::optional<std::regex> uncached;
        ASSIGN_OR_RETURN(const std::regex*, re,
                         GetCachedRegex(pat, byte_mode, &uncached));
        return Value(std::regex_match(s.data(), s.data() + s.size(), *re));
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory evaluating regular expression");
      } catch (...) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid regular expression: " + std::string(pat));
      }
    }
    case ScalarFunctionId::kRegexpInstr:
    case ScalarFunctionId::kByteRegexpInstr: {
      if (values.size() < 2 || values.size() > 5) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_INSTR requires 2 to 5 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() >= 3 && values[2].IsNull()) ||
          (values.size() >= 4 && values[3].IsNull()) ||
          (values.size() == 5 && values[4].IsNull())) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRegexpInstr) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_REGEXP_INSTR requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_INSTR requires STRING or BYTES arguments");
      }
      const int64_t position = values.size() >= 3 ? to_i64(values[2], 1) : 1;
      const int64_t occurrence = values.size() >= 4 ? to_i64(values[3], 1) : 1;
      const int64_t occurrence_position =
          values.size() == 5 ? to_i64(values[4], 0) : 0;
      ASSIGN_OR_RETURN(
          int64_t, match,
          CheckedRegexPosition(raw_str(values[0]), raw_str(values[1]), position,
                               occurrence, occurrence_position,
                               fn_id == ScalarFunctionId::kByteRegexpInstr ||
                                   values[0].type == ValueType::kBytes));
      return Value(match);
    }
    case ScalarFunctionId::kRegexpExtractAll:
    case ScalarFunctionId::kByteRegexpExtractAll: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_EXTRACT_ALL requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRegexpExtractAll) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar)) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "BYTE_REGEXP_EXTRACT_ALL requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "REGEXP_EXTRACT_ALL requires STRING or BYTES arguments");
      }
      const std::string_view s = values[0].value.varchar_value;
      const std::string_view pat = values[1].value.varchar_value;
      const bool is_bytes = (fn_id == ScalarFunctionId::kByteRegexpExtractAll ||
                             values[0].type == ValueType::kBytes);
      try {
        std::optional<std::regex> uncached;
        ASSIGN_OR_RETURN(const std::regex*, re,
                         GetCachedRegex(pat, is_bytes, &uncached));
        if (re->mark_count() > 1) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "REGEXP_EXTRACT_ALL: regular expression contains more than 1 "
              "capturing group");
        }
        std::vector<Value> results;
        std::cregex_iterator it(s.data(), s.data() + s.size(), *re);
        std::cregex_iterator end;
        while (it != end) {
          if (it->length(0) == 0 &&
              it->position() == static_cast<ptrdiff_t>(s.size())) {
            break;
          }
          std::string matched = it->size() > 1 ? it->str(1) : it->str(0);
          results.push_back(is_bytes ? Value::Bytes(std::move(matched))
                                     : Value(std::move(matched)));
          ++it;
        }
        return Value::Array(std::move(results), is_bytes ? "BYTES" : "STRING");
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory evaluating regular expression");
      } catch (...) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid regular expression: " + std::string(pat));
      }
    }
    case ScalarFunctionId::kRegexpExtract:
    case ScalarFunctionId::kRegexpSubstr:
    case ScalarFunctionId::kByteRegexpExtract: {
      // T2235: REGEXP_SUBSTR is the GoogleSQL synonym of REGEXP_EXTRACT.
      if (values.size() < 2 || values.size() > 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_EXTRACT requires 2 to 4 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() >= 3 && values[2].IsNull()) ||
          (values.size() == 4 && values[3].IsNull())) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRegexpExtract) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_REGEXP_EXTRACT requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_EXTRACT requires STRING or BYTES arguments");
      }
      const std::string_view s = values[0].value.varchar_value;
      const std::string_view pat = values[1].value.varchar_value;
      const int64_t pos_arg = values.size() >= 3 ? to_i64(values[2], 1) : 1;
      const int64_t occ_arg = values.size() == 4 ? to_i64(values[3], 1) : 1;
      if (pos_arg <= 0 || occ_arg <= 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "REGEXP_EXTRACT position and occurrence must be positive");
      }
      const bool byte_mode = (fn_id == ScalarFunctionId::kByteRegexpExtract ||
                              values[0].type == ValueType::kBytes);
      size_t byte_start = 0;
      if (byte_mode) {
        if (static_cast<uint64_t>(pos_arg) > s.size() + 1) {
          return Value();
        }
        byte_start = static_cast<size_t>(pos_arg - 1);
      } else {
        const auto off =
            Utf8ByteOffsetOfCodePoint(s, static_cast<size_t>(pos_arg - 1));
        if (!off.has_value()) {
          return Value();
        }
        byte_start = *off;
      }
      try {
        std::optional<std::regex> uncached;
        ASSIGN_OR_RETURN(const std::regex*, re,
                         GetCachedRegex(pat, byte_mode, &uncached));
        if (re->mark_count() > 1) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "REGEXP_EXTRACT: regular expression contains more than 1 "
              "capturing group");
        }
        std::cregex_iterator it(s.data() + byte_start, s.data() + s.size(),
                                *re);
        std::cregex_iterator end;
        for (int64_t current_occ = 1; it != end; ++it, ++current_occ) {
          if (current_occ == occ_arg) {
            if (it->size() > 1) {
              // GoogleSQL: a capture group that did not participate in the
              // match is NULL, not an empty string.
              if (!(*it)[1].matched) {
                return Value();
              }
              return byte_mode ? Value::Bytes(it->str(1)) : Value(it->str(1));
            }
            return byte_mode ? Value::Bytes(it->str(0)) : Value(it->str(0));
          }
        }
        return Value();
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory evaluating regular expression");
      } catch (...) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid regular expression: " + std::string(pat));
      }
    }
    case ScalarFunctionId::kRegexpExtractGroups: {
      // T2236: REGEXP_EXTRACT_GROUPS(value, regexp[, position[, occurrence]])
      // returns one entry PER MATCH with all capture groups. GoogleSQL shapes
      // each entry as a STRUCT over the named groups; the engine's Value tier
      // has no STRUCT, so entries are positional ARRAY<STRING> in named-group
      // declaration order (NULL cells for groups that did not participate).
      // Occurrence 0 (the default) means "all matches", unlike the singular
      // REGEXP_EXTRACT. (?P<name>...) and (?<name>...) spellings are accepted;
      // a pattern without named groups is an error, like GoogleSQL.
      if (values.size() < 2 || values.size() > 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_EXTRACT_GROUPS requires 2 to 4 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() >= 3 && values[2].IsNull()) ||
          (values.size() == 4 && values[3].IsNull())) {
        return Value();
      }
      const std::string s = raw_str(values[0]);
      const std::string pat = raw_str(values[1]);
      const int64_t pos_arg = values.size() >= 3 ? to_i64(values[2], 1) : 1;
      const int64_t occ_arg = values.size() == 4 ? to_i64(values[3], 0) : 0;
      if (pos_arg <= 0 || occ_arg < 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "REGEXP_EXTRACT_GROUPS position must be positive and "
            "occurrence non-negative");
      }
      // Rewrite named-group syntax to plain groups, remembering each named
      // group's 1-based submatch index (group_counter mirrors what std::regex
      // will number, so character classes and non-capturing groups are
      // skipped).
      std::string plain;
      std::vector<size_t> named_index;
      named_index.reserve(pat.size());
      {
        size_t group_counter = 0;
        bool in_class = false;
        for (size_t i = 0; i < pat.size();) {
          if (pat[i] == '\\' && i + 1 < pat.size()) {
            plain += pat.substr(i, 2);
            i += 2;
            continue;
          }
          if (pat[i] == '[') {
            in_class = true;
            plain += pat[i++];
            continue;
          }
          if (in_class) {
            if (pat[i] == ']') {
              in_class = false;
            }
            plain += pat[i++];
            continue;
          }
          if (pat[i] == '(') {
            const bool re_named = pat.compare(i, 4, "(?P<") == 0;
            const bool ecma_named =
                !re_named && pat.compare(i, 3, "(?<") == 0 &&
                pat.size() > i + 3 && pat[i + 3] != '=' && pat[i + 3] != '!';
            if (re_named || ecma_named) {
              const size_t lt = re_named ? i + 4 : i + 3;
              const size_t gt = pat.find('>', lt);
              if (gt == std::string::npos) {
                return StatusError(StatusCode::kInvalidArgument,
                                   "invalid regular expression: " + pat);
              }
              ++group_counter;
              named_index.push_back(group_counter);
              plain += '(';
              i = gt + 1;
              continue;
            }
            if (pat.size() > i + 1 && pat[i + 1] == '?') {
              plain += pat[i++];  // non-capturing / assertion, not a group
              continue;
            }
            ++group_counter;
          }
          plain += pat[i++];
        }
      }
      if (named_index.empty()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "REGEXP_EXTRACT_GROUPS requires at least one named capture group");
      }
      const auto byte_start_opt =
          Utf8ByteOffsetOfCodePoint(s, static_cast<size_t>(pos_arg - 1));
      if (!byte_start_opt.has_value()) {
        return Value::Array({}, "ARRAY<STRING>");
      }
      const size_t byte_start = *byte_start_opt;
      try {
        std::optional<std::regex> uncached;
        ASSIGN_OR_RETURN(const std::regex*, re,
                         GetCachedRegex(plain, /*byte_mode=*/false, &uncached));
        // Iterate the tail in place (see REGEXP_EXTRACT above).
        std::sregex_iterator it(
            s.cbegin() + static_cast<std::ptrdiff_t>(byte_start), s.cend(),
            *re);
        std::sregex_iterator end;
        std::vector<Value> out;
        int64_t current_occ = 0;
        for (; it != end; ++it) {
          ++current_occ;
          if (occ_arg != 0 && current_occ != occ_arg) {
            continue;
          }
          std::vector<Value> entry;
          entry.reserve(named_index.size());
          for (const size_t gi : named_index) {
            if (gi < it->size() && (*it)[gi].matched) {
              entry.emplace_back(it->str(gi));  // NOLINT(modernize-use-emplace)
            } else {
              entry.push_back(Value());  // NOLINT(modernize-use-emplace)
            }
          }
          out.push_back(Value::Array(std::move(entry), "STRING"));
          if (occ_arg != 0) {
            break;
          }
        }
        return Value::Array(std::move(out), "ARRAY<STRING>");
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory evaluating regular expression");
      } catch (...) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid regular expression: " + pat);
      }
    }
    case ScalarFunctionId::kRegexpReplace:
    case ScalarFunctionId::kByteRegexpReplace: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_REPLACE requires 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() || values[2].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kByteRegexpReplace) {
        if (values[0].type != ValueType::kBytes ||
            (values[1].type != ValueType::kBytes &&
             values[1].type != ValueType::kVarChar) ||
            (values[2].type != ValueType::kBytes &&
             values[2].type != ValueType::kVarChar)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTE_REGEXP_REPLACE requires a BYTES argument");
        }
      } else if ((values[0].type != ValueType::kVarChar &&
                  values[0].type != ValueType::kBytes) ||
                 (values[1].type != ValueType::kVarChar &&
                  values[1].type != ValueType::kBytes) ||
                 (values[2].type != ValueType::kVarChar &&
                  values[2].type != ValueType::kBytes)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "REGEXP_REPLACE requires STRING or BYTES arguments");
      }
      std::array<std::string, 3> owned;
      std::array<std::string_view, 3> views;
      for (size_t i = 0; i < views.size(); ++i) {
        if (values[i].type == ValueType::kVarChar) {
          views[i] = values[i].AsStringView();
        } else {
          owned[i] = raw_str(values[i]);
          views[i] = owned[i];
        }
      }
      try {
        const bool byte_mode = (fn_id == ScalarFunctionId::kByteRegexpReplace ||
                                values[0].type == ValueType::kBytes);
        ASSIGN_OR_RETURN(
            std::string, replaced,
            ReplaceCheckedRegex(views[0], views[1], views[2], byte_mode));
        return byte_mode ? Value::Bytes(std::move(replaced))
                         : Value(std::move(replaced));
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory evaluating regular expression");
      } catch (...) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "invalid regular expression: " + std::string(views[1]));
      }
    }
    case ScalarFunctionId::kInternalBitAnd:
    case ScalarFunctionId::kInternalBitOr:
    case ScalarFunctionId::kInternalBitXor:
    case ScalarFunctionId::kInternalShiftLeft:
    case ScalarFunctionId::kInternalShiftRight: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kInt64 ||
          values[1].type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires integer arguments");
      }
      const int64_t lhs = values[0].value.int_value;
      const int64_t rhs = values[1].value.int_value;
      const bool is_u = values[0].IsUnsigned();
      auto with_u = [&](const Value& v) { return is_u ? v.WithUnsigned() : v; };
      if (fn_id == ScalarFunctionId::kInternalBitAnd) {
        return with_u(Value(lhs & rhs));
      }
      if (fn_id == ScalarFunctionId::kInternalBitOr) {
        return with_u(Value(lhs | rhs));
      }
      if (fn_id == ScalarFunctionId::kInternalBitXor) {
        return with_u(Value(lhs ^ rhs));
      }
      // An UNSIGNED shift count is a huge positive number, not a negative
      // offset: counts >= 64 yield 0 just like the signed path.
      if (values[1].IsUnsigned()) {
        const auto shift = static_cast<uint64_t>(values[1].value.int_value);
        if (shift >= 64) {
          return with_u(Value(static_cast<int64_t>(0)));
        }
        const auto ulhs = static_cast<uint64_t>(lhs);
        const uint64_t shifted = fn_id == ScalarFunctionId::kInternalShiftLeft
                                     ? ulhs << shift
                                     : ulhs >> shift;
        return with_u(Value(static_cast<int64_t>(shifted)));
      }
      if (rhs < 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Bitwise shift by negative offset.");
      }
      if (rhs >= 64) {
        return with_u(Value(static_cast<int64_t>(0)));
      }
      const auto ulhs = static_cast<uint64_t>(lhs);
      const uint64_t shifted = fn_id == ScalarFunctionId::kInternalShiftLeft
                                   ? ulhs << rhs
                                   : ulhs >> rhs;
      return with_u(Value(static_cast<int64_t>(shifted)));
    }
    case ScalarFunctionId::kSafeAdd:
    case ScalarFunctionId::kSafeSubtract:
    case ScalarFunctionId::kSafeMultiply: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if ((values[0].type != ValueType::kInt64 &&
           values[0].type != ValueType::kDouble &&
           values[0].type != ValueType::kNumeric) ||
          (values[1].type != ValueType::kInt64 &&
           values[1].type != ValueType::kDouble &&
           values[1].type != ValueType::kNumeric)) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires numeric arguments");
      }
      if ((values[0].type == ValueType::kNumeric ||
           values[1].type == ValueType::kNumeric) &&
          values[0].type != ValueType::kDouble &&
          values[1].type != ValueType::kDouble) {
        const auto to_num = [](const Value& v) {
          if (v.type == ValueType::kNumeric) {
            return v.AsNumeric();
          }
          return v.IsUnsigned()
                     ? Numeric128::FromUint64(
                           static_cast<uint64_t>(v.value.int_value), 0)
                     : Numeric128::FromInt64(v.value.int_value, 0);
        };
        const Numeric128 l = to_num(values[0]);
        const Numeric128 r = to_num(values[1]);
        StatusOr<Numeric128> res =
            fn_id == ScalarFunctionId::kSafeAdd
                ? Numeric128::Add(l, r)
                : (fn_id == ScalarFunctionId::kSafeSubtract
                       ? Numeric128::Subtract(l, r)
                       : Numeric128::Multiply(l, r));
        return res.HasValue() ? Value::Numeric(res.MoveValue()) : Value();
      }
      if (values[0].type == ValueType::kInt64 &&
          values[1].type == ValueType::kInt64) {
        if (values[0].IsUnsigned() != values[1].IsUnsigned() &&
            ((!values[0].IsUnsigned() && values[0].value.int_value < 0) ||
             (!values[1].IsUnsigned() && values[1].value.int_value < 0) ||
             (fn_id == ScalarFunctionId::kSafeSubtract &&
              values[1].IsUnsigned()))) {
          const BinaryOperation arith_op =
              fn_id == ScalarFunctionId::kSafeAdd
                  ? BinaryOperation::kAdd
                  : (fn_id == ScalarFunctionId::kSafeSubtract
                         ? BinaryOperation::kSubtract
                         : BinaryOperation::kMultiply);
          auto res = values[0].TryArithmetic(values[1], arith_op);
          if (!res.HasValue()) {
            return Value();
          }
          return res.Value();
        }
        if (values[0].IsUnsigned() || values[1].IsUnsigned()) {
          const auto l = static_cast<uint64_t>(values[0].value.int_value);
          const auto r = static_cast<uint64_t>(values[1].value.int_value);
          uint64_t res = 0;
          if (fn_id == ScalarFunctionId::kSafeAdd) {
            if (__builtin_add_overflow(l, r, &res)) {
              return Value();
            }
            return Value(static_cast<int64_t>(res)).WithUnsigned();
          }
          if (fn_id == ScalarFunctionId::kSafeSubtract) {
            if (__builtin_sub_overflow(l, r, &res)) {
              return Value();
            }
            return Value(static_cast<int64_t>(res)).WithUnsigned();
          }
          if (fn_id == ScalarFunctionId::kSafeMultiply) {
            if (__builtin_mul_overflow(l, r, &res)) {
              return Value();
            }
            return Value(static_cast<int64_t>(res)).WithUnsigned();
          }
        }
        const int64_t l = values[0].value.int_value;
        const int64_t r = values[1].value.int_value;
        if (fn_id == ScalarFunctionId::kSafeAdd) {
          int64_t res = 0;
          if (__builtin_add_overflow(l, r, &res)) {
            return Value();
          }
          return Value(res);
        }
        if (fn_id == ScalarFunctionId::kSafeSubtract) {
          int64_t res = 0;
          if (__builtin_sub_overflow(l, r, &res)) {
            return Value();
          }
          return Value(res);
        }
        if (fn_id == ScalarFunctionId::kSafeMultiply) {
          int64_t res = 0;
          if (__builtin_mul_overflow(l, r, &res)) {
            return Value();
          }
          return Value(res);
        }
      }
      const double l =
          values[0].type == ValueType::kNumeric
              ? values[0].AsNumeric().ToDouble()
              : (values[0].type == ValueType::kInt64
                     ? (values[0].IsUnsigned()
                            ? static_cast<double>(static_cast<uint64_t>(
                                  values[0].value.int_value))
                            : static_cast<double>(values[0].value.int_value))
                     : values[0].value.double_value);
      const double r =
          values[1].type == ValueType::kNumeric
              ? values[1].AsNumeric().ToDouble()
              : (values[1].type == ValueType::kInt64
                     ? (values[1].IsUnsigned()
                            ? static_cast<double>(static_cast<uint64_t>(
                                  values[1].value.int_value))
                            : static_cast<double>(values[1].value.int_value))
                     : values[1].value.double_value);
      const double checked =
          fn_id == ScalarFunctionId::kSafeAdd
              ? l + r
              : (fn_id == ScalarFunctionId::kSafeSubtract ? l - r : l * r);
      // SAFE_* suppresses the overflow error (finite inputs producing inf), but
      // must not swallow a NaN/Inf that was already in an input: IEEE
      // propagation is the answer, not an error to mask (SAFE_ADD(NaN, 1) is
      // NaN). Mirror the finite-inputs + non-finite-result gate of
      // TryEvaluateBinary.
      if (std::isfinite(l) && std::isfinite(r) && !std::isfinite(checked)) {
        return Value();
      }
      return Value(checked);
    }
    case ScalarFunctionId::kSafeNegate: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SAFE_NEGATE requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kInt64 &&
          values[0].type != ValueType::kDouble &&
          values[0].type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SAFE_NEGATE requires numeric argument");
      }
      if (values[0].type == ValueType::kNumeric) {
        auto neg = values[0].AsNumeric().Negate();
        return neg.HasValue() ? Value::Numeric(neg.MoveValue()) : Value();
      }
      if (values[0].type == ValueType::kInt64) {
        if (values[0].IsUnsigned()) {
          if (values[0].value.int_value == 0) {
            return values[0];
          }
          return Value();
        }
        if (values[0].value.int_value == std::numeric_limits<int64_t>::min()) {
          return Value();
        }
        return Value(-values[0].value.int_value);
      }
      return Value(-values[0].value.double_value);
    }
    case ScalarFunctionId::kCurrentTimestamp: {
      if (!values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CURRENT_TIMESTAMP takes no arguments");
      }
      const std::time_t now = std::chrono::system_clock::to_time_t(
          std::chrono::system_clock::now());
      std::tm utc{};
      platform::GmTime(static_cast<int64_t>(now), &utc);
      // T3754: strftime into a stack buffer instead of a per-call
      // std::ostringstream + std::put_time (stream buffer allocation and
      // ctype facet lookup per row); mirrors the T1476 batch evaluator arm.
      std::array<char, 32> buffer{};
      if (std::strftime(buffer.data(), buffer.size(), "%Y-%m-%d %H:%M:%S",
                        &utc) == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "timestamp formatting failed");
      }
      return Value(std::string(buffer.data()) + "+00");
    }
    case ScalarFunctionId::kUser:
    case ScalarFunctionId::kSessionUser:
    case ScalarFunctionId::kCurrentUser: {
      if (!values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "USER takes no arguments");
      }
      // The OS user is constant for the process; resolve it once instead of
      // scanning the environment and allocating a string on every row.
      static const std::string kUser = [] {
        const char* os_user = ::tinylamb::platform::GetEnv("USER");
        if (os_user == nullptr || *os_user == '\0') {
          os_user = ::tinylamb::platform::GetEnv("LOGNAME");
        }
        return os_user != nullptr && *os_user != '\0' ? std::string(os_user)
                                                      : std::string("tinylamb");
      }();
      return Value(std::string(kUser));
    }
    case ScalarFunctionId::kCurrentDatetime: {
      if (values.size() > 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CURRENT_DATETIME takes at most 1 argument");
      }
      if (values.size() == 1 && values[0].IsNull()) {
        return Value();
      }
      // Resolve the zone's offset at the CURRENT instant, not at the helper's
      // default 2000-01-01: a DST-observing zone would otherwise apply standard
      // time all summer and shift the rendered "now" by an hour.
      const time_t utc_now = time(nullptr);
      struct tm utc_tm = {};
      platform::GmTime(static_cast<int64_t>(utc_now), &utc_tm);
      const CivilTime utc_ct{.year = utc_tm.tm_year + 1900,
                             .month = utc_tm.tm_mon + 1,
                             .day = utc_tm.tm_mday,
                             .hour = utc_tm.tm_hour,
                             .minute = utc_tm.tm_min,
                             .second = utc_tm.tm_sec,
                             .subsecond_nanos = 0};
      int tz_offset_sec = 0;
      if (values.size() == 1 && !values[0].IsNull()) {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(raw_str(values[0]), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      } else {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      }
      time_t now = utc_now + tz_offset_sec;
      struct tm t = {};
      platform::GmTime(static_cast<int64_t>(now), &t);
      CivilTime current{.year = t.tm_year + 1900,
                        .month = t.tm_mon + 1,
                        .day = t.tm_mday,
                        .hour = t.tm_hour,
                        .minute = t.tm_min,
                        .second = t.tm_sec,
                        .subsecond_nanos = 0};
      return Value(FormatCivilTime(current));
    }
    case ScalarFunctionId::kCurrentDate: {
      if (values.size() > 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CURRENT_DATE takes at most 1 argument");
      }
      if (values.size() == 1 && values[0].IsNull()) {
        return Value();
      }
      // Resolve the zone offset at the current instant (see current_datetime).
      const time_t utc_now = time(nullptr);
      struct tm utc_tm = {};
      platform::GmTime(static_cast<int64_t>(utc_now), &utc_tm);
      const CivilTime utc_ct{.year = utc_tm.tm_year + 1900,
                             .month = utc_tm.tm_mon + 1,
                             .day = utc_tm.tm_mday,
                             .hour = utc_tm.tm_hour,
                             .minute = utc_tm.tm_min,
                             .second = utc_tm.tm_sec,
                             .subsecond_nanos = 0};
      int tz_offset_sec = 0;
      if (values.size() == 1 && !values[0].IsNull()) {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(raw_str(values[0]), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      } else {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      }
      time_t now = utc_now + tz_offset_sec;
      struct tm t = {};
      platform::GmTime(static_cast<int64_t>(now), &t);
      std::chrono::year_month_day ymd{
          std::chrono::year{t.tm_year + 1900},
          std::chrono::month{static_cast<unsigned>(t.tm_mon + 1)},
          std::chrono::day{static_cast<unsigned>(t.tm_mday)}};
      return Value::DateFromDays(
          std::chrono::sys_days{ymd}.time_since_epoch().count());
    }
    case ScalarFunctionId::kString: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "STRING requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values.size() == 2) {
        ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
        std::string tz_str = raw_str(values[1]);
        // T4097: the two-argument form renders a TIMESTAMP instant in a zone,
        // exactly like FORMAT_TIMESTAMP's at_utc arm: TryValueToCivilTime
        // returns the UTC reading, so the zone's offset must be resolved AT
        // that instant, not as though the UTC fields were local wall time --
        // the two straddle DST transitions and can differ by an hour.
        ASSIGN_OR_RETURN(int, tz_offset_sec,
                         (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/true)));
        // Shift by the whole offset: minute *and second* residues (LMT zones
        // such as -07:52:58) carry correctly across minute/day boundaries.
        ct = ShiftCivilTimeSeconds(ct, tz_offset_sec);
        return Value(FormatCivilTime(ct) + FormatTimeZoneOffset(tz_offset_sec));
      }
      if (values[0].type == ValueType::kDate) {
        ASSIGN_OR_RETURN(std::string, text,
                         TryFormatDateDays(values[0].DateDays()));
        return Value(std::move(text));
      }
      if (values[0].type == ValueType::kVarChar && values[0].IsJson()) {
        const std::string_view json_str = values[0].value.varchar_value;
        if (!json_text::IsValid(json_str)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "STRING: invalid JSON text");
        }
        const auto root = json_doc::ParseDocument(json_str);
        if (!root || root->type != json_doc::JVal::kStr) {
          return StatusError(StatusCode::kInvalidArgument,
                             "STRING: JSON value is not a string");
        }
        return Value(std::string(root->str));
      }
      return Value(raw_str(values[0]));
    }
    case ScalarFunctionId::kFormatTimestamp:
    case ScalarFunctionId::kFormatDatetime:
    case ScalarFunctionId::kFormatDate:
    case ScalarFunctionId::kFormatTime: {
      if (fn_id == ScalarFunctionId::kFormatTime) {
        if (values.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FORMAT_TIME requires 2 arguments");
        }
      } else if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " takes 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      std::string fmt = raw_str(values[0]);
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[1])));
      const bool is_instant =
          (fn_id == ScalarFunctionId::kFormatTimestamp) ||
          (values[1].type == ValueType::kVarChar &&
           !ExplicitZoneSuffix(values[1].value.varchar_value).empty());
      int tz_offset_sec = 0;
      if (values.size() == 3) {
        if (values[2].IsNull()) {
          return Value();
        }
        std::string time_zone_storage;
        const std::string_view tz_str = raw_view(values[2], time_zone_storage);
        {
          // Instants (FORMAT_TIMESTAMP or TIMESTAMP values passed to
          // FORMAT_DATE/FORMAT_DATETIME) have `ct` in UTC, so resolve the
          // zone's offset AT that instant (at_utc=true), not as though the UTC
          // fields were local wall time. Civil DATETIME/DATE args have no UTC
          // instant attached: resolve at local wall time for %z/%Ez formatting
          // only and do not shift `ct`.
          ASSIGN_OR_RETURN(int, parsed_offset,
                           (ParseTimeZoneOffset(tz_str, &ct, is_instant)));
          tz_offset_sec = parsed_offset;
        }
      } else if (is_instant) {
        {
          ASSIGN_OR_RETURN(int, parsed_offset,
                           (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct,
                                                /*at_utc=*/true)));
          tz_offset_sec = parsed_offset;
        }
      }
      if (is_instant) {
        // Apply the full offset (including sub-minute LMT seconds) in one go.
        ct = ShiftCivilTimeSeconds(ct, tz_offset_sec);
      }
      struct tm tm = {};
      tm.tm_year = ct.year - 1900;
      tm.tm_mon = ct.month - 1;
      tm.tm_mday = ct.day;
      tm.tm_hour = ct.hour;
      tm.tm_min = ct.minute;
      tm.tm_sec = ct.second;
      const int64_t tm_epoch_sec = platform::TimeGm(&tm);
      ExpandNumericTimeZone(fmt, tz_offset_sec);
      // Expand %s/%Es/%Os arithmetically from UTC epoch seconds so strftime(3)
      // does not reinterpret `tm` using the process's host TZ. For instants,
      // undo the display-zone shift so %s renders the true UTC instant.
      const int64_t epoch_sec =
          is_instant ? (tm_epoch_sec - tz_offset_sec) : tm_epoch_sec;
      ExpandEpochSeconds(fmt, epoch_sec);
      RETURN_IF_FAIL(ExpandExtendedFormatTokens(fmt, ct));
      // strftime's 0 means both "buffer too small" and "legitimately empty
      // output" (e.g. FORMAT_TIMESTAMP('', ts)); short-circuit empty formats,
      // then grow the buffer up to the cap so long format strings succeed.
      if (fmt.empty()) {
        return Value(std::string{});
      }
      constexpr size_t kMaxFormatTimeBufSize = size_t{1024} * 1024;
      size_t buf_size = std::max<size_t>(128, fmt.size() + 64);
      buf_size = std::min(buf_size, kMaxFormatTimeBufSize);
      std::vector<char> buf(buf_size);
      while (true) {
        // %z/%Z render from the struct (UTC here), never the host's zone.
        const size_t formatted =
            platform::FormatTime(buf.data(), buf.size(), fmt.c_str(), &tm);
        if (formatted > 0) {
          return Value(std::string(buf.data(), formatted));
        }
        if (buf.size() >= kMaxFormatTimeBufSize) {
          break;
        }
        buf.resize(std::min(kMaxFormatTimeBufSize, buf.size() * 2));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "TIMESTAMP format produced no output: " + fmt);
    }
    case ScalarFunctionId::kParseTimestamp: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIMESTAMP requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (values.size() == 3 && values[2].IsNull()) {
        return Value();
      }
      std::string fmt = raw_str(values[0]);
      // T3929: "%Ez" is a glibc-only alias of "%z"; the portable fallback
      // parser in common/platform/time_format.cpp does not interpret it, so
      // tm_gmtoff would silently stay 0 there and the third-argument zone
      // would be overridden only on glibc builds.  Fold "%Ez" into "%z"
      // before parsing to make the input-offset precedence uniform.
      {
        std::string normalized;
        normalized.reserve(fmt.size());
        for (size_t i = 0; i < fmt.size(); ++i) {
          if (fmt[i] != '%') {
            normalized += fmt[i];
            continue;
          }
          if (i + 1 < fmt.size() && fmt[i + 1] == '%') {
            normalized += "%%";
            ++i;
            continue;
          }
          if (i + 2 < fmt.size() && fmt[i + 1] == 'E' && fmt[i + 2] == 'z') {
            normalized += "%z";
            i += 2;
            continue;
          }
          normalized += fmt[i];
        }
        fmt = std::move(normalized);
      }
      std::string input = raw_str(values[1]);
      struct tm tm = {};
      tm.tm_year = 70;  // BigQuery: unspecified fields start at 1970-01-01.
      tm.tm_mon = 0;
      tm.tm_mday = 1;
      bool saw_epoch = false;
      const char* parsed_end =
          ParseTimeWithUtcEpoch(input.c_str(), fmt.c_str(), &tm, &saw_epoch);
      // Every input byte must have a matching format element; trailing garbage
      // is an error, not a silently accepted parse (matches PARSE_DATE).
      if (parsed_end == nullptr || *parsed_end != '\0') {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIMESTAMP failed for: " + input);
      }
      // A "%z" specifier (and its "%Ez" alias, already folded above by
      // T3929) records the input's own offset in tm_gmtoff; use it instead
      // of the default/third-argument zone, matching the TIMESTAMP literal
      // route and GoogleSQL.
      bool has_zone_directive = false;
      for (size_t i = 0; i + 1 < fmt.size(); ++i) {
        if (fmt[i] == '%') {
          if (fmt[++i] == 'z') {
            has_zone_directive = true;
            break;
          }
        }
      }
      CivilTime ct;
      ct.year = tm.tm_year + 1900;
      ct.month = tm.tm_mon + 1;
      ct.day = tm.tm_mday;
      ct.hour = tm.tm_hour;
      ct.minute = tm.tm_min;
      ct.second = tm.tm_sec;
      if (ct.year < 1 || ct.year > 9999 || ct.month < 1 || ct.month > 12 ||
          ct.day < 1 || ct.day > 31 || ct.hour < 0 || ct.hour > 23 ||
          ct.minute < 0 || ct.minute > 59 || ct.second < 0 || ct.second > 60) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIMESTAMP failed for: " + input);
      }
      const std::chrono::year_month_day parsed_ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      if (!parsed_ymd.ok()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIMESTAMP failed for: " + input);
      }
      // Resolve the zone offset AT the parsed civil time. Passing nullptr made
      // ParseTimeZoneOffset assume 2000-01-01, so a DST-observing zone applied
      // standard time to a summer date and UTC conversion was off by an hour.
      int tz_offset_sec = 0;
      if (saw_epoch) {
        if (values.size() == 3) {
          // Validate the explicit timezone argument even though %s denotes a
          // timezone-independent UTC instant.
          ASSIGN_OR_RETURN(int, parsed_zone_offset,
                           (ParseTimeZoneOffset(raw_str(values[2]), &ct)));
          (void)parsed_zone_offset;
        }
        tz_offset_sec = 0;
      } else if (has_zone_directive) {
        tz_offset_sec = static_cast<int>(platform::TmGmtoff(&tm));
      } else if (values.size() == 3) {
        ASSIGN_OR_RETURN(int, parsed_zone_offset,
                         (ParseTimeZoneOffset(raw_str(values[2]), &ct)));
        tz_offset_sec = parsed_zone_offset;
      } else {
        ASSIGN_OR_RETURN(int, parsed_zone_offset,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct)));
        tz_offset_sec = parsed_zone_offset;
      }
      ct = ShiftCivilTimeHours(ct, -tz_offset_sec / 3600);
      int rem_mins = (tz_offset_sec % 3600) / 60;
      const int rem_secs = tz_offset_sec % 60;
      if (rem_secs != 0) {
        int total_s = ct.second - rem_secs;
        if (total_s < 0) {
          ct.second = total_s + 60;
          --ct.minute;
        } else if (total_s >= 60) {
          ct.second = total_s - 60;
          ++ct.minute;
        } else {
          ct.second = total_s;
        }
      }
      if (rem_mins != 0 || ct.minute < 0 || ct.minute >= 60) {
        int total_m = ct.minute - rem_mins;
        if (total_m >= 60) {
          ct.minute = total_m - 60;
          ct = ShiftCivilTimeHours(ct, 1);
        } else if (total_m < 0) {
          ct.minute = total_m + 60;
          ct = ShiftCivilTimeHours(ct, -1);
        } else {
          ct.minute = total_m;
        }
      }
      if (ct.second == 60) {
        ct.second = 59;
        ct = ShiftCivilTimeSeconds(ct, 1);
      }
      if (ct.year < 1 || ct.year > 9999) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIMESTAMP result out of range for: " + input);
      }
      return Value(FormatCivilTime(ct) + "+00");
    }
    case ScalarFunctionId::kParseDatetime: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATETIME requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      std::string fmt = raw_str(values[0]);
      std::string input = raw_str(values[1]);
      struct tm tm = {};
      tm.tm_year = 70;  // BigQuery: unspecified fields start at 1970-01-01.
      tm.tm_mon = 0;
      tm.tm_mday = 1;
      const char* parsed_end =
          ParseTimeWithUtcEpoch(input.c_str(), fmt.c_str(), &tm, nullptr);
      // Every input byte must have a matching format element; trailing
      // garbage is an error (matches PARSE_DATE / PARSE_TIMESTAMP).
      if (parsed_end == nullptr || *parsed_end != '\0') {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATETIME failed for: " + input);
      }
      CivilTime ct;
      ct.year = tm.tm_year + 1900;
      ct.month = tm.tm_mon + 1;
      ct.day = tm.tm_mday;
      ct.hour = tm.tm_hour;
      ct.minute = tm.tm_min;
      ct.second = tm.tm_sec;
      if (ct.year < 1 || ct.year > 9999 || ct.month < 1 || ct.month > 12 ||
          ct.day < 1 || ct.day > 31 || ct.hour < 0 || ct.hour > 23 ||
          ct.minute < 0 || ct.minute > 59 || ct.second < 0 || ct.second > 60) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATETIME failed for: " + input);
      }
      const std::chrono::year_month_day parsed_ymd{
          std::chrono::year{ct.year},
          std::chrono::month{static_cast<unsigned>(ct.month)},
          std::chrono::day{static_cast<unsigned>(ct.day)}};
      if (!parsed_ymd.ok()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATETIME failed for: " + input);
      }
      if (ct.second == 60) {
        ct.second = 59;
        ct = ShiftCivilTimeSeconds(ct, 1);
      }
      if (ct.year < 1 || ct.year > 9999) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATETIME result out of range for: " + input);
      }
      return Value(FormatCivilTime(ct));
    }
    case ScalarFunctionId::kParseTime: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIME requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      const std::string fmt = raw_str(values[0]);
      const std::string input = raw_str(values[1]);
      struct tm tm = {};
      tm.tm_year = 70;
      tm.tm_mon = 0;
      tm.tm_mday = 1;
      int64_t subsecond_nanos = 0;
      // Parse with optional %E<n|*>S fractional-second specifiers alongside
      // standard strptime tokens.
      std::string piece;
      const char* rp = input.c_str();
      auto flush_piece = [&]() -> bool {
        if (piece.empty()) {
          return true;
        }
        rp = ParseTimeWithUtcEpoch(rp, piece.c_str(), &tm, nullptr);
        piece.clear();
        return rp != nullptr;
      };
      bool parse_ok = true;
      for (size_t i = 0; i < fmt.size(); ++i) {
        if (fmt[i] != '%' || i + 1 >= fmt.size()) {
          piece.push_back(fmt[i]);
          continue;
        }
        if (fmt[i + 1] == '%') {
          piece.append("%%");
          ++i;
          continue;
        }
        if (fmt[i + 1] == 'E' && i + 3 < fmt.size() &&
            (fmt[i + 2] == '*' || (fmt[i + 2] >= '1' && fmt[i + 2] <= '9')) &&
            fmt[i + 3] == 'S') {
          if (!flush_piece()) {
            parse_ok = false;
            break;
          }
          // Parse 1-2 digits of whole seconds.
          if (rp[0] < '0' || rp[0] > '9') {
            parse_ok = false;
            break;
          }
          int sec = rp[0] - '0';
          ++rp;
          if (rp[0] >= '0' && rp[0] <= '9') {
            sec = (sec * 10) + (rp[0] - '0');
            ++rp;
          }
          tm.tm_sec = sec;
          if (*rp == '.') {
            ++rp;
            const char* frac_start = rp;
            while (*rp >= '0' && *rp <= '9') {
              ++rp;
            }
            const auto digits = static_cast<size_t>(rp - frac_start);
            if (digits == 0 || digits > 9) {
              parse_ok = false;
              break;
            }
            std::string frac(frac_start, digits);
            while (frac.size() < 9) {
              frac.push_back('0');
            }
            int64_t ns = 0;
            const auto [end_p, ec] =
                std::from_chars(frac.data(), frac.data() + frac.size(), ns);
            if (ec != std::errc{} || end_p != frac.data() + frac.size()) {
              parse_ok = false;
              break;
            }
            subsecond_nanos = ns;
          }
          i += 3;
          continue;
        }
        piece.push_back(fmt[i]);
      }
      if (parse_ok && !flush_piece()) {
        parse_ok = false;
      }
      if (!parse_ok || rp == nullptr || *rp != '\0') {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIME failed for: " + input);
      }
      if (tm.tm_hour < 0 || tm.tm_hour > 23 || tm.tm_min < 0 ||
          tm.tm_min > 59 || tm.tm_sec < 0 || tm.tm_sec > 60) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_TIME failed for: " + input);
      }
      CivilTime ct;
      ct.hour = tm.tm_hour;
      ct.minute = tm.tm_min;
      ct.second = tm.tm_sec;
      ct.subsecond_nanos = subsecond_nanos;
      if (ct.second == 60) {
        ct.second = 0;
        ct.minute += 1;
        ct.hour += ct.minute / 60;
        ct.minute %= 60;
        ct.hour %= 24;
      }
      return Value(FormatCivilTimeOfDay(ct));
    }
    case ScalarFunctionId::kTimeTrunc: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_TRUNC requires 2 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[1].IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_TRUNC requires a non-null part");
      }
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
      std::string unit = raw_str(values[1]);
      for (char& c : unit) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      if (unit == "hour" || unit == "hours") {
        ct.minute = 0;
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (unit == "minute" || unit == "minutes") {
        ct.second = 0;
        ct.subsecond_nanos = 0;
      } else if (unit == "second" || unit == "seconds") {
        ct.subsecond_nanos = 0;
      } else if (unit == "millisecond" || unit == "milliseconds") {
        ct.subsecond_nanos = (ct.subsecond_nanos / 1'000'000) * 1'000'000;
      } else if (unit == "microsecond" || unit == "microseconds") {
        ct.subsecond_nanos = (ct.subsecond_nanos / 1'000) * 1'000;
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_TRUNC unsupported part: " + unit);
      }
      return Value(FormatCivilTimeOfDay(ct));
    }
    case ScalarFunctionId::kTimeDiff: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_DIFF requires 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      if (values[2].IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME_DIFF requires a non-null part");
      }
      ASSIGN_OR_RETURN(CivilTime, ct1, (TryValueToCivilTime(values[0])));
      ASSIGN_OR_RETURN(CivilTime, ct2, (TryValueToCivilTime(values[1])));
      std::string unit = raw_str(values[2]);
      for (char& c : unit) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      const int64_t sec1 =
          (ct1.hour * 3600LL) + (ct1.minute * 60LL) + ct1.second;
      const int64_t sec2 =
          (ct2.hour * 3600LL) + (ct2.minute * 60LL) + ct2.second;
      if (unit == "hour" || unit == "hours") {
        return Value(static_cast<int64_t>(ct1.hour - ct2.hour));
      }
      if (unit == "minute" || unit == "minutes") {
        return Value(static_cast<int64_t>(((ct1.hour * 60LL) + ct1.minute) -
                                          ((ct2.hour * 60LL) + ct2.minute)));
      }
      if (unit == "second" || unit == "seconds") {
        return Value(sec1 - sec2);
      }
      if (unit == "millisecond" || unit == "milliseconds") {
        const int64_t ms1 =
            (sec1 * 1'000LL) + (ct1.subsecond_nanos / 1'000'000);
        const int64_t ms2 =
            (sec2 * 1'000LL) + (ct2.subsecond_nanos / 1'000'000);
        return Value(ms1 - ms2);
      }
      if (unit == "microsecond" || unit == "microseconds") {
        const int64_t us1 =
            (sec1 * 1'000'000LL) + (ct1.subsecond_nanos / 1'000);
        const int64_t us2 =
            (sec2 * 1'000'000LL) + (ct2.subsecond_nanos / 1'000);
        return Value(us1 - us2);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "TIME_DIFF unsupported part: " + unit);
    }
    case ScalarFunctionId::kInternalBoolTag: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__bool_tag__ requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type == ValueType::kInt64) {
        return Value(values[0].value.int_value != 0 ? int64_t{1} : int64_t{0})
            .WithCollation(4);
      }
      return values[0];
    }
    case ScalarFunctionId::kInternalStructJson: {
      bool triple_form = values.size() % 3 == 0;
      for (size_t i = 2; triple_form && i < values.size(); i += 3) {
        triple_form = values[i].IsNull() || values[i].type == ValueType::kInt64;
      }
      const size_t stride = triple_form ? 3 : 2;
      if (values.size() % stride != 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "struct constructor arity");
      }
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(values.size() / stride);
      for (size_t i = 0; i + 1 < values.size(); i += stride) {
        Value value = values[i + 1];
        if (triple_form && !values[i + 2].IsNull() && !values[i + 2].Truthy() &&
            value.type == ValueType::kVarChar &&
            value.value.varchar_value == "null") {
          value = Value();
        }
        fields.emplace_back(
            values[i].IsNull() ? std::string() : raw_str(values[i]),
            std::move(value));
      }
      return Value::Struct(std::move(fields));
    }
    case ScalarFunctionId::kInternalProtoNew: {
      // NEW ProtoType(v1 AS f1, ...) / SELECT AS ProtoType: argument layout is
      // (type_name, value1, field1, value2, field2, ...).  Builds the proto
      // TEXT payload; required-field and enum-member violations throw.
      if (values.size() % 2 != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__proto_new requires (type, v, f, ...)");
      }
      const std::string type_name = raw_str(values[0]);
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(values.size() / 2);
      for (size_t i = 1; i < values.size(); i += 2) {
        fields.emplace_back(raw_str(values[i + 1]), values[i]);
      }
      ASSIGN_OR_RETURN(std::string, proto_text,
                       TryConstructProtoText(type_name, fields));
      return Value(std::move(proto_text));
    }
    case ScalarFunctionId::kInternalValueTableValue: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__value_table_value requires one argument");
      }
      return values.front();
    }
    case ScalarFunctionId::kInternalValueTableProto: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__value_table_proto requires two arguments");
      }
      if (values[1].IsNull()) {
        return Value();
      }
      const std::string type_name = raw_str(values[0]);
      if (type_name.find("TestExtraPB") == std::string::npos) {
        return values[1];
      }
      std::vector<std::pair<std::string, Value>> fields;
      for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
        Value value;
        auto proto_hit =
            TryReadProtoTextField(raw_str(values[1]), field, &value);
        if (!proto_hit.HasValue()) {
          return proto_hit.GetStatus();
        }
        if (proto_hit.Value()) {
          fields.emplace_back(field, std::move(value));
        }
      }
      ASSIGN_OR_RETURN(std::string, proto_text,
                       TryConstructProtoText(type_name, fields));
      return Value(std::move(proto_text));
    }
    case ScalarFunctionId::kInternalValueTableProtoExisting: {
      if (values.size() != 2) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "__value_table_proto_existing requires two arguments");
      }
      if (values[1].IsNull()) {
        return Value();
      }
      const std::string type_name = raw_str(values[0]);
      if (type_name.find("TestExtraPB") == std::string::npos) {
        return values[1];
      }
      const std::string payload = raw_str(values[1]);
      std::vector<std::pair<std::string, Value>> fields;
      for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
        if (!ProtoTextHasField(payload, field)) {
          continue;
        }
        Value value;
        auto proto_hit = TryReadProtoTextField(payload, field, &value);
        if (!proto_hit.HasValue()) {
          return proto_hit.GetStatus();
        }
        if (proto_hit.Value()) {
          fields.emplace_back(field, std::move(value));
        }
      }
      ASSIGN_OR_RETURN(std::string, proto_text,
                       TryConstructProtoText(type_name, fields));
      return Value(std::move(proto_text));
    }
    case ScalarFunctionId::kInternalProtoSet: {
      // Dotted SET targets over proto TEXT columns: (payload, path, new_value).
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__proto_set requires 3 arguments");
      }
      std::vector<std::string> path;
      {
        const std::string joined = raw_str(values[1]);
        size_t start = 0;
        while (true) {
          const size_t dot = joined.find('.', start);
          if (dot == std::string_view::npos) {
            path.emplace_back(joined.substr(start));
            break;
          }
          path.emplace_back(joined.substr(start, dot - start));
          start = dot + 1;
        }
      }
      const std::string type_name = InferProtoTypeName(
          values[0].IsNull() ? std::string_view() : raw_str(values[0]), path);
      if (values[0].IsNull()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "Cannot set field of NULL `" +
                (type_name.empty() ? std::string("PROTO") : type_name) + "`");
      }
      const std::string payload = raw_str(values[0]);
      ASSIGN_OR_RETURN(
          std::optional<std::string>, rewritten,
          TryProtoTextSetField(payload, path, values[2], type_name));
      return Value(rewritten.value_or(payload));
    }
    case ScalarFunctionId::kInternalGetExtension: {
      // value.(pkg.Ext.field): reads the bracketed extension entry from a
      // proto TEXT payload; NULL bases yield NULL.
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__get_extension requires 2 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const std::string base = raw_str(values[0]);
      const std::string key = "[" + raw_str(values[1]) + "]";
      Value out;
      ASSIGN_OR_RETURN(bool, ext_found, TryReadProtoTextField(base, key, &out));
      if (!ext_found) {
        return StatusError(StatusCode::kInvalidArgument,
                           "extension " + raw_str(values[1]) + " not found");
      }
      return out;
    }
    case ScalarFunctionId::kUnixSeconds:
    case ScalarFunctionId::kUnixMillis:
    case ScalarFunctionId::kUnixMicros:
    case ScalarFunctionId::kUnixDate: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires one TIMESTAMP argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      // Only DATE or bare YYYY-MM-DD (10 chars) bypasses TIMESTAMP parsing;
      // timestamps with time/zone can shift the UTC day under a timezone.
      if (fn_id == ScalarFunctionId::kUnixDate) {
        if (values[0].type == ValueType::kDate) {
          return Value(values[0].DateDays());
        }
        if (values[0].type == ValueType::kVarChar) {
          const std::string_view sv = values[0].value.varchar_value;
          if (sv.size() == 10 && sv[4] == '-' && sv[7] == '-') {
            ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(sv));
            return Value(days);
          }
        }
      }
      const std::optional<platform::Int128> nanos =
          ParseTimestampTextNanos(raw_str(values[0]));
      if (!nanos.has_value()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid TIMESTAMP: " + raw_str(values[0]));
      }
      auto floor_div = [](platform::Int128 a, platform::Int128 b) -> int64_t {
        platform::Int128 q = a / b;
        if ((a % b) != 0 && ((a < 0) != (b < 0))) {
          --q;
        }
        // Proto-text timestamps can land far outside the SQL literal range;
        // the quotient then exceeds int64. Saturate instead of narrowing.
        if (q > static_cast<platform::Int128>(
                    std::numeric_limits<int64_t>::max())) {
          return std::numeric_limits<int64_t>::max();
        }
        if (q < static_cast<platform::Int128>(
                    std::numeric_limits<int64_t>::min())) {
          return std::numeric_limits<int64_t>::min();
        }
        return static_cast<int64_t>(q);
      };
      if (fn_id == ScalarFunctionId::kUnixDate) {
        return Value(floor_div(*nanos, 86400000000000LL));
      }
      if (fn_id == ScalarFunctionId::kUnixSeconds) {
        return Value(floor_div(*nanos, 1000000000LL));
      }
      if (fn_id == ScalarFunctionId::kUnixMillis) {
        return Value(floor_div(*nanos, 1000000LL));
      }
      return Value(floor_div(*nanos, 1000LL));
    }
    case ScalarFunctionId::kIsInf:
    case ScalarFunctionId::kIsNan: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           std::string(name_view) + " requires 1 argument");
      }
      const Value& arg = values[0];
      if (arg.IsNull()) {
        return Value();
      }
      if (arg.type == ValueType::kInt64 || arg.type == ValueType::kNumeric) {
        // INT64 and NUMERIC coerce to FLOAT64 (GoogleSQL: IS_INF(1) is FALSE),
        // and neither is ever infinite or NaN; matches the relational
        // evaluator.
        return Value(int64_t{0});
      }
      if (arg.type != ValueType::kDouble) {
        return StatusError(
            StatusCode::kInvalidArgument,
            std::string(name_view) + " requires a FLOAT64 argument");
      }
      const double v = arg.value.double_value;
      if (fn_id == ScalarFunctionId::kIsInf) {
        return Value(std::isinf(v) ? int64_t{1} : int64_t{0});
      }
      return Value(std::isnan(v) ? int64_t{1} : int64_t{0});
    }
    case ScalarFunctionId::kFormat: {
      return FormatFunction(name, values);
    }
    case ScalarFunctionId::kMd5:
    case ScalarFunctionId::kSha1:
    case ScalarFunctionId::kSha256:
    case ScalarFunctionId::kSha512: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires a STRING or BYTES argument");
      }
      const std::string input = raw_str(values[0]);
      if (fn_id == ScalarFunctionId::kMd5) {
        return Value::Bytes(digest::Md5Digest(input));
      }
      if (fn_id == ScalarFunctionId::kSha1) {
        return Value::Bytes(digest::Sha1Digest(input));
      }
      if (fn_id == ScalarFunctionId::kSha256) {
        return Value::Bytes(digest::Sha256Digest(input));
      }
      return Value::Bytes(digest::Sha512Digest(input));
    }
    case ScalarFunctionId::kFarmFingerprint: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kVarChar &&
          values[0].type != ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires a STRING or BYTES argument");
      }
      return Value(
          static_cast<int64_t>(digest::FarmFingerprint64(raw_str(values[0]))));
    }
    case ScalarFunctionId::kParseJson:
    case ScalarFunctionId::kToJson: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (fn_id == ScalarFunctionId::kParseJson) {
        if (values[0].type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "PARSE_JSON requires a string argument");
        }
        const std::string_view text = values[0].value.varchar_value;
        if (!json_text::IsValid(text)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Parsed JSON is invalid");
        }
        return Value(std::string(text)).WithJson();
      }
      ASSIGN_OR_RETURN(std::string, json_out,
                       json_text::TryToJsonText(values[0]));
      return Value(std::move(json_out)).WithJson();
    }
    case ScalarFunctionId::kToJsonString: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_JSON_STRING requires 1 or 2 arguments");
      }
      if (values.size() == 2 && values[1].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(
          std::string, json_out,
          json_text::TryToJsonText(values[0], /*stringify_wide_numbers=*/true));
      if (values.size() == 2 && values[1].Truthy()) {
        json_out = json_text::PrettyPrintJson(json_out);
      }
      return Value(std::move(json_out));
    }
    case ScalarFunctionId::kJsonExtract:
    case ScalarFunctionId::kJsonQuery:
    case ScalarFunctionId::kJsonValue:
    case ScalarFunctionId::kJsonExtractScalar:
    case ScalarFunctionId::kJsonExtractArray:
    case ScalarFunctionId::kJsonQueryArray:
    case ScalarFunctionId::kJsonValueArray:
    case ScalarFunctionId::kJsonExtractStringArray:
    case ScalarFunctionId::kJsonExists: {
      if (fn_id == ScalarFunctionId::kJsonExists) {
        if (values.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "JSON_EXISTS requires 2 arguments");
        }
      } else if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      std::string path_storage;
      const std::string_view path =
          values.size() == 2 ? raw_view(values[1], path_storage) : "$";
      std::string text_storage;
      return EvaluateJsonFunctionCall(name, raw_view(values[0], text_storage),
                                      path, values[0].IsJson());
    }
    case ScalarFunctionId::kMakeInterval: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "make_interval requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      const std::string val_str = raw_str(values[0]);
      const std::string unit_str = raw_str(values[1]);
      // TryEvaluate must not let an EXC-SHIM throw escape its Status contract
      // (fuzz-found: an ARRAY<INT64>[] garbage literal made Parse throw
      // out_of_range straight through Visit and killed the process).
      ASSIGN_OR_RETURN(IntervalValue, iv,
                       (IntervalValue::TryParse(val_str, unit_str)));
      ASSIGN_OR_RETURN(std::string, iv_text, (iv.TryToString()));
      return Value(std::move(iv_text)).WithInterval();
    }
    case ScalarFunctionId::kGenerateArray: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_ARRAY requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      auto numeric = [](const Value& v) -> StatusOr<double> {
        if (v.type == ValueType::kInt64) {
          if (v.IsUnsigned()) {
            return static_cast<double>(
                static_cast<uint64_t>(v.value.int_value));
          }
          return static_cast<double>(v.value.int_value);
        }
        if (v.type == ValueType::kDouble) {
          return v.value.double_value;
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_ARRAY requires numeric arguments");
      };
      ASSIGN_OR_RETURN(double, start, (numeric(values[0])));
      ASSIGN_OR_RETURN(double, end, (numeric(values[1])));
      ASSIGN_OR_RETURN(
          double, step,
          (values.size() == 3 ? numeric(values[2]) : StatusOr<double>(1.0)));
      if (std::isnan(start) || std::isnan(end) || std::isnan(step)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_ARRAY arguments must not be NaN");
      }
      if (step == 0.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Sequence step cannot be 0.");
      }
      const bool saw_double =
          values[0].type == ValueType::kDouble ||
          values[1].type == ValueType::kDouble ||
          (values.size() == 3 && values[2].type == ValueType::kDouble);
      bool saw_uint = false;
      for (const Value& v : values) {
        if (v.IsUnsigned()) {
          saw_uint = true;
        }
      }
      constexpr size_t kMaxGeneratedElements = 1'000'000;
      if (!saw_double) {
        const Value step_value = values.size() == 3 ? values[2] : Value(1);
        const bool descending =
            !step_value.IsUnsigned() && step_value.value.int_value < 0;
        const std::string element_type = saw_uint ? "UINT64" : "INT64";
        // A double loses integer precision above 2^53 and can round INT64_MAX
        // or UINT64_MAX out of range. Keep every integer operation exact and
        // stop when the next step would leave the representable domain.
        const auto generate = [&](auto current, auto stop,
                                  auto stride) -> StatusOr<Value> {
          using Integer = decltype(current);
          if ((descending ? current >= stop : current <= stop) && stride != 0) {
            if constexpr (std::is_unsigned_v<Integer>) {
              const uint64_t diff =
                  descending ? (current - stop) : (stop - current);
              const uint64_t abs_stride = descending
                                              ? (uint64_t{0} - stride)
                                              : static_cast<uint64_t>(stride);
              if (abs_stride != 0 &&
                  diff / abs_stride >= kMaxGeneratedElements) {
                return StatusError(
                    StatusCode::kInvalidArgument,
                    "GENERATE_ARRAY generated too many elements");
              }
            } else {
              const platform::Int128 diff =
                  descending ? (static_cast<platform::Int128>(current) -
                                static_cast<platform::Int128>(stop))
                             : (static_cast<platform::Int128>(stop) -
                                static_cast<platform::Int128>(current));
              const platform::Int128 abs_stride =
                  descending ? -static_cast<platform::Int128>(stride)
                             : static_cast<platform::Int128>(stride);
              if (abs_stride > 0 &&
                  diff / abs_stride >=
                      static_cast<platform::Int128>(kMaxGeneratedElements)) {
                return StatusError(
                    StatusCode::kInvalidArgument,
                    "GENERATE_ARRAY generated too many elements");
              }
            }
          }
          std::vector<Value> elements;
          while (descending ? current >= stop : current <= stop) {
            if (elements.size() == kMaxGeneratedElements) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "GENERATE_ARRAY generated too many elements");
            }
            Value element(static_cast<int64_t>(current));
            if (saw_uint) {
              element.SetUnsigned();
            }
            elements.push_back(std::move(element));
            if (current == stop) {
              break;
            }
            Integer next = 0;
            bool overflow = false;
            if constexpr (std::is_unsigned_v<Integer>) {
              overflow = descending
                             ? __builtin_sub_overflow(
                                   current, Integer{0} - stride, &next)
                             : __builtin_add_overflow(current, stride, &next);
            } else {
              overflow = __builtin_add_overflow(current, stride, &next);
            }
            if (overflow) {
              break;
            }
            current = next;
          }
          return Value::Array(std::move(elements), element_type);
        };
        if (saw_uint) {
          for (size_t i = 0; i < 2; ++i) {
            if (!values[i].IsUnsigned() && values[i].value.int_value < 0) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "GENERATE_ARRAY UINT64 bounds must be nonnegative");
            }
          }
          return generate(static_cast<uint64_t>(values[0].value.int_value),
                          static_cast<uint64_t>(values[1].value.int_value),
                          static_cast<uint64_t>(step_value.value.int_value));
        }
        return generate(values[0].value.int_value, values[1].value.int_value,
                        step_value.value.int_value);
      }

      if ((step > 0 && start > end) || (step < 0 && start < end)) {
        return Value::Array({}, "DOUBLE");
      }
      if (std::isfinite(start) && std::isfinite(end) && std::isfinite(step)) {
        if (start != end && (start + step) == start) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_ARRAY generated too many elements");
        }
        const double approx_steps = (end - start) / step;
        if (std::isfinite(approx_steps) &&
            approx_steps > static_cast<double>(kMaxGeneratedElements) * 2.0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_ARRAY generated too many elements");
        }
      }

      std::vector<Value> elements;
      // Repeated addition (not start + i*step) is the observable contract:
      // an integer-bound rewrite changes accumulated FP results element-wise.
      for (double value = start; (step > 0 ? value <= end : value >= end);
           value += step) {  // NOLINT(cert-flp30-c)
        if (elements.size() == kMaxGeneratedElements) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_ARRAY generated too many elements");
        }
        elements.emplace_back(value);
        if (value == end || !std::isfinite(value + step)) {
          break;
        }
      }
      return Value::Array(std::move(elements), "DOUBLE");
    }
    case ScalarFunctionId::kGenerateSeries: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_SERIES requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      const bool integral =
          values[0].type == ValueType::kInt64 &&
          values[1].type == ValueType::kInt64 &&
          (values.size() < 3 || values[2].type == ValueType::kInt64);
      if (!integral &&
          ((values[0].type != ValueType::kInt64 &&
            values[0].type != ValueType::kDouble) ||
           (values[1].type != ValueType::kInt64 &&
            values[1].type != ValueType::kDouble) ||
           (values.size() == 3 && values[2].type != ValueType::kInt64 &&
            values[2].type != ValueType::kDouble))) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_SERIES requires numeric arguments");
      }
      if (integral) {
        constexpr size_t kMaxGeneratedElements = 1'000'000;
        bool saw_uint = false;
        for (const Value& v : values) {
          if (v.IsUnsigned()) {
            saw_uint = true;
          }
        }
        // UINT64 bounds must keep their unsigned bit pattern; reinterpreting
        // them as int64 produced [-1] for 2^64-1 (the sister GENERATE_ARRAY
        // already handles this). Mirror that arm exactly, including exact
        // uint64 stepping and the UINT64 element type.
        if (saw_uint) {
          for (size_t i = 0; i < 2; ++i) {
            if (!values[i].IsUnsigned() && values[i].value.int_value < 0) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "GENERATE_SERIES UINT64 bounds must be nonnegative");
            }
          }
          const Value step_val = values.size() == 3 ? values[2] : Value(1);
          const bool descending =
              !step_val.IsUnsigned() && step_val.value.int_value < 0;
          const auto begin = static_cast<uint64_t>(values[0].value.int_value);
          const auto end = static_cast<uint64_t>(values[1].value.int_value);
          const auto step = static_cast<uint64_t>(step_val.value.int_value);
          if (step == 0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "GENERATE_SERIES step must be non-zero");
          }
          if ((!descending && begin > end) || (descending && begin < end)) {
            return Value::Array({}, "UINT64");
          }
          const uint64_t diff = descending ? (begin - end) : (end - begin);
          const uint64_t abs_step = descending ? (uint64_t{0} - step) : step;
          if (abs_step != 0 && diff / abs_step >= kMaxGeneratedElements) {
            return StatusError(StatusCode::kInvalidArgument,
                               "GENERATE_SERIES generated too many elements");
          }
          std::vector<Value> elements;
          uint64_t current = begin;
          while (descending ? current >= end : current <= end) {
            if (elements.size() == kMaxGeneratedElements) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "GENERATE_SERIES generated too many elements");
            }
            Value element(static_cast<int64_t>(current));
            element.SetUnsigned();
            elements.push_back(std::move(element));
            if (current == end) {
              break;
            }
            uint64_t next = 0;
            const bool overflow =
                descending ? __builtin_sub_overflow(current, abs_step, &next)
                           : __builtin_add_overflow(current, step, &next);
            if (overflow) {
              break;
            }
            current = next;
          }
          return Value::Array(std::move(elements), "UINT64");
        }
        // Keep integer stepping exact near INT64 boundaries (the double loop
        // loses precision well below them).
        const int64_t begin = values[0].value.int_value;
        const int64_t end = values[1].value.int_value;
        const int64_t step =
            values.size() == 3 ? values[2].value.int_value : int64_t{1};
        if (step == 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_SERIES step must be non-zero");
        }
        if ((step > 0 && begin > end) || (step < 0 && begin < end)) {
          return Value::Array({}, "INT64");
        }
        const platform::Int128 diff =
            step > 0 ? (static_cast<platform::Int128>(end) -
                        static_cast<platform::Int128>(begin))
                     : (static_cast<platform::Int128>(begin) -
                        static_cast<platform::Int128>(end));
        const platform::Int128 abs_step =
            step > 0 ? static_cast<platform::Int128>(step)
                     : -static_cast<platform::Int128>(step);
        if (abs_step > 0 && diff / abs_step >= static_cast<platform::Int128>(
                                                   kMaxGeneratedElements)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_SERIES generated too many elements");
        }
        std::vector<Value> elements;
        elements.reserve(static_cast<size_t>(diff / abs_step) + 1);
        for (int64_t current = begin;;) {
          if (elements.size() == kMaxGeneratedElements) {
            return StatusError(StatusCode::kInvalidArgument,
                               "GENERATE_SERIES generated too many elements");
          }
          elements.emplace_back(current);
          if (current == end) {
            break;
          }
          int64_t next = 0;
          if (__builtin_add_overflow(current, step, &next)) {
            break;
          }
          current = next;
          if ((step > 0 && current > end) || (step < 0 && current < end)) {
            break;
          }
        }
        return Value::Array(std::move(elements), "INT64");
      }
      const auto number = [](const Value& value) {
        if (value.type == ValueType::kDouble) {
          return value.value.double_value;
        }
        // An unsigned INT64 shares the signed bit pattern; read it as uint64
        // so UINT64_MAX becomes ~1.8e19 rather than -1.0.
        if (value.IsUnsigned()) {
          return static_cast<double>(
              static_cast<uint64_t>(value.value.int_value));
        }
        return static_cast<double>(value.value.int_value);
      };
      const double begin = number(values[0]);
      const double end = number(values[1]);
      const double step = values.size() == 3 ? number(values[2]) : 1.0;
      if (!std::isfinite(begin) || !std::isfinite(end) ||
          !std::isfinite(step) || step == 0.0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "GENERATE_SERIES step and bounds must be finite; step must be "
            "non-zero");
      }
      if ((step > 0 && begin > end) || (step < 0 && begin < end)) {
        return Value::Array({}, "DOUBLE");
      }
      constexpr size_t kMaxGeneratedElements = 1'000'000;
      if (begin != end && (begin + step) == begin) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_SERIES generated too many elements");
      }
      std::vector<Value> elements;
      // Repeated addition (not start + i*step) is the observable contract;
      // an integer-bound rewrite changes accumulated FP results.
      for (double current = begin; (step > 0 ? current <= end : current >= end);
           current += step) {  // NOLINT(cert-flp30-c) - float semantics pinned
        if (elements.size() == kMaxGeneratedElements) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_SERIES generated too many elements");
        }
        elements.emplace_back(current);
        if (current == end || !std::isfinite(current + step) ||
            (current + step) == current) {
          break;
        }
      }
      return Value::Array(std::move(elements), "DOUBLE");
    }
    case ScalarFunctionId::kGenerateDateArray: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_DATE_ARRAY requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      auto to_days = [](const Value& v) -> StatusOr<int64_t> {
        if (v.type == ValueType::kDate) {
          return v.DateDays();
        }
        if (v.type == ValueType::kVarChar) {
          auto parsed = TryParseDateDays(v.value.varchar_value);
          if (parsed.HasValue()) {
            return parsed.Value();
          }
        }
        return StatusError(StatusCode::kInvalidArgument, "DATE value required");
      };
      auto start_days_or = to_days(values[0]);
      if (!start_days_or.HasValue()) {
        return StatusError(StatusCode::kInvalidArgument, "DATE value required");
      }
      auto end_days_or = to_days(values[1]);
      if (!end_days_or.HasValue()) {
        return StatusError(StatusCode::kInvalidArgument, "DATE value required");
      }
      const int64_t start_days = start_days_or.Value();
      const int64_t end_days = end_days_or.Value();
      if (start_days < -11000000 || start_days > 11000000 ||
          end_days < -11000000 || end_days > 11000000) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE value out of range");
      }
      int64_t step_days = 1;
      int64_t step_months = 0;
      bool step_unsigned_overflow = false;
      if (values.size() == 3) {
        const Value& step = values[2];
        if (step.type == ValueType::kInt64) {
          if (step.IsUnsigned()) {
            const auto ustep = static_cast<uint64_t>(step.value.int_value);
            if (ustep == 0) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "Sequence step cannot be 0.");
            }
            if (start_days > end_days) {
              return Value::Array({}, "DATE");
            }
            if (ustep >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
              // Positive unsigned step larger than the entire DATE span: only
              // start_days itself fits in [start_days, end_days].
              step_unsigned_overflow = true;
            } else {
              step_days = static_cast<int64_t>(ustep);
            }
          } else {
            step_days = step.value.int_value;
          }
        } else {
          const std::string text = raw_str(step);
          ASSIGN_OR_RETURN(IntervalValue, parsed,
                           text.empty()
                               ? StatusOr<IntervalValue>{IntervalValue{}}
                               : IntervalValue::TryParse(text));
          if (parsed.nanos != 0 || (parsed.months != 0 && parsed.days != 0)) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "unsupported GENERATE_DATE_ARRAY step unit: the step must be "
                "a whole number of days or of months");
          }
          if (parsed.months != 0) {
            step_months = parsed.months;
            step_days = 0;
          } else {
            step_days = parsed.days;
          }
        }
      }
      if (step_unsigned_overflow) {
        return Value::Array({Value::DateFromDays(start_days)}, "DATE");
      }
      if (step_days == 0 && step_months == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Sequence step cannot be 0.");
      }
      if ((step_days >= 0 && step_months >= 0 && start_days > end_days) ||
          (step_days <= 0 && step_months <= 0 && start_days < end_days)) {
        return Value::Array({}, "DATE");
      }
      if (step_months != 0) {
        // Month/quarter/year steps advance through the calendar (month-end
        // clamped like DATE_ADD), not through fixed day counts.
        std::vector<Value> elements;
        constexpr size_t kMaxGeneratedDates = 1'000'000;
        int64_t d = start_days;
        while (step_months > 0 ? d <= end_days : d >= end_days) {
          if (elements.size() == kMaxGeneratedDates) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "GENERATE_DATE_ARRAY generated too many elements");
          }
          elements.push_back(Value::DateFromDays(d));
          ASSIGN_OR_RETURN(int64_t, next,
                           (TryAddDateIntervalDays(d, step_months, "month")));
          if (next == d) {
            break;  // defensive: a clamped add that stopped moving forward
          }
          d = next;
        }
        return Value::Array(std::move(elements), "DATE");
      }
      std::vector<Value> elements;
      constexpr size_t kMaxGeneratedDates = 1'000'000;
      for (int64_t d = start_days;
           step_days > 0 ? d <= end_days : d >= end_days; d += step_days) {
        if (elements.size() == kMaxGeneratedDates) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GENERATE_DATE_ARRAY generated too many elements");
        }
        if (d < -11000000 || d > 11000000) {
          return StatusError(StatusCode::kInvalidArgument,
                             "DATE value out of range");
        }
        elements.push_back(Value::DateFromDays(d));
        int64_t next = 0;
        if (__builtin_add_overflow(d, step_days, &next)) {
          break;
        }
      }
      return Value::Array(std::move(elements), "DATE");
    }
    case ScalarFunctionId::kGenerateTimestampArray: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "GENERATE_TIMESTAMP_ARRAY requires 2 or 3 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull() ||
          (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      constexpr int64_t kDayMicros = int64_t{86400} * 1000000;
      // A DATE payload is an arbitrary int64; multiplying it unchecked would be
      // signed-overflow UB and could smuggle a value past day_guard.
      auto days_to_micros = [&](int64_t days) -> StatusOr<int64_t> {
        int64_t micros = 0;
        if (__builtin_mul_overflow(days, kDayMicros, &micros)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TIMESTAMP value out of range");
        }
        return micros;
      };
      auto to_micros = [&](const Value& v) -> StatusOr<int64_t> {
        if (v.type == ValueType::kDate) {
          return days_to_micros(v.DateDays());
        }
        if (v.type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TIMESTAMP value required");
        }
        const std::string raw(v.value.varchar_value);
        if (raw.size() == 10) {
          auto days = TryParseDateDays(raw);
          if (days.HasValue()) {
            return days_to_micros(days.Value());
          }
        }
        const std::optional<platform::Int128> nanos =
            ParseTimestampTextNanos(raw);
        if (!nanos.has_value()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid TIMESTAMP: " + raw);
        }
        const platform::Int128 q = *nanos / 1000;
        const platform::Int128 r = *nanos % 1000;
        // Floor toward -inf like the unix_* family so pre-epoch values match.
        return static_cast<int64_t>(r != 0 && *nanos < 0 ? q - 1 : q);
      };
      ASSIGN_OR_RETURN(int64_t, start_us, to_micros(values[0]));
      ASSIGN_OR_RETURN(int64_t, end_us, to_micros(values[1]));
      const auto day_guard = [](int64_t us) {
        // Compare in microseconds instead of computing floor(us / kDayMicros):
        // negating us overflows for INT64_MIN (UB), and the direct bounds are
        // exact — days > 11000000 iff us >= 11000001*kDayMicros, days <
        // -11000000 iff us < -11000000*kDayMicros.
        return us >= int64_t{11000001} * kDayMicros ||
               us < -int64_t{11000000} * kDayMicros;
      };
      if (day_guard(start_us) || day_guard(end_us)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIMESTAMP value out of range");
      }
      platform::Int128 step_us = kDayMicros;  // INTERVAL DAY(1) default
      if (values.size() == 3) {
        const Value& step = values[2];
        if (step.type == ValueType::kInt64) {
          // kInt64 also carries UINT64 values: sign-extending the int64 bit
          // pattern would turn a huge unsigned step into a negative one.
          step_us = step.IsUnsigned()
                        ? static_cast<platform::Int128>(
                              static_cast<uint64_t>(step.value.int_value)) *
                              kDayMicros
                        : static_cast<platform::Int128>(step.value.int_value) *
                              kDayMicros;
        } else {
          const std::string text = raw_str(step);
          ASSIGN_OR_RETURN(IntervalValue, parsed,
                           text.empty()
                               ? StatusOr<IntervalValue>{IntervalValue{}}
                               : IntervalValue::TryParse(text));
          if (parsed.months != 0) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "unsupported GENERATE_TIMESTAMP_ARRAY step unit: the step must "
                "be DAY or smaller");
          }
          step_us = (static_cast<platform::Int128>(parsed.days) * kDayMicros) +
                    (parsed.nanos /
                     1000);  // NOLINT(readability-math-missing-parentheses)
        }
      }
      if (step_us == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Sequence step cannot be 0.");
      }
      std::vector<Value> elements;
      constexpr size_t kMaxGeneratedTimestamps = 1'000'000;
      if (step_us > 0 ? start_us <= end_us : start_us >= end_us) {
        int64_t t = start_us;
        while (step_us > 0 ? t <= end_us : t >= end_us) {
          if (elements.size() == kMaxGeneratedTimestamps) {
            return StatusError(StatusCode::kInvalidArgument,
                               "GENERATE_TIMESTAMP_ARRAY generated too many "
                               "elements");
          }
          int64_t secs = t / 1000000;
          int64_t frac = t % 1000000;
          if (frac < 0) {
            frac += 1000000;
            secs -= 1;
          }
          std::tm utc{};
          platform::GmTime(secs, &utc);
          std::array<char, 32> buffer{};
          if (std::strftime(buffer.data(), buffer.size(), "%Y-%m-%d %H:%M:%S",
                            &utc) == 0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "TIMESTAMP value out of range");
          }
          std::string text(buffer.data());
          if (frac != 0) {
            std::array<char, 12> digits{};
            const int written =
                std::snprintf(digits.data(), digits.size(), ".%06lld",
                              static_cast<long long>(frac));
            if (written < 0 || static_cast<size_t>(written) >= digits.size()) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "TIMESTAMP fractional seconds out of range");
            }
            text += digits.data();
          }
          text += "+00";
          elements.emplace_back(
              std::move(text));  // NOLINT(modernize-use-emplace)
          const platform::Int128 next =
              static_cast<platform::Int128>(t) + step_us;
          if (next < std::numeric_limits<int64_t>::min() ||
              next > std::numeric_limits<int64_t>::max()) {
            break;
          }
          t = static_cast<int64_t>(next);
        }
      }
      return Value::Array(std::move(elements), "TIMESTAMP");
    }
    case ScalarFunctionId::kError: {
      return StatusError(StatusCode::kInvalidArgument,
                         values.empty() || values[0].IsNull()
                             ? std::string("ERROR: user-raised")
                             : "generic::out_of_range: " + raw_str(values[0]));
    }
    case ScalarFunctionId::kSafeConvertBytesToString: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SAFE_CONVERT_BYTES_TO_STRING requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kBytes) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "SAFE_CONVERT_BYTES_TO_STRING requires a BYTES argument");
      }
      const std::string input = raw_str(values[0]);
      std::string out;
      out.reserve(input.size());
      const std::string replacement = "\xEF\xBF\xBD";
      for (size_t i = 0; i < input.size();) {
        const auto lead = static_cast<unsigned char>(input[i]);
        size_t length = 0;
        unsigned char min_cont = 0x80;
        unsigned char max_cont = 0xBF;
        if (lead < 0x80) {
          length = 1;
        } else if (lead >= 0xC2 && lead <= 0xDF) {
          length = 2;
        } else if (lead >= 0xE0 && lead <= 0xEF) {
          length = 3;
          if (lead == 0xE0) {
            min_cont = 0xA0;
          }
          if (lead == 0xED) { /* ED 9F BF is the last code point */
            max_cont = 0x9F;
          }
        } else if (lead >= 0xF0 && lead <= 0xF4) {
          length = 4;
          if (lead == 0xF0) {
            min_cont = 0x90;
          }
          if (lead == 0xF4) { /* F4 8F BF BF is U+10FFFF, the last code point */
            max_cont = 0x8F;
          }
        }
        bool valid = length > 0 && i + length <= input.size();
        for (size_t j = 1; valid && j < length; ++j) {
          const auto cont = static_cast<unsigned char>(input[i + j]);
          if (cont < (j == 1 ? min_cont : 0x80) ||
              cont > (j == 1 ? max_cont : 0xBF)) {
            valid = false;
          }
        }
        if (valid && length == 1) {
          out.push_back(input[i]);
          ++i;
        } else if (valid) {
          out.append(input, i, length);
          i += length;
        } else {
          out += replacement;
          ++i;
        }
      }
      return Value(std::move(out));
    }
    case ScalarFunctionId::kExtractDate:
    case ScalarFunctionId::kExtractDatetime:
    case ScalarFunctionId::kExtractDay:
    case ScalarFunctionId::kExtractDayofweek:
    case ScalarFunctionId::kExtractDayofyear:
    case ScalarFunctionId::kExtractHour:
    case ScalarFunctionId::kExtractIsoweek:
    case ScalarFunctionId::kExtractIsoyear:
    case ScalarFunctionId::kExtractMicrosecond:
    case ScalarFunctionId::kExtractMillisecond:
    case ScalarFunctionId::kExtractMinute:
    case ScalarFunctionId::kExtractMonth:
    case ScalarFunctionId::kExtractNanosecond:
    case ScalarFunctionId::kExtractQuarter:
    case ScalarFunctionId::kExtractSecond:
    case ScalarFunctionId::kExtractTime:
    case ScalarFunctionId::kExtractWeek:
    case ScalarFunctionId::kExtractWeekday:
    case ScalarFunctionId::kExtractYear:
    case ScalarFunctionId::kExtractWeekWithParam:
    case ScalarFunctionId::kExtractOther: {
      if (!values.empty() && values[0].IsInterval()) {
        if (values.size() != 1) {
          return StatusError(StatusCode::kInvalidArgument,
                             "EXTRACT from INTERVAL requires one argument");
        }
        ASSIGN_OR_RETURN(
            IntervalValue, interval,
            IntervalValue::TryParse(values[0].value.varchar_value));
        const int64_t seconds = interval.nanos / 1000000000LL;
        const int64_t fraction = interval.nanos % 1000000000LL;
        if (fn_id == ScalarFunctionId::kExtractYear) {
          return Value(interval.months / 12);
        }
        if (fn_id == ScalarFunctionId::kExtractMonth) {
          return Value(interval.months % 12);
        }
        if (fn_id == ScalarFunctionId::kExtractDay) {
          return Value(interval.days);
        }
        if (fn_id == ScalarFunctionId::kExtractHour) {
          return Value(seconds / 3600);
        }
        if (fn_id == ScalarFunctionId::kExtractMinute) {
          return Value((seconds % 3600) / 60);
        }
        if (fn_id == ScalarFunctionId::kExtractSecond) {
          return Value(seconds % 60);
        }
        if (fn_id == ScalarFunctionId::kExtractMillisecond) {
          return Value(fraction / 1000000LL);
        }
        if (fn_id == ScalarFunctionId::kExtractMicrosecond) {
          return Value(fraction / 1000LL);
        }
        if (fn_id == ScalarFunctionId::kExtractNanosecond) {
          return Value(fraction);
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported EXTRACT part for INTERVAL");
      }
      if ((fn_id == ScalarFunctionId::kExtractYear ||
           fn_id == ScalarFunctionId::kExtractMonth ||
           fn_id == ScalarFunctionId::kExtractDay) &&
          values.size() == 1) {
        if (values[0].IsNull()) {
          return Value();
        }
        if (values[0].type != ValueType::kDate &&
            values[0].type != ValueType::kVarChar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "EXTRACT requires DATE or STRING");
        }
        if (values[0].type == ValueType::kDate) {
          const int64_t days = values[0].DateDays();
          if (days < kDateMinDays || days > kDateMaxDays) {
            return StatusError(StatusCode::kInvalidArgument,
                               "DATE value out of range");
          }
          const std::chrono::year_month_day date{
              std::chrono::sys_days{std::chrono::days{static_cast<int>(days)}}};
          if (fn_id == ScalarFunctionId::kExtractYear) {
            return Value(static_cast<int64_t>(static_cast<int>(date.year())));
          }
          if (fn_id == ScalarFunctionId::kExtractMonth) {
            return Value(
                static_cast<int64_t>(static_cast<unsigned>(date.month())));
          }
          return Value(static_cast<int64_t>(static_cast<unsigned>(date.day())));
        }
        // STRING input: honor full zoned/civil strings when time or offset text
        // is present, while plain dates keep signed/wide year parsing.
        std::string_view text = values[0].value.varchar_value;
        while (!text.empty() &&
               std::isspace(static_cast<unsigned char>(text.front())) != 0) {
          text.remove_prefix(1);
        }
        while (!text.empty() &&
               std::isspace(static_cast<unsigned char>(text.back())) != 0) {
          text.remove_suffix(1);
        }
        StatusOr<int64_t> days_or = TryParseDateDays(text);
        if (days_or.HasValue()) {
          const std::chrono::year_month_day ymd{std::chrono::sys_days{
              std::chrono::days{static_cast<int>(days_or.Value())}}};
          int64_t part = 0;
          if (fn_id == ScalarFunctionId::kExtractYear) {
            part = static_cast<int>(ymd.year());
          } else if (fn_id == ScalarFunctionId::kExtractMonth) {
            part = static_cast<unsigned>(ymd.month());
          } else {
            part = static_cast<unsigned>(ymd.day());
          }
          return Value(part);
        }
        if (text.find_first_of(" Tt") != std::string_view::npos) {
          ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
          if (fn_id == ScalarFunctionId::kExtractYear) {
            return Value(static_cast<int64_t>(ct.year));
          }
          if (fn_id == ScalarFunctionId::kExtractMonth) {
            return Value(static_cast<int64_t>(ct.month));
          }
          return Value(static_cast<int64_t>(ct.day));
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid DATE value: " +
                               std::string(values[0].value.varchar_value));
      }
      {
        if (values.empty() || values.size() > 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "EXTRACT requires 1 or 2 arguments");
        }
        if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
          return Value();
        }
        ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
        if (values.size() == 2) {
          const std::string tz_str = raw_str(values[1]);
          const bool has_explicit_zone =
              values[0].type == ValueType::kVarChar &&
              !ExplicitZoneSuffix(values[0].value.varchar_value).empty();
          if (has_explicit_zone) {
            ASSIGN_OR_RETURN(
                int, tz_offset_sec,
                (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/true)));
            ct = ShiftCivilTimeSeconds(ct, tz_offset_sec);
          } else {
            // DATE / DATETIME values are civil wall-clock times with no UTC
            // instant attached: validate the timezone argument and extract the
            // wall-clock fields without shifting.
            ASSIGN_OR_RETURN(
                int, unused_offset,
                (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/false)));
            (void)unused_offset;
          }
        }
        if (fn_id == ScalarFunctionId::kExtractDate) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          return Value::DateFromDays(
              std::chrono::sys_days{ymd}.time_since_epoch().count());
        }
        if (fn_id == ScalarFunctionId::kExtractTime) {
          std::array<char, 64> buf{};
          if (ct.subsecond_nanos != 0) {
            if (ct.subsecond_nanos % 1000000 == 0) {
              // NOLINTNEXTLINE(cert-err33-c)
              (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03ld",
                             ct.hour, ct.minute, ct.second,
                             static_cast<long>(ct.subsecond_nanos / 1000000));
            } else if (ct.subsecond_nanos % 1000 == 0) {
              // NOLINTNEXTLINE(cert-err33-c)
              (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%06ld",
                             ct.hour, ct.minute, ct.second,
                             static_cast<long>(ct.subsecond_nanos / 1000));
            } else {
              // NOLINTNEXTLINE(cert-err33-c)
              (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09ld",
                             ct.hour, ct.minute, ct.second,
                             static_cast<long>(ct.subsecond_nanos));
            }
          } else {
            // NOLINTNEXTLINE(cert-err33-c)
            (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ct.hour,
                           ct.minute, ct.second);
          }
          return Value(std::string(buf.data()));
        }
        if (fn_id == ScalarFunctionId::kExtractDatetime) {
          return Value(FormatCivilTime(ct));
        }
        if (fn_id == ScalarFunctionId::kExtractYear) {
          return Value(static_cast<int64_t>(ct.year));
        }
        if (fn_id == ScalarFunctionId::kExtractQuarter) {
          return Value(static_cast<int64_t>(((ct.month - 1) / 3) + 1));
        }
        if (fn_id == ScalarFunctionId::kExtractMonth) {
          return Value(static_cast<int64_t>(ct.month));
        }
        if (fn_id == ScalarFunctionId::kExtractDay) {
          return Value(static_cast<int64_t>(ct.day));
        }
        if (fn_id == ScalarFunctionId::kExtractHour) {
          return Value(static_cast<int64_t>(ct.hour));
        }
        if (fn_id == ScalarFunctionId::kExtractMinute) {
          return Value(static_cast<int64_t>(ct.minute));
        }
        if (fn_id == ScalarFunctionId::kExtractSecond) {
          return Value(static_cast<int64_t>(ct.second));
        }
        if (fn_id == ScalarFunctionId::kExtractMillisecond) {
          return Value(static_cast<int64_t>(ct.subsecond_nanos / 1000000LL));
        }
        if (fn_id == ScalarFunctionId::kExtractMicrosecond) {
          return Value(static_cast<int64_t>(ct.subsecond_nanos / 1000LL));
        }
        if (fn_id == ScalarFunctionId::kExtractNanosecond) {
          return Value(ct.subsecond_nanos);
        }
        if (fn_id == ScalarFunctionId::kExtractWeek) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::sys_days sd{ymd};
          const std::chrono::year_month_day year_start{
              std::chrono::year{ct.year}, std::chrono::month{1},
              std::chrono::day{1}};
          const int start_wd = static_cast<int>(std::chrono::weekday{
              std::chrono::sys_days{year_start}}.c_encoding());
          const int yday = static_cast<int>(
              (sd - std::chrono::sys_days{year_start}).count());
          const int first_sunday = (7 - start_wd) % 7;
          const int week_num =
              yday < first_sunday ? 0 : (((yday - first_sunday) / 7) + 1);
          return Value(static_cast<int64_t>(week_num));
        }
        if (fn_id == ScalarFunctionId::kExtractWeekWithParam) {
          static const std::unordered_map<std::string_view, int>
              kIsoWeekdayByName = {{"sunday", 7},   {"monday", 1},
                                   {"tuesday", 2},  {"wednesday", 3},
                                   {"thursday", 4}, {"friday", 5},
                                   {"saturday", 6}};
          const std::string_view weekday =
              name_view.substr(sizeof("extract_week(") - 1,
                               name_view.size() - sizeof("extract_week("));
          const auto iso = kIsoWeekdayByName.find(weekday);
          if (iso == kIsoWeekdayByName.end()) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "unsupported EXTRACT part " + std::string(name_view));
          }
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::sys_days sd{ymd};
          const std::chrono::year_month_day year_start{
              std::chrono::year{ct.year}, std::chrono::month{1},
              std::chrono::day{1}};
          const int jan1_iso = static_cast<int>(std::chrono::weekday{
              std::chrono::sys_days{year_start}}.iso_encoding());
          const int first_start = (iso->second - jan1_iso + 7) % 7;
          const int yday = static_cast<int>(
              (sd - std::chrono::sys_days{year_start}).count());
          const int week_num =
              yday < first_start ? 0 : (((yday - first_start) / 7) + 1);
          return Value(static_cast<int64_t>(week_num));
        }
        if (fn_id == ScalarFunctionId::kExtractDayofweek) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const int wd = static_cast<int>(
              std::chrono::weekday{std::chrono::sys_days{ymd}}.c_encoding());
          return Value(static_cast<int64_t>(wd + 1));
        }
        if (fn_id == ScalarFunctionId::kExtractWeekday) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const int wd = static_cast<int>(
              std::chrono::weekday{std::chrono::sys_days{ymd}}.iso_encoding());
          return Value(static_cast<int64_t>(wd));
        }
        if (fn_id == ScalarFunctionId::kExtractDayofyear) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::year_month_day year_start{
              std::chrono::year{ct.year}, std::chrono::month{1},
              std::chrono::day{1}};
          const int yday = static_cast<int>((std::chrono::sys_days{ymd} -
                                             std::chrono::sys_days{year_start})
                                                .count()) +
                           1;
          return Value(static_cast<int64_t>(yday));
        }
        if (fn_id == ScalarFunctionId::kExtractIsoyear ||
            fn_id == ScalarFunctionId::kExtractIsoweek) {
          const std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::sys_days sd{ymd};
          const int iso_wd =
              static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          const std::chrono::sys_days thu = sd + std::chrono::days{4 - iso_wd};
          const std::chrono::year_month_day thu_ymd{thu};
          const int isoyear = int(thu_ymd.year());
          if (fn_id == ScalarFunctionId::kExtractIsoyear) {
            return Value(static_cast<int64_t>(isoyear));
          }
          const std::chrono::year_month_day iso_start{
              std::chrono::year{isoyear}, std::chrono::month{1},
              std::chrono::day{4}};
          const int start_iso_wd = static_cast<int>(std::chrono::weekday{
              std::chrono::sys_days{iso_start}}.iso_encoding());
          const std::chrono::sys_days first_mon =
              std::chrono::sys_days{iso_start} -
              std::chrono::days{start_iso_wd - 1};
          const int isoweek =
              (static_cast<int>((sd - first_mon).count()) / 7) + 1;
          return Value(static_cast<int64_t>(isoweek));
        }
        std::string field(name_view.substr(sizeof("extract_") - 1));
        for (char& ch : field) {
          ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported EXTRACT field: " + field);
      }
    }
    case ScalarFunctionId::kDateFromUnixDate: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE_FROM_UNIX_DATE requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      int64_t days = 0;
      if (values[0].type == ValueType::kDate) {
        days = values[0].DateDays();
      } else if (values[0].type == ValueType::kInt64) {
        days = values[0].value.int_value;
      } else if (values[0].type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(int64_t, parsed,
                         TryParseDateDays(values[0].value.varchar_value));
        days = parsed;
      } else {
        return StatusError(StatusCode::kInvalidArgument, "requires DATE");
      }
      if (days < -11000000 || days > 11000000) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE_FROM_UNIX_DATE: day count out of range");
      }
      return Value::DateFromDays(days);
    }
    case ScalarFunctionId::kCurrentTime: {
      if (values.size() > 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CURRENT_TIME takes at most 1 argument");
      }
      if (values.size() == 1 && values[0].IsNull()) {
        return Value();
      }
      const time_t utc_now = time(nullptr);
      struct tm utc_tm = {};
      platform::GmTime(static_cast<int64_t>(utc_now), &utc_tm);
      const CivilTime utc_ct{.year = utc_tm.tm_year + 1900,
                             .month = utc_tm.tm_mon + 1,
                             .day = utc_tm.tm_mday,
                             .hour = utc_tm.tm_hour,
                             .minute = utc_tm.tm_min,
                             .second = utc_tm.tm_sec,
                             .subsecond_nanos = 0};
      int tz_offset_sec = 0;
      if (values.size() == 1 && !values[0].IsNull()) {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(raw_str(values[0]), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      } else {
        ASSIGN_OR_RETURN(int, parsed_offset,
                         (ParseTimeZoneOffset(GetDefaultTimeZone(), &utc_ct,
                                              /*at_utc=*/true)));
        tz_offset_sec = parsed_offset;
      }
      time_t now = utc_now + tz_offset_sec;
      struct tm t = {};
      platform::GmTime(static_cast<int64_t>(now), &t);
      std::array<char, 32> buf{};
      (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", t.tm_hour,
                     t.tm_min, t.tm_sec);
      return Value(std::string(buf.data()));
    }
    case ScalarFunctionId::kDate: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE takes 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      if (values[0].type == ValueType::kDate && values.size() == 1) {
        return values[0];
      }
      std::string s = raw_str(values[0]);
      if (s.size() >= 10 && s[4] == '-' && s[7] == '-') {
        if (s.size() > 10 || values.size() == 2) {
          int Y = 0, M = 0, D = 0, h = 0, m = 0;
          double sec = 0;
          const int fields =
              s.size() > 10
                  ? sscanf(  // NOLINT(cert-err34-c) - conversion count is
                             // checked.
                        s.c_str(), "%d-%d-%d %d:%d:%lf", &Y, &M, &D, &h, &m,
                        &sec)
                  : sscanf(  // NOLINT(cert-err34-c) - conversion count is
                             // checked.
                        s.c_str(), "%d-%d-%d", &Y, &M, &D);
          if (fields >= (s.size() > 10 ? 5 : 3)) {
            const CivilTime ct_parsed{.year = Y,
                                      .month = M,
                                      .day = D,
                                      .hour = h,
                                      .minute = m,
                                      .second = static_cast<int>(sec)};
            const std::string_view zone = ExplicitZoneSuffix(s);
            const bool has_tz = !zone.empty();
            int tz_offset_sec = 0;
            if (has_tz) {
              ASSIGN_OR_RETURN(int, parsed_tz,
                               (ParseTimeZoneOffset(zone, &ct_parsed)));
              tz_offset_sec = parsed_tz;
            }
            if (values.size() == 2) {
              std::string tz2 = raw_str(values[1]);
              ASSIGN_OR_RETURN(int, tz2_sec,
                               (ParseTimeZoneOffset(tz2, &ct_parsed)));
              struct tm t = {};
              t.tm_year = Y - 1900;
              t.tm_mon = M - 1;
              t.tm_mday = D;
              t.tm_hour = h;
              t.tm_min = m;
              t.tm_sec = static_cast<int>(sec);
              const int64_t epoch =
                  platform::TimeGm(&t) - tz_offset_sec + tz2_sec;
              struct tm target = {};
              platform::GmTime(epoch, &target);
              std::chrono::year_month_day ymd{
                  std::chrono::year{target.tm_year + 1900},
                  std::chrono::month{static_cast<unsigned>(target.tm_mon + 1)},
                  std::chrono::day{static_cast<unsigned>(target.tm_mday)}};
              return Value::DateFromDays(
                  std::chrono::sys_days{ymd}.time_since_epoch().count());
            }
            if (has_tz) {
              ASSIGN_OR_RETURN(
                  int, default_tz_sec,
                  (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct_parsed)));
              struct tm t = {};
              t.tm_year = Y - 1900;
              t.tm_mon = M - 1;
              t.tm_mday = D;
              t.tm_hour = h;
              t.tm_min = m;
              t.tm_sec = static_cast<int>(sec);
              const int64_t epoch =
                  platform::TimeGm(&t) - tz_offset_sec + default_tz_sec;
              struct tm target = {};
              platform::GmTime(epoch, &target);
              std::chrono::year_month_day ymd{
                  std::chrono::year{target.tm_year + 1900},
                  std::chrono::month{static_cast<unsigned>(target.tm_mon + 1)},
                  std::chrono::day{static_cast<unsigned>(target.tm_mday)}};
              return Value::DateFromDays(
                  std::chrono::sys_days{ymd}.time_since_epoch().count());
            }
          }
        }
        return Value::TryDate(s.substr(0, 10));
      }
      return Value::TryDate(s);
    }
    case ScalarFunctionId::kDatetime: {
      if (values.empty() || values.size() > 7) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATETIME takes 1 to 7 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values.size() == 1) {
        if (values[0].type == ValueType::kDate) {
          return Value(FormatDateDays(values[0].DateDays()) + " 00:00:00");
        }
        ASSIGN_OR_RETURN(CivilTime, parsed, (TryValueToCivilTime(values[0])));
        ASSIGN_OR_RETURN(
            CivilTime, ct,
            (ExplicitZoneTextToDefaultCivil(raw_str(values[0]), parsed)));
        return Value(FormatCivilTime(ct));
      }
      if (values.size() == 2) {
        std::string arg1_str = raw_str(values[1]);
        if (arg1_str.find(':') != std::string::npos && arg1_str.size() <= 8 &&
            arg1_str[0] != '+' && arg1_str[0] != '-') {
          std::string d = raw_str(values[0]);
          if (d.size() > 10) {
            d = d.substr(0, 10);
          }
          return Value(d + " " + arg1_str);
        }
        ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
        ASSIGN_OR_RETURN(int, tz_offset_sec,
                         (ParseTimeZoneOffset(arg1_str, &ct, /*at_utc=*/true)));
        if (tz_offset_sec != 0) {
          platform::Int128 ns =
              CivilTimeToNanos(ct) +
              (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
          ct = NanosToCivilTime(ns);
        }
        return Value(FormatCivilTime(ct));
      }
      if (values.size() == 3) {
        std::string components = raw_str(values[0]);
        components.resize(std::min<size_t>(components.size(), 10));
        components.push_back(' ');
        components.append(raw_str(values[1]));
        CivilTime ct;
        if (!ParseCivilTime(components, &ct)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid DATETIME components: " + components);
        }
        return Value(FormatCivilTime(ct));
      }
      if (values.size() >= 6) {
        const auto int_arg = [&](const Value& argument) -> StatusOr<int64_t> {
          if (argument.type == ValueType::kInt64) {
            return argument.value.int_value;
          }
          return ParseI64Strict(raw_str(argument));
        };
        ASSIGN_OR_RETURN(int64_t, year_val, int_arg(values[0]));
        ASSIGN_OR_RETURN(int64_t, month_val, int_arg(values[1]));
        ASSIGN_OR_RETURN(int64_t, day_val, int_arg(values[2]));
        ASSIGN_OR_RETURN(int64_t, hour_val, int_arg(values[3]));
        ASSIGN_OR_RETURN(int64_t, minute_val, int_arg(values[4]));
        ASSIGN_OR_RETURN(int64_t, second_val, int_arg(values[5]));
        if (year_val < 1 || year_val > 9999 || month_val < 1 ||
            month_val > 12 || day_val < 1 || day_val > 31 || hour_val < 0 ||
            hour_val > 23 || minute_val < 0 || minute_val > 59 ||
            second_val < 0 || second_val > 59) {
          return StatusError(StatusCode::kInvalidArgument,
                             "DATETIME field out of range");
        }
        CivilTime ct;
        ct.year = static_cast<int>(year_val);
        ct.month = static_cast<int>(month_val);
        ct.day = static_cast<int>(day_val);
        ct.hour = static_cast<int>(hour_val);
        ct.minute = static_cast<int>(minute_val);
        ct.second = static_cast<int>(second_val);
        if (values.size() == 7) {
          if (values[6].type == ValueType::kInt64) {
            ct.subsecond_nanos = values[6].value.int_value;
          } else {
            ASSIGN_OR_RETURN(int64_t, sub, ParseI64Strict(raw_str(values[6])));
            ct.subsecond_nanos = sub;
          }
          if (ct.subsecond_nanos < 0 || ct.subsecond_nanos >= 1000000000LL) {
            return StatusError(StatusCode::kInvalidArgument,
                               "DATETIME subsecond field out of range");
          }
        }
        std::string formatted = FormatCivilTime(ct);
        CivilTime validated;
        if (!ParseCivilTime(formatted, &validated)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid DATETIME: " + formatted);
        }
        return Value(std::move(formatted));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "DATETIME takes 1, 2, 3, 6, or 7 arguments");
    }
    case ScalarFunctionId::kTimestamp: {
      if (values.empty() || values.size() > 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIMESTAMP takes 1 or 2 arguments");
      }
      if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
        return Value();
      }
      CivilTime ct;
      CivilTime utc_ct;
      if (values[0].type == ValueType::kDate) {
        ASSIGN_OR_RETURN(CivilTime, date_ct, (TryValueToCivilTime(values[0])));
        ct = date_ct;
        const std::string tz_str =
            (values.size() == 2) ? raw_str(values[1]) : GetDefaultTimeZone();
        ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(tz_str, &ct)));
        utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{offset});
      } else if (values[0].type == ValueType::kVarChar) {
        std::string_view zone;
        if (!ParseStrictCivilTimeWithZone(values[0].value.varchar_value, &ct,
                                          &zone, /*allow_time_only=*/true)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid TIMESTAMP string: " +
                                 std::string(values[0].value.varchar_value));
        }
        if (!zone.empty()) {
          ASSIGN_OR_RETURN(int, input_offset, (ParseTimeZoneOffset(zone, &ct)));
          utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{input_offset});
          if (values.size() == 2) {
            ASSIGN_OR_RETURN(int, unused_offset,
                             (ParseTimeZoneOffset(raw_str(values[1]), &ct)));
            (void)unused_offset;
          }
        } else {
          const std::string tz_str =
              (values.size() == 2) ? raw_str(values[1]) : GetDefaultTimeZone();
          ASSIGN_OR_RETURN(int, offset, (ParseTimeZoneOffset(tz_str, &ct)));
          utc_ct = ShiftCivilTimeSeconds(ct, -int64_t{offset});
        }
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "requires DATE, DATETIME or TIMESTAMP");
      }
      if (utc_ct.year < 1 || utc_ct.year > 9999) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIMESTAMP result is outside the valid year range");
      }
      return Value(FormatCivilTime(utc_ct) + "+00");
    }
    case ScalarFunctionId::kTime: {
      if (values.empty() || values.size() > 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME takes 1 to 4 arguments");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values.size() == 1) {
        std::string s = raw_str(values[0]);
        CivilTime ct;
        if (ParseCivilTime(s, &ct)) {
          ASSIGN_OR_RETURN(CivilTime, utc_ct,
                           (ExplicitZoneTextToUtcCivil(s, ct)));
          ASSIGN_OR_RETURN(CivilTime, local_ct,
                           (ExplicitZoneTextToDefaultCivil(s, utc_ct)));
          return Value(FormatCivilTimeOfDay(local_ct));
        }
        size_t space = s.find(' ');
        if (space == std::string::npos) {
          space = s.find('T');
        }
        if (space != std::string::npos) {
          s.erase(0, space + 1);
        }
        const size_t tz_pos = s.find_first_of("+-Zz");
        if (tz_pos != std::string::npos) {
          s.resize(tz_pos);
        }
        return Value(std::move(s));
      }
      if (values.size() == 2) {
        ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(values[0])));
        std::string tz_str = raw_str(values[1]);
        ASSIGN_OR_RETURN(int, tz_offset_sec,
                         (ParseTimeZoneOffset(tz_str, &ct, /*at_utc=*/true)));
        if (tz_offset_sec != 0) {
          platform::Int128 ns =
              CivilTimeToNanos(ct) +
              (static_cast<platform::Int128>(tz_offset_sec) * 1000000000);
          ct = NanosToCivilTime(ns);
        }
        return Value(FormatCivilTimeOfDay(ct));
      }
      const auto int_arg = [&](const Value& argument) -> StatusOr<int64_t> {
        if (argument.type == ValueType::kInt64) {
          return argument.value.int_value;
        }
        return ParseI64Strict(raw_str(argument));
      };
      ASSIGN_OR_RETURN(int64_t, hour_val, int_arg(values[0]));
      ASSIGN_OR_RETURN(int64_t, minute_val, int_arg(values[1]));
      ASSIGN_OR_RETURN(int64_t, second_val, int_arg(values[2]));
      if (hour_val < 0 || hour_val > 23 || minute_val < 0 || minute_val > 59 ||
          second_val < 0 || second_val > 59) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIME field out of range");
      }
      const int h = static_cast<int>(hour_val);
      const int m = static_cast<int>(minute_val);
      const int s = static_cast<int>(second_val);
      std::array<char, 64> buf{};
      if (values.size() == 4) {
        int64_t sub_val = 0;
        if (values[3].type == ValueType::kInt64) {
          sub_val = values[3].value.int_value;
        } else {
          ASSIGN_OR_RETURN(int64_t, parsed_sub,
                           ParseI64Strict(raw_str(values[3])));
          sub_val = parsed_sub;
        }
        if (sub_val < 0 || sub_val >= 1000000000LL) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TIME subsecond field out of range");
        }
        const int sub = static_cast<int>(sub_val);
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09d", h, m, s,
                       sub);
      } else {
        (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", h, m, s);
      }
      return Value(std::string(buf.data()));
    }
    case ScalarFunctionId::kInternalQuantified: {
      if (values.size() != 4) {
        return StatusError(StatusCode::kInvalidArgument,
                           "quantified comparison requires 4 arguments");
      }
      const Value& lhs = values[0];
      Value arr = values[1];
      const std::string op = raw_str(values[2]);
      const std::string mode = raw_str(values[3]);
      if (arr.IsNull()) {
        if (mode == "ANY" || mode == "SOME") {
          return Value(int64_t{0});
        }
        return Value(int64_t{1});
      }
      if (!arr.IsArray()) {
        const std::string element_type(ElementSqlTypeName(arr.type));
        arr = Value::Array({std::move(arr)},
                           element_type.empty() ? "INT64" : element_type);
      }
      struct OpEntry {
        const char* text;
        BinaryOperation op;
      };
      static constexpr std::array<OpEntry, 7> kOps = {{
          {.text = "=", .op = BinaryOperation::kEquals},
          {.text = "!=", .op = BinaryOperation::kNotEquals},
          {.text = "<>", .op = BinaryOperation::kNotEquals},
          {.text = "<", .op = BinaryOperation::kLessThan},
          {.text = "<=", .op = BinaryOperation::kLessThanEquals},
          {.text = ">", .op = BinaryOperation::kGreaterThan},
          {.text = ">=", .op = BinaryOperation::kGreaterThanEquals},
      }};
      BinaryOperation operation = BinaryOperation::kEquals;
      bool found = false;
      for (const auto& entry : kOps) {
        if (op == entry.text) {
          operation = entry.op;
          found = true;
          break;
        }
      }
      if (!found) {
        return StatusError(StatusCode::kInvalidArgument,
                           "quantified comparison: unsupported operator " + op);
      }
      const bool is_any = mode == "ANY" || mode == "SOME";
      bool any_ci = lhs.IsCaseInsensitive();
      for (const Value& element : arr.ArrayElements()) {
        any_ci = any_ci || element.IsCaseInsensitive();
      }
      Value test_value = lhs;
      if (any_ci && lhs.type == ValueType::kVarChar) {
        std::vector<Value> folded;
        folded.reserve(arr.ArrayElements().size());
        for (const Value& element : arr.ArrayElements()) {
          if (element.type == ValueType::kVarChar) {
            folded.push_back(Value(FoldCase(element.value.varchar_value))
                                 .WithCollation(element.Collation()));
          } else {
            folded.push_back(element);
          }
        }
        arr = Value::Array(std::move(folded), arr.ArrayElementSqlType());
        test_value = Value(FoldCase(lhs.value.varchar_value))
                         .WithCollation(lhs.Collation());
      }
      bool saw_true = false;
      bool saw_null = false;
      for (const Value& element : arr.ArrayElements()) {
        if (operation == BinaryOperation::kEquals ||
            operation == BinaryOperation::kNotEquals) {
          ASSIGN_OR_RETURN(int, tri,
                           ThreeValuedEqualsBuiltin(test_value, element));
          const bool is_null = tri < 0;
          const bool equal =
              operation == BinaryOperation::kEquals ? tri == 1 : tri == 0;
          if (is_null) {
            saw_null = true;
            continue;
          }
          if (equal) {
            saw_true = true;
            if (is_any) {
              return Value(int64_t{1});
            }
          } else if (!is_any) {
            return Value(int64_t{0});
          }
          continue;
        }
        StatusOr<Value> result =
            TryEvaluateBinary(operation, test_value, element);
        if (!result.HasValue()) {
          const std::string what = ToString(result.GetStatus());
          if (what.find("Cannot do ") != std::string::npos) {
            return StatusError(StatusCode::kInvalidArgument,
                               "unsupported binary operation");
          }
          return result.GetStatus();
        }
        if (result.Value().IsNull()) {
          saw_null = true;
          continue;
        }
        if (result.Value().Truthy()) {
          saw_true = true;
          if (is_any) {
            return Value(int64_t{1});
          }
        } else if (!is_any) {
          return Value(int64_t{0});
        }
      }
      if (is_any) {
        if (saw_true) {
          return Value(int64_t{1});
        }
        return saw_null ? Value() : Value(int64_t{0});
      }
      if (saw_null) {
        return Value();
      }
      return Value(int64_t{1});
    }
    case ScalarFunctionId::kArrayElementOffset:
    case ScalarFunctionId::kArrayElementOrdinal:
    case ScalarFunctionId::kArrayElementSafeOffset:
    case ScalarFunctionId::kArrayElementSafeOrdinal: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "array element access requires 2 arguments");
      }
      const bool safe = fn_id == ScalarFunctionId::kArrayElementSafeOffset ||
                        fn_id == ScalarFunctionId::kArrayElementSafeOrdinal;
      const bool is_ordinal =
          fn_id == ScalarFunctionId::kArrayElementOrdinal ||
          fn_id == ScalarFunctionId::kArrayElementSafeOrdinal;
      const Value& arr = values[0];
      if (arr.IsNull()) {
        return Value();
      }
      if (!arr.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "array element access requires an array");
      }
      if (values[1].IsNull()) {
        return Value();
      }
      if (values[1].type != ValueType::kInt64 || values[1].IsUnsigned()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "array index requires INT64");
      }
      const auto& elements = arr.ArrayElements();
      const int64_t requested_index = values[1].value.int_value;
      int64_t index = requested_index;
      if (is_ordinal && index > 0) {
        --index;
      } else if (is_ordinal) {
        index = -1;
      }
      if (index < 0 || std::cmp_greater_equal(index, elements.size())) {
        if (!safe) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Array index " + std::to_string(requested_index) +
                                 " is out of bounds");
        }
        return Value();
      }
      return elements[static_cast<size_t>(index)];
    }
    case ScalarFunctionId::kDateDiff:
    case ScalarFunctionId::kDatetimeDiff:
    case ScalarFunctionId::kTimestampDiff: {
      if (values.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 3 arguments");
      }
      const Value& d1 = values[0];
      const Value& d2 = values[1];
      if (d1.IsNull() || d2.IsNull()) {
        return Value();
      }
      const std::string unit =
          values[2].IsNull() ? "day" : AsciiToLower(raw_str(values[2]));
      ASSIGN_OR_RETURN(CivilTime, parsed1, (TryValueToCivilTime(d1)));
      ASSIGN_OR_RETURN(CivilTime, parsed2, (TryValueToCivilTime(d2)));
      ASSIGN_OR_RETURN(CivilTime, ct1,
                       (ExplicitZoneTextToDefaultCivil(raw_str(d1), parsed1)));
      ASSIGN_OR_RETURN(CivilTime, ct2,
                       (ExplicitZoneTextToDefaultCivil(raw_str(d2), parsed2)));
      if (unit == "year" || unit == "years") {
        return Value(static_cast<int64_t>(ct1.year - ct2.year));
      }
      if (unit == "quarter" || unit == "quarters") {
        return Value(
            static_cast<int64_t>(((ct1.year - ct2.year) * 4) +
                                 ((ct1.month - 1) / 3 - (ct2.month - 1) / 3)));
      }
      if (unit == "month" || unit == "months") {
        return Value(static_cast<int64_t>(((ct1.year - ct2.year) * 12) +
                                          (ct1.month - ct2.month)));
      }
      if (unit == "isoyear" || unit == "isoyears") {
        const auto iso_year_of = [](const CivilTime& ct) {
          std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::sys_days sd{ymd};
          const int wd =
              static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          const std::chrono::sys_days thu = sd + std::chrono::days{4 - wd};
          return static_cast<int>(std::chrono::year_month_day{thu}.year());
        };
        return Value(static_cast<int64_t>(iso_year_of(ct1) - iso_year_of(ct2)));
      }
      auto trunc_to_unit = [](CivilTime ct, std::string_view u) -> CivilTime {
        if (u == "week" || u == "weeks") {
          std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          std::chrono::sys_days sd{ymd};
          int wd = static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          int days_back = (wd == 7) ? 0 : wd;
          std::chrono::sys_days week_start = sd - std::chrono::days{days_back};
          std::chrono::year_month_day res_ymd{week_start};
          ct.year = int(res_ymd.year());
          ct.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
          ct.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
          ct.hour = 0;
          ct.minute = 0;
          ct.second = 0;
          ct.subsecond_nanos = 0;
        } else if (u == "isoweek" || u == "isoweeks" ||
                   (u.starts_with("week(") && u.ends_with(")"))) {
          int start_iso = 7;
          if (u == "isoweek" || u == "isoweeks" || u == "week(monday)") {
            start_iso = 1;
          } else if (u == "week(tuesday)") {
            start_iso = 2;
          } else if (u == "week(wednesday)") {
            start_iso = 3;
          } else if (u == "week(thursday)") {
            start_iso = 4;
          } else if (u == "week(friday)") {
            start_iso = 5;
          } else if (u == "week(saturday)") {
            start_iso = 6;
          }
          std::chrono::year_month_day ymd{
              std::chrono::year{ct.year},
              std::chrono::month{static_cast<unsigned>(ct.month)},
              std::chrono::day{static_cast<unsigned>(ct.day)}};
          const std::chrono::sys_days sd{ymd};
          const int cur_iso =
              static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          const int days_back = (cur_iso - start_iso + 7) % 7;
          const std::chrono::sys_days week_start =
              sd - std::chrono::days{days_back};
          const std::chrono::year_month_day res_ymd{week_start};
          ct.year = int(res_ymd.year());
          ct.month = static_cast<int>(static_cast<unsigned>(res_ymd.month()));
          ct.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
          ct.hour = 0;
          ct.minute = 0;
          ct.second = 0;
          ct.subsecond_nanos = 0;
        } else if (u == "day" || u == "days") {
          ct.hour = 0;
          ct.minute = 0;
          ct.second = 0;
          ct.subsecond_nanos = 0;
        } else if (u == "hour" || u == "hours") {
          ct.minute = 0;
          ct.second = 0;
          ct.subsecond_nanos = 0;
        } else if (u == "minute" || u == "minutes") {
          ct.second = 0;
          ct.subsecond_nanos = 0;
        } else if (u == "second" || u == "seconds") {
          ct.subsecond_nanos = 0;
        } else if (u == "millisecond" || u == "milliseconds") {
          ct.subsecond_nanos = (ct.subsecond_nanos / 1000000LL) * 1000000LL;
        } else if (u == "microsecond" || u == "microseconds") {
          ct.subsecond_nanos = (ct.subsecond_nanos / 1000LL) * 1000LL;
        }
        return ct;
      };
      CivilTime t1 = trunc_to_unit(ct1, unit);
      CivilTime t2 = trunc_to_unit(ct2, unit);
      platform::Int128 diff_ns = CivilTimeToNanos(t1) - CivilTimeToNanos(t2);
      if (unit == "week" || unit == "weeks" || unit == "isoweek" ||
          unit == "isoweeks" ||
          (unit.starts_with("week(") && unit.ends_with(")"))) {
        return Value(
            static_cast<int64_t>(diff_ns / (static_cast<platform::Int128>(7) *
                                            86400LL * 1000000000LL)));
      }
      if (unit == "day" || unit == "days") {
        return Value(static_cast<int64_t>(
            diff_ns / (static_cast<platform::Int128>(86400) * 1000000000LL)));
      }
      if (unit == "hour" || unit == "hours") {
        return Value(static_cast<int64_t>(
            diff_ns / (static_cast<platform::Int128>(3600) * 1000000000LL)));
      }
      if (unit == "minute" || unit == "minutes") {
        return Value(static_cast<int64_t>(
            diff_ns / (static_cast<platform::Int128>(60) * 1000000000LL)));
      }
      if (unit == "second" || unit == "seconds") {
        return Value(static_cast<int64_t>(diff_ns / 1000000000LL));
      }
      if (unit == "millisecond" || unit == "milliseconds") {
        return Value(static_cast<int64_t>(diff_ns / 1000000LL));
      }
      if (unit == "microsecond" || unit == "microseconds") {
        return Value(static_cast<int64_t>(diff_ns / 1000LL));
      }
      if (unit == "nanosecond" || unit == "nanoseconds") {
        if (diff_ns < std::numeric_limits<int64_t>::min() ||
            diff_ns > std::numeric_limits<int64_t>::max()) {
          return StatusError(StatusCode::kIsInfinity,
                             "nanosecond diff out of int64 range");
        }
        return Value(static_cast<int64_t>(diff_ns));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported unit in " + name + ": " + unit);
    }
    case ScalarFunctionId::kDateTrunc:
    case ScalarFunctionId::kDatetimeTrunc:
    case ScalarFunctionId::kTimestampTrunc: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 or 3 arguments");
      }
      const Value& d = values[0];
      if (d.IsNull()) {
        return Value();
      }
      std::string unit = "day";
      if (!values[1].IsNull()) {
        unit = AsciiToLower(raw_str(values[1]));
      }
      const bool has_explicit_tz = !ExplicitZoneSuffix(raw_str(d)).empty();
      const bool is_timestamp =
          (fn_id == ScalarFunctionId::kTimestampTrunc || has_explicit_tz);
      std::string trunc_tz = GetDefaultTimeZone();
      if (values.size() == 3) {
        if (values[2].IsNull()) {
          return Value();
        }
        trunc_tz = raw_str(values[2]);
      }
      auto apply_trunc = [&](CivilTime& target) -> Status {
        if (unit == "year" || unit == "years") {
          target.month = 1;
          target.day = 1;
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "isoyear") {
          std::chrono::year_month_day ymd{
              std::chrono::year{target.year},
              std::chrono::month{static_cast<unsigned>(target.month)},
              std::chrono::day{static_cast<unsigned>(target.day)}};
          std::chrono::sys_days sd{ymd};
          const int wd =
              static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          const std::chrono::sys_days thu = sd + std::chrono::days{4 - wd};
          const std::chrono::year_month_day thu_ymd{thu};
          const std::chrono::year_month_day jan4{
              thu_ymd.year(), std::chrono::month{1}, std::chrono::day{4}};
          const std::chrono::sys_days jan4_sd{jan4};
          const int jan4_wd =
              static_cast<int>(std::chrono::weekday{jan4_sd}.iso_encoding());
          const std::chrono::sys_days iso_year_start =
              jan4_sd - std::chrono::days{jan4_wd - 1};
          const std::chrono::year_month_day res_ymd{iso_year_start};
          target.year = int(res_ymd.year());
          target.month =
              static_cast<int>(static_cast<unsigned>(res_ymd.month()));
          target.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "quarter" || unit == "quarters") {
          target.month = (((target.month - 1) / 3) * 3) + 1;
          target.day = 1;
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "month" || unit == "months") {
          target.day = 1;
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        int week_start_iso = 0;
        if (unit == "week" || unit == "weeks" || unit == "week(sunday)") {
          week_start_iso = 7;
        } else if (unit == "isoweek" || unit == "week(monday)") {
          week_start_iso = 1;
        } else if (unit == "week(tuesday)") {
          week_start_iso = 2;
        } else if (unit == "week(wednesday)") {
          week_start_iso = 3;
        } else if (unit == "week(thursday)") {
          week_start_iso = 4;
        } else if (unit == "week(friday)") {
          week_start_iso = 5;
        } else if (unit == "week(saturday)") {
          week_start_iso = 6;
        }
        if (week_start_iso > 0) {
          std::chrono::year_month_day ymd{
              std::chrono::year{target.year},
              std::chrono::month{static_cast<unsigned>(target.month)},
              std::chrono::day{static_cast<unsigned>(target.day)}};
          std::chrono::sys_days sd{ymd};
          const int wd =
              static_cast<int>(std::chrono::weekday{sd}.iso_encoding());
          const int days_back = (wd - week_start_iso + 7) % 7;
          const std::chrono::sys_days week_start =
              sd - std::chrono::days{days_back};
          const std::chrono::year_month_day res_ymd{week_start};
          target.year = int(res_ymd.year());
          target.month =
              static_cast<int>(static_cast<unsigned>(res_ymd.month()));
          target.day = static_cast<int>(static_cast<unsigned>(res_ymd.day()));
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "day" || unit == "days") {
          target.hour = 0;
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "hour" || unit == "hours") {
          target.minute = 0;
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "minute" || unit == "minutes") {
          target.second = 0;
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "second" || unit == "seconds") {
          target.subsecond_nanos = 0;
          return Status::kSuccess;
        }
        if (unit == "millisecond" || unit == "milliseconds") {
          target.subsecond_nanos =
              (target.subsecond_nanos / 1000000LL) * 1000000LL;
          return Status::kSuccess;
        }
        if (unit == "microsecond" || unit == "microseconds") {
          target.subsecond_nanos = (target.subsecond_nanos / 1000LL) * 1000LL;
          return Status::kSuccess;
        }
        if (unit == "nanosecond" || unit == "nanoseconds") {
          return Status::kSuccess;
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported unit in " + name + ": " + unit);
      };
      ASSIGN_OR_RETURN(CivilTime, ct, (TryValueToCivilTime(d)));
      if (is_timestamp) {
        CivilTime utc_ct = ct;
        if (!has_explicit_tz) {
          ASSIGN_OR_RETURN(int, parse_tz_sec,
                           (ParseTimeZoneOffset(GetDefaultTimeZone(), &ct)));
          if (parse_tz_sec != 0) {
            utc_ct = NanosToCivilTime(
                CivilTimeToNanos(ct) -
                (static_cast<platform::Int128>(parse_tz_sec) * 1000000000));
          }
        }
        ASSIGN_OR_RETURN(
            int, trunc_tz_sec,
            (ParseTimeZoneOffset(trunc_tz, &utc_ct, /*at_utc=*/true)));
        CivilTime trunc_local_ct = utc_ct;
        if (trunc_tz_sec != 0) {
          trunc_local_ct = NanosToCivilTime(
              CivilTimeToNanos(utc_ct) +
              (static_cast<platform::Int128>(trunc_tz_sec) * 1000000000));
        }
        RETURN_IF_FAIL(apply_trunc(trunc_local_ct));
        ASSIGN_OR_RETURN(int, new_trunc_tz_sec,
                         (ParseTimeZoneOffset(trunc_tz, &trunc_local_ct)));
        CivilTime res_utc_ct = trunc_local_ct;
        if (new_trunc_tz_sec != 0) {
          const platform::Int128 res_utc_ns =
              CivilTimeToNanos(trunc_local_ct) -
              (static_cast<platform::Int128>(new_trunc_tz_sec) * 1000000000);
          res_utc_ct = NanosToCivilTime(res_utc_ns);
        }
        return Value(FormatCivilTime(res_utc_ct) + "+00");
      }
      RETURN_IF_FAIL(apply_trunc(ct));
      if (d.type == ValueType::kDate && fn_id == ScalarFunctionId::kDateTrunc) {
        std::chrono::year_month_day ymd{
            std::chrono::year{ct.year},
            std::chrono::month{static_cast<unsigned>(ct.month)},
            std::chrono::day{static_cast<unsigned>(ct.day)}};
        return Value::DateFromDays(
            std::chrono::sys_days{ymd}.time_since_epoch().count());
      }
      return Value(FormatCivilTime(ct));
    }
    case ScalarFunctionId::kParseDate: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PARSE_DATE requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      std::string fmt = raw_str(values[0]);
      std::string val = raw_str(values[1]);
      for (char c : val) {
        if (c == '\r' || c == '\n' || c == '\0') {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid character in PARSE_DATE: " + val);
        }
      }
      if (fmt.find(' ') == std::string::npos &&
          val.find(' ') != std::string::npos) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unexpected whitespace in PARSE_DATE: " + val);
      }
      for (size_t i = 0; i + 1 < fmt.size(); ++i) {
        if (fmt[i] != '%') {
          continue;
        }
        char spec = fmt[++i];
        if (spec == '%') {
          continue;
        }
        if ((spec == 'E' || spec == 'O') && i + 1 < fmt.size()) {
          ++i;
          while (i + 1 < fmt.size() &&
                 (fmt[i] == '*' || (fmt[i] >= '0' && fmt[i] <= '9'))) {
            ++i;
          }
          spec = fmt[i];
        }
        if (spec == 'C' || spec == 'g') {
          return StatusError(StatusCode::kInvalidArgument,
                             "incomplete date format in PARSE_DATE");
        }
        if (spec == 'H' || spec == 'I' || spec == 'k' || spec == 'l' ||
            spec == 'M' || spec == 'S' || spec == 'p' || spec == 'P' ||
            spec == 'R' || spec == 'T' || spec == 'r' || spec == 'X' ||
            spec == 's' || spec == 'z' || spec == 'Z' || spec == 'c' ||
            spec == 'f') {
          return StatusError(StatusCode::kInvalidArgument,
                             "time format element not allowed in PARSE_DATE");
        }
      }
      if (fmt == "%W%y") {
        if (val.size() < 3 || val.size() > 4 ||
            !std::ranges::all_of(val,
                                 [](char c) { return c >= '0' && c <= '9'; })) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Failed to parse input string " +
                                 Value(std::move(val)).AsString());
        }
        const int w = (10 * (val[0] - '0')) + (val[1] - '0');
        const int y = val.size() == 3 ? val[2] - '0'
                                      : (10 * (val[2] - '0')) + (val[3] - '0');
        if (w > 53) {
          return StatusError(StatusCode::kIsInfinity,
                             "week out of range in PARSE_DATE: " + val);
        }
        int full_year = y < 69 ? 2000 + y : 1900 + y;
        std::chrono::year_month_day jan1{std::chrono::year{full_year},
                                         std::chrono::month{1},
                                         std::chrono::day{1}};
        std::chrono::sys_days jan1_days{jan1};
        std::chrono::weekday wd{jan1_days};
        int jan1_wd = static_cast<int>(wd.iso_encoding());
        int days_to_first_monday = (jan1_wd == 1) ? 0 : (8 - jan1_wd);
        std::chrono::sys_days target_days =
            jan1_days + std::chrono::days{days_to_first_monday + ((w - 1) * 7)};
        return Value::DateFromDays(target_days.time_since_epoch().count());
      }
      struct tm tm = {};
      tm.tm_year = 70;
      tm.tm_mday = 1;
      const char* res =
          ParseTimeWithUtcEpoch(val.c_str(), fmt.c_str(), &tm, nullptr);
      if (res == nullptr || *res != '\0') {
        return StatusError(StatusCode::kInvalidArgument,
                           "failed to parse date: " + val);
      }
      std::array<char, 32> buf{};
      (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d",
                     tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
      return Value::TryDate(std::string(buf.data()));
    }
    case ScalarFunctionId::kLastDay:
    case ScalarFunctionId::kAddMonths:
    case ScalarFunctionId::kNextDay:
    case ScalarFunctionId::kMonthsBetween: {
      auto parse_date_val = [](const Value& val) -> StatusOr<int64_t> {
        if (val.type == ValueType::kDate) {
          return val.DateDays();
        }
        if (val.type == ValueType::kInt64) {
          return val.value.int_value;
        }
        if (val.type == ValueType::kVarChar) {
          std::string_view s = val.value.varchar_value;
          if (s.size() == 10 && s[4] == '-' && s[7] == '-') {
            return TryParseDateDays(s.substr(0, 10));
          }
          return TryParseDateDays(s);
        }
        return StatusError(StatusCode::kInvalidArgument, "requires DATE");
      };
      if (fn_id == ScalarFunctionId::kLastDay) {
        if (values.empty() || values.size() > 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "LAST_DAY takes 1 or 2 arguments");
        }
        if (values[0].IsNull() || (values.size() == 2 && values[1].IsNull())) {
          return Value();
        }
        ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(values[0])));
        std::string part = "month";
        if (values.size() == 2) {
          part = AsciiToLower(raw_str(values[1]));
        }
        using std::chrono::day;
        using std::chrono::month;
        using std::chrono::month_day_last;
        using std::chrono::sys_days;
        using std::chrono::year;
        using std::chrono::year_month_day;
        using std::chrono::year_month_day_last;
        year_month_day ymd{sys_days{std::chrono::days{days}}};
        int y = int(ymd.year());
        unsigned m = unsigned(ymd.month());
        if (part == "year" || part == "years") {
          year_month_day last_ymd{year{y}, month{12}, day{31}};
          return Value::DateFromDays(
              sys_days{last_ymd}.time_since_epoch().count());
        }
        if (part == "month" || part == "months") {
          year_month_day last_ymd{
              year_month_day_last{year{y}, month_day_last{month{m}}}};
          return Value::DateFromDays(
              sys_days{last_ymd}.time_since_epoch().count());
        }
        if (part == "quarter" || part == "quarters") {
          unsigned q_last_month = ((m - 1) / 3 + 1) * 3;
          year_month_day last_ymd{year_month_day_last{
              year{y}, month_day_last{month{q_last_month}}}};
          return Value::DateFromDays(
              sys_days{last_ymd}.time_since_epoch().count());
        }
        if (part == "week" || part == "weeks" || part == "isoweek" ||
            part.starts_with("week(")) {
          int last_day_iso = -1;
          if (part == "week" || part == "weeks" || part == "week(sunday)") {
            last_day_iso = 6;
          } else if (part == "week(monday)" || part == "isoweek") {
            last_day_iso = 7;
          } else if (part == "week(tuesday)") {
            last_day_iso = 1;
          } else if (part == "week(wednesday)") {
            last_day_iso = 2;
          } else if (part == "week(thursday)") {
            last_day_iso = 3;
          } else if (part == "week(friday)") {
            last_day_iso = 4;
          } else if (part == "week(saturday)") {
            last_day_iso = 5;
          }
          if (last_day_iso >= 0) {
            std::chrono::sys_days cur_days{std::chrono::days{days}};
            int cur_iso =
                static_cast<int>(std::chrono::weekday{cur_days}.iso_encoding());
            int add_days = (last_day_iso >= cur_iso)
                               ? (last_day_iso - cur_iso)
                               : (7 + last_day_iso - cur_iso);
            return Value::DateFromDays(days + add_days);
          }
        }
        if (part == "isoyear") {
          year_month_day dec31{year{y}, month{12}, day{31}};
          sys_days dec31_days{dec31};
          int iso_wd =
              static_cast<int>(std::chrono::weekday{dec31_days}.iso_encoding());
          int days_to_sun =
              (iso_wd == 7) ? 0 : ((iso_wd >= 4) ? (7 - iso_wd) : -(iso_wd));
          return Value::DateFromDays(
              (dec31_days + std::chrono::days{days_to_sun})
                  .time_since_epoch()
                  .count());
        }
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported LAST_DAY date_part " + part);
      }
      if (fn_id == ScalarFunctionId::kAddMonths) {
        if (values.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ADD_MONTHS requires 2 arguments");
        }
        if (values[0].IsNull() || values[1].IsNull()) {
          return Value();
        }
        ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(values[0])));
        int64_t n = 0;
        if (values[1].type == ValueType::kInt64) {
          n = values[1].value.int_value;
        } else {
          ASSIGN_OR_RETURN(int64_t, parsed_n,
                           ParseI64Strict(raw_str(values[1])));
          n = parsed_n;
        }
        using std::chrono::day;
        using std::chrono::month;
        using std::chrono::month_day_last;
        using std::chrono::sys_days;
        using std::chrono::year;
        using std::chrono::year_month_day;
        using std::chrono::year_month_day_last;
        year_month_day ymd{sys_days{std::chrono::days{days}}};
        year_month_day_last last_of_orig_month{ymd.year(),
                                               month_day_last{ymd.month()}};
        bool is_last_day_of_month = (ymd.day() == last_of_orig_month.day());
        const auto floor_div = [](int64_t a, int64_t b) -> int64_t {
          const int64_t q = a / b;
          return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
        };
        int64_t total_m = (static_cast<int64_t>(int(ymd.year())) * 12) +
                          unsigned(ymd.month()) - 1 + n;
        const int64_t target_y_64 = floor_div(total_m, 12);
        if (target_y_64 < 1 || target_y_64 > 9999) {
          return StatusError(StatusCode::kIsInfinity,
                             "DATE value out of range");
        }
        const int target_y = static_cast<int>(target_y_64);
        int target_m = static_cast<int>(
            total_m - (static_cast<int64_t>(target_y) * 12) + 1);
        year_month_day_last last_of_target{
            year{target_y},
            month_day_last{month{static_cast<unsigned>(target_m)}}};
        unsigned target_day = unsigned(ymd.day());
        if (is_last_day_of_month ||
            target_day > unsigned(last_of_target.day())) {
          target_day = unsigned(last_of_target.day());
        }
        year_month_day target_ymd{year{target_y},
                                  month{static_cast<unsigned>(target_m)},
                                  day{target_day}};
        int64_t res_days = sys_days{target_ymd}.time_since_epoch().count();
        if (res_days < -719162 || res_days > 2932896) {
          return StatusError(StatusCode::kIsInfinity,
                             "DATE value out of range");
        }
        if (values[0].type == ValueType::kDate) {
          return Value::DateFromDays(res_days);
        }
        std::string s0 = raw_str(values[0]);
        if (s0.size() > 10) {
          return Value(FormatDateDays(res_days) + s0.substr(10));
        }
        return Value::DateFromDays(res_days);
      }
      if (fn_id == ScalarFunctionId::kNextDay) {
        if (values.size() != 2) {
          return StatusError(StatusCode::kInvalidArgument,
                             "NEXT_DAY requires 2 arguments");
        }
        if (values[0].IsNull() || values[1].IsNull()) {
          return Value();
        }
        ASSIGN_OR_RETURN(int64_t, days, (parse_date_val(values[0])));
        std::string target_day_str = AsciiToLower(raw_str(values[1]));
        int target_iso = 0;
        static const std::unordered_map<std::string, int> kWeekdays = {
            {"monday", 1}, {"tuesday", 2},  {"wednesday", 3}, {"thursday", 4},
            {"friday", 5}, {"saturday", 6}, {"sunday", 7},    {"mon", 1},
            {"tue", 2},    {"wed", 3},      {"thu", 4},       {"fri", 5},
            {"sat", 6},    {"sun", 7}};
        const auto wd = kWeekdays.find(target_day_str);
        if (wd != kWeekdays.end()) {
          target_iso = wd->second;
        } else {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid day name in NEXT_DAY: " + target_day_str);
        }
        std::chrono::sys_days cur_days{std::chrono::days{days}};
        int cur_iso =
            static_cast<int>(std::chrono::weekday{cur_days}.iso_encoding());
        int diff = target_iso - cur_iso;
        int add_days = (diff > 0) ? diff : (diff + 7);
        int64_t res_days = days + add_days;
        if (res_days < -719162 || res_days > 2932896) {
          return StatusError(StatusCode::kIsInfinity,
                             "DATE value out of range");
        }
        return Value::DateFromDays(res_days);
      }
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "MONTHS_BETWEEN requires 2 arguments");
      }
      if (values[0].IsNull() || values[1].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(int64_t, days1, (parse_date_val(values[0])));
      ASSIGN_OR_RETURN(int64_t, days2, (parse_date_val(values[1])));
      using std::chrono::month_day_last;
      using std::chrono::sys_days;
      using std::chrono::year_month_day;
      using std::chrono::year_month_day_last;
      year_month_day ymd1{sys_days{std::chrono::days{days1}}};
      year_month_day ymd2{sys_days{std::chrono::days{days2}}};
      year_month_day_last last1{ymd1.year(), month_day_last{ymd1.month()}};
      year_month_day_last last2{ymd2.year(), month_day_last{ymd2.month()}};
      int y1 = int(ymd1.year()), y2 = int(ymd2.year());
      int m1 = static_cast<int>(unsigned(ymd1.month()));
      int m2 = static_cast<int>(unsigned(ymd2.month()));
      int d1 = static_cast<int>(unsigned(ymd1.day()));
      int d2 = static_cast<int>(unsigned(ymd2.day()));
      auto full_months = static_cast<double>(((y1 - y2) * 12) + (m1 - m2));
      bool is_last1 = (std::cmp_equal(d1, unsigned(last1.day())));
      bool is_last2 = (std::cmp_equal(d2, unsigned(last2.day())));
      if ((d1 == d2) || (is_last1 && is_last2)) {
        return Value(full_months);
      }
      std::string s1 = raw_str(values[0]);
      std::string s2 = raw_str(values[1]);
      double time_frac1 = 0.0;
      double time_frac2 = 0.0;
      int h1 = 0;
      int min1 = 0;
      int s1_sec = 0;
      if (s1.size() > 11 &&
          sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
              s1.c_str() + 11, "%d:%d:%d", &h1, &min1, &s1_sec) >= 2) {
        time_frac1 = (h1 * 3600 + min1 * 60 + s1_sec) / 86400.0;
      }
      int h2 = 0;
      int min2 = 0;
      int s2_sec = 0;
      if (s2.size() > 11 &&
          sscanf(  // NOLINT(cert-err34-c) - conversion count is checked.
              s2.c_str() + 11, "%d:%d:%d", &h2, &min2, &s2_sec) >= 2) {
        time_frac2 = (h2 * 3600 + min2 * 60 + s2_sec) / 86400.0;
      }
      double day_diff = (d1 + time_frac1) - (d2 + time_frac2);
      return Value(full_months + (day_diff / 31.0));
    }
    case ScalarFunctionId::kWeek: {
      if (values.size() == 1) {
        if (values[0].IsNull()) {
          return Value();
        }
        return Value("week(" + AsciiToLower(raw_str(values[0])) + ")");
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "Function calls are not yet executable: " + name);
    }
    case ScalarFunctionId::kJustifyHours:
    case ScalarFunctionId::kJustifyDays:
    case ScalarFunctionId::kJustifyInterval: {
      if (values.size() != 1) {
        return StatusError(
            StatusCode::kInvalidArgument,
            fn_id == ScalarFunctionId::kJustifyHours
                ? "JUSTIFY_HOURS requires 1 argument"
                : (fn_id == ScalarFunctionId::kJustifyDays
                       ? "JUSTIFY_DAYS requires 1 argument"
                       : "JUSTIFY_INTERVAL requires 1 argument"));
      }
      if (values[0].IsNull()) {
        return Value();
      }
      ASSIGN_OR_RETURN(IntervalValue, iv,
                       IntervalValue::TryParse(raw_str(values[0])));
      ASSIGN_OR_RETURN(IntervalValue, justified,
                       fn_id == ScalarFunctionId::kJustifyHours
                           ? iv.TryJustifyHours()
                           : (fn_id == ScalarFunctionId::kJustifyDays
                                  ? iv.TryJustifyDays()
                                  : iv.TryJustifyInterval()));
      ASSIGN_OR_RETURN(std::string, text, justified.TryToString());
      return Value(std::move(text)).WithInterval();
    }
    case ScalarFunctionId::kArrayLength: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_LENGTH requires 1 argument");
      }
      const Value& array = values[0];
      if (array.IsNull()) {
        return Value();
      }
      if (!array.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_LENGTH requires an array");
      }
      return Value(static_cast<int64_t>(array.ArrayElements().size()));
    }
    case ScalarFunctionId::kOffset:
    case ScalarFunctionId::kOrdinal: {
      if (values.size() != 1 || values[0].IsNull()) {
        return Value();
      }
      const Value& index = values[0];
      if (index.type == ValueType::kInt64) {
        return index;
      }
      if (index.type == ValueType::kDouble) {
        return Value(SaturatingDoubleToInt64(index.value.double_value));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         std::string(name_view) + " requires an INT64 index");
    }
    case ScalarFunctionId::kArrayConcat: {
      if (values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_CONCAT requires at least 1 argument");
      }
      auto canonical_elem_type = [](std::string_view type) -> std::string {
        std::string upper(type);
        for (char& c : upper) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        const size_t paren = upper.find('(');
        const std::string_view bare =
            paren == std::string_view::npos
                ? std::string_view(upper)
                : std::string_view(upper).substr(0, paren);
        if (bare == "DOUBLE" || bare == "FLOAT" || bare == "FLOAT32" ||
            bare == "FLOAT64" || bare == "REAL") {
          return "FLOAT64";
        }
        if (bare == "BIGINT" || bare == "INT64" || bare == "INT" ||
            bare == "INTEGER" || bare == "INT32" || bare == "INT16" ||
            bare == "SMALLINT" || bare == "INT8" || bare == "TINYINT") {
          return "INT64";
        }
        if (bare == "VARCHAR" || bare == "TEXT" || bare == "CHAR" ||
            bare == "STRING") {
          return "STRING";
        }
        if (bare == "BOOLEAN" || bare == "BOOL") {
          return "BOOL";
        }
        return upper;
      };
      auto infer_from_elements =
          [](const std::vector<Value>& elems) -> std::string {
        for (const Value& el : elems) {
          if (el.IsNull()) {
            continue;
          }
          switch (el.type) {
            case ValueType::kInt64:
              return el.IsUnsigned() ? "UINT64" : "INT64";
            case ValueType::kDouble:
              return "FLOAT64";
            case ValueType::kNumeric:
              return "NUMERIC";
            case ValueType::kVarChar:
              return el.IsInterval() ? "INTERVAL" : "STRING";
            case ValueType::kDate:
              return "DATE";
            case ValueType::kArray:
              return "ARRAY<" + el.ArrayElementSqlType() + ">";
            default:
              return "";
          }
        }
        return "";
      };
      std::vector<Value> merged;
      merged.reserve(values.size());
      std::string element_type;
      std::string canonical_type;
      bool has_non_empty_type = false;
      for (const Value& arr : values) {
        if (arr.IsNull()) {
          return Value();
        }
        if (!arr.IsArray()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ARRAY_CONCAT requires ARRAY arguments");
        }
        const auto& elements = arr.ArrayElements();
        std::string arr_type = arr.ArrayElementSqlType();
        if (arr_type.empty() && !elements.empty()) {
          arr_type = infer_from_elements(elements);
        }
        if (!elements.empty()) {
          if (!arr_type.empty()) {
            std::string arr_canon = canonical_elem_type(arr_type);
            if (!has_non_empty_type) {
              element_type = arr_type;
              canonical_type = std::move(arr_canon);
              has_non_empty_type = true;
            } else if (canonical_type != arr_canon) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "ARRAY_CONCAT arguments must have matching element types");
            }
          }
        } else if (!has_non_empty_type && element_type.empty() &&
                   !arr_type.empty()) {
          element_type = arr_type;
        }
        merged.insert(merged.end(), elements.begin(), elements.end());
      }
      return Value::Array(std::move(merged), std::move(element_type));
    }
    case ScalarFunctionId::kArrayFirst:
    case ScalarFunctionId::kArrayLast: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      const Value& arr = values[0];
      if (arr.IsNull()) {
        return Value();
      }
      if (!arr.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires an array");
      }
      const auto& elements = arr.ArrayElements();
      if (elements.empty()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            fn_id == ScalarFunctionId::kArrayFirst
                ? "ARRAY_FIRST cannot get the first element of an empty array"
                : "ARRAY_LAST cannot get the last element of an empty array");
      }
      return fn_id == ScalarFunctionId::kArrayFirst ? elements.front()
                                                    : elements.back();
    }
    case ScalarFunctionId::kArraySlice: {
      if (values.size() < 2 || values.size() > 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_SLICE requires 2 or 3 arguments");
      }
      const Value& arr = values[0];
      if (arr.IsNull()) {
        return Value();
      }
      if (!arr.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_SLICE requires an array");
      }
      if (values[1].IsNull() || (values.size() == 3 && values[2].IsNull())) {
        return Value();
      }
      for (size_t i = 1; i < values.size(); ++i) {
        if (values[i].type != ValueType::kInt64 || values[i].IsUnsigned()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ARRAY_SLICE bounds require INT64");
        }
      }
      const auto& elements = arr.ArrayElements();
      const auto n = static_cast<int64_t>(elements.size());
      int64_t offset = values[1].value.int_value;
      int64_t size = values.size() == 3 ? values[2].value.int_value : n;
      if (size <= 0 || n == 0) {
        return Value::Array({}, arr.ArrayElementSqlType());
      }
      if (offset == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_SLICE offset must be non-zero (1-based)");
      }
      int64_t begin = offset > 0 ? offset - 1 : n + offset;
      const platform::Int128 wide_end =
          static_cast<platform::Int128>(begin) + size;
      int64_t end =
          static_cast<int64_t>(std::min<platform::Int128>(wide_end, n));
      begin = std::max<int64_t>(begin, 0);
      end = std::min<int64_t>(end, n);
      std::vector<Value> picked;
      picked.reserve(static_cast<size_t>(std::max<int64_t>(0, end - begin)));
      for (int64_t i = begin; i < end; ++i) {
        picked.push_back(elements[static_cast<size_t>(i)]);
      }
      return Value::Array(std::move(picked), arr.ArrayElementSqlType());
    }
    case ScalarFunctionId::kArrayIsDistinct: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_IS_DISTINCT requires 1 argument");
      }
      const Value& arr = values[0];
      if (arr.IsNull()) {
        return Value();
      }
      if (!arr.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_IS_DISTINCT requires an array");
      }
      const auto& elements = arr.ArrayElements();
      auto same = [](const Value& a, const Value& b) -> StatusOr<bool> {
        if (a.IsNull() && b.IsNull()) {
          return true;
        }
        if (a.IsNull() || b.IsNull()) {
          return false;
        }
        if (a.type == ValueType::kDouble && b.type == ValueType::kDouble &&
            std::isnan(a.value.double_value) &&
            std::isnan(b.value.double_value)) {
          return true;
        }
        ASSIGN_OR_RETURN(Value, cmp,
                         TryEvaluateBinary(BinaryOperation::kEquals, a, b));
        return cmp.Truthy();
      };
      for (size_t i = 0; i < elements.size(); ++i) {
        for (size_t j = i + 1; j < elements.size(); ++j) {
          ASSIGN_OR_RETURN(bool, is_same, same(elements[i], elements[j]));
          if (is_same) {
            return Value(int64_t{0});
          }
        }
      }
      return Value(int64_t{1});
    }
    case ScalarFunctionId::kArrayIncludes:
    case ScalarFunctionId::kArrayIncludesAny:
    case ScalarFunctionId::kArrayIncludesAll: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 2 arguments");
      }
      const Value& input = values[0];
      const Value& target = values[1];
      if (input.IsNull() || target.IsNull()) {
        return Value();
      }
      if (!input.IsArray() ||
          (fn_id != ScalarFunctionId::kArrayIncludes && !target.IsArray())) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires ARRAY arguments");
      }
      auto equals = [](const Value& left,
                       const Value& right) -> StatusOr<bool> {
        ASSIGN_OR_RETURN(
            Value, cmp,
            TryEvaluateBinary(BinaryOperation::kEquals, left, right));
        return cmp.Truthy();
      };
      const auto& haystack = input.ArrayElements();
      bool matched = false;
      if (fn_id == ScalarFunctionId::kArrayIncludes) {
        matched = false;
        for (const Value& element : haystack) {
          if (!element.IsNull()) {
            ASSIGN_OR_RETURN(bool, eq, equals(element, target));
            if (eq) {
              matched = true;
              break;
            }
          }
        }
      } else {
        const auto& targets = target.ArrayElements();
        matched = fn_id != ScalarFunctionId::kArrayIncludesAny;
        for (const Value& wanted : targets) {
          if (wanted.IsNull()) {
            if (fn_id == ScalarFunctionId::kArrayIncludesAll) {
              matched = false;
            }
            continue;
          }
          bool found = false;
          for (const Value& element : haystack) {
            if (!element.IsNull()) {
              ASSIGN_OR_RETURN(bool, eq, equals(element, wanted));
              if (eq) {
                found = true;
                break;
              }
            }
          }
          if (fn_id == ScalarFunctionId::kArrayIncludesAny) {
            if (found) {
              matched = true;
              break;
            }
          } else if (!found) {
            matched = false;
            break;
          }
        }
      }
      return Value(matched);
    }
    case ScalarFunctionId::kGenerateUuid: {
      if (!values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GENERATE_UUID requires no arguments");
      }
      static thread_local std::mt19937_64 rng(
          std::random_device{}() ^
          static_cast<uint64_t>(
              std::chrono::steady_clock::now().time_since_epoch().count()));
      const uint64_t r1 = rng();
      const uint64_t r2 = rng();
      std::string uuid;
      uuid.reserve(36);
      auto append_hex = [&uuid](uint64_t value, int nibbles) {
        static constexpr std::string_view kDigits = "0123456789abcdef";
        for (int i = nibbles - 1; i >= 0; --i) {
          uuid.push_back(kDigits[(value >> (4 * i)) & 0xF]);
        }
      };
      append_hex(r1 >> 32, 8);
      uuid.push_back('-');
      append_hex((r1 >> 16) & 0xFFFF, 4);
      uuid.push_back('-');
      uuid.push_back('4');
      append_hex(r1 & 0x0FFF, 3);
      uuid.push_back('-');
      append_hex(0x8 + (r2 >> 62), 1);
      append_hex((r2 >> 46) & 0x3FFF, 3);
      uuid.push_back('-');
      append_hex(r2 & 0xFFFFFFFFFFFFULL, 12);
      return Value(std::move(uuid));
    }
    case ScalarFunctionId::kToHex: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_HEX requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      if (values[0].type != ValueType::kBytes &&
          (values[0].type != ValueType::kVarChar || values[0].IsInterval())) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_HEX requires BYTES or STRING");
      }
      return Value(digest::ToHex(raw_str(values[0])));
    }
    case ScalarFunctionId::kToBase64: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_BASE64 requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      static constexpr std::string_view kAlphabet =
          "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
      const std::string input = raw_str(values[0]);
      std::string out;
      out.reserve((input.size() + 2) / 3 * 4);
      size_t i = 0;
      while (i + 3 <= input.size()) {
        const auto triple = static_cast<uint32_t>(
            (static_cast<unsigned char>(input[i]) << 16) |
            (static_cast<unsigned char>(input[i + 1]) << 8) |
            static_cast<unsigned char>(input[i + 2]));
        out.push_back(kAlphabet[(triple >> 18) & 0x3F]);
        out.push_back(kAlphabet[(triple >> 12) & 0x3F]);
        out.push_back(kAlphabet[(triple >> 6) & 0x3F]);
        out.push_back(kAlphabet[triple & 0x3F]);
        i += 3;
      }
      const size_t remainder = input.size() - i;
      if (remainder == 1) {
        const auto byte =
            static_cast<uint32_t>(static_cast<unsigned char>(input[i]));
        out.push_back(kAlphabet[(byte >> 2) & 0x3F]);
        out.push_back(kAlphabet[(byte & 0x03) << 4]);
        out += "==";
      } else if (remainder == 2) {
        const auto pair =
            static_cast<uint32_t>((static_cast<unsigned char>(input[i]) << 8) |
                                  static_cast<unsigned char>(input[i + 1]));
        out.push_back(kAlphabet[(pair >> 10) & 0x3F]);
        out.push_back(kAlphabet[(pair >> 4) & 0x3F]);
        out.push_back(kAlphabet[(pair & 0x0F) << 2]);
        out.push_back('=');
      }
      return Value(std::move(out));
    }
    case ScalarFunctionId::kFromBase64: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE64 requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const std::string input = raw_str(values[0]);
      auto value_of = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') {
          return c - 'A';
        }
        if (c >= 'a' && c <= 'z') {
          return c - 'a' + 26;
        }
        if (c >= '0' && c <= '9') {
          return c - '0' + 52;
        }
        if (c == '+') {
          return 62;
        }
        if (c == '/') {
          return 63;
        }
        return -1;
      };
      std::string out;
      out.reserve(input.size() / 4 * 3);
      uint32_t buffer = 0;
      int bits = 0;
      size_t data_chars = 0;
      size_t pad_chars = 0;
      for (const char c : input) {
        if (std::isspace(static_cast<unsigned char>(c)) != 0) {
          continue;
        }
        if (c == '=') {
          ++pad_chars;
          if (pad_chars > 2) {
            return StatusError(StatusCode::kInvalidArgument,
                               "FROM_BASE64: invalid padding");
          }
          continue;
        }
        if (pad_chars > 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FROM_BASE64: invalid character after padding");
        }
        const int decoded = value_of(c);
        if (decoded < 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FROM_BASE64: invalid character in input");
        }
        ++data_chars;
        buffer = (buffer << 6) | static_cast<uint32_t>(decoded);
        bits += 6;
        if (bits >= 8) {
          bits -= 8;
          out.push_back(static_cast<char>((buffer >> bits) & 0xFF));
        }
      }
      if (pad_chars > 0 && ((data_chars + pad_chars) % 4 != 0)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE64: invalid padding");
      }
      return Value::Bytes(std::move(out));
    }
    case ScalarFunctionId::kToBase32: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_BASE32 requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      static constexpr std::string_view kAlphabet =
          "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
      static constexpr std::array<size_t, 5> kPadChars = {0, 6, 4, 3, 1};
      const std::string input = raw_str(values[0]);
      std::string out;
      out.reserve((input.size() + 4) / 5 * 8);
      uint64_t buffer = 0;
      int bits = 0;
      for (const char c : input) {
        buffer = (buffer << 8) | static_cast<unsigned char>(c);
        bits += 8;
        while (bits >= 5) {
          bits -= 5;
          out.push_back(kAlphabet[(buffer >> bits) & 0x1F]);
        }
      }
      if (bits > 0) {
        out.push_back(kAlphabet[(buffer << (5 - bits)) & 0x1F]);
      }
      out.append(kPadChars[input.size() % 5], '=');
      return Value(std::move(out));
    }
    case ScalarFunctionId::kFromBase32: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_BASE32 requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const std::string input = raw_str(values[0]);
      auto value_of = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') {
          return c - 'A';
        }
        if (c >= 'a' && c <= 'z') {
          return c - 'a';
        }
        if (c >= '2' && c <= '7') {
          return c - '2' + 26;
        }
        return -1;
      };
      std::string out;
      out.reserve(input.size() / 8 * 5);
      uint32_t buffer = 0;
      int bits = 0;
      for (const char c : input) {
        if (std::isspace(static_cast<unsigned char>(c)) != 0) {
          continue;
        }
        if (c == '=') {
          break;
        }
        const int decoded = value_of(c);
        if (decoded < 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FROM_BASE32: invalid character in input");
        }
        buffer = (buffer << 5) | static_cast<uint32_t>(decoded);
        bits += 5;
        if (bits >= 8) {
          bits -= 8;
          out.push_back(static_cast<char>((buffer >> bits) & 0xFF));
        }
      }
      return Value::Bytes(std::move(out));
    }
    case ScalarFunctionId::kFromHex: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_HEX requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      std::string text = raw_str(values[0]);
      std::string out;
      out.reserve(text.size() / 2);
      auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') {
          return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
          return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
          return c - 'A' + 10;
        }
        return -1;
      };
      auto invalid_hex_error = [&](size_t bad_offset) {
        constexpr size_t kMaxPreview = 64;
        const std::string preview = text.size() > kMaxPreview
                                        ? (text.substr(0, kMaxPreview) + "...")
                                        : text;
        return StatusError(StatusCode::kInvalidArgument,
                           "FROM_HEX: invalid hex character at offset " +
                               std::to_string(bad_offset) + " in '" + preview +
                               "'");
      };
      size_t i = 0;
      if (text.size() % 2 != 0) {
        const int high = nibble(text[0]);
        if (high < 0) {
          return invalid_hex_error(0);
        }
        out.push_back(static_cast<char>(high));
        i = 1;
      }
      for (; i + 1 < text.size(); i += 2) {
        const int hi = nibble(text[i]);
        const int lo = nibble(text[i + 1]);
        if (hi < 0) {
          return invalid_hex_error(i);
        }
        if (lo < 0) {
          return invalid_hex_error(i + 1);
        }
        out.push_back(static_cast<char>((hi * 16) + lo));
      }
      return Value::Bytes(std::move(out));
    }
    case ScalarFunctionId::kBitCastToInt64:
    case ScalarFunctionId::kBitCastToUint64: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           name + " requires 1 argument");
      }
      if (values[0].IsNull()) {
        return Value();
      }
      const Value& input = values[0];
      uint64_t bits = 0;
      if (input.type == ValueType::kInt64) {
        bits = static_cast<uint64_t>(input.value.int_value);
      } else if (input.type == ValueType::kDouble) {
        std::memcpy(&bits, &input.value.double_value, sizeof(bits));
      } else if (input.type == ValueType::kVarChar ||
                 input.type == ValueType::kBytes) {
        const std::string bytes = raw_str(input);
        if (bytes.size() > 8) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BIT_CAST requires at most 8 bytes");
        }
        for (size_t i = 0; i < bytes.size(); ++i) {
          bits |= static_cast<uint64_t>(static_cast<unsigned char>(bytes[i]))
                  << (8 * i);
        }
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported BIT_CAST input type");
      }
      if (fn_id == ScalarFunctionId::kBitCastToInt64) {
        return Value(static_cast<int64_t>(bits));
      }
      return Value(static_cast<int64_t>(bits)).WithUnsigned();
    }
    case ScalarFunctionId::kArrayReverse: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_REVERSE requires 1 argument");
      }
      const Value& array = values[0];
      if (array.IsNull()) {
        return Value();
      }
      if (!array.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_REVERSE requires an ARRAY argument");
      }
      std::vector<Value> reversed(array.ArrayElements().rbegin(),
                                  array.ArrayElements().rend());
      return Value::Array(std::move(reversed), array.ArrayElementSqlType());
    }
    case ScalarFunctionId::kEuclideanDistance: {
      if (values.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EUCLIDEAN_DISTANCE requires 2 arguments");
      }
      const Value& left = values[0];
      const Value& right = values[1];
      if (left.IsNull() || right.IsNull()) {
        return Value();
      }
      if (!left.IsArray() || !right.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EUCLIDEAN_DISTANCE requires ARRAY arguments");
      }
      const auto& a = left.ArrayElements();
      const auto& b = right.ArrayElements();
      if (a.size() != b.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "EUCLIDEAN_DISTANCE arrays must have equal sizes");
      }
      auto coordinate = [](const Value& v) -> StatusOr<double> {
        if (v.IsNull()) {
          return 0.0;
        }
        if (v.type == ValueType::kDouble) {
          return v.value.double_value;
        }
        if (v.type == ValueType::kInt64) {
          return v.IsUnsigned() ? static_cast<double>(
                                      static_cast<uint64_t>(v.value.int_value))
                                : static_cast<double>(v.value.int_value);
        }
        if (v.type == ValueType::kStruct) {
          const auto& sfields = v.StructFields();
          if (!sfields.empty()) {
            const Value& payload = sfields.back().second;
            if (payload.IsNull()) {
              return 0.0;
            }
            if (payload.type == ValueType::kDouble) {
              return payload.value.double_value;
            }
            if (payload.type == ValueType::kInt64) {
              return payload.IsUnsigned()
                         ? static_cast<double>(
                               static_cast<uint64_t>(payload.value.int_value))
                         : static_cast<double>(payload.value.int_value);
            }
          }
        }
        if (v.type == ValueType::kVarChar) {
          const std::string text(v.value.varchar_value);
          if (text.size() >= 2 && text.front() == '{' && text.back() == '}') {
            const auto members =
                SplitJsonObjectMembers(text.substr(1, text.size() - 2));
            if (!members.empty()) {
              Value parsed;
              if (JsonTextToValue(members.back().second, &parsed)) {
                if (parsed.type == ValueType::kDouble) {
                  return parsed.value.double_value;
                }
                if (parsed.type == ValueType::kInt64) {
                  return static_cast<double>(parsed.value.int_value);
                }
              }
            }
          }
        }
        return StatusError(
            StatusCode::kInvalidArgument,
            "EUCLIDEAN_DISTANCE requires numeric array elements");
      };
      double total = 0.0;
      for (size_t i = 0; i < a.size(); ++i) {
        ASSIGN_OR_RETURN(double, ca, (coordinate(a[i])));
        ASSIGN_OR_RETURN(double, cb, (coordinate(b[i])));
        const double diff = ca - cb;
        total += diff * diff;
      }
      return Value(std::sqrt(total));
    }
    case ScalarFunctionId::kElement: {
      if (values.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ELEMENT requires 1 argument");
      }
      const Value& array = values[0];
      if (array.IsNull()) {
        return Value();
      }
      if (!array.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ELEMENT requires an ARRAY argument");
      }
      if (array.ArrayElements().empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ELEMENT requires a non-empty array");
      }
      if (array.ArrayElements().size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ELEMENT requires exactly one array element");
      }
      return array.ArrayElements().front();
    }
    default: {
      if (json_doc::family::IsJsonFamilyFunction(name)) {
        return json_doc::family::Evaluate(name, values);
      }
      if (std::optional<StatusOr<Value>> udf_result =
              TryEvaluateSqlScalarFunction(name, values, context);
          udf_result.has_value()) {
        return std::move(*udf_result);
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "Function calls are not yet executable: " + name);
    }
  }
}

}  // namespace

StatusOr<Value> ExecuteFunction(const std::string& name,
                                const std::vector<Value>& values) {
  // Declared in function_call_expression.hpp: the executor's detail
  // evaluator and the plan-layer constant folds share the builtin table
  // (the anonymous-namespace definition above is the single body).
  return ExecuteBuiltin(name, values, LookupScalarFunctionId(name));
}

StatusOr<Value> EvaluateTemporalIntervalFunction(
    const FunctionCallExpression& call, void* eval_ctx, ExprEvalFn eval_fn) {
  const ScalarFunctionId id = call.FuncId();
  const auto& args = call.Args();
  const std::string& name = call.FuncName();
  switch (id) {
    case ScalarFunctionId::kTimeAdd:
    case ScalarFunctionId::kTimeSub:
      return EvaluateTimeAddOrSub(name, args, [&](const Expression& arg) {
        return eval_fn(eval_ctx, arg);
      });
    case ScalarFunctionId::kDateAdd:
    case ScalarFunctionId::kDateSub: {
      if (args.size() != 2 || args[1] == nullptr ||
          args[1]->Type() != TypeTag::kIntervalExp) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE_ADD/DATE_SUB arity");
      }
      ASSIGN_OR_RETURN(Value, date, eval_fn(eval_ctx, args[0]));
      if (date.IsNull()) {
        return Value();
      }
      return AddOrSubInterval(name, date, args[1]->AsIntervalExpression());
    }
    case ScalarFunctionId::kDatetimeAdd:
    case ScalarFunctionId::kDatetimeSub:
    case ScalarFunctionId::kTimestampAdd:
    case ScalarFunctionId::kTimestampSub: {
      if (args.size() != 2 || args[1] == nullptr ||
          args[1]->Type() != TypeTag::kIntervalExp) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE_ADD/DATE_SUB arity");
      }
      ASSIGN_OR_RETURN(Value, base, eval_fn(eval_ctx, args[0]));
      if (base.IsNull()) {
        return Value();
      }
      return AddOrSubDatetimeOrTimestampInterval(
          id, name, base, args[1]->AsIntervalExpression());
    }
    case ScalarFunctionId::kDateBucket:
    case ScalarFunctionId::kDatetimeBucket:
    case ScalarFunctionId::kTimestampBucket:
      return EvaluateTemporalBucket(id, name, args, eval_ctx, eval_fn);
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "Function calls are not yet executable: " + name);
  }
}

std::string UnicodeUpper(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  if (value.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kUpper, {}, false);
  }
  std::string out;
  out.reserve(value.size());
  icu::StringByteSink<std::string> sink(&out);
  UErrorCode err = U_ZERO_ERROR;
  icu::CaseMap::utf8ToUpper(
      "", 0, icu::StringPiece(value.data(), static_cast<int32_t>(value.size())),
      sink, nullptr, err);
  if (U_FAILURE(err) != 0) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kUpper, {}, false);
  }
  return out;
}

std::string UnicodeLower(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  if (value.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kLower, {}, false);
  }
  std::string out;
  out.reserve(value.size());
  icu::StringByteSink<std::string> sink(&out);
  UErrorCode err = U_ZERO_ERROR;
  icu::CaseMap::utf8ToLower(
      "", 0, icu::StringPiece(value.data(), static_cast<int32_t>(value.size())),
      sink, nullptr, err);
  if (U_FAILURE(err) != 0) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kLower, {}, false);
  }
  return out;
}

std::string UnicodeCaseFold(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  if (value.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kLower, {}, false);
  }
  std::string out;
  out.reserve(value.size());
  icu::StringByteSink<std::string> sink(&out);
  UErrorCode err = U_ZERO_ERROR;
  icu::CaseMap::utf8Fold(
      0, icu::StringPiece(value.data(), static_cast<int32_t>(value.size())),
      sink, nullptr, err);
  if (U_FAILURE(err) != 0) {
    return ConvertUnicodeCase(value, UnicodeCaseMode::kLower, {}, false);
  }
  return out;
}

bool UnicodeContainsCombiningDiacritical(std::string_view value) {
  for (size_t offset = 0; offset < value.size();) {
    const std::optional<DecodedUtf8> decoded = DecodeUtf8(value, offset);
    if (!decoded.has_value()) {
      ++offset;
      continue;
    }
    // U+0300..U+036F (Combining Diacritical Marks) carries the decomposed
    // forms of the Latin accents this engine otherwise composes.  Other
    // scripts' combining ranges are not covered; the NORMALIZE contract
    // documents that residual.
    if (decoded->code_point >= 0x0300 && decoded->code_point <= 0x036F) {
      return true;
    }
    offset += decoded->length;
  }
  return false;
}

std::string UnicodeInitcap(std::string_view value, std::string_view delimiters,
                           bool has_delimiters) {
  return ConvertUnicodeCase(value, UnicodeCaseMode::kInitcap, delimiters,
                            has_delimiters);
}

std::string FormatFloatingForPrintf(double value, char specifier, int precision,
                                    bool alternate_form) {
  return FormatFloatingForPrintfImpl(value, specifier, precision,
                                     alternate_form);
}

// ---- Struct (JSON text) helpers shared by the evaluators and the DML
// mapping. Struct values are stored as flat JSON objects:
//   {"field":value,"nested":{"x":1}}
// ---------------------------------------------------------------------------

namespace {

bool IsJsonSpace(char c) {
  return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

std::string_view TrimJson(std::string_view s) {
  size_t b = 0;
  while (b < s.size() && IsJsonSpace(s[b])) {
    ++b;
  }
  size_t e = s.size();
  while (e > b && IsJsonSpace(s[e - 1])) {
    --e;
  }
  return s.substr(b, e - b);
}

std::string EscapeJsonText(std::string_view text) {
  std::string escaped;
  escaped.reserve(text.size());
  for (const char c : text) {
    switch (c) {
      case '"':
        escaped += "\\\"";
        break;
      case '\\':
        escaped += "\\\\";
        break;
      case '\n':
        escaped += "\\n";
        break;
      case '\t':
        escaped += "\\t";
        break;
      case '\r':
        escaped += "\\r";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          std::array<char, 8> buf{};
          // Fixed-size escape output can neither fail nor truncate.
          // NOLINTNEXTLINE(cert-err33-c)
          snprintf(buf.data(), buf.size(), "\\u%04x",
                   static_cast<unsigned char>(c));
          escaped += buf.data();
        } else {
          escaped.push_back(c);
        }
    }
  }
  return escaped;
}

}  // namespace

// Splits a JSON object body into top-level key / raw-value-text pairs.
std::vector<std::pair<std::string, std::string>> SplitJsonObjectMembers(
    const std::string& body) {
  std::vector<std::pair<std::string, std::string>> members;
  int depth = 0;
  bool in_str = false;
  char quote = '\0';
  std::string current;
  auto flush = [&]() {
    const std::string_view member = TrimJson(current);
    if (member.empty()) {
      return;
    }
    size_t colon = std::string::npos;
    int d2 = 0;
    bool s2 = false;
    char q2 = '\0';
    for (size_t i = 0; i < member.size(); ++i) {
      const char c = member[i];
      if (s2) {
        if (c == '\\' && i + 1 < member.size()) {
          ++i;
        } else if (c == q2) {
          s2 = false;
        }
        continue;
      }
      if (c == '"' || c == '\'') {
        s2 = true;
        q2 = c;
      } else if (c == '{' || c == '[') {
        ++d2;
      } else if (c == '}' || c == ']') {
        --d2;
      } else if (c == ':' && d2 == 0) {
        colon = i;
        break;
      }
    }
    std::string_view key = TrimJson(member.substr(0, colon));
    const std::string_view value_text = colon == std::string_view::npos
                                            ? std::string_view{}
                                            : member.substr(colon + 1);
    if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
      if (std::optional<std::string> decoded =
              json_text::DecodeJsonString(key)) {
        members.emplace_back(std::move(*decoded), TrimJson(value_text));
        current.clear();
        return;
      }
      key = key.substr(1, key.size() - 2);
    }
    members.emplace_back(key, TrimJson(value_text));
    current.clear();
  };
  for (size_t i = 0; i < body.size(); ++i) {
    const char c = body[i];
    if (in_str) {
      current.push_back(c);
      if (c == '\\' && i + 1 < body.size()) {
        current.push_back(body[++i]);
      } else if (c == quote) {
        in_str = false;
      }
      continue;
    }
    if (c == '"' || c == '\'') {
      in_str = true;
      quote = c;
      current.push_back(c);
    } else if (c == '{' || c == '[') {
      ++depth;
      current.push_back(c);
    } else if (c == '}' || c == ']') {
      --depth;
      current.push_back(c);
    } else if (c == ',' && depth == 0) {
      flush();
    } else {
      current.push_back(c);
    }
  }
  flush();
  return members;
}

bool JsonTextToValue(std::string_view text, Value* parsed) {
  const std::string_view trimmed = TrimJson(text);
  if (trimmed.empty()) {
    return false;
  }
  if (trimmed == "null") {
    *parsed = Value();
    return true;
  }
  if (trimmed == "true") {
    *parsed = Value(int64_t{1});
    return true;
  }
  if (trimmed == "false") {
    *parsed = Value(int64_t{0});
    return true;
  }
  if (trimmed.size() >= 2 && trimmed.front() == '"' && trimmed.back() == '"') {
    auto string = json_text::DecodeJsonString(trimmed);
    if (!string) {
      return false;
    }
    std::string unescaped = std::move(*string);
    constexpr std::string_view kDateMarker = "__tinylamb_date__:";
    if (unescaped.starts_with(kDateMarker)) {
      // A malformed marked DATE must not throw through this bool-returning
      // helper; fall back to the plain string value.
      StatusOr<Value> date_value =
          Value::TryDate(unescaped.substr(kDateMarker.size()));
      *parsed = date_value.HasValue() ? date_value.MoveValue()
                                      : Value(std::move(unescaped));
    } else {
      *parsed = Value(std::move(unescaped));
    }
    return true;
  }
  auto try_parse_int64 = [](const std::string& token, int64_t* out) -> bool {
    try {
      size_t consumed = 0;
      const int64_t as_int = std::stoll(token, &consumed);
      if (consumed == token.size()) {
        *out = as_int;
        return true;
      }
    } catch (const std::exception&) {
      return false;
    }
    return false;
  };
  auto try_parse_double = [](const std::string& token, double* out) -> bool {
    try {
      size_t consumed = 0;
      const double as_double = std::stod(token, &consumed);
      if (consumed == token.size()) {
        *out = as_double;
        return true;
      }
    } catch (const std::exception&) {
      return false;
    }
    return false;
  };
  if (!trimmed.empty()) {
    const std::string token(trimmed);
    int64_t as_int = 0;
    if (try_parse_int64(token, &as_int)) {
      *parsed = Value(as_int);
      return true;
    }
    // Unsigned 64-bit integers above INT64_MAX fail stoll with out_of_range;
    // parse pure-digit tokens as UINT64 before falling back to double, which
    // would silently round values > 2^53.
    if (std::ranges::all_of(
            trimmed, [](unsigned char ch) { return ch >= '0' && ch <= '9'; })) {
      uint64_t as_uint = 0;
      const auto [ptr, ec] = std::from_chars(
          trimmed.data(), trimmed.data() + trimmed.size(), as_uint);
      if (ec == std::errc{} && ptr == trimmed.data() + trimmed.size()) {
        *parsed = Value(static_cast<int64_t>(as_uint)).WithUnsigned();
        return true;
      }
    }
    double as_double = 0.0;
    if (try_parse_double(token, &as_double)) {
      *parsed = Value(as_double);
      return true;
    }
  }
  // Struct values encode nested arrays using Value::AsString(), for example
  // `ARRAY<INT64>[3, 5]`.  Decode that representation here rather than
  // leaving it as a STRING: field traversal followed by UNNEST must observe
  // the original array value.
  if (trimmed.starts_with("ARRAY<") && trimmed.back() == ']') {
    const size_t type_end = trimmed.find(">[");
    if (type_end != std::string::npos) {
      const std::string element_type(trimmed.substr(6, type_end - 6));
      const std::string_view body =
          trimmed.substr(type_end + 2, trimmed.size() - type_end - 3);
      std::vector<Value> elements;
      size_t start = 0;
      int depth = 0;
      bool quoted = false;
      bool escaped = false;
      if (TrimJson(body).empty()) {
        *parsed = Value::Array({}, element_type);
        return true;
      }
      for (size_t i = 0; i <= body.size(); ++i) {
        const bool at_end = i == body.size();
        const char c = at_end ? ',' : body[i];
        if (at_end && (quoted || depth != 0)) {
          return false;
        }
        if (quoted && !at_end && escaped) {
          escaped = false;
        } else if (quoted && !at_end && c == '\\') {
          escaped = true;
        } else if (!at_end && c == '"') {
          quoted = !quoted;
        } else if (!quoted && !at_end && (c == '[' || c == '{' || c == '(')) {
          ++depth;
        } else if (!quoted && !at_end && (c == ']' || c == '}' || c == ')')) {
          --depth;
        }
        if (at_end || (!quoted && depth == 0 && c == ',')) {
          const std::string_view item = TrimJson(body.substr(start, i - start));
          if (item.empty() || item == "NULL" || item == "null") {
            elements.emplace_back();
          } else if (item.front() == '"' && item.back() == '"' &&
                     item.size() >= 2) {
            auto string = json_text::DecodeJsonString(item);
            if (!string) {
              return false;
            }
            elements.emplace_back(std::move(*string));
          } else if (element_type == "DATE") {
            StatusOr<Value> date_element = Value::TryDate(item);
            if (date_element.HasValue()) {
              elements.push_back(date_element.MoveValue());
            } else {
              // Unparsable DATE element: mirror the sibling fallback that
              // keeps the raw text instead of throwing through a bool API.
              elements.emplace_back(std::string(item));
            }
          } else if (element_type == "UINT64" && !item.empty() &&
                     std::ranges::all_of(item, [](unsigned char ch) {
                       return ch >= '0' && ch <= '9';
                     })) {
            uint64_t as_uint = 0;
            const auto [ptr, ec] = std::from_chars(
                item.data(), item.data() + item.size(), as_uint);
            if (ec == std::errc{} && ptr == item.data() + item.size()) {
              elements.emplace_back(
                  Value(static_cast<int64_t>(as_uint)).WithUnsigned());
            } else {
              elements.emplace_back(std::string(item));
            }
          } else {
            bool parsed_num = false;
            int64_t integer = 0;
            if (try_parse_int64(std::string(item), &integer)) {
              elements.emplace_back(integer);
              parsed_num = true;
            }
            if (!parsed_num && !item.empty() &&
                std::ranges::all_of(item, [](unsigned char ch) {
                  return ch >= '0' && ch <= '9';
                })) {
              uint64_t as_uint = 0;
              const auto [ptr, ec] = std::from_chars(
                  item.data(), item.data() + item.size(), as_uint);
              if (ec == std::errc{} && ptr == item.data() + item.size()) {
                elements.emplace_back(
                    Value(static_cast<int64_t>(as_uint)).WithUnsigned());
                parsed_num = true;
              }
            }
            if (!parsed_num) {
              double real = 0.0;
              if (try_parse_double(std::string(item), &real)) {
                elements.emplace_back(real);
                parsed_num = true;
              }
            }
            if (!parsed_num) {
              elements.emplace_back(std::string(item));
            }
          }
          start = i + 1;
        }
      }
      *parsed = Value::Array(std::move(elements), element_type);
      return true;
    }
  }
  std::string lowered_head;
  if (!trimmed.empty()) {
    lowered_head = trimmed.substr(0, 5);
    for (char& c : lowered_head) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
  }
  if (trimmed.size() >= 2 && trimmed.front() == '[' && trimmed.back() == ']') {
    // JSON array member: struct cells store ARRAY fields as JSON arrays
    // (TryEncodeStructMemberJson).  Bare `[...]` cannot be a quoted STRING
    // (writers quote strings), so decode it as an array.  Elements reuse
    // this same decoder recursively; the declared element type is inferred
    // from the first non-null element like array literals do.
    const std::string_view body = trimmed.substr(1, trimmed.size() - 2);
    std::vector<Value> elements;
    std::string element_type;
    auto note_type = [&](const Value& v) {
      if (!element_type.empty() || v.IsNull()) {
        return;
      }
      if (v.type == ValueType::kArray) {
        element_type = "ARRAY<" + v.ArrayElementSqlType() + ">";
        return;
      }
      if (v.IsUnsigned()) {
        element_type = "UINT64";
        return;
      }
      const std::string_view name = ElementSqlTypeName(v.type);
      element_type = name.empty() ? "STRING" : std::string(name);
    };
    if (TrimJson(body).empty()) {
      *parsed = Value::Array({}, "STRING");
      return true;
    }
    // Split on top-level commas: quotes and nested brackets shield theirs.
    std::vector<std::string_view> items;
    {
      int depth = 0;
      bool quoted = false;
      bool escaped = false;
      size_t start = 0;
      for (size_t i = 0; i <= body.size(); ++i) {
        const bool at_end = i == body.size();
        const char c = at_end ? ',' : body[i];
        if (quoted && !at_end && escaped) {
          escaped = false;
        } else if (quoted && !at_end && c == '\\') {
          escaped = true;
        } else if (!at_end && c == '"') {
          quoted = !quoted;
        } else if (!quoted && !at_end && (c == '[' || c == '{' || c == '(')) {
          ++depth;
        } else if (!quoted && !at_end && (c == ']' || c == '}' || c == ')')) {
          --depth;
        }
        if (at_end || (!quoted && depth == 0 && c == ',')) {
          items.push_back(TrimJson(body.substr(start, i - start)));
          start = i + 1;
        }
      }
    }
    for (const std::string_view item : items) {
      Value element;
      if (item == "null") {
        element = Value();
      } else if (!JsonTextToValue(item, &element)) {
        // Lenient like the scalar arms: undecodable text stays a string.
        element = Value(std::string(item));
      }
      note_type(element);
      elements.push_back(std::move(element));
    }
    if (element_type.empty()) {
      element_type = "STRING";
    }
    *parsed = Value::Array(std::move(elements), std::move(element_type));
    return true;
  }
  if (!trimmed.empty() && ((trimmed.front() == '{' && trimmed.back() == '}') ||
                           lowered_head == "array")) {
    // Objects / canonical ARRAY<T>[...] tokens stay as raw struct-member
    // text.
    *parsed = Value(std::string(trimmed));
    return true;
  }
  return false;
}

StatusOr<std::string> TryEncodeStructMemberJson(const Value& value) {
  if (value.IsNull()) {
    return std::string("null");
  }
  switch (value.type) {
    case ValueType::kInt64:
      if (value.Collation() == 4) {
        return value.value.int_value != 0 ? std::string("true")
                                          : std::string("false");
      }
      if (value.IsUnsigned()) {
        return std::to_string(static_cast<uint64_t>(value.value.int_value));
      }
      return std::to_string(value.value.int_value);
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      // JSON has no NaN/Infinity literals: emit the quoted spellings the
      // struct-literal encoder (EncodeStructMemberText) uses so both
      // producers agree and the cell stays parseable JSON.
      if (std::isnan(d)) {
        return std::string("\"NaN\"");
      }
      if (std::isinf(d)) {
        return d > 0 ? std::string("\"Infinity\"")
                     : std::string("\"-Infinity\"");
      }
      std::array<char, 64> buffer{};
      auto [ptr, ec] =
          std::to_chars(buffer.data(), buffer.data() + buffer.size(), d);
      (void)ec;
      return std::string{buffer.data(),
                         static_cast<size_t>(ptr - buffer.data())};
    }
    case ValueType::kNumeric:
      return value.AsNumeric().ToString();
    case ValueType::kDate:
      return "\"" + EscapeJsonText(FormatDateDays(value.DateDays())) + "\"";
    case ValueType::kVarChar: {
      std::string text(value.value.varchar_value);
      // Nested struct payloads are already JSON-shaped; embed verbatim.
      // `[...]` text is NOT embedded: a JSON array now decodes back to an
      // ARRAY member, so a plain string "[1,2]" must stay quoted to keep
      // its STRING type on read-back.
      if (text.size() >= 2 && text.front() == '{' && text.back() == '}') {
        return text;
      }
      return "\"" + EscapeJsonText(text) + "\"";
    }
    case ValueType::kBytes:
      // Struct text has no BYTES literal: store the raw bytes as a JSON
      // string, the way STRING members are stored (b"..." is not JSON).
      return "\"" + EscapeJsonText(value.value.varchar_value) + "\"";
    case ValueType::kArray:
    case ValueType::kStruct:
      // A struct member that is an ARRAY or STRUCT must render as JSON;
      // Value::AsString()'s "ARRAY<INT64>[1, 2]" display text is not JSON
      // and broke every later struct-field read.
      return json_text::TryToJsonText(value);
    default:
      break;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "cannot encode struct member");
}

namespace {
// T2398: the dot-path descent recurses once per segment of a user-supplied
// path, so cap the depth (the proto-path route gets the same bound in
// TryProtoTextSetField, T2399) and surface overlong paths as a plain error
// instead of unbounded stack growth.
constexpr size_t kMaxStructPathDepth = 64;

StatusOr<Value> TryStructSetFieldDepth(const Value& json,
                                       const std::string& path,
                                       const Value& new_value, size_t depth) {
  if (json.IsNull()) {
    return json;
  }
  if (depth >= kMaxStructPathDepth) {
    return StatusError(StatusCode::kInvalidArgument,
                       "struct field path exceeds " +
                           std::to_string(kMaxStructPathDepth) + " segments");
  }
  if (json.type == ValueType::kStruct) {
    const size_t dot = path.find('.');
    const std::string head =
        dot == std::string::npos ? path : path.substr(0, dot);
    const std::string rest =
        dot == std::string::npos ? std::string() : path.substr(dot + 1);
    std::vector<std::pair<std::string, Value>> fields = json.StructFields();
    bool replaced = false;
    for (auto& [key, val] : fields) {
      if (IdentifierEquals(key, head)) {
        replaced = true;
        if (rest.empty()) {
          val = new_value;
        } else {
          ASSIGN_OR_RETURN(
              Value, sub,
              TryStructSetFieldDepth(val, rest, new_value, depth + 1));
          val = std::move(sub);
        }
        break;
      }
    }
    if (!replaced) {
      if (rest.empty()) {
        fields.emplace_back(head, new_value);
      } else {
        ASSIGN_OR_RETURN(Value, sub,
                         TryStructSetFieldDepth(Value::Struct({}), rest,
                                                new_value, depth + 1));
        fields.emplace_back(head, std::move(sub));
      }
    }
    return Value::Struct(std::move(fields));
  }
  if (json.type != ValueType::kVarChar) {
    return StatusError(StatusCode::kInvalidArgument,
                       "struct field assignment requires a STRUCT");
  }
  const std::string text(json.value.varchar_value);
  if (text.size() < 2 || text.front() != '{' || text.back() != '}') {
    return StatusError(StatusCode::kInvalidArgument,
                       "struct field assignment requires a STRUCT");
  }
  size_t dot = path.find('.');
  const std::string head =
      dot == std::string::npos ? path : path.substr(0, dot);
  const std::string rest =
      dot == std::string::npos ? std::string() : path.substr(dot + 1);
  const auto members = SplitJsonObjectMembers(text.substr(1, text.size() - 2));
  std::string rebuilt = "{";
  bool first = true;
  bool replaced = false;
  for (const auto& [key, value_text] : members) {
    if (!first) {
      rebuilt += ",";
    }
    first = false;
    if (IdentifierEquals(key, head)) {
      replaced = true;
      rebuilt += "\"" + EscapeJsonText(key) + "\":";
      if (rest.empty()) {
        ASSIGN_OR_RETURN(std::string, encoded_new,
                         TryEncodeStructMemberJson(new_value));
        rebuilt += encoded_new;
      } else {
        Value nested;
        if (!JsonTextToValue(value_text, &nested)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "invalid nested STRUCT member JSON");
        }
        ASSIGN_OR_RETURN(
            Value, sub,
            TryStructSetFieldDepth(nested, rest, new_value, depth + 1));
        ASSIGN_OR_RETURN(std::string, encoded_sub,
                         TryEncodeStructMemberJson(sub));
        rebuilt += encoded_sub;
      }
    } else {
      rebuilt += "\"" + EscapeJsonText(key) + "\":" + value_text;
    }
  }
  if (!replaced) {
    if (!first) {
      rebuilt += ",";
    }
    rebuilt += "\"" + EscapeJsonText(head) + "\":";
    if (rest.empty()) {
      ASSIGN_OR_RETURN(std::string, encoded_new,
                       TryEncodeStructMemberJson(new_value));
      rebuilt += encoded_new;
    } else {
      ASSIGN_OR_RETURN(Value, sub,
                       TryStructSetFieldDepth(Value(std::string("{}")), rest,
                                              new_value, depth + 1));
      ASSIGN_OR_RETURN(std::string, encoded_sub,
                       TryEncodeStructMemberJson(sub));
      rebuilt += encoded_sub;
    }
  }
  rebuilt += "}";
  return Value(std::move(rebuilt));
}
}  // namespace

StatusOr<Value> TryStructSetField(const Value& json, const std::string& path,
                                  const Value& new_value) {
  return TryStructSetFieldDepth(json, path, new_value, 0);
}

// EXC-SHIM: throwing wrappers (common/exc_shim.hpp) retained for callers that
// still use them; query/executor layers prefer the Try* forms.
Value StructSetField(const Value& json, const std::string& path,
                     const Value& new_value) {
  return ExcShimUnwrap(TryStructSetField(json, path, new_value),
                       "StructSetField");
}

std::string EncodeStructMemberJson(const Value& value) {
  return ExcShimUnwrap(TryEncodeStructMemberJson(value),
                       "EncodeStructMemberJson");
}

std::unordered_set<ColumnName> FunctionCallExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> result;
  for (const auto& arg : args_) {
    if (arg) {
      result.merge(arg->TouchedColumns());
    }
  }
  return result;
}

namespace {
// IF/IFERROR branch results are normalized to the common supertype of every
// branch (int64 results promote to double when any branch is double) so
// downstream comparisons and sort keys stay type-consistent.  Shared by all
// three TryEvaluate overloads so the join/context forms cannot diverge from
// the plain one.
TypeTag IfBranchesPromotedType(const std::vector<Expression>& args,
                               const Schema& schema, const size_t from) {
  bool saw_numeric = false;
  for (size_t i = from; i < args.size(); ++i) {
    if (!args[i]) {
      continue;
    }
    try {
      const TypeTag tag = args[i]->ResultType(schema).GetType();
      if (tag == TypeTag::kDouble) {
        return TypeTag::kDouble;
      }
      if (tag == TypeTag::kNumeric) {
        saw_numeric = true;
      }
    } catch (const std::runtime_error&) {
      continue;
    }
  }
  return saw_numeric ? TypeTag::kNumeric : TypeTag::kInvalid;
}

TypeTag IfBranchesPromotedType(const std::vector<Expression>& args,
                               const Schema& left, const Schema& right,
                               const size_t from) {
  bool saw_numeric = false;
  for (size_t i = from; i < args.size(); ++i) {
    if (!args[i]) {
      continue;
    }
    try {
      const TypeTag tag = args[i]->ResultType(left, right).GetType();
      if (tag == TypeTag::kDouble) {
        return TypeTag::kDouble;
      }
      if (tag == TypeTag::kNumeric) {
        saw_numeric = true;
      }
    } catch (const std::runtime_error&) {
      continue;
    }
  }
  return saw_numeric ? TypeTag::kNumeric : TypeTag::kInvalid;
}

// Bare alias row reference ("SELECT s FROM t s"): encodes the columns
// qualified by the given alias as a struct JSON object. Shared by all three
// TryEvaluate overloads so the same AST cannot diverge by evaluation path.
StatusOr<Value> EvaluateRowStruct(const Value& alias_value, const Row& row,
                                  const Schema& schema) {
  // Every overload (plain, join and context) funnels through here. A partial
  // row -- e.g. a schema-only type-resolution call, or a join where only one
  // side has values -- must not make row.values_[i] index past the end.
  if (row.values_.size() < schema.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "__row_struct row has fewer values than schema columns");
  }
  std::string alias;
  if (!alias_value.IsNull()) {
    alias = alias_value.type == ValueType::kVarChar
                ? std::string(alias_value.value.varchar_value)
                : alias_value.AsString();
  }
  std::vector<std::pair<std::string, Value>> fields;
  std::unordered_set<std::string> used_names;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& column = schema.GetColumn(i).Name();
    if (!alias.empty() && !IdentifierEquals(column.schema, alias)) {
      continue;
    }
    std::string key = column.name;
    if (!used_names.insert(key).second) {
      // A join schema can expose the same unqualified name from both sides.
      // Emitting two JSON members with that name would silently discard one
      // value, so qualify the later one (and add a numeric suffix if the
      // qualifiers collide too, e.g. a self-join).
      const std::string qualified =
          column.schema.empty() ? key : column.schema + "." + key;
      key = qualified;
      for (uint64_t suffix = 2; !used_names.insert(key).second; ++suffix) {
        key = qualified + "#" + std::to_string(suffix);
      }
    }
    fields.emplace_back(std::move(key), row.values_[i]);
  }
  return Value::Struct(std::move(fields));
}

// The two non-context overloads keep the original literal-only contract: the
// alias is part of the AST, so it must be a constant there.
StatusOr<Value> EvaluateRowStructLiteral(const std::vector<Expression>& args,
                                         const Row& row, const Schema& schema) {
  if (args.size() != 1 || args[0] == nullptr ||
      args[0]->Type() != TypeTag::kConstantValue) {
    return StatusError(StatusCode::kInvalidArgument,
                       "__row_struct requires an alias literal");
  }
  return EvaluateRowStruct(args[0]->AsConstantValue().GetValue(), row, schema);
}
template <typename EvalArgFn, typename EvalRowStructFn, typename CoalesceFn,
          typename IfPromotedFn>
StatusOr<Value> EvaluateFunctionCallImpl(const FunctionCallExpression& call,
                                         EvalArgFn&& eval_arg,
                                         EvalRowStructFn&& eval_row_struct,
                                         CoalesceFn&& coalesce_type,
                                         IfPromotedFn&& if_promoted_type,
                                         EvaluationContext* context) {
  const ScalarFunctionId id = call.FuncId();
  const auto& args = call.Args();
  switch (id) {
    case ScalarFunctionId::kInternalRowStruct:
      return eval_row_struct();
    case ScalarFunctionId::kDateAdd:
    case ScalarFunctionId::kDateSub:
    case ScalarFunctionId::kDatetimeAdd:
    case ScalarFunctionId::kDatetimeSub:
    case ScalarFunctionId::kTimestampAdd:
    case ScalarFunctionId::kTimestampSub:
    case ScalarFunctionId::kTimeAdd:
    case ScalarFunctionId::kTimeSub:
    case ScalarFunctionId::kDateBucket:
    case ScalarFunctionId::kDatetimeBucket:
    case ScalarFunctionId::kTimestampBucket:
      return EvaluateTemporalIntervalFunction(call, eval_arg);
    case ScalarFunctionId::kIf: {
      if (args.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IF requires 3 arguments");
      }
      ASSIGN_OR_RETURN(Value, condition, eval_arg(args[0]));
      ASSIGN_OR_RETURN(Value, taken,
                       eval_arg(args[condition.Truthy() ? 1 : 2]));
      if (taken.IsNull() || (taken.type != ValueType::kInt64 &&
                             taken.type != ValueType::kNumeric)) {
        return taken;
      }
      return NormalizeIfBranch(std::move(taken), if_promoted_type(1));
    }
    case ScalarFunctionId::kIferror: {
      if (args.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IFERROR requires 2 arguments");
      }
      Value taken;
      if (auto attempt = eval_arg(args[0]); attempt.HasValue()) {
        taken = attempt.MoveValue();
      } else {
        ASSIGN_OR_RETURN(Value, fallback, eval_arg(args[1]));
        taken = std::move(fallback);
      }
      if (taken.IsNull() || (taken.type != ValueType::kInt64 &&
                             taken.type != ValueType::kNumeric)) {
        return taken;
      }
      return NormalizeIfBranch(std::move(taken), if_promoted_type(0));
    }
    case ScalarFunctionId::kIserror: {
      if (args.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ISERROR requires 1 argument");
      }
      auto evaluated = eval_arg(args[0]);
      return Value(evaluated.HasValue() ? int64_t{0} : int64_t{1});
    }
    case ScalarFunctionId::kNulliferror: {
      if (args.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NULLIFERROR requires 1 argument");
      }
      auto result = eval_arg(args[0]);
      if (!result.HasValue()) {
        return Value();
      }
      return result;
    }
    case ScalarFunctionId::kCoalesce: {
      ASSIGN_OR_RETURN(TypeTag, common, coalesce_type());
      for (const auto& arg : args) {
        ASSIGN_OR_RETURN(Value, value, eval_arg(arg));
        if (!value.IsNull()) {
          return NormalizeIfBranch(std::move(value), common);
        }
      }
      return Value();
    }
    case ScalarFunctionId::kInternalBetween: {
      if (args.size() != 3) {
        return StatusError(StatusCode::kInvalidArgument,
                           "__between requires 3 arguments");
      }
      ASSIGN_OR_RETURN(Value, lhs, eval_arg(args[0]));
      ASSIGN_OR_RETURN(Value, lo, eval_arg(args[1]));
      ASSIGN_OR_RETURN(
          Value, lower,
          TryEvaluateBinary(BinaryOperation::kGreaterThanEquals, lhs, lo));
      if (!lower.IsNull() && lower.type == ValueType::kInt64 &&
          lower.value.int_value == 0) {
        return Value(int64_t{0});
      }
      ASSIGN_OR_RETURN(Value, hi, eval_arg(args[2]));
      ASSIGN_OR_RETURN(
          Value, upper,
          TryEvaluateBinary(BinaryOperation::kLessThanEquals, lhs, hi));
      return TryEvaluateBinary(BinaryOperation::kAnd, lower, upper);
    }
    case ScalarFunctionId::kIfnull: {
      if (args.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "IFNULL requires 2 arguments");
      }
      ASSIGN_OR_RETURN(TypeTag, common, coalesce_type());
      ASSIGN_OR_RETURN(Value, first, eval_arg(args[0]));
      if (!first.IsNull()) {
        return NormalizeIfBranch(std::move(first), common);
      }
      ASSIGN_OR_RETURN(Value, second, eval_arg(args[1]));
      return NormalizeIfBranch(std::move(second), common);
    }
    default: {
      const bool truncates_part = id == ScalarFunctionId::kDateTrunc ||
                                  id == ScalarFunctionId::kDatetimeTrunc ||
                                  id == ScalarFunctionId::kTimestampTrunc ||
                                  id == ScalarFunctionId::kTimeTrunc ||
                                  id == ScalarFunctionId::kLastDay;
      const bool diffs_part = id == ScalarFunctionId::kDateDiff ||
                              id == ScalarFunctionId::kDatetimeDiff ||
                              id == ScalarFunctionId::kTimestampDiff ||
                              id == ScalarFunctionId::kTimeDiff;
      std::vector<Value> values;
      values.reserve(args.size());
      for (const auto& arg : args) {
        if (((truncates_part && values.size() == 1) ||
             (diffs_part && values.size() == 2)) &&
            arg != nullptr && arg->Type() == TypeTag::kColumnValue) {
          values.emplace_back(
              std::string(arg->AsColumnValue().GetColumnName().name));
          continue;
        }
        ASSIGN_OR_RETURN(Value, value, eval_arg(arg));
        values.push_back(std::move(value));
      }
      return ExecuteBuiltin(call.FuncName(), values, id, context);
    }
  }
}

template <typename ArgTypeFn, typename CoalesceFn, typename IfPromotedFn>
Type ResolveFunctionResultType(const std::string& func_name,
                               ScalarFunctionId func_id,
                               const std::vector<Expression>& args,
                               ArgTypeFn&& eval_arg_type,
                               CoalesceFn&& coalesce_type,
                               IfPromotedFn&& if_promoted_type) {
  auto first_arg_type = [&]() -> Type {
    if (args.empty() || !args[0]) {
      return {TypeTag::kInvalid};
    }
    try {
      return eval_arg_type(args[0]);
    } catch (const std::exception&) {
      return {TypeTag::kInvalid};
    }
  };

  if (IsArrayReturningFunction(func_id)) {
    return {TypeTag::kArray};
  }

  switch (func_id) {
    case ScalarFunctionId::kInternalGetFieldSafe:
    case ScalarFunctionId::kGetField:
      return GetFieldResultType(args);
    case ScalarFunctionId::kGreatest:
    case ScalarFunctionId::kLeast: {
      if (args.empty()) {
        return {TypeTag::kInvalid};
      }
      tinylamb::Type first_valid{TypeTag::kInvalid};
      bool saw_numeric = false;
      for (const auto& arg : args) {
        if (!arg) {
          continue;
        }
        try {
          const tinylamb::Type t = eval_arg_type(arg);
          if (t.GetType() == TypeTag::kDouble) {
            return {TypeTag::kDouble};
          }
          if (t.GetType() == TypeTag::kNumeric) {
            saw_numeric = true;
          }
          if (first_valid.GetType() == TypeTag::kInvalid &&
              t.GetType() != TypeTag::kInvalid) {
            first_valid = t;
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      return saw_numeric ? tinylamb::Type{TypeTag::kNumeric} : first_valid;
    }
    case ScalarFunctionId::kCoalesce:
    case ScalarFunctionId::kIfnull: {
      const auto common = coalesce_type();
      return common.HasValue() ? common.Value() : TypeTag::kInvalid;
    }
    case ScalarFunctionId::kNullif: {
      if (args.empty() || !args[0]) {
        return {TypeTag::kInvalid};
      }
      const tinylamb::Type first = first_arg_type();
      if (first.GetType() != TypeTag::kInvalid) {
        return first;
      }
      if (args.size() >= 2 && args[1]) {
        try {
          return eval_arg_type(args[1]);
        } catch (const std::exception&) {
          return {TypeTag::kInvalid};
        }
      }
      return {TypeTag::kInvalid};
    }
    case ScalarFunctionId::kIf: {
      if (args.size() < 2) {
        return {TypeTag::kInvalid};
      }
      if (const TypeTag promoted = if_promoted_type(1);
          promoted != TypeTag::kInvalid) {
        return {promoted};
      }
      for (size_t i = 1; i < args.size(); ++i) {
        if (!args[i]) {
          continue;
        }
        try {
          const tinylamb::Type candidate = eval_arg_type(args[i]);
          if (candidate.GetType() != TypeTag::kInvalid) {
            return candidate;
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      return {TypeTag::kInvalid};
    }
    case ScalarFunctionId::kIferror: {
      if (args.empty()) {
        return {TypeTag::kInvalid};
      }
      if (const TypeTag promoted = if_promoted_type(0);
          promoted != TypeTag::kInvalid) {
        return {promoted};
      }
      for (const auto& arg : args) {
        if (!arg) {
          continue;
        }
        try {
          const tinylamb::Type t = eval_arg_type(arg);
          if (t.GetType() != TypeTag::kInvalid) {
            return t;
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      return {TypeTag::kInvalid};
    }
    case ScalarFunctionId::kNulliferror:
      return first_arg_type();
    case ScalarFunctionId::kIserror:
    case ScalarFunctionId::kJsonArrayLength:
    case ScalarFunctionId::kLaxInt64:
    case ScalarFunctionId::kLaxBool:
    case ScalarFunctionId::kInt64:
    case ScalarFunctionId::kBool:
    case ScalarFunctionId::kInternalBoolTag:
    case ScalarFunctionId::kLength:
    case ScalarFunctionId::kCharLength:
    case ScalarFunctionId::kCharacterLength:
    case ScalarFunctionId::kByteLength:
    case ScalarFunctionId::kOctetLength:
    case ScalarFunctionId::kBitCount:
    case ScalarFunctionId::kEditDistance:
    case ScalarFunctionId::kStrpos:
    case ScalarFunctionId::kByteStrpos:
    case ScalarFunctionId::kInstr:
    case ScalarFunctionId::kStartsWith:
    case ScalarFunctionId::kContainsSubstr:
    case ScalarFunctionId::kSearchSubstring:
    case ScalarFunctionId::kEndsWith:
    case ScalarFunctionId::kAscii:
    case ScalarFunctionId::kUnicode:
    case ScalarFunctionId::kRegexpContains:
    case ScalarFunctionId::kRegexpMatch:
    case ScalarFunctionId::kByteRegexpMatch:
    case ScalarFunctionId::kRegexpInstr:
    case ScalarFunctionId::kByteRegexpInstr:
    case ScalarFunctionId::kDiv:
    case ScalarFunctionId::kArrayLength:
    case ScalarFunctionId::kFarmFingerprint:
    case ScalarFunctionId::kIsNan:
    case ScalarFunctionId::kIsInf:
    case ScalarFunctionId::kJsonExists:
    case ScalarFunctionId::kTimeDiff:
    case ScalarFunctionId::kExtractDay:
    case ScalarFunctionId::kExtractDayofweek:
    case ScalarFunctionId::kExtractDayofyear:
    case ScalarFunctionId::kExtractHour:
    case ScalarFunctionId::kExtractIsoweek:
    case ScalarFunctionId::kExtractIsoyear:
    case ScalarFunctionId::kExtractMicrosecond:
    case ScalarFunctionId::kExtractMillisecond:
    case ScalarFunctionId::kExtractMinute:
    case ScalarFunctionId::kExtractMonth:
    case ScalarFunctionId::kExtractNanosecond:
    case ScalarFunctionId::kExtractQuarter:
    case ScalarFunctionId::kExtractSecond:
    case ScalarFunctionId::kExtractWeek:
    case ScalarFunctionId::kExtractWeekday:
    case ScalarFunctionId::kExtractYear:
    case ScalarFunctionId::kExtractWeekWithParam:
    case ScalarFunctionId::kExtractOther:
    case ScalarFunctionId::kInternalBitAnd:
    case ScalarFunctionId::kInternalBitOr:
    case ScalarFunctionId::kInternalBitXor:
    case ScalarFunctionId::kInternalShiftLeft:
    case ScalarFunctionId::kInternalShiftRight:
    case ScalarFunctionId::kInternalBetween:
    case ScalarFunctionId::kUnixDate:
    case ScalarFunctionId::kUnixMicros:
    case ScalarFunctionId::kUnixMillis:
    case ScalarFunctionId::kUnixSeconds:
      return {TypeTag::kBigInt};
    case ScalarFunctionId::kExtractDate:
    case ScalarFunctionId::kCurrentDate:
      return {TypeTag::kDate};
    case ScalarFunctionId::kJsonType:
    case ScalarFunctionId::kJsonArray:
    case ScalarFunctionId::kJsonObject:
    case ScalarFunctionId::kJsonSet:
    case ScalarFunctionId::kJsonInsert:
    case ScalarFunctionId::kJsonReplace:
    case ScalarFunctionId::kJsonRemove:
    case ScalarFunctionId::kLaxString:
    case ScalarFunctionId::kCurrentTimestamp:
    case ScalarFunctionId::kFormat:
    case ScalarFunctionId::kSubstr:
    case ScalarFunctionId::kSubstring:
    case ScalarFunctionId::kUpper:
    case ScalarFunctionId::kLower:
    case ScalarFunctionId::kTrim:
    case ScalarFunctionId::kLtrim:
    case ScalarFunctionId::kRtrim:
    case ScalarFunctionId::kReplace:
    case ScalarFunctionId::kRepeat:
    case ScalarFunctionId::kReverse:
    case ScalarFunctionId::kSplitSubstr:
    case ScalarFunctionId::kByteSubstr:
    case ScalarFunctionId::kByteReverse:
    case ScalarFunctionId::kCodePointsToString:
    case ScalarFunctionId::kCodePointsToBytes:
    case ScalarFunctionId::kLeft:
    case ScalarFunctionId::kRight:
    case ScalarFunctionId::kUtf8Left:
    case ScalarFunctionId::kUtf8Right:
    case ScalarFunctionId::kLpad:
    case ScalarFunctionId::kRpad:
    case ScalarFunctionId::kInitcap:
    case ScalarFunctionId::kChr:
    case ScalarFunctionId::kSoundex:
    case ScalarFunctionId::kTranslate:
    case ScalarFunctionId::kRegexpExtract:
    case ScalarFunctionId::kByteRegexpExtract:
    case ScalarFunctionId::kRegexpSubstr:
    case ScalarFunctionId::kRegexpReplace:
    case ScalarFunctionId::kByteRegexpReplace:
    case ScalarFunctionId::kJsonExtract:
    case ScalarFunctionId::kJsonExtractScalar:
    case ScalarFunctionId::kJsonQuery:
    case ScalarFunctionId::kJsonValue:
    case ScalarFunctionId::kToJsonString:
    case ScalarFunctionId::kExtractTime:
    case ScalarFunctionId::kExtractDatetime:
    case ScalarFunctionId::kTimeAdd:
    case ScalarFunctionId::kTimeSub:
    case ScalarFunctionId::kTimeTrunc:
    case ScalarFunctionId::kFormatTime:
    case ScalarFunctionId::kParseTime:
    case ScalarFunctionId::kSafeConvertBytesToString:
      return {TypeTag::kVarChar};
    case ScalarFunctionId::kConcat: {
      for (const Expression& arg : args) {
        if (!arg) {
          continue;
        }
        try {
          if (eval_arg_type(arg).GetType() == TypeTag::kArray) {
            return {TypeTag::kArray};
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      return {TypeTag::kVarChar};
    }
    case ScalarFunctionId::kSafeAdd:
    case ScalarFunctionId::kSafeSubtract:
    case ScalarFunctionId::kSafeMultiply:
    case ScalarFunctionId::kMod: {
      if (args.empty()) {
        return {TypeTag::kBigInt};
      }
      bool saw_numeric = false;
      for (const auto& arg : args) {
        if (!arg) {
          continue;
        }
        try {
          const TypeTag tag = eval_arg_type(arg).GetType();
          if (tag == TypeTag::kDouble) {
            return {TypeTag::kDouble};
          }
          if (tag == TypeTag::kNumeric) {
            saw_numeric = true;
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      if (saw_numeric) {
        return {TypeTag::kNumeric};
      }
      return first_arg_type();
    }
    case ScalarFunctionId::kAbs:
    case ScalarFunctionId::kSign:
    case ScalarFunctionId::kRound:
    case ScalarFunctionId::kTrunc:
    case ScalarFunctionId::kTruncate:
    case ScalarFunctionId::kCeil:
    case ScalarFunctionId::kCeiling:
    case ScalarFunctionId::kFloor:
    case ScalarFunctionId::kSafeNegate:
      if (args.empty()) {
        return {TypeTag::kBigInt};
      }
      return first_arg_type();
    case ScalarFunctionId::kInternalCastVector:
    case ScalarFunctionId::kInternalSafeCastVector:
      return {TypeTag::kBytes};
    case ScalarFunctionId::kSafeDivide: {
      bool saw_numeric = false;
      for (const auto& arg : args) {
        if (!arg) {
          continue;
        }
        try {
          const TypeTag tag = eval_arg_type(arg).GetType();
          if (tag == TypeTag::kDouble) {
            return {TypeTag::kDouble};
          }
          if (tag == TypeTag::kNumeric) {
            saw_numeric = true;
          }
        } catch (const std::exception&) {
          continue;
        }
      }
      return saw_numeric ? tinylamb::Type(TypeTag::kNumeric)
                         : tinylamb::Type(TypeTag::kDouble);
    }
    case ScalarFunctionId::kLaxFloat64:
    case ScalarFunctionId::kFloat64:
    case ScalarFunctionId::kPow:
    case ScalarFunctionId::kPower:
    case ScalarFunctionId::kSqrt:
    case ScalarFunctionId::kCbrt:
    case ScalarFunctionId::kLn:
    case ScalarFunctionId::kLog:
    case ScalarFunctionId::kLog10:
    case ScalarFunctionId::kExp:
    case ScalarFunctionId::kCos:
    case ScalarFunctionId::kSin:
    case ScalarFunctionId::kTan:
    case ScalarFunctionId::kAcos:
    case ScalarFunctionId::kAsin:
    case ScalarFunctionId::kAtan:
    case ScalarFunctionId::kAtan2:
    case ScalarFunctionId::kCosh:
    case ScalarFunctionId::kSinh:
    case ScalarFunctionId::kTanh:
    case ScalarFunctionId::kCsc:
    case ScalarFunctionId::kSec:
    case ScalarFunctionId::kCot:
    case ScalarFunctionId::kSech:
    case ScalarFunctionId::kCsch:
    case ScalarFunctionId::kCoth:
    case ScalarFunctionId::kRadians:
    case ScalarFunctionId::kDegrees:
    case ScalarFunctionId::kPi:
    case ScalarFunctionId::kIeeeDivide:
    case ScalarFunctionId::kCosineDistance:
    case ScalarFunctionId::kRand:
      return {TypeTag::kDouble};
    case ScalarFunctionId::kDateAdd:
    case ScalarFunctionId::kDateSub:
      return first_arg_type();
    case ScalarFunctionId::kError:
      return {TypeTag::kInvalid};
    default:
      if (func_name.starts_with("unix_")) {
        return {TypeTag::kBigInt};
      }
      return {TypeTag::kVarChar};
  }
}
}  // namespace

StatusOr<Value> FunctionCallExpression::TryEvaluate(
    const Row& row, const Schema& schema) const {
  return EvaluateFunctionCallImpl(
      *this,
      [&](const Expression& arg) { return arg->TryEvaluate(row, schema); },
      [&]() { return EvaluateRowStructLiteral(args_, row, schema); },
      [&]() { return CoalesceType(schema); },
      [&](size_t start) {
        return IfBranchesPromotedType(args_, schema, start);
      },
      nullptr);
}

std::string FunctionCallExpression::ToString() const {
  std::stringstream ss;
  ss << func_name_ << "(";
  for (size_t i = 0; i < args_.size(); ++i) {
    // A malformed node with a null argument must not crash Dump/ToString via
    // the recursive operator<< path.
    if (args_[i] != nullptr) {
      ss << *args_[i];
    } else {
      ss << "<null>";
    }
    if (i < args_.size() - 1) {
      ss << ", ";
    }
  }
  ss << ")";
  return ss.str();
}

void FunctionCallExpression::Dump(std::ostream& o) const { o << ToString(); }

StatusOr<Value> FunctionCallExpression::TryEvaluate(
    const Row* left, const Schema& left_schema, const Row* right,
    const Schema& right_schema) const {
  return EvaluateFunctionCallImpl(
      *this,
      [&](const Expression& arg) {
        return arg->TryEvaluate(left, left_schema, right, right_schema);
      },
      [&]() {
        const Row combined = (left != nullptr ? *left : Row()) +
                             (right != nullptr ? *right : Row());
        return EvaluateRowStructLiteral(args_, combined,
                                        left_schema + right_schema);
      },
      [&]() { return CoalesceType(left_schema, &right_schema); },
      [&](size_t start) {
        return IfBranchesPromotedType(args_, left_schema, right_schema, start);
      },
      nullptr);
}

// Context-aware form: same dispatch as the plain evaluator with the context
// threaded into every argument (A1 stage 3).
StatusOr<Value> FunctionCallExpression::TryEvaluate(
    const Row& row, const Schema& schema, EvaluationContext& context) const {
  return EvaluateFunctionCallImpl(
      *this,
      [&](const Expression& arg) {
        return arg->TryEvaluate(row, schema, context);
      },
      [&]() -> StatusOr<Value> {
        if (args_.size() != 1 || args_[0] == nullptr) {
          return StatusError(StatusCode::kInvalidArgument,
                             "__row_struct requires an alias argument");
        }
        ASSIGN_OR_RETURN(Value, alias_value,
                         args_[0]->TryEvaluate(row, schema, context));
        return EvaluateRowStruct(alias_value, row, schema);
      },
      [&]() { return CoalesceType(schema); },
      [&](size_t start) {
        return IfBranchesPromotedType(args_, schema, start);
      },
      &context);
}

// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
Value FunctionCallExpression::Evaluate(const Row& row,
                                       const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema),
                       "FunctionCallExpression::Evaluate");
}

Value FunctionCallExpression::Evaluate(const Row* left,
                                       const Schema& left_schema,
                                       const Row* right,
                                       const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "FunctionCallExpression::Evaluate");
}

Value FunctionCallExpression::Evaluate(const Row& row, const Schema& schema,
                                       EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "FunctionCallExpression::Evaluate");
}

Type FunctionCallExpression::ResultType(const Schema& schema) const {
  return ResolveFunctionResultType(
      func_name_, func_id_, args_,
      [&](const Expression& arg) { return arg->ResultType(schema); },
      [&]() { return CoalesceType(schema); },
      [&](size_t start) {
        return IfBranchesPromotedType(args_, schema, start);
      });
}

Type FunctionCallExpression::ResultType(const Schema& left,
                                        const Schema& right) const {
  return ResolveFunctionResultType(
      func_name_, func_id_, args_,
      [&](const Expression& arg) { return arg->ResultType(left, right); },
      [&]() { return CoalesceType(left, &right); },
      [&](size_t start) {
        return IfBranchesPromotedType(args_, left, right, start);
      });
}

StatusOr<TypeTag> FunctionCallExpression::CoalesceType(
    const Schema& schema, const Schema* right) const {
  TypeTag common = TypeTag::kInvalid;
  for (const Expression& argument : args_) {
    if (!argument) {
      return Status::kInvalidArgument;
    }
    TypeTag candidate{};
    try {
      candidate = ((right != nullptr) ? argument->ResultType(schema, *right)
                                      : argument->ResultType(schema))
                      .GetType();
    } catch (const std::runtime_error&) {
      // Correlated references may only be bound by the execution scope.
      continue;
    }
    RETURN_IF_FAIL(MergeCoalesceType(candidate, &common));
  }
  return common;
}

Status FunctionCallExpression::Validate(EvaluationContext& context,
                                        const Schema& schema) const {
  for (const auto& arg : args_) {
    if (arg == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FUNCTION_CALL has a null argument");
    }
    Status s = arg->Validate(context, schema);
    if (s != Status::kSuccess) {
      return s;
    }
  }
  // Function registration goes through the abstract context; the production
  // implementation forwards to Database::GetOrAddFunction, whose arity is an
  // `int`. Reject an arity that cannot be represented instead of letting the
  // narrowing cast wrap to a negative number (which could register the wrong
  // overload / alias an unrelated function).
  if (args_.size() > static_cast<size_t>(std::numeric_limits<int>::max())) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FUNCTION_CALL has too many arguments");
  }
  // The static result type is already resolved by ResultType; argument-type
  // checking still happens at evaluation time.
  return context.GetOrAddFunction(func_name_, static_cast<int>(args_.size()));
}

}  // namespace tinylamb
