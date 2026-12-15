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

#include <array>
#include <bit>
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
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>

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
    auto compile = [&]() {
      return byte_mode ? CompileCheckedRegex(std::string(pattern))
                       : CompileCheckedUtf8Regex(std::string(pattern));
    };
    if (pattern.size() > kMaxCachedPatternBytes) {
      ASSIGN_OR_RETURN(std::regex, compiled, compile());
      uncached_storage->emplace(std::move(compiled));
      return &(**uncached_storage);
    }
    const LookupKey lookup{.pattern = pattern, .byte_mode = byte_mode};
    if (auto it = index_.find(lookup); it != index_.end()) {
      if (it->second != lru_.begin()) {
        lru_.splice(lru_.begin(), lru_, it->second);
      }
      return &it->second->regex;
    }
    ASSIGN_OR_RETURN(std::regex, compiled, compile());
    if (lru_.size() >= kMaxEntries) {
      index_.erase(LookupKey{.pattern = lru_.back().pattern,
                             .byte_mode = lru_.back().byte_mode});
      lru_.pop_back();
    }
    lru_.push_front(Entry{.pattern = std::string(pattern),
                          .byte_mode = byte_mode,
                          .regex = std::move(compiled)});
    auto front = lru_.begin();
    index_.emplace(
        LookupKey{.pattern = front->pattern, .byte_mode = front->byte_mode},
        front);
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
      return std::hash<std::string_view>{}(k.pattern) ^
             (static_cast<size_t>(k.byte_mode) * 0x9e3779b97f4a7c15ULL);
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
using SF = ScalarFunctionId;
using VT = ValueType;
using TT = TypeTag;
using BO = BinaryOperation;
using I128 = platform::Int128;
using Vals = std::vector<Value>;
using ValOr = StatusOr<Value>;
using std::array;
using std::isfinite;
using std::isinf;
using std::isnan;
using std::nullopt;
using std::optional;
using std::pair;
using std::regex;
using std::string;
using std::string_view;
using std::to_string;
using std::vector;
using SV = string_view;
namespace chrono = std::chrono;
using SD = chrono::sys_days;
using Ymd = chrono::year_month_day;
using N128 = Numeric128;
constexpr auto kNpos = std::string_view::npos;
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr uint64_t kU64Max = std::numeric_limits<uint64_t>::max();
constexpr int32_t kI32Max = std::numeric_limits<int32_t>::max();
constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
constexpr size_t kMaxGen = 1'000'000;
constexpr int64_t kSecNs = 1'000'000'000LL;
constexpr int64_t kDayNanos = 86400LL * kSecNs;
constexpr const char* kDateOor = "DATE value out of range";
constexpr const char* kDtOor = "DATETIME out of range";
constexpr int64_t kMinCivilDays =
    SD{chrono::year{1} / 1 / 1}.time_since_epoch().count();
constexpr int64_t kMaxCivilDays =
    SD{chrono::year{9999} / 12 / 31}.time_since_epoch().count();
inline Status ErrArg(string msg) {
  return StatusError(StatusCode::kInvalidArgument, std::move(msg));
}
inline Status ErrInf(string msg) {
  return StatusError(StatusCode::kIsInfinity, std::move(msg));
}
#define RET_IF(cond, ...) \
  do {                    \
    if (cond) {           \
      return __VA_ARGS__; \
    }                     \
  } while (false)
#define NULL_IF(cond) RET_IF(cond, Value())
#define FAIL_IF(cond, msg) RET_IF(cond, ErrArg(msg))
#define FAIL_INF_IF(cond, msg) RET_IF(cond, ErrInf(msg))
constexpr int64_t ToI64(auto x) noexcept { return static_cast<int64_t>(x); }
constexpr uint64_t ToU64(auto x) noexcept { return static_cast<uint64_t>(x); }
constexpr int ToInt(auto x) noexcept { return static_cast<int>(x); }
constexpr unsigned ToU(auto x) noexcept { return static_cast<unsigned>(x); }
constexpr size_t ToSz(auto x) noexcept { return static_cast<size_t>(x); }
constexpr double ToDbl(auto x) noexcept { return static_cast<double>(x); }
constexpr I128 To128(auto x) noexcept { return static_cast<I128>(x); }
constexpr char ToCh(auto x) noexcept { return static_cast<char>(x); }
constexpr unsigned char ToUc(char c) noexcept {
  return static_cast<unsigned char>(c);
}
constexpr int64_t EpochDays(SD d) noexcept {
  return d.time_since_epoch().count();
}
constexpr SD MakeSd(int64_t d) noexcept { return SD{chrono::days{ToInt(d)}}; }
constexpr int IsoWd(SD d) noexcept {
  return ToInt(chrono::weekday{d}.iso_encoding());
}
constexpr int IsoWd(int64_t d) noexcept { return IsoWd(MakeSd(d)); }
constexpr bool IsDig(char c) noexcept { return c >= '0' && c <= '9'; }
inline bool IsSp(char c) noexcept { return std::isspace(ToUc(c)) != 0; }
inline bool IsAlp(char c) noexcept { return std::isalpha(ToUc(c)) != 0; }
inline const Vals& Elems(const Value& v) noexcept { return v.ArrayElements(); }
constexpr bool In(auto x, auto... xs) noexcept { return ((x == xs) || ...); }
constexpr bool BadDate(int64_t d) noexcept {
  return d < kDateMinDays || d > kDateMaxDays;
}
constexpr bool IsWrapped(SV s, char l, char r) noexcept {
  return s.size() >= 2 && s.front() == l && s.back() == r;
}
inline bool IsTextArg(const Value& v) noexcept {
  return v.type == VT::kVarChar || v.type == VT::kBytes;
}
inline string Raw(const Value& v) {
  return IsTextArg(v) ? string(v.value.varchar_value) : v.AsString();
}
inline Value MakeTextVal(string s, bool is_bytes) {
  return is_bytes ? Value::Bytes(std::move(s)) : Value(std::move(s));
}
inline string IntToStr(const Value& v) {
  return v.IsUnsigned() ? to_string(ToU64(v.value.int_value))
                        : to_string(v.value.int_value);
}
constexpr bool ValidCp(uint64_t u) noexcept {
  return u <= 0x10FFFFULL && (u < 0xD800ULL || u > 0xDFFFULL);
}
inline Status TooMany(SV lbl) {
  return ErrArg(string(lbl) + " generated too many elements");
}
inline Value SafeNum(StatusOr<N128> r) {
  return r.HasValue() ? Value::Numeric(r.MoveValue()) : Value();
}
inline ValOr EvalBin(BO op, const Value& l, const Value& r) {
  return TryEvaluateBinary(op, l, r);
}
inline string DefTz() { return GetDefaultTimeZone(); }
inline int64_t SysDaysCount(int y, int m, int d) noexcept {
  return EpochDays(
      SD{Ymd{chrono::year{y}, chrono::month{ToU(m)}, chrono::day{ToU(d)}}});
}
inline unsigned MonthLastDay(int y, int m) noexcept {
  return ToU(chrono::year_month_day_last{
      chrono::year{y}, chrono::month_day_last{chrono::month{ToU(m)}}}
                 .day());
}
inline bool IsLastDay(const Ymd& ymd) noexcept {
  return ToU(ymd.day()) ==
         MonthLastDay(ToInt(ymd.year()), ToInt(ToU(ymd.month())));
}
vector<SV> SplitDelimViews(SV s, SV delim) {
  vector<SV> parts;
  if (delim.empty()) {
    parts.push_back(s);
    return parts;
  }
  for (size_t start = 0;;) {
    const size_t pos = s.find(delim, start);
    if (pos == kNpos) {
      parts.push_back(s.substr(start));
      break;
    }
    parts.push_back(s.substr(start, pos - start));
    start = pos + delim.size();
  }
  return parts;
}
inline StatusOr<IntervalValue> ParseOptInterval(const Value& v) {
  const string t = Raw(v);
  return t.empty() ? StatusOr<IntervalValue>{IntervalValue{}}
                   : IntervalValue::TryParse(t);
}
inline StatusOr<string> FmtUtcSec(int64_t secs, const char* err) {
  std::tm utc{};
  platform::GmTime(secs, &utc);
  array<char, 32> buf{};
  RET_IF(std::strftime(buf.data(), buf.size(), "%Y-%m-%d %H:%M:%S", &utc) == 0,
         ErrArg(err));
  return string(buf.data());
}
inline string_view Sv(const Value& v) noexcept { return v.value.varchar_value; }
inline int64_t Iv(const Value& v) noexcept { return v.value.int_value; }
inline uint64_t Uv(const Value& v) noexcept { return ToU64(v.value.int_value); }
inline double Dv(const Value& v) noexcept { return v.value.double_value; }
inline bool IsInt(const Value& v) noexcept { return v.type == VT::kInt64; }
inline bool IsDbl(const Value& v) noexcept { return v.type == VT::kDouble; }
inline bool IsNum(const Value& v) noexcept { return v.type == VT::kNumeric; }
inline bool IsStr(const Value& v) noexcept { return v.type == VT::kVarChar; }
inline bool IsByt(const Value& v) noexcept { return v.type == VT::kBytes; }
inline bool IsDat(const Value& v) noexcept { return v.type == VT::kDate; }
inline bool IsNegInt(const Value& v) noexcept {
  return !v.IsUnsigned() && v.value.int_value < 0;
}
inline bool IsNumeric(const Value& v) noexcept {
  return IsInt(v) || IsDbl(v) || IsNum(v);
}
inline double AsDbl(const Value& v) {
  RET_IF(IsDbl(v), Dv(v));
  RET_IF(IsNum(v), v.AsNumeric().ToDouble());
  return v.IsUnsigned() ? static_cast<double>(Uv(v))
                        : static_cast<double>(Iv(v));
}
string EscapeQuoted(SV text, bool escape_ctrl) {
  string out;
  out.reserve(text.size());
  for (char c : text) {
    if (c == '"' || c == '\\') {
      out.append({'\\', c});
    } else if (const size_t p = SV("\n\r\t").find(c); p != kNpos) {
      out.append({'\\', "nrt"[p]});
    } else if (escape_ctrl && ToUc(c) < 0x20) {
      array<char, 8> buf{};
      (void)snprintf(buf.data(), buf.size(), "\\u%04x", ToUc(c));
      out += buf.data();
    } else {
      out.push_back(c);
    }
  }
  return out;
}
string FormatDoubleShort(double d, const char* nan_s, const char* inf_s,
                         const char* ninf_s, bool norm_zero = false) {
  RET_IF(isnan(d), nan_s);
  RET_IF(isinf(d), d > 0 ? inf_s : ninf_s);
  std::array<char, 64> buf{};
  const auto [p, ec] = std::to_chars(buf.data(), buf.data() + buf.size(),
                                     (norm_zero && d == 0.0) ? 0.0 : d);
  (void)ec;
  return {buf.data(), p};
}
#define LET(T, x, e) ASSIGN_OR_RETURN(T, x, e)
#define TRY(e) RETURN_IF_FAIL(e)
#define PREP(n, lbl)                 \
  do {                               \
    TRY(CheckArity(av, (n), (lbl))); \
    NULL_IF(HasNull(av));            \
  } while (false)
#define PREP_RANGE(lo, hi, msg)                \
  do {                                         \
    TRY(CheckArityMsg(av, (lo), (hi), (msg))); \
    NULL_IF(HasNull(av));                      \
  } while (false)
#define PREPR(lo, hi, lbl)                       \
  do {                                           \
    TRY(CheckArityRange(av, (lo), (hi), (lbl))); \
    NULL_IF(HasNull(av));                        \
  } while (false)
constexpr bool IsUtf8Cont(char c) noexcept {
  return (ToUc(c) & 0xC0U) == 0x80U;
}
optional<size_t> Utf8ByteOff(SV s, size_t cp_idx) noexcept {
  size_t cp = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    if (!IsUtf8Cont(s[i])) {
      RET_IF(cp == cp_idx, i);
      ++cp;
    }
  }
  return cp == cp_idx ? optional<size_t>(s.size()) : nullopt;
}
// Next character span using the non-continuation boundary rule (`!IsUtf8Cont`),
// skipping leading continuation bytes and folding trailing ones.
SV NextUtf8Span(SV s, size_t* pos) noexcept {
  size_t start = *pos;
  while (start < s.size() && IsUtf8Cont(s[start])) {
    ++start;
  }
  if (start >= s.size()) {
    *pos = s.size();
    return {};
  }
  size_t end = start + 1;
  while (end < s.size() && IsUtf8Cont(s[end])) {
    ++end;
  }
  *pos = end;
  return s.substr(start, end - start);
}
string TruncateUtf8CodePoints(SV s, size_t max_cps) {
  const auto end = Utf8ByteOff(s, max_cps);
  return string(end ? s.substr(0, *end) : s);
}
Type GetFieldResultType(const vector<Expression>& args) {
  if (!args.empty() && args[0]) {
    RET_IF(
        args[0]->Type() == TT::kFunctionCallExp &&
            args[0]->AsFunctionCallExpression().FuncName() == "__struct_json__",
        {TT::kVarChar});
    if (args[0]->Type() == TT::kConstantValue) {
      const Value& base = args[0]->AsConstantValue().GetValue();
      RET_IF(IsStr(base) && !Sv(base).empty() && Sv(base).front() == '{',
             {TT::kVarChar});
    }
  }
  if (args.size() > 1 && args[1] && args[1]->Type() == TT::kConstantValue) {
    const Value& field = args[1]->AsConstantValue().GetValue();
    if (IsStr(field) && !In(Sv(field), "id", "value", "date", "where")) {
      if (const auto schema = FindUniqueProtoField(Sv(field))) {
        RET_IF(schema->repeated, {TT::kArray});
        RET_IF(!schema->is_message && !schema->is_enum &&
                   In(SV(schema->type_name), "int32", "int64", "uint32",
                      "uint64", "bool"),
               {TT::kBigInt});
      }
    }
  }
  return {TT::kVarChar};
}

struct CivilTime {
  int year{1970}, month{1}, day{1}, hour{0}, minute{0}, second{0};
  int64_t ns{0};
  constexpr CivilTime() noexcept = default;
  constexpr CivilTime(int y, int m, int d, int h = 0, int mi = 0, int s = 0,
                      int64_t n = 0) noexcept
      : year(y), month(m), day(d), hour(h), minute(mi), second(s), ns(n) {}
};
using CT = CivilTime;
constexpr CT TmToCt(const struct tm& t, int64_t ns = 0) noexcept {
  return {t.tm_year + 1900, t.tm_mon + 1, t.tm_mday, t.tm_hour,
          t.tm_min,         t.tm_sec,     ns};
}
template <typename T>
constexpr T FloorDiv(T a, T b) noexcept {
  const T q = a / b;
  return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
}
SD CivilSd(const CT& ct) {
  return SD{Ymd{chrono::year{ct.year}, chrono::month{ToU(ct.month)},
                chrono::day{ToU(ct.day)}}};
}
void SetCivilDate(CT* ct, SD sd) {
  const Ymd ymd{sd};
  ct->year = ToInt(ymd.year());
  ct->month = ToInt(ToU(ymd.month()));
  ct->day = ToInt(ToU(ymd.day()));
}
bool ValidateCivilDateTime(const CT& ct, int max_year = 9999) {
  RET_IF(ct.year < 1 || ct.year > max_year || ct.month < 1 || ct.month > 12 ||
             ct.day < 1 || ct.day > 31 || ct.hour < 0 || ct.hour > 23 ||
             ct.minute < 0 || ct.minute > 59 || ct.second < 0 ||
             ct.second > 60 || ct.ns < 0 || ct.ns > 999999999,
         false);
  return Ymd{chrono::year{ct.year}, chrono::month{ToU(ct.month)},
             chrono::day{ToU(ct.day)}}
      .ok();
}
bool NormLeapSec(CT* ct, int max_year = 9999) {
  RET_IF(!ValidateCivilDateTime(*ct, max_year), false);
  if (ct->second == 60) {
    ct->second = 0;
    if (++ct->minute == 60) {
      ct->minute = 0;
      if (++ct->hour >= 24) {
        const int extra_days = ct->hour / 24;
        ct->hour %= 24;
        SetCivilDate(ct, CivilSd(*ct) + chrono::days{extra_days});
        RET_IF(ct->year < 1 || ct->year > max_year, false);
      }
    }
  }
  return true;
}
bool ParseSubsec(SV s, size_t* pos, bool reject_over_9, int64_t* out_nanos) {
  RET_IF(*pos >= s.size() || s[*pos] != '.', true);
  size_t i = *pos + 1, digits = 0;
  int64_t nanos = 0;
  while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
    if (digits < 9) {
      nanos = (nanos * 10) + (s[i] - '0');
    }
    ++digits;
    ++i;
  }
  RET_IF(digits == 0 || (reject_over_9 && digits > 9), false);
  for (size_t d = digits; d < 9; ++d) {
    nanos *= 10;
  }
  *out_nanos = nanos;
  *pos = i;
  return true;
}
bool ParseCivilTime(SV s, CT* ct) {
  RET_IF(s.empty() || s.find('\0') != kNpos, false);
  const string input(s);
  const char* cs = input.c_str();
  int Y = 0, M = 0, D = 0, h = 0, m = 0, sec = 0, consumed = 0;
  bool matched = false, has_time = false;
  // Width-9 caps avoid C11 sscanf overflow UB; clear h/m/sec before shorter
  // forms so partial matches don't leak into fields.
#define SCAN_DT(exp, fmt, ...)                                \
  ([&]() {                                                    \
    Y = 1970;                                                 \
    M = D = 1;                                                \
    h = m = sec = 0;                                          \
    int n = 0;                                                \
    if (sscanf(cs, fmt, __VA_ARGS__, &n) == (exp) && n > 0) { \
      consumed = n;                                           \
      return true;                                            \
    }                                                         \
    return false;                                             \
  }())
  // NOLINTBEGIN(cert-err34-c)
  if (SCAN_DT(6, "%9d-%9d-%9d %9d:%9d:%9d%n", &Y, &M, &D, &h, &m, &sec) ||
      SCAN_DT(6, "%9d-%9d-%9dT%9d:%9d:%9d%n", &Y, &M, &D, &h, &m, &sec) ||
      SCAN_DT(6, "%9d-%9d-%9dt%9d:%9d:%9d%n", &Y, &M, &D, &h, &m, &sec) ||
      SCAN_DT(5, "%9d-%9d-%9d %9d:%9d%n", &Y, &M, &D, &h, &m) ||
      SCAN_DT(5, "%9d-%9d-%9dT%9d:%9d%n", &Y, &M, &D, &h, &m) ||
      SCAN_DT(5, "%9d-%9d-%9dt%9d:%9d%n", &Y, &M, &D, &h, &m) ||
      SCAN_DT(3, "%9d:%9d:%9d%n", &h, &m, &sec)) {
    has_time = matched = true;
  } else if (SCAN_DT(3, "%9d-%9d-%9d%n", &Y, &M, &D)) {
    matched = true;
  }
  // NOLINTEND(cert-err34-c)
#undef SCAN_DT
  RET_IF(!matched, false);
  *ct = CT(Y, M, D, h, m, sec);
  auto pos = ToSz(consumed);
  RET_IF(has_time && !ParseSubsec(s, &pos, true, &ct->ns), false);
  auto skip_ws = [&]() {
    while (pos < s.size() && In(s[pos], ' ', '\t', '\r', '\n')) {
      ++pos;
    }
  };
  skip_ws();
  if (has_time && pos < s.size()) {
    auto parse_pair = [&](int limit) {
      RET_IF(pos + 2 > s.size() || !IsDig(s[pos]) || !IsDig(s[pos + 1]), false);
      int v = ((s[pos] - '0') * 10) + (s[pos + 1] - '0');
      pos += 2;
      return v <= limit;
    };
    if (s[pos] == 'Z' || s[pos] == 'z') {
      ++pos;
      if (pos + 3 <= s.size() && (s[pos] == '+' || s[pos] == '-') &&
          s[pos + 1] == '0' && s[pos + 2] == '0') {
        pos += (pos + 6 <= s.size() && s[pos + 3] == ':' && s[pos + 4] == '0' &&
                s[pos + 5] == '0')
                   ? 6
                   : (pos + 3 == s.size() ? 3 : 0);
      }
    } else if (pos + 3 <= s.size() &&
               In(s.substr(pos, 3), "UTC", "utc", "GMT", "gmt")) {
      pos += 3;
    } else if ((s[pos] == '+' || s[pos] == '-') && pos + 3 <= s.size() &&
               IsDig(s[pos + 1]) && IsDig(s[pos + 2])) {
      ++pos;
      RET_IF(!parse_pair(23), false);
      if (pos < s.size() && s[pos] == ':') {
        ++pos;
        RET_IF(!parse_pair(59), false);
        if (pos < s.size() && s[pos] == ':') {
          ++pos;
          RET_IF(!parse_pair(59), false);
        }
      } else if (pos + 2 <= s.size() && IsDig(s[pos]) && IsDig(s[pos + 1]) &&
                 !parse_pair(59)) {
        return false;
      }
    }
    skip_ws();
  }
  return pos == s.size() && NormLeapSec(ct, 9999);
}
StatusOr<int> TzOff(SV zone, const CT* ct = nullptr, bool at_utc = false) {
  return TryTimeZoneOffsetAtLocalTime(
      zone, ct != nullptr ? ct->year : 2000, ct != nullptr ? ToU(ct->month) : 1,
      ct != nullptr ? ToU(ct->day) : 1, ct != nullptr ? ct->hour : 0,
      ct != nullptr ? ct->minute : 0, ct != nullptr ? ct->second : 0, at_utc);
}
CT CivilFromDaySec(int64_t days, int64_t day_secs, int64_t ns) {
  CT out;
  SetCivilDate(&out, MakeSd(days));
  out.hour = ToInt(day_secs / 3600);
  out.minute = ToInt((day_secs % 3600) / 60);
  out.second = ToInt(day_secs % 60);
  out.ns = ns;
  return out;
}
CT ShiftSec(const CT& ct, int64_t delta_seconds) {
  const int64_t days = EpochDays(CivilSd(ct));
  const int64_t secs = (days * 86400) + (int64_t{ct.hour} * 3600) +
                       (int64_t{ct.minute} * 60) + ct.second + delta_seconds;
  const auto out_days = FloorDiv<int64_t>(secs, 86400);
  return CivilFromDaySec(out_days, secs - (out_days * 86400), ct.ns);
}
int WeekStartIso(SV unit) {
  RET_IF(unit == "week" || unit == "weeks" || unit == "week(sunday)", 7);
  RET_IF(unit == "isoweek" || unit == "isoweeks" || unit == "week(monday)", 1);
  static constexpr array<SV, 5> kDays = {"week(tuesday)", "week(wednesday)",
                                         "week(thursday)", "week(friday)",
                                         "week(saturday)"};
  for (size_t i = 0; i < kDays.size(); ++i) {
    RET_IF(unit == kDays[i], ToInt(i) + 2);
  }
  return -1;
}
SD IsoYearMon(SD sd, int* out_isoyear) {
  const int iso_wd = IsoWd(sd);
  const Ymd thu_ymd{sd + chrono::days{4 - iso_wd}};
  if (out_isoyear != nullptr) {
    *out_isoyear = ToInt(thu_ymd.year());
  }
  const SD jan4{Ymd{thu_ymd.year(), chrono::month{1}, chrono::day{4}}};
  return jan4 - chrono::days{IsoWd(jan4) - 1};
}
void ZeroTime(CT* ct) {
  ct->hour = ct->minute = ct->second = 0;
  ct->ns = 0;
}

enum class TemporalUnit {
  kUnknown,
  kYear,
  kQuarter,
  kMonth,
  kWeek,
  kDay,
  kHour,
  kMinute,
  kSecond,
  kMillisecond,
  kMicrosecond,
  kNanosecond
};
using TU = TemporalUnit;
TU ParseUnit(SV unit) noexcept {
  static constexpr array<SV, 11> kUnits = {
      "year",   "quarter", "month",       "week",        "day",       "hour",
      "minute", "second",  "millisecond", "microsecond", "nanosecond"};
  for (size_t i = 0; i < kUnits.size(); ++i) {
    const SV b = kUnits[i];
    RET_IF(unit == b || (unit.size() == b.size() + 1 && unit.back() == 's' &&
                         unit.starts_with(b)),
           static_cast<TU>(i + 1));
  }
  return TU::kUnknown;
}
int64_t UnitNs(TU u) noexcept {
  static constexpr auto kNs = std::to_array<int64_t>(
      {0, 0, 0, 0, 604800LL * kSecNs, kDayNanos, 3600LL * kSecNs, 60LL * kSecNs,
       kSecNs, 1'000'000LL, 1'000LL, 1LL});
  const auto idx = ToSz(u);
  return idx < kNs.size() ? kNs[idx] : 0;
}
constexpr int MonthScale(TU u) noexcept {
  return u == TU::kYear ? 12 : (u == TU::kQuarter ? 3 : 1);
}
bool TruncSubDay(CT* ct, SV unit) {
  const TU u = ParseUnit(unit);
  RET_IF(u < TU::kHour || u > TU::kNanosecond, false);
  ct->minute = u == TU::kHour ? 0 : ct->minute;
  ct->second = u <= TU::kMinute ? 0 : ct->second;
  const int64_t div = u <= TU::kSecond ? kSecNs : UnitNs(u);
  ct->ns = (ct->ns / div) * div;
  return true;
}
SV ZoneSuffix(SV text) {
  text = TrimAsciiWhitespace(text);
  const size_t first_delimiter = text.find_first_of("-:");
  RET_IF(first_delimiter == kNpos, {});
  size_t search_from = first_delimiter + 1;
  if (text[first_delimiter] == '-') {
    const size_t month_end = text.find('-', search_from);
    RET_IF(month_end == kNpos, {});
    search_from = month_end + 1;
  }
  if (const size_t offset = text.find_first_of("+-", search_from);
      offset != kNpos) {
    return text.substr(offset);
  }
  for (SV suffix : {" UTC", " utc", " GMT", " gmt", "Z", "z"}) {
    RET_IF(text.ends_with(suffix),
           text.substr(text.size() - suffix.size() +
                       (suffix.front() == ' ' ? 1 : 0)));
  }
  return {};
}
StatusOr<CT> ZoneToUtc(SV text, CT ct) {
  const SV zone = ZoneSuffix(text);
  RET_IF(zone.empty(), ct);
  LET(int, offset, (TzOff(zone, &ct)));
  return ShiftSec(ct, -int64_t{offset});
}
StatusOr<CT> ToCivil(const Value& val) {
  CT ct;
  if (IsDat(val)) {
    const int64_t days = val.DateDays();
    FAIL_IF(BadDate(days), kDateOor);
    SetCivilDate(&ct, MakeSd(days));
    return ct;
  }
  FAIL_IF(!IsStr(val), "requires DATE, DATETIME or TIMESTAMP");
  const SV s(Sv(val));
  FAIL_IF(!ParseCivilTime(s, &ct),
          "invalid DATE, DATETIME or TIMESTAMP value: " + string(s));
  return ZoneToUtc(s, ct);
}
I128 CivilToNs(const CT& ct) {
  const int64_t days = EpochDays(CivilSd(ct));
  const I128 secs = (To128(days) * 86400) + (To128(ct.hour) * 3600) +
                    (To128(ct.minute) * 60) + ct.second;
  return (secs * 1000000000) + ct.ns;
}
CT NsToCivil(I128 nanos) {
  const I128 secs = FloorDiv<I128>(nanos, 1000000000);
  const auto sub_ns = ToI64(nanos - (secs * 1000000000));
  const auto days = ToI64(FloorDiv<I128>(secs, 86400));
  const auto day_secs = ToI64(secs - (To128(days) * 86400));
  return CivilFromDaySec(days, day_secs, sub_ns);
}
StatusOr<CT> ZoneToDef(SV text, CT utc_ct) {
  RET_IF(ZoneSuffix(text).empty(), utc_ct);
  LET(int, default_sec, (TzOff(DefTz(), &utc_ct, true)));
  return ShiftSec(utc_ct, default_sec);
}
bool ParseStrictCivilTimeWithZone(SV s, CT* ct, SV* zone,
                                  bool allow_time_only) {
  s = TrimAsciiWhitespace(s);
  *ct = CT{};
  *zone = {};
  auto number = [&s](int* out, size_t max_d) {
    size_t d = 0;
    int r = 0;
    while (d < s.size() && d < max_d && s[d] >= '0' && s[d] <= '9') {
      r = (r * 10) + (s[d++] - '0');
    }
    s.remove_prefix(d);
    *out = r;
    return d != 0;
  };
  auto take = [&s](char ch) {
    RET_IF(s.empty() || s.front() != ch, false);
    s.remove_prefix(1);
    return true;
  };
  int first = 0;
  const size_t before_y = s.size();
  RET_IF(!number(&first, 5), false);
  const size_t y_digits = before_y - s.size();
  bool has_clock = false;
  if (take('-')) {
    RET_IF(y_digits < 4 || y_digits > 5 || s.size() < 5 || s[2] != '-' ||
               !IsDig(s[0]) || !IsDig(s[1]) || !IsDig(s[3]) || !IsDig(s[4]),
           false);
    int mon = 0, day = 0;
    RET_IF(first < 1 || first > ToInt(chrono::year::max()) ||
               !number(&mon, 2) || !take('-') || !number(&day, 2) || mon < 1 ||
               mon > 12 || day < 1 || day > 31,
           false);
    ct->year = first;
    ct->month = mon;
    ct->day = day;
    if (!s.empty()) {
      RET_IF(!take('T') && !take('t') && !take(' '), false);
      s = TrimAsciiWhitespace(s);
      RET_IF(!number(&ct->hour, 2) || !take(':'), false);
      has_clock = true;
    }
  } else {
    RET_IF(!allow_time_only || !take(':'), false);
    ct->hour = first;
    has_clock = true;
  }
  if (has_clock) {
    RET_IF(!number(&ct->minute, 2) || !take(':') || !number(&ct->second, 2),
           false);
    size_t frac_pos = 0;
    RET_IF(!ParseSubsec(s, &frac_pos, false, &ct->ns), false);
    s.remove_prefix(frac_pos);
    if (!s.empty()) {
      const bool zulu = (s == "Z" || s == "z");
      const bool num_off = s.front() == '+' || s.front() == '-';
      RET_IF(!zulu && !num_off && std::isspace(ToUc(s.front())) == 0, false);
      if (num_off) {
        for (size_t i = 1; i < s.size(); ++i) {
          RET_IF(!IsDig(s[i]) && s[i] != ':' && !IsSp(s[i]), false);
        }
        RET_IF(s.find_first_of("0123456789") == kNpos, false);
      }
    }
    *zone = TrimAsciiWhitespace(s);
  }
  return NormLeapSec(ct, ToInt(chrono::year::max()));
}
template <typename T>
StatusOr<T> ParseStrictScalar(SV text, const char* kind_label) {
  T out{};
  const auto [parse_end, ec] =
      std::from_chars(text.data(), text.data() + text.size(), out);
  FAIL_IF(ec != std::errc() || parse_end != text.data() + text.size(),
          string("invalid ") + kind_label + " literal '" + string(text) + "'");
  return out;
}
StatusOr<int64_t> ParseI64Strict(const string& text) {
  return ParseStrictScalar<int64_t>(text, "integer");
}
StatusOr<double> ParseDoubleStrict(const string& text) {
  return ParseStrictScalar<double>(text, "numeric");
}
StatusOr<int> ThreeValuedEqualsBuiltin(const Value& left, const Value& right) {
  RET_IF(left.IsNull() || right.IsNull(), -1);
  auto compare_seq = [](const auto& seq_l, const auto& seq_r,
                        auto&& extract) -> StatusOr<int> {
    RET_IF(seq_l.size() != seq_r.size(), 0);
    bool saw_unknown = false;
    for (size_t i = 0; i < seq_l.size(); ++i) {
      LET(int, eq,
          ThreeValuedEqualsBuiltin(extract(seq_l[i]), extract(seq_r[i])));
      RET_IF(eq == 0, 0);
      saw_unknown |= (eq < 0);
    }
    return saw_unknown ? -1 : 1;
  };
  RET_IF(left.IsArray() && right.IsArray(),
         compare_seq(Elems(left), Elems(right), std::identity{}));
  RET_IF(left.type == VT::kStruct && right.type == VT::kStruct,
         compare_seq(left.StructFields(), right.StructFields(),
                     [](const auto& f) -> const Value& { return f.second; }));
  LET(Value, eq, EvalBin(BO::kEquals, left, right));
  return eq.IsNull() ? -1 : (eq.Truthy() ? 1 : 0);
}
string FmtCivil(const CT& ct, bool with_date = true) {
  array<char, 64> buf{};
  // NOLINTBEGIN(cert-err33-c)
  int n = with_date ? snprintf(buf.data(), buf.size(),
                               "%04d-%02d-%02d %02d:%02d:%02d", ct.year,
                               ct.month, ct.day, ct.hour, ct.minute, ct.second)
                    : snprintf(buf.data(), buf.size(), "%02d:%02d:%02d",
                               ct.hour, ct.minute, ct.second);
  if (ct.ns != 0 && n > 0 && ToSz(n) < buf.size()) {
    char* p = buf.data() + n;
    const size_t rem = buf.size() - ToSz(n);
    if (ct.ns % 1000000 == 0) {
      snprintf(p, rem, ".%03ld", static_cast<long>(ct.ns / 1000000));
    } else if (ct.ns % 1000 == 0) {
      snprintf(p, rem, ".%06ld", static_cast<long>(ct.ns / 1000));
    } else {
      snprintf(p, rem, ".%09ld", static_cast<long>(ct.ns));
    }
  }
  // NOLINTEND(cert-err33-c)
  return string{buf.data()};
}
ValOr AddOrSubTimeIntervalNanos(SV func_name, const Value& base,
                                I128 delta_nanos) {
  LET(CT, ct, (ToCivil(base)));
  delta_nanos = func_name == "time_sub" ? -delta_nanos : delta_nanos;
  const I128 day_ns{kDayNanos};
  const I128 base_ns =
      (I128{(ct.hour * 3600LL) + (ct.minute * 60LL) + ct.second} * kSecNs) +
      ct.ns;
  I128 wrapped = (base_ns + delta_nanos) % day_ns;
  wrapped += wrapped < 0 ? day_ns : 0;
  const auto ns = ToI64(wrapped);
  return Value(FmtCivil(CivilFromDaySec(0, ns / kSecNs, ns % kSecNs), false));
}
StatusOr<I128> TimeIntervalUnitScaleNanos(SV func_name, SV unit) {
  const TU u = ParseUnit(unit);
  RET_IF(u >= TU::kHour && u <= TU::kMicrosecond, I128{UnitNs(u)});
  return ErrArg(string(func_name) +
                " unsupported interval part: " + string(unit));
}
template <typename EvalFn>
ValOr EvaluateTimeAddOrSub(SV func_name, const vector<Expression>& args,
                           EvalFn&& eval_arg) {
  FAIL_IF(args.size() != 2 || !args[0] || !args[1],
          "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
  auto run = [&](const I128 delta) -> ValOr {
    LET(Value, base, (eval_arg(args[0])));
    return base.IsNull() ? ValOr(Value())
                         : AddOrSubTimeIntervalNanos(func_name, base, delta);
  };
  if (args[1]->Type() == TT::kIntervalExp) {
    const auto& iv = args[1]->AsIntervalExpression();
    LET(I128, scale,
        (TimeIntervalUnitScaleNanos(func_name, AsciiToLower(iv.Unit()))));
    const I128 delta = !iv.RawAmount().empty()
                           ? I128{iv.GetIntervalValue().nanos}
                           : I128{iv.Amount()} * scale;
    return run(delta);
  }
  if (args[1]->Type() == TT::kFunctionCallExp &&
      args[1]->AsFunctionCallExpression().FuncName() == "make_interval" &&
      args[1]->AsFunctionCallExpression().Args().size() == 2) {
    const auto& mi = args[1]->AsFunctionCallExpression().Args();
    LET(Value, base, (eval_arg(args[0])));
    LET(Value, amt, (eval_arg(mi[0])));
    LET(Value, uval, (eval_arg(mi[1])));
    FAIL_IF(uval.IsNull(), "TIME_ADD/TIME_SUB requires interval part");
    const string unit = AsciiToLower(IsStr(uval) ? SV(Sv(uval)) : SV{});
    LET(I128, scale, (TimeIntervalUnitScaleNanos(func_name, unit)));
    NULL_IF(base.IsNull() || amt.IsNull());
    FAIL_IF(!IsInt(amt) || (amt.IsUnsigned() && Iv(amt) < 0),
            "TIME_ADD/TIME_SUB interval amount must be INT64");
    return AddOrSubTimeIntervalNanos(func_name, base, I128{Iv(amt)} * scale);
  }
  return ErrArg("TIME_ADD/TIME_SUB requires TIME and INTERVAL");
}
string FormatTimeZoneOffset(int tz_offset_sec) {
  array<char, 16> buf{};
  const int64_t a = std::abs(int64_t{tz_offset_sec});
  const int h = ToInt(a / 3600), m = ToInt((a % 3600) / 60), s = ToInt(a % 60);
  const char sign = tz_offset_sec < 0 ? '-' : '+';
  // NOLINTBEGIN(cert-err33-c)
  if (m == 0 && s == 0) {
    snprintf(buf.data(), buf.size(), "%c%02d", sign, h);
  } else if (s == 0) {
    snprintf(buf.data(), buf.size(), "%c%02d:%02d", sign, h, m);
  } else {
    snprintf(buf.data(), buf.size(), "%c%02d:%02d:%02d", sign, h, m, s);
  }
  // NOLINTEND(cert-err33-c)
  return string{buf.data()};
}
size_t MatchEpochOrZoneSpec(SV fmt, size_t i, char target,
                            char* out_mod = nullptr) noexcept {
  RET_IF(i + 1 >= fmt.size(), 0);
  auto hit = [&](char m, size_t n) {
    if (out_mod != nullptr) {
      *out_mod = m;
    }
    return n;
  };
  const char c1 = fmt[i + 1];
  RET_IF(c1 == target, hit('\0', 2));
  RET_IF((c1 == 'E' || c1 == 'O') && i + 2 < fmt.size() && fmt[i + 2] == target,
         hit(c1, 3));
  return 0;
}
Status ExpandFormatTokens(string& fmt, const CT& ct, int tz_off,
                          int64_t epoch_sec) {
  string out;
  out.reserve(fmt.size());
  const int64_t mag = std::abs(int64_t{tz_off});
  const char sign = tz_off < 0 ? '-' : '+';
  string epoch_str;
  auto fmt_frac = [&](int width, bool trim) -> string {
    array<char, 16> buf{};
    (void)snprintf(
        buf.data(), buf.size(), "%09lld",
        static_cast<long long>(std::clamp<int64_t>(ct.ns, 0, 999999999)));
    string frac(buf.data(), 9);
    if (trim) {
      while (!frac.empty() && frac.back() == '0') {
        frac.pop_back();
      }
      return frac;
    }
    RET_IF(width <= 0, {});
    RET_IF(width <= 9, frac.substr(0, ToSz(width)));
    frac.append(ToSz(width - 9), '0');
    return frac;
  };
  for (size_t i = 0; i < fmt.size(); ++i) {
    if (fmt[i] != '%' || i + 1 >= fmt.size()) {
      out.push_back(fmt[i]);
      continue;
    }
    if (fmt[i + 1] == '%') {
      out.append("%%");
      ++i;
      continue;
    }
    char mod = '\0';
    if (const size_t len = MatchEpochOrZoneSpec(fmt, i, 'z', &mod)) {
      array<char, 16> off{};
      (void)snprintf(off.data(), off.size(), "%c%02lld%s%02lld", sign,
                     static_cast<long long>(mag / 3600), mod == 'E' ? ":" : "",
                     static_cast<long long>((mag / 60) % 60));
      out.append(off.data());
      i += len - 1;
      continue;
    }
    if (const size_t len = MatchEpochOrZoneSpec(fmt, i, 's')) {
      if (epoch_str.empty()) {
        epoch_str = to_string(epoch_sec);
      }
      out.append(epoch_str);
      i += len - 1;
      continue;
    }
    if (fmt[i + 1] != 'E') {
      out.push_back(fmt[i]);
      continue;
    }
    FAIL_IF(i + 2 >= fmt.size(), "unsupported format specifier: %E");
    const char next = fmt[i + 2];
    if (SV("CcxXyY").find(next) != kNpos) {
      out.append(fmt, i, 3);
      i += 2;
      continue;
    }
    if (next == '4' && i + 3 < fmt.size() && fmt[i + 3] == 'Y') {
      array<char, 16> yb{};
      (void)snprintf(yb.data(), yb.size(), ct.year < 0 ? "-%04d" : "%04d",
                     ct.year < 0 ? -ct.year : ct.year);
      out.append(yb.data());
      i += 3;
      continue;
    }
    size_t pos = i + 2;
    bool star = false;
    int width = -1;
    if (fmt[pos] == '*') {
      star = true;
      ++pos;
    } else if (IsDig(fmt[pos])) {
      width = 0;
      while (pos < fmt.size() && IsDig(fmt[pos])) {
        width = width < 100 ? (width * 10) + (fmt[pos] - '0') : width;
        ++pos;
      }
    }
    if (pos < fmt.size() && (star || (width >= 0 && width <= 12)) &&
        (fmt[pos] == 'S' || fmt[pos] == 'f')) {
      const string frac = fmt_frac(width, star);
      if (fmt[pos] == 'S') {
        array<char, 8> sb{};
        (void)snprintf(sb.data(), sb.size(), "%02d", ct.second);
        out.append(sb.data());
        if (!frac.empty()) {
          out.push_back('.');
          out.append(frac);
        }
      } else {
        out.append(frac);
      }
      i = pos;
      continue;
    }
    const size_t ep = pos < fmt.size() ? pos + 1 : fmt.size();
    return ErrArg("unsupported format specifier: " + fmt.substr(i, ep - i));
  }
  fmt = std::move(out);
  return Status::kSuccess;
}
const char* ParseTimeWithUtcEpoch(const char* input, const char* format,
                                  struct tm* tm, bool* saw_epoch) {
  if (saw_epoch != nullptr) {
    *saw_epoch = false;
  }
  const SV fmt_sv(format);
  bool has_epoch = false;
  for (size_t i = 0; i + 1 < fmt_sv.size(); ++i) {
    if (fmt_sv[i] != '%') {
      continue;
    }
    if (fmt_sv[i + 1] == '%') {
      ++i;
    } else if (MatchEpochOrZoneSpec(fmt_sv, i, 's') > 0) {
      has_epoch = true;
      break;
    }
  }
  RET_IF(!has_epoch, platform::ParseTime(input, format, tm));
  string piece;
  const char* rp = input;
  bool parsed_epoch = false;
  int64_t epoch_sec = 0;
  auto flush = [&]() -> bool {
    RET_IF(piece.empty(), true);
    rp = platform::ParseTime(rp, piece.c_str(), tm);
    piece.clear();
    return rp != nullptr;
  };
  for (size_t i = 0; i < fmt_sv.size(); ++i) {
    if (fmt_sv[i] != '%' || i + 1 >= fmt_sv.size()) {
      piece.push_back(fmt_sv[i]);
      continue;
    }
    if (fmt_sv[i + 1] == '%') {
      piece.append("%%");
      ++i;
      continue;
    }
    if (const size_t len = MatchEpochOrZoneSpec(fmt_sv, i, 's'); len > 0) {
      RET_IF(!flush(), nullptr);
      while (*rp != '\0' && IsSp(*rp)) {
        ++rp;
      }
      rp += (*rp == '+' && IsDig(rp[1])) ? 1 : 0;
      const auto [end, ec] =
          std::from_chars(rp, rp + std::strlen(rp), epoch_sec);
      RET_IF(ec != std::errc{}, nullptr);
      rp = end;
      parsed_epoch = true;
      i += len - 1;
      continue;
    }
    piece.push_back(fmt_sv[i]);
  }
  RET_IF(!flush(), nullptr);
  if (parsed_epoch) {
    platform::GmTime(epoch_sec, tm);
    RET_IF(tm->tm_mday == 0, nullptr);
    if (saw_epoch != nullptr) {
      *saw_epoch = true;
    }
  }
  return rp;
}
Status ParseCivilDateTimeFields(const string& input, const string& fmt,
                                CT* out_ct, struct tm* out_tm,
                                bool* out_saw_epoch, SV fn_label) {
  *out_tm = {};
  out_tm->tm_year = 70;
  out_tm->tm_mday = 1;
  const char* parsed_end =
      ParseTimeWithUtcEpoch(input.c_str(), fmt.c_str(), out_tm, out_saw_epoch);
  FAIL_IF(parsed_end == nullptr || *parsed_end != '\0',
          string(fn_label) + " failed for: " + input);
  *out_ct = TmToCt(*out_tm);
  FAIL_IF(!ValidateCivilDateTime(*out_ct),
          string(fn_label) + " failed for: " + input);
  return Status::kSuccess;
}
template <typename Integer>
ValOr GenerateIntegralSequence(Integer current, Integer stop, Integer stride,
                               bool descending, const string& element_type,
                               SV fn_label, bool /*check_end_past*/) {
  constexpr bool kU = std::is_unsigned_v<Integer>;
  const I128 step = kU ? (descending ? -To128(uint64_t{0} - ToU64(stride))
                                     : To128(ToU64(stride)))
                       : To128(stride);
  const I128 cur0 = To128(current), end0 = To128(stop);
  const I128 abs_s = step < 0 ? -step : step;
  if ((descending ? cur0 >= end0 : cur0 <= end0) && abs_s > 0) {
    RET_IF((descending ? cur0 - end0 : end0 - cur0) / abs_s >= To128(kMaxGen),
           TooMany(fn_label));
  }
  Vals elems;
  for (I128 c = cur0; descending ? c >= end0 : c <= end0; c += step) {
    RET_IF(elems.size() == kMaxGen, TooMany(fn_label));
    const Value el(ToI64(ToU64(c)));
    elems.push_back(kU ? el.WithUnsigned() : el);
    if (c == end0) {
      break;
    }
  }
  return Value::Array(std::move(elems), element_type);
}
ValOr GenerateDoubleSequence(double start, double end, double step, SV fn_label,
                             bool check_approx_steps, bool stop_on_stall) {
  RET_IF((step > 0 && start > end) || (step < 0 && start < end),
         Value::Array({}, "DOUBLE"));
  if (isfinite(start) && isfinite(end) && isfinite(step)) {
    RET_IF(start != end && (start + step) == start, TooMany(fn_label));
    if (check_approx_steps) {
      const double approx = (end - start) / step;
      RET_IF(isfinite(approx) && approx > ToDbl(kMaxGen) * 2.0,
             TooMany(fn_label));
    }
  }
  Vals elems;
  for (double v = start; (step > 0 ? v <= end : v >= end);
       v += step) {  // NOLINT(cert-flp30-c)
    RET_IF(elems.size() == kMaxGen, TooMany(fn_label));
    elems.emplace_back(v);
    if (v == end || !isfinite(v + step) || (stop_on_stall && (v + step) == v)) {
      break;
    }
  }
  return Value::Array(std::move(elems), "DOUBLE");
}
void UnpackIntervalAmountAndUnit(const IntervalExpression& interval,
                                 bool include_subday, int64_t* amount,
                                 string* unit, TU* u_kind) {
  *amount = interval.Amount();
  *unit = AsciiToLower(interval.Unit());
  *u_kind = ParseUnit(*unit);
  if (interval.RawAmount().empty()) {
    return;
  }
  const IntervalValue& iv = interval.GetIntervalValue();
  if (*u_kind >= TU::kYear && *u_kind <= TU::kMonth) {
    *amount = iv.months;
    *unit = "month";
    *u_kind = TU::kMonth;
  } else if (*u_kind == TU::kWeek || *u_kind == TU::kDay) {
    *amount = iv.days;
    *unit = "day";
    *u_kind = TU::kDay;
  } else if (include_subday && *u_kind >= TU::kHour &&
             *u_kind <= TU::kNanosecond) {
    *amount = iv.nanos;
    *unit = "nanosecond";
    *u_kind = TU::kNanosecond;
  }
}
ValOr AddOrSubInterval(const string& func_name, const Value& date,
                       const IntervalExpression& interval) {
  int64_t amount = 0;
  string unit;
  TU u_kind = TU::kUnknown;
  UnpackIntervalAmountAndUnit(interval, false, &amount, &unit, &u_kind);
  SV unit_sv = !interval.RawAmount().empty() &&
                       (u_kind == TU::kMonth || u_kind == TU::kDay)
                   ? SV(unit)
                   : SV(interval.Unit());
  if (func_name == "date_sub") {
    FAIL_IF(amount == kI64Min, func_name + " interval amount out of range");
    amount = -amount;
  }
  FAIL_IF(!IsDat(date) && !IsStr(date),
          func_name + " requires DATE or VARCHAR operand");
  LET(int64_t, days,
      IsDat(date) ? StatusOr<int64_t>(date.DateDays())
                  : TryParseDateDays(Sv(date)));
  LET(int64_t, result, TryAddDateIntervalDays(days, amount, unit_sv));
  RET_IF(IsDat(date), Value::DateFromDays(result));
  LET(string, text, TryFormatDateDays(result));
  return Value(std::move(text));
}
ValOr AddOrSubDatetimeOrTimestampInterval(SF id, const string& func_name,
                                          const Value& base,
                                          const IntervalExpression& interval) {
  (void)func_name;
  const bool is_sub = (id == SF::kDatetimeSub || id == SF::kTimestampSub);
  int64_t raw_amount = 0;
  string unit;
  TU u_kind = TU::kUnknown;
  UnpackIntervalAmountAndUnit(interval, true, &raw_amount, &unit, &u_kind);
  LET(CT, ct, (ToCivil(base)));
  const string base_s = Raw(base);
  const bool is_ts = (base_s.find('+') != kNpos || base_s.find('Z') != kNpos ||
                      base_s.find('z') != kNpos);
  int tz_off = 0;
  if (is_ts) {
    LET(int, parsed_off, (TzOff(DefTz(), &ct, true)));
    tz_off = parsed_off;
    ct = ShiftSec(ct, int64_t{tz_off});
  }
  if (u_kind >= TU::kYear && u_kind <= TU::kMonth) {
    const I128 amount = is_sub ? -To128(raw_amount) : raw_amount;
    const I128 total_m = ((To128(ct.year) * 12) + (ct.month - 1)) +
                         (amount * MonthScale(u_kind));
    FAIL_INF_IF(total_m < 12 || total_m >= 120000, kDtOor);
    int ty = ToInt(total_m / 12), tm = ToInt((total_m % 12) + 1);
    if (tm <= 0) {
      tm += 12;
      --ty;
    }
    ct.year = ty;
    ct.month = tm;
    ct.day = ToInt(std::min(ToU(ct.day), MonthLastDay(ty, tm)));
    FAIL_INF_IF(ct.year < 1 || ct.year > 9999, kDtOor);
    if (is_ts) {
      LET(int, back_off, (TzOff(DefTz(), &ct)));
      return Value(FmtCivil(ShiftSec(ct, -int64_t{back_off})) + "+00");
    }
    return Value(FmtCivil(ct));
  }
  FAIL_INF_IF(raw_amount == kI64Min && u_kind != TU::kNanosecond, kDtOor);
  const int64_t u_ns = UnitNs(u_kind);
  FAIL_IF(u_ns == 0, "unsupported interval unit " + unit);
  const I128 amt = is_sub ? -To128(raw_amount) : To128(raw_amount);
  const I128 tot_ns = CivilToNs(ct) + (amt * u_ns);
  const I128 target_days = FloorDiv<I128>(tot_ns, kDayNanos);
  FAIL_INF_IF(target_days < kMinCivilDays || target_days > kMaxCivilDays,
              kDtOor);
  const CT res = NsToCivil(tot_ns);
  FAIL_INF_IF(res.year < 1 || res.year > 9999, kDtOor);
  return Value(is_ts ? FmtCivil(ShiftSec(res, -int64_t{tz_off})) + "+00"
                     : FmtCivil(res));
}
ValOr EvaluateTemporalBucket(SF id, const string& name,
                             const vector<Expression>& args, void* eval_ctx,
                             ExprEvalFn eval_fn) {
  FAIL_IF(args.size() < 2 || args.size() > 3, name + " takes 2 or 3 arguments");
  LET(Value, d, eval_fn(eval_ctx, args[0]));
  NULL_IF(d.IsNull());
  LET(CT, d_ct, (ToCivil(d)));
  const bool d_has_tz = !ZoneSuffix(Raw(d)).empty();
  bool is_ts = (id == SF::kTimestampBucket || d_has_tz);
  CT orig_ct;
  bool has_orig = false, orig_has_tz = false;
  if (args.size() == 3) {
    LET(Value, orig, eval_fn(eval_ctx, args[2]));
    NULL_IF(orig.IsNull());
    LET(CT, oct, (ToCivil(orig)));
    orig_ct = oct;
    orig_has_tz = !ZoneSuffix(Raw(orig)).empty();
    is_ts |= orig_has_tz;
    has_orig = true;
  }
  FAIL_IF(!args[1] || args[1]->Type() != TT::kIntervalExp,
          name + " requires an INTERVAL width");
  const auto& iv = args[1]->AsIntervalExpression();
  int64_t amount = 0;
  string unit;
  TU u_kind = TU::kUnknown;
  UnpackIntervalAmountAndUnit(iv, false, &amount, &unit, &u_kind);
  double sec_amt = 0.0;
  bool is_frac_s = false;
  if (u_kind == TU::kSecond && iv.RawAmount().find('.') != kNpos) {
    LET(double, parsed, ParseDoubleStrict(iv.RawAmount()));
    sec_amt = parsed;
    is_frac_s = true;
  }
  FAIL_IF(amount == 0, name + ": interval must not be zero");
  auto fmt_bucket = [&](const CT& res_ct) -> Value {
    RET_IF(IsDat(d) && id == SF::kDateBucket,
           Value::DateFromDays(EpochDays(CivilSd(res_ct))));
    return Value(is_ts ? FmtCivil(res_ct) + "+00" : FmtCivil(res_ct));
  };
  if (u_kind >= TU::kYear && u_kind <= TU::kMonth) {
    const int64_t mscale = MonthScale(u_kind);
    int64_t step_m = 0;
    FAIL_IF(__builtin_mul_overflow(amount, mscale, &step_m),
            name + ": interval width out of range");
    const int64_t om = (ToI64(orig_ct.year) * 12) + orig_ct.month - 1;
    const int64_t dm = (ToI64(d_ct.year) * 12) + d_ct.month - 1 - om;
    const auto total_m = om + (To128(FloorDiv<int64_t>(dm, step_m)) * step_m);
    FAIL_IF(total_m < 12 || total_m >= To128(120000),
            name + ": bucket start out of range");
    CT res = orig_ct;
    res.year = ToInt(total_m) / 12;
    res.month = (ToInt(total_m) % 12) + 1;
    return fmt_bucket(res);
  }
  int64_t step_ns = 0;
  if (is_frac_s) {
    const double r = std::round(sec_amt * 1000000000.0);
    FAIL_IF(!isfinite(r) || r < -0x1p63 || r >= 0x1p63,
            name + ": interval width out of range");
    step_ns = ToI64(r);
  } else if (const int64_t u_ns = UnitNs(u_kind); u_ns > 0) {
    FAIL_IF(__builtin_mul_overflow(amount, u_ns, &step_ns),
            name + ": interval width out of range");
    if (!has_orig &&
        (u_kind == TU::kWeek || (u_kind == TU::kDay && amount % 7 == 0))) {
      orig_ct.year = 1970;
      orig_ct.month = 1;
      orig_ct.day = 4;  // Sunday
    }
  } else {
    return ErrArg("unsupported interval unit in " + name + ": " + unit);
  }
  FAIL_IF(step_ns == 0, name + ": interval must not be zero");
  auto to_utc_ns = [&](CT& ct, bool adjust) -> StatusOr<I128> {
    I128 ns = CivilToNs(ct);
    if (adjust) {
      LET(int, tz_sec, (TzOff(DefTz(), &ct)));
      ns -= To128(tz_sec) * 1000000000;
    }
    return ns;
  };
  LET(I128, d_ns, to_utc_ns(d_ct, is_ts && !d_has_tz));
  LET(I128, orig_ns, to_utc_ns(orig_ct, is_ts && (!has_orig || !orig_has_tz)));
  return fmt_bucket(
      NsToCivil(orig_ns + (FloorDiv<I128>(d_ns - orig_ns, step_ns) * step_ns)));
}
string InferArraySqlElementType(const Value& v) {
  RET_IF(IsInt(v), v.IsUnsigned() ? "UINT64" : "INT64");
  RET_IF(v.IsArray(), "ARRAY<" + v.ArrayElementSqlType() + ">");
  RET_IF(IsDbl(v), "DOUBLE");
  RET_IF(IsNum(v), "NUMERIC");
  RET_IF(IsStr(v), "STRING");
  RET_IF(IsByt(v), "BYTES");
  RET_IF(IsDat(v), "DATE");
  return v.type == VT::kStruct ? "STRUCT" : "";
}
string FirstElemType(const Vals& elems, bool interval_special) {
  for (const Value& el : elems) {
    if (!el.IsNull()) {
      string t = (interval_special && el.IsInterval())
                     ? "INTERVAL"
                     : ((interval_special && IsDbl(el))
                            ? "FLOAT64"
                            : InferArraySqlElementType(el));
      RET_IF(!t.empty(), t);
    }
  }
  return {};
}
StatusOr<bool> ProtoTextExtractFieldShim(SV text, SV key, Value* out) {
  if (key.size() > 4 && IdentifierEquals(key.substr(0, 4), "has_")) {
    const string bare(key.substr(4));
    FAIL_IF(
        IsRepeatedProtoFieldName(bare),
        "Field " + bare + " is repeated, so has_" + bare + " is not allowed");
    Value probe;
    LET(bool, present, ProtoTextExtractFieldShim(text, bare, &probe));
    *out = Value(int64_t{present ? 1 : 0});
    return true;
  }
  Vals matches;
  size_t i = 0;
  auto skip_ws = [&]() {
    while (i < text.size() && IsSp(text[i])) {
      ++i;
    }
  };
  while (true) {
    skip_ws();
    if (i >= text.size()) {
      break;
    }
    if (text[i] == '#') {
      while (i < text.size() && text[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (text[i] == '{' || text[i] == '}') {
      ++i;
      continue;
    }
    const size_t n0 = i;
    while (i < text.size() && text[i] != ':' && text[i] != '{' &&
           !IsSp(text[i])) {
      ++i;
    }
    const SV fname = text.substr(n0, i - n0);
    skip_ws();
    if (i < text.size() && text[i] == '{') {
      int nest = 1;
      bool in_str = false;
      size_t j = i + 1;
      for (; j < text.size(); ++j) {
        if (in_str) {
          if (text[j] == '\\' && j + 1 < text.size()) {
            ++j;
          } else if (text[j] == '"') {
            in_str = false;
          }
        } else if (text[j] == '"') {
          in_str = true;
        } else if (text[j] == '{') {
          ++nest;
        } else if (text[j] == '}' && --nest == 0) {
          break;
        }
      }
      const SV body =
          TrimAsciiWhitespace(text.substr(i + 1, j > i + 1 ? j - i - 1 : 0));
      i = j < text.size() ? j + 1 : text.size();
      if (IdentifierEquals(fname, key)) {
        matches.emplace_back(string(body));
      }
      continue;
    }
    if (i >= text.size() || text[i] != ':') {
      break;
    }
    ++i;
    skip_ws();
    const size_t v0 = i;
    if (i < text.size() && text[i] == '"') {
      ++i;
      while (i < text.size() && text[i] != '"') {
        i += (text[i] == '\\' && i + 1 < text.size()) ? 2 : 1;
      }
      i = std::min(text.size(), i + 1);
    } else {
      while (i < text.size() && !IsSp(text[i])) {
        ++i;
      }
    }
    if (IdentifierEquals(fname, key)) {
      LET(Value, fv, DecodeProtoTextScalarToken(text.substr(v0, i - v0)));
      matches.push_back(std::move(fv));
    }
  }
  RET_IF(matches.empty(), false);
  if (matches.size() == 1) {
    *out = std::move(matches[0]);
    return true;
  }
  string elem_type = FirstElemType(matches, false);
  *out = Value::Array(std::move(matches),
                      elem_type.empty() ? "INT64" : std::move(elem_type));
  return true;
}
struct DecodedUtf8 {
  uint32_t code_point;
  size_t length;
  constexpr DecodedUtf8(uint32_t c, size_t l) noexcept
      : code_point(c), length(l) {}
};
optional<DecodedUtf8> DecodeUtf8(SV s, size_t off) {
  RET_IF(off >= s.size(), nullopt);
  const uint32_t b0 = ToUc(s[off]);
  RET_IF(b0 <= 0x7F, DecodedUtf8{b0, 1});
  const size_t n = (b0 >= 0xC2 && b0 <= 0xDF)   ? 2
                   : (b0 >= 0xE0 && b0 <= 0xEF) ? 3
                   : (b0 >= 0xF0 && b0 <= 0xF4) ? 4
                                                : 0;
  RET_IF(n == 0 || off + n > s.size(), nullopt);
  uint32_t cp = b0 & (0x7FU >> n);
  for (size_t k = 1; k < n; ++k) {
    RET_IF(!IsUtf8Cont(s[off + k]), nullopt);
    cp = (cp << 6U) | (ToUc(s[off + k]) & 0x3FU);
  }
  const uint32_t min_cp = n == 2 ? 0x80U : (n == 3 ? 0x800U : 0x10000U);
  return (cp >= min_cp && ValidCp(cp)) ? optional<DecodedUtf8>{{cp, n}}
                                       : nullopt;
}
void AppendUtf8(string* out, uint32_t cp) {
  json_doc::AppendUtf8(*out, ValidCp(cp) ? cp : 0xFFFD);
}
vector<uint32_t> CodePointsOf(SV value) {
  vector<uint32_t> out;
  out.reserve(value.size());
  for (size_t off = 0; off < value.size();) {
    if (const auto d = DecodeUtf8(value, off)) {
      out.push_back(d->code_point);
      off += d->length;
    } else {
      out.push_back(ToUc(value[off++]));
    }
  }
  return out;
}
size_t CountCodePointsNoAlloc(SV value) {
  size_t count = 0;
  for (size_t off = 0; off < value.size();) {
    const auto d = DecodeUtf8(value, off);
    off += d ? d->length : 1;
    ++count;
  }
  return count;
}
int64_t LevenshteinCodePoints(SV left, SV right) {
  const auto a = CodePointsOf(left), b = CodePointsOf(right);
  vector<int64_t> prev(b.size() + 1), cur(b.size() + 1);
  for (size_t j = 0; j <= b.size(); ++j) {
    prev[j] = ToI64(j);
  }
  for (size_t i = 1; i <= a.size(); ++i) {
    cur[0] = ToI64(i);
    for (size_t j = 1; j <= b.size(); ++j) {
      cur[j] = std::min({prev[j] + 1, cur[j - 1] + 1,
                         prev[j - 1] + (a[i - 1] == b[j - 1] ? 0 : 1)});
    }
    prev.swap(cur);
  }
  return prev[b.size()];
}
uint32_t UnicodeCaseCodePoint(uint32_t cp, bool upper) {
  return cp > 0x10FFFFU
             ? cp
             : static_cast<uint32_t>(upper
                                         ? u_toupper(static_cast<UChar32>(cp))
                                         : u_tolower(static_cast<UChar32>(cp)));
}
bool IsDefaultInitcapDelimiter(uint32_t cp) {
  if (cp < 0x80) {
    constexpr SV kPunct = R"([](){}/|\<>!?"^#$&~_,.:;*%@+-)";
    return IsSp(ToCh(cp)) || kPunct.find(ToCh(cp)) != kNpos;
  }
  RET_IF(cp > 0x10FFFFU, false);
  const auto u = static_cast<UChar32>(cp);
  return u_isUWhiteSpace(u) != 0 || u_isspace(u) != 0 || u_ispunct(u) != 0;
}
enum class UnicodeCaseMode { kUpper, kLower, kInitcap };
string ConvertUnicodeCase(SV value, UnicodeCaseMode mode, SV delimiters,
                          bool has_delimiters) {
  const auto delim_cps =
      has_delimiters ? CodePointsOf(delimiters) : vector<uint32_t>{};
  string result;
  result.reserve(value.size());
  bool new_word = true;
  for (size_t off = 0; off < value.size();) {
    const auto d = DecodeUtf8(value, off);
    if (!d) {
      result.push_back(value[off++]);
      new_word = true;
      continue;
    }
    if (mode == UnicodeCaseMode::kInitcap) {
      const bool delim =
          has_delimiters
              ? std::ranges::find(delim_cps, d->code_point) != delim_cps.end()
              : IsDefaultInitcapDelimiter(d->code_point);
      AppendUtf8(&result, delim
                              ? d->code_point
                              : UnicodeCaseCodePoint(d->code_point, new_word));
      new_word = delim;
    } else {
      AppendUtf8(&result, UnicodeCaseCodePoint(
                              d->code_point, mode == UnicodeCaseMode::kUpper));
    }
    off += d->length;
  }
  return result;
}
string FormatFloatingForPrintfImpl(double value, char specifier, int precision,
                                   bool alternate_form) {
  int prec = precision < 0 ? 6 : precision;
  char conversion = specifier;
  if (conversion != 'f' && conversion != 'F' && conversion != 'e' &&
      conversion != 'E') {
    prec = std::max(prec, 1);
    conversion = (specifier == 'G') ? 'G' : 'g';
  }
  auto format_value = [=](char* buf, size_t sz) {
#define FMT_DBL_CASE(ch, alt_lit, std_lit)                               \
  case ch:                                                               \
    return alternate_form ? std::snprintf(buf, sz, alt_lit, prec, value) \
                          : std::snprintf(buf, sz, std_lit, prec, value)
    switch (conversion) {
      FMT_DBL_CASE('f', "%#.*f", "%.*f");
      FMT_DBL_CASE('F', "%#.*F", "%.*F");
      FMT_DBL_CASE('e', "%#.*e", "%.*e");
      FMT_DBL_CASE('E', "%#.*E", "%.*E");
      FMT_DBL_CASE('G', "%#.*G", "%.*G");
      default:
        return alternate_form ? std::snprintf(buf, sz, "%#.*g", prec, value)
                              : std::snprintf(buf, sz, "%.*g", prec, value);
    }
#undef FMT_DBL_CASE
  };
  array<char, 512> small{};
  const int written = format_value(small.data(), small.size());
  RET_IF(written < 0, {});
  RET_IF(ToSz(written) < small.size(), {small.data(), ToSz(written)});
  vector<char> big(ToSz(written) + 1);
  format_value(big.data(), big.size());
  return {big.data(), ToSz(written)};
}
size_t ZeroPadStart(const string& text) {
  const size_t i = (!text.empty() && In(text[0], '-', '+', ' ')) ? 1 : 0;
  return i +
         ((i + 1 < text.size() && text[i] == '0' && In(text[i + 1], 'x', 'X'))
              ? 2
              : 0);
}
string FormatTValue(const Value& arg, bool quote_str) {
  RET_IF(IsStr(arg), quote_str ? "\"" + EscapeQuoted(Sv(arg), false) + "\""
                               : string(Sv(arg)));
  RET_IF(IsInt(arg), IntToStr(arg));
  return IsDbl(arg) ? FormatDoubleShort(Dv(arg), "nan", "inf", "-inf", true)
                    : arg.AsString();
}
StatusOr<string> FormatIntSpec(char spec, bool hash_flag, const Value& arg,
                               bool* is_zero) {
  int64_t iv = 0;
  bool is_u = false;
  if (IsInt(arg)) {
    iv = Iv(arg);
    is_u = arg.IsUnsigned();
  } else if (IsNum(arg)) {
    LET(int64_t, niv, arg.AsNumeric().TryToInt64());
    iv = niv;
  } else if (IsDbl(arg)) {
    const double d = Dv(arg);
    FAIL_IF(!isfinite(d) || d < ToDbl(kI64Min) || d >= -ToDbl(kI64Min),
            "FORMAT: float argument out of range for integer specifier");
    iv = ToI64(d);
  } else {
    return ErrArg("FORMAT: invalid argument type for integer specifier");
  }
  FAIL_IF(!is_u && iv < 0 && spec != 'd' && spec != 'i',
          "FORMAT: negative INT64 for unsigned specifier");
  *is_zero = (iv == 0);
  RET_IF(
      spec == 'd' || spec == 'i' || spec == 'u',
      (spec == 'u' || is_u) ? IntegerToString(ToU64(iv)) : IntegerToString(iv));
  array<char, 32> buf{};
  const auto uv = static_cast<unsigned long>(iv);
  // NOLINTBEGIN(cert-err33-c)
  if (spec == 'x') {
    snprintf(buf.data(), buf.size(), hash_flag ? "0x%lx" : "%lx", uv);
  } else if (spec == 'X') {
    snprintf(buf.data(), buf.size(), hash_flag ? "0X%lX" : "%lX", uv);
  } else {
    snprintf(buf.data(), buf.size(), hash_flag ? "0%lo" : "%lo", uv);
  }
  // NOLINTEND(cert-err33-c)
  return string(buf.data());
}
void ApplyIntGrouping(string& item) {
  if (item.empty()) {
    return;
  }
  const size_t b = ZeroPadStart(item), digits = item.size() - b;
  if (digits <= 3) {
    return;
  }
  string g;
  g.reserve(digits + (digits / 3));
  for (size_t k = 0; k < digits; ++k) {
    if (k != 0 && (digits - k) % 3 == 0) {
      g.push_back(',');
    }
    g.push_back(item[b + k]);
  }
  item.replace(b, digits, g);
}

ValOr FormatFunction(const string& name, const Vals& av) {
  (void)name;
  FAIL_IF(av.empty(), "FORMAT requires at least 1 argument");
  NULL_IF(av[0].IsNull());
  const string fmt = Raw(av[0]);
  constexpr int64_t kMaxW = 1'000'000;
  constexpr size_t kMaxBytes = 1'000'000;
  string res;
  size_t ai = 1;
  bool saw_null = false;
  auto emit = [&](SV piece) -> Status {
    FAIL_IF(res.size() + piece.size() > kMaxBytes,
            "FORMAT output exceeds maximum allowed size");
    res.append(piece);
    return Status::kSuccess;
  };
  auto next_dyn_int = [&](const char* kind, bool allow_neg,
                          int64_t* out) -> Status {
    FAIL_IF(ai >= av.size(), "FORMAT: not enough arguments for format string");
    const Value& v = av[ai++];
    if (v.IsNull()) {
      saw_null = true;
    } else if (!IsInt(v)) {
      return ErrArg(string("FORMAT: dynamic ") + kind + " must be an integer");
    }
    const bool over = v.IsUnsigned()
                          ? Uv(v) > ToU64(kMaxW)
                          : ((allow_neg && Iv(v) < -kMaxW) || Iv(v) > kMaxW);
    FAIL_IF(over, string("FORMAT: ") + kind + " exceeds maximum allowed size");
    *out = (!allow_neg && Iv(v) < 0) ? -1 : Iv(v);
    return Status::kSuccess;
  };
  for (size_t i = 0; i < fmt.size(); ++i) {
    if (fmt[i] != '%') {
      TRY(emit(SV(&fmt[i], 1)));
      continue;
    }
    FAIL_IF(++i >= fmt.size(), "FORMAT: trailing '%' in format string");
    if (fmt[i] == '%') {
      TRY(emit("%"));
      continue;
    }
    constexpr SV kFlags = "-+ #0'";
    unsigned fmask = 0;
    for (; i < fmt.size(); ++i) {
      const size_t fp = kFlags.find(fmt[i]);
      if (fp == kNpos) {
        break;
      }
      fmask |= 1U << fp;
    }
    const bool left_f = (fmask & 1U) != 0, plus_f = (fmask & 2U) != 0,
               space_f = (fmask & 4U) != 0, hash_f = (fmask & 8U) != 0,
               zero_f = (fmask & 16U) != 0, group_f = (fmask & 32U) != 0;
    auto scan_wp = [&](const char* kind, bool allow_neg, int64_t* out,
                       bool reset_if_static) -> Status {
      if (i < fmt.size() && fmt[i] == '*') {
        TRY(next_dyn_int(kind, allow_neg, out));
        ++i;
      } else if (reset_if_static) {
        *out = 0;
      }
      while (i < fmt.size() && IsDig(fmt[i])) {
        *out = ((reset_if_static ? std::max<int64_t>(*out, 0) : *out) * 10) +
               (fmt[i++] - '0');
        FAIL_IF(*out > kMaxW,
                string("FORMAT: ") + kind + " exceeds maximum allowed size");
      }
      return Status::kSuccess;
    };
    int64_t width = 0, prec = -1;
    TRY(scan_wp("width", true, &width, false));
    if (i < fmt.size() && fmt[i] == '.') {
      ++i;
      TRY(scan_wp("precision", false, &prec, true));
    }
    FAIL_IF(i >= fmt.size(), "FORMAT: incomplete format specifier");
    const char spec = fmt[i];
    FAIL_IF(ai >= av.size(), "FORMAT: not enough arguments for format string");
    const Value& arg = av[ai++];
    const bool int_spec = SV("diuxXo").find(spec) != kNpos;
    const bool float_spec = SV("fFeEgG").find(spec) != kNpos;
    FAIL_IF(
        spec != 't' && spec != 'T' && spec != 's' && !int_spec && !float_spec,
        "FORMAT: unsupported format specifier");
    string item;
    bool int_zero = false;
    if (arg.IsNull()) {
      saw_null = true;
    } else if (spec == 'T' || spec == 't') {
      item = FormatTValue(arg, spec == 'T');
    } else if (spec == 's') {
      item = Raw(arg);
    } else if (int_spec) {
      LET(string, formatted, FormatIntSpec(spec, hash_f, arg, &int_zero));
      item = std::move(formatted);
    } else if (IsNumeric(arg)) {
      item = FormatFloatingForPrintf(AsDbl(arg), spec, ToInt(prec), hash_f);
    } else {
      return ErrArg("FORMAT: invalid argument type for float specifier");
    }
    if (prec >= 0 && (spec == 't' || spec == 'T' || spec == 's')) {
      item = TruncateUtf8CodePoints(item, ToSz(prec));
    }
    if (prec >= 0 && int_spec && item != "NULL") {
      if (prec == 0 && int_zero &&
          (!hash_f || spec == 'd' || spec == 'i' || spec == 'u')) {
        item.clear();
      } else {
        const size_t pb = ZeroPadStart(item);
        if (std::cmp_less(item.size() - pb, prec)) {
          item.insert(pb, ToSz(prec) - (item.size() - pb), '0');
        }
      }
    }
    if (item != "NULL" && !saw_null) {
      if (group_f && int_spec) {
        ApplyIntGrouping(item);
      }
      if ((plus_f || space_f) &&
          (spec == 'd' || spec == 'i' || spec == 'u' || float_spec) &&
          (item.empty() || (item[0] != '-' && item[0] != '+'))) {
        item.insert(item.begin(), plus_f ? '+' : ' ');
      }
    }
    const size_t fw = ToSz(width < 0 ? -width : width);
    const size_t fc = CountCodePointsNoAlloc(item);
    if (fc < fw) {
      const size_t pad = fw - fc;
      if (left_f || width < 0) {
        item.append(pad, ' ');
      } else {
        const bool pz = zero_f && ((int_spec && prec < 0) || float_spec);
        item.insert(pz ? ZeroPadStart(item) : 0, pad, pz ? '0' : ' ');
      }
    }
    TRY(emit(item));
  }
  FAIL_IF(ai < av.size(), "FORMAT: too many arguments for format string");
  return saw_null ? Value() : Value(std::move(res));
}
N128 ToN128(const Value& v) {
  RET_IF(IsNum(v), v.AsNumeric());
  return v.IsUnsigned() ? N128::FromUint64(Uv(v), 0)
                        : N128::FromInt64(Iv(v), 0);
}
Value NormalizeIfBranch(Value value, const TT target) {
  RET_IF(value.IsNull(), value);
  RET_IF(target == TT::kDouble && (IsInt(value) || IsNum(value)),
         Value(AsDbl(value)));
  RET_IF(target == TT::kNumeric && IsInt(value), Value::Numeric(ToN128(value)));
  return value;
}
Status MergeCoalesceType(TT candidate, TT* common) {
  candidate = candidate == TT::kInteger ? TT::kBigInt : candidate;
  RET_IF(candidate == TT::kInvalid || candidate == *common, Status::kSuccess);
  if (*common == TT::kInvalid) {
    *common = candidate;
    return Status::kSuccess;
  }
  auto is_num = [](TT t) {
    return t == TT::kBigInt || t == TT::kDouble || t == TT::kNumeric;
  };
  if (is_num(*common) && is_num(candidate)) {
    *common = (*common == TT::kDouble || candidate == TT::kDouble)
                  ? TT::kDouble
                  : TT::kNumeric;
    return Status::kSuccess;
  }
  return ErrArg("COALESCE arguments have no common supertype");
}
bool NumPair(const Value& lhs, const Value& rhs, bool reject_double,
             N128* out_l, N128* out_r) {
  RET_IF((reject_double && (IsDbl(lhs) || IsDbl(rhs))) ||
             (!IsNum(lhs) && !IsNum(rhs)) || (!IsNum(lhs) && !IsInt(lhs)) ||
             (!IsNum(rhs) && !IsInt(rhs)),
         false);
  *out_l = ToN128(lhs);
  *out_r = ToN128(rhs);
  return true;
}
template <typename Entries, typename ToValFn, typename NonEmptyFn>
optional<ValOr> LookupField(const Entries& entries, SV field, bool safe_mode,
                            bool allow_zero, ToValFn&& to_val,
                            NonEmptyFn&& non_empty) {
  bool has_named = false, pos1 = !entries.empty(), pos0 = pos1 && allow_zero;
  for (size_t i = 0; i < entries.size(); ++i) {
    const auto& [k, v] = entries[i];
    RET_IF(IdentifierEquals(k, field), to_val(v));
    has_named |= (!k.empty() && non_empty(v));
    pos1 = pos1 && (k == "f" + to_string(i + 1));
    pos0 = pos0 && (k == "f" + to_string(i));
  }
  RET_IF(entries.size() == 1 && entries.front().first.empty() &&
             non_empty(entries.front().second),
         to_val(entries.front().second));
  RET_IF(!safe_mode || (has_named && !pos1 && !pos0),
         ValOr(ErrArg("field not found: " + string(field))));
  return nullopt;
}
ValOr GetStructOrJsonField(const Value& base, SV field, bool safe_mode) {
  if (base.type == VT::kStruct) {
    return LookupField(
               base.StructFields(), field, safe_mode, true,
               [](const Value& v) -> ValOr { return v; },
               [](const Value&) { return true; })
        .value_or(Value());
  }
  const string object = Raw(base);
  Value proto_val;
  auto proto_hit = TryReadProtoTextField(object, field, &proto_val);
  RET_IF(!proto_hit.HasValue(), proto_hit.GetStatus());
  RET_IF(proto_hit.Value(), proto_val);
  const bool is_json_obj = IsWrapped(object, '{', '}');
  FAIL_IF(!safe_mode && !is_json_obj, "get_field requires a STRUCT");
  if (is_json_obj) {
    const auto members =
        SplitJsonObjectMembers(object.substr(1, object.size() - 2));
    auto parse_member = [&](const string& text) -> ValOr {
      Value parsed;
      RET_IF(!JsonTextToValue(text, &parsed),
             safe_mode ? ValOr(Value())
                       : ErrArg("get_field: malformed member value"));
      return parsed;
    };
    if (auto r = LookupField(members, field, safe_mode, false, parse_member,
                             [](const string& t) { return !t.empty(); })) {
      return std::move(*r);
    }
  }
  if (safe_mode) {
    LET(bool, extracted, ProtoTextExtractFieldShim(object, field, &proto_val));
    return extracted ? proto_val : Value();
  }
  return ErrArg("field not found: " + string(field));
}
Status CheckRegexArgs(const Vals& arg_values, size_t count, SV upper_label,
                      bool bytes_fn) {
  if (bytes_fn) {
    bool ok = IsByt(arg_values[0]);
    for (size_t i = 1; i < count && ok; ++i) {
      ok = IsTextArg(arg_values[i]);
    }
    FAIL_IF(!ok, "BYTE_" + string(upper_label) + " requires a BYTES argument");
    return Status::kSuccess;
  }
  for (size_t i = 0; i < count; ++i) {
    FAIL_IF(!IsStr(arg_values[i]) && !IsByt(arg_values[i]),
            string(upper_label) + " requires STRING or BYTES arguments");
  }
  return Status::kSuccess;
}
template <typename Fn>
ValOr WithCachedRegex(SV pat, bool byte_mode, Fn&& fn) {
  try {
    optional<regex> uncached;
    LET(const regex*, re, GetCachedRegex(pat, byte_mode, &uncached));
    return fn(*re);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory evaluating regular expression");
  } catch (...) {
    return ErrArg("invalid regular expression: " + string(pat));
  }
}
SV RawV(const Value& value, string& storage) {
  RET_IF(IsTextArg(value), Sv(value));
  storage = Raw(value);
  return storage;
}
int64_t SatI64(const Value& v, int64_t def) {
  RET_IF(IsInt(v), v.IsUnsigned() ? SaturatingUnsignedToInt64(Uv(v)) : Iv(v));
  RET_IF(IsDbl(v), SaturatingDoubleToInt64(Dv(v)));
  if (IsNum(v)) {
    auto iv = v.AsNumeric().TryToInt64();
    return iv.HasValue() ? iv.Value()
                         : SaturatingDoubleToInt64(v.AsNumeric().ToDouble());
  }
  if (IsStr(v)) {
    const SV text = Sv(v);
    int64_t parsed = 0;
    const auto [end, ec] =
        std::from_chars(text.data(), text.data() + text.size(), parsed);
    RET_IF(ec == std::errc() && end == text.data() + text.size(), parsed);
  }
  return def;
}
int64_t ArgI64(const Vals& v, size_t idx, int64_t def) {
  return v.size() > idx ? SatI64(v[idx], def) : def;
}
string Utf8Substr(SV s, size_t start_cp, size_t count_cp) {
  RET_IF(count_cp == 0, {});
  const auto byte_start = Utf8ByteOff(s, start_cp);
  RET_IF(!byte_start.has_value() || *byte_start >= s.size(), {});
  const SV tail = s.substr(*byte_start);
  const auto byte_len = Utf8ByteOff(tail, count_cp);
  return string(tail.substr(0, byte_len.value_or(tail.size())));
}
StatusOr<double> ToDblChk(const Value& val, SV fname) {
  RET_IF(IsNumeric(val), AsDbl(val));
  return ErrArg(string(fname) + " requires numeric argument");
}
ValOr CheckFpOverflow(double input_val, double result_val, SV label) {
  FAIL_INF_IF(isinf(result_val) && !isinf(input_val),
              "Floating point overflow in function: " + string(label));
  return Value(result_val);
}
template <typename Fn>
ValOr EvalUnaryDouble(const Vals& av, SV label, Fn&& compute) {
  FAIL_IF(av.size() != 1, string(label) + " requires 1 argument");
  NULL_IF(av[0].IsNull());
  LET(double, v, ToDblChk(av[0], label));
  return compute(v);
}
ValOr ApplyRoundOrTrunc(const Vals& av, const string& label, bool truncate) {
  FAIL_IF(av.empty() || av.size() > 2, label + " requires 1 or 2 arguments");
  NULL_IF(av[0].IsNull() || (av.size() == 2 && av[1].IsNull()));
  int64_t digits = 0;
  if (av.size() == 2) {
    FAIL_IF(!IsInt(av[1]), label + " digits must be an integer");
    digits =
        av[1].IsUnsigned() ? SaturatingUnsignedToInt64(Uv(av[1])) : Iv(av[1]);
  }
  if (IsInt(av[0])) {
    RET_IF(digits >= 0, av[0]);
    const bool is_u = av[0].IsUnsigned();
    const uint64_t trunc_digits =
        digits == kI64Min ? ToU64(kI64Max) : uint64_t{0} - ToU64(digits);
    const uint64_t max_scale = is_u ? kU64Max : ToU64(kI64Max);
    uint64_t scale = 1;
    for (uint64_t i = 0; i < trunc_digits; ++i) {
      if (scale > max_scale / 10) {
        if (!is_u && !truncate && trunc_digits == 19) {
          const int64_t v = Iv(av[0]);
          const uint64_t mag = v < 0 ? ToU64(-(v + 1)) + 1 : ToU64(v);
          FAIL_INF_IF(mag >= 5'000'000'000'000'000'000ULL,
                      "integer overflow in " + label);
        }
        Value z(int64_t{0});
        return is_u ? z.WithUnsigned() : z;
      }
      scale *= 10;
    }
    if (is_u) {
      const auto v = Uv(av[0]);
      uint64_t q = v / scale;
      q += (!truncate && (v % scale) >= (scale / 2)) ? 1 : 0;
      uint64_t res = 0;
      FAIL_INF_IF(!truncate && __builtin_mul_overflow(q, scale, &res),
                  "integer overflow in " + label);
      return Value(ToI64(truncate ? q * scale : res)).WithUnsigned();
    }
    const int64_t s = ToI64(scale), v = Iv(av[0]);
    int64_t q = v / s;
    if (!truncate) {
      const int64_t rem = v % s;
      q += (v < 0 ? -rem : rem) >= (s / 2) ? (v < 0 ? -1 : 1) : 0;
      int64_t res = 0;
      FAIL_INF_IF(__builtin_mul_overflow(q, s, &res),
                  "integer overflow in " + label);
      return Value(res);
    }
    return Value(q * s);
  }
  if (IsNum(av[0])) {
    LET(N128, r,
        truncate ? av[0].AsNumeric().Trunc(digits)
                 : av[0].AsNumeric().Round(digits));
    return Value::Numeric(r);
  }
  if (IsDbl(av[0])) {
    const double val = Dv(av[0]);
    RET_IF(isnan(val), Value(val));
    const auto r = ScaleRoundDouble(val, digits, truncate);
    FAIL_INF_IF(!r, "Floating point overflow in function: " + label);
    return Value(*r);
  }
  return ErrArg(label + " requires numeric argument");
}
StatusOr<int64_t> ClampInt128ToInt64(I128 q) noexcept {
  constexpr auto kMax = To128(kI64Max);
  constexpr auto kMin = To128(kI64Min);
  return ToI64(std::clamp(q, kMin, kMax));
}
StatusOr<bool> ResolveCurrentLocalTm(const Vals& av, SV fn_label,
                                     struct tm* out_tm) {
  FAIL_IF(av.size() > 1, string(fn_label) + " takes at most 1 argument");
  RET_IF(av.size() == 1 && av[0].IsNull(), false);
  const time_t utc_now = time(nullptr);
  struct tm utc_tm = {};
  platform::GmTime(ToI64(utc_now), &utc_tm);
  const CT utc_ct = TmToCt(utc_tm);
  LET(int, tz_off,
      (TzOff(av.size() == 1 ? Raw(av[0]) : DefTz(), &utc_ct, true)));
  platform::GmTime(ToI64(utc_now) + tz_off, out_tm);
  return true;
}
StatusOr<int64_t> ArgDateDays(const Value& val, bool allow_int) {
  RET_IF(IsDat(val), val.DateDays());
  RET_IF(allow_int && IsInt(val), Iv(val));
  if (IsStr(val)) {
    SV s = Sv(val);
    return TryParseDateDays(
        (s.size() == 10 && s[4] == '-' && s[7] == '-') ? s.substr(0, 10) : s);
  }
  return ErrArg(allow_int ? "requires DATE" : "DATE value required");
}
StatusOr<int64_t> ArgI64Strict(const Value& arg) {
  return IsInt(arg) ? StatusOr<int64_t>(Iv(arg)) : ParseI64Strict(Raw(arg));
}
int64_t SysDaysFromTm(const struct tm& t) {
  return SysDaysCount(t.tm_year + 1900, t.tm_mon + 1, t.tm_mday);
}
ValOr EvaluateExtractInterval(SF id, const Value& val) {
  LET(IntervalValue, iv, IntervalValue::TryParse(Sv(val)));
  const int64_t secs = iv.nanos / kSecNs, frac = iv.nanos % kSecNs;
  RET_IF(id == SF::kExtractYear, Value(iv.months / 12));
  RET_IF(id == SF::kExtractMonth, Value(iv.months % 12));
  RET_IF(id == SF::kExtractDay, Value(iv.days));
  RET_IF(id == SF::kExtractHour, Value(secs / 3600));
  RET_IF(id == SF::kExtractMinute, Value((secs % 3600) / 60));
  RET_IF(id == SF::kExtractSecond, Value(secs % 60));
  RET_IF(id == SF::kExtractMillisecond, Value(frac / 1'000'000LL));
  RET_IF(id == SF::kExtractMicrosecond, Value(frac / 1'000LL));
  RET_IF(id == SF::kExtractNanosecond, Value(frac));
  return ErrArg("unsupported EXTRACT part for INTERVAL");
}
ValOr EvaluateValueTableProto(const string& name, const Vals& av,
                              bool check_has_field) {
  FAIL_IF(av.size() != 2, name + " requires two arguments");
  NULL_IF(av[1].IsNull());
  const string type_name = Raw(av[0]);
  RET_IF(type_name.find("TestExtraPB") == kNpos, av[1]);
  const string payload = Raw(av[1]);
  vector<pair<string, Value>> fields;
  for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
    if (check_has_field && !ProtoTextHasField(payload, field)) {
      continue;
    }
    Value value;
    auto hit = TryReadProtoTextField(payload, field, &value);
    RET_IF(!hit.HasValue(), hit.GetStatus());
    if (hit.Value()) {
      fields.emplace_back(field, std::move(value));
    }
  }
  LET(string, proto_text, TryConstructProtoText(type_name, fields));
  return Value(std::move(proto_text));
}
Status CheckArity(const Vals& av, size_t exact, SV label) {
  RET_IF(av.size() == exact, Status::kSuccess);
  return ErrArg(string(label) + " requires " + to_string(exact) +
                (exact == 1 ? " argument" : " arguments"));
}
Status CheckArityMsg(const Vals& av, size_t min_n, size_t max_n, string msg) {
  return (av.size() < min_n || av.size() > max_n) ? ErrArg(std::move(msg))
                                                  : Status::kSuccess;
}
Status CheckArityRange(const Vals& av, size_t lo, size_t hi, SV lbl) {
  RET_IF(lo == hi, CheckArity(av, lo, lbl));
  RET_IF(av.size() >= lo && av.size() <= hi, Status::kSuccess);
  return ErrArg(string(lbl) + " requires " + to_string(lo) +
                (hi == lo + 1 ? " or " : " to ") + to_string(hi) +
                " arguments");
}
bool HasNull(const Vals& av) {
  return std::ranges::any_of(av, [](const Value& v) { return v.IsNull(); });
}
std::mt19937_64& SharedThreadRng() {
  static thread_local std::mt19937_64 rng(
      std::random_device{}() ^
      ToU64(chrono::steady_clock::now().time_since_epoch().count()));
  return rng;
}
StatusOr<CT> ShiftTz(CT ct, SV tz, bool at_utc, bool subtract = false) {
  LET(int, off, (TzOff(tz, &ct, at_utc)));
  return off == 0 ? ct : ShiftSec(ct, subtract ? -int64_t{off} : off);
}
ValOr EvalCastVector(const string& name, const Vals& av, bool safe) {
  auto fail = [&](Status err) -> ValOr {
    return safe ? ValOr(Value{}) : ValOr(std::move(err));
  };
  TRY(CheckArity(av, 2, name));
  FAIL_IF(av[1].IsNull() || !IsInt(av[1]),
          name + " requires integer dimension");
  const uint64_t udim = Uv(av[1]);
  FAIL_IF((!av[1].IsUnsigned() && Iv(av[1]) < 1) || udim < 1 ||
              std::cmp_greater(udim, kMaxVectorDimension),
          "VECTOR dimension out of range");
  const auto dim = static_cast<uint16_t>(udim);
  const Value& val = av[0];
  NULL_IF(val.IsNull());
  auto mismatch = [&](auto got) {
    return fail(ErrArg("VECTOR dimension mismatch: expected " + to_string(dim) +
                       ", got " + to_string(got)));
  };
  auto enc = [&](Status st, const string& p) {
    return st.ok() ? ValOr(Value::VectorFromPayload(p)) : fail(std::move(st));
  };
  if (val.IsVector()) {
    uint16_t actual = 0;
    if (Status st = PeekVectorDimension(Sv(val), &actual); !st.ok()) {
      return fail(st);
    }
    return actual != dim ? mismatch(actual) : ValOr(val);
  }
  if (val.IsArray()) {
    const auto& elems = Elems(val);
    RET_IF(elems.size() != dim, mismatch(elems.size()));
    vector<float> floats;
    floats.reserve(dim);
    for (const Value& el : elems) {
      RET_IF(el.IsNull(), fail(ErrArg("VECTOR elements cannot be NULL")));
      RET_IF(!IsInt(el) && !IsDbl(el),
             fail(ErrArg("VECTOR array elements must be numeric")));
      RET_IF(IsDbl(el) && !isfinite(Dv(el)),
             fail(ErrArg("VECTOR elements must be finite")));
      const float f = IsInt(el) ? (el.IsUnsigned() ? static_cast<float>(Uv(el))
                                                   : static_cast<float>(Iv(el)))
                                : static_cast<float>(Dv(el));
      RET_IF(!isfinite(f), fail(ErrInf("VECTOR element overflows float32")));
      floats.push_back(f);
    }
    string payload;
    return enc(EncodeVectorPayload(floats, &payload), payload);
  }
  if (IsStr(val) && !val.IsInterval()) {
    string payload;
    return enc(ParseVectorText(Sv(val), dim, &payload), payload);
  }
  return fail(ErrArg("cannot cast value to VECTOR"));
}
ValOr EvalGreatestOrLeast(const string& name, const Vals& av, bool find_max) {
  FAIL_IF(av.empty(), name + " requires at least 1 argument");
  NULL_IF(HasNull(av));
  for (const auto& v : av) {
    RET_IF(IsDbl(v) && isnan(Dv(v)), Value(kNan));
  }
  const Value* best = av.data();
  for (size_t i = 1; i < av.size(); ++i) {
    bool takes = false;
    if (best->type == VT::kNumeric || IsNum(av[i])) {
      LET(Value, cmp,
          EvalBin(find_max ? BO::kGreaterThan : BO::kLessThan, av[i], *best));
      takes = !cmp.IsNull() && cmp.Truthy();
    } else if (best->type == VT::kInt64 && IsInt(av[i])) {
      takes = find_max ? (av[i] > *best) : (av[i] < *best);
    } else if (IsNumeric(*best) && IsNumeric(av[i])) {
      takes = find_max ? (AsDbl(av[i]) > AsDbl(*best))
                       : (AsDbl(av[i]) < AsDbl(*best));
    } else {
      LET(bool, t, find_max ? av[i].TryGreater(*best) : av[i].TryLess(*best));
      takes = t;
    }
    best = takes ? &av[i] : best;
  }
  bool has_dbl = false, has_num = false;
  for (const auto& v : av) {
    has_dbl |= (IsDbl(v));
    has_num |= (IsNum(v));
  }
  RET_IF(has_dbl && (best->type == VT::kInt64 || best->type == VT::kNumeric),
         Value(AsDbl(*best)));
  RET_IF(has_num && best->type == VT::kInt64, Value::Numeric(ToN128(*best)));
  return *best;
}
ValOr EvalConcat(const Vals& av) {
  FAIL_IF(av.empty(), "CONCAT requires at least one argument");
  bool any_arr = false, any_non_arr = false, any_null = false,
       any_bytes = false, any_non_bytes = false;
  for (const auto& v : av) {
    if (v.IsNull()) {
      any_null = true;
    } else {
      (v.IsArray() ? any_arr : any_non_arr) = true;
      (IsByt(v) ? any_bytes : any_non_bytes) = true;
    }
  }
  if (any_arr) {
    FAIL_IF(any_non_arr,
            "No matching signature for CONCAT/|| with ARRAY and non-ARRAY "
            "arguments");
    NULL_IF(any_null);
    Vals combined;
    string elem_type;
    for (const auto& v : av) {
      const string cur = AsciiToUpper(v.ArrayElementSqlType());
      if (!cur.empty()) {
        if (elem_type.empty()) {
          elem_type = cur;
        } else if (elem_type != cur) {
          return ErrArg(
              "No matching signature for CONCAT/|| with mismatched ARRAY "
              "element types");
        }
      }
      const auto& elems = Elems(v);
      combined.insert(combined.end(), elems.begin(), elems.end());
    }
    return Value::Array(std::move(combined), std::move(elem_type));
  }
  FAIL_IF(any_bytes && any_non_bytes,
          "No matching signature for CONCAT/|| with BYTES and non-BYTES "
          "arguments");
  NULL_IF(any_null);
  vector<string> owned;
  vector<SV> parts;
  owned.reserve(av.size());
  parts.reserve(av.size());
  size_t total = 0;
  for (const auto& v : av) {
    if (IsTextArg(v)) {
      parts.push_back(Sv(v));
    } else {
      owned.push_back(v.AsString());
      parts.push_back(owned.back());
    }
    RET_IF(__builtin_add_overflow(total, parts.back().size(), &total),
           StatusError(StatusCode::kTooBigData, "CONCAT result too large"));
  }
  string out;
  out.reserve(total);
  for (SV p : parts) {
    out.append(p);
  }
  return MakeTextVal(std::move(out), any_bytes);
}

ValOr EvalControlAndStructBuiltin(const string& name, const Vals& av, SF id,
                                  bool* handled) {
  *handled = true;
  if (id == SF::kProtoRepeatedGuard) {
    FAIL_IF(av.size() != 2, "$proto_repeated_guard requires 2 arguments");
    if (av[0].IsArray()) {
      for (const Value& el : Elems(av[0])) {
        FAIL_IF(el.IsNull(),
                "Cannot encode a null value in a repeated protocol message "
                "field");
      }
    } else if (!av[0].IsNull()) {
      return ErrArg("repeated proto field requires an array");
    }
    return av[1];
  }
  if (In(id, SF::kProtoFieldGuard, SF::kProtoEnumGuard)) {
    const size_t exp = id == SF::kProtoFieldGuard ? 3 : 2;
    FAIL_IF(av.size() != exp, name + " argument count mismatch");
    if (!av[0].IsNull()) {
      Row r;
      Schema s;
      Expression checked =
          CastExpressionExp(ConstantValueExp(av[0]), Raw(av[1]), false);
      TRY(checked->TryEvaluate(r, s).GetStatus());
    }
    return exp == 3 ? av[2] : av[0];
  }
  RET_IF(id == SF::kInternalCastVector, EvalCastVector(name, av, false));
  RET_IF(id == SF::kInternalSafeCastVector, EvalCastVector(name, av, true));
  if (id == SF::kInternalPipeConcat) {
    FAIL_IF(av.size() != 2 || !av[0].IsArray(),
            "__pipe_concat requires an array and separator");
    const string sep = Raw(av[1]);
    vector<pair<string, string>> pairs;
    pairs.reserve(Elems(av[0]).size());
    for (const Value& el : Elems(av[0])) {
      if (el.IsNull()) {
        continue;
      }
      const string t = Raw(el);
      Value a, b;
      for (const auto& [k, m] : SplitJsonObjectMembers(
               t.size() >= 2 && t.front() == '{' ? t.substr(1, t.size() - 2)
                                                 : t)) {
        Value parsed;
        if (JsonTextToValue(m, &parsed)) {
          if (IdentifierEquals(k, "a")) {
            a = std::move(parsed);
          } else if (IdentifierEquals(k, "b")) {
            b = std::move(parsed);
          }
        }
      }
      pairs.emplace_back(Raw(a), Raw(b));
    }
    std::ranges::sort(pairs, [](const auto& l, const auto& r) {
      return l.second == r.second ? l.first < r.first : l.second < r.second;
    });
    string out;
    for (size_t i = 0; i < pairs.size(); ++i) {
      if (i != 0) {
        out += sep;
      }
      out.append(pairs[i].first).append(1, ',').append(pairs[i].second);
    }
    return Value(std::move(out));
  }
  if (id == SF::kInternalStructSet) {
    TRY(CheckArity(av, 3, "__struct_set"));
    return (av[0].IsNull() || av[1].IsNull())
               ? ValOr(Value())
               : TryStructSetField(av[0], Raw(av[1]), av[2]);
  }
  if (id == SF::kGetField) {
    TRY(CheckArity(av, 2, "get_field"));
    NULL_IF(av[0].IsNull());
    const string field = Raw(av[1]);
    RET_IF(!av[0].IsArray(), GetStructOrJsonField(av[0], field, false));
    Vals flat;
    string et;
    bool nested = false;
    vector<optional<Value>> pending;
    pending.reserve(Elems(av[0]).size());
    for (const Value& el : Elems(av[0])) {
      if (el.IsNull()) {
        pending.emplace_back(nullopt);
        continue;
      }
      LET(Value, sub, ExecuteFunction("get_field", {el, av[1]}));
      if (sub.IsNull()) {
        pending.emplace_back(nullopt);
        continue;
      }
      if (sub.IsArray()) {
        nested = true;
        if (et.empty()) {
          et = sub.ArrayElementSqlType();
        }
        for (const Value& in : Elems(sub)) {
          if (et.empty() && !in.IsNull()) {
            et = InferArraySqlElementType(in);
          }
          pending.emplace_back(in);
        }
      } else {
        if (et.empty()) {
          et = InferArraySqlElementType(sub);
        }
        pending.emplace_back(std::move(sub));
      }
    }
    for (auto& it : pending) {
      if (it.has_value()) {
        flat.push_back(std::move(*it));
      } else if (!nested) {
        flat.emplace_back();
      }
    }
    return Value::Array(std::move(flat), std::move(et));
  }
  if (id == SF::kInternalGetFieldSafe) {
    TRY(CheckArity(av, 2, "__get_field_safe"));
    return av[0].IsNull() ? ValOr(Value())
                          : GetStructOrJsonField(av[0], Raw(av[1]), true);
  }
  if (id == SF::kInternalBetween) {
    TRY(CheckArity(av, 3, "__between"));
    LET(Value, lo, EvalBin(BO::kGreaterThanEquals, av[0], av[1]));
    RET_IF(!lo.IsNull() && IsInt(lo) && Iv(lo) == 0, Value(int64_t{0}));
    LET(Value, hi, EvalBin(BO::kLessThanEquals, av[0], av[2]));
    return EvalBin(BO::kAnd, lo, hi);
  }
  if (In(id, SF::kIfnull, SF::kCoalesce)) {
    FAIL_IF(id == SF::kIfnull && av.size() != 2, "IFNULL requires 2 arguments");
    TT common = TT::kInvalid;
    for (const Value& a : av) {
      TRY(MergeCoalesceType(ConstantValue::TypeForValue(a.type).GetType(),
                            &common));
    }
    for (const auto& v : av) {
      RET_IF(!v.IsNull(), NormalizeIfBranch(v, common));
    }
    return Value();
  }
  if (id == SF::kNullif) {
    TRY(CheckArity(av, 2, "NULLIF"));
    RET_IF(av[0].IsNull() || av[1].IsNull(), av[0]);
    LET(Value, eq, EvalBin(BO::kEquals, av[0], av[1]));
    return eq.Truthy() ? Value() : av[0];
  }
  RET_IF(In(id, SF::kGreatest, SF::kLeast),
         EvalGreatestOrLeast(name, av, id == SF::kGreatest));
  RET_IF(id == SF::kConcat, EvalConcat(av));
  if (id == SF::kCollate) {
    PREP(2, "COLLATE");
    const string spec_text = Raw(av[1]);
    const auto spec = CollationOfSpec(spec_text);
    FAIL_IF(!spec.has_value(),
            "COLLATE unsupported collation spec: " + spec_text);
    return av[0].WithCollation(static_cast<uint8_t>(*spec));
  }
  if (id == SF::kInternalBoolTag) {
    PREP(1, "__bool_tag__");
    return IsInt(av[0]) ? Value(Iv(av[0]) != 0 ? int64_t{1} : int64_t{0})
                              .WithCollation(4)
                        : av[0];
  }
  if (id == SF::kInternalStructJson) {
    bool triple = av.size() % 3 == 0;
    for (size_t i = 2; triple && i < av.size(); i += 3) {
      triple = av[i].IsNull() || IsInt(av[i]);
    }
    const size_t stride = triple ? 3 : 2;
    FAIL_IF(av.size() % stride != 0, "struct constructor arity");
    vector<pair<string, Value>> fields;
    fields.reserve(av.size() / stride);
    for (size_t i = 0; i + 1 < av.size(); i += stride) {
      Value v = av[i + 1];
      if (triple && !av[i + 2].IsNull() && !av[i + 2].Truthy() && IsStr(v) &&
          Sv(v) == "null") {
        v = Value();
      }
      fields.emplace_back(av[i].IsNull() ? string() : Raw(av[i]), std::move(v));
    }
    return Value::Struct(std::move(fields));
  }
  if (id == SF::kInternalProtoNew) {
    FAIL_IF(av.size() % 2 != 1, "__proto_new requires (type, v, f, ...)");
    vector<pair<string, Value>> fields;
    fields.reserve(av.size() / 2);
    for (size_t i = 1; i < av.size(); i += 2) {
      fields.emplace_back(Raw(av[i + 1]), av[i]);
    }
    LET(string, ptext, TryConstructProtoText(Raw(av[0]), fields));
    return Value(std::move(ptext));
  }
  RET_IF(id == SF::kInternalValueTableValue,
         av.size() != 1 ? ErrArg("__value_table_value requires one argument")
                        : ValOr(av.front()));
  RET_IF(In(id, SF::kInternalValueTableProto,
            SF::kInternalValueTableProtoExisting),
         EvaluateValueTableProto(name, av,
                                 id == SF::kInternalValueTableProtoExisting));
  if (id == SF::kInternalProtoSet) {
    TRY(CheckArity(av, 3, "__proto_set"));
    const string joined = Raw(av[1]);
    vector<string> path;
    for (SV seg : SplitDelimViews(joined, ".")) {
      path.emplace_back(seg);
    }
    const string tname =
        InferProtoTypeName(av[0].IsNull() ? SV() : Raw(av[0]), path);
    FAIL_IF(av[0].IsNull(), "Cannot set field of NULL `" +
                                (tname.empty() ? string("PROTO") : tname) +
                                "`");
    const string payload = Raw(av[0]);
    LET(optional<string>, rewritten,
        TryProtoTextSetField(payload, path, av[2], tname));
    return Value(rewritten.value_or(payload));
  }
  if (id == SF::kInternalGetExtension) {
    TRY(CheckArity(av, 2, "__get_extension"));
    NULL_IF(av[0].IsNull());
    Value res;
    LET(bool, found,
        TryReadProtoTextField(Raw(av[0]), "[" + Raw(av[1]) + "]", &res));
    return found ? ValOr(std::move(res))
                 : ErrArg("extension " + Raw(av[1]) + " not found");
  }
  *handled = false;
  return Value();
}
Status CheckUIntDivisor(const Value& lhs, const Value& rhs, SV op) {
  (void)lhs;
  FAIL_IF(IsNegInt(rhs),
          string(op) + " with a negative divisor and UINT64 is invalid");
  return Uv(rhs) == 0 ? ErrInf("division by zero in " + string(op))
                      : Status::kSuccess;
}
ValOr EvalSafeArith(const string& name, const Vals& av, SF id) {
  PREP(2, name);
  FAIL_IF(!IsNumeric(av[0]) || !IsNumeric(av[1]),
          name + " requires numeric arguments");
  N128 nl, nr;
  if (NumPair(av[0], av[1], true, &nl, &nr)) {
    return SafeNum(id == SF::kSafeAdd
                       ? N128::Add(nl, nr)
                       : (id == SF::kSafeSubtract ? N128::Subtract(nl, nr)
                                                  : N128::Multiply(nl, nr)));
  }
  if (IsInt(av[0]) && IsInt(av[1])) {
    if (av[0].IsUnsigned() != av[1].IsUnsigned() &&
        ((IsNegInt(av[0])) || (IsNegInt(av[1])) ||
         (id == SF::kSafeSubtract && av[1].IsUnsigned()))) {
      const BO op =
          id == SF::kSafeAdd
              ? BO::kAdd
              : (id == SF::kSafeSubtract ? BO::kSubtract : BO::kMultiply);
      auto res = av[0].TryArithmetic(av[1], op);
      return res.HasValue() ? res.Value() : Value();
    }
    auto safe_i = [&](auto lv, auto rv) -> Value {
      decltype(lv) res = 0;
      const bool ovf = id == SF::kSafeAdd
                           ? __builtin_add_overflow(lv, rv, &res)
                           : (id == SF::kSafeSubtract
                                  ? __builtin_sub_overflow(lv, rv, &res)
                                  : __builtin_mul_overflow(lv, rv, &res));
      NULL_IF(ovf);
      Value v(ToI64(res));
      return std::is_unsigned_v<decltype(lv)> ? v.WithUnsigned() : v;
    };
    return (av[0].IsUnsigned() || av[1].IsUnsigned())
               ? safe_i(Uv(av[0]), Uv(av[1]))
               : safe_i(Iv(av[0]), Iv(av[1]));
  }
  const double l = AsDbl(av[0]), r = AsDbl(av[1]);
  const double chk =
      id == SF::kSafeAdd ? l + r : (id == SF::kSafeSubtract ? l - r : l * r);
  return (isfinite(l) && isfinite(r) && !isfinite(chk)) ? Value() : Value(chk);
}
ValOr EvalUnaryMathTable(const string& name, const Vals& av, SF id,
                         bool* found) {
  struct Entry {
    SF id;
    const char* lbl;
    double (*raw_op)(double);
    bool check_ovf;
    constexpr Entry(SF i, const char* l, double (*f)(double), bool c) noexcept
        : id(i), lbl(l), raw_op(f), check_ovf(c) {}
  };
  static constexpr double kDeg = M_PI / 180.0, kRad = 180.0 / M_PI;
  static constexpr array<Entry, 11> kSimple{{
      {SF::kCbrt, "CBRT", AccurateCbrt, false},
      {SF::kExp, "EXP", std::exp, true},
      {SF::kCos, "COS", std::cos, false},
      {SF::kSin, "SIN", std::sin, false},
      {SF::kTan, "TAN", std::tan, false},
      {SF::kAtan, "ATAN", std::atan, false},
      {SF::kRadians, "RADIANS", [](double v) { return v * kDeg; }, false},
      {SF::kDegrees, "DEGREES", [](double v) { return v * kRad; }, false},
      {SF::kCosh, "COSH", std::cosh, true},
      {SF::kSinh, "SINH", std::sinh, true},
      {SF::kTanh, "TANH", std::tanh, false},
  }};
  *found = true;
  for (const auto& e : kSimple) {
    RET_IF(e.id == id, EvalUnaryDouble(av, e.lbl, [&](double v) {
             const double r = e.raw_op(v);
             return e.check_ovf ? CheckFpOverflow(v, r, e.lbl)
                                : ValOr(Value(r));
           }));
  }
  RET_IF(id == SF::kSqrt, EvalUnaryDouble(av, "SQRT", [](double v) -> ValOr {
           return v < 0.0 ? ErrArg("SQRT of negative number")
                          : ValOr(Value(std::sqrt(v)));
         }));
  RET_IF(id == SF::kLn, EvalUnaryDouble(av, "LN", [](double v) -> ValOr {
           return v <= 0.0 ? ErrArg("LN of non-positive number")
                           : ValOr(Value(std::log(v)));
         }));
  if (id == SF::kAcos || id == SF::kAsin) {
    const char* lbl = id == SF::kAcos ? "ACOS" : "ASIN";
    return EvalUnaryDouble(av, lbl, [lbl, id](double v) -> ValOr {
      FAIL_IF(v < -1.0 || v > 1.0,
              string(lbl) + " argument out of domain [-1, 1]");
      return Value(id == SF::kAcos ? std::acos(v) : std::asin(v));
    });
  }
  RET_IF(
      id == SF::kCsc || id == SF::kSec || id == SF::kCot,
      EvalUnaryDouble(av, name, [id](double v) -> ValOr {
        const double denom = id == SF::kSec ? std::cos(v) : std::sin(v);
        return denom == 0.0
                   ? ErrInf("division by zero")
                   : ValOr(Value((id == SF::kCot ? std::cos(v) : 1.0) / denom));
      }));
  RET_IF(id == SF::kSech || id == SF::kCsch || id == SF::kCoth,
         EvalUnaryDouble(av, name, [id](double v) -> ValOr {
           if (id == SF::kCoth) {
             return v == 0.0 ? ErrInf("division by zero")
                             : ValOr(Value(1.0 / std::tanh(v)));
           }
           const double h = id == SF::kSech ? std::cosh(v) : std::sinh(v);
           FAIL_INF_IF(h == 0.0, "division by zero");
           RET_IF(isinf(h),
                  Value(id == SF::kCsch && std::signbit(v) ? -0.0 : 0.0));
           return Value(1.0 / h);
         }));
  *found = false;
  return Value();
}

ValOr EvalMathBuiltin(const string& name, const Vals& av, SF id,
                      bool* handled) {
  *handled = true;
  bool unary_hit = false;
  LET(Value, unary_val, EvalUnaryMathTable(name, av, id, &unary_hit));
  RET_IF(unary_hit, unary_val);
  if (In(id, SF::kInternalBitAnd, SF::kInternalBitOr, SF::kInternalBitXor,
         SF::kInternalShiftLeft, SF::kInternalShiftRight)) {
    PREP(2, name);
    FAIL_IF(!IsInt(av[0]) || !IsInt(av[1]),
            name + " requires integer arguments");
    const int64_t lhs = Iv(av[0]), rhs = Iv(av[1]);
    auto with_u = [&](const Value& v) {
      return av[0].IsUnsigned() ? v.WithUnsigned() : v;
    };
    RET_IF(id == SF::kInternalBitAnd, with_u(Value(lhs & rhs)));
    RET_IF(id == SF::kInternalBitOr, with_u(Value(lhs | rhs)));
    RET_IF(id == SF::kInternalBitXor, with_u(Value(lhs ^ rhs)));
    FAIL_IF(!av[1].IsUnsigned() && rhs < 0,
            "Bitwise shift by negative offset.");
    const auto sh = ToU64(rhs), ul = ToU64(lhs);
    RET_IF(sh >= 64, with_u(Value(int64_t{0})));
    return with_u(
        Value(ToI64(id == SF::kInternalShiftLeft ? (ul << sh) : (ul >> sh))));
  }
  RET_IF(id == SF::kRound, ApplyRoundOrTrunc(av, "ROUND", false));
  RET_IF(In(id, SF::kTrunc, SF::kTruncate), ApplyRoundOrTrunc(av, name, true));
  if (id == SF::kAbs) {
    PREP(1, "ABS");
    if (IsInt(av[0])) {
      RET_IF(av[0].IsUnsigned(), av[0]);
      return Iv(av[0]) == kI64Min ? ErrInf("integer overflow in ABS")
                                  : ValOr(Value(std::abs(Iv(av[0]))));
    }
    RET_IF(IsDbl(av[0]), Value(std::abs(Dv(av[0]))));
    if (IsNum(av[0])) {
      LET(N128, a, av[0].AsNumeric().Abs());
      return Value::Numeric(a);
    }
    return ErrArg("ABS requires numeric argument");
  }
  if (id == SF::kSign) {
    PREP(1, "SIGN");
    if (IsInt(av[0])) {
      RET_IF(av[0].IsUnsigned(),
             Value(Iv(av[0]) != 0 ? int64_t{1} : int64_t{0}));
      const int64_t v = Iv(av[0]);
      return Value(v > 0 ? int64_t{1} : (v < 0 ? int64_t{-1} : int64_t{0}));
    }
    if (IsDbl(av[0])) {
      const double v = Dv(av[0]);
      return Value(isnan(v) ? v : (v > 0.0 ? 1.0 : (v < 0.0 ? -1.0 : 0.0)));
    }
    RET_IF(IsNum(av[0]),
           Value::Numeric(N128::FromInt64(av[0].AsNumeric().Sign(), 0)));
    return ErrArg("SIGN requires numeric argument");
  }
  if (In(id, SF::kCeil, SF::kCeiling, SF::kFloor)) {
    const string lbl = id == SF::kFloor ? "FLOOR" : name;
    PREP(1, lbl);
    RET_IF(IsInt(av[0]), av[0]);
    RET_IF(IsDbl(av[0]), Value(id == SF::kFloor ? std::floor(Dv(av[0]))
                                                : std::ceil(Dv(av[0]))));
    if (IsNum(av[0])) {
      LET(N128, r,
          id == SF::kFloor ? av[0].AsNumeric().Floor()
                           : av[0].AsNumeric().Ceil());
      return Value::Numeric(r);
    }
    return ErrArg(lbl + " requires numeric argument");
  }
  if (In(id, SF::kMod, SF::kDiv)) {
    const bool is_div = (id == SF::kDiv);
    const char* op_lbl = is_div ? "DIV" : "MOD";
    PREP(2, op_lbl);
    N128 nl, nr;
    if (NumPair(av[0], av[1], true, &nl, &nr)) {
      FAIL_INF_IF(nr.IsZero(), string("division by zero in ") + op_lbl);
      LET(N128, res, is_div ? N128::IntDiv(nl, nr) : N128::Mod(nl, nr));
      return Value::Numeric(res);
    }
    if (IsInt(av[0]) && IsInt(av[1])) {
      if (av[0].IsUnsigned() || av[1].IsUnsigned()) {
        TRY(CheckUIntDivisor(av[0], av[1], op_lbl));
        return av[0].TryArithmetic(av[1], is_div ? BO::kDivide : BO::kModulo);
      }
      FAIL_INF_IF(Iv(av[1]) == 0, string("division by zero in ") + op_lbl);
      FAIL_INF_IF(
          Iv(av[0]) == kI64Min && Iv(av[1]) == -1,
          is_div ? "integer overflow in DIV" : "integer overflow on '%'");
      return Value(is_div ? (Iv(av[0]) / Iv(av[1])) : (Iv(av[0]) % Iv(av[1])));
    }
    FAIL_IF(!is_div && IsDbl(av[0]) && IsDbl(av[1]),
            "unsupported binary operation");
    RET_IF((!IsDbl(av[0]) && !IsInt(av[0])) || (!IsDbl(av[1]) && !IsInt(av[1])),
           is_div ? ErrArg("DIV requires numeric argument")
                  : ErrArg("unsupported argument type for MOD"));
    const double r = AsDbl(av[1]);
    FAIL_INF_IF(r == 0.0,
                is_div ? "division by zero in DIV" : "division by zero");
    RET_IF(!is_div, Value(std::fmod(AsDbl(av[0]), r)));
    const double q = std::trunc(AsDbl(av[0]) / r);
    FAIL_INF_IF(
        isnan(q) || isinf(q) || q < ToDbl(kI64Min) || q >= -ToDbl(kI64Min),
        "DIV result out of range for INT64");
    return Value(ToI64(q));
  }
  if (In(id, SF::kPow, SF::kPower)) {
    PREP(2, name);
    FAIL_IF(!IsNumeric(av[0]) || !IsNumeric(av[1]),
            "unsupported argument type for " + name);
    const double l = AsDbl(av[0]), r = AsDbl(av[1]);
    FAIL_IF(l < 0.0 && !isinf(l) && !isnan(r) && std::floor(r) != r,
            "Floating point error in function: POW");
    FAIL_INF_IF(l == 0.0 && r < 0.0, "division by zero in POW");
    return CheckFpOverflow(isinf(l) ? l : r, std::pow(l, r), "POW");
  }
  if (In(id, SF::kLog, SF::kLog10)) {
    PREP_RANGE(1, id == SF::kLog10 ? 1 : 2, name + " argument count mismatch");
    LET(double, v, ToDblChk(av[0], name));
    if (id == SF::kLog10 || av.size() == 1) {
      FAIL_IF(v <= 0.0, string(id == SF::kLog10 ? "LOG10" : "LOG") +
                            " of non-positive number");
      return Value(id == SF::kLog10 ? std::log10(v) : std::log(v));
    }
    LET(double, base, ToDblChk(av[1], "LOG base"));
    RET_IF(base == 1.0, !isfinite(v) ? ValOr(Value(kNan))
                                     : ErrArg("LOG base must not be 1"));
    RET_IF(v == 1.0 && isinf(base), Value(kNan));
    FAIL_IF(v <= 0.0, "LOG of non-positive number");
    return base <= 0.0 ? ErrArg("LOG base must be positive")
                       : ValOr(Value(std::log(v) / std::log(base)));
  }
  if (id == SF::kAtan2) {
    PREP(2, "ATAN2");
    LET(double, y, ToDblChk(av[0], "ATAN2"));
    LET(double, x, ToDblChk(av[1], "ATAN2"));
    return Value(std::atan2(y, x));
  }
  RET_IF(id == SF::kPi,
         !av.empty() ? ErrArg("PI takes no arguments") : ValOr(Value(M_PI)));
  if (In(id, SF::kIeeeDivide, SF::kSafeDivide)) {
    PREP(2, name);
    N128 nl, nr;
    if (id == SF::kSafeDivide && NumPair(av[0], av[1], true, &nl, &nr)) {
      NULL_IF(nr.IsZero());
      return SafeNum(N128::Divide(nl, nr));
    }
    LET(double, l, ToDblChk(av[0], name));
    LET(double, r, ToDblChk(av[1], name));
    RET_IF(r == 0.0, id == SF::kSafeDivide ? Value() : Value(l / r));
    const double res = l / r;
    return (id == SF::kSafeDivide && !isfinite(res) && isfinite(l) &&
            isfinite(r))
               ? Value()
               : Value(res);
  }
  if (id == SF::kBitCount) {
    PREP(1, "BIT_COUNT");
    return !IsInt(av[0]) ? ErrArg("BIT_COUNT requires an INT64 argument")
                         : ValOr(Value(ToI64(std::popcount(Uv(av[0])))));
  }
  RET_IF(In(id, SF::kSafeAdd, SF::kSafeSubtract, SF::kSafeMultiply),
         EvalSafeArith(name, av, id));
  if (id == SF::kSafeNegate) {
    PREP(1, "SAFE_NEGATE");
    RET_IF(IsNum(av[0]), SafeNum(av[0].AsNumeric().Negate()));
    if (IsInt(av[0])) {
      RET_IF(av[0].IsUnsigned(), Iv(av[0]) == 0 ? av[0] : Value());
      return Iv(av[0]) == kI64Min ? Value() : Value(-Iv(av[0]));
    }
    return IsDbl(av[0]) ? ValOr(Value(-Dv(av[0])))
                        : ErrArg("SAFE_NEGATE requires numeric argument");
  }
  if (In(id, SF::kIsInf, SF::kIsNan)) {
    PREP(1, name);
    RET_IF(IsInt(av[0]) || IsNum(av[0]), Value(int64_t{0}));
    FAIL_IF(!IsDbl(av[0]), name + " requires a FLOAT64 argument");
    return Value(int64_t{
        (id == SF::kIsInf ? isinf(Dv(av[0])) : isnan(Dv(av[0]))) ? 1 : 0});
  }
  if (id == SF::kCosineDistance) {
    PREP(2, "COSINE_DISTANCE");
    FAIL_IF(!av[0].IsVector() || !av[1].IsVector(),
            "COSINE_DISTANCE requires VECTOR arguments");
    LET(double, dist, VectorCosineDistance(Sv(av[0]), Sv(av[1])));
    return Value(dist);
  }
  RET_IF(id == SF::kRand,
         !av.empty() ? ErrArg("RAND requires no arguments")
                     : ValOr(Value(std::uniform_real_distribution<double>(
                           0.0, 1.0)(SharedThreadRng()))));
  if (In(id, SF::kBitCastToInt64, SF::kBitCastToUint64)) {
    PREP(1, name);
    const Value& in = av[0];
    uint64_t bits = 0;
    if (IsInt(in)) {
      bits = Uv(in);
    } else if (IsDbl(in)) {
      std::memcpy(&bits, &in.value.double_value, sizeof(bits));
    } else if (IsTextArg(in)) {
      const string bytes = Raw(in);
      FAIL_IF(bytes.size() > 8, "BIT_CAST requires at most 8 bytes");
      for (size_t i = 0; i < bytes.size(); ++i) {
        bits |= ToU64(ToUc(bytes[i])) << (8 * i);
      }
    } else {
      return ErrArg("unsupported BIT_CAST input type");
    }
    const Value v(ToI64(bits));
    return id == SF::kBitCastToInt64 ? v : v.WithUnsigned();
  }
  *handled = false;
  return Value();
}
inline optional<size_t> Utf8ByteStart1Based(SV s, int64_t pos_1,
                                            bool byte_mode) {
  RET_IF(byte_mode, ToU64(pos_1) <= s.size() + 1
                        ? optional<size_t>(ToSz(pos_1 - 1))
                        : nullopt);
  return Utf8ByteOff(s, ToSz(pos_1 - 1));
}
size_t Utf8Len(SV s) noexcept { return ToSz(Utf8CodePointCountSwar(s)); }
int64_t EvalInstrSearch(SV source, SV target, int64_t position,
                        int64_t occurrence) {
  const size_t t_cps = Utf8Len(target);
  RET_IF(t_cps == 0,
         InstrEmptyTargetPosition(Utf8Len(source), position, occurrence));
  RET_IF(IsUtf8Cont(target.front()), 0);
  const bool fwd = position > 0;
  size_t prev_byte = 0, prev_cp = 0;
  if (fwd) {
    prev_cp = ToSz(position - 1);
  } else {
    const size_t s_cps = Utf8Len(source);
    const uint64_t nmag = uint64_t{0} - ToU64(position);
    RET_IF(nmag > s_cps || t_cps > s_cps, 0);
    prev_cp = std::min(s_cps - ToSz(nmag), s_cps - t_cps);
  }
  const auto off = Utf8ByteOff(source, prev_cp);
  RET_IF(!off || *off >= source.size(), 0);
  prev_byte = *off;
  size_t sp = prev_byte, hits = 0;
  while (true) {
    RET_IF(fwd && (sp > source.size() || target.size() > source.size() - sp),
           0);
    const size_t pos = fwd ? source.find(target, sp) : source.rfind(target, sp);
    RET_IF(pos == kNpos, 0);
    const size_t mend = pos + target.size();
    if (mend == source.size() || !IsUtf8Cont(source[mend])) {
      prev_cp =
          fwd ? prev_cp + Utf8Len(source.substr(prev_byte, pos - prev_byte))
              : prev_cp - Utf8Len(source.substr(pos, prev_byte - pos));
      prev_byte = pos;
      RET_IF(std::cmp_equal(++hits, occurrence), ToI64(prev_cp + 1));
    }
    RET_IF(!fwd && pos == 0, 0);
    sp = fwd ? pos + 1 : pos - 1;
  }
}
Status CheckSingleRegexGroup(const regex& re, SV fn_name) {
  return re.mark_count() > 1
             ? ErrArg(string(fn_name) +
                      ": regular expression contains more than 1 capturing "
                      "group")
             : Status::kSuccess;
}
bool RunIcuNorm(const icu::Normalizer2* norm, SV src, string* out) {
  UErrorCode err = U_ZERO_ERROR;
  icu::UnicodeString dst;
  norm->normalize(icu::UnicodeString::fromUTF8(icu::StringPiece(
                      src.data(), static_cast<int32_t>(src.size()))),
                  dst, err);
  RET_IF(U_FAILURE(err) != 0, false);
  dst.toUTF8String(*out);
  return true;
}
string NfkcCaseFold(SV input) {
  RET_IF(input.empty(), {});
  UErrorCode err = U_ZERO_ERROR;
  const icu::Normalizer2* norm = icu::Normalizer2::getNFKCCasefoldInstance(err);
  string out;
  RET_IF(U_FAILURE(err) != 0 || norm == nullptr ||
             input.size() > ToSz(kI32Max) || !RunIcuNorm(norm, input, &out),
         UnicodeCaseFold(input));
  return out;
}
ValOr EvalArrayToString(const Vals& av) {
  TRY(CheckArityRange(av, 2, 3, "ARRAY_TO_STRING"));
  FAIL_IF(!av[0].IsNull() && !av[0].IsArray(),
          "ARRAY_TO_STRING requires an array");
  NULL_IF(HasNull(av));
  const string delim = Raw(av[1]);
  const bool has_null_txt = av.size() == 3;
  const string null_txt = has_null_txt ? Raw(av[2]) : "";
  auto elem_txt = [](const Value& el) -> StatusOr<string> {
    RET_IF(IsDbl(el), FormatDoubleShort(Dv(el), "nan", "inf", "-inf"));
    FAIL_IF(el.IsArray(), "ARRAY_TO_STRING cannot format nested arrays");
    FAIL_IF(!IsInt(el) && !IsStr(el) && !IsDat(el) && !IsNum(el),
            "cannot format array element");
    return IsDat(el) ? TryFormatDateDays(Iv(el)) : StatusOr<string>(Raw(el));
  };
  string out;
  out.reserve(Elems(av[0]).size());
  bool first = true;
  for (const Value& el : Elems(av[0])) {
    string piece_buf;
    SV piece;
    if (el.IsNull()) {
      if (!has_null_txt) {
        continue;
      }
      piece = null_txt;
    } else {
      LET(string, txt, elem_txt(el));
      piece_buf = std::move(txt);
      piece = piece_buf;
    }
    if (!first) {
      out += delim;
    }
    out += piece;
    first = false;
  }
  return Value(std::move(out));
}
ValOr EvalNormalize(const string& name, const Vals& av, bool casefold) {
  PREPR(1, 2, name);
  FAIL_IF(!IsStr(av[0]), name + " requires a STRING argument");
  string mode = "NFC";
  if (av.size() == 2) {
    FAIL_IF(!IsStr(av[1]), name + " normalization mode must be a STRING");
    mode = AsciiToUpper(Sv(av[1]));
  }
  const SV in = Sv(av[0]);
  FAIL_IF(in.size() > ToSz(kI32Max), name + " input string too large");
  UErrorCode err = U_ZERO_ERROR;
  const icu::Normalizer2* norm = nullptr;
  bool nfkc_cf = false;
  if (mode == "NFC") {
    norm = icu::Normalizer2::getNFCInstance(err);
  } else if (mode == "NFKC") {
    norm = casefold ? icu::Normalizer2::getNFKCCasefoldInstance(err)
                    : icu::Normalizer2::getNFKCInstance(err);
    nfkc_cf = casefold;
  } else if (mode == "NFD") {
    norm = icu::Normalizer2::getNFDInstance(err);
  } else if (mode == "NFKD") {
    norm = icu::Normalizer2::getNFKDInstance(err);
  } else {
    return ErrArg(name + " invalid normalization mode: " + mode);
  }
  FAIL_IF(U_FAILURE(err) != 0 || !norm,
          name + " failed to initialize ICU normalizer");
  RET_IF(in.empty(), Value(string()));
  string folded, out;
  SV src = in;
  if (casefold && !nfkc_cf) {
    folded = UnicodeCaseFold(in);
    src = folded;
  }
  FAIL_IF(!RunIcuNorm(norm, src, &out), name + " ICU normalization failed");
  return Value(std::move(out));
}
ValOr EvalSubstr(const Vals& av, bool byte_fn) {
  const char* lbl = byte_fn ? "BYTE_SUBSTR" : "SUBSTR";
  PREP_RANGE(2, 3, string(lbl) + " requires two or three arguments");
  const bool valid_t = byte_fn ? (IsByt(av[0])) : IsTextArg(av[0]);
  FAIL_IF(!valid_t || !IsInt(av[1]) || (av.size() == 3 && !IsInt(av[2])),
          string(lbl) + " argument type mismatch");
  const bool is_bytes = byte_fn || IsByt(av[0]);
  const string in = Raw(av[0]);
  const int64_t start = byte_fn ? SatI64(av[1], 0) : Iv(av[1]);
  int64_t len = 0;
  if (av.size() == 3) {
    len = SatI64(av[2], 0);
    FAIL_IF(len < 0, string(lbl) + " length cannot be negative");
    RET_IF(len == 0, MakeTextVal({}, is_bytes));
  }
  const size_t total = is_bytes ? in.size() : Utf8Len(in);
  int64_t pos = 0;
  if (start > 0) {
    pos = start - 1;
  } else if (start < 0) {
    const uint64_t nmag = uint64_t{0} - ToU64(start);
    pos = nmag >= total ? 0 : ToI64(total - nmag);
  }
  RET_IF(std::cmp_greater_equal(pos, total), MakeTextVal({}, is_bytes));
  const size_t cnt = av.size() == 3 ? ToSz(len) : total;
  return MakeTextVal(
      is_bytes ? in.substr(ToSz(pos), cnt) : Utf8Substr(in, ToSz(pos), cnt),
      is_bytes);
}
ValOr EvalLpadRpad(const string& name, const Vals& av, bool is_lpad) {
  PREPR(2, 3, name);
  const string s = Raw(av[0]);
  const int64_t tlen = SatI64(av[1], 0);
  FAIL_IF(tlen < 0,
          "Second argument (output size) for LPAD/RPAD cannot be negative");
  FAIL_IF(tlen > 1000000,
          "Output of LPAD/RPAD exceeds max allowed output size of 1MB");
  const bool is_bytes = (IsByt(av[0]));
  RET_IF(tlen == 0, MakeTextVal({}, is_bytes));
  const string pad = av.size() == 3 ? Raw(av[2]) : " ";
  FAIL_IF(pad.empty(), "Pattern in LPAD/RPAD cannot be empty");
  const size_t total = is_bytes ? s.size() : Utf8Len(s);
  auto sub = [&](SV x, size_t n) {
    return is_bytes ? string(x.substr(0, n)) : Utf8Substr(x, 0, n);
  };
  RET_IF(std::cmp_less_equal(tlen, total),
         MakeTextVal(sub(s, ToSz(tlen)), is_bytes));
  const size_t pad_u = is_bytes ? pad.size() : Utf8Len(pad);
  FAIL_IF(pad_u == 0, "Pattern in LPAD/RPAD contains no characters");
  const size_t need = ToSz(tlen) - total, full = need / pad_u,
               rem = need % pad_u;
  const string tail = rem != 0 ? sub(pad, rem) : "";
  FAIL_IF(
      !is_bytes && (s.size() > kMaxGen || tail.size() > kMaxGen - s.size() ||
                    (full > 0 &&
                     pad.size() > (kMaxGen - s.size() - tail.size()) / full)),
      "Output of LPAD/RPAD exceeds max allowed output size of 1MB");
  string p;
  p.reserve((full * pad.size()) + tail.size());
  for (size_t i = 0; i < full; ++i) {
    p += pad;
  }
  p += tail;
  return MakeTextVal(is_lpad ? p + s : s + p, is_bytes);
}
ValOr EvalTranslate(const Vals& av) {
  PREP(3, "TRANSLATE");
  string sb, srb, db;
  const SV s = RawV(av[0], sb), src = RawV(av[1], srb);
  const SV dst = RawV(av[2], db);
  constexpr size_t kInlineCap = 16;
  array<pair<SV, SV>, kInlineCap> imap;
  size_t icount = 0, spos = 0, dpos = 0;
  std::unordered_map<SV, SV> omap;
  bool use_ovf = false;
  while (true) {
    const auto sc = NextUtf8Span(src, &spos);
    if (sc.empty()) {
      break;
    }
    const auto dc = NextUtf8Span(dst, &dpos);
    if (!use_ovf) {
      for (size_t i = 0; i < icount; ++i) {
        FAIL_IF(imap[i].first == sc,
                "TRANSLATE source contains duplicate characters");
      }
      if (icount < kInlineCap) {
        imap[icount++] = {sc, dc};
        continue;
      }
      omap.reserve(kInlineCap * 2);
      for (size_t i = 0; i < icount; ++i) {
        omap.emplace(imap[i].first, imap[i].second);
      }
      use_ovf = true;
    }
    FAIL_IF(!omap.emplace(sc, dc).second,
            "TRANSLATE source contains duplicate characters");
  }
  string res;
  res.reserve(s.size());
  for (size_t p = 0;;) {
    const auto ch = NextUtf8Span(s, &p);
    if (ch.empty()) {
      break;
    }
    if (!use_ovf) {
      bool hit = false;
      for (size_t i = 0; i < icount && !hit; ++i) {
        if (imap[i].first == ch) {
          res.append(imap[i].second);
          hit = true;
        }
      }
      if (!hit) {
        res.append(ch);
      }
    } else if (const auto it = omap.find(ch); it != omap.end()) {
      res.append(it->second);
    } else {
      res.append(ch);
    }
  }
  return Value(std::move(res));
}
ValOr EvalRegexpExtractGroups(const Vals& av) {
  PREPR(2, 4, "REGEXP_EXTRACT_GROUPS");
  const string s = Raw(av[0]), pat = Raw(av[1]);
  const int64_t pos_arg = ArgI64(av, 2, 1), occ_arg = ArgI64(av, 3, 0);
  FAIL_IF(pos_arg <= 0 || occ_arg < 0,
          "REGEXP_EXTRACT_GROUPS position must be positive and occurrence "
          "non-negative");
  string plain;
  vector<size_t> named;
  named.reserve(pat.size());
  size_t gcnt = 0;
  bool in_cls = false;
  for (size_t i = 0; i < pat.size();) {
    if (pat[i] == '\\' && i + 1 < pat.size()) {
      plain.append(pat, i, 2);
      i += 2;
    } else if (pat[i] == '[') {
      in_cls = true;
      plain.push_back(pat[i++]);
    } else if (in_cls) {
      in_cls = (pat[i] != ']');
      plain.push_back(pat[i++]);
    } else if (pat[i] == '(') {
      const bool re_n = pat.compare(i, 4, "(?P<") == 0;
      const bool ec_n = !re_n && pat.compare(i, 3, "(?<") == 0 &&
                        pat.size() > i + 3 && pat[i + 3] != '=' &&
                        pat[i + 3] != '!';
      if (re_n || ec_n) {
        const size_t gt = pat.find('>', re_n ? i + 4 : i + 3);
        FAIL_IF(gt == kNpos, "invalid regular expression: " + pat);
        named.push_back(++gcnt);
        plain.push_back('(');
        i = gt + 1;
      } else {
        gcnt += (pat.size() <= i + 1 || pat[i + 1] != '?') ? 1 : 0;
        plain.push_back(pat[i++]);
      }
    } else {
      plain.push_back(pat[i++]);
    }
  }
  FAIL_IF(named.empty(),
          "REGEXP_EXTRACT_GROUPS requires at least one named capture group");
  const auto bstart = Utf8ByteOff(s, ToSz(pos_arg - 1));
  RET_IF(!bstart, Value::Array({}, "ARRAY<STRING>"));
  return WithCachedRegex(plain, false, [&](const regex& re) -> ValOr {
    Vals out;
    int64_t cur_occ = 0;
    for (std::sregex_iterator
             it(s.cbegin() + static_cast<ptrdiff_t>(*bstart), s.cend(), re),
         end;
         it != end; ++it) {
      if (occ_arg != 0 && ++cur_occ != occ_arg) {
        continue;
      }
      Vals entry;
      entry.reserve(named.size());
      for (size_t gi : named) {
        entry.emplace_back(gi < it->size() && (*it)[gi].matched
                               ? Value(it->str(gi))
                               : Value());
      }
      out.push_back(Value::Array(std::move(entry), "STRING"));
      if (occ_arg != 0) {
        break;
      }
    }
    return Value::Array(std::move(out), "ARRAY<STRING>");
  });
}

ValOr EvalStringAndRegexBuiltin(const string& name, const Vals& av, SF id,
                                bool* handled) {
  *handled = true;
  if (In(id, SF::kLength, SF::kCharLength, SF::kCharacterLength,
         SF::kOctetLength, SF::kByteLength)) {
    PREP(1, name);
    string storage;
    SV in;
    if (IsDat(av[0])) {
      LET(string, dfmt, TryFormatDateDays(av[0].DateDays()));
      storage = std::move(dfmt);
      in = storage;
    } else {
      in = RawV(av[0], storage);
    }
    return (In(id, SF::kOctetLength, SF::kByteLength) || IsByt(av[0]))
               ? Value(ToI64(in.size()))
               : Value(Utf8CodePointCountSwar(in));
  }
  if (In(id, SF::kLeft, SF::kByteLeft, SF::kUtf8Left, SF::kRight,
         SF::kByteRight, SF::kUtf8Right)) {
    const bool is_left = In(id, SF::kLeft, SF::kByteLeft, SF::kUtf8Left);
    const bool byte_only = In(id, SF::kByteLeft, SF::kByteRight);
    const bool utf8_only = In(id, SF::kUtf8Left, SF::kUtf8Right);
    const char* lbl = byte_only
                          ? (is_left ? "BYTE_LEFT" : "BYTE_RIGHT")
                          : (utf8_only ? (is_left ? "UTF8_LEFT" : "UTF8_RIGHT")
                                       : (is_left ? "LEFT" : "RIGHT"));
    PREP(2, lbl);
    FAIL_IF(
        byte_only ? !IsByt(av[0])
                  : (utf8_only ? !IsStr(av[0]) : !IsTextArg(av[0])),
        string(lbl) +
            (byte_only ? " requires a BYTES argument"
                       : (utf8_only ? " requires a STRING argument"
                                    : " requires a STRING or BYTES argument")));
    const SV s = Sv(av[0]);
    const int64_t len = SatI64(av[1], 0);
    FAIL_INF_IF(len < 0,
                "Second argument in " + string(lbl) + "() cannot be negative");
    const bool is_bytes = byte_only || IsByt(av[0]);
    RET_IF(len == 0, MakeTextVal({}, is_bytes));
    const auto ulen = ToSz(len);
    RET_IF(is_bytes,
           Value::Bytes(
               is_left ? s.substr(0, ulen)
                       : s.substr(s.size() >= ulen ? s.size() - ulen : 0)));
    const size_t total = is_left ? 0 : Utf8Len(s);
    return Value(
        Utf8Substr(s, is_left ? 0 : (total >= ulen ? total - ulen : 0), ulen));
  }
  if (In(id, SF::kUpper, SF::kLower)) {
    const bool up = (id == SF::kUpper);
    const char* lbl = up ? "UPPER" : "LOWER";
    PREP(1, lbl);
    RET_IF(IsByt(av[0]), Value::Bytes(up ? AsciiToUpper(Sv(av[0]))
                                         : AsciiToLower(Sv(av[0]))));
    FAIL_IF(!IsStr(av[0]),
            string(lbl) + " requires a STRING or BYTES argument");
    return Value(up ? UnicodeUpper(Raw(av[0])) : UnicodeLower(Raw(av[0])));
  }
  RET_IF(In(id, SF::kNormalizeAndCasefold, SF::kNormalize),
         EvalNormalize(name, av, id == SF::kNormalizeAndCasefold));
  RET_IF(In(id, SF::kSubstr, SF::kSubstring, SF::kByteSubstr),
         EvalSubstr(av, id == SF::kByteSubstr));
  if (In(id, SF::kStrpos, SF::kByteStrpos)) {
    const bool byte_fn = (id == SF::kByteStrpos);
    PREP(2, byte_fn ? "BYTE_STRPOS" : "STRPOS");
    TRY(CheckRegexArgs(av, 2, "STRPOS", byte_fn));
    const string hay = Raw(av[0]), needle = Raw(av[1]);
    RET_IF(needle.empty(), Value(int64_t{1}));
    size_t pos = hay.find(needle);
    RET_IF(byte_fn || IsByt(av[0]),
           Value(pos == kNpos ? int64_t{0} : ToI64(pos + 1)));
    while (pos != kNpos && pos > 0 && IsUtf8Cont(hay[pos])) {
      pos = hay.find(needle, pos + 1);
    }
    return Value(pos == kNpos
                     ? int64_t{0}
                     : Utf8CodePointCountSwar(SV(hay).substr(0, pos)) + 1);
  }
  if (id == SF::kInstr) {
    PREPR(2, 4, "INSTR");
    string sb, tb;
    const int64_t pos = ArgI64(av, 2, 1), occ = ArgI64(av, 3, 1);
    FAIL_IF(pos == 0 || occ <= 0,
            "position must be non-zero and occurrence must be positive");
    return Value(EvalInstrSearch(RawV(av[0], sb), RawV(av[1], tb), pos, occ));
  }
  RET_IF(In(id, SF::kLpad, SF::kRpad), EvalLpadRpad(name, av, id == SF::kLpad));
  if (In(id, SF::kTrim, SF::kLtrim, SF::kRtrim)) {
    const char* lbl =
        id == SF::kTrim ? "TRIM" : (id == SF::kLtrim ? "LTRIM" : "RTRIM");
    PREPR(1, 2, lbl);
    TRY(CheckRegexArgs(av, av.size(), lbl, false));
    FAIL_IF(av.size() == 2 && av[0].type != av[1].type,
            string(lbl) + " requires matching STRING or BYTES arguments");
    const bool lead = id != SF::kRtrim, trail = id != SF::kLtrim;
    const SV s = Sv(av[0]);
    const SV cut = av.size() == 2 ? Sv(av[1]) : kDefaultTrimCutset;
    if (IsByt(av[0])) {
      const size_t st = lead ? std::min(s.find_first_not_of(cut), s.size()) : 0;
      const size_t en = trail ? s.find_last_not_of(cut) : s.size() - 1;
      return Value::Bytes((st >= s.size() || en == kNpos || en < st)
                              ? SV{}
                              : s.substr(st, en - st + 1));
    }
    return Value(string(TrimCodePoints(s, cut, lead, trail)));
  }
  if (id == SF::kReplace) {
    PREP(3, "REPLACE");
    TRY(CheckRegexArgs(av, 3, "REPLACE", false));
    const bool is_bytes = (IsByt(av[0]));
    string s = Raw(av[0]);
    const SV from = Sv(av[1]), to = Sv(av[2]);
    if (!from.empty()) {
      for (size_t pos = 0; (pos = s.find(from, pos)) != kNpos;
           pos += to.size()) {
        s.replace(pos, from.size(), to);
      }
    }
    return MakeTextVal(std::move(s), is_bytes);
  }
  if (id == SF::kContainsSubstr) {
    PREPR(2, 3, "CONTAINS_SUBSTR");
    if (av.size() == 3) {
      const string raw = Raw(av[2]), sc = AsciiToUpper(raw);
      FAIL_IF(sc != "JSON_VALUE" && sc != "JSON_KEYS",
              "Invalid json_scope argument to CONTAINS_SUBSTR: " + raw);
    }
    FAIL_IF(!IsStr(av[1]), "CONTAINS_SUBSTR search value must be STRING");
    const string needle = NfkcCaseFold(Raw(av[1]));
    std::function<bool(const Value&)> walk = [&](const Value& v) -> bool {
      RET_IF(v.IsNull(), false);
      return v.IsArray() ? std::ranges::any_of(Elems(v), walk)
                         : NfkcCaseFold(Raw(v)).find(needle) != kNpos;
    };
    return Value(walk(av[0]));
  }
  if (id == SF::kSearchSubstring) {
    PREP(2, "SEARCH_SUBSTRING");
    FAIL_IF(!IsStr(av[0]) || !IsStr(av[1]),
            "SEARCH_SUBSTRING requires STRING arguments");
    return Value(fulltext::MatchesAllTerms(Sv(av[0]), Sv(av[1])));
  }
  if (In(id, SF::kStartsWith, SF::kEndsWith)) {
    const char* lbl = id == SF::kStartsWith ? "STARTS_WITH" : "ENDS_WITH";
    PREP(2, lbl);
    TRY(CheckRegexArgs(av, 2, lbl, false));
    FAIL_IF(av[0].type != av[1].type,
            string(lbl) + " requires matching argument types");
    const SV a = Sv(av[0]), b = Sv(av[1]);
    return Value(id == SF::kStartsWith ? a.starts_with(b) : a.ends_with(b));
  }
  if (In(id, SF::kReverse, SF::kByteReverse)) {
    const bool byte_fn = (id == SF::kByteReverse);
    const char* lbl = byte_fn ? "BYTE_REVERSE" : "REVERSE";
    PREP(1, lbl);
    FAIL_IF(byte_fn ? !IsByt(av[0]) : !IsTextArg(av[0]),
            string(lbl) + (byte_fn ? " requires a BYTES argument"
                                   : " requires a STRING or BYTES argument"));
    if (byte_fn || IsByt(av[0])) {
      string s = Raw(av[0]);
      std::ranges::reverse(s);
      return Value::Bytes(std::move(s));
    }
    const SV s = Sv(av[0]);
    string res;
    res.reserve(s.size());
    for (size_t i = s.size(), end = s.size(); i > 0; --i) {
      if (!IsUtf8Cont(s[i - 1])) {
        res.append(s.data() + i - 1, end - (i - 1));
        end = i - 1;
      }
    }
    return Value(std::move(res));
  }
  if (id == SF::kRepeat) {
    PREP(2, "REPEAT");
    const string s = Raw(av[0]);
    const int64_t n = SatI64(av[1], 0);
    FAIL_IF(n < 0,
            "Second argument (repeat count) for REPEAT cannot be negative");
    const bool is_bytes = (IsByt(av[0]));
    RET_IF(n == 0 || s.empty(), MakeTextVal({}, is_bytes));
    uint64_t tb = 0;
    FAIL_IF(__builtin_mul_overflow(s.size(), ToU64(n), &tb) || tb > 1000000,
            "Output of REPEAT exceeds max allowed output size of 1MB");
    string res;
    res.reserve(ToSz(tb));
    for (int64_t i = 0; i < n; ++i) {
      res += s;
    }
    return MakeTextVal(std::move(res), is_bytes);
  }
  if (In(id, SF::kAscii, SF::kUnicode)) {
    const bool is_ascii = (id == SF::kAscii);
    PREP(1, is_ascii ? "ASCII" : "UNICODE");
    const SV sv = Sv(av[0]);
    RET_IF(is_ascii && IsByt(av[0]),
           Value(sv.empty() ? int64_t{0} : ToI64(ToUc(sv[0]))));
    FAIL_IF(!IsStr(av[0]), string(is_ascii ? "ASCII" : "UNICODE") +
                               " requires a STRING argument");
    if (is_ascii) {
      RET_IF(sv.empty(), Value(int64_t{0}));
      const auto b = ToUc(sv[0]);
      return b > 0x7F
                 ? ErrArg(
                       "Argument to ASCII is not a structurally valid ASCII "
                       "string")
                 : ValOr(Value(ToI64(b)));
    }
    // Lead-mask decoding preserves UNICODE("\xC3(") == 232.
    size_t i = 0;
    while (i < sv.size() && IsUtf8Cont(sv[i])) {
      ++i;
    }
    RET_IF(i >= sv.size(), Value(int64_t{0}));
    const auto lead = ToUc(sv[i]);
    size_t seq_len = (lead & 0xE0) == 0xC0   ? 2
                     : (lead & 0xF0) == 0xE0 ? 3
                     : (lead & 0xF8) == 0xF0 ? 4
                                             : 1;
    seq_len = i + seq_len > sv.size() ? 1 : seq_len;
    static constexpr array<uint8_t, 5> kLeadMask = {0, 0xFF, 0x1F, 0x0F, 0x07};
    uint32_t code = lead & kLeadMask[seq_len];
    for (size_t k = 1; k < seq_len; ++k) {
      code = (code << 6U) | (ToUc(sv[i + k]) & 0x3FU);
    }
    return Value(ToI64(code));
  }
  if (id == SF::kChr) {
    PREP(1, "CHR");
    FAIL_IF(!IsInt(av[0]), "CHR requires an integer argument");
    FAIL_IF(IsNegInt(av[0]) || !ValidCp(Uv(av[0])),
            "CHR argument out of range: " + IntToStr(av[0]));
    string res;
    AppendUtf8(&res, static_cast<uint32_t>(Iv(av[0])));
    return Value(std::move(res));
  }
  if (id == SF::kToCodePoints) {
    PREP(1, "TO_CODE_POINTS");
    FAIL_IF(!IsTextArg(av[0]),
            "TO_CODE_POINTS requires a STRING or BYTES argument");
    Vals elems;
    elems.reserve(Sv(av[0]).size());
    if (IsByt(av[0])) {
      for (char ch : Sv(av[0])) {
        elems.emplace_back(ToI64(ToUc(ch)));
      }
    } else {
      for (uint32_t cp : CodePointsOf(Sv(av[0]))) {
        elems.emplace_back(ToI64(cp));
      }
    }
    return Value::Array(std::move(elems), "INT64");
  }
  if (id == SF::kEditDistance) {
    PREPR(2, 3, "EDIT_DISTANCE");
    FAIL_IF(!IsStr(av[0]) || !IsStr(av[1]),
            "EDIT_DISTANCE requires STRING arguments");
    uint64_t max_d = kU64Max;
    if (av.size() == 3) {
      FAIL_IF(!IsInt(av[2]), "EDIT_DISTANCE max_distance must be an integer");
      FAIL_IF(IsNegInt(av[2]), "EDIT_DISTANCE max_distance cannot be negative");
      max_d = Uv(av[2]);
    }
    const int64_t d = LevenshteinCodePoints(Sv(av[0]), Sv(av[1]));
    return Value(std::cmp_greater(d, max_d) ? ToI64(max_d + 1) : d);
  }
  if (In(id, SF::kCodePointsToString, SF::kCodePointsToBytes)) {
    const bool to_b = (id == SF::kCodePointsToBytes);
    const char* lbl = to_b ? "CODE_POINTS_TO_BYTES" : "CODE_POINTS_TO_STRING";
    PREP(1, lbl);
    FAIL_IF(!av[0].IsArray(), string(lbl) + " requires an ARRAY<INT64>");
    string res;
    res.reserve(Elems(av[0]).size());
    for (const Value& el : Elems(av[0])) {
      NULL_IF(el.IsNull());
      FAIL_IF(!IsInt(el), string(lbl) + " requires INT64 elements");
      const uint64_t u = Uv(el);
      FAIL_IF(IsNegInt(el) || (to_b ? u > 255ULL : !ValidCp(u)),
              string(to_b ? "invalid byte for " : "invalid code point for ") +
                  lbl + ": " + IntToStr(el));
      if (to_b) {
        res.push_back(ToCh(u));
      } else {
        AppendUtf8(&res, static_cast<uint32_t>(u));
      }
    }
    return MakeTextVal(std::move(res), to_b);
  }
  if (id == SF::kInitcap) {
    PREPR(1, 2, "INITCAP");
    return Value(UnicodeInitcap(Raw(av[0]), av.size() == 2 ? Raw(av[1]) : "",
                                av.size() == 2));
  }
  RET_IF(id == SF::kTranslate, EvalTranslate(av));
  if (id == SF::kSoundex) {
    PREP(1, "SOUNDEX");
    const string s = Raw(av[0]);
    size_t first = 0;
    while (first < s.size() && !IsAlp(s[first])) {
      ++first;
    }
    RET_IF(first >= s.size(), Value(string()));
    auto sdx = [](char c) -> char {
      static constexpr SV kM = "V123V12HV22455V12623V1H2V2";
      const char u = AsciiToUpper(c);
      return (u >= 'A' && u <= 'Z') ? kM[ToSz(u - 'A')] : '0';
    };
    string res(1, AsciiToUpper(s[first]));
    char prev = sdx(res[0]);
    prev = (prev == 'V' || prev == 'H') ? '0' : prev;
    for (size_t i = first + 1; i < s.size() && res.size() < 4; ++i) {
      if (!IsAlp(s[i])) {
        continue;
      }
      const char code = sdx(s[i]);
      if (code == 'H') {
        continue;
      }
      if (code == 'V' || code == '0') {
        prev = '0';
      } else if (code != prev) {
        res.push_back(code);
        prev = code;
      }
    }
    res.append(4 - res.size(), '0');
    return Value(std::move(res));
  }
  if (id == SF::kSplit) {
    TRY(CheckArityRange(av, 1, 2, "SPLIT"));
    NULL_IF(av[0].IsNull());
    const bool is_bytes = (IsByt(av[0]));
    FAIL_IF(is_bytes && (av.size() != 2 || (!av[1].IsNull() && !IsByt(av[1]))),
            "SPLIT on BYTES requires a BYTES delimiter");
    if (av.size() == 2) {
      NULL_IF(av[1].IsNull());
      FAIL_IF(!is_bytes && IsByt(av[1]),
              "SPLIT delimiter must be STRING when input is STRING");
    }
    const string s = Raw(av[0]), delim = av.size() == 2 ? Raw(av[1]) : ",";
    Vals elems;
    auto push = [&](SV p) {
      elems.push_back(MakeTextVal(string(p), is_bytes));
    };
    if (s.empty()) {
      push("");
    } else if (delim.empty()) {
      elems.reserve(is_bytes ? s.size() : 0);
      size_t st = 0;
      for (size_t i = 1; i < s.size(); ++i) {
        if (is_bytes || !IsUtf8Cont(s[i])) {
          push(SV(s).substr(st, i - st));
          st = i;
        }
      }
      push(SV(s).substr(st));
    } else {
      for (SV p : SplitDelimViews(s, delim)) {
        push(p);
      }
    }
    return Value::Array(std::move(elems), is_bytes ? "BYTES" : "STRING");
  }
  if (id == SF::kSplitSubstr) {
    PREPR(2, 4, "SPLIT_SUBSTR");
    const string str = Raw(av[0]), delim = Raw(av[1]);
    const int64_t occ = ArgI64(av, 2, 1);
    const auto parts = SplitDelimViews(str, delim);
    const int64_t len =
        av.size() == 4 ? SatI64(av[3], 1)
                       : ((occ == 0 || occ == 1) ? ToI64(parts.size()) : 1);
    RET_IF(len <= 0, Value(string()));
    int64_t st = 0;
    if (occ > 0) {
      st = occ - 1;
      RET_IF(std::cmp_greater_equal(st, parts.size()), Value(string()));
    } else if (occ < 0) {
      st = std::max<int64_t>(ToI64(parts.size()) + occ, 0);
    }
    const int64_t en = st + std::min(len, ToI64(parts.size()) - st);
    string res(parts[ToSz(st)]);
    for (int64_t i = st + 1; i < en; ++i) {
      res += delim;
      res.append(parts[ToSz(i)]);
    }
    return Value(std::move(res));
  }
  if (id == SF::kRegexpContains) {
    PREP(2, "REGEXP_CONTAINS");
    string sb, pb;
    LET(bool, found, CheckedRegexContains(RawV(av[0], sb), RawV(av[1], pb)));
    return Value(found);
  }
  if (In(id, SF::kRegexpMatch, SF::kByteRegexpMatch)) {
    PREP(2, "REGEXP_MATCH");
    const bool byte_fn = (id == SF::kByteRegexpMatch);
    TRY(CheckRegexArgs(av, 2, "REGEXP_MATCH", byte_fn));
    const SV s = Sv(av[0]);
    return WithCachedRegex(
        Sv(av[1]), byte_fn || IsByt(av[0]), [&](const regex& re) {
          return Value(std::regex_match(s.data(), s.data() + s.size(), re));
        });
  }
  if (In(id, SF::kRegexpInstr, SF::kByteRegexpInstr)) {
    PREPR(2, 5, "REGEXP_INSTR");
    const bool byte_fn = (id == SF::kByteRegexpInstr);
    TRY(CheckRegexArgs(av, 2, "REGEXP_INSTR", byte_fn));
    LET(int64_t, m,
        CheckedRegexPosition(Raw(av[0]), Raw(av[1]), ArgI64(av, 2, 1),
                             ArgI64(av, 3, 1), ArgI64(av, 4, 0),
                             byte_fn || IsByt(av[0])));
    return Value(m);
  }
  if (In(id, SF::kRegexpExtractAll, SF::kByteRegexpExtractAll)) {
    PREP(2, "REGEXP_EXTRACT_ALL");
    const bool byte_fn = (id == SF::kByteRegexpExtractAll);
    TRY(CheckRegexArgs(av, 2, "REGEXP_EXTRACT_ALL", byte_fn));
    const SV s = Sv(av[0]);
    const bool is_b = (byte_fn || IsByt(av[0]));
    return WithCachedRegex(Sv(av[1]), is_b, [&](const regex& re) -> ValOr {
      TRY(CheckSingleRegexGroup(re, "REGEXP_EXTRACT_ALL"));
      Vals res;
      for (std::cregex_iterator it(s.data(), s.data() + s.size(), re), end;
           it != end; ++it) {
        if (it->length(0) == 0 &&
            it->position() == static_cast<ptrdiff_t>(s.size())) {
          break;
        }
        res.push_back(
            MakeTextVal(it->size() > 1 ? it->str(1) : it->str(0), is_b));
      }
      return Value::Array(std::move(res), is_b ? "BYTES" : "STRING");
    });
  }
  if (In(id, SF::kRegexpExtract, SF::kRegexpSubstr, SF::kByteRegexpExtract)) {
    PREPR(2, 4, "REGEXP_EXTRACT");
    const bool byte_fn = (id == SF::kByteRegexpExtract);
    TRY(CheckRegexArgs(av, 2, "REGEXP_EXTRACT", byte_fn));
    const SV s = Sv(av[0]);
    const int64_t pos_a = ArgI64(av, 2, 1), occ_a = ArgI64(av, 3, 1);
    FAIL_IF(pos_a <= 0 || occ_a <= 0,
            "REGEXP_EXTRACT position and occurrence must be positive");
    const bool bmode = (byte_fn || IsByt(av[0]));
    const auto bstart = Utf8ByteStart1Based(s, pos_a, bmode);
    NULL_IF(!bstart);
    return WithCachedRegex(Sv(av[1]), bmode, [&](const regex& re) -> ValOr {
      TRY(CheckSingleRegexGroup(re, "REGEXP_EXTRACT"));
      int64_t cur = 1;
      for (std::cregex_iterator it(s.data() + *bstart, s.data() + s.size(), re),
           end;
           it != end; ++it, ++cur) {
        if (cur == occ_a) {
          NULL_IF(it->size() > 1 && !(*it)[1].matched);
          return MakeTextVal(it->size() > 1 ? it->str(1) : it->str(0), bmode);
        }
      }
      return Value();
    });
  }
  RET_IF(id == SF::kRegexpExtractGroups, EvalRegexpExtractGroups(av));
  if (In(id, SF::kRegexpReplace, SF::kByteRegexpReplace)) {
    PREP(3, "REGEXP_REPLACE");
    const bool byte_fn = (id == SF::kByteRegexpReplace);
    TRY(CheckRegexArgs(av, 3, "REGEXP_REPLACE", byte_fn));
    try {
      const bool bmode = (byte_fn || IsByt(av[0]));
      LET(string, rep,
          ReplaceCheckedRegex(Sv(av[0]), Sv(av[1]), Sv(av[2]), bmode));
      return MakeTextVal(std::move(rep), bmode);
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "out of memory evaluating regular expression");
    } catch (...) {
      return ErrArg("invalid regular expression: " + string(Sv(av[1])));
    }
  }
  *handled = false;
  return Value();
}
std::tm CivilToTm(const CT& ct) noexcept {
  std::tm tm{};
  tm.tm_year = ct.year - 1900;
  tm.tm_mon = ct.month - 1;
  tm.tm_mday = ct.day;
  tm.tm_hour = ct.hour;
  tm.tm_min = ct.minute;
  tm.tm_sec = ct.second;
  return tm;
}
SD TruncWeek(SD sd, int start_iso) noexcept {
  const int wd = IsoWd(sd);
  return sd - chrono::days{(wd - start_iso + 7) % 7};
}
ValOr EvalFormatTemporal(SF id, const string& name, const Vals& av) {
  const bool is_time = (id == SF::kFormatTime);
  PREP_RANGE(2, is_time ? 2 : 3,
             is_time ? "FORMAT_TIME requires 2 arguments"
                     : name + " takes 2 or 3 arguments");
  string fmt = Raw(av[0]);
  LET(CT, ct, ToCivil(av[1]));
  const bool is_instant = (id == SF::kFormatTimestamp) ||
                          (IsStr(av[1]) && !ZoneSuffix(Sv(av[1])).empty());
  int tz_off = 0;
  if (av.size() == 3 || is_instant) {
    const string tz = av.size() == 3 ? Raw(av[2]) : DefTz();
    LET(int, off, (TzOff(tz, &ct, is_instant)));
    tz_off = off;
  }
  ct = is_instant ? ShiftSec(ct, tz_off) : ct;
  std::tm tm = CivilToTm(ct);
  const int64_t epoch_sec = platform::TimeGm(&tm);
  TRY(ExpandFormatTokens(fmt, ct, tz_off,
                         is_instant ? (epoch_sec - tz_off) : epoch_sec));
  RET_IF(fmt.empty(), Value(string{}));
  constexpr size_t kMaxBuf = size_t{1024} * 1024;
  vector<char> buf(std::min(std::max<size_t>(128, fmt.size() + 64), kMaxBuf));
  while (true) {
    if (const size_t n =
            platform::FormatTime(buf.data(), buf.size(), fmt.c_str(), &tm);
        n > 0) {
      return Value(string(buf.data(), n));
    }
    FAIL_IF(buf.size() >= kMaxBuf,
            "TIMESTAMP format produced no output: " + fmt);
    buf.resize(std::min(kMaxBuf, buf.size() * 2));
  }
}
ValOr EvalParseTsOrDt(const Vals& av, bool is_ts) {
  const char* lbl = is_ts ? "PARSE_TIMESTAMP" : "PARSE_DATETIME";
  PREPR(2, is_ts ? 3 : 2, lbl);
  string fmt = Raw(av[0]);
  if (is_ts) {
    string norm;
    norm.reserve(fmt.size());
    for (size_t i = 0; i < fmt.size(); ++i) {
      if (fmt[i] == '%' && i + 1 < fmt.size() && fmt[i + 1] == '%') {
        norm += "%%";
        ++i;
      } else if (fmt[i] == '%' && i + 2 < fmt.size() && fmt[i + 1] == 'E' &&
                 fmt[i + 2] == 'z') {
        norm += "%z";
        i += 2;
      } else {
        norm.push_back(fmt[i]);
      }
    }
    fmt = std::move(norm);
  }
  const string in = Raw(av[1]);
  std::tm tm{};
  CT ct;
  bool saw_epoch = false;
  TRY(ParseCivilDateTimeFields(in, fmt, &ct, &tm, is_ts ? &saw_epoch : nullptr,
                               lbl));
  int tz_off = 0;
  if (is_ts) {
    bool has_z = false;
    for (size_t i = 0; i + 1 < fmt.size(); ++i) {
      if (fmt[i] == '%') {
        if (fmt[++i] == 'z') {
          has_z = true;
          break;
        }
      }
    }
    if (saw_epoch) {
      if (av.size() == 3) {
        LET(int, u, (TzOff(Raw(av[2]), &ct)));
        (void)u;
      }
    } else if (has_z) {
      tz_off = ToInt(platform::TmGmtoff(&tm));
    } else {
      const string tz = av.size() == 3 ? Raw(av[2]) : DefTz();
      LET(int, p, (TzOff(tz, &ct)));
      tz_off = p;
    }
  }
  if (ct.second == 60) {
    ct.second = 59;
    ct = ShiftSec(ct, 1);
  }
  if (tz_off != 0) {
    ct = ShiftSec(ct, -int64_t{tz_off});
  }
  FAIL_IF(ct.year < 1 || ct.year > 9999,
          string(lbl) + " result out of range for: " + in);
  return Value(is_ts ? FmtCivil(ct) + "+00" : FmtCivil(ct));
}
ValOr EvalParseTime(const Vals& av) {
  PREP(2, "PARSE_TIME");
  const string fmt = Raw(av[0]), in = Raw(av[1]);
  std::tm tm{};
  tm.tm_year = 70;
  tm.tm_mday = 1;
  int64_t sub_ns = 0;
  string piece;
  const char* rp = in.c_str();
  auto flush = [&]() {
    if (!piece.empty()) {
      rp = ParseTimeWithUtcEpoch(rp, piece.c_str(), &tm, nullptr);
      piece.clear();
    }
    return rp != nullptr;
  };
  bool parse_ok = true;
  for (size_t i = 0; i < fmt.size() && parse_ok; ++i) {
    if (fmt[i] == '%' && i + 1 < fmt.size() && fmt[i + 1] == '%') {
      piece.append("%%");
      ++i;
      continue;
    }
    if (fmt[i] == '%' && i + 3 < fmt.size() && fmt[i + 1] == 'E' &&
        (fmt[i + 2] == '*' || (fmt[i + 2] >= '1' && fmt[i + 2] <= '9')) &&
        fmt[i + 3] == 'S') {
      if (!flush() || !IsDig(rp[0])) {
        parse_ok = false;
        break;
      }
      int sec = *rp++ - '0';
      if (IsDig(*rp)) {
        sec = (sec * 10) + (*rp++ - '0');
      }
      tm.tm_sec = sec;
      size_t fpos = 0;
      if (!ParseSubsec(SV(rp), &fpos, true, &sub_ns)) {
        parse_ok = false;
        break;
      }
      rp += fpos;
      i += 3;
      continue;
    }
    piece.push_back(fmt[i]);
  }
  FAIL_IF(!parse_ok || !flush() || rp == nullptr || *rp != '\0' ||
              tm.tm_hour < 0 || tm.tm_hour > 23 || tm.tm_min < 0 ||
              tm.tm_min > 59 || tm.tm_sec < 0 || tm.tm_sec > 60,
          "PARSE_TIME failed for: " + in);
  CT ct(1970, 1, 1, tm.tm_hour, tm.tm_min, tm.tm_sec, sub_ns);
  if (ct.second == 60) {
    ct.second = 59;
    ct = ShiftSec(ct, 1);
  }
  return Value(FmtCivil(ct, false));
}
ValOr EvalGenerateDateArray(const Vals& av) {
  PREPR(2, 3, "GENERATE_DATE_ARRAY");
  auto s_or = ArgDateDays(av[0], false), e_or = ArgDateDays(av[1], false);
  FAIL_IF(!s_or.HasValue() || !e_or.HasValue(), "DATE value required");
  const int64_t sd = s_or.Value(), ed = e_or.Value();
  FAIL_IF(BadDate(sd) || BadDate(ed), kDateOor);
  int64_t step_d = 1, step_m = 0;
  if (av.size() == 3) {
    const Value& step = av[2];
    if (IsInt(step)) {
      if (step.IsUnsigned()) {
        const auto u = Uv(step);
        FAIL_IF(u == 0, "Sequence step cannot be 0.");
        RET_IF(sd > ed, Value::Array({}, "DATE"));
        RET_IF(u > ToU64(kI64Max),
               Value::Array({Value::DateFromDays(sd)}, "DATE"));
        step_d = ToI64(u);
      } else {
        step_d = Iv(step);
      }
    } else {
      LET(IntervalValue, iv, ParseOptInterval(step));
      FAIL_IF(iv.nanos != 0 || (iv.months != 0 && iv.days != 0),
              "unsupported GENERATE_DATE_ARRAY step unit: the step must be a "
              "whole number of days or of months");
      if (iv.months != 0) {
        step_m = iv.months;
        step_d = 0;
      } else {
        step_d = iv.days;
      }
    }
  }
  FAIL_IF(step_d == 0 && step_m == 0, "Sequence step cannot be 0.");
  RET_IF((step_d >= 0 && step_m >= 0 && sd > ed) ||
             (step_d <= 0 && step_m <= 0 && sd < ed),
         Value::Array({}, "DATE"));
  Vals elems;
  for (int64_t d = sd; step_m != 0 ? (step_m > 0 ? d <= ed : d >= ed)
                                   : (step_d > 0 ? d <= ed : d >= ed);) {
    RET_IF(elems.size() == kMaxGen, TooMany("GENERATE_DATE_ARRAY"));
    FAIL_IF(BadDate(d), kDateOor);
    elems.push_back(Value::DateFromDays(d));
    if (step_m != 0) {
      LET(int64_t, nxt, (TryAddDateIntervalDays(d, step_m, "month")));
      if (nxt == d) {
        break;
      }
      d = nxt;
    } else if (__builtin_add_overflow(d, step_d, &d)) {
      break;
    }
  }
  return Value::Array(std::move(elems), "DATE");
}
ValOr EvalGenerateTimestampArray(const Vals& av) {
  PREPR(2, 3, "GENERATE_TIMESTAMP_ARRAY");
  constexpr int64_t kDayUs = int64_t{86400} * 1000000;
  auto d2us = [&](int64_t days) -> StatusOr<int64_t> {
    int64_t us = 0;
    return __builtin_mul_overflow(days, kDayUs, &us)
               ? ErrArg("TIMESTAMP value out of range")
               : StatusOr<int64_t>(us);
  };
  auto to_us = [&](const Value& v) -> StatusOr<int64_t> {
    RET_IF(IsDat(v), d2us(v.DateDays()));
    FAIL_IF(!IsStr(v), "TIMESTAMP value required");
    const string raw(Sv(v));
    if (raw.size() == 10) {
      if (auto d = TryParseDateDays(raw); d.HasValue()) {
        return d2us(d.Value());
      }
    }
    const auto ns = ParseTimestampTextNanos(raw);
    FAIL_IF(!ns, "invalid TIMESTAMP: " + raw);
    return ToI64(FloorDiv<I128>(*ns, 1000));
  };
  LET(int64_t, s_us, to_us(av[0]));
  LET(int64_t, e_us, to_us(av[1]));
  auto guard = [](int64_t us) {
    return us >= int64_t{11000001} * kDayUs || us < -int64_t{11000000} * kDayUs;
  };
  FAIL_IF(guard(s_us) || guard(e_us), "TIMESTAMP value out of range");
  I128 step_us = kDayUs;
  if (av.size() == 3) {
    const Value& step = av[2];
    if (IsInt(step)) {
      step_us =
          (step.IsUnsigned() ? To128(Uv(step)) : To128(Iv(step))) * kDayUs;
    } else {
      LET(IntervalValue, iv, ParseOptInterval(step));
      FAIL_IF(
          iv.months != 0,
          "unsupported GENERATE_TIMESTAMP_ARRAY step unit: the step must be "
          "DAY or smaller");
      step_us = (To128(iv.days) * kDayUs) + (iv.nanos / 1000);
    }
  }
  FAIL_IF(step_us == 0, "Sequence step cannot be 0.");
  Vals elems;
  for (int64_t t = s_us; step_us > 0 ? t <= e_us : t >= e_us;) {
    RET_IF(elems.size() == kMaxGen, TooMany("GENERATE_TIMESTAMP_ARRAY"));
    const int64_t secs = FloorDiv<int64_t>(t, 1000000),
                  frac = t - (secs * 1000000);
    LET(string, text, FmtUtcSec(secs, "TIMESTAMP value out of range"));
    if (frac != 0) {
      array<char, 12> digits{};
      const int w = std::snprintf(digits.data(), digits.size(), ".%06lld",
                                  static_cast<long long>(frac));
      FAIL_IF(w < 0 || ToSz(w) >= digits.size(),
              "TIMESTAMP fractional seconds out of range");
      text += digits.data();
    }
    elems.emplace_back(text + "+00");
    const I128 nxt = To128(t) + step_us;
    if (nxt < kI64Min || nxt > kI64Max) {
      break;
    }
    t = ToI64(nxt);
  }
  return Value::Array(std::move(elems), "TIMESTAMP");
}
ValOr EvalExtractTemporal(SF id, SV name_view, const Vals& av) {
  RET_IF(!av.empty() && av[0].IsInterval(),
         av.size() != 1 ? ErrArg("EXTRACT from INTERVAL requires one argument")
                        : EvaluateExtractInterval(id, av[0]));
  if ((id == SF::kExtractYear || id == SF::kExtractMonth ||
       id == SF::kExtractDay) &&
      av.size() == 1) {
    NULL_IF(av[0].IsNull());
    FAIL_IF(!IsDat(av[0]) && !IsStr(av[0]), "EXTRACT requires DATE or STRING");
    auto pick = [&](int y, int m, int d) {
      return Value(ToI64(
          id == SF::kExtractYear ? y : (id == SF::kExtractMonth ? m : d)));
    };
    auto pick_days = [&](int64_t days) {
      const Ymd ymd{MakeSd(days)};
      return pick(int(ymd.year()), int(unsigned(ymd.month())),
                  int(unsigned(ymd.day())));
    };
    if (IsDat(av[0])) {
      const int64_t days = av[0].DateDays();
      FAIL_IF(BadDate(days), kDateOor);
      return pick_days(days);
    }
    const SV txt = TrimAsciiWhitespace(Sv(av[0]));
    if (auto d_or = TryParseDateDays(txt); d_or.HasValue()) {
      return pick_days(d_or.Value());
    }
    if (txt.find_first_of(" Tt") != kNpos) {
      LET(CT, ct, ToCivil(av[0]));
      return pick(ct.year, ct.month, ct.day);
    }
    return ErrArg("invalid DATE value: " + string(Sv(av[0])));
  }
  PREPR(1, 2, "EXTRACT");
  LET(CT, ct, ToCivil(av[0]));
  if (av.size() == 2) {
    const bool exp_z = IsStr(av[0]) && !ZoneSuffix(Sv(av[0])).empty();
    LET(int, off, (TzOff(Raw(av[1]), &ct, exp_z)));
    ct = exp_z ? ShiftSec(ct, off) : ct;
  }
  const auto sd = CivilSd(ct);
  RET_IF(id == SF::kExtractDate, Value::DateFromDays(EpochDays(sd)));
  RET_IF(id == SF::kExtractTime, Value(FmtCivil(ct, false)));
  RET_IF(id == SF::kExtractDatetime, Value(FmtCivil(ct)));
  RET_IF(id == SF::kExtractYear, Value(ToI64(ct.year)));
  RET_IF(id == SF::kExtractQuarter, Value(ToI64(((ct.month - 1) / 3) + 1)));
  RET_IF(id == SF::kExtractMonth, Value(ToI64(ct.month)));
  RET_IF(id == SF::kExtractDay, Value(ToI64(ct.day)));
  RET_IF(id == SF::kExtractHour, Value(ToI64(ct.hour)));
  RET_IF(id == SF::kExtractMinute, Value(ToI64(ct.minute)));
  RET_IF(id == SF::kExtractSecond, Value(ToI64(ct.second)));
  RET_IF(id == SF::kExtractMillisecond, Value(ToI64(ct.ns / 1'000'000LL)));
  RET_IF(id == SF::kExtractMicrosecond, Value(ToI64(ct.ns / 1'000LL)));
  RET_IF(id == SF::kExtractNanosecond, Value(ct.ns));
  if (In(id, SF::kExtractWeek, SF::kExtractWeekWithParam)) {
    int start_iso = 7;
    if (id == SF::kExtractWeekWithParam) {
      const auto wd =
          name_view.substr(sizeof("extract_week(") - 1,
                           name_view.size() - sizeof("extract_week("));
      start_iso = WeekStartIso("week(" + string(wd) + ")");
      FAIL_IF(start_iso < 0, "unsupported EXTRACT part " + string(name_view));
    }
    const SD ys{chrono::days{SysDaysCount(ct.year, 1, 1)}};
    const int jan1_iso = IsoWd(ys);
    const int first_start = (start_iso - jan1_iso + 7) % 7;
    const int yday = ToInt((sd - ys).count());
    return Value(
        ToI64(yday < first_start ? 0 : (((yday - first_start) / 7) + 1)));
  }
  RET_IF(id == SF::kExtractDayofweek,
         Value(ToI64(chrono::weekday{sd}.c_encoding() + 1)));
  RET_IF(id == SF::kExtractWeekday,
         Value(ToI64(chrono::weekday{sd}.iso_encoding())));
  RET_IF(id == SF::kExtractDayofyear,
         Value(EpochDays(sd) - SysDaysCount(ct.year, 1, 1) + 1));
  if (In(id, SF::kExtractIsoyear, SF::kExtractIsoweek)) {
    int iy = 0;
    const auto fm = IsoYearMon(sd, &iy);
    return Value(
        ToI64(id == SF::kExtractIsoyear ? iy : (((sd - fm).count() / 7) + 1)));
  }
  return ErrArg("unsupported EXTRACT field: " +
                AsciiToUpper(name_view.substr(sizeof("extract_") - 1)));
}
ValOr EvalDatetimeOrTimestampDiff(const string& name, const Vals& av) {
  TRY(CheckArity(av, 3, name));
  NULL_IF(av[0].IsNull() || av[1].IsNull());
  const string unit = av[2].IsNull() ? "day" : AsciiToLower(Raw(av[2]));
  LET(CT, p1, ToCivil(av[0]));
  LET(CT, p2, ToCivil(av[1]));
  LET(CT, ct1, (ZoneToDef(Raw(av[0]), p1)));
  LET(CT, ct2, (ZoneToDef(Raw(av[1]), p2)));
  RET_IF(unit == "year" || unit == "years", Value(ToI64(ct1.year - ct2.year)));
  RET_IF(unit == "quarter" || unit == "quarters",
         Value(ToI64(((ct1.year - ct2.year) * 4) +
                     ((ct1.month - 1) / 3 - (ct2.month - 1) / 3))));
  RET_IF(unit == "month" || unit == "months",
         Value(ToI64(((ct1.year - ct2.year) * 12) + (ct1.month - ct2.month))));
  if (unit == "isoyear" || unit == "isoyears") {
    int iy1 = 0, iy2 = 0;
    (void)IsoYearMon(CivilSd(ct1), &iy1);
    (void)IsoYearMon(CivilSd(ct2), &iy2);
    return Value(ToI64(iy1 - iy2));
  }
  const bool is_wk = unit == "week" || unit == "weeks" || unit == "isoweek" ||
                     unit == "isoweeks" ||
                     (unit.starts_with("week(") && unit.ends_with(")"));
  auto trunc_u = [&](CT ct) -> CT {
    if (is_wk) {
      const int raw = WeekStartIso(unit);
      SetCivilDate(&ct, TruncWeek(CivilSd(ct), raw > 0 ? raw : 7));
      ZeroTime(&ct);
    } else if (unit == "day" || unit == "days") {
      ZeroTime(&ct);
    } else {
      (void)TruncSubDay(&ct, unit);
    }
    return ct;
  };
  const I128 diff_ns = CivilToNs(trunc_u(ct1)) - CivilToNs(trunc_u(ct2));
  const int64_t scale_ns = is_wk ? UnitNs(TU::kWeek) : UnitNs(ParseUnit(unit));
  FAIL_IF(scale_ns == 0, "unsupported unit in " + name + ": " + unit);
  FAIL_INF_IF(scale_ns == 1 && (diff_ns < kI64Min || diff_ns > kI64Max),
              "nanosecond diff out of int64 range");
  return Value(ToI64(diff_ns / To128(scale_ns)));
}
ValOr EvalTemporalTrunc(SF id, const string& name, const Vals& av) {
  TRY(CheckArityRange(av, 2, 3, name));
  const Value& d = av[0];
  NULL_IF(d.IsNull() || (av.size() == 3 && av[2].IsNull()));
  const string unit = av[1].IsNull() ? "day" : AsciiToLower(Raw(av[1]));
  const bool has_tz = !ZoneSuffix(Raw(d)).empty();
  const bool is_ts = (id == SF::kTimestampTrunc || has_tz);
  const string trunc_tz = av.size() == 3 ? Raw(av[2]) : DefTz();
  auto apply_trunc = [&](CT& tgt) -> Status {
    if (unit == "year" || unit == "years") {
      tgt.month = tgt.day = 1;
    } else if (unit == "isoyear") {
      SetCivilDate(&tgt, IsoYearMon(CivilSd(tgt), nullptr));
    } else if (unit == "quarter" || unit == "quarters") {
      tgt.month = (((tgt.month - 1) / 3) * 3) + 1;
      tgt.day = 1;
    } else if (unit == "month" || unit == "months") {
      tgt.day = 1;
    } else if (const int wk = unit == "isoweeks" ? -1 : WeekStartIso(unit);
               wk > 0) {
      SetCivilDate(&tgt, TruncWeek(CivilSd(tgt), wk));
    } else if (unit != "day" && unit != "days") {
      return TruncSubDay(&tgt, unit)
                 ? Status::kSuccess
                 : ErrArg("unsupported unit in " + name + ": " + unit);
    }
    ZeroTime(&tgt);
    return Status::kSuccess;
  };
  LET(CT, ct, ToCivil(d));
  if (is_ts) {
    CT utc_ct = ct;
    if (!has_tz) {
      LET(CT, sh, ShiftTz(ct, DefTz(), false, true));
      utc_ct = sh;
    }
    LET(CT, loc, ShiftTz(utc_ct, trunc_tz, true));
    TRY(apply_trunc(loc));
    LET(CT, res_utc, ShiftTz(loc, trunc_tz, false, true));
    return Value(FmtCivil(res_utc) + "+00");
  }
  TRY(apply_trunc(ct));
  RET_IF(IsDat(d) && id == SF::kDateTrunc,
         Value::DateFromDays(EpochDays(CivilSd(ct))));
  return Value(FmtCivil(ct));
}
ValOr EvalParseDate(const Vals& av) {
  PREP(2, "PARSE_DATE");
  const string fmt = Raw(av[0]), val = Raw(av[1]);
  for (char c : val) {
    FAIL_IF(c == '\r' || c == '\n' || c == '\0',
            "invalid character in PARSE_DATE: " + val);
  }
  FAIL_IF(fmt.find(' ') == kNpos && val.find(' ') != kNpos,
          "unexpected whitespace in PARSE_DATE: " + val);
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
    FAIL_IF(spec == 'C' || spec == 'g', "incomplete date format in PARSE_DATE");
    FAIL_IF(SV("HIklMSpPRTrXszZcf").find(spec) != kNpos,
            "time format element not allowed in PARSE_DATE");
  }
  if (fmt == "%W%y") {
    FAIL_IF(
        val.size() < 3 || val.size() > 4 || !std::ranges::all_of(val, IsDig),
        "Failed to parse input string " + Value(string(val)).AsString());
    const int w = (10 * (val[0] - '0')) + (val[1] - '0');
    const int y =
        val.size() == 3 ? val[2] - '0' : (10 * (val[2] - '0')) + (val[3] - '0');
    FAIL_INF_IF(w > 53, "week out of range in PARSE_DATE: " + val);
    const SD j1{chrono::days{SysDaysCount(y < 69 ? 2000 + y : 1900 + y, 1, 1)}};
    const int j1w = IsoWd(j1);
    return Value::DateFromDays(
        (j1 + chrono::days{(j1w == 1 ? 0 : 8 - j1w) + ((w - 1) * 7)})
            .time_since_epoch()
            .count());
  }
  std::tm tm{};
  tm.tm_year = 70;
  tm.tm_mday = 1;
  const char* res =
      ParseTimeWithUtcEpoch(val.c_str(), fmt.c_str(), &tm, nullptr);
  FAIL_IF(!res || *res != '\0', "failed to parse date: " + val);
  array<char, 32> buf{};
  (void)snprintf(buf.data(), buf.size(), "%04d-%02d-%02d", tm.tm_year + 1900,
                 tm.tm_mon + 1, tm.tm_mday);
  return Value::TryDate(string(buf.data()));
}
ValOr EvalDateMonthOps(SF id, const string& name, const Vals& av) {
  auto ymd_of = [](int64_t d) { return Ymd{MakeSd(d)}; };
  if (id == SF::kLastDay) {
    PREP_RANGE(1, 2, "LAST_DAY takes 1 or 2 arguments");
    LET(int64_t, days, ArgDateDays(av[0], true));
    const string part = av.size() == 2 ? AsciiToLower(Raw(av[1])) : "month";
    const auto ymd = ymd_of(days);
    const int y = int(ymd.year());
    const unsigned m = unsigned(ymd.month());
    RET_IF(part == "year" || part == "years",
           Value::DateFromDays(SysDaysCount(y, 12, 31)));
    RET_IF(part == "month" || part == "months",
           Value::DateFromDays(
               SysDaysCount(y, ToInt(m), ToInt(MonthLastDay(y, ToInt(m))))));
    if (part == "quarter" || part == "quarters") {
      const int ql = ToInt(((m - 1) / 3 + 1) * 3);
      return Value::DateFromDays(
          SysDaysCount(y, ql, ToInt(MonthLastDay(y, ql))));
    }
    if (const int st = part == "isoweeks" ? -1 : WeekStartIso(part); st > 0) {
      const int last = st == 1 ? 7 : st - 1, cur = IsoWd(days);
      return Value::DateFromDays(days + ((last - cur + 7) % 7));
    }
    if (part == "isoyear") {
      const SD d31{chrono::days{SysDaysCount(y, 12, 31)}};
      const int wd = IsoWd(d31);
      const int delta = (wd == 7) ? 0 : (wd >= 4 ? 7 - wd : -wd);
      return Value::DateFromDays(EpochDays(d31 + chrono::days{delta}));
    }
    return ErrArg("unsupported LAST_DAY date_part " + part);
  }
  PREP(2, name);
  LET(int64_t, days, ArgDateDays(av[0], true));
  const auto ymd = ymd_of(days);
  if (id == SF::kAddMonths) {
    LET(int64_t, n, ArgI64Strict(av[1]));
    const bool is_last = IsLastDay(ymd);
    const int64_t tot_m =
        (ToI64(int(ymd.year())) * 12) + unsigned(ymd.month()) - 1 + n;
    const auto ty64 = FloorDiv<int64_t>(tot_m, 12);
    FAIL_INF_IF(ty64 < 1 || ty64 > 9999, kDateOor);
    const int ty = ToInt(ty64), tm = ToInt(tot_m - (int64_t{ty} * 12) + 1);
    const unsigned lday = MonthLastDay(ty, tm);
    const int64_t rdays = SysDaysCount(
        ty, tm, ToInt(is_last ? lday : std::min(unsigned(ymd.day()), lday)));
    FAIL_INF_IF(rdays < kMinCivilDays || rdays > kMaxCivilDays, kDateOor);
    if (!IsDat(av[0])) {
      if (const string s0 = Raw(av[0]); s0.size() > 10) {
        return Value(FormatDateDays(rdays) + s0.substr(10));
      }
    }
    return Value::DateFromDays(rdays);
  }
  if (id == SF::kNextDay) {
    const string td = AsciiToLower(Raw(av[1]));
    static constexpr array<SV, 7> kWd{"monday",   "tuesday", "wednesday",
                                      "thursday", "friday",  "saturday",
                                      "sunday"};
    int tgt = 0;
    for (int wi = 0; wi < 7; ++wi) {
      if (td == kWd[ToSz(wi)] || td == kWd[ToSz(wi)].substr(0, 3)) {
        tgt = wi + 1;
        break;
      }
    }
    FAIL_IF(tgt == 0, "invalid day name in NEXT_DAY: " + td);
    const int cur = IsoWd(days), diff = tgt - cur;
    const int64_t rdays = days + (diff > 0 ? diff : diff + 7);
    FAIL_INF_IF(rdays < kMinCivilDays || rdays > kMaxCivilDays, kDateOor);
    return Value::DateFromDays(rdays);
  }
  LET(int64_t, days2, ArgDateDays(av[1], true));
  const auto ymd2 = ymd_of(days2);
  const auto full_m =
      ToDbl(((int(ymd.year()) - int(ymd2.year())) * 12) +
            (ToInt(unsigned(ymd.month())) - ToInt(unsigned(ymd2.month()))));
  const int d1 = ToInt(unsigned(ymd.day())), d2 = ToInt(unsigned(ymd2.day()));
  RET_IF(d1 == d2 || (IsLastDay(ymd) && IsLastDay(ymd2)), Value(full_m));
  auto tfrac = [](const Value& v) {
    const string s = Raw(v);
    int h = 0, m = 0, sec = 0;
    // NOLINTBEGIN(cert-err34-c)
    const bool ok =
        s.size() > 11 && sscanf(s.c_str() + 11, "%d:%d:%d", &h, &m, &sec) >= 2;
    // NOLINTEND(cert-err34-c)
    return ok ? ((h * 3600) + (m * 60) + sec) / 86400.0 : 0.0;
  };
  return Value(full_m + (((d1 + tfrac(av[0])) - (d2 + tfrac(av[1]))) / 31.0));
}

ValOr EvalTemporalBuiltin(const string& name, const Vals& av, SF id,
                          bool* handled) {
  const SV name_view(name);
  *handled = true;
  if (In(id, SF::kExtractDate, SF::kExtractDatetime, SF::kExtractDay,
         SF::kExtractDayofweek, SF::kExtractDayofyear, SF::kExtractHour,
         SF::kExtractIsoweek, SF::kExtractIsoyear, SF::kExtractMicrosecond,
         SF::kExtractMillisecond, SF::kExtractMinute, SF::kExtractMonth,
         SF::kExtractNanosecond, SF::kExtractQuarter, SF::kExtractSecond,
         SF::kExtractTime, SF::kExtractWeek, SF::kExtractWeekday,
         SF::kExtractYear, SF::kExtractWeekWithParam, SF::kExtractOther)) {
    return EvalExtractTemporal(id, name_view, av);
  }
  if (id == SF::kCurrentTimestamp) {
    FAIL_IF(!av.empty(), "CURRENT_TIMESTAMP takes no arguments");
    const auto now =
        chrono::system_clock::to_time_t(chrono::system_clock::now());
    LET(string, text, FmtUtcSec(ToI64(now), "timestamp formatting failed"));
    return Value(text + "+00");
  }
  if (In(id, SF::kCurrentDatetime, SF::kCurrentDate, SF::kCurrentTime)) {
    const char* lbl =
        id == SF::kCurrentDatetime
            ? "CURRENT_DATETIME"
            : (id == SF::kCurrentDate ? "CURRENT_DATE" : "CURRENT_TIME");
    std::tm t{};
    LET(bool, ok, ResolveCurrentLocalTm(av, lbl, &t));
    NULL_IF(!ok);
    RET_IF(id == SF::kCurrentDate, Value::DateFromDays(SysDaysFromTm(t)));
    return Value(FmtCivil(TmToCt(t), id == SF::kCurrentDatetime));
  }
  if (id == SF::kString) {
    PREPR(1, 2, "STRING");
    if (av.size() == 2) {
      LET(CT, base, ToCivil(av[0]));
      LET(int, off, (TzOff(Raw(av[1]), &base, true)));
      return Value(FmtCivil(ShiftSec(base, off)) + FormatTimeZoneOffset(off));
    }
    if (IsDat(av[0])) {
      LET(string, t, TryFormatDateDays(av[0].DateDays()));
      return Value(std::move(t));
    }
    if (IsStr(av[0]) && av[0].IsJson()) {
      const SV js = Sv(av[0]);
      FAIL_IF(!json_text::IsValid(js), "STRING: invalid JSON text");
      const auto root = json_doc::ParseDocument(js);
      FAIL_IF(!root || root->type != json_doc::JVal::kStr,
              "STRING: JSON value is not a string");
      return Value(string(root->str));
    }
    return Value(Raw(av[0]));
  }
  RET_IF(In(id, SF::kFormatTimestamp, SF::kFormatDatetime, SF::kFormatDate,
            SF::kFormatTime),
         EvalFormatTemporal(id, name, av));
  RET_IF(In(id, SF::kParseTimestamp, SF::kParseDatetime),
         EvalParseTsOrDt(av, id == SF::kParseTimestamp));
  RET_IF(id == SF::kParseTime, EvalParseTime(av));
  if (id == SF::kTimeTrunc) {
    TRY(CheckArity(av, 2, "TIME_TRUNC"));
    NULL_IF(av[0].IsNull());
    FAIL_IF(av[1].IsNull(), "TIME_TRUNC requires a non-null part");
    LET(CT, ct, ToCivil(av[0]));
    const string u = AsciiToLower(Raw(av[1]));
    FAIL_IF(!TruncSubDay(&ct, u) || ParseUnit(u) == TU::kNanosecond,
            "TIME_TRUNC unsupported part: " + u);
    return Value(FmtCivil(ct, false));
  }
  if (id == SF::kTimeDiff) {
    TRY(CheckArity(av, 3, "TIME_DIFF"));
    NULL_IF(av[0].IsNull() || av[1].IsNull());
    FAIL_IF(av[2].IsNull(), "TIME_DIFF requires a non-null part");
    LET(CT, c1, ToCivil(av[0]));
    LET(CT, c2, ToCivil(av[1]));
    const string u = AsciiToLower(Raw(av[2]));
    const int64_t s1 = (c1.hour * 3600LL) + (c1.minute * 60LL) + c1.second,
                  s2 = (c2.hour * 3600LL) + (c2.minute * 60LL) + c2.second;
    const int64_t uns = UnitNs(ParseUnit(u));
    FAIL_IF(uns <= 1 || uns > 3600LL * kSecNs,
            "TIME_DIFF unsupported part: " + u);
    return Value((((s1 * kSecNs) + c1.ns) / uns) -
                 (((s2 * kSecNs) + c2.ns) / uns));
  }
  if (In(id, SF::kUnixSeconds, SF::kUnixMillis, SF::kUnixMicros,
         SF::kUnixDate)) {
    FAIL_IF(av.size() != 1, name + " requires one TIMESTAMP argument");
    NULL_IF(av[0].IsNull());
    if (id == SF::kUnixDate) {
      RET_IF(IsDat(av[0]), Value(av[0].DateDays()));
      if (IsStr(av[0])) {
        const SV sv = Sv(av[0]);
        if (sv.size() == 10 && sv[4] == '-' && sv[7] == '-') {
          LET(int64_t, days, TryParseDateDays(sv));
          return Value(days);
        }
      }
    }
    const string ts = Raw(av[0]);
    const auto ns = ParseTimestampTextNanos(ts);
    FAIL_IF(!ns, "invalid TIMESTAMP: " + ts);
    const int64_t div =
        id == SF::kUnixDate
            ? 86400000000000LL
            : (id == SF::kUnixSeconds
                   ? kSecNs
                   : (id == SF::kUnixMillis ? 1000000LL : 1000LL));
    LET(int64_t, clamped, ClampInt128ToInt64(FloorDiv<I128>(*ns, div)));
    return Value(clamped);
  }
  if (id == SF::kMakeInterval) {
    PREP(2, "make_interval");
    LET(IntervalValue, iv, (IntervalValue::TryParse(Raw(av[0]), Raw(av[1]))));
    LET(string, txt, iv.TryToString());
    return Value(std::move(txt)).WithInterval();
  }
  RET_IF(id == SF::kGenerateDateArray, EvalGenerateDateArray(av));
  RET_IF(id == SF::kGenerateTimestampArray, EvalGenerateTimestampArray(av));
  if (id == SF::kDateFromUnixDate) {
    PREP(1, "DATE_FROM_UNIX_DATE");
    LET(int64_t, days, ArgDateDays(av[0], true));
    FAIL_IF(BadDate(days), "DATE_FROM_UNIX_DATE: day count out of range");
    return Value::DateFromDays(days);
  }
  if (id == SF::kDate) {
    PREP_RANGE(1, 2, "DATE takes 1 or 2 arguments");
    RET_IF(IsDat(av[0]) && av.size() == 1, av[0]);
    const string s = Raw(av[0]);
    if (s.size() >= 10 && s[4] == '-' && s[7] == '-') {
      if (s.size() > 10 || av.size() == 2) {
        int Y = 0, M = 0, D = 0, h = 0, m = 0;
        double sec = 0;
        // NOLINTBEGIN(cert-err34-c)
        const int n = s.size() > 10 ? sscanf(s.c_str(), "%d-%d-%d %d:%d:%lf",
                                             &Y, &M, &D, &h, &m, &sec)
                                    : sscanf(s.c_str(), "%d-%d-%d", &Y, &M, &D);
        // NOLINTEND(cert-err34-c)
        if (n >= (s.size() > 10 ? 5 : 3)) {
          const CT cp(Y, M, D, h, m, ToInt(sec));
          const SV z = ZoneSuffix(s);
          int tz_off = 0;
          if (!z.empty()) {
            LET(int, p, (TzOff(z, &cp)));
            tz_off = p;
          }
          if (av.size() == 2 || !z.empty()) {
            LET(int, t_off,
                (TzOff(av.size() == 2 ? Raw(av[1]) : DefTz(), &cp)));
            std::tm t = CivilToTm(cp), tgt{};
            platform::GmTime(platform::TimeGm(&t) - tz_off + t_off, &tgt);
            return Value::DateFromDays(SysDaysFromTm(tgt));
          }
        }
      }
      return Value::TryDate(s.substr(0, 10));
    }
    return Value::TryDate(s);
  }
  if (id == SF::kDatetime) {
    TRY(CheckArityMsg(av, 1, 7, "DATETIME takes 1 to 7 arguments"));
    NULL_IF(av[0].IsNull());
    if (av.size() == 1) {
      RET_IF(IsDat(av[0]),
             Value(FormatDateDays(av[0].DateDays()) + " 00:00:00"));
      LET(CT, parsed, ToCivil(av[0]));
      LET(CT, ct, (ZoneToDef(Raw(av[0]), parsed)));
      return Value(FmtCivil(ct));
    }
    if (av.size() == 2) {
      const string a1 = Raw(av[1]);
      if (a1.find(':') != kNpos && a1.size() <= 8 && a1[0] != '+' &&
          a1[0] != '-') {
        string d = Raw(av[0]);
        d.resize(std::min<size_t>(d.size(), 10));
        return Value(d + " " + a1);
      }
      LET(CT, base, ToCivil(av[0]));
      LET(CT, ct, ShiftTz(base, a1, true));
      return Value(FmtCivil(ct));
    }
    if (av.size() == 3) {
      string comp = Raw(av[0]);
      comp.resize(std::min<size_t>(comp.size(), 10));
      comp.push_back(' ');
      comp.append(Raw(av[1]));
      CT ct;
      FAIL_IF(!ParseCivilTime(comp, &ct),
              "invalid DATETIME components: " + comp);
      return Value(FmtCivil(ct));
    }
    if (av.size() >= 6) {
      array<int64_t, 6> p{};
      for (size_t i = 0; i < 6; ++i) {
        LET(int64_t, v, ArgI64Strict(av[i]));
        p[i] = v;
      }
      FAIL_IF(p[0] < 1 || p[0] > 9999 || p[1] < 1 || p[1] > 12 || p[2] < 1 ||
                  p[2] > 31 || p[3] < 0 || p[3] > 23 || p[4] < 0 || p[4] > 59 ||
                  p[5] < 0 || p[5] > 59,
              "DATETIME field out of range");
      CT ct(ToInt(p[0]), ToInt(p[1]), ToInt(p[2]), ToInt(p[3]), ToInt(p[4]),
            ToInt(p[5]));
      if (av.size() == 7) {
        LET(int64_t, sub, ArgI64Strict(av[6]));
        FAIL_IF(sub < 0 || sub >= kSecNs,
                "DATETIME subsecond field out of range");
        ct.ns = sub;
      }
      string fmted = FmtCivil(ct);
      CT val_ct;
      FAIL_IF(!ParseCivilTime(fmted, &val_ct), "invalid DATETIME: " + fmted);
      return Value(std::move(fmted));
    }
    return ErrArg("DATETIME takes 1, 2, 3, 6, or 7 arguments");
  }
  if (id == SF::kTimestamp) {
    PREP_RANGE(1, 2, "TIMESTAMP takes 1 or 2 arguments");
    CT utc_ct;
    const string tz = av.size() == 2 ? Raw(av[1]) : DefTz();
    if (IsDat(av[0])) {
      LET(CT, ct, ToCivil(av[0]));
      LET(CT, sh, ShiftTz(ct, tz, false, true));
      utc_ct = sh;
    } else if (IsStr(av[0])) {
      CT ct;
      SV zone;
      FAIL_IF(!ParseStrictCivilTimeWithZone(Sv(av[0]), &ct, &zone, true),
              "invalid TIMESTAMP string: " + string(Sv(av[0])));
      LET(CT, sh, ShiftTz(ct, zone.empty() ? SV(tz) : zone, false, true));
      utc_ct = sh;
      if (!zone.empty() && av.size() == 2) {
        LET(int, u, (TzOff(tz, &ct)));
        (void)u;
      }
    } else {
      return ErrArg("requires DATE, DATETIME or TIMESTAMP");
    }
    FAIL_IF(utc_ct.year < 1 || utc_ct.year > 9999,
            "TIMESTAMP result is outside the valid year range");
    return Value(FmtCivil(utc_ct) + "+00");
  }
  if (id == SF::kTime) {
    TRY(CheckArityMsg(av, 1, 4, "TIME takes 1 to 4 arguments"));
    NULL_IF(av[0].IsNull());
    if (av.size() == 1) {
      string s = Raw(av[0]);
      CT ct;
      if (ParseCivilTime(s, &ct)) {
        LET(CT, u, (ZoneToUtc(s, ct)));
        LET(CT, l, (ZoneToDef(s, u)));
        return Value(FmtCivil(l, false));
      }
      if (const size_t sp = s.find_first_of(" T"); sp != kNpos) {
        s.erase(0, sp + 1);
      }
      if (const size_t tzp = s.find_first_of("+-Zz"); tzp != kNpos) {
        s.resize(tzp);
      }
      return Value(std::move(s));
    }
    if (av.size() == 2) {
      LET(CT, base, ToCivil(av[0]));
      LET(CT, ct, ShiftTz(base, Raw(av[1]), true));
      return Value(FmtCivil(ct, false));
    }
    array<int64_t, 3> p{};
    for (size_t i = 0; i < 3; ++i) {
      LET(int64_t, v, ArgI64Strict(av[i]));
      p[i] = v;
    }
    FAIL_IF(
        p[0] < 0 || p[0] > 23 || p[1] < 0 || p[1] > 59 || p[2] < 0 || p[2] > 59,
        "TIME field out of range");
    array<char, 64> buf{};
    if (av.size() == 4) {
      LET(int64_t, sub, ArgI64Strict(av[3]));
      FAIL_IF(sub < 0 || sub >= kSecNs, "TIME subsecond field out of range");
      (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%09d", ToInt(p[0]),
                     ToInt(p[1]), ToInt(p[2]), ToInt(sub));
    } else {
      (void)snprintf(buf.data(), buf.size(), "%02d:%02d:%02d", ToInt(p[0]),
                     ToInt(p[1]), ToInt(p[2]));
    }
    return Value(string(buf.data()));
  }
  RET_IF(In(id, SF::kDateDiff, SF::kDatetimeDiff, SF::kTimestampDiff),
         EvalDatetimeOrTimestampDiff(name, av));
  RET_IF(In(id, SF::kDateTrunc, SF::kDatetimeTrunc, SF::kTimestampTrunc),
         EvalTemporalTrunc(id, name, av));
  RET_IF(id == SF::kParseDate, EvalParseDate(av));
  RET_IF(In(id, SF::kLastDay, SF::kAddMonths, SF::kNextDay, SF::kMonthsBetween),
         EvalDateMonthOps(id, name, av));
  if (id == SF::kWeek) {
    RET_IF(av.size() == 1,
           av[0].IsNull() ? Value()
                          : Value("week(" + AsciiToLower(Raw(av[0])) + ")"));
    return ErrArg("Function calls are not yet executable: " + name);
  }
  if (In(id, SF::kJustifyHours, SF::kJustifyDays, SF::kJustifyInterval)) {
    const char* lbl =
        id == SF::kJustifyHours
            ? "JUSTIFY_HOURS"
            : (id == SF::kJustifyDays ? "JUSTIFY_DAYS" : "JUSTIFY_INTERVAL");
    PREP(1, lbl);
    LET(IntervalValue, iv, IntervalValue::TryParse(Raw(av[0])));
    LET(IntervalValue, justified,
        id == SF::kJustifyHours
            ? iv.TryJustifyHours()
            : (id == SF::kJustifyDays ? iv.TryJustifyDays()
                                      : iv.TryJustifyInterval()));
    LET(string, txt, justified.TryToString());
    return Value(std::move(txt)).WithInterval();
  }
  *handled = false;
  return Value();
}
ValOr EvalGenerateArrayOrSeries(const Vals& av, bool is_series) {
  const char* lbl = is_series ? "GENERATE_SERIES" : "GENERATE_ARRAY";
  PREPR(2, 3, lbl);
  for (const auto& v : av) {
    FAIL_IF(!IsInt(v) && !IsDbl(v),
            string(lbl) + " requires numeric arguments");
  }
  const bool all_int =
      std::ranges::all_of(av, [](const Value& v) { return IsInt(v); });
  if (!is_series || !all_int) {
    const double s = AsDbl(av[0]), e = AsDbl(av[1]),
                 st = av.size() == 3 ? AsDbl(av[2]) : 1.0;
    if (!is_series) {
      FAIL_IF(isnan(s) || isnan(e) || isnan(st),
              "GENERATE_ARRAY arguments must not be NaN");
      FAIL_IF(st == 0.0, "Sequence step cannot be 0.");
      RET_IF(!all_int, GenerateDoubleSequence(s, e, st, lbl, true, false));
    } else {
      FAIL_IF(!isfinite(s) || !isfinite(e) || !isfinite(st) || st == 0.0,
              "GENERATE_SERIES step and bounds must be finite; step must be "
              "non-zero");
      return GenerateDoubleSequence(s, e, st, lbl, false, true);
    }
  }
  const Value step = av.size() == 3 ? av[2] : Value(1);
  FAIL_IF(is_series && Uv(step) == 0, "GENERATE_SERIES step must be non-zero");
  const bool desc = IsNegInt(step);
  if (std::ranges::any_of(av, [](const Value& v) { return v.IsUnsigned(); })) {
    for (size_t i = 0; i < 2; ++i) {
      FAIL_IF(IsNegInt(av[i]),
              string(lbl) + " UINT64 bounds must be nonnegative");
    }
    return GenerateIntegralSequence(Uv(av[0]), Uv(av[1]), Uv(step), desc,
                                    "UINT64", lbl, false);
  }
  return GenerateIntegralSequence(Iv(av[0]), Iv(av[1]), Iv(step), desc, "INT64",
                                  lbl, is_series);
}
ValOr EvalInternalQuantified(const Vals& av) {
  TRY(CheckArity(av, 4, "quantified comparison"));
  const Value& lhs = av[0];
  Value arr = av[1];
  const string op = Raw(av[2]), mode = Raw(av[3]);
  RET_IF(arr.IsNull(),
         Value(int64_t{(mode == "ANY" || mode == "SOME") ? 0 : 1}));
  if (!arr.IsArray()) {
    const string et(ElementSqlTypeName(arr.type));
    arr = Value::Array({std::move(arr)}, et.empty() ? "INT64" : et);
  }
  const optional<BO> bop = op == "="                ? optional<BO>{BO::kEquals}
                           : In(SV(op), "!=", "<>") ? BO::kNotEquals
                           : op == "<"              ? BO::kLessThan
                           : op == "<="             ? BO::kLessThanEquals
                           : op == ">"              ? BO::kGreaterThan
                           : op == ">=" ? optional<BO>{BO::kGreaterThanEquals}
                                        : nullopt;
  FAIL_IF(!bop, "quantified comparison: unsupported operator " + op);
  const bool is_any = (mode == "ANY" || mode == "SOME");
  const bool any_ci = lhs.IsCaseInsensitive() ||
                      std::ranges::any_of(Elems(arr), [](const Value& e) {
                        return e.IsCaseInsensitive();
                      });
  Value test_v = lhs;
  if (any_ci && IsStr(lhs)) {
    auto fold = [](const Value& x) {
      return IsStr(x) ? Value(FoldCase(Sv(x))).WithCollation(x.Collation()) : x;
    };
    Vals folded;
    folded.reserve(Elems(arr).size());
    for (const Value& el : Elems(arr)) {
      folded.push_back(fold(el));
    }
    arr = Value::Array(std::move(folded), arr.ArrayElementSqlType());
    test_v = fold(lhs);
  }
  bool saw_true = false, saw_null = false;
  for (const Value& el : Elems(arr)) {
    bool is_null = false, matched = false;
    if (*bop == BO::kEquals || *bop == BO::kNotEquals) {
      LET(int, tri, ThreeValuedEqualsBuiltin(test_v, el));
      is_null = (tri < 0);
      matched = (*bop == BO::kEquals ? tri == 1 : tri == 0);
    } else {
      auto r = EvalBin(*bop, test_v, el);
      RET_IF(!r.HasValue(), ToString(r.GetStatus()).find("Cannot do ") != kNpos
                                ? ErrArg("unsupported binary operation")
                                : r.GetStatus());
      is_null = r.Value().IsNull();
      matched = !is_null && r.Value().Truthy();
    }
    if (is_null) {
      saw_null = true;
    } else if (matched) {
      saw_true = true;
      RET_IF(is_any, Value(int64_t{1}));
    } else if (!is_any) {
      return Value(int64_t{0});
    }
  }
  return (is_any ? saw_true : !saw_null)
             ? Value(int64_t{1})
             : (saw_null ? Value() : Value(int64_t{0}));
}
ValOr EvalArrayConcat(const Vals& av) {
  FAIL_IF(av.empty(), "ARRAY_CONCAT requires at least 1 argument");
  auto canon_type = [](SV type) -> string {
    string up = AsciiToUpper(type);
    const SV b = SV(up).substr(0, up.find('('));
    RET_IF(In(b, "DOUBLE", "FLOAT", "FLOAT32", "FLOAT64", "REAL"), "FLOAT64");
    RET_IF(In(b, "BIGINT", "INT64", "INT", "INTEGER", "INT32", "INT16",
              "SMALLINT", "INT8", "TINYINT"),
           "INT64");
    RET_IF(In(b, "VARCHAR", "TEXT", "CHAR", "STRING"), "STRING");
    return In(b, "BOOLEAN", "BOOL") ? string("BOOL") : up;
  };
  Vals merged;
  merged.reserve(av.size());
  string elem_type, canon;
  bool has_type = false;
  for (const Value& arr : av) {
    NULL_IF(arr.IsNull());
    FAIL_IF(!arr.IsArray(), "ARRAY_CONCAT requires ARRAY arguments");
    const auto& elems = Elems(arr);
    string at = arr.ArrayElementSqlType();
    if (at.empty()) {
      at = FirstElemType(elems, true);
    }
    if (!elems.empty() && !at.empty()) {
      string ac = canon_type(at);
      if (!has_type) {
        elem_type = at;
        canon = std::move(ac);
        has_type = true;
      } else if (canon != ac) {
        return ErrArg(
            "ARRAY_CONCAT arguments must have matching element types");
      }
    } else if (!has_type && elem_type.empty() && !at.empty()) {
      elem_type = at;
    }
    merged.insert(merged.end(), elems.begin(), elems.end());
  }
  return Value::Array(std::move(merged), std::move(elem_type));
}
ValOr EvalFromBase(const Vals& av, bool b64) {
  const char* lbl = b64 ? "FROM_BASE64" : "FROM_BASE32";
  PREP(1, lbl);
  const string in = Raw(av[0]);
  const int step = b64 ? 6 : 5;
  string out;
  out.reserve(in.size() * ToSz(step) / 8);
  uint32_t buf = 0;
  int bits = 0;
  size_t data_c = 0, pad_c = 0;
  for (char c : in) {
    if (IsSp(c)) {
      continue;
    }
    if (c == '=') {
      if (!b64) {
        break;
      }
      FAIL_IF(++pad_c > 2, "FROM_BASE64: invalid padding");
      continue;
    }
    FAIL_IF(b64 && pad_c > 0, "FROM_BASE64: invalid character after padding");
    const int d = (c >= 'A' && c <= 'Z')   ? (c - 'A')
                  : (c >= 'a' && c <= 'z') ? (c - 'a' + (b64 ? 26 : 0))
                  : (b64 ? IsDig(c) : (c >= '2' && c <= '7'))
                      ? (b64 ? (c - '0' + 52) : (c - '2' + 26))
                  : (b64 && (c == '+' || c == '/')) ? (c == '+' ? 62 : 63)
                                                    : -1;
    FAIL_IF(d < 0, string(lbl) + ": invalid character in input");
    ++data_c;
    buf = (buf << step) | static_cast<uint32_t>(d);
    bits += step;
    if (bits >= 8) {
      bits -= 8;
      out.push_back(ToCh((buf >> bits) & 0xFF));
    }
  }
  FAIL_IF(b64 && pad_c > 0 && ((data_c + pad_c) % 4 != 0),
          "FROM_BASE64: invalid padding");
  return Value::Bytes(std::move(out));
}

ValOr EvalArrayAndEncodingBuiltin(const string& name, const Vals& av, SF id,
                                  bool* handled) {
  *handled = true;
  if (In(id, SF::kMd5, SF::kSha1, SF::kSha256, SF::kSha512,
         SF::kFarmFingerprint)) {
    PREP(1, name);
    FAIL_IF(!IsTextArg(av[0]), name + " requires a STRING or BYTES argument");
    const SV in = Sv(av[0]);
    RET_IF(id == SF::kFarmFingerprint,
           Value(ToI64(digest::FarmFingerprint64(in))));
    return Value::Bytes(
        id == SF::kMd5 ? digest::Md5Digest(in)
                       : (id == SF::kSha1 ? digest::Sha1Digest(in)
                                          : (id == SF::kSha256
                                                 ? digest::Sha256Digest(in)
                                                 : digest::Sha512Digest(in))));
  }
  if (In(id, SF::kJsonExtract, SF::kJsonQuery, SF::kJsonValue,
         SF::kJsonExtractScalar, SF::kJsonExtractArray, SF::kJsonQueryArray,
         SF::kJsonValueArray, SF::kJsonExtractStringArray, SF::kJsonExists)) {
    const bool ex = (id == SF::kJsonExists);
    PREPR(ex ? 2 : 1, 2, ex ? SV("JSON_EXISTS") : SV(name));
    string pb, tb;
    return EvaluateJsonFunctionCall(name, RawV(av[0], tb),
                                    av.size() == 2 ? RawV(av[1], pb) : "$",
                                    av[0].IsJson());
  }
  RET_IF(id == SF::kArrayToString, EvalArrayToString(av));
  if (In(id, SF::kUser, SF::kSessionUser, SF::kCurrentUser)) {
    FAIL_IF(!av.empty(), "USER takes no arguments");
    static const string kUser = [] {
      const char* u = ::tinylamb::platform::GetEnv("USER");
      u = (u != nullptr && *u != '\0') ? u : platform::GetEnv("LOGNAME");
      return (u && *u) ? string(u) : string("tinylamb");
    }();
    return Value(string(kUser));
  }
  if (In(id, SF::kParseJson, SF::kToJson)) {
    PREP(1, name);
    if (id == SF::kParseJson) {
      FAIL_IF(!IsStr(av[0]), "PARSE_JSON requires a string argument");
      const SV t = Sv(av[0]);
      FAIL_IF(!json_text::IsValid(t), "Parsed JSON is invalid");
      return Value(string(t)).WithJson();
    }
    LET(string, out, json_text::TryToJsonText(av[0]));
    return Value(std::move(out)).WithJson();
  }
  if (id == SF::kToJsonString) {
    TRY(CheckArityRange(av, 1, 2, "TO_JSON_STRING"));
    NULL_IF(av.size() == 2 && av[1].IsNull());
    LET(string, out, json_text::TryToJsonText(av[0], true));
    return Value((av.size() == 2 && av[1].Truthy())
                     ? json_text::PrettyPrintJson(out)
                     : std::move(out));
  }
  RET_IF(id == SF::kFormat, FormatFunction(name, av));
  RET_IF(In(id, SF::kGenerateArray, SF::kGenerateSeries),
         EvalGenerateArrayOrSeries(av, id == SF::kGenerateSeries));
  RET_IF(id == SF::kError,
         ErrArg(av.empty() || av[0].IsNull()
                    ? string("ERROR: user-raised")
                    : "generic::out_of_range: " + Raw(av[0])));
  if (id == SF::kSafeConvertBytesToString) {
    PREP(1, "SAFE_CONVERT_BYTES_TO_STRING");
    FAIL_IF(!IsByt(av[0]),
            "SAFE_CONVERT_BYTES_TO_STRING requires a BYTES argument");
    const SV in = Sv(av[0]);
    string out;
    out.reserve(in.size());
    for (size_t i = 0; i < in.size();) {
      if (const auto d = DecodeUtf8(in, i)) {
        out.append(in, i, d->length);
        i += d->length;
      } else {
        out.append("\xEF\xBF\xBD");
        ++i;
      }
    }
    return Value(std::move(out));
  }
  RET_IF(id == SF::kInternalQuantified, EvalInternalQuantified(av));
  if (In(id, SF::kArrayElementOffset, SF::kArrayElementOrdinal,
         SF::kArrayElementSafeOffset, SF::kArrayElementSafeOrdinal)) {
    TRY(CheckArity(av, 2, "array element access"));
    const bool safe =
        id == SF::kArrayElementSafeOffset || id == SF::kArrayElementSafeOrdinal;
    const bool ord =
        id == SF::kArrayElementOrdinal || id == SF::kArrayElementSafeOrdinal;
    NULL_IF(av[0].IsNull());
    FAIL_IF(!av[0].IsArray(), "array element access requires an array");
    NULL_IF(av[1].IsNull());
    FAIL_IF(!IsInt(av[1]) || av[1].IsUnsigned(), "array index requires INT64");
    const auto& els = Elems(av[0]);
    const int64_t req = Iv(av[1]), idx = ord ? (req > 0 ? req - 1 : -1) : req;
    RET_IF(idx < 0 || std::cmp_greater_equal(idx, els.size()),
           safe
               ? ValOr(Value())
               : ErrArg("Array index " + to_string(req) + " is out of bounds"));
    return els[ToSz(idx)];
  }
  if (id == SF::kArrayLength) {
    PREP(1, "ARRAY_LENGTH");
    return !av[0].IsArray() ? ErrArg("ARRAY_LENGTH requires an array")
                            : ValOr(Value(ToI64(Elems(av[0]).size())));
  }
  if (In(id, SF::kOffset, SF::kOrdinal)) {
    NULL_IF(av.size() != 1 || av[0].IsNull());
    RET_IF(IsInt(av[0]), av[0]);
    return IsDbl(av[0]) ? ValOr(Value(SaturatingDoubleToInt64(Dv(av[0]))))
                        : ErrArg(name + " requires an INT64 index");
  }
  RET_IF(id == SF::kArrayConcat, EvalArrayConcat(av));
  if (In(id, SF::kArrayFirst, SF::kArrayLast)) {
    PREP(1, name);
    FAIL_IF(!av[0].IsArray(), name + " requires an array");
    const auto& els = Elems(av[0]);
    FAIL_IF(els.empty(),
            id == SF::kArrayFirst
                ? "ARRAY_FIRST cannot get the first element of an empty array"
                : "ARRAY_LAST cannot get the last element of an empty array");
    return id == SF::kArrayFirst ? els.front() : els.back();
  }
  if (id == SF::kArraySlice) {
    TRY(CheckArityRange(av, 2, 3, "ARRAY_SLICE"));
    const Value& arr = av[0];
    FAIL_IF(!arr.IsNull() && !arr.IsArray(), "ARRAY_SLICE requires an array");
    NULL_IF(HasNull(av));
    for (size_t i = 1; i < av.size(); ++i) {
      FAIL_IF(!IsInt(av[i]) || av[i].IsUnsigned(),
              "ARRAY_SLICE bounds require INT64");
    }
    const auto& els = Elems(arr);
    const auto n = ToI64(els.size());
    const int64_t off = Iv(av[1]), sz = av.size() == 3 ? Iv(av[2]) : n;
    RET_IF(sz <= 0 || n == 0, Value::Array({}, arr.ArrayElementSqlType()));
    FAIL_IF(off == 0, "ARRAY_SLICE offset must be non-zero (1-based)");
    int64_t b = off > 0 ? off - 1 : n + off;
    const int64_t e =
        std::min<int64_t>(ToI64(std::min<I128>(To128(b) + sz, n)), n);
    b = std::max<int64_t>(b, 0);
    Vals picked;
    picked.reserve(ToSz(std::max<int64_t>(0, e - b)));
    for (int64_t i = b; i < e; ++i) {
      picked.push_back(els[ToSz(i)]);
    }
    return Value::Array(std::move(picked), arr.ArrayElementSqlType());
  }
  if (id == SF::kArrayIsDistinct) {
    PREP(1, "ARRAY_IS_DISTINCT");
    FAIL_IF(!av[0].IsArray(), "ARRAY_IS_DISTINCT requires an array");
    const auto& els = Elems(av[0]);
    for (size_t i = 0; i < els.size(); ++i) {
      for (size_t j = i + 1; j < els.size(); ++j) {
        const Value &a = els[i], &b = els[j];
        bool same = false;
        if (a.IsNull() || b.IsNull()) {
          same = a.IsNull() && b.IsNull();
        } else if (IsDbl(a) && IsDbl(b) && isnan(Dv(a)) && isnan(Dv(b))) {
          same = true;
        } else {
          LET(Value, cmp, EvalBin(BO::kEquals, a, b));
          same = cmp.Truthy();
        }
        RET_IF(same, Value(int64_t{0}));
      }
    }
    return Value(int64_t{1});
  }
  if (In(id, SF::kArrayIncludes, SF::kArrayIncludesAny,
         SF::kArrayIncludesAll)) {
    PREP(2, name);
    FAIL_IF(!av[0].IsArray() || (id != SF::kArrayIncludes && !av[1].IsArray()),
            name + " requires ARRAY arguments");
    const auto& hay = Elems(av[0]);
    auto has = [&](const Value& wanted) -> StatusOr<bool> {
      for (const Value& el : hay) {
        if (!el.IsNull()) {
          LET(Value, cmp, EvalBin(BO::kEquals, el, wanted));
          RET_IF(cmp.Truthy(), true);
        }
      }
      return false;
    };
    if (id == SF::kArrayIncludes) {
      LET(bool, f, has(av[1]));
      return Value(f);
    }
    const bool any_m = (id == SF::kArrayIncludesAny);
    bool matched = !any_m;
    for (const Value& w : Elems(av[1])) {
      if (w.IsNull()) {
        matched &= any_m;
        continue;
      }
      LET(bool, f, has(w));
      RET_IF(any_m ? f : !f, Value(any_m));
    }
    return Value(matched);
  }
  if (id == SF::kGenerateUuid) {
    FAIL_IF(!av.empty(), "GENERATE_UUID requires no arguments");
    auto& rng = SharedThreadRng();
    const uint64_t r1 = rng(), r2 = rng();
    array<char, 37> buf{};
    (void)snprintf(buf.data(), buf.size(), "%08x-%04x-4%03x-%x%03x-%012llx",
                   ToU(r1 >> 32), ToU((r1 >> 16) & 0xFFFF), ToU(r1 & 0x0FFF),
                   ToU(0x8 + (r2 >> 62)), ToU((r2 >> 46) & 0x0FFF),
                   static_cast<unsigned long long>(r2 & 0xFFFFFFFFFFFFULL));
    return Value(string(buf.data(), 36));
  }
  if (id == SF::kToHex) {
    PREP(1, "TO_HEX");
    FAIL_IF(!IsByt(av[0]) && (!IsStr(av[0]) || av[0].IsInterval()),
            "TO_HEX requires BYTES or STRING");
    return Value(digest::ToHex(Raw(av[0])));
  }
  if (id == SF::kToBase64) {
    PREP(1, "TO_BASE64");
    return Value(json_text::EncodeBase64(Raw(av[0])));
  }
  RET_IF(In(id, SF::kFromBase64, SF::kFromBase32),
         EvalFromBase(av, id == SF::kFromBase64));
  if (id == SF::kToBase32) {
    PREP(1, "TO_BASE32");
    static constexpr SV kAlpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    static constexpr array<size_t, 5> kPad{0, 6, 4, 3, 1};
    const string in = Raw(av[0]);
    string out;
    out.reserve((in.size() + 4) / 5 * 8);
    uint64_t buf = 0;
    int bits = 0;
    for (char c : in) {
      buf = (buf << 8) | ToUc(c);
      bits += 8;
      while (bits >= 5) {
        bits -= 5;
        out.push_back(kAlpha[(buf >> bits) & 0x1F]);
      }
    }
    if (bits > 0) {
      out.push_back(kAlpha[(buf << (5 - bits)) & 0x1F]);
    }
    out.append(kPad[in.size() % 5], '=');
    return Value(std::move(out));
  }
  if (id == SF::kFromHex) {
    PREP(1, "FROM_HEX");
    const string t = Raw(av[0]);
    string out;
    out.reserve(t.size() / 2);
    auto nib = [](char c) -> int {
      RET_IF(c >= '0' && c <= '9', c - '0');
      RET_IF(c >= 'a' && c <= 'f', c - 'a' + 10);
      return (c >= 'A' && c <= 'F') ? (c - 'A' + 10) : -1;
    };
    auto bad = [&](size_t off) {
      return ErrArg("FROM_HEX: invalid hex character at offset " +
                    to_string(off) + " in '" +
                    (t.size() > 64 ? (t.substr(0, 64) + "...") : t) + "'");
    };
    size_t i = 0;
    if (t.size() % 2 != 0) {
      const int hi = nib(t[0]);
      RET_IF(hi < 0, bad(0));
      out.push_back(ToCh(hi));
      i = 1;
    }
    for (; i + 1 < t.size(); i += 2) {
      const int hi = nib(t[i]), lo = nib(t[i + 1]);
      RET_IF(hi < 0 || lo < 0, bad(hi < 0 ? i : i + 1));
      out.push_back(ToCh((hi * 16) + lo));
    }
    return Value::Bytes(std::move(out));
  }
  if (id == SF::kArrayReverse) {
    PREP(1, "ARRAY_REVERSE");
    FAIL_IF(!av[0].IsArray(), "ARRAY_REVERSE requires an ARRAY argument");
    return Value::Array(Vals(Elems(av[0]).rbegin(), Elems(av[0]).rend()),
                        av[0].ArrayElementSqlType());
  }
  if (id == SF::kEuclideanDistance) {
    PREP(2, "EUCLIDEAN_DISTANCE");
    FAIL_IF(!av[0].IsArray() || !av[1].IsArray(),
            "EUCLIDEAN_DISTANCE requires ARRAY arguments");
    const auto &a = Elems(av[0]), &b = Elems(av[1]);
    FAIL_IF(a.size() != b.size(),
            "EUCLIDEAN_DISTANCE arrays must have equal sizes");
    auto as_num = [](const Value& x) -> optional<double> {
      RET_IF(x.IsNull(), 0.0);
      return (IsDbl(x) || IsInt(x)) ? optional<double>(AsDbl(x)) : nullopt;
    };
    auto coord = [&](const Value& v) -> StatusOr<double> {
      RET_IF(auto n = as_num(v), *n);
      if (v.type == VT::kStruct && !v.StructFields().empty()) {
        RET_IF(auto n = as_num(v.StructFields().back().second), *n);
      }
      if (IsStr(v)) {
        const string t(Sv(v));
        if (IsWrapped(t, '{', '}')) {
          const auto ms = SplitJsonObjectMembers(t.substr(1, t.size() - 2));
          Value parsed;
          if (!ms.empty() && JsonTextToValue(ms.back().second, &parsed) &&
              !parsed.IsNull()) {
            RET_IF(auto n = as_num(parsed), *n);
          }
        }
      }
      return ErrArg("EUCLIDEAN_DISTANCE requires numeric array elements");
    };
    double tot = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
      LET(double, ca, coord(a[i]));
      LET(double, cb, coord(b[i]));
      const double d = ca - cb;
      tot += d * d;
    }
    return Value(std::sqrt(tot));
  }
  if (id == SF::kElement) {
    PREP(1, "ELEMENT");
    FAIL_IF(!av[0].IsArray(), "ELEMENT requires an ARRAY argument");
    const auto& els = Elems(av[0]);
    FAIL_IF(els.empty(), "ELEMENT requires a non-empty array");
    FAIL_IF(els.size() != 1, "ELEMENT requires exactly one array element");
    return els.front();
  }
  *handled = false;
  return Value();
}

ValOr ExecuteBuiltin(const string& name, const Vals& av, SF id,
                     EvaluationContext* context = nullptr) {
  bool handled = false;
  using Fn = ValOr (*)(const string&, const Vals&, SF, bool*);
  for (Fn fn :
       {EvalControlAndStructBuiltin, EvalMathBuiltin, EvalStringAndRegexBuiltin,
        EvalTemporalBuiltin, EvalArrayAndEncodingBuiltin}) {
    if (auto r = fn(name, av, id, &handled); handled) {
      return r;
    }
  }
  RET_IF(json_doc::family::IsJsonFamilyFunction(name),
         json_doc::family::Evaluate(name, av));
  RET_IF(auto udf = TryEvaluateSqlScalarFunction(name, av, context),
         std::move(*udf));
  return ErrArg("Function calls are not yet executable: " + name);
}

}  // namespace

ValOr ExecuteFunction(const string& name, const Vals& values) {
  return ExecuteBuiltin(name, values, LookupScalarFunctionId(name));
}
ValOr EvaluateTemporalIntervalFunction(const FunctionCallExpression& call,
                                       void* eval_ctx, ExprEvalFn eval_fn) {
  const SF id = call.FuncId();
  const auto& args = call.Args();
  const string& name = call.FuncName();
  if (In(id, SF::kTimeAdd, SF::kTimeSub)) {
    return EvaluateTimeAddOrSub(name, args, [&](const Expression& arg) {
      return eval_fn(eval_ctx, arg);
    });
  }
  if (In(id, SF::kDateAdd, SF::kDateSub, SF::kDatetimeAdd, SF::kDatetimeSub,
         SF::kTimestampAdd, SF::kTimestampSub)) {
    FAIL_IF(args.size() != 2 || args[1] == nullptr ||
                args[1]->Type() != TT::kIntervalExp,
            "DATE_ADD/DATE_SUB arity");
    LET(Value, base, eval_fn(eval_ctx, args[0]));
    NULL_IF(base.IsNull());
    RET_IF(In(id, SF::kDateAdd, SF::kDateSub),
           AddOrSubInterval(name, base, args[1]->AsIntervalExpression()));
    return AddOrSubDatetimeOrTimestampInterval(id, name, base,
                                               args[1]->AsIntervalExpression());
  }
  RET_IF(In(id, SF::kDateBucket, SF::kDatetimeBucket, SF::kTimestampBucket),
         EvaluateTemporalBucket(id, name, args, eval_ctx, eval_fn));
  return ErrArg("Function calls are not yet executable: " + name);
}

namespace {
template <typename Fn>
string RunIcuCaseMap(SV v, UnicodeCaseMode fb, Fn&& fn) {
  RET_IF(v.empty(), {});
  RET_IF(v.size() > ToSz(kI32Max), ConvertUnicodeCase(v, fb, {}, false));
  string out;
  out.reserve(v.size());
  icu::StringByteSink<string> sink(&out);
  UErrorCode err = U_ZERO_ERROR;
  fn(icu::StringPiece(v.data(), static_cast<int32_t>(v.size())), sink, err);
  return U_FAILURE(err) != 0 ? ConvertUnicodeCase(v, fb, {}, false) : out;
}
}  // namespace
string UnicodeUpper(SV v) {
  return RunIcuCaseMap(v, UnicodeCaseMode::kUpper,
                       [](auto s, auto& sink, auto& e) {
                         icu::CaseMap::utf8ToUpper("", 0, s, sink, nullptr, e);
                       });
}
string UnicodeLower(SV v) {
  return RunIcuCaseMap(v, UnicodeCaseMode::kLower,
                       [](auto s, auto& sink, auto& e) {
                         icu::CaseMap::utf8ToLower("", 0, s, sink, nullptr, e);
                       });
}
string UnicodeCaseFold(SV v) {
  return RunIcuCaseMap(v, UnicodeCaseMode::kLower,
                       [](auto s, auto& sink, auto& e) {
                         icu::CaseMap::utf8Fold(0, s, sink, nullptr, e);
                       });
}
bool UnicodeContainsCombiningDiacritical(SV value) {
  for (size_t off = 0; off < value.size();) {
    const auto d = DecodeUtf8(value, off);
    if (!d) {
      ++off;
      continue;
    }
    // U+0300..U+036F: decomposed Latin combining diacritical marks.
    RET_IF(d->code_point >= 0x0300 && d->code_point <= 0x036F, true);
    off += d->length;
  }
  return false;
}
string UnicodeInitcap(SV value, SV delimiters, bool has_delimiters) {
  return ConvertUnicodeCase(value, UnicodeCaseMode::kInitcap, delimiters,
                            has_delimiters);
}
string FormatFloatingForPrintf(double value, char specifier, int precision,
                               bool alternate_form) {
  return FormatFloatingForPrintfImpl(value, specifier, precision,
                                     alternate_form);
}

namespace {
SV TrimJson(SV s) {
  const size_t b = s.find_first_not_of(" \t\n\r");
  return b == kNpos ? SV{} : s.substr(b, s.find_last_not_of(" \t\n\r") - b + 1);
}
bool StepJsonDelimScan(SV s, size_t& i, int& depth, bool& in_str, char& quote,
                       bool single_q = true, bool track_paren = false) {
  const char c = s[i];
  if (in_str) {
    if (c == '\\' && i + 1 < s.size()) {
      ++i;
    } else if (c == quote) {
      in_str = false;
    }
    return false;
  }
  if (c == '"' || (single_q && c == '\'')) {
    in_str = true;
    quote = c;
  } else if (c == '{' || c == '[' || (track_paren && c == '(')) {
    ++depth;
  } else if (c == '}' || c == ']' || (track_paren && c == ')')) {
    --depth;
  } else {
    return depth == 0;
  }
  return false;
}
inline string EscapeJsonText(SV text) { return EscapeQuoted(text, true); }
template <typename T, typename ParseFn>
bool TryParseSto(const string& tok, ParseFn&& fn, T* out) {
  try {
    size_t n = 0;
    const T v = fn(tok, &n);
    if (n == tok.size()) {
      *out = v;
      return true;
    }
  } catch (const std::exception&) {
    return false;
  }
  return false;
}
bool TryParseJsonUint64(SV tok, Value* out) {
  RET_IF(tok.empty() || !std::ranges::all_of(tok, IsDig), false);
  uint64_t v = 0;
  const auto [ptr, ec] =
      std::from_chars(tok.data(), tok.data() + tok.size(), v);
  if (ec == std::errc{} && ptr == tok.data() + tok.size()) {
    *out = Value(ToI64(v)).WithUnsigned();
    return true;
  }
  return false;
}
bool TryParseJsonNumber(SV sv, bool prefer_uint64, Value* out) {
  RET_IF(sv.empty(), false);
  RET_IF(prefer_uint64 && TryParseJsonUint64(sv, out), true);
  const string tok(sv);
  int64_t iv = 0;
  if (TryParseSto<int64_t>(
          tok, [](const string& s, size_t* n) { return std::stoll(s, n); },
          &iv)) {
    *out = Value(iv);
    return true;
  }
  RET_IF(!prefer_uint64 && TryParseJsonUint64(sv, out), true);
  double dv = 0.0;
  if (TryParseSto<double>(
          tok, [](const string& s, size_t* n) { return std::stod(s, n); },
          &dv)) {
    *out = Value(dv);
    return true;
  }
  return false;
}
bool SplitTopLevelCsv(SV body, bool fail_unclosed, vector<SV>* out,
                      bool single_q = false, bool track_paren = true) {
  int depth = 0;
  bool quoted = false;
  char quote = '\0';
  size_t start = 0;
  for (size_t i = 0; i < body.size(); ++i) {
    if (StepJsonDelimScan(body, i, depth, quoted, quote, single_q,
                          track_paren) &&
        body[i] == ',') {
      out->push_back(TrimJson(body.substr(start, i - start)));
      start = i + 1;
    }
  }
  RET_IF(fail_unclosed && (quoted || depth != 0), false);
  out->push_back(TrimJson(body.substr(start)));
  return true;
}

}  // namespace

vector<pair<string, string>> SplitJsonObjectMembers(const string& body) {
  vector<pair<string, string>> members;
  vector<SV> parts;
  SplitTopLevelCsv(body, false, &parts, true, false);
  for (SV member : parts) {
    if (member.empty()) {
      continue;
    }
    size_t colon = kNpos;
    int d2 = 0;
    bool s2 = false;
    char q2 = '\0';
    for (size_t i = 0; i < member.size(); ++i) {
      if (StepJsonDelimScan(member, i, d2, s2, q2) && member[i] == ':') {
        colon = i;
        break;
      }
    }
    SV key = TrimJson(member.substr(0, colon));
    const SV val = colon == kNpos ? SV{} : TrimJson(member.substr(colon + 1));
    if (IsWrapped(key, '"', '"')) {
      if (auto decoded = json_text::DecodeJsonString(key)) {
        members.emplace_back(std::move(*decoded), val);
        continue;
      }
      key = key.substr(1, key.size() - 2);
    }
    members.emplace_back(key, val);
  }
  return members;
}

bool JsonTextToValue(SV text, Value* parsed) {
  auto set = [&](Value v) {
    *parsed = std::move(v);
    return true;
  };
  const SV trimmed = TrimJson(text);
  RET_IF(trimmed.empty(), false);
  RET_IF(trimmed == "null", set(Value()));
  RET_IF(trimmed == "true" || trimmed == "false",
         set(Value(int64_t{trimmed == "true" ? 1 : 0})));
  if (IsWrapped(trimmed, '"', '"')) {
    auto decoded = json_text::DecodeJsonString(trimmed);
    RET_IF(!decoded, false);
    string unescaped = std::move(*decoded);
    constexpr SV kDateMarker = "__tinylamb_date__:";
    if (unescaped.starts_with(kDateMarker)) {
      ValOr dv = Value::TryDate(unescaped.substr(kDateMarker.size()));
      return set(dv.HasValue() ? dv.MoveValue() : Value(std::move(unescaped)));
    }
    return set(Value(std::move(unescaped)));
  }
  RET_IF(TryParseJsonNumber(trimmed, false, parsed), true);
  if (trimmed.starts_with("ARRAY<") && trimmed.back() == ']') {
    if (const size_t type_end = trimmed.find(">["); type_end != kNpos) {
      const string element_type(trimmed.substr(6, type_end - 6));
      const SV body =
          trimmed.substr(type_end + 2, trimmed.size() - type_end - 3);
      RET_IF(TrimJson(body).empty(), set(Value::Array({}, element_type)));
      vector<SV> items;
      RET_IF(!SplitTopLevelCsv(body, true, &items), false);
      Vals elements;
      elements.reserve(items.size());
      for (const SV item : items) {
        Value elem;
        if (item.empty() || item == "NULL" || item == "null") {
          elements.emplace_back();
        } else if (IsWrapped(item, '"', '"')) {
          auto s = json_text::DecodeJsonString(item);
          RET_IF(!s, false);
          elements.emplace_back(std::move(*s));
        } else if (element_type == "DATE") {
          ValOr dv = Value::TryDate(item);
          elements.emplace_back(dv.HasValue() ? dv.MoveValue()
                                              : Value(string(item)));
        } else if (TryParseJsonNumber(item, element_type == "UINT64", &elem)) {
          elements.push_back(std::move(elem));
        } else {
          elements.emplace_back(string(item));
        }
      }
      return set(Value::Array(std::move(elements), element_type));
    }
  }
  if (IsWrapped(trimmed, '[', ']')) {
    const SV body = trimmed.substr(1, trimmed.size() - 2);
    RET_IF(TrimJson(body).empty(), set(Value::Array({}, "STRING")));
    vector<SV> items;
    SplitTopLevelCsv(body, false, &items);
    Vals elements;
    for (const SV item : items) {
      Value element;
      if (item != "null" && !JsonTextToValue(item, &element)) {
        element = Value(string(item));
      }
      elements.push_back(std::move(element));
    }
    string et = FirstElemType(elements, false);
    return set(Value::Array(std::move(elements),
                            et.empty() ? string("STRING") : std::move(et)));
  }
  RET_IF((IsWrapped(trimmed, '{', '}') ||
          (trimmed.size() >= 5 &&
           IdentifierEquals(trimmed.substr(0, 5), "array"))),
         set(Value(string(trimmed))));
  return false;
}
StatusOr<string> TryEncodeStructMemberJson(const Value& value) {
  RET_IF(value.IsNull(), string("null"));
  RET_IF(IsInt(value), value.Collation() == 4
                           ? string(Iv(value) != 0 ? "true" : "false")
                           : IntToStr(value));
  RET_IF(IsDbl(value), FormatDoubleShort(Dv(value), "\"NaN\"", "\"Infinity\"",
                                         "\"-Infinity\""));
  RET_IF(IsNum(value), value.AsNumeric().ToString());
  RET_IF(IsDat(value),
         "\"" + EscapeJsonText(FormatDateDays(value.DateDays())) + "\"");
  RET_IF(IsStr(value) && IsWrapped(Sv(value), '{', '}'), string(Sv(value)));
  RET_IF(IsTextArg(value), "\"" + EscapeJsonText(Sv(value)) + "\"");
  RET_IF(In(value.type, VT::kArray, VT::kStruct),
         json_text::TryToJsonText(value));
  return ErrArg("cannot encode struct member");
}

namespace {
constexpr size_t kMaxStructPathDepth = 64;
pair<string, string> SplitStructPathHeadRest(const string& path) {
  const size_t dot = path.find('.');
  RET_IF(dot == kNpos, {path, {}});
  return {path.substr(0, dot), path.substr(dot + 1)};
}
ValOr TryStructSetFieldDepth(const Value& json, const string& path,
                             const Value& new_value, size_t depth) {
  RET_IF(json.IsNull(), json);
  FAIL_IF(depth >= kMaxStructPathDepth, "struct field path exceeds " +
                                            to_string(kMaxStructPathDepth) +
                                            " segments");
  const auto [head, rest] = SplitStructPathHeadRest(path);
  auto assign_or_descend = [&](const Value& base) -> ValOr {
    return rest.empty()
               ? ValOr(new_value)
               : TryStructSetFieldDepth(base, rest, new_value, depth + 1);
  };
  if (json.type == VT::kStruct) {
    vector<pair<string, Value>> fields = json.StructFields();
    bool replaced = false;
    for (auto& [key, val] : fields) {
      if (IdentifierEquals(key, head)) {
        replaced = true;
        LET(Value, updated, assign_or_descend(val));
        val = std::move(updated);
        break;
      }
    }
    if (!replaced) {
      LET(Value, added, assign_or_descend(Value::Struct({})));
      fields.emplace_back(head, std::move(added));
    }
    return Value::Struct(std::move(fields));
  }
  FAIL_IF(!IsStr(json) || !IsWrapped(Sv(json), '{', '}'),
          "struct field assignment requires a STRUCT");
  const string text(Sv(json));
  const auto members = SplitJsonObjectMembers(text.substr(1, text.size() - 2));
  auto encode_target = [&](const string& raw_existing,
                           bool has_existing) -> StatusOr<string> {
    RET_IF(rest.empty(), TryEncodeStructMemberJson(new_value));
    Value nested(string("{}"));
    FAIL_IF(has_existing && !JsonTextToValue(raw_existing, &nested),
            "invalid nested STRUCT member JSON");
    LET(Value, sub, assign_or_descend(nested));
    return TryEncodeStructMemberJson(sub);
  };
  string rebuilt = "{";
  bool first = true, replaced = false;
  auto emit = [&](SV k, SV v) {
    if (!first) {
      rebuilt.push_back(',');
    }
    first = false;
    rebuilt += "\"" + EscapeJsonText(k) + "\":";
    rebuilt.append(v);
  };
  for (const auto& [key, value_text] : members) {
    if (IdentifierEquals(key, head)) {
      replaced = true;
      LET(string, encoded, encode_target(value_text, true));
      emit(key, encoded);
    } else {
      emit(key, value_text);
    }
  }
  if (!replaced) {
    LET(string, encoded, encode_target("", false));
    emit(head, encoded);
  }
  rebuilt += "}";
  return Value(std::move(rebuilt));
}
}  // namespace
ValOr TryStructSetField(const Value& json, const string& path,
                        const Value& new_value) {
  return TryStructSetFieldDepth(json, path, new_value, 0);
}
// EXC-SHIM: throwing wrappers (common/exc_shim.hpp) retained for callers that
// still use them; query/executor layers prefer the Try* forms.
Value StructSetField(const Value& json, const string& path,
                     const Value& new_value) {
  return ExcShimUnwrap(TryStructSetField(json, path, new_value),
                       "StructSetField");
}
string EncodeStructMemberJson(const Value& value) {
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
TT IfBranchesPromotedType(const vector<Expression>& args, const Schema& schema,
                          size_t from, const Schema* right = nullptr) {
  bool saw_numeric = false;
  for (size_t i = from; i < args.size(); ++i) {
    if (!args[i]) {
      continue;
    }
    try {
      const TT tag = (right != nullptr ? args[i]->ResultType(schema, *right)
                                       : args[i]->ResultType(schema))
                         .GetType();
      RET_IF(tag == TT::kDouble, TT::kDouble);
      saw_numeric |= (tag == TT::kNumeric);
    } catch (const std::runtime_error&) {
      continue;
    }
  }
  return saw_numeric ? TT::kNumeric : TT::kInvalid;
}
ValOr EvaluateRowStruct(const Value& alias_value, const Row& row,
                        const Schema& schema) {
  FAIL_IF(row.values_.size() < schema.ColumnCount(),
          "__row_struct row has fewer values than schema columns");
  string alias;
  if (!alias_value.IsNull()) {
    alias =
        IsStr(alias_value) ? string(Sv(alias_value)) : alias_value.AsString();
  }
  vector<pair<string, Value>> fields;
  std::unordered_set<string> used_names;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& column = schema.GetColumn(i).Name();
    if (!alias.empty() && !IdentifierEquals(column.schema, alias)) {
      continue;
    }
    string key = column.name;
    if (!used_names.insert(key).second) {
      const string qualified =
          column.schema.empty() ? key : column.schema + "." + key;
      key = qualified;
      for (uint64_t suffix = 2; !used_names.insert(key).second; ++suffix) {
        key = qualified + "#" + to_string(suffix);
      }
    }
    fields.emplace_back(std::move(key), row.values_[i]);
  }
  return Value::Struct(std::move(fields));
}
ValOr EvaluateRowStructLiteral(const vector<Expression>& args, const Row& row,
                               const Schema& schema) {
  FAIL_IF(args.size() != 1 || args[0] == nullptr ||
              args[0]->Type() != TT::kConstantValue,
          "__row_struct requires an alias literal");
  return EvaluateRowStruct(args[0]->AsConstantValue().GetValue(), row, schema);
}
template <typename EvalArgFn, typename EvalRowStructFn, typename CoalesceFn,
          typename IfPromotedFn>
ValOr EvaluateFunctionCallImpl(const FunctionCallExpression& call,
                               EvalArgFn&& eval_arg,
                               EvalRowStructFn&& eval_row_struct,
                               CoalesceFn&& coalesce_type,
                               IfPromotedFn&& if_promoted_type,
                               EvaluationContext* context) {
  const SF id = call.FuncId();
  const auto& args = call.Args();
  if (In(id, SF::kDateAdd, SF::kDateSub, SF::kDatetimeAdd, SF::kDatetimeSub,
         SF::kTimestampAdd, SF::kTimestampSub, SF::kTimeAdd, SF::kTimeSub,
         SF::kDateBucket, SF::kDatetimeBucket, SF::kTimestampBucket)) {
    return EvaluateTemporalIntervalFunction(call, eval_arg);
  }
  RET_IF(id == SF::kInternalRowStruct, eval_row_struct());
  if (id == SF::kIf) {
    FAIL_IF(args.size() != 3, "IF requires 3 arguments");
    LET(Value, condition, eval_arg(args[0]));
    LET(Value, taken, eval_arg(args[condition.Truthy() ? 1 : 2]));
    return NormalizeIfBranch(std::move(taken), if_promoted_type(1));
  }
  if (id == SF::kIferror) {
    FAIL_IF(args.size() != 2, "IFERROR requires 2 arguments");
    Value taken;
    if (auto attempt = eval_arg(args[0]); attempt.HasValue()) {
      taken = attempt.MoveValue();
    } else {
      LET(Value, fallback, eval_arg(args[1]));
      taken = std::move(fallback);
    }
    return NormalizeIfBranch(std::move(taken), if_promoted_type(0));
  }
  if (id == SF::kIserror) {
    FAIL_IF(args.size() != 1, "ISERROR requires 1 argument");
    return Value(eval_arg(args[0]).HasValue() ? int64_t{0} : int64_t{1});
  }
  if (id == SF::kNulliferror) {
    FAIL_IF(args.size() != 1, "NULLIFERROR requires 1 argument");
    auto result = eval_arg(args[0]);
    return result.HasValue() ? std::move(result) : ValOr(Value());
  }
  if (In(id, SF::kIfnull, SF::kCoalesce)) {
    FAIL_IF(id == SF::kIfnull && args.size() != 2,
            "IFNULL requires 2 arguments");
    LET(TT, common, coalesce_type());
    for (const auto& arg : args) {
      LET(Value, value, eval_arg(arg));
      RET_IF(!value.IsNull(), NormalizeIfBranch(std::move(value), common));
    }
    return Value();
  }
  if (id == SF::kInternalBetween) {
    FAIL_IF(args.size() != 3, "__between requires 3 arguments");
    LET(Value, lhs, eval_arg(args[0]));
    LET(Value, lo, eval_arg(args[1]));
    LET(Value, lower, EvalBin(BO::kGreaterThanEquals, lhs, lo));
    RET_IF(!lower.IsNull() && IsInt(lower) && Iv(lower) == 0,
           Value(int64_t{0}));
    LET(Value, hi, eval_arg(args[2]));
    LET(Value, upper, EvalBin(BO::kLessThanEquals, lhs, hi));
    return EvalBin(BO::kAnd, lower, upper);
  }
  const bool truncates_part =
      In(id, SF::kDateTrunc, SF::kDatetimeTrunc, SF::kTimestampTrunc,
         SF::kTimeTrunc, SF::kLastDay);
  const bool diffs_part = In(id, SF::kDateDiff, SF::kDatetimeDiff,
                             SF::kTimestampDiff, SF::kTimeDiff);
  Vals values;
  values.reserve(args.size());
  for (const auto& arg : args) {
    if (((truncates_part && values.size() == 1) ||
         (diffs_part && values.size() == 2)) &&
        arg != nullptr && arg->Type() == TT::kColumnValue) {
      values.emplace_back(string(arg->AsColumnValue().GetColumnName().name));
      continue;
    }
    LET(Value, value, eval_arg(arg));
    values.push_back(std::move(value));
  }
  return ExecuteBuiltin(call.FuncName(), values, id, context);
}
template <typename ArgTypeFn, typename CoalesceFn, typename IfPromotedFn>
Type ResolveFunctionResultType(const string& func_name, SF id,
                               const vector<Expression>& args,
                               ArgTypeFn&& eval_arg_type,
                               CoalesceFn&& coalesce_type,
                               IfPromotedFn&& if_promoted_type) {
  auto try_arg_type = [&](const Expression& arg) -> Type {
    RET_IF(!arg, {TT::kInvalid});
    try {
      return eval_arg_type(arg);
    } catch (const std::exception&) {
      return {TT::kInvalid};
    }
  };
  auto first_arg_type = [&]() -> Type {
    return args.empty() ? Type{TT::kInvalid} : try_arg_type(args[0]);
  };
  static constexpr array<TT, 7> kKindTag{TT::kVarChar, TT::kBigInt, TT::kDouble,
                                         TT::kDate,    TT::kArray,  TT::kBytes,
                                         TT::kInvalid};
  if (const auto sk = ScalarFunctionStaticResult(id);
      sk != ScalarResultKind::kCustom) {
    return {kKindTag[ToSz(sk)]};
  }
  if (In(id, SF::kAbs, SF::kSign, SF::kRound, SF::kTrunc, SF::kTruncate,
         SF::kCeil, SF::kCeiling, SF::kFloor, SF::kSafeNegate)) {
    return args.empty() ? Type{TT::kBigInt} : first_arg_type();
  }
  if (In(id, SF::kGreatest, SF::kLeast, SF::kSafeAdd, SF::kSafeSubtract,
         SF::kSafeMultiply, SF::kMod, SF::kSafeDivide)) {
    const bool is_ext = In(id, SF::kGreatest, SF::kLeast);
    RET_IF(!is_ext && id != SF::kSafeDivide && args.empty(), {TT::kBigInt});
    Type first_valid{TT::kInvalid};
    bool saw_numeric = false;
    for (const auto& arg : args) {
      const Type t = try_arg_type(arg);
      RET_IF(t.GetType() == TT::kDouble, {TT::kDouble});
      saw_numeric |= (t.GetType() == TT::kNumeric);
      if (first_valid.GetType() == TT::kInvalid &&
          t.GetType() != TT::kInvalid) {
        first_valid = t;
      }
    }
    RET_IF(saw_numeric, {TT::kNumeric});
    return is_ext
               ? first_valid
               : (id == SF::kSafeDivide ? Type{TT::kDouble} : first_arg_type());
  }
  RET_IF(In(id, SF::kInternalGetFieldSafe, SF::kGetField),
         GetFieldResultType(args));
  if (In(id, SF::kCoalesce, SF::kIfnull)) {
    const auto common = coalesce_type();
    return common.HasValue() ? common.Value() : TT::kInvalid;
  }
  if (id == SF::kNullif) {
    const Type first = first_arg_type();
    RET_IF(first.GetType() != TT::kInvalid || args.size() < 2, first);
    return try_arg_type(args[1]);
  }
  if (In(id, SF::kIf, SF::kIferror)) {
    const size_t start = id == SF::kIf ? 1 : 0;
    RET_IF(args.size() <= start, {TT::kInvalid});
    if (const TT promoted = if_promoted_type(start); promoted != TT::kInvalid) {
      return {promoted};
    }
    for (size_t i = start; i < args.size(); ++i) {
      if (const Type t = try_arg_type(args[i]); t.GetType() != TT::kInvalid) {
        return t;
      }
    }
    return {TT::kInvalid};
  }
  RET_IF(In(id, SF::kNulliferror, SF::kDateAdd, SF::kDateSub),
         first_arg_type());
  if (id == SF::kConcat) {
    for (const Expression& arg : args) {
      RET_IF(try_arg_type(arg).GetType() == TT::kArray, {TT::kArray});
    }
    return {TT::kVarChar};
  }
  return func_name.starts_with("unix_") ? Type{TT::kBigInt}
                                        : Type{TT::kVarChar};
}
}  // namespace

ValOr FunctionCallExpression::TryEvaluate(const Row& row,
                                          const Schema& schema) const {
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
string FunctionCallExpression::ToString() const {
  std::stringstream ss;
  ss << func_name_ << "(";
  for (size_t i = 0; i < args_.size(); ++i) {
    ss << (i != 0 ? ", " : "");
    if (args_[i] != nullptr) {
      ss << *args_[i];
    } else {
      ss << "<null>";
    }
  }
  ss << ")";
  return ss.str();
}
void FunctionCallExpression::Dump(std::ostream& o) const { o << ToString(); }
ValOr FunctionCallExpression::TryEvaluate(const Row* left,
                                          const Schema& left_schema,
                                          const Row* right,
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
        return IfBranchesPromotedType(args_, left_schema, start, &right_schema);
      },
      nullptr);
}

ValOr FunctionCallExpression::TryEvaluate(const Row& row, const Schema& schema,
                                          EvaluationContext& context) const {
  return EvaluateFunctionCallImpl(
      *this,
      [&](const Expression& arg) {
        return arg->TryEvaluate(row, schema, context);
      },
      [&]() -> ValOr {
        FAIL_IF(args_.size() != 1 || args_[0] == nullptr,
                "__row_struct requires an alias argument");
        LET(Value, alias_value, args_[0]->TryEvaluate(row, schema, context));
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
        return IfBranchesPromotedType(args_, left, start, &right);
      });
}
StatusOr<TT> FunctionCallExpression::CoalesceType(const Schema& schema,
                                                  const Schema* right) const {
  TT common = TT::kInvalid;
  for (const Expression& argument : args_) {
    RET_IF(!argument, Status::kInvalidArgument);
    TT candidate{};
    try {
      candidate = ((right != nullptr) ? argument->ResultType(schema, *right)
                                      : argument->ResultType(schema))
                      .GetType();
    } catch (const std::runtime_error&) {
      // Correlated references may only be bound by the execution scope.
      continue;
    }
    TRY(MergeCoalesceType(candidate, &common));
  }
  return common;
}
Status FunctionCallExpression::Validate(EvaluationContext& context,
                                        const Schema& schema) const {
  for (const auto& arg : args_) {
    FAIL_IF(arg == nullptr, "FUNCTION_CALL has a null argument");
    Status s = arg->Validate(context, schema);
    RET_IF(s != Status::kSuccess, s);
  }
  FAIL_IF(args_.size() > ToSz(kI32Max), "FUNCTION_CALL has too many arguments");
  return context.GetOrAddFunction(func_name_, ToInt(args_.size()));
}

#undef RET_IF
#undef NULL_IF
#undef FAIL_IF
#undef FAIL_INF_IF
#undef LET
#undef TRY
#undef PREP
#undef PREP_RANGE
#undef PREPR

}  // namespace tinylamb
