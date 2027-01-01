/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/function_call_expression.hpp"

#include "common/exception_status.hpp"
#include "common/platform/process.hpp"
#include "expression/padded_text.hpp"
#include "expression/repeated_text.hpp"
#include "expression/replaced_text.hpp"
#include "expression/reversed_text.hpp"
#include "expression/text_encoding.hpp"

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
#include <span>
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
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/exact_sum.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/json_text.hpp"
#include "expression/partial_sum_avg_header.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {

namespace {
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
inline Status ReqArg(bool ok, SV lbl, SV what) {
  return ok ? Status::kSuccess
            : ErrArg(string(lbl) + " requires " + string(what));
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
    return {s};
  }
  for (size_t st = 0;;) {
    const size_t pos = s.find(delim, st);
    if (pos == kNpos) {
      parts.push_back(s.substr(st));
      return parts;
    }
    parts.push_back(s.substr(st, pos - st));
    st = pos + delim.size();
  }
}
inline StatusOr<IntervalValue> ParseOptInterval(const Value& v) {
  RET_IF(v.type == VT::kInterval, v.AsInterval());
  const string t = Raw(v);
  return t.empty() ? StatusOr<IntervalValue>{IntervalValue{}}
                   : IntervalValue::TryParse(t);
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
inline bool IsTs(const Value& v) noexcept { return v.type == VT::kTimestamp; }
inline bool IsDt(const Value& v) noexcept { return v.type == VT::kDatetime; }
inline bool IsTm(const Value& v) noexcept { return v.type == VT::kTime; }
inline bool IsIv(const Value& v) noexcept { return v.type == VT::kInterval; }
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
// Thread-local 64-entry LRU cache of compiled std::regex objects.
class ThreadLocalRegexCache {
 public:
  StatusOr<const regex*> GetOrCompile(SV pat, bool bmode,
                                      optional<regex>* uncached) {
    auto compile = [&] {
      return bmode ? CompileCheckedRegex(string(pat))
                   : CompileCheckedUtf8Regex(string(pat));
    };
    if (pat.size() > 4096) {
      LET(regex, r, compile());
      uncached->emplace(std::move(r));
      return &(**uncached);
    }
    const Key k{.pat = pat, .bmode = bmode};
    if (auto it = idx_.find(k); it != idx_.end()) {
      if (it->second != lru_.begin()) {
        lru_.splice(lru_.begin(), lru_, it->second);
      }
      return &it->second->re;
    }
    LET(regex, r, compile());
    if (lru_.size() >= 64) {
      idx_.erase(Key{.pat = lru_.back().pat, .bmode = lru_.back().bmode});
      lru_.pop_back();
    }
    lru_.push_front({string(pat), bmode, std::move(r)});
    auto it = lru_.begin();
    idx_.emplace(Key{.pat = it->pat, .bmode = it->bmode}, it);
    return &it->re;
  }

 private:
  struct Entry {
    string pat;
    bool bmode{false};
    regex re;
  };
  struct Key {
    SV pat;
    bool bmode{false};
    bool operator==(const Key&) const noexcept = default;
  };
  struct KeyHash {
    size_t operator()(const Key& k) const noexcept {
      return std::hash<SV>{}(k.pat) ^ (ToSz(k.bmode) * 0x9e3779b97f4a7c15ULL);
    }
  };
  std::list<Entry> lru_;
  std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> idx_;
};
StatusOr<const regex*> GetCachedRegex(SV pat, bool bmode,
                                      optional<regex>* uncached) {
  thread_local ThreadLocalRegexCache cache;
  return cache.GetOrCompile(pat, bmode, uncached);
}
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
    const auto t0 = args[0]->Type();
    RET_IF(
        t0 == TT::kFunctionCallExp &&
            args[0]->AsFunctionCallExpression().FuncName() == "__struct_json__",
        {TT::kVarChar});
    if (t0 == TT::kConstantValue) {
      const Value& base = args[0]->AsConstantValue().GetValue();
      RET_IF(IsStr(base) && !Sv(base).empty() && Sv(base).front() == '{',
             {TT::kVarChar});
    }
  }
  if (args.size() > 1 && args[1] && args[1]->Type() == TT::kConstantValue) {
    const Value& f = args[1]->AsConstantValue().GetValue();
    if (IsStr(f) && !In(Sv(f), "id", "value", "date", "where")) {
      if (const auto s = FindUniqueProtoField(Sv(f))) {
        RET_IF(s->repeated, {TT::kArray});
        RET_IF(!s->is_message && !s->is_enum &&
                   In(SV(s->type_name), "int32", "int64", "uint32", "uint64",
                      "bool"),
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
bool ValidateCivilDateTime(const CT& ct, int max_y = 9999) {
  RET_IF(ct.year < 1 || ct.year > max_y || ct.month < 1 || ct.month > 12 ||
             ct.day < 1 || ct.day > 31 || ct.hour < 0 || ct.hour > 23 ||
             ct.minute < 0 || ct.minute > 59 || ct.second < 0 ||
             ct.second > 60 || ct.ns < 0 || ct.ns > 999999999,
         false);
  return Ymd{chrono::year{ct.year}, chrono::month{ToU(ct.month)},
             chrono::day{ToU(ct.day)}}
      .ok();
}
bool NormLeapSec(CT* ct, int max_y = 9999) {
  RET_IF(!ValidateCivilDateTime(*ct, max_y), false);
  if (ct->second == 60) {
    ct->second = 0;
    if (++ct->minute == 60) {
      ct->minute = 0;
      if (++ct->hour >= 24) {
        const int extra = ct->hour / 24;
        ct->hour %= 24;
        SetCivilDate(ct, CivilSd(*ct) + chrono::days{extra});
        RET_IF(ct->year < 1 || ct->year > max_y, false);
      }
    }
  }
  return true;
}
bool ParseSubsec(SV s, size_t* pos, bool cap9, int64_t* out_ns) {
  RET_IF(*pos >= s.size() || s[*pos] != '.', true);
  size_t i = *pos + 1, dig = 0;
  int64_t ns = 0;
  while (i < s.size() && IsDig(s[i])) {
    if (dig++ < 9) {
      ns = (ns * 10) + (s[i] - '0');
    }
    ++i;
  }
  RET_IF(dig == 0 || (cap9 && dig > 9), false);
  for (; dig < 9; ++dig) {
    ns *= 10;
  }
  *out_ns = ns;
  *pos = i;
  return true;
}
bool ParseCivilTime(SV s, CT* ct) {
  RET_IF(s.empty() || s.find('\0') != kNpos, false);
  const string input(s);
  const char* cs = input.c_str();
  int Y = 0, M = 0, D = 0, h = 0, m = 0, sec = 0, end_pos = 0;
  bool matched = false, has_t = false;
  // Width-9 caps avoid C11 sscanf overflow UB; reset fields before shorter
  // forms so partial matches don't leak.
#define SCAN_DT(exp, fmt, ...)                                \
  ([&]() {                                                    \
    Y = 1970;                                                 \
    M = D = 1;                                                \
    h = m = sec = 0;                                          \
    int n = 0;                                                \
    if (sscanf(cs, fmt, __VA_ARGS__, &n) == (exp) && n > 0) { \
      end_pos = n;                                            \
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
    has_t = matched = true;
  } else if (SCAN_DT(3, "%9d-%9d-%9d%n", &Y, &M, &D)) {
    matched = true;
  }
  // NOLINTEND(cert-err34-c)
#undef SCAN_DT
  RET_IF(!matched, false);
  *ct = CT(Y, M, D, h, m, sec);
  auto p = ToSz(end_pos);
  RET_IF(has_t && !ParseSubsec(s, &p, true, &ct->ns), false);
  auto skip_ws = [&] {
    while (p < s.size() && In(s[p], ' ', '\t', '\r', '\n')) {
      ++p;
    }
  };
  skip_ws();
  if (has_t && p < s.size()) {
    auto pair2 = [&](int lim) {
      RET_IF(p + 2 > s.size() || !IsDig(s[p]) || !IsDig(s[p + 1]), false);
      int v = ((s[p] - '0') * 10) + (s[p + 1] - '0');
      p += 2;
      return v <= lim;
    };
    const SV rem = s.substr(p);
    if (In(rem[0], 'Z', 'z')) {
      ++p;
      const SV zr = s.substr(p);
      p += (zr.starts_with("+00:00") || zr.starts_with("-00:00"))
               ? 6
               : ((zr == "+00" || zr == "-00") ? 3 : 0);
    } else if (rem.size() >= 3 &&
               In(rem.substr(0, 3), "UTC", "utc", "GMT", "gmt")) {
      p += 3;
    } else if (In(rem[0], '+', '-') && rem.size() >= 3 && IsDig(rem[1]) &&
               IsDig(rem[2])) {
      ++p;
      RET_IF(!pair2(23), false);
      if (p < s.size() && s[p] == ':') {
        ++p;
        RET_IF(!pair2(59), false);
        if (p < s.size() && s[p] == ':') {
          ++p;
          RET_IF(!pair2(59), false);
        }
      } else if (p + 2 <= s.size() && IsDig(s[p]) && IsDig(s[p + 1])) {
        RET_IF(!pair2(59), false);
      }
    }
    skip_ws();
  }
  return p == s.size() && NormLeapSec(ct, 9999);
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
  kNanosecond,
  kIsoYear,
  kIsoWeek,
};
using TU = TemporalUnit;
TU ParseUnit(SV unit) noexcept {
  static constexpr array<SV, 13> kUnits = {
      "year",       "quarter", "month",  "week",        "day",
      "hour",       "minute",  "second", "millisecond", "microsecond",
      "nanosecond", "isoyear", "isoweek"};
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
       kSecNs, 1'000'000LL, 1'000LL, 1LL, 0, 604800LL * kSecNs});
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
  RET_IF(div <= 0, false);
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
bool HasExplicitZone(const Value& v) {
  return IsTs(v) || (IsStr(v) && !ZoneSuffix(Sv(v)).empty());
}
ValOr CivilToTimestampVal(const CT& ct) {
  FAIL_IF(ct.year < 1 || ct.year > 9999,
          "TIMESTAMP result is outside the valid year range");
  const int64_t secs = (EpochDays(CivilSd(ct)) * kSecondsPerDay) +
                       (int64_t{ct.hour} * 3600) + (int64_t{ct.minute} * 60) +
                       ct.second;
  return Value::TryTimestamp(secs, ct.ns);
}
ValOr CivilToDatetimeVal(const CT& ct) {
  FAIL_IF(ct.year < 1 || ct.year > 9999,
          "DATETIME result is outside the valid year range");
  const int64_t secs = (EpochDays(CivilSd(ct)) * kSecondsPerDay) +
                       (int64_t{ct.hour} * 3600) + (int64_t{ct.minute} * 60) +
                       ct.second;
  return Value::TryDatetime(secs, ct.ns);
}
ValOr CivilToTimeVal(const CT& ct) {
  const int64_t nanos =
      (((int64_t{ct.hour} * 3600) + (int64_t{ct.minute} * 60) + ct.second) *
       kSecNs) +
      ct.ns;
  return Value::TryTimeFromNanos(nanos);
}
StatusOr<CT> ToCivil(const Value& val) {
  CT ct;
  if (IsDat(val)) {
    const int64_t days = val.DateDays();
    FAIL_IF(BadDate(days), kDateOor);
    SetCivilDate(&ct, MakeSd(days));
    return ct;
  }
  if (IsTs(val) || IsDt(val)) {
    const TimestampValue tv = val.value.timestamp_value;
    FAIL_IF(!tv.IsValid(), IsTs(val) ? "TIMESTAMP value out of range"
                                     : "DATETIME value out of range");
    const int64_t days = FloorDiv<int64_t>(tv.seconds, kSecondsPerDay);
    return CivilFromDaySec(days, tv.seconds - (days * kSecondsPerDay),
                           tv.nanos);
  }
  if (IsTm(val)) {
    const int64_t ns = val.value.int_value;
    FAIL_IF(!IsValidTimeNanos(ns), "TIME value out of range");
    return CivilFromDaySec(0, ns / kSecNs, ns % kSecNs);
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
StatusOr<CT> ZoneToDefVal(const Value& val, CT utc_ct) {
  RET_IF(!HasExplicitZone(val), utc_ct);
  LET(int, default_sec, (TzOff(DefTz(), &utc_ct, true)));
  return ShiftSec(utc_ct, default_sec);
}
bool ParseStrictCivilTimeWithZone(SV s, CT* ct, SV* zone,
                                  bool allow_time_only) {
  s = TrimAsciiWhitespace(s);
  *ct = CT{};
  *zone = {};
  auto num = [&s](int* out, size_t max_d) {
    size_t d = 0;
    int r = 0;
    for (; d < s.size() && d < max_d && IsDig(s[d]); ++d) {
      r = (r * 10) + (s[d] - '0');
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
  RET_IF(!num(&first, 5), false);
  const size_t y_dig = before_y - s.size();
  bool has_clock = !take('-');
  if (!has_clock) {
    RET_IF(y_dig < 4 || y_dig > 5 || s.size() < 5 || s[2] != '-' ||
               !IsDig(s[0]) || !IsDig(s[1]) || !IsDig(s[3]) || !IsDig(s[4]),
           false);
    int mon = 0, day = 0;
    RET_IF(first < 1 || first > ToInt(chrono::year::max()) || !num(&mon, 2) ||
               !take('-') || !num(&day, 2) || mon < 1 || mon > 12 || day < 1 ||
               day > 31,
           false);
    ct->year = first;
    ct->month = mon;
    ct->day = day;
    if (!s.empty()) {
      RET_IF(!take('T') && !take('t') && !take(' '), false);
      s = TrimAsciiWhitespace(s);
      RET_IF(!num(&ct->hour, 2) || !take(':'), false);
      has_clock = true;
    }
  } else {
    RET_IF(!allow_time_only || !take(':'), false);
    ct->hour = first;
  }
  if (has_clock) {
    RET_IF(!num(&ct->minute, 2) || !take(':') || !num(&ct->second, 2), false);
    size_t fpos = 0;
    RET_IF(!ParseSubsec(s, &fpos, false, &ct->ns), false);
    s.remove_prefix(fpos);
    if (!s.empty()) {
      const bool num_off = In(s.front(), '+', '-');
      RET_IF(s != "Z" && s != "z" && !num_off && !IsSp(s.front()), false);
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
    const bool ms = ct.ns % 1000000 == 0, us = !ms && ct.ns % 1000 == 0;
    snprintf(
        p, rem, ms ? ".%03ld" : (us ? ".%06ld" : ".%09ld"),
        static_cast<long>(ms ? ct.ns / 1000000 : (us ? ct.ns / 1000 : ct.ns)));
  }
  // NOLINTEND(cert-err33-c)
  return string{buf.data()};
}
ValOr AddOrSubTimeNs(SV fn, const Value& base, I128 delta_ns) {
  LET(CT, ct, (ToCivil(base)));
  const I128 base_ns =
      (I128{(ct.hour * 3600LL) + (ct.minute * 60LL) + ct.second} * kSecNs) +
      ct.ns;
  I128 w = (base_ns + (fn == "time_sub" ? -delta_ns : delta_ns)) % kDayNanos;
  const auto ns = ToI64(w < 0 ? w + kDayNanos : w);
  return Value::TryTimeFromNanos(ns);
}
template <typename EvalFn>
ValOr EvaluateTimeAddOrSub(SV fn, const vector<Expression>& args,
                           EvalFn&& eval_arg) {
  FAIL_IF(args.size() != 2 || !args[0] || !args[1],
          "TIME_ADD/TIME_SUB requires TIME and INTERVAL");
  auto scale_ns = [&](SV unit) -> StatusOr<I128> {
    const TU u = ParseUnit(unit);
    RET_IF(u >= TU::kHour && u <= TU::kMicrosecond, I128{UnitNs(u)});
    return ErrArg(string(fn) + " unsupported interval part: " + string(unit));
  };
  if (args[1]->Type() == TT::kIntervalExp) {
    const auto& iv = args[1]->AsIntervalExpression();
    LET(I128, sc, scale_ns(AsciiToLower(iv.Unit())));
    LET(Value, base, eval_arg(args[0]));
    RET_IF(base.IsNull(), Value());
    const I128 d = !iv.RawAmount().empty() ? I128{iv.GetIntervalValue().nanos}
                                           : I128{iv.Amount()} * sc;
    return AddOrSubTimeNs(fn, base, d);
  }
  if (args[1]->Type() == TT::kFunctionCallExp &&
      args[1]->AsFunctionCallExpression().FuncName() == "make_interval" &&
      args[1]->AsFunctionCallExpression().Args().size() == 2) {
    const auto& mi = args[1]->AsFunctionCallExpression().Args();
    LET(Value, base, eval_arg(args[0]));
    LET(Value, amt, eval_arg(mi[0]));
    LET(Value, uval, eval_arg(mi[1]));
    FAIL_IF(uval.IsNull(), "TIME_ADD/TIME_SUB requires interval part");
    LET(I128, sc, scale_ns(AsciiToLower(IsStr(uval) ? SV(Sv(uval)) : SV{})));
    NULL_IF(base.IsNull() || amt.IsNull());
    FAIL_IF(!IsInt(amt) || (amt.IsUnsigned() && Iv(amt) < 0),
            "TIME_ADD/TIME_SUB interval amount must be INT64");
    return AddOrSubTimeNs(fn, base, I128{Iv(amt)} * sc);
  }
  return ErrArg("TIME_ADD/TIME_SUB requires TIME and INTERVAL");
}
string FormatTimeZoneOffset(int off_sec) {
  array<char, 16> buf{};
  const int64_t a = std::abs(int64_t{off_sec});
  const int h = ToInt(a / 3600), m = ToInt((a % 3600) / 60), s = ToInt(a % 60);
  const char sign = off_sec < 0 ? '-' : '+';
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
  string out, epoch_str;
  out.reserve(fmt.size());
  const int64_t mag = std::abs(int64_t{tz_off});
  const char sign = tz_off < 0 ? '-' : '+';
  auto fmt_frac = [&](int w, bool trim) -> string {
    array<char, 16> b{};
    (void)snprintf(
        b.data(), b.size(), "%09lld",
        static_cast<long long>(std::clamp<int64_t>(ct.ns, 0, 999999999)));
    string f(b.data(), 9);
    if (trim) {
      while (!f.empty() && f.back() == '0') {
        f.pop_back();
      }
      return f;
    }
    RET_IF(w <= 0, {});
    return w <= 9 ? f.substr(0, ToSz(w)) : f.append(ToSz(w - 9), '0');
  };
  for (size_t i = 0; i < fmt.size(); ++i) {
    if (fmt[i] != '%' || i + 1 >= fmt.size()) {
      out.push_back(fmt[i]);
      continue;
    }
    if (fmt[i + 1] == '%') {
      out += "%%";
      ++i;
      continue;
    }
    char mod = '\0';
    if (const size_t len = MatchEpochOrZoneSpec(fmt, i, 'z', &mod)) {
      array<char, 16> off{};
      (void)snprintf(off.data(), off.size(), "%c%02lld%s%02lld", sign,
                     static_cast<long long>(mag / 3600), mod == 'E' ? ":" : "",
                     static_cast<long long>((mag / 60) % 60));
      out += off.data();
      i += len - 1;
      continue;
    }
    if (const size_t len = MatchEpochOrZoneSpec(fmt, i, 's')) {
      out += epoch_str.empty() ? (epoch_str = to_string(epoch_sec)) : epoch_str;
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
                     std::abs(ct.year));
      out += yb.data();
      i += 3;
      continue;
    }
    size_t pos = i + 2;
    const bool star = fmt[pos] == '*';
    int width = -1;
    if (star) {
      ++pos;
    } else if (IsDig(fmt[pos])) {
      for (width = 0; pos < fmt.size() && IsDig(fmt[pos]); ++pos) {
        width = width < 100 ? (width * 10) + (fmt[pos] - '0') : width;
      }
    }
    if (pos < fmt.size() && (star || (width >= 0 && width <= 12)) &&
        In(fmt[pos], 'S', 'f')) {
      const string frac = fmt_frac(width, star);
      if (fmt[pos] == 'S') {
        array<char, 8> sb{};
        (void)snprintf(sb.data(), sb.size(), "%02d", ct.second);
        out += sb.data();
        out += frac.empty() ? "" : ".";
      }
      out += frac;
      i = pos;
      continue;
    }
    return ErrArg("unsupported format specifier: " +
                  fmt.substr(i, std::min(pos + 1, fmt.size()) - i));
  }
  fmt = std::move(out);
  return Status::kSuccess;
}
const char* ParseTimeWithUtcEpoch(const char* input, const char* format,
                                  struct tm* tm, bool* saw_epoch,
                                  int64_t* out_ns = nullptr) {
  if (saw_epoch != nullptr) {
    *saw_epoch = false;
  }
  const SV fmt_sv(format);
  auto is_esub = [&](size_t i) {
    return out_ns != nullptr && i + 3 < fmt_sv.size() && fmt_sv[i] == '%' &&
           fmt_sv[i + 1] == 'E' &&
           (fmt_sv[i + 2] == '*' ||
            (fmt_sv[i + 2] >= '1' && fmt_sv[i + 2] <= '9')) &&
           fmt_sv[i + 3] == 'S';
  };
  bool special = false;
  for (size_t i = 0; i + 1 < fmt_sv.size() && !special; ++i) {
    if (fmt_sv[i] == '%') {
      if (fmt_sv[i + 1] == '%') {
        ++i;
      } else {
        special = MatchEpochOrZoneSpec(fmt_sv, i, 's') > 0 || is_esub(i);
      }
    }
  }
  RET_IF(!special, platform::ParseTime(input, format, tm));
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
    if (fmt_sv[i] == '%' && i + 1 < fmt_sv.size()) {
      if (fmt_sv[i + 1] == '%') {
        piece += "%%";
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
        if (out_ns != nullptr) {
          platform::GmTime(epoch_sec, tm);
          RET_IF(tm->tm_mday == 0, nullptr);
        }
        i += len - 1;
        continue;
      }
      if (is_esub(i)) {
        RET_IF(!flush() || !IsDig(rp[0]), nullptr);
        int sec = *rp++ - '0';
        sec = IsDig(*rp) ? (sec * 10) + (*rp++ - '0') : sec;
        tm->tm_sec = sec;
        size_t fpos = 0;
        RET_IF(!ParseSubsec(SV(rp), &fpos, true, out_ns), nullptr);
        rp += fpos;
        i += 3;
        continue;
      }
    }
    piece.push_back(fmt_sv[i]);
  }
  RET_IF(!flush(), nullptr);
  if (parsed_epoch && out_ns == nullptr) {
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
ValOr AddOrSubDatetimeOrTimestampInterval(SF id, const Value& base,
                                          const IntervalExpression& interval) {
  const bool is_sub = (id == SF::kDatetimeSub || id == SF::kTimestampSub);
  int64_t raw_amt = 0;
  string unit;
  TU uk = TU::kUnknown;
  UnpackIntervalAmountAndUnit(interval, true, &raw_amt, &unit, &uk);
  LET(CT, ct, (ToCivil(base)));
  const bool base_has_tz = HasExplicitZone(base);
  const bool out_is_ts = (id == SF::kTimestampAdd || id == SF::kTimestampSub);
  int tz_off = 0;
  if (base_has_tz) {
    LET(int, off, (TzOff(DefTz(), &ct, true)));
    tz_off = off;
    ct = ShiftSec(ct, int64_t{tz_off});
  }
  const I128 amt = is_sub ? -To128(raw_amt) : raw_amt;
  if (uk >= TU::kYear && uk <= TU::kMonth) {
    const I128 tm_tot =
        ((To128(ct.year) * 12) + (ct.month - 1)) + (amt * MonthScale(uk));
    FAIL_INF_IF(tm_tot < 12 || tm_tot >= 120000, kDtOor);
    int ty = ToInt(tm_tot / 12), tm = ToInt((tm_tot % 12) + 1);
    if (tm <= 0) {
      tm += 12;
      --ty;
    }
    ct.year = ty;
    ct.month = tm;
    ct.day = ToInt(std::min(ToU(ct.day), MonthLastDay(ty, tm)));
    FAIL_INF_IF(ct.year < 1 || ct.year > 9999, kDtOor);
    if (out_is_ts) {
      LET(int, back, (TzOff(DefTz(), &ct)));
      const CT utc = ShiftSec(ct, -int64_t{back});
      FAIL_INF_IF(utc.year < 1 || utc.year > 9999, kDtOor);
      return CivilToTimestampVal(utc);
    }
    return CivilToDatetimeVal(ct);
  }
  FAIL_INF_IF(raw_amt == kI64Min && uk != TU::kNanosecond, kDtOor);
  const int64_t u_ns = UnitNs(uk);
  FAIL_IF(u_ns == 0, "unsupported interval unit " + unit);
  const I128 tot_ns = CivilToNs(ct) + (amt * u_ns);
  const I128 td = FloorDiv<I128>(tot_ns, kDayNanos);
  FAIL_INF_IF(td < kMinCivilDays || td > kMaxCivilDays, kDtOor);
  const CT res = NsToCivil(tot_ns);
  FAIL_INF_IF(res.year < 1 || res.year > 9999, kDtOor);
  if (out_is_ts) {
    if (!base_has_tz) {
      LET(int, off, (TzOff(DefTz(), &res)));
      tz_off = off;
    }
    const CT utc = ShiftSec(res, -int64_t{tz_off});
    FAIL_INF_IF(utc.year < 1 || utc.year > 9999, kDtOor);
    return CivilToTimestampVal(utc);
  }
  return CivilToDatetimeVal(res);
}
ValOr EvaluateTemporalBucket(SF id, const string& name,
                             const vector<Expression>& args, void* eval_ctx,
                             ExprEvalFn eval_fn) {
  FAIL_IF(args.size() < 2 || args.size() > 3, name + " takes 2 or 3 arguments");
  LET(Value, d, eval_fn(eval_ctx, args[0]));
  NULL_IF(d.IsNull());
  LET(CT, d_ct, (ToCivil(d)));
  const bool d_tz = HasExplicitZone(d);
  bool is_ts =
           (id == SF::kTimestampBucket || (id != SF::kDatetimeBucket && d_tz)),
       has_orig = false, orig_tz = false;
  CT orig_ct;
  if (args.size() == 3) {
    LET(Value, orig, eval_fn(eval_ctx, args[2]));
    NULL_IF(orig.IsNull());
    LET(CT, oct, (ToCivil(orig)));
    orig_ct = oct;
    orig_tz = HasExplicitZone(orig);
    if (id != SF::kDatetimeBucket) {
      is_ts |= orig_tz;
    }
    has_orig = true;
  }
  FAIL_IF(!args[1] || args[1]->Type() != TT::kIntervalExp,
          name + " requires an INTERVAL width");
  const auto& iv = args[1]->AsIntervalExpression();
  int64_t amount = 0;
  string unit;
  TU uk = TU::kUnknown;
  UnpackIntervalAmountAndUnit(iv, false, &amount, &unit, &uk);
  FAIL_IF(amount == 0, name + ": interval must not be zero");
  auto fmt_b = [&](const CT& r) -> ValOr {
    RET_IF(IsDat(d) && id == SF::kDateBucket,
           Value::DateFromDays(EpochDays(CivilSd(r))));
    return is_ts ? CivilToTimestampVal(r) : CivilToDatetimeVal(r);
  };
  if (uk >= TU::kYear && uk <= TU::kMonth) {
    int64_t step_m = 0;
    FAIL_IF(__builtin_mul_overflow(amount, MonthScale(uk), &step_m),
            name + ": interval width out of range");
    const int64_t om = (ToI64(orig_ct.year) * 12) + orig_ct.month - 1;
    const int64_t dm = (ToI64(d_ct.year) * 12) + d_ct.month - 1 - om;
    const auto tot_m = om + (To128(FloorDiv<int64_t>(dm, step_m)) * step_m);
    FAIL_IF(tot_m < 12 || tot_m >= To128(120000),
            name + ": bucket start out of range");
    orig_ct.year = ToInt(tot_m) / 12;
    orig_ct.month = (ToInt(tot_m) % 12) + 1;
    return fmt_b(orig_ct);
  }
  int64_t step_ns = 0;
  if (uk == TU::kSecond && iv.RawAmount().find('.') != kNpos) {
    LET(double, sec_amt, ParseDoubleStrict(iv.RawAmount()));
    const double r = std::round(sec_amt * 1e9);
    FAIL_IF(!isfinite(r) || r < -0x1p63 || r >= 0x1p63,
            name + ": interval width out of range");
    step_ns = ToI64(r);
  } else if (const int64_t u_ns = UnitNs(uk); u_ns > 0) {
    FAIL_IF(__builtin_mul_overflow(amount, u_ns, &step_ns),
            name + ": interval width out of range");
    if (!has_orig && (uk == TU::kWeek || (uk == TU::kDay && amount % 7 == 0))) {
      orig_ct.year = 1970;
      orig_ct.month = 1;
      orig_ct.day = 4;  // Sunday
    }
  } else {
    return ErrArg("unsupported interval unit in " + name + ": " + unit);
  }
  FAIL_IF(step_ns == 0, name + ": interval must not be zero");
  auto to_utc_ns = [&](CT& ct, bool adj) -> StatusOr<I128> {
    I128 ns = CivilToNs(ct);
    if (adj) {
      LET(int, tz_sec, (TzOff(DefTz(), &ct)));
      ns -= To128(tz_sec) * kSecNs;
    }
    return ns;
  };
  LET(I128, d_ns, to_utc_ns(d_ct, is_ts && !d_tz));
  LET(I128, o_ns, to_utc_ns(orig_ct, is_ts && (!has_orig || !orig_tz)));
  return fmt_b(
      NsToCivil(o_ns + (FloorDiv<I128>(d_ns - o_ns, step_ns) * step_ns)));
}
string InferArraySqlElementType(const Value& v) {
  RET_IF(IsInt(v), v.IsUnsigned() ? "UINT64" : "INT64");
  RET_IF(v.IsArray(), "ARRAY<" + v.ArrayElementSqlType() + ">");
  RET_IF(IsDbl(v), "DOUBLE");
  RET_IF(IsNum(v), "NUMERIC");
  RET_IF(IsStr(v), "STRING");
  RET_IF(IsByt(v), "BYTES");
  RET_IF(IsDat(v), "DATE");
  RET_IF(IsTs(v), "TIMESTAMP");
  RET_IF(IsDt(v), "DATETIME");
  RET_IF(IsTm(v), "TIME");
  RET_IF(IsIv(v), "INTERVAL");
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
  auto skip_ws = [&] {
    while (i < text.size() && IsSp(text[i])) {
      ++i;
    }
  };
  auto skip_q = [&](size_t p) {
    for (++p; p < text.size() && text[p] != '"'; ++p) {
      p += (text[p] == '\\' && p + 1 < text.size()) ? 1 : 0;
    }
    return std::min(text.size(), p + 1);
  };
  for (skip_ws(); i < text.size(); skip_ws()) {
    if (text[i] == '#') {
      i = std::min(text.size(), text.find('\n', i));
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
      size_t j = i + 1;
      for (; j < text.size() && nest > 0; ++j) {
        if (text[j] == '"') {
          j = skip_q(j) - 1;
        } else {
          nest += text[j] == '{' ? 1 : (text[j] == '}' ? -1 : 0);
        }
      }
      const size_t end_b = nest == 0 ? j - 1 : j;
      const SV body = TrimAsciiWhitespace(
          text.substr(i + 1, end_b > i ? end_b - i - 1 : 0));
      i = j;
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
      i = skip_q(i);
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
  string et = FirstElemType(matches, false);
  *out = Value::Array(std::move(matches), et.empty() ? "INT64" : std::move(et));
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
enum class UnicodeCaseMode { kUpper, kLower, kInitcap, kFold };
void ConvertUnicodeCase(SV value, UnicodeCaseMode mode, SV delimiters,
                        bool has_delimiters, icu::ByteSink& sink) {
  const auto delim_cps =
      has_delimiters ? CodePointsOf(delimiters) : vector<uint32_t>{};
  string result;

  bool new_word = true;
  for (size_t off = 0; off < value.size();) {
    const auto d = DecodeUtf8(value, off);
    if (!d) {
      sink.Append(value.data() + off++, 1);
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
    sink.Append(result.data(), static_cast<int32_t>(result.size()));
    result.clear();
    off += d->length;
  }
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
  RET_IF(In(spec, 'd', 'i', 'u'), (spec == 'u' || is_u)
                                      ? IntegerToString(ToU64(iv))
                                      : IntegerToString(iv));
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
  const size_t b = ZeroPadStart(item);
  if (item.empty() || item.size() - b <= 3) {
    return;
  }
  const size_t digits = item.size() - b;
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
    FAIL_IF(piece.size() > kMaxBytes - res.size(),
            "FORMAT output exceeds maximum allowed size");
    res.append(piece);
    return Status::kSuccess;
  };
  auto next_dyn = [&](const char* kind, bool allow_neg,
                      int64_t* out) -> Status {
    FAIL_IF(ai >= av.size(), "FORMAT: not enough arguments for format string");
    const Value& v = av[ai++];
    if (v.IsNull()) {
      saw_null = true;
      *out = allow_neg ? 0 : -1;
      return Status::kSuccess;
    }
    if (!IsInt(v)) {
      return ErrArg(string("FORMAT: dynamic ") + kind + " must be an integer");
    }
    if (v.IsUnsigned()) {
      FAIL_IF(Uv(v) > ToU64(kMaxW),
              string("FORMAT: ") + kind + " exceeds maximum allowed size");
      *out = static_cast<int64_t>(Uv(v));
      return Status::kSuccess;
    }
    const int64_t iv = Iv(v);
    FAIL_IF((allow_neg && iv < -kMaxW) || iv > kMaxW,
            string("FORMAT: ") + kind + " exceeds maximum allowed size");
    *out = (!allow_neg && iv < 0) ? -1 : iv;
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
    unsigned fmask = 0;
    for (size_t fp = 0;
         i < fmt.size() && (fp = SV("-+ #0'").find(fmt[i])) != kNpos; ++i) {
      fmask |= 1U << fp;
    }
    auto scan_wp = [&](const char* kind, bool neg, int64_t* out,
                       bool rst) -> Status {
      if (i < fmt.size() && fmt[i] == '*') {
        TRY(next_dyn(kind, neg, out));
        ++i;
        FAIL_IF(i < fmt.size() && IsDig(fmt[i]),
                string("FORMAT: unexpected digit after '*' in ") + kind);
        return Status::kSuccess;
      }
      if (rst) {
        *out = 0;
      }
      while (i < fmt.size() && IsDig(fmt[i])) {
        const int64_t digit = fmt[i++] - '0';
        FAIL_IF(*out > (kMaxW - digit) / 10,
                string("FORMAT: ") + kind + " exceeds maximum allowed size");
        *out = (*out * 10) + digit;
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
    const bool int_sp = SV("diuxXo").find(spec) != kNpos,
               flt_sp = SV("fFeEgG").find(spec) != kNpos,
               txt_sp = In(spec, 't', 'T', 's');
    FAIL_IF(!txt_sp && !int_sp && !flt_sp,
            "FORMAT: unsupported format specifier");
    const bool hash_f = (fmask & 8U) != 0;
    string item;
    bool int_zero = false;
    if (arg.IsNull()) {
      saw_null = true;
    } else if (spec == 'T' || spec == 't') {
      item = FormatTValue(arg, spec == 'T');
    } else if (spec == 's') {
      item = Raw(arg);
    } else if (int_sp) {
      LET(string, formatted, FormatIntSpec(spec, hash_f, arg, &int_zero));
      item = std::move(formatted);
    } else if (IsNumeric(arg)) {
      item = FormatFloatingForPrintf(AsDbl(arg), spec, ToInt(prec), hash_f);
    } else {
      return ErrArg("FORMAT: invalid argument type for float specifier");
    }
    if (prec >= 0 && txt_sp) {
      item = TruncateUtf8CodePoints(item, ToSz(prec));
    }
    if (prec >= 0 && int_sp && item != "NULL") {
      if (prec == 0 && int_zero && (!hash_f || In(spec, 'd', 'i', 'u'))) {
        item.clear();
      } else if (const size_t pb = ZeroPadStart(item);
                 std::cmp_less(item.size() - pb, prec)) {
        item.insert(pb, ToSz(prec) - (item.size() - pb), '0');
      }
    }
    if (item != "NULL" && !saw_null) {
      if ((fmask & 32U) != 0 && int_sp) {
        ApplyIntGrouping(item);
      }
      if ((fmask & 6U) != 0 && (In(spec, 'd', 'i', 'u') || flt_sp) &&
          (item.empty() || !In(item[0], '-', '+'))) {
        item.insert(item.begin(), (fmask & 2U) != 0 ? '+' : ' ');
      }
    }
    const uint64_t abs_width =
        width < 0 ? (uint64_t{0} - static_cast<uint64_t>(width))
                  : static_cast<uint64_t>(width);
    const size_t fw = ToSz(abs_width), fc = CountCodePointsNoAlloc(item);
    if (fc < fw) {
      const size_t pad = fw - fc;
      if ((fmask & 1U) != 0 || width < 0) {
        item.append(pad, ' ');
      } else {
        const bool pz = (fmask & 16U) != 0 && ((int_sp && prec < 0) || flt_sp);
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
  RET_IF(target == TT::kDouble, PromoteBranchToDouble(std::move(value)));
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
auto RunRegexChecked(SV pat, Fn&& fn) -> decltype(fn()) {
  try {
    return fn();
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory evaluating regular expression");
  } catch (...) {
    return ErrArg("invalid regular expression: " + string(pat));
  }
}
template <typename T = Value, typename Fn>
StatusOr<T> WithCachedRegex(SV pat, bool bmode, Fn&& fn) {
  return RunRegexChecked(pat, [&]() -> StatusOr<T> {
    optional<regex> uncached;
    LET(const regex*, re, GetCachedRegex(pat, bmode, &uncached));
    return fn(*re);
  });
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
SV Utf8Substr(SV s, size_t start_cp, size_t count_cp) {
  RET_IF(count_cp == 0, {});
  const auto byte_start = Utf8ByteOff(s, start_cp);
  RET_IF(!byte_start.has_value() || *byte_start >= s.size(), {});
  const SV tail = s.substr(*byte_start);
  RET_IF(count_cp >= tail.size(), tail);
  const auto byte_len = Utf8ByteOff(tail, count_cp);
  return tail.substr(0, byte_len.value_or(tail.size()));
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
ValOr EvalUnaryDouble(std::span<const Value> av, SV label, Fn&& compute) {
  FAIL_IF(av.size() != 1, string(label) + " requires 1 argument");
  NULL_IF(av[0].IsNull());
  LET(double, v, ToDblChk(av[0], label));
  return compute(v);
}
ValOr ApplyRoundOrTrunc(std::span<const Value> av, const string& label,
                        bool truncate) {
  FAIL_IF(av.empty() || av.size() > 2, label + " requires 1 or 2 arguments");
  NULL_IF(av[0].IsNull() || (av.size() == 2 && av[1].IsNull()));
  int64_t digits = 0;
  if (av.size() == 2) {
    FAIL_IF(!IsInt(av[1]), label + " digits must be an integer");
    digits =
        av[1].IsUnsigned() ? SaturatingUnsignedToInt64(Uv(av[1])) : Iv(av[1]);
  }
  if (IsInt(av[0])) {
    if (!av[0].IsUnsigned()) {
      int64_t out = 0;
      FAIL_INF_IF(!TryRoundSignedInt64(Iv(av[0]), digits, truncate, &out),
                  "integer overflow in " + label);
      return Value(out);
    }
    RET_IF(digits >= 0, av[0]);
    const uint64_t trunc_digits =
        digits == kI64Min ? ToU64(kI64Max) : uint64_t{0} - ToU64(digits);
    uint64_t scale = 1;
    for (uint64_t i = 0; i < trunc_digits; ++i) {
      if (scale > kU64Max / 10) {
        return Value(int64_t{0}).WithUnsigned();
      }
      scale *= 10;
    }
    const auto v = Uv(av[0]);
    uint64_t q = v / scale;
    q += (!truncate && (v % scale) >= (scale / 2)) ? 1 : 0;
    uint64_t res = 0;
    FAIL_INF_IF(!truncate && __builtin_mul_overflow(q, scale, &res),
                "integer overflow in " + label);
    return Value(ToI64(truncate ? q * scale : res)).WithUnsigned();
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
int64_t ClampI128(I128 q) noexcept {
  return ToI64(std::clamp(q, To128(kI64Min), To128(kI64Max)));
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
template <size_t N>
Status ParseBoundedInts(const Vals& av, const array<int, N>& lo,
                        const array<int, N>& hi, const char* msg,
                        const char* sub_msg, array<int, N>* out,
                        int64_t* out_ns) {
  for (size_t i = 0; i < N; ++i) {
    LET(int64_t, v, ArgI64Strict(av[i]));
    FAIL_IF(v < lo[i] || v > hi[i], msg);
    (*out)[i] = ToInt(v);
  }
  if (av.size() == N + 1) {
    LET(int64_t, sub, ArgI64Strict(av[N]));
    FAIL_IF(sub < 0 || sub >= kSecNs, sub_msg);
    *out_ns = sub;
  }
  return Status::kSuccess;
}
int64_t SysDaysFromTm(const struct tm& t) {
  return SysDaysCount(t.tm_year + 1900, t.tm_mon + 1, t.tm_mday);
}
ValOr EvaluateExtractInterval(SF id, const Value& val) {
  IntervalValue iv;
  if (IsIv(val)) {
    iv = val.AsInterval();
  } else {
    FAIL_IF(!IsStr(val), "EXTRACT from INTERVAL requires INTERVAL");
    LET(IntervalValue, parsed, IntervalValue::TryParse(Sv(val)));
    iv = parsed;
  }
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
Status CheckArity(std::span<const Value> av, size_t exact, SV label) {
  RET_IF(av.size() == exact, Status::kSuccess);
  return ErrArg(string(label) + " requires " + to_string(exact) +
                (exact == 1 ? " argument" : " arguments"));
}
Status CheckArityMsg(std::span<const Value> av, size_t min_n, size_t max_n,
                     SV msg) {
  return (av.size() < min_n || av.size() > max_n) ? ErrArg(string(msg))
                                                  : Status::kSuccess;
}
Status CheckArityRange(std::span<const Value> av, size_t lo, size_t hi,
                       SV lbl) {
  RET_IF(lo == hi, CheckArity(av, lo, lbl));
  RET_IF(av.size() >= lo && av.size() <= hi, Status::kSuccess);
  return ErrArg(string(lbl) + " requires " + to_string(lo) +
                (hi == lo + 1 ? " or " : " to ") + to_string(hi) +
                " arguments");
}
bool HasNull(std::span<const Value> av) {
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
    if (safe && !MustAbortEvaluation(err)) return Value{};
    return err;
  };
  TRY(CheckArity(av, 2, name));
  FAIL_IF(av[1].IsNull() || !IsInt(av[1]),
          name + " requires integer dimension");
  const uint64_t udim = Uv(av[1]);
  FAIL_IF(IsNegInt(av[1]) || udim < 1 ||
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
    const auto& els = Elems(val);
    RET_IF(els.size() != dim, mismatch(els.size()));
    vector<float> flts;
    flts.reserve(dim);
    for (const Value& el : els) {
      RET_IF(el.IsNull(), fail(ErrArg("VECTOR elements cannot be NULL")));
      RET_IF(!IsInt(el) && !IsDbl(el),
             fail(ErrArg("VECTOR array elements must be numeric")));
      RET_IF(IsDbl(el) && !isfinite(Dv(el)),
             fail(ErrArg("VECTOR elements must be finite")));
      const auto f = static_cast<float>(AsDbl(el));
      RET_IF(!isfinite(f), fail(ErrInf("VECTOR element overflows float32")));
      flts.push_back(f);
    }
    string payload;
    return enc(EncodeVectorPayload(flts, &payload), payload);
  }
  if (IsStr(val)) {
    string payload;
    return enc(ParseVectorText(Sv(val), dim, &payload), payload);
  }
  return fail(ErrArg("cannot cast value to VECTOR"));
}
ValOr EvalGreatestOrLeast(const string& name, std::span<const Value> av,
                          bool find_max) {
  FAIL_IF(av.empty(), name + " requires at least 1 argument");
  NULL_IF(HasNull(av));
  bool has_dbl = false, has_num = false;
  for (const auto& v : av) {
    RET_IF(IsDbl(v) && isnan(Dv(v)), Value(kNan));
    has_dbl |= IsDbl(v);
    has_num |= IsNum(v);
  }
  const Value* best = av.data();
  for (size_t i = 1; i < av.size(); ++i) {
    bool takes = false;
    if (best->type == VT::kNumeric || IsNum(av[i])) {
      LET(Value, cmp,
          EvalBin(find_max ? BO::kGreaterThan : BO::kLessThan, av[i], *best));
      takes = !cmp.IsNull() && cmp.Truthy();
    } else if (IsInt(*best) && IsInt(av[i])) {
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
  RET_IF(has_dbl && (IsInt(*best) || IsNum(*best)), Value(AsDbl(*best)));
  RET_IF(has_num && IsInt(*best), Value::Numeric(ToN128(*best)));
  return *best;
}
ValOr EvalConcat(const Vals& av) {
  RET_IF(av.empty(), Value(string()));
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
    string et;
    for (const auto& v : av) {
      if (const string cur = AsciiToUpper(v.ArrayElementSqlType());
          !cur.empty()) {
        FAIL_IF(!et.empty() && et != cur,
                "No matching signature for CONCAT/|| with mismatched ARRAY "
                "element types");
        et = cur;
      }
      const auto& els = Elems(v);
      combined.insert(combined.end(), els.begin(), els.end());
    }
    return Value::Array(std::move(combined), std::move(et));
  }
  FAIL_IF(any_bytes && any_non_bytes,
          "No matching signature for CONCAT/|| with BYTES and non-BYTES "
          "arguments");
  NULL_IF(any_null);
  string out;
  for (const auto& v : av) {
    const string s = IsTextArg(v) ? string(Sv(v)) : v.AsString();
    size_t next = 0;
    RET_IF(__builtin_add_overflow(out.size(), s.size(), &next),
           StatusError(StatusCode::kTooBigData, "CONCAT result too large"));
    out.append(s);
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
    } else {
      FAIL_IF(!av[0].IsNull(), "repeated proto field requires an array");
    }
    return av[1];
  }
  if (In(id, SF::kProtoFieldGuard, SF::kProtoEnumGuard)) {
    const size_t exp = id == SF::kProtoFieldGuard ? 3 : 2;
    FAIL_IF(av.size() != exp, name + " argument count mismatch");
    if (!av[0].IsNull()) {
      Row r;
      Schema s;
      TRY(CastExpressionExp(ConstantValueExp(av[0]), Raw(av[1]), false)
              ->TryEvaluate(r, s)
              .GetStatus());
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
               IsWrapped(t, '{', '}') ? t.substr(1, t.size() - 2) : t)) {
        if (Value parsed; JsonTextToValue(m, &parsed)) {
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
      out.append(i != 0 ? sep : "")
          .append(pairs[i].first)
          .append(1, ',')
          .append(pairs[i].second);
    }
    return Value(std::move(out));
  }
  if (id == SF::kInternalStructSet) {
    TRY(CheckArity(av, 3, "__struct_set"));
    return (av[0].IsNull() || av[1].IsNull())
               ? ValOr(Value())
               : TryStructSetField(av[0], Raw(av[1]), av[2]);
  }
  if (id == SF::kGetField || id == SF::kInternalGetFieldSafe) {
    const bool safe = (id == SF::kInternalGetFieldSafe);
    const char* fn_name = safe ? "__get_field_safe" : "get_field";
    TRY(CheckArity(av, 2, fn_name));
    NULL_IF(av[0].IsNull());
    RET_IF(!av[0].IsArray(), GetStructOrJsonField(av[0], Raw(av[1]), safe));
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
      LET(Value, sub, ExecuteFunction(fn_name, {el, av[1]}));
      if (sub.IsNull()) {
        pending.emplace_back(nullopt);
      } else if (sub.IsArray()) {
        nested = true;
        et = et.empty() ? sub.ArrayElementSqlType() : et;
        for (const Value& in : Elems(sub)) {
          if (et.empty() && !in.IsNull()) {
            et = InferArraySqlElementType(in);
          }
          pending.push_back(in);
        }
      } else {
        et = et.empty() ? InferArraySqlElementType(sub) : et;
        pending.push_back(std::move(sub));
      }
    }
    for (auto& it : pending) {
      if (it.has_value() || !nested) {
        flat.push_back(it ? std::move(*it) : Value());
      }
    }
    return Value::Array(std::move(flat), std::move(et));
  }
  if (id == SF::kInternalBetween) {
    TRY(CheckArity(av, 3, "__between"));
    LET(Value, lo, EvalBin(BO::kGreaterThanEquals, av[0], av[1]));
    RET_IF(!lo.IsNull() && IsInt(lo) && Iv(lo) == 0, Value(int64_t{0}));
    LET(Value, hi, EvalBin(BO::kLessThanEquals, av[0], av[2]));
    return EvalBin(BO::kAnd, lo, hi);
  }
  if (id == SF::kInternalLikeEscape) {
    TRY(CheckArity(av, 3, "__like_escape"));
    NULL_IF(av[0].IsNull() || av[1].IsNull() || av[2].IsNull());
    FAIL_IF(!IsStr(av[0]) || !IsStr(av[1]) || !IsStr(av[2]),
            "LIKE ESCAPE requires string operands");
    const SV esc = Sv(av[2]);
    FAIL_IF(esc.empty() || Utf8SequenceLength(static_cast<unsigned char>(
                               esc[0])) != esc.size(),
            "LIKE ESCAPE string must be a single character");
    const SV pat = Sv(av[1]);
    string translated;
    translated.reserve(pat.size());
    for (size_t i = 0; i < pat.size();) {
      const size_t step =
          std::min(Utf8SequenceLength(static_cast<unsigned char>(pat[i])),
                   pat.size() - i);
      const SV ch = pat.substr(i, step);
      if (ch == esc) {
        i += step;
        FAIL_IF(i >= pat.size(), "LIKE pattern ends with escape character");
        const size_t nstep =
            std::min(Utf8SequenceLength(static_cast<unsigned char>(pat[i])),
                     pat.size() - i);
        const SV nch = pat.substr(i, nstep);
        if (nch == "%" || nch == "_" || nch == "\\") {
          translated.push_back('\\');
        }
        translated.append(nch);
        i += nstep;
      } else if (ch == "\\") {
        translated.append("\\\\");
        i += step;
      } else {
        translated.append(ch);
        i += step;
      }
    }
    return EvalBin(
        BO::kLike, av[0],
        Value(std::move(translated)).WithCollation(av[1].Collation()));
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
    FAIL_IF(!spec, "COLLATE unsupported collation spec: " + spec_text);
    return av[0].WithCollation(static_cast<uint8_t>(*spec));
  }
  if (id == SF::kInternalBoolTag) {
    PREP(1, "__bool_tag__");
    return IsInt(av[0]) ? Value(Iv(av[0]) != 0 ? int64_t{1} : int64_t{0})
                              .WithCollation(4)
                        : av[0];
  }
  if (id == SF::kInternalScalePartialSum) {
    PREP(2, "__scale_partial_sum");
    FAIL_IF(!IsByt(av[0]), "__scale_partial_sum requires a BYTES state");
    FAIL_IF(!IsInt(av[1]) || av[1].IsUnsigned(),
            "__scale_partial_sum requires a signed INT64 weight");
    return ScalePartialSumAvgBlob(Sv(av[0]), Iv(av[1]));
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
    vector<string> path;
    for (SV seg : SplitDelimViews(Raw(av[1]), ".")) {
      path.emplace_back(seg);
    }
    const string tname =
        InferProtoTypeName(av[0].IsNull() ? SV() : Raw(av[0]), path);
    FAIL_IF(av[0].IsNull(), "Cannot set field of NULL `" +
                                (tname.empty() ? string("PROTO") : tname) +
                                "`");
    const string payload = Raw(av[0]);
    LET(optional<string>, rew,
        TryProtoTextSetField(payload, path, av[2], tname));
    return Value(rew.value_or(payload));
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
ValOr EvalSafeArith(SV name, std::span<const Value> av, SF id) {
  PREP(2, name);
  FAIL_IF(!IsNumeric(av[0]) || !IsNumeric(av[1]),
          string(name) + " requires numeric arguments");
  N128 nl, nr;
  if (NumPair(av[0], av[1], true, &nl, &nr)) {
    return SafeNum(id == SF::kSafeAdd
                       ? N128::Add(nl, nr)
                       : (id == SF::kSafeSubtract ? N128::Subtract(nl, nr)
                                                  : N128::Multiply(nl, nr)));
  }
  if (IsInt(av[0]) && IsInt(av[1])) {
    if (av[0].IsUnsigned() != av[1].IsUnsigned() &&
        (IsNegInt(av[0]) || IsNegInt(av[1]) ||
         (id == SF::kSafeSubtract && av[1].IsUnsigned()))) {
      auto res = av[0].TryArithmetic(
          av[1],
          id == SF::kSafeAdd
              ? BO::kAdd
              : (id == SF::kSafeSubtract ? BO::kSubtract : BO::kMultiply));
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
// Shared between the general AST evaluator and the fixed-width numeric
// stage. AST arguments may also carry NUMERIC and unsigned values.
ValOr EvalFixedMathTable(SV name, std::span<const Value> av, SF id,
                         bool* found) {
  *found = true;
  if (id == SF::kAbs) {
    PREP(1, "ABS");
    if (IsInt(av[0])) {
      RET_IF(av[0].IsUnsigned(), av[0]);
      FAIL_INF_IF(Iv(av[0]) == kI64Min, "integer overflow in ABS");
      return Value(std::abs(Iv(av[0])));
    }
    RET_IF(IsDbl(av[0]), Value(std::abs(Dv(av[0]))));
    FAIL_IF(!IsNum(av[0]), "ABS requires numeric argument");
    LET(N128, a, av[0].AsNumeric().Abs());
    return Value::Numeric(a);
  }
  if (id == SF::kSign) {
    PREP(1, "SIGN");
    if (IsInt(av[0])) {
      const int64_t v = Iv(av[0]);
      return Value(av[0].IsUnsigned()
                       ? int64_t{v != 0}
                       : int64_t{(v > 0 ? 1 : 0) - (v < 0 ? 1 : 0)});
    }
    if (IsDbl(av[0])) {
      const double v = Dv(av[0]);
      return Value(isnan(v) ? v : ToDbl((v > 0.0 ? 1 : 0) - (v < 0.0 ? 1 : 0)));
    }
    RET_IF(IsNum(av[0]),
           Value::Numeric(N128::FromInt64(av[0].AsNumeric().Sign(), 0)));
    return ErrArg("SIGN requires numeric argument");
  }
  if (In(id, SF::kCeil, SF::kCeiling, SF::kFloor)) {
    const bool fl = id == SF::kFloor;
    const SV lbl = fl ? "FLOOR" : name;
    PREP(1, lbl);
    RET_IF(IsInt(av[0]), av[0]);
    RET_IF(IsDbl(av[0]),
           Value(fl ? std::floor(Dv(av[0])) : std::ceil(Dv(av[0]))));
    FAIL_IF(!IsNum(av[0]), string(lbl) + " requires numeric argument");
    LET(N128, r, fl ? av[0].AsNumeric().Floor() : av[0].AsNumeric().Ceil());
    return Value::Numeric(r);
  }

  if (In(id, SF::kInternalBitAnd, SF::kInternalBitOr, SF::kInternalBitXor,
         SF::kInternalShiftLeft, SF::kInternalShiftRight)) {
    PREP(2, name);
    TRY(ReqArg(IsInt(av[0]) && IsInt(av[1]), name, "integer arguments"));
    const int64_t lhs = Iv(av[0]), rhs = Iv(av[1]);
    auto with_u = [&](int64_t r) {
      return av[0].IsUnsigned() ? Value(r).WithUnsigned() : Value(r);
    };
    RET_IF(id == SF::kInternalBitAnd, with_u(lhs & rhs));
    RET_IF(id == SF::kInternalBitOr, with_u(lhs | rhs));
    RET_IF(id == SF::kInternalBitXor, with_u(lhs ^ rhs));
    FAIL_IF(!av[1].IsUnsigned() && rhs < 0,
            "Bitwise shift by negative offset.");
    const auto sh = ToU64(rhs), ul = ToU64(lhs);
    return with_u(sh >= 64 ? 0
                           : ToI64(id == SF::kInternalShiftLeft ? (ul << sh)
                                                                : (ul >> sh)));
  }
  if (id == SF::kBitCount) {
    PREP(1, "BIT_COUNT");
    TRY(ReqArg(IsInt(av[0]), "BIT_COUNT", "an INT64 argument"));
    return Value(ToI64(std::popcount(Uv(av[0]))));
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
    TRY(ReqArg(IsDbl(av[0]), name, "a FLOAT64 argument"));
    return Value(
        int64_t{id == SF::kIsInf ? isinf(Dv(av[0])) : isnan(Dv(av[0]))});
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
           ErrArg(is_div ? "DIV requires numeric argument"
                         : "unsupported argument type for MOD"));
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
            "unsupported argument type for " + string(name));
    const double l = AsDbl(av[0]), r = AsDbl(av[1]);
    FAIL_IF(l < 0.0 && !isinf(l) && !isnan(r) && std::floor(r) != r,
            "Floating point error in function: POW");
    FAIL_INF_IF(l == 0.0 && r < 0.0, "division by zero in POW");
    return CheckFpOverflow(isinf(l) ? l : r, std::pow(l, r), "POW");
  }
  if (In(id, SF::kLog, SF::kLog10)) {
    FAIL_IF(av.empty() || av.size() > (id == SF::kLog10 ? 1U : 2U),
            string(name) + " argument count mismatch");
    NULL_IF(HasNull(av));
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
    FAIL_IF(base <= 0.0, "LOG base must be positive");
    return Value(std::log(v) / std::log(base));
  }
  if (id == SF::kAtan2) {
    PREP(2, "ATAN2");
    LET(double, y, ToDblChk(av[0], "ATAN2"));
    LET(double, x, ToDblChk(av[1], "ATAN2"));
    return Value(std::atan2(y, x));
  }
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
  struct Entry {
    SF id;
    const char* lbl;
    double (*op)(double);
    bool ovf;
  };
  static constexpr double kDeg = M_PI / 180.0, kRad = 180.0 / M_PI;
  static constexpr array<Entry, 11> kSimple{{
      {.id = SF::kCbrt, .lbl = "CBRT", .op = AccurateCbrt, .ovf = false},
      {.id = SF::kExp, .lbl = "EXP", .op = std::exp, .ovf = true},
      {.id = SF::kCos, .lbl = "COS", .op = std::cos, .ovf = false},
      {.id = SF::kSin, .lbl = "SIN", .op = std::sin, .ovf = false},
      {.id = SF::kTan, .lbl = "TAN", .op = std::tan, .ovf = false},
      {.id = SF::kAtan, .lbl = "ATAN", .op = std::atan, .ovf = false},
      {.id = SF::kRadians,
       .lbl = "RADIANS",
       .op = [](double v) { return v * kDeg; },
       .ovf = false},
      {.id = SF::kDegrees,
       .lbl = "DEGREES",
       .op = [](double v) { return v * kRad; },
       .ovf = false},
      {.id = SF::kCosh, .lbl = "COSH", .op = std::cosh, .ovf = true},
      {.id = SF::kSinh, .lbl = "SINH", .op = std::sinh, .ovf = true},
      {.id = SF::kTanh, .lbl = "TANH", .op = std::tanh, .ovf = false},
  }};
  for (const auto& e : kSimple) {
    RET_IF(e.id == id, EvalUnaryDouble(av, e.lbl, [&](double v) {
             const double r = e.op(v);
             return e.ovf ? CheckFpOverflow(v, r, e.lbl) : ValOr(Value(r));
           }));
  }
  if (!In(id, SF::kSqrt, SF::kLn, SF::kAcos, SF::kAsin, SF::kCsc, SF::kSec,
          SF::kCot, SF::kSech, SF::kCsch, SF::kCoth)) {
    *found = false;
    return Value();
  }
  const SV lbl = id == SF::kSqrt   ? SV("SQRT")
                 : id == SF::kLn   ? SV("LN")
                 : id == SF::kAcos ? SV("ACOS")
                 : id == SF::kAsin ? SV("ASIN")
                                   : SV(name);
  PREP(1, lbl);
  LET(double, v, ToDblChk(av[0], lbl));
  if (id == SF::kSqrt) {
    FAIL_IF(v < 0.0, "SQRT of negative number");
    return Value(std::sqrt(v));
  }
  if (id == SF::kLn) {
    FAIL_IF(v <= 0.0, "LN of non-positive number");
    return Value(std::log(v));
  }
  if (In(id, SF::kAcos, SF::kAsin)) {
    FAIL_IF(v < -1.0 || v > 1.0,
            string(lbl) + " argument out of domain [-1, 1]");
    return Value(id == SF::kAcos ? std::acos(v) : std::asin(v));
  }
  if (In(id, SF::kCsc, SF::kSec, SF::kCot)) {
    const double den = id == SF::kSec ? std::cos(v) : std::sin(v);
    FAIL_INF_IF(den == 0.0, "division by zero");
    return Value((id == SF::kCot ? std::cos(v) : 1.0) / den);
  }
  if (id == SF::kCoth) {
    FAIL_INF_IF(v == 0.0, "division by zero");
    return Value(1.0 / std::tanh(v));
  }
  const double h = id == SF::kSech ? std::cosh(v) : std::sinh(v);
  FAIL_INF_IF(h == 0.0, "division by zero");
  return Value(isinf(h) ? (id == SF::kCsch && std::signbit(v) ? -0.0 : 0.0)
                        : 1.0 / h);
}
ValOr EvalMathBuiltin(const string& name, const Vals& av, SF id,
                      bool* handled) {
  *handled = true;
  bool found = false;
  if (auto result = EvalFixedMathTable(name, av, id, &found); found)
    return result;
  RET_IF(id == SF::kRound, ApplyRoundOrTrunc(av, "ROUND", false));
  RET_IF(In(id, SF::kTrunc, SF::kTruncate), ApplyRoundOrTrunc(av, name, true));
  RET_IF(id == SF::kPi,
         !av.empty() ? ErrArg("PI takes no arguments") : ValOr(Value(M_PI)));
  if (id == SF::kCosineDistance) {
    PREP(2, "COSINE_DISTANCE");
    TRY(ReqArg(av[0].IsVector() && av[1].IsVector(), "COSINE_DISTANCE",
               "VECTOR arguments"));
    LET(double, dist, VectorCosineDistance(Sv(av[0]), Sv(av[1])));
    return Value(dist);
  }
  RET_IF(id == SF::kRand,
         !av.empty() ? ErrArg("RAND requires no arguments")
                     : ValOr(Value(std::uniform_real_distribution<double>(
                           0.0, 1.0)(SharedThreadRng()))));
  if (In(id, SF::kBitCastToInt64, SF::kBitCastToUint64)) {
    PREP(1, name);
    uint64_t bits = 0;
    if (IsInt(av[0])) {
      bits = Uv(av[0]);
    } else if (IsDbl(av[0])) {
      std::memcpy(&bits, &av[0].value.double_value, sizeof(bits));
    } else if (IsTextArg(av[0])) {
      const string bytes = Raw(av[0]);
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
inline Status CheckTextKind(const Value& v, SV lbl, bool byte_only,
                            bool utf8_only) {
  if (byte_only) {
    return ReqArg(IsByt(v), lbl, "a BYTES argument");
  }
  return ReqArg(utf8_only ? IsStr(v) : IsTextArg(v), lbl,
                utf8_only ? "a STRING argument" : "a STRING or BYTES argument");
}
int64_t EvalInstrSearch(SV src, SV tgt, int64_t pos_1, int64_t occ) {
  const size_t t_cps = Utf8Len(tgt);
  RET_IF(t_cps == 0, InstrEmptyTargetPosition(Utf8Len(src), pos_1, occ));
  RET_IF(IsUtf8Cont(tgt.front()), 0);
  const bool fwd = pos_1 > 0;
  size_t prev_cp = 0;
  if (fwd) {
    prev_cp = ToSz(pos_1 - 1);
  } else {
    const size_t s_cps = Utf8Len(src);
    const uint64_t nmag = uint64_t{0} - ToU64(pos_1);
    RET_IF(nmag > s_cps || t_cps > s_cps, 0);
    prev_cp = std::min(s_cps - ToSz(nmag), s_cps - t_cps);
  }
  const auto off = Utf8ByteOff(src, prev_cp);
  RET_IF(!off || *off >= src.size(), 0);
  for (size_t prev_b = *off, sp = prev_b, hits = 0;;) {
    RET_IF(fwd && (sp > src.size() || tgt.size() > src.size() - sp), 0);
    const size_t pos = fwd ? src.find(tgt, sp) : src.rfind(tgt, sp);
    RET_IF(pos == kNpos, 0);
    const size_t mend = pos + tgt.size();
    if (mend == src.size() || !IsUtf8Cont(src[mend])) {
      prev_cp = fwd ? prev_cp + Utf8Len(src.substr(prev_b, pos - prev_b))
                    : prev_cp - Utf8Len(src.substr(pos, prev_b - pos));
      prev_b = pos;
      RET_IF(std::cmp_equal(++hits, occ), ToI64(prev_cp + 1));
    }
    RET_IF(!fwd && pos == 0, 0);
    sp = fwd ? pos + 1 : pos - 1;
  }
}
Status CheckSingleRegexGroup(const regex& re, SV fn_name) {
  FAIL_IF(re.mark_count() > 1,
          string(fn_name) +
              ": regular expression contains more than 1 capturing group");
  return Status::kSuccess;
}
bool RunIcuNorm(const icu::Normalizer2* norm, SV src, string* out) {
  UErrorCode err = U_ZERO_ERROR;
  icu::UnicodeString dst;
  norm->normalize(icu::UnicodeString::fromUTF8(icu::StringPiece(src)), dst,
                  err);
  RET_IF(U_FAILURE(err) != 0, false);
  dst.toUTF8String(*out);
  return true;
}
string NfkcCaseFold(SV input) {
  RET_IF(input.empty(), {});
  UErrorCode err = U_ZERO_ERROR;
  const icu::Normalizer2* norm = icu::Normalizer2::getNFKCCasefoldInstance(err);
  string out;
  RET_IF(U_FAILURE(err) != 0 || !norm || input.size() > ToSz(kI32Max) ||
             !RunIcuNorm(norm, input, &out),
         UnicodeCaseFold(input));
  return out;
}
ValOr EvalArrayToString(const Vals& av) {
  PREPR(2, 3, "ARRAY_TO_STRING");
  TRY(ReqArg(av[0].IsArray(), "ARRAY_TO_STRING", "an array"));
  const string delim = Raw(av[1]);
  const bool has_nt = av.size() == 3;
  const string nt = has_nt ? Raw(av[2]) : "";
  string out;
  out.reserve(Elems(av[0]).size());
  bool first = true;
  for (const Value& el : Elems(av[0])) {
    string buf;
    if (el.IsNull()) {
      if (!has_nt) {
        continue;
      }
      buf = nt;
    } else if (IsDbl(el)) {
      buf = FormatDoubleShort(Dv(el), "nan", "inf", "-inf");
    } else {
      FAIL_IF(el.IsArray(), "ARRAY_TO_STRING cannot format nested arrays");
      FAIL_IF(!IsInt(el) && !IsStr(el) && !IsDat(el) && !IsNum(el) &&
                  !IsTs(el) && !IsDt(el) && !IsTm(el) && !IsIv(el),
              "cannot format array element");
      LET(string, txt,
          IsDat(el) ? TryFormatDateDays(Iv(el)) : StatusOr<string>(Raw(el)));
      buf = std::move(txt);
    }
    out += (first ? "" : delim) + buf;
    first = false;
  }
  return Value(std::move(out));
}
ValOr EvalNormalize(const string& name, const Vals& av, bool casefold) {
  PREPR(1, 2, name);
  TRY(CheckTextKind(av[0], name, false, true));
  string mode = "NFC";
  if (av.size() == 2) {
    FAIL_IF(!IsStr(av[1]), name + " normalization mode must be a STRING");
    mode = AsciiToUpper(Sv(av[1]));
  }
  const SV in = Sv(av[0]);
  FAIL_IF(in.size() > ToSz(kI32Max), name + " input string too large");
  UErrorCode err = U_ZERO_ERROR;
  const bool nfkc_cf = mode == "NFKC" && casefold;
  const icu::Normalizer2* norm =
      mode == "NFC"    ? icu::Normalizer2::getNFCInstance(err)
      : mode == "NFD"  ? icu::Normalizer2::getNFDInstance(err)
      : mode == "NFKD" ? icu::Normalizer2::getNFKDInstance(err)
      : mode == "NFKC"
          ? (casefold ? icu::Normalizer2::getNFKCCasefoldInstance(err)
                      : icu::Normalizer2::getNFKCInstance(err))
          : nullptr;
  FAIL_IF(!norm && !In(SV(mode), "NFC", "NFKC", "NFD", "NFKD"),
          name + " invalid normalization mode: " + mode);
  FAIL_IF(U_FAILURE(err) != 0 || !norm,
          name + " failed to initialize ICU normalizer");
  RET_IF(in.empty(), Value(string()));
  const string folded = (casefold && !nfkc_cf) ? UnicodeCaseFold(in) : "";
  string out;
  FAIL_IF(!RunIcuNorm(norm, (casefold && !nfkc_cf) ? SV(folded) : in, &out),
          name + " ICU normalization failed");
  return Value(std::move(out));
}
ValOr EvalSubstr(const Vals& av, bool byte_fn) {
  const char* lbl = byte_fn ? "BYTE_SUBSTR" : "SUBSTR";
  PREP_RANGE(2, 3, string(lbl) + " requires two or three arguments");
  FAIL_IF(!(byte_fn ? IsByt(av[0]) : IsTextArg(av[0])) || !IsInt(av[1]) ||
              (av.size() == 3 && !IsInt(av[2])),
          string(lbl) + " argument type mismatch");
  const bool bytes = IsByt(av[0]);
  const int64_t start = byte_fn ? SatI64(av[1], 0) : Iv(av[1]);
  optional<int64_t> length;
  if (av.size() == 3) length = SatI64(av[2], 0);
  LET(SV, part,
      SubstringView(Sv(av[0]), bytes, byte_fn ? SF::kByteSubstr : SF::kSubstr,
                    start, length));
  return MakeTextVal(string(part), bytes);
}
ValOr EvalLpadRpad(const string& name, const Vals& av, bool is_lpad) {
  PREPR(2, 3, name);
  string input_storage, pattern_storage;
  const SV input = RawV(av[0], input_storage);
  const int64_t length = SatI64(av[1], 0);
  const bool bytes = IsByt(av[0]);
  const SV pattern =
      av.size() == 3 && length > 0 && std::cmp_less_equal(length, kMaxGen)
          ? RawV(av[2], pattern_storage)
          : SV(" ");
  LET(PaddedText, text,
      PaddedText::Prepare(input, bytes, length, pattern, is_lpad));
  string result(text.Size(), '\0');
  text.WriteTo(result.data());
  return MakeTextVal(std::move(result), bytes);
}
ValOr EvalTranslate(const Vals& av) {
  PREP(3, "TRANSLATE");
  string sb, srb, db;
  const SV s = RawV(av[0], sb), src = RawV(av[1], srb), dst = RawV(av[2], db);
  constexpr size_t kCap = 16;
  array<pair<SV, SV>, kCap> imap;
  size_t ic = 0, sp = 0, dp = 0;
  std::unordered_map<SV, SV> omap;
  bool ovf = false;
  for (SV sc; !(sc = NextUtf8Span(src, &sp)).empty();) {
    const SV dc = NextUtf8Span(dst, &dp);
    if (!ovf) {
      for (size_t i = 0; i < ic; ++i) {
        FAIL_IF(imap[i].first == sc,
                "TRANSLATE source contains duplicate characters");
      }
      if (ic < kCap) {
        imap[ic++] = {sc, dc};
        continue;
      }
      omap.reserve(kCap * 2);
      for (size_t i = 0; i < ic; ++i) {
        omap.emplace(imap[i]);
      }
      ovf = true;
    }
    FAIL_IF(!omap.emplace(sc, dc).second,
            "TRANSLATE source contains duplicate characters");
  }
  string res;
  res.reserve(s.size());
  for (size_t p = 0;;) {
    const SV ch = NextUtf8Span(s, &p);
    RET_IF(ch.empty(), Value(std::move(res)));
    SV rep = ch;
    if (!ovf) {
      for (size_t i = 0; i < ic; ++i) {
        if (imap[i].first == ch) {
          rep = imap[i].second;
          break;
        }
      }
    } else if (const auto it = omap.find(ch); it != omap.end()) {
      rep = it->second;
    }
    res.append(rep);
  }
}
ValOr EvalRegexpExtractGroups(const Vals& av) {
  PREPR(2, 4, "REGEXP_EXTRACT_GROUPS");
  const string s = Raw(av[0]), pat = Raw(av[1]);
  const int64_t pos_a = ArgI64(av, 2, 1), occ_a = ArgI64(av, 3, 0);
  FAIL_IF(pos_a <= 0 || occ_a < 0,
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
    } else if (pat[i] == '[' || in_cls) {
      in_cls = pat[i] != ']';
      plain.push_back(pat[i++]);
    } else if (pat[i] == '(' &&
               (pat.compare(i, 4, "(?P<") == 0 ||
                (pat.compare(i, 3, "(?<") == 0 && pat.size() > i + 3 &&
                 !In(pat[i + 3], '=', '!')))) {
      const size_t gt = pat.find('>', i + (pat[i + 2] == 'P' ? 4 : 3));
      FAIL_IF(gt == kNpos, "invalid regular expression: " + pat);
      named.push_back(++gcnt);
      plain.push_back('(');
      i = gt + 1;
    } else {
      gcnt +=
          (pat[i] == '(' && (pat.size() <= i + 1 || pat[i + 1] != '?')) ? 1 : 0;
      plain.push_back(pat[i++]);
    }
  }
  FAIL_IF(named.empty(),
          "REGEXP_EXTRACT_GROUPS requires at least one named capture group");
  const auto bstart = Utf8ByteOff(s, ToSz(pos_a - 1));
  RET_IF(!bstart, Value::Array({}, "ARRAY<STRING>"));
  return WithCachedRegex(plain, false, [&](const regex& re) -> ValOr {
    Vals out;
    int64_t cur = 0;
    for (std::sregex_iterator
             it(s.cbegin() + static_cast<ptrdiff_t>(*bstart), s.cend(), re),
         end;
         it != end; ++it) {
      if (occ_a != 0 && ++cur != occ_a) {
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
      if (occ_a != 0) {
        break;
      }
    }
    return Value::Array(std::move(out), "ARRAY<STRING>");
  });
}

ValOr RegexPosition(SV input, bool bytes, SV pattern, int64_t position = 1,
                    int64_t occurrence = 1, int64_t return_position = 0) {
  LET(int64_t, pos,
      CheckedRegexPosition(input, pattern, position, occurrence,
                           return_position, bytes));
  return Value(pos);
}
ValOr EvalStringAndRegexBuiltin(const string& name, const Vals& av, SF id,
                                bool* handled) {
  *handled = true;
  if (In(id, SF::kLength, SF::kCharLength, SF::kCharacterLength,
         SF::kOctetLength, SF::kByteLength)) {
    PREP(1, name);
    string buf;
    SV in;
    if (IsDat(av[0])) {
      LET(string, dfmt, TryFormatDateDays(av[0].DateDays()));
      in = buf = std::move(dfmt);
    } else {
      in = RawV(av[0], buf);
    }
    return ExecuteSliceBuiltin(id, IsByt(av[0]), in);
  }
  if (In(id, SF::kLeft, SF::kByteLeft, SF::kUtf8Left, SF::kRight,
         SF::kByteRight, SF::kUtf8Right)) {
    const bool is_l = In(id, SF::kLeft, SF::kByteLeft, SF::kUtf8Left),
               b_only = In(id, SF::kByteLeft, SF::kByteRight),
               u_only = In(id, SF::kUtf8Left, SF::kUtf8Right);
    const char* lbl = b_only ? (is_l ? "BYTE_LEFT" : "BYTE_RIGHT")
                             : (u_only ? (is_l ? "UTF8_LEFT" : "UTF8_RIGHT")
                                       : (is_l ? "LEFT" : "RIGHT"));
    PREP(2, lbl);
    TRY(CheckTextKind(av[0], lbl, b_only, u_only));
    const bool bytes = IsByt(av[0]);
    LET(SV, part,
        SubstringView(Sv(av[0]), bytes, id, SatI64(av[1], 0), std::nullopt));
    return MakeTextVal(string(part), bytes);
  }
  if (In(id, SF::kUpper, SF::kLower)) {
    const bool up = id == SF::kUpper;
    const char* lbl = up ? "UPPER" : "LOWER";
    PREP(1, lbl);
    RET_IF(IsByt(av[0]), Value::Bytes(up ? AsciiToUpper(Sv(av[0]))
                                         : AsciiToLower(Sv(av[0]))));
    TRY(CheckTextKind(av[0], lbl, false, false));
    return Value(up ? UnicodeUpper(Raw(av[0])) : UnicodeLower(Raw(av[0])));
  }
  RET_IF(In(id, SF::kNormalizeAndCasefold, SF::kNormalize),
         EvalNormalize(name, av, id == SF::kNormalizeAndCasefold));
  RET_IF(In(id, SF::kSubstr, SF::kSubstring, SF::kByteSubstr),
         EvalSubstr(av, id == SF::kByteSubstr));
  if (In(id, SF::kStrpos, SF::kByteStrpos)) {
    const bool bfn = id == SF::kByteStrpos;
    PREP(2, bfn ? "BYTE_STRPOS" : "STRPOS");
    TRY(CheckRegexArgs(av, 2, "STRPOS", bfn));
    return ExecuteSliceBuiltin(id, bfn || IsByt(av[0]), Sv(av[0]), Sv(av[1]));
  }
  if (id == SF::kInstr) {
    PREPR(2, 4, "INSTR");
    string sb, tb;
    const int64_t pos = ArgI64(av, 2, 1), occ = ArgI64(av, 3, 1);
    FAIL_IF(pos == 0 || occ <= 0,
            "position must be non-zero and occurrence must be positive");
    if (av.size() == 2)
      return ExecuteSliceBuiltin(id, IsByt(av[0]), RawV(av[0], sb),
                                 RawV(av[1], tb));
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
    const bool bytes = IsByt(av[0]);
    const auto cutset = av.size() == 2 ? optional<SV>(Sv(av[1])) : std::nullopt;
    LET(SV, part, TrimView(Sv(av[0]), bytes, id, cutset));
    return bytes ? Value::Bytes(part) : Value(string(part));
  }
  if (id == SF::kReplace) {
    PREP(3, "REPLACE");
    TRY(CheckRegexArgs(av, 3, "REPLACE", false));
    LET(ReplacedText, text,
        ReplacedText::Prepare(Sv(av[0]), Sv(av[1]), Sv(av[2])));
    string res(text.Size(), '\0');
    text.WriteTo(res.data());
    return MakeTextVal(std::move(res), IsByt(av[0]));
  }
  if (id == SF::kContainsSubstr) {
    PREPR(2, 3, "CONTAINS_SUBSTR");
    if (av.size() == 3) {
      const string raw = Raw(av[2]), sc = AsciiToUpper(raw);
      FAIL_IF(sc != "JSON_VALUE" && sc != "JSON_KEYS",
              "Invalid json_scope argument to CONTAINS_SUBSTR: " + raw);
    }
    FAIL_IF(!IsStr(av[1]), "CONTAINS_SUBSTR search value must be STRING");
    if (IsStr(av[0]) && av.size() == 2)
      return ExecuteSliceBuiltin(id, false, Sv(av[0]), Sv(av[1]));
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
    TRY(ReqArg(IsStr(av[0]) && IsStr(av[1]), "SEARCH_SUBSTRING",
               "STRING arguments"));
    return Value(fulltext::MatchesAllTerms(Sv(av[0]), Sv(av[1])));
  }
  if (In(id, SF::kStartsWith, SF::kEndsWith)) {
    const char* lbl = id == SF::kStartsWith ? "STARTS_WITH" : "ENDS_WITH";
    PREP(2, lbl);
    TRY(CheckRegexArgs(av, 2, lbl, false));
    TRY(ReqArg(av[0].type == av[1].type, lbl, "matching argument types"));
    return ExecuteSliceBuiltin(id, IsByt(av[0]), Sv(av[0]), Sv(av[1]));
  }
  if (In(id, SF::kReverse, SF::kByteReverse)) {
    const bool bfn = id == SF::kByteReverse;
    PREP(1, bfn ? "BYTE_REVERSE" : "REVERSE");
    TRY(CheckTextKind(av[0], bfn ? "BYTE_REVERSE" : "REVERSE", bfn, false));
    const bool bytes = IsByt(av[0]);
    const ReversedText text(Sv(av[0]), bytes);
    string res(text.Size(), '\0');
    text.WriteTo(res.data());
    return MakeTextVal(std::move(res), bytes);
  }
  if (id == SF::kRepeat) {
    PREP(2, "REPEAT");
    string sb;
    LET(RepeatedText, text,
        RepeatedText::Prepare(RawV(av[0], sb), SatI64(av[1], 0)));
    string res(text.Size(), '\0');
    text.WriteTo(res.data());
    return MakeTextVal(std::move(res), IsByt(av[0]));
  }
  if (In(id, SF::kAscii, SF::kUnicode)) {
    const bool is_a = id == SF::kAscii;
    const char* lbl = is_a ? "ASCII" : "UNICODE";
    PREP(1, lbl);
    if (!is_a || !IsByt(av[0])) TRY(CheckTextKind(av[0], lbl, false, true));
    return ExecuteSliceBuiltin(id, IsByt(av[0]), Sv(av[0]));
  }
  if (id == SF::kChr) {
    PREP(1, "CHR");
    TRY(ReqArg(IsInt(av[0]), "CHR", "an integer argument"));
    FAIL_IF(IsNegInt(av[0]) || !ValidCp(Uv(av[0])),
            "CHR argument out of range: " + IntToStr(av[0]));
    string res;
    AppendUtf8(&res, static_cast<uint32_t>(Iv(av[0])));
    return Value(std::move(res));
  }
  if (id == SF::kToCodePoints) {
    PREP(1, "TO_CODE_POINTS");
    TRY(CheckTextKind(av[0], "TO_CODE_POINTS", false, false));
    Vals els;
    els.reserve(Sv(av[0]).size());
    if (IsByt(av[0])) {
      for (char ch : Sv(av[0])) {
        els.emplace_back(ToI64(ToUc(ch)));
      }
    } else {
      for (uint32_t cp : CodePointsOf(Sv(av[0]))) {
        els.emplace_back(ToI64(cp));
      }
    }
    return Value::Array(std::move(els), "INT64");
  }
  if (id == SF::kEditDistance) {
    PREPR(2, 3, "EDIT_DISTANCE");
    TRY(ReqArg(IsStr(av[0]) && IsStr(av[1]), "EDIT_DISTANCE",
               "STRING arguments"));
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
    const bool to_b = id == SF::kCodePointsToBytes;
    const char* lbl = to_b ? "CODE_POINTS_TO_BYTES" : "CODE_POINTS_TO_STRING";
    PREP(1, lbl);
    TRY(ReqArg(av[0].IsArray(), lbl, "an ARRAY<INT64>"));
    string res;
    res.reserve(Elems(av[0]).size());
    for (const Value& el : Elems(av[0])) {
      NULL_IF(el.IsNull());
      TRY(ReqArg(IsInt(el), lbl, "INT64 elements"));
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
    char prev = In(sdx(res[0]), 'V', 'H') ? '0' : sdx(res[0]);
    for (size_t i = first + 1; i < s.size() && res.size() < 4; ++i) {
      if (!IsAlp(s[i])) {
        continue;
      }
      const char code = sdx(s[i]);
      if (code == 'V' || code == '0') {
        prev = '0';
      } else if (code != 'H' && code != prev) {
        res.push_back(code);
        prev = code;
      }
    }
    res.append(4 - res.size(), '0');
    return Value(std::move(res));
  }
  if (id == SF::kSplit) {
    PREPR(1, 2, "SPLIT");
    const bool is_b = IsByt(av[0]);
    FAIL_IF(is_b && (av.size() != 2 || !IsByt(av[1])),
            "SPLIT on BYTES requires a BYTES delimiter");
    FAIL_IF(!is_b && av.size() == 2 && IsByt(av[1]),
            "SPLIT delimiter must be STRING when input is STRING");
    const string s = Raw(av[0]), delim = av.size() == 2 ? Raw(av[1]) : ",";
    Vals els;
    auto push = [&](SV p) { els.push_back(MakeTextVal(string(p), is_b)); };
    if (s.empty()) {
      push("");
    } else if (delim.empty()) {
      els.reserve(is_b ? s.size() : 0);
      size_t st = 0;
      for (size_t i = 1; i < s.size(); ++i) {
        if (is_b || !IsUtf8Cont(s[i])) {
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
    return Value::Array(std::move(els), is_b ? "BYTES" : "STRING");
  }
  if (id == SF::kSplitSubstr) {
    PREPR(2, 4, "SPLIT_SUBSTR");
    const string str = Raw(av[0]), delim = Raw(av[1]);
    const int64_t occ = ArgI64(av, 2, 1);
    const auto parts = SplitDelimViews(str, delim);
    const int64_t len = av.size() == 4
                            ? SatI64(av[3], 1)
                            : (In(occ, 0, 1) ? ToI64(parts.size()) : 1);
    RET_IF(len <= 0, Value(string()));
    const int64_t st =
        occ > 0
            ? occ - 1
            : (occ < 0 ? std::max<int64_t>(ToI64(parts.size()) + occ, 0) : 0);
    RET_IF(occ > 0 && std::cmp_greater_equal(st, parts.size()),
           Value(string()));
    const int64_t en = st + std::min(len, ToI64(parts.size()) - st);
    string res(parts[ToSz(st)]);
    for (int64_t i = st + 1; i < en; ++i) {
      res.append(delim).append(parts[ToSz(i)]);
    }
    return Value(std::move(res));
  }
  if (id == SF::kRegexpContains) {
    PREP(2, "REGEXP_CONTAINS");
    string sb, pb;
    return ExecuteSliceBuiltin(id, false, RawV(av[0], sb), RawV(av[1], pb));
  }
  if (In(id, SF::kRegexpMatch, SF::kByteRegexpMatch)) {
    PREP(2, "REGEXP_MATCH");
    const bool bfn = id == SF::kByteRegexpMatch;
    TRY(CheckRegexArgs(av, 2, "REGEXP_MATCH", bfn));
    return ExecuteSliceBuiltin(id, bfn || IsByt(av[0]), Sv(av[0]), Sv(av[1]));
  }
  if (In(id, SF::kRegexpInstr, SF::kByteRegexpInstr)) {
    PREPR(2, 5, "REGEXP_INSTR");
    const bool bfn = id == SF::kByteRegexpInstr;
    TRY(CheckRegexArgs(av, 2, "REGEXP_INSTR", bfn));
    return RegexPosition(Sv(av[0]), bfn || IsByt(av[0]), Sv(av[1]),
                         ArgI64(av, 2, 1), ArgI64(av, 3, 1), ArgI64(av, 4, 0));
  }
  if (In(id, SF::kRegexpExtractAll, SF::kByteRegexpExtractAll)) {
    PREP(2, "REGEXP_EXTRACT_ALL");
    const bool bfn = id == SF::kByteRegexpExtractAll;
    TRY(CheckRegexArgs(av, 2, "REGEXP_EXTRACT_ALL", bfn));
    const SV s = Sv(av[0]);
    const bool is_b = bfn || IsByt(av[0]);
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
    const bool bfn = id == SF::kByteRegexpExtract;
    TRY(CheckRegexArgs(av, 2, "REGEXP_EXTRACT", bfn));
    const bool bytes = bfn || IsByt(av[0]);
    LET(optional<SV>, part,
        RegexExtractView(Sv(av[0]), bytes, Sv(av[1]), ArgI64(av, 2, 1),
                         ArgI64(av, 3, 1)));
    NULL_IF(!part);
    return RunRegexChecked(Sv(av[1]), [&]() -> ValOr {
      return MakeTextVal(string(*part), bytes);
    });
  }
  RET_IF(id == SF::kRegexpExtractGroups, EvalRegexpExtractGroups(av));
  if (In(id, SF::kRegexpReplace, SF::kByteRegexpReplace)) {
    PREP(3, "REGEXP_REPLACE");
    const bool bfn = id == SF::kByteRegexpReplace;
    TRY(CheckRegexArgs(av, 3, "REGEXP_REPLACE", bfn));
    const bool bmode = bfn || IsByt(av[0]);
    return RunRegexChecked(Sv(av[1]), [&]() -> ValOr {
      LET(string, rep,
          ReplaceCheckedRegex(Sv(av[0]), Sv(av[1]), Sv(av[2]), bmode));
      return MakeTextVal(std::move(rep), bmode);
    });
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
  const bool is_time = id == SF::kFormatTime;
  PREP_RANGE(2, is_time ? 2 : 3,
             is_time ? "FORMAT_TIME requires 2 arguments"
                     : name + " takes 2 or 3 arguments");
  string fmt = Raw(av[0]);
  LET(CT, ct, ToCivil(av[1]));
  const bool inst = id == SF::kFormatTimestamp || HasExplicitZone(av[1]);
  int tz_off = 0;
  if (av.size() == 3 || inst) {
    LET(int, off, (TzOff(av.size() == 3 ? Raw(av[2]) : DefTz(), &ct, inst)));
    tz_off = off;
    ct = inst ? ShiftSec(ct, tz_off) : ct;
  }
  std::tm tm = CivilToTm(ct);
  const int64_t ep = platform::TimeGm(&tm);
  TRY(ExpandFormatTokens(fmt, ct, tz_off, inst ? (ep - tz_off) : ep));
  RET_IF(fmt.empty(), Value(string{}));
  constexpr size_t kMaxBuf = size_t{1024} * 1024;
  for (vector<char> buf(std::clamp<size_t>(fmt.size() + 64, 128, kMaxBuf));;) {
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
  bool has_z = false;
  if (is_ts) {
    string norm;
    norm.reserve(fmt.size());
    for (size_t i = 0; i < fmt.size(); ++i) {
      if (fmt[i] == '%' && i + 1 < fmt.size()) {
        if (fmt[i + 1] == 'E' && i + 2 < fmt.size() && fmt[i + 2] == 'z') {
          norm += "%z";
          has_z = true;
          i += 2;
          continue;
        }
        has_z |= (fmt[i + 1] == 'z');
        norm.append(fmt, i, 2);
        ++i;
        continue;
      }
      norm.push_back(fmt[i]);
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
    if (saw_epoch) {
      if (av.size() == 3) {
        LET(int, u, (TzOff(Raw(av[2]), &ct)));
        (void)u;
      }
    } else if (has_z) {
      tz_off = ToInt(platform::TmGmtoff(&tm));
    } else {
      LET(int, p, (TzOff(av.size() == 3 ? Raw(av[2]) : DefTz(), &ct)));
      tz_off = p;
    }
  }
  if (ct.second == 60) {
    ct.second = 59;
    ct = ShiftSec(ct, 1);
  }
  ct = tz_off != 0 ? ShiftSec(ct, -int64_t{tz_off}) : ct;
  FAIL_IF(ct.year < 1 || ct.year > 9999,
          string(lbl) + " result out of range for: " + in);
  return is_ts ? CivilToTimestampVal(ct) : CivilToDatetimeVal(ct);
}
ValOr EvalParseTime(const Vals& av) {
  PREP(2, "PARSE_TIME");
  const string fmt = Raw(av[0]), in = Raw(av[1]);
  std::tm tm{};
  tm.tm_year = 70;
  tm.tm_mday = 1;
  int64_t sub_ns = 0;
  const char* rp =
      ParseTimeWithUtcEpoch(in.c_str(), fmt.c_str(), &tm, nullptr, &sub_ns);
  FAIL_IF(!rp || *rp != '\0' || tm.tm_hour < 0 || tm.tm_hour > 23 ||
              tm.tm_min < 0 || tm.tm_min > 59 || tm.tm_sec < 0 ||
              tm.tm_sec > 60,
          "PARSE_TIME failed for: " + in);
  CT ct(1970, 1, 1, tm.tm_hour, tm.tm_min, tm.tm_sec, sub_ns);
  (void)NormLeapSec(&ct);
  return CivilToTimeVal(ct);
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
    if (IsInt(step) && step.IsUnsigned()) {
      const auto u = Uv(step);
      FAIL_IF(u == 0, "Sequence step cannot be 0.");
      RET_IF(sd > ed, Value::Array({}, "DATE"));
      RET_IF(u > ToU64(kI64Max),
             Value::Array({Value::DateFromDays(sd)}, "DATE"));
      step_d = ToI64(u);
    } else if (IsInt(step)) {
      step_d = Iv(step);
    } else {
      LET(IntervalValue, iv, ParseOptInterval(step));
      FAIL_IF(iv.nanos != 0 || (iv.months != 0 && iv.days != 0),
              "unsupported GENERATE_DATE_ARRAY step unit: the step must be a "
              "whole number of days or of months");
      step_m = iv.months;
      step_d = iv.months != 0 ? 0 : iv.days;
    }
  }
  FAIL_IF(step_d == 0 && step_m == 0, "Sequence step cannot be 0.");
  const bool fwd = (step_m != 0 ? step_m : step_d) > 0;
  Vals els;
  for (int64_t d = sd; fwd ? d <= ed : d >= ed;) {
    RET_IF(els.size() == kMaxGen, TooMany("GENERATE_DATE_ARRAY"));
    FAIL_IF(BadDate(d), kDateOor);
    els.push_back(Value::DateFromDays(d));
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
  return Value::Array(std::move(els), "DATE");
}
ValOr EvalGenerateTimestampArray(const Vals& av) {
  PREPR(2, 3, "GENERATE_TIMESTAMP_ARRAY");
  constexpr int64_t kDayUs = int64_t{86400} * 1000000;
  auto to_us = [&](const Value& v) -> StatusOr<int64_t> {
    int64_t days = 0, us = 0;
    if (IsTs(v)) {
      const TimestampValue tv = v.AsTimestamp();
      FAIL_IF(!tv.IsValid() ||
                  __builtin_mul_overflow(tv.seconds, int64_t{1000000}, &us) ||
                  __builtin_add_overflow(us, int64_t{tv.nanos / 1000}, &us),
              "TIMESTAMP value out of range");
      return us;
    }
    if (IsDat(v)) {
      days = v.DateDays();
    } else {
      FAIL_IF(!IsStr(v), "TIMESTAMP value required");
      const string raw(Sv(v));
      if (auto d = raw.size() == 10 ? TryParseDateDays(raw)
                                    : StatusOr<int64_t>(ErrArg(""));
          d.HasValue()) {
        days = d.Value();
      } else {
        const auto ns = ParseTimestampTextNanos(raw);
        FAIL_IF(!ns, "invalid TIMESTAMP: " + raw);
        return ToI64(FloorDiv<I128>(*ns, 1000));
      }
    }
    FAIL_IF(__builtin_mul_overflow(days, kDayUs, &us),
            "TIMESTAMP value out of range");
    return us;
  };
  LET(int64_t, s_us, to_us(av[0]));
  LET(int64_t, e_us, to_us(av[1]));
  auto bad_us = [](int64_t us) {
    return us >= int64_t{11000001} * kDayUs || us < -int64_t{11000000} * kDayUs;
  };
  FAIL_IF(bad_us(s_us) || bad_us(e_us), "TIMESTAMP value out of range");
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
  Vals els;
  for (int64_t t = s_us; step_us > 0 ? t <= e_us : t >= e_us;) {
    RET_IF(els.size() == kMaxGen, TooMany("GENERATE_TIMESTAMP_ARRAY"));
    const int64_t secs = FloorDiv<int64_t>(t, 1000000),
                  frac = t - (secs * 1000000);
    LET(Value, ts_val, Value::TryTimestamp(secs, frac * 1000));
    els.push_back(std::move(ts_val));
    const I128 nxt = To128(t) + step_us;
    if (nxt < kI64Min || nxt > kI64Max) {
      break;
    }
    t = ToI64(nxt);
  }
  return Value::Array(std::move(els), "TIMESTAMP");
}
ValOr EvalExtractTemporal(SF id, SV name_view, std::span<const Value> av) {
  RET_IF(!av.empty() && av[0].IsInterval(),
         av.size() != 1 ? ErrArg("EXTRACT from INTERVAL requires one argument")
                        : EvaluateExtractInterval(id, av[0]));
  if (In(id, SF::kExtractYear, SF::kExtractMonth, SF::kExtractDay) &&
      av.size() == 1) {
    NULL_IF(av[0].IsNull());
    FAIL_IF(!IsDat(av[0]) && !IsTs(av[0]) && !IsDt(av[0]) && !IsStr(av[0]),
            "EXTRACT requires DATE or STRING");
    auto pick = [&](int y, int m, int d) {
      return Value(ToI64(
          id == SF::kExtractYear ? y : (id == SF::kExtractMonth ? m : d)));
    };
    auto pick_d = [&](int64_t days) {
      const Ymd ymd{MakeSd(days)};
      return pick(ToInt(ymd.year()), ToInt(ToU(ymd.month())),
                  ToInt(ToU(ymd.day())));
    };
    if (IsDat(av[0])) {
      FAIL_IF(BadDate(av[0].DateDays()), kDateOor);
      return pick_d(av[0].DateDays());
    }
    if (IsTs(av[0]) || IsDt(av[0])) {
      LET(CT, ct, ToCivil(av[0]));
      return pick(ct.year, ct.month, ct.day);
    }
    const SV txt = TrimAsciiWhitespace(Sv(av[0]));
    if (auto d_or = TryParseDateDays(txt); d_or.HasValue()) {
      return pick_d(d_or.Value());
    }
    FAIL_IF(txt.find_first_of(" Tt") == kNpos,
            "invalid DATE value: " + string(Sv(av[0])));
    LET(CT, ct, ToCivil(av[0]));
    return pick(ct.year, ct.month, ct.day);
  }
  PREPR(1, 2, "EXTRACT");
  LET(CT, ct, ToCivil(av[0]));
  if (av.size() == 2) {
    const bool exp_z = HasExplicitZone(av[0]);
    LET(int, off, (TzOff(Raw(av[1]), &ct, exp_z)));
    ct = exp_z ? ShiftSec(ct, off) : ct;
  }
  const auto sd = CivilSd(ct);
  RET_IF(id == SF::kExtractDate, Value::DateFromDays(EpochDays(sd)));
  RET_IF(id == SF::kExtractTime, CivilToTimeVal(ct));
  RET_IF(id == SF::kExtractDatetime, CivilToDatetimeVal(ct));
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
    int st_iso = 7;
    if (id == SF::kExtractWeekWithParam) {
      const auto wd =
          name_view.substr(sizeof("extract_week(") - 1,
                           name_view.size() - sizeof("extract_week("));
      st_iso = WeekStartIso("week(" + string(wd) + ")");
      FAIL_IF(st_iso < 0, "unsupported EXTRACT part " + string(name_view));
    }
    const SD ys{chrono::days{SysDaysCount(ct.year, 1, 1)}};
    const int first = (st_iso - IsoWd(ys) + 7) % 7,
              yday = ToInt((sd - ys).count());
    return Value(ToI64(yday < first ? 0 : (((yday - first) / 7) + 1)));
  }
  RET_IF(id == SF::kExtractDayofweek,
         Value(ToI64(chrono::weekday{sd}.c_encoding() + 1)));
  RET_IF(id == SF::kExtractWeekday, Value(ToI64(IsoWd(sd))));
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
ValOr EvalDatetimeOrTimestampDiff(const string& name,
                                  std::span<const Value> av) {
  TRY(CheckArity(av, 3, name));
  NULL_IF(av[0].IsNull() || av[1].IsNull());
  const string unit = av[2].IsNull() ? "day" : AsciiToLower(Raw(av[2]));
  const TU u = ParseUnit(unit);
  auto civ_def = [&](const Value& v) -> StatusOr<CT> {
    LET(CT, p, ToCivil(v));
    return ZoneToDefVal(v, p);
  };
  LET(CT, c1, civ_def(av[0]));
  LET(CT, c2, civ_def(av[1]));
  RET_IF(u == TU::kYear, Value(ToI64(c1.year - c2.year)));
  RET_IF(u == TU::kQuarter,
         Value(ToI64(((c1.year - c2.year) * 4) +
                     (((c1.month - 1) / 3) - ((c2.month - 1) / 3)))));
  RET_IF(u == TU::kMonth,
         Value(ToI64(((c1.year - c2.year) * 12) + (c1.month - c2.month))));
  if (u == TU::kIsoYear) {
    int iy1 = 0, iy2 = 0;
    (void)IsoYearMon(CivilSd(c1), &iy1);
    (void)IsoYearMon(CivilSd(c2), &iy2);
    return Value(ToI64(iy1 - iy2));
  }
  const bool is_wk = u == TU::kWeek || u == TU::kIsoWeek ||
                     (unit.starts_with("week(") && unit.ends_with(")"));
  auto trunc_u = [&](CT ct) -> CT {
    if (is_wk) {
      const int raw = WeekStartIso(unit);
      SetCivilDate(&ct, TruncWeek(CivilSd(ct), raw > 0 ? raw : 7));
      ZeroTime(&ct);
    } else if (u == TU::kDay) {
      ZeroTime(&ct);
    } else {
      (void)TruncSubDay(&ct, unit);
    }
    return ct;
  };
  const I128 diff_ns = CivilToNs(trunc_u(c1)) - CivilToNs(trunc_u(c2));
  const int64_t scale_ns = UnitNs(is_wk ? TU::kWeek : u);
  FAIL_IF(scale_ns == 0, "unsupported unit in " + name + ": " + unit);
  FAIL_INF_IF(scale_ns == 1 && (diff_ns < kI64Min || diff_ns > kI64Max),
              "nanosecond diff out of int64 range");
  return Value(ToI64(diff_ns / To128(scale_ns)));
}
ValOr EvalTemporalTrunc(SF id, const string& name, std::span<const Value> av) {
  TRY(CheckArityRange(av, 2, 3, name));
  const Value& d = av[0];
  NULL_IF(d.IsNull() || (av.size() == 3 && av[2].IsNull()));
  const string unit = av[1].IsNull() ? "day" : AsciiToLower(Raw(av[1]));
  const TU u = ParseUnit(unit);
  const bool has_tz = HasExplicitZone(d);
  const string trunc_tz = av.size() == 3 ? Raw(av[2]) : DefTz();
  auto apply_trunc = [&](CT& tgt) -> Status {
    if (u == TU::kYear) {
      tgt.month = tgt.day = 1;
    } else if (unit == "isoyear") {
      SetCivilDate(&tgt, IsoYearMon(CivilSd(tgt), nullptr));
    } else if (u == TU::kQuarter) {
      tgt.month = (((tgt.month - 1) / 3) * 3) + 1;
      tgt.day = 1;
    } else if (u == TU::kMonth) {
      tgt.day = 1;
    } else if (const int wk = unit == "isoweeks" ? -1 : WeekStartIso(unit);
               wk > 0) {
      SetCivilDate(&tgt, TruncWeek(CivilSd(tgt), wk));
    } else if (u != TU::kDay) {
      RET_IF(!TruncSubDay(&tgt, unit),
             ErrArg("unsupported unit in " + name + ": " + unit));
      return Status::kSuccess;
    }
    ZeroTime(&tgt);
    return Status::kSuccess;
  };
  LET(CT, ct, ToCivil(d));
  if (id == SF::kTimestampTrunc || (id == SF::kDateTrunc && has_tz)) {
    if (!has_tz) {
      LET(CT, sh, ShiftTz(ct, DefTz(), false, true));
      ct = sh;
    }
    LET(CT, loc, ShiftTz(ct, trunc_tz, true));
    TRY(apply_trunc(loc));
    LET(CT, res_utc, ShiftTz(loc, trunc_tz, false, true));
    return CivilToTimestampVal(res_utc);
  }
  if (id == SF::kDatetimeTrunc && has_tz) {
    LET(CT, loc, ShiftTz(ct, trunc_tz, true));
    TRY(apply_trunc(loc));
    return CivilToDatetimeVal(loc);
  }
  TRY(apply_trunc(ct));
  RET_IF(IsDat(d) && id == SF::kDateTrunc,
         Value::DateFromDays(EpochDays(CivilSd(ct))));
  return CivilToDatetimeVal(ct);
}
ValOr EvalParseDate(const Vals& av) {
  PREP(2, "PARSE_DATE");
  const string fmt = Raw(av[0]), val = Raw(av[1]);
  FAIL_IF(val.find_first_of(SV("\r\n\0", 3)) != kNpos,
          "invalid character in PARSE_DATE: " + val);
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
      while (i + 1 < fmt.size() && (fmt[i] == '*' || IsDig(fmt[i]))) {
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
        EpochDays(j1 + chrono::days{(j1w == 1 ? 0 : 8 - j1w) + ((w - 1) * 7)}));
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
ValOr EvalDateMonthOps(SF id, SV name, std::span<const Value> av) {
  auto ymd_of = [](int64_t d) { return Ymd{MakeSd(d)}; };
  auto date_ymd = [](int y, int m, int d) {
    return Value::DateFromDays(SysDaysCount(y, m, d));
  };
  auto date_or_dt_days = [](const Value& v) -> StatusOr<int64_t> {
    if (IsDt(v)) {
      const TimestampValue tv = v.AsDatetime();
      FAIL_IF(!tv.IsValid(), "DATETIME value out of range");
      return FloorDiv<int64_t>(tv.seconds, kSecondsPerDay);
    }
    return ArgDateDays(v, true);
  };
  if (id == SF::kLastDay) {
    PREP_RANGE(1, 2, "LAST_DAY takes 1 or 2 arguments");
    LET(int64_t, days, date_or_dt_days(av[0]));
    const string part = av.size() == 2 ? AsciiToLower(Raw(av[1])) : "month";
    const TU u = ParseUnit(part);
    const auto ymd = ymd_of(days);
    const int y = ToInt(ymd.year()), m = ToInt(ToU(ymd.month()));
    RET_IF(u == TU::kYear, date_ymd(y, 12, 31));
    RET_IF(u == TU::kMonth, date_ymd(y, m, ToInt(MonthLastDay(y, m))));
    if (u == TU::kQuarter) {
      const int ql = (((m - 1) / 3) + 1) * 3;
      return date_ymd(y, ql, ToInt(MonthLastDay(y, ql)));
    }
    if (const int st = part == "isoweeks" ? -1 : WeekStartIso(part); st > 0) {
      return Value::DateFromDays(
          days + (((st == 1 ? 7 : st - 1) - IsoWd(days) + 7) % 7));
    }
    if (part == "isoyear") {
      const SD d31{chrono::days{SysDaysCount(y, 12, 31)}};
      const int wd = IsoWd(d31);
      return Value::DateFromDays(EpochDays(
          d31 + chrono::days{wd == 7 ? 0 : (wd >= 4 ? 7 - wd : -wd)}));
    }
    return ErrArg("unsupported LAST_DAY date_part " + part);
  }
  PREP(2, name);
  // DATETIME values use the canonical civil text representation. Validate
  // the whole value before preserving the time suffix in ADD_MONTHS.
  auto month_days = [&](const Value& value) -> StatusOr<int64_t> {
    if (IsDt(value)) {
      return date_or_dt_days(value);
    }
    if (id == SF::kAddMonths && IsStr(value)) {
      const auto text = Sv(value);
      if (text.size() > 10 && text[4] == '-' && text[7] == '-' &&
          (text[10] == ' ' || text[10] == 'T')) {
        CT civil;
        FAIL_IF(text.size() < 19 ||
                    text.find_first_not_of("0123456789:.", 11) != kNpos ||
                    !ParseCivilTime(text, &civil),
                "invalid DATETIME value");
        return EpochDays(CivilSd(civil));
      }
    }
    return ArgDateDays(value, true);
  };
  LET(int64_t, days, month_days(av[0]));
  const auto ymd = ymd_of(days);
  if (id == SF::kAddMonths) {
    LET(int64_t, n, ArgI64Strict(av[1]));
    const int64_t base = (ToI64(ToInt(ymd.year())) * 12) + ToU(ymd.month()) - 1;
    // Bound the offset before addition, including for INT64_MAX.
    FAIL_INF_IF(n < 12 - base || n >= 10000 * 12 - base, kDateOor);
    const int64_t tot_m = base + n;
    const auto ty64 = tot_m / 12;
    const int ty = ToInt(ty64), tm = ToInt(tot_m - (int64_t{ty} * 12) + 1);
    const unsigned lday = MonthLastDay(ty, tm);
    const int64_t rdays = SysDaysCount(
        ty, tm, ToInt(IsLastDay(ymd) ? lday : std::min(ToU(ymd.day()), lday)));
    FAIL_INF_IF(rdays < kMinCivilDays || rdays > kMaxCivilDays, kDateOor);
    if (IsDt(av[0])) {
      const TimestampValue tv = av[0].AsDatetime();
      const int64_t sod = tv.seconds - (days * kSecondsPerDay);
      return Value::TryDatetime((rdays * kSecondsPerDay) + sod, tv.nanos);
    }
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
    for (int wi = 0; wi < 7 && tgt == 0; ++wi) {
      tgt = (td == kWd[ToSz(wi)] || td == kWd[ToSz(wi)].substr(0, 3)) ? wi + 1
                                                                      : 0;
    }
    FAIL_IF(tgt == 0, "invalid day name in NEXT_DAY: " + td);
    const int diff = tgt - IsoWd(days);
    const int64_t rdays = days + (diff > 0 ? diff : diff + 7);
    FAIL_INF_IF(rdays < kMinCivilDays || rdays > kMaxCivilDays, kDateOor);
    return Value::DateFromDays(rdays);
  }
  LET(int64_t, days2, date_or_dt_days(av[1]));
  const auto ymd2 = ymd_of(days2);
  const auto full_m =
      ToDbl(((ToInt(ymd.year()) - ToInt(ymd2.year())) * 12) +
            (ToInt(ToU(ymd.month())) - ToInt(ToU(ymd2.month()))));
  const int d1 = ToInt(ToU(ymd.day())), d2 = ToInt(ToU(ymd2.day()));
  RET_IF(d1 == d2 || (IsLastDay(ymd) && IsLastDay(ymd2)), Value(full_m));
  auto tfrac = [](const Value& v) {
    if (IsDat(v)) return 0.0;
    if (IsDt(v)) {
      const TimestampValue tv = v.AsDatetime();
      const int64_t d = FloorDiv<int64_t>(tv.seconds, kSecondsPerDay);
      return ToDbl(tv.seconds - (d * kSecondsPerDay)) / 86400.0;
    }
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

Value EvalUnixDate(const Value& date) {
  return date.IsNull() ? Value() : Value(date.DateDays());
}

ValOr EvalDateFromUnixDate(std::span<const Value> av) {
  PREP(1, "DATE_FROM_UNIX_DATE");
  LET(int64_t, days, ArgDateDays(av[0], true));
  FAIL_IF(BadDate(days), "DATE_FROM_UNIX_DATE: day count out of range");
  return Value::DateFromDays(days);
}

ValOr EvalTemporalBuiltin(const string& name, const Vals& av, SF id,
                          bool* handled) {
  const SV name_view(name);
  *handled = true;
  RET_IF(id >= SF::kExtractDate && id <= SF::kExtractOther,
         EvalExtractTemporal(id, name_view, av));
  if (id == SF::kCurrentTimestamp) {
    FAIL_IF(av.size() > 1, "CURRENT_TIMESTAMP takes at most 1 argument");
    if (av.size() == 1) {
      NULL_IF(av[0].IsNull());
      FAIL_IF(!IsInt(av[0]), "CURRENT_TIMESTAMP precision must be an integer");
      const int64_t prec = Iv(av[0]);
      FAIL_IF(prec < 0 || prec > 9,
              "CURRENT_TIMESTAMP precision out of range (0..9)");
    }
    const auto now =
        chrono::system_clock::to_time_t(chrono::system_clock::now());
    return Value::TryTimestamp(ToI64(now), 0);
  }
  if (In(id, SF::kCurrentDatetime, SF::kCurrentDate, SF::kCurrentTime)) {
    const char* lbl =
        id == SF::kCurrentDatetime
            ? "CURRENT_DATETIME"
            : (id == SF::kCurrentDate ? "CURRENT_DATE" : "CURRENT_TIME");
    if (id == SF::kCurrentTime && av.size() == 1 && IsInt(av[0])) {
      const int64_t prec = Iv(av[0]);
      FAIL_IF(prec < 0 || prec > 9,
              "CURRENT_TIME precision out of range (0..9)");
      std::tm t{};
      LET(bool, ok, ResolveCurrentLocalTm({}, lbl, &t));
      NULL_IF(!ok);
      return CivilToTimeVal(TmToCt(t));
    }
    std::tm t{};
    LET(bool, ok, ResolveCurrentLocalTm(av, lbl, &t));
    NULL_IF(!ok);
    RET_IF(id == SF::kCurrentDate, Value::DateFromDays(SysDaysFromTm(t)));
    const CT ct = TmToCt(t);
    return id == SF::kCurrentDatetime ? CivilToDatetimeVal(ct)
                                      : CivilToTimeVal(ct);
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
    return CivilToTimeVal(ct);
  }
  if (id == SF::kTimeDiff) {
    TRY(CheckArity(av, 3, "TIME_DIFF"));
    NULL_IF(av[0].IsNull() || av[1].IsNull());
    FAIL_IF(av[2].IsNull(), "TIME_DIFF requires a non-null part");
    LET(CT, c1, ToCivil(av[0]));
    LET(CT, c2, ToCivil(av[1]));
    const string u = AsciiToLower(Raw(av[2]));
    const int64_t uns = UnitNs(ParseUnit(u));
    FAIL_IF(uns <= 1 || uns > 3600LL * kSecNs,
            "TIME_DIFF unsupported part: " + u);
    auto tns = [](const CT& c) {
      return (((c.hour * 3600LL) + (c.minute * 60LL) + c.second) * kSecNs) +
             c.ns;
    };
    return Value((tns(c1) / uns) - (tns(c2) / uns));
  }
  if (In(id, SF::kUnixSeconds, SF::kUnixMillis, SF::kUnixMicros,
         SF::kUnixDate)) {
    FAIL_IF(av.size() != 1, name + " requires one TIMESTAMP argument");
    NULL_IF(av[0].IsNull());
    if (id == SF::kUnixDate) {
      RET_IF(IsDat(av[0]), EvalUnixDate(av[0]));
      if (IsStr(av[0])) {
        if (const SV sv = Sv(av[0]);
            sv.size() == 10 && sv[4] == '-' && sv[7] == '-') {
          LET(int64_t, days, TryParseDateDays(sv));
          return Value(days);
        }
      }
    }
    I128 total_ns = 0;
    if (IsTs(av[0])) {
      const TimestampValue tv = av[0].AsTimestamp();
      FAIL_IF(!tv.IsValid(), "TIMESTAMP value out of range");
      total_ns = (To128(tv.seconds) * kSecNs) + tv.nanos;
    } else {
      const string ts = Raw(av[0]);
      const auto ns = ParseTimestampTextNanos(ts);
      FAIL_IF(!ns, "invalid TIMESTAMP: " + ts);
      total_ns = *ns;
    }
    const int64_t div =
        id == SF::kUnixDate
            ? kDayNanos
            : (id == SF::kUnixSeconds
                   ? kSecNs
                   : (id == SF::kUnixMillis ? 1000000LL : 1000LL));
    return Value(ClampI128(FloorDiv<I128>(total_ns, div)));
  }
  if (id == SF::kMakeInterval) {
    PREP(2, "make_interval");
    LET(IntervalValue, iv, (IntervalValue::TryParse(Raw(av[0]), Raw(av[1]))));
    return Value::Interval(iv);
  }
  RET_IF(id == SF::kGenerateDateArray, EvalGenerateDateArray(av));
  RET_IF(id == SF::kGenerateTimestampArray, EvalGenerateTimestampArray(av));
  RET_IF(id == SF::kDateFromUnixDate, EvalDateFromUnixDate(av));
  if (id == SF::kDate) {
    PREP_RANGE(1, 2, "DATE takes 1 or 2 arguments");
    RET_IF(IsDat(av[0]) && av.size() == 1, av[0]);
    if (IsDt(av[0]) && av.size() == 1) {
      const TimestampValue tv = av[0].AsDatetime();
      FAIL_IF(!tv.IsValid(), "DATETIME value out of range");
      return Value::DateFromDays(FloorDiv<int64_t>(tv.seconds, kSecondsPerDay));
    }
    if (IsTs(av[0])) {
      LET(CT, ct, ToCivil(av[0]));
      LET(int, t_off,
          (TzOff(av.size() == 2 ? Raw(av[1]) : DefTz(), &ct, true)));
      return Value::DateFromDays(EpochDays(CivilSd(ShiftSec(ct, t_off))));
    }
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
      RET_IF(IsDt(av[0]), av[0]);
      LET(CT, parsed, ToCivil(av[0]));
      LET(CT, ct, ZoneToDefVal(av[0], parsed));
      return CivilToDatetimeVal(ct);
    }
    if (av.size() == 2) {
      NULL_IF(av[1].IsNull());
      if (IsTm(av[1])) {
        LET(CT, ct, ToCivil(av[0]));
        const int64_t ns = av[1].AsTimeNanos();
        FAIL_IF(!IsValidTimeNanos(ns), "TIME value out of range");
        const int64_t sod = ns / kSecNs;
        ct.hour = ToInt(sod / 3600);
        ct.minute = ToInt((sod / 60) % 60);
        ct.second = ToInt(sod % 60);
        ct.ns = ns % kSecNs;
        return CivilToDatetimeVal(ct);
      }
      const string a1 = Raw(av[1]);
      if (a1.find(':') != kNpos && !In(a1[0], '+', '-') &&
          (a1.size() <= 8 || IsDat(av[0]))) {
        const string comp = Raw(av[0]).substr(0, 10) + " " + a1;
        CT ct;
        FAIL_IF(!ParseCivilTime(comp, &ct),
                "invalid DATETIME components: " + comp);
        return CivilToDatetimeVal(ct);
      }
      LET(CT, base, ToCivil(av[0]));
      LET(CT, ct, ShiftTz(base, a1, true));
      return CivilToDatetimeVal(ct);
    }
    if (av.size() == 3) {
      const string comp = Raw(av[0]).substr(0, 10) + " " + Raw(av[1]);
      CT ct;
      FAIL_IF(!ParseCivilTime(comp, &ct),
              "invalid DATETIME components: " + comp);
      return CivilToDatetimeVal(ct);
    }
    if (av.size() >= 6) {
      array<int, 6> p{};
      int64_t ns = 0;
      TRY(ParseBoundedInts<6>(
          av, {1, 1, 1, 0, 0, 0}, {9999, 12, 31, 23, 59, 59},
          "DATETIME field out of range",
          "DATETIME subsecond field out of range", &p, &ns));
      const CT ct(p[0], p[1], p[2], p[3], p[4], p[5], ns);
      FAIL_IF(!ValidateCivilDateTime(ct), "invalid DATETIME: " + FmtCivil(ct));
      return CivilToDatetimeVal(ct);
    }
    return ErrArg("DATETIME takes 1, 2, 3, 6, or 7 arguments");
  }
  if (id == SF::kTimestamp) {
    PREP_RANGE(1, 2, "TIMESTAMP takes 1 or 2 arguments");
    CT utc_ct;
    const string tz = av.size() == 2 ? Raw(av[1]) : DefTz();
    if (IsTs(av[0])) {
      LET(CT, ct, ToCivil(av[0]));
      if (av.size() == 2) {
        LET(int, u, (TzOff(tz, &ct, true)));
        (void)u;
      }
      utc_ct = ct;
    } else if (IsDat(av[0]) || IsDt(av[0])) {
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
    return CivilToTimestampVal(utc_ct);
  }
  if (id == SF::kTime) {
    TRY(CheckArityMsg(av, 1, 4, "TIME takes 1 to 4 arguments"));
    NULL_IF(av[0].IsNull());
    if (av.size() == 1) {
      RET_IF(IsTm(av[0]), av[0]);
      if (IsDt(av[0]) || IsTs(av[0])) {
        LET(CT, ct, ToCivil(av[0]));
        LET(CT, l, ZoneToDefVal(av[0], ct));
        return CivilToTimeVal(l);
      }
      string s = Raw(av[0]);
      CT ct;
      if (ParseCivilTime(s, &ct)) {
        LET(CT, u, (ZoneToUtc(s, ct)));
        LET(CT, l, (ZoneToDef(s, u)));
        return CivilToTimeVal(l);
      }
      if (const size_t sp = s.find_first_of(" T"); sp != kNpos) {
        s.erase(0, sp + 1);
      }
      if (const size_t tzp = s.find_first_of("+-Zz"); tzp != kNpos) {
        s.resize(tzp);
      }
      FAIL_IF(!ParseCivilTime(s, &ct), "invalid TIME string: " + Raw(av[0]));
      return CivilToTimeVal(ct);
    }
    if (av.size() == 2) {
      NULL_IF(av[1].IsNull());
      LET(CT, base, ToCivil(av[0]));
      LET(CT, ct, ShiftTz(base, Raw(av[1]), true));
      return CivilToTimeVal(ct);
    }
    array<int, 3> p{};
    int64_t sub = 0;
    TRY(ParseBoundedInts<3>(av, {0, 0, 0}, {23, 59, 59},
                            "TIME field out of range",
                            "TIME subsecond field out of range", &p, &sub));
    return CivilToTimeVal(CT(1970, 1, 1, p[0], p[1], p[2], sub));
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
    IntervalValue iv;
    if (IsIv(av[0])) {
      iv = av[0].AsInterval();
    } else {
      LET(IntervalValue, parsed, IntervalValue::TryParse(Raw(av[0])));
      iv = parsed;
    }
    LET(IntervalValue, j,
        id == SF::kJustifyHours
            ? iv.TryJustifyHours()
            : (id == SF::kJustifyDays ? iv.TryJustifyDays()
                                      : iv.TryJustifyInterval()));
    return Value::Interval(j);
  }
  *handled = false;
  return Value();
}
ValOr EvalGenerateArrayOrSeries(const Vals& av, bool is_series) {
  const char* lbl = is_series ? "GENERATE_SERIES" : "GENERATE_ARRAY";
  PREPR(2, 3, lbl);
  for (const auto& v : av) {
    TRY(ReqArg(IsInt(v) || IsDbl(v), lbl, "numeric arguments"));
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
    FAIL_IF(IsNegInt(av[0]) || IsNegInt(av[1]),
            string(lbl) + " UINT64 bounds must be nonnegative");
    return GenerateIntegralSequence(Uv(av[0]), Uv(av[1]), Uv(step), desc,
                                    "UINT64", lbl, false);
  }
  return GenerateIntegralSequence(Iv(av[0]), Iv(av[1]), Iv(step), desc, "INT64",
                                  lbl, is_series);
}
ValOr EvalInternalQuantified(const Vals& av) {
  TRY(CheckArity(av, 4, "quantified comparison"));
  Value test_v = av[0], arr = av[1];
  const string op = Raw(av[2]), mode = Raw(av[3]);
  const bool is_any = (mode == "ANY" || mode == "SOME");
  RET_IF(arr.IsNull(), Value(int64_t{is_any ? 0 : 1}));
  if (!arr.IsArray()) {
    const string et(ElementSqlTypeName(arr.type));
    arr = Value::Array({std::move(arr)}, et.empty() ? "INT64" : et);
  }
  static constexpr array<pair<SV, BO>, 7> kOps{
      {{"=", BO::kEquals},
       {"!=", BO::kNotEquals},
       {"<>", BO::kNotEquals},
       {"<", BO::kLessThan},
       {"<=", BO::kLessThanEquals},
       {">", BO::kGreaterThan},
       {">=", BO::kGreaterThanEquals}}};
  optional<BO> bop;
  for (const auto& [k, v] : kOps) {
    if (op == k) {
      bop = v;
      break;
    }
  }
  FAIL_IF(!bop, "quantified comparison: unsupported operator " + op);
  const bool any_ci = test_v.IsCaseInsensitive() ||
                      std::ranges::any_of(Elems(arr), [](const Value& e) {
                        return e.IsCaseInsensitive();
                      });
  if (any_ci && IsStr(test_v)) {
    auto fold = [](const Value& x) {
      return IsStr(x) ? Value(FoldCase(Sv(x))).WithCollation(x.Collation()) : x;
    };
    Vals folded;
    folded.reserve(Elems(arr).size());
    for (const Value& el : Elems(arr)) {
      folded.push_back(fold(el));
    }
    arr = Value::Array(std::move(folded), arr.ArrayElementSqlType());
    test_v = fold(test_v);
  }
  bool saw_true = false, saw_null = false;
  for (const Value& el : Elems(arr)) {
    bool is_null = false, matched = false;
    if (In(*bop, BO::kEquals, BO::kNotEquals)) {
      LET(int, tri, ThreeValuedEqualsBuiltin(test_v, el));
      is_null = tri < 0;
      matched = *bop == BO::kEquals ? tri == 1 : tri == 0;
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
    TRY(ReqArg(arr.IsArray(), "ARRAY_CONCAT", "ARRAY arguments"));
    const auto& els = Elems(arr);
    string at = arr.ArrayElementSqlType();
    at = at.empty() ? FirstElemType(els, true) : std::move(at);
    if (!els.empty() && !at.empty()) {
      string ac = canon_type(at);
      if (!has_type) {
        elem_type = at;
        canon = std::move(ac);
        has_type = true;
      } else {
        FAIL_IF(canon != ac,
                "ARRAY_CONCAT arguments must have matching element types");
      }
    } else if (!has_type && elem_type.empty() && !at.empty()) {
      elem_type = at;
    }
    merged.insert(merged.end(), els.begin(), els.end());
  }
  return Value::Array(std::move(merged), std::move(elem_type));
}
ValOr EvalArrayAndEncodingBuiltin(const string& name, const Vals& av, SF id,
                                  bool* handled) {
  *handled = true;
  if (In(id, SF::kMd5, SF::kSha1, SF::kSha256, SF::kSha512,
         SF::kFarmFingerprint)) {
    PREP(1, name);
    TRY(CheckTextKind(av[0], name, false, false));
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
      u = (u && *u) ? u : platform::GetEnv("LOGNAME");
      return (u && *u) ? string(u) : string("tinylamb");
    }();
    return Value(string(kUser));
  }
  if (In(id, SF::kParseJson, SF::kToJson)) {
    PREP(1, name);
    if (id == SF::kParseJson) {
      FAIL_IF(!IsStr(av[0]), "PARSE_JSON requires a string argument");
      FAIL_IF(!json_text::IsValid(Sv(av[0])), "Parsed JSON is invalid");
      return Value(string(Sv(av[0]))).WithJson();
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
  RET_IF(id == SF::kInternalQuantified, EvalInternalQuantified(av));
  if (In(id, SF::kArrayElementOffset, SF::kArrayElementOrdinal,
         SF::kArrayElementSafeOffset, SF::kArrayElementSafeOrdinal)) {
    PREP(2, "array element access");
    TRY(ReqArg(av[0].IsArray(), "array element access", "an array"));
    FAIL_IF(!IsInt(av[1]) || av[1].IsUnsigned(), "array index requires INT64");
    const auto& els = Elems(av[0]);
    const bool ord =
        In(id, SF::kArrayElementOrdinal, SF::kArrayElementSafeOrdinal);
    const int64_t req = Iv(av[1]), idx = ord ? (req > 0 ? req - 1 : -1) : req;
    RET_IF(idx < 0 || std::cmp_greater_equal(idx, els.size()),
           In(id, SF::kArrayElementSafeOffset, SF::kArrayElementSafeOrdinal)
               ? ValOr(Value())
               : ErrArg("Array index " + to_string(req) + " is out of bounds"));
    return els[ToSz(idx)];
  }
  if (id == SF::kArrayLength) {
    PREP(1, "ARRAY_LENGTH");
    TRY(ReqArg(av[0].IsArray(), "ARRAY_LENGTH", "an array"));
    return Value(ToI64(Elems(av[0]).size()));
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
    TRY(ReqArg(av[0].IsArray(), name, "an array"));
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
    return Value::Array(b < e ? Vals(els.begin() + b, els.begin() + e) : Vals{},
                        arr.ArrayElementSqlType());
  }
  if (id == SF::kArrayIsDistinct) {
    PREP(1, "ARRAY_IS_DISTINCT");
    TRY(ReqArg(av[0].IsArray(), "ARRAY_IS_DISTINCT", "an array"));
    const auto& els = Elems(av[0]);
    for (size_t i = 0; i < els.size(); ++i) {
      for (size_t j = i + 1; j < els.size(); ++j) {
        const Value &a = els[i], &b = els[j];
        if (a.IsNull() || b.IsNull()) {
          RET_IF(a.IsNull() && b.IsNull(), Value(int64_t{0}));
        } else if (IsDbl(a) && IsDbl(b) && isnan(Dv(a)) && isnan(Dv(b))) {
          return Value(int64_t{0});
        } else {
          LET(Value, cmp, EvalBin(BO::kEquals, a, b));
          RET_IF(cmp.Truthy(), Value(int64_t{0}));
        }
      }
    }
    return Value(int64_t{1});
  }
  if (In(id, SF::kArrayIncludes, SF::kArrayIncludesAny,
         SF::kArrayIncludesAll)) {
    PREP(2, name);
    TRY(ReqArg(av[0].IsArray() && (id == SF::kArrayIncludes || av[1].IsArray()),
               name, "ARRAY arguments"));
    const auto& hay = Elems(av[0]);
    auto has = [&](const Value& w) -> StatusOr<bool> {
      for (const Value& el : hay) {
        if (!el.IsNull()) {
          LET(Value, cmp, EvalBin(BO::kEquals, el, w));
          RET_IF(cmp.Truthy(), true);
        }
      }
      return false;
    };
    if (id == SF::kArrayIncludes) {
      LET(bool, f, has(av[1]));
      return Value(f);
    }
    const bool any_m = id == SF::kArrayIncludesAny;
    bool matched = !any_m;
    for (const Value& w : Elems(av[1])) {
      if (w.IsNull()) {
        matched &= any_m;
      } else {
        LET(bool, f, has(w));
        RET_IF(any_m ? f : !f, Value(any_m));
      }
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
  if (TextEncoding::Encodes(id) || TextEncoding::Decodes(id)) {
    PREP(1, AsciiToUpper(name));
    if (id == SF::kSafeConvertBytesToString)
      TRY(CheckTextKind(av[0], "SAFE_CONVERT_BYTES_TO_STRING", true, false));
    FAIL_IF(id == SF::kToHex && !IsByt(av[0]) && !IsStr(av[0]),
            "TO_HEX requires BYTES or STRING");
    string storage;
    LET(TextEncoding, text, TextEncoding::Prepare(id, RawV(av[0], storage)));
    string out(text.Size(), '\0');
    text.WriteTo(out.data());
    return MakeTextVal(std::move(out), TextEncoding::Decodes(id));
  }
  if (id == SF::kArrayReverse) {
    PREP(1, "ARRAY_REVERSE");
    TRY(ReqArg(av[0].IsArray(), "ARRAY_REVERSE", "an ARRAY argument"));
    return Value::Array(Vals(Elems(av[0]).rbegin(), Elems(av[0]).rend()),
                        av[0].ArrayElementSqlType());
  }
  if (id == SF::kEuclideanDistance) {
    PREP(2, "EUCLIDEAN_DISTANCE");
    TRY(ReqArg(av[0].IsArray() && av[1].IsArray(), "EUCLIDEAN_DISTANCE",
               "ARRAY arguments"));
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
      if (IsStr(v) && IsWrapped(Sv(v), '{', '}')) {
        const auto ms =
            SplitJsonObjectMembers(string(Sv(v).substr(1, Sv(v).size() - 2)));
        Value parsed;
        if (!ms.empty() && JsonTextToValue(ms.back().second, &parsed) &&
            !parsed.IsNull()) {
          RET_IF(auto n = as_num(parsed), *n);
        }
      }
      return ErrArg("EUCLIDEAN_DISTANCE requires numeric array elements");
    };
    double tot = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
      LET(double, ca, coord(a[i]));
      LET(double, cb, coord(b[i]));
      tot += (ca - cb) * (ca - cb);
    }
    return Value(std::sqrt(tot));
  }
  if (id == SF::kElement) {
    PREP(1, "ELEMENT");
    TRY(ReqArg(av[0].IsArray(), "ELEMENT", "an ARRAY argument"));
    const auto& els = Elems(av[0]);
    FAIL_IF(els.empty(), "ELEMENT requires a non-empty array");
    FAIL_IF(els.size() != 1, "ELEMENT requires exactly one array element");
    return els.front();
  }
  *handled = false;
  return Value();
}

StatusOr<Value> TryExtractSketchQuantilesImpl(
    const Value& sketch, int64_t number, std::optional<uint8_t> expected_tc);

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
  if (id == SF::kHllCountExtract) {
    if (av.size() != 1) {
      return ErrArg("HLL_COUNT.EXTRACT requires 1 argument");
    }
    const Value& sketch = av[0];
    if (sketch.IsNull()) {
      return Value(int64_t{0});
    }
    const string_view bytes =
        (sketch.type == VT::kVarChar || sketch.type == VT::kBytes)
            ? string_view(sketch.value.varchar_value)
            : string_view();
    if (bytes.size() % 2 != 0 || bytes.size() < 44) {
      return ErrArg("Invalid sketch in HLL_COUNT.EXTRACT");
    }
    string raw(bytes.size() / 2, '\0');
    for (size_t i = 0; i < bytes.size(); i += 2) {
      uint8_t byte = 0;
      const char* p = bytes.data() + i;
      if (auto [end, ec] = std::from_chars(p, p + 2, byte, 16);
          ec != std::errc{} || end != p + 2) {
        return ErrArg("Invalid sketch in HLL_COUNT.EXTRACT");
      }
      raw[i / 2] = static_cast<char>(byte);
    }
    string_view sv(raw);
    if (!sv.starts_with("TLHX1") || sv.size() < 22) {
      return ErrArg("Invalid sketch in HLL_COUNT.EXTRACT");
    }
    sv.remove_prefix(6);  // magic (5) + typecode (1)
    sv.remove_prefix(8);  // precision (8)
    uint64_t cnt_le = 0;
    std::memcpy(&cnt_le, sv.data(), 8);
    sv.remove_prefix(8);
    const uint64_t cnt = le64toh(cnt_le);
    for (uint64_t i = 0; i < cnt; ++i) {
      if (sv.size() < 4) {
        return ErrArg("Invalid sketch in HLL_COUNT.EXTRACT");
      }
      uint32_t len_le = 0;
      std::memcpy(&len_le, sv.data(), 4);
      sv.remove_prefix(4);
      const uint32_t len = le32toh(len_le);
      if (len > sv.size()) {
        return ErrArg("Invalid sketch in HLL_COUNT.EXTRACT");
      }
      sv.remove_prefix(len);
    }
    return Value(static_cast<int64_t>(cnt));
  }
  // Only the plain EXTRACT_{INT64,UINT64,DOUBLE} forms are implemented;
  // EXTRACT_POINT_* / EXTRACT_RELATIVE_RANK_* must not silently alias them.
  if (name == "kll_quantiles.extract_int64" ||
      name == "kll_quantiles.extract_uint64" ||
      name == "kll_quantiles.extract_double") {
    const uint8_t expected_tc = name == "kll_quantiles.extract_int64"    ? 1U
                                : name == "kll_quantiles.extract_uint64" ? 2U
                                                                         : 3U;
    if (av.size() != 2) {
      return ErrArg("KLL_QUANTILES.EXTRACT requires 2 arguments");
    }
    const Value& number = av[1];
    if (number.IsNull()) {
      return ErrArg(
          "The second argument to KLL_QUANTILES.EXTRACT must be positive");
    }
    if (!IsInt(number)) {
      return ErrArg(
          "The second argument to KLL_QUANTILES.EXTRACT must be an INT64");
    }
    if (number.IsUnsigned()) {
      const uint64_t u = Uv(number);
      if (u == 0) {
        return ErrArg(
            "The second argument to KLL_QUANTILES.EXTRACT must be positive");
      }
      if (u > static_cast<uint64_t>(kMaxKllQuantiles)) {
        return ErrArg(
            "The second argument to KLL_QUANTILES.EXTRACT cannot be greater "
            "than 100000");
      }
      return TryExtractSketchQuantilesImpl(av[0], static_cast<int64_t>(u),
                                           expected_tc);
    }
    return TryExtractSketchQuantilesImpl(av[0], Iv(number), expected_tc);
  }
  RET_IF(auto udf = TryEvaluateSqlScalarFunction(name, av, context),
         std::move(*udf));
  return ErrArg("Function calls are not yet executable: " + name);
}

int HexNibble(char c) noexcept {
  const int lc = ToUc(c) | 32;
  return IsDig(c) ? c - '0' : (lc >= 'a' && lc <= 'f' ? lc - 'a' + 10 : -1);
}

int BaseDigit(char c, bool b64) noexcept {
  if (c >= 'A' && c <= 'Z') return c - 'A';
  if (c >= 'a' && c <= 'z') return c - 'a' + (b64 ? 26 : 0);
  if (!b64) return c >= '2' && c <= '7' ? c - '2' + 26 : -1;
  if (IsDig(c)) return c - '0' + 52;
  return c == '+' ? 62 : c == '/' ? 63 : -1;
}

}  // namespace

namespace {
// Each invalid byte contributes one U+FFFD, including a truncated sequence.
// The sizing and writing passes traverse the same byte boundaries.
size_t RepairUtf8(SV input, char* dst) noexcept {
  size_t invalid = 0;
  for (size_t i = 0; i < input.size();) {
    const auto unit = DecodeUtf8(input, i);
    if (!unit) ++invalid;
    if (dst) {
      const SV part = unit ? input.substr(i, unit->length) : SV("\xEF\xBF\xBD");
      std::memcpy(dst, part.data(), part.size());
      dst += part.size();
    }
    i += unit ? unit->length : 1;
  }
  return invalid;
}
}  // namespace

StatusOr<TextEncoding> TextEncoding::Prepare(SF id, SV in) {
  if (id == SF::kSafeConvertBytesToString) {
    const auto limit = string{}.max_size();
    const size_t invalid = RepairUtf8(in, nullptr);
    if (in.size() > limit || invalid > (limit - in.size()) / 2)
      return Status::kTooBigData;
    return TextEncoding(id, in, in.size() + 2 * invalid);
  }
  if (Encodes(id)) {
    const size_t group = id == SF::kToHex ? 1 : id == SF::kToBase64 ? 3 : 5;
    const size_t width = id == SF::kToHex ? 2 : id == SF::kToBase64 ? 4 : 8;
    const size_t groups = in.size() / group + (in.size() % group != 0);
    if (groups > string{}.max_size() / width) return Status::kTooBigData;
    return TextEncoding(id, in, groups * width);
  }
  if (id == SF::kFromHex) {
    for (size_t i = 0; i < in.size(); ++i) {
      if (HexNibble(in[i]) < 0)
        return ErrArg("FROM_HEX: invalid hex character at offset " +
                      to_string(i) + " in '" + string(in.substr(0, 64)) +
                      (in.size() > 64 ? "...'" : "'"));
    }
    return TextEncoding(id, in, in.size() / 2 + in.size() % 2);
  }
  if (!Decodes(id)) return Status::kCorrupt;
  const bool b64 = id == SF::kFromBase64;
  size_t digits = 0, padding = 0;
  for (char c : in) {
    if (IsSp(c)) continue;
    if (c == '=') {
      if (!b64) break;
      FAIL_IF(++padding > 2, "FROM_BASE64: invalid padding");
      continue;
    }
    FAIL_IF(padding, "FROM_BASE64: invalid character after padding");
    FAIL_IF(BaseDigit(c, b64) < 0,
            b64 ? "FROM_BASE64: invalid character in input"
                : "FROM_BASE32: invalid character in input");
    ++digits;
  }
  FAIL_IF(padding && (digits + padding) % 4, "FROM_BASE64: invalid padding");
  const size_t step = b64 ? 6 : 5;
  return TextEncoding(id, in, (digits / 8) * step + ((digits % 8) * step) / 8);
}

void TextEncoding::WriteTo(char* out) const noexcept {
  if (id_ == SF::kSafeConvertBytesToString) {
    RepairUtf8(input_, out);
    return;
  }
  if (id_ == SF::kToHex) return digest::WriteHex(input_, out);
  if (id_ == SF::kToBase64) return json_text::WriteBase64(input_, out);
  if (id_ == SF::kFromHex) {
    size_t i = 0;
    if (input_.size() % 2) *out++ = ToCh(HexNibble(input_[i++]));
    for (; i < input_.size(); i += 2)
      *out++ = ToCh(HexNibble(input_[i]) * 16 + HexNibble(input_[i + 1]));
    return;
  }
  uint32_t buf = 0;
  int bits = 0;
  if (id_ == SF::kToBase32) {
    static constexpr SV alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    char* const end = out + size_;
    for (char c : input_) {
      buf = (buf << 8) | ToUc(c);
      bits += 8;
      while (bits >= 5) *out++ = alphabet[(buf >> (bits -= 5)) & 31];
    }
    if (bits) *out++ = alphabet[(buf << (5 - bits)) & 31];
    std::fill(out, end, '=');
    return;
  }
  const bool b64 = id_ == SF::kFromBase64;
  const int step = b64 ? 6 : 5;
  for (char c : input_) {
    if (c == '=') break;
    const int digit = BaseDigit(c, b64);
    if (digit < 0) continue;  // Whitespace was validated by Prepare.
    buf = (buf << step) | ToU(digit);
    bits += step;
    if (bits >= 8) *out++ = ToCh((buf >> (bits -= 8)) & 255);
  }
}

StatusOr<PaddedText> PaddedText::Prepare(SV input, bool bytes, int64_t length,
                                         SV pattern, bool left) {
  constexpr auto too_long =
      "Output of LPAD/RPAD exceeds max allowed output size of 1MB";
  FAIL_IF(length < 0,
          "Second argument (output size) for LPAD/RPAD cannot be negative");
  FAIL_IF(std::cmp_greater(length, kMaxGen), too_long);
  if (length == 0) return PaddedText({}, left);
  FAIL_IF(pattern.empty(), "Pattern in LPAD/RPAD cannot be empty");
  const auto units = [bytes](SV s) { return bytes ? s.size() : Utf8Len(s); };
  const auto prefix = [bytes](SV s, size_t count) {
    return bytes ? s.substr(0, count) : Utf8Substr(s, 0, count);
  };
  const size_t total = units(input), target = ToSz(length);
  if (target <= total) return PaddedText(prefix(input, target), left);
  const size_t width = units(pattern);
  FAIL_IF(width == 0, "Pattern in LPAD/RPAD contains no characters");
  PaddedText text(input, left);
  text.pattern_ = pattern;
  text.repeats_ = (target - total) / width;
  text.tail_ = prefix(pattern, (target - total) % width);
  FAIL_IF(input.size() > kMaxGen ||
              text.tail_.size() > kMaxGen - input.size() ||
              (text.repeats_ &&
               pattern.size() > (kMaxGen - input.size() - text.tail_.size()) /
                                    text.repeats_),
          too_long);
  return text;
}

void PaddedText::WriteTo(char* dst) const noexcept {
  auto copy = [&](SV s) {
    if (!s.empty()) {
      std::memcpy(dst, s.data(), s.size());
      dst += s.size();
    }
  };
  if (!left_) copy(input_);
  for (size_t i = 0; i < repeats_; ++i) copy(pattern_);
  copy(tail_);
  if (left_) copy(input_);
}

StatusOr<SV> TrimView(SV input, bool bytes, SF id, optional<SV> cutset) {
  const bool lead = id != SF::kRtrim, trail = id != SF::kLtrim;
  const SV cut = cutset.value_or(kDefaultTrimCutset);
  if (input.empty() || cut.empty()) return input;
  if (!bytes) {
    try {
      return TrimCodePoints(input, cut, lead, trail);
    } catch (...) {
      return StatusFromCurrentException("TRIM cutset evaluation failed");
    }
  }
  const size_t begin = lead ? input.find_first_not_of(cut) : 0;
  const size_t end = trail ? input.find_last_not_of(cut) : input.size() - 1;
  if (begin == kNpos || end == kNpos) return input.substr(0, 0);
  return input.substr(begin, end - begin + 1);
}

StatusOr<SV> SubstringView(SV text, bool bytes, SF id, int64_t start,
                           optional<int64_t> length) {
  const bool byte_fn = id == SF::kByteSubstr;
  if (!byte_fn && id != SF::kSubstr && id != SF::kSubstring) {
    const bool left = In(id, SF::kLeft, SF::kByteLeft, SF::kUtf8Left);
    FAIL_IF(!left && !In(id, SF::kRight, SF::kByteRight, SF::kUtf8Right),
            "Invalid slice function");
    FAIL_INF_IF(start < 0, "Second argument in " +
                               AsciiToUpper(ScalarFunctionName(id)) +
                               "() cannot be negative");
    if (start == 0) return SV{};
    // LEFT is a one-based prefix, RIGHT begins the requested distance
    // from the end. A negative length is rejected before negation.
    length = start;
    start = left ? 1 : -start;
  }
  FAIL_IF(byte_fn && !bytes, "BYTE_SUBSTR argument type mismatch");
  FAIL_IF(length && *length < 0, byte_fn
                                     ? "BYTE_SUBSTR length cannot be negative"
                                     : "SUBSTR length cannot be negative");
  const size_t count = length ? ToSz(*length) : SV::npos;
  RET_IF(start > 0 && std::cmp_greater(start, text.size()), SV{});
  size_t pos = start > 0 ? ToSz(start - 1) : 0;
  if (start < 0) {
    const size_t total = bytes ? text.size() : Utf8Len(text);
    const uint64_t distance = uint64_t{0} - ToU64(start);
    pos = distance >= total ? 0 : total - ToSz(distance);
  }
  if (!bytes) return Utf8Substr(text, pos, count);
  return text.substr(std::min(pos, text.size()), count);
}

StatusOr<optional<SV>> RegexExtractView(SV input, bool bytes, SV pattern,
                                        int64_t position, int64_t occurrence) {
  FAIL_IF(position <= 0 || occurrence <= 0,
          "REGEXP_EXTRACT position and occurrence must be positive");
  const auto start = Utf8ByteStart1Based(input, position, bytes);
  if (!start) return optional<SV>{};
  if (input.empty()) input = "";
  return WithCachedRegex<optional<SV>>(
      pattern, bytes, [&](const regex& re) -> StatusOr<optional<SV>> {
        TRY(CheckSingleRegexGroup(re, "REGEXP_EXTRACT"));
        std::cregex_iterator it(input.data() + *start,
                                input.data() + input.size(), re),
            end;
        while (it != end && occurrence > 1) {
          ++it;
          --occurrence;
        }
        if (it == end) return optional<SV>{};
        const auto& group = (*it)[it->size() > 1 ? 1 : 0];
        if (!group.matched) return optional<SV>{};
        return optional<SV>{SV(group.first, ToSz(group.length()))};
      });
}

ValOr ExecuteSliceBuiltin(SF id, bool is_b, SV hay, SV needle,
                          int64_t position) {
  if (id == SF::kRegexpContains) {
    LET(bool, found, CheckedRegexContains(hay, needle));
    return Value(found);
  }
  if (In(id, SF::kRegexpMatch, SF::kByteRegexpMatch)) {
    if (hay.empty()) hay = "";
    return WithCachedRegex(needle, is_b, [&](const regex& re) {
      return Value(std::regex_match(hay.data(), hay.data() + hay.size(), re));
    });
  }
  if (In(id, SF::kRegexpInstr, SF::kByteRegexpInstr))
    return RegexPosition(hay, is_b, needle, position);
  if (In(id, SF::kLength, SF::kCharLength, SF::kCharacterLength,
         SF::kOctetLength, SF::kByteLength))
    return Value((is_b || In(id, SF::kOctetLength, SF::kByteLength))
                     ? ToI64(hay.size())
                     : Utf8CodePointCountSwar(hay));
  if (In(id, SF::kStrpos, SF::kByteStrpos)) {
    RET_IF(needle.empty(), Value(int64_t{1}));
    size_t pos = hay.find(needle);

    while (!is_b && pos != kNpos && pos > 0 && IsUtf8Cont(hay[pos])) {
      pos = hay.find(needle, pos + 1);
    }
    return Value(pos == kNpos
                     ? int64_t{0}
                     : (is_b ? ToI64(pos)
                             : Utf8CodePointCountSwar(SV(hay).substr(0, pos))) +
                           1);
  }
  if (id == SF::kInstr) return Value(EvalInstrSearch(hay, needle, 1, 1));
  if (id == SF::kContainsSubstr)
    return Value(NfkcCaseFold(hay).find(NfkcCaseFold(needle)) != kNpos);
  if (In(id, SF::kStartsWith, SF::kEndsWith)) {
    return Value(id == SF::kStartsWith ? hay.starts_with(needle)
                                       : hay.ends_with(needle));
  }
  if (In(id, SF::kAscii, SF::kUnicode)) {
    const bool is_a = id == SF::kAscii;
    const SV sv = hay;
    if (is_a) {
      RET_IF(sv.empty(), Value(int64_t{0}));
      FAIL_IF(!is_b && ToUc(sv[0]) > 0x7F,
              "Argument to ASCII is not a structurally valid ASCII string");
      return Value(ToI64(ToUc(sv[0])));
    }
    size_t i = 0;
    while (i < sv.size() && IsUtf8Cont(sv[i])) {
      ++i;
    }
    RET_IF(i >= sv.size(), Value(int64_t{0}));
    const auto lead = ToUc(sv[i]);
    size_t slen = (lead & 0xE0) == 0xC0   ? 2
                  : (lead & 0xF0) == 0xE0 ? 3
                  : (lead & 0xF8) == 0xF0 ? 4
                                          : 1;
    slen = i + slen > sv.size() ? 1 : slen;
    static constexpr array<uint8_t, 5> kMask = {0, 0xFF, 0x1F, 0x0F, 0x07};
    uint32_t code = lead & kMask[slen];
    for (size_t k = 1; k < slen; ++k) {
      code = (code << 6U) | (ToUc(sv[i + k]) & 0x3FU);
    }
    return Value(ToI64(code));
  }
  return Status::kInvalidArgument;
}

ValOr ExecuteDatePartBuiltin(SF id, const Value& input) {
  if (!IsIntegerDatePart(id)) return Status::kInvalidArgument;
  return EvalExtractTemporal(id, {}, {&input, 1});
}

ValOr ExecuteFixedBuiltin(SF id, std::span<const Value> args) {
  // Let the AST helpers decide NULL semantics. DATE_DIFF and DATE_TRUNC
  // default a NULL unit to DAY, whereas LAST_DAY and NEXT_DAY return NULL.
  if (In(id, SF::kDateDiff, SF::kDateTrunc, SF::kNextDay) ||
      (id == SF::kLastDay && args.size() == 2)) {
    if (args.size() != (id == SF::kDateDiff ? 3U : 2U))
      return Status::kInvalidArgument;
    for (const auto& date : args.first(args.size() - 1)) {
      if (!date.IsNull() && !IsDat(date)) return Status::kInvalidArgument;
    }
    const auto& unit = args.back();
    if (!unit.IsNull() && !IsStr(unit)) return Status::kInvalidArgument;
    const auto name = ScalarFunctionName(id);
    if (id == SF::kDateDiff)
      return EvalDatetimeOrTimestampDiff(string(name), args);
    if (id == SF::kDateTrunc) return EvalTemporalTrunc(id, string(name), args);
    return EvalDateMonthOps(id, name, args);
  }
  if (args.empty() || args.size() > 2) return Status::kInvalidArgument;
  if (IsIntegerDatePart(id)) {
    if (args.size() != 1) return Status::kInvalidArgument;
    return ExecuteDatePartBuiltin(id, args.front());
  }
  if (!In(id, SF::kLastDay, SF::kMonthsBetween, SF::kAddMonths, SF::kUnixDate,
          SF::kDateFromUnixDate))
    return ExecuteMathBuiltin(id, args);
  const bool binary = id == SF::kAddMonths || id == SF::kMonthsBetween;
  if (args.size() != (binary ? 2U : 1U)) return Status::kInvalidArgument;
  for (size_t i = 0; i < args.size(); ++i) {
    const auto& arg = args[i];
    if (arg.IsNull()) continue;
    const bool integer =
        id == SF::kDateFromUnixDate || (id == SF::kAddMonths && i == 1);
    if (integer ? !IsInt(arg) || arg.IsUnsigned() : !IsDat(arg))
      return Status::kInvalidArgument;
  }
  if (id == SF::kUnixDate) return EvalUnixDate(args[0]);
  if (id == SF::kDateFromUnixDate) return EvalDateFromUnixDate(args);
  return EvalDateMonthOps(id, ScalarFunctionName(id), args);
}

ValOr ExecuteMathBuiltin(SF id, std::span<const Value> args) {
  if (args.empty() || args.size() > 2) return Status::kInvalidArgument;
  for (const auto& arg : args) {
    if (arg.IsUnsigned() || !(arg.IsNull() || IsNumeric(arg)))
      return Status::kInvalidArgument;
  }
  if (id == SF::kGreatest || id == SF::kLeast)
    return EvalGreatestOrLeast({}, args, id == SF::kGreatest);
  if (id == SF::kRound) return ApplyRoundOrTrunc(args, "ROUND", false);
  if (id == SF::kTrunc || id == SF::kTruncate)
    return ApplyRoundOrTrunc(args, id == SF::kTrunc ? "trunc" : "truncate",
                             true);
  // Supported domain errors use fixed diagnostic labels. A valid typed
  // binding needs neither a registry name lookup nor an argument vector.
  bool found = false;
  auto result = EvalFixedMathTable({}, args, id, &found);
  if (!found) return Status::kInvalidArgument;
  return result;
}

StatusOr<Value> ScalePartialSumAvgBlob(std::string_view blob,
                                       int64_t weight) try {
  using H = PartialSumAvgHeader;
  if (weight < 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "__scale_partial_sum weight must be non-negative");
  }
  H hdr;
  if (!TryDecodePartialSumAvgHeader(blob, &hdr)) {
    return Status::kCorrupt;
  }
  const uint8_t flags = hdr.flags;
  const bool is_uint64 = (flags & H::kFlagUint64) != 0U;
  const bool is_double = (flags & H::kFlagDouble) != 0U;
  const bool is_inf_in = (flags & H::kFlagInfiniteInput) != 0U;
  const bool is_numeric = (flags & H::kFlagNumeric) != 0U;
  const bool has_exact = (flags & H::kFlagHasExact) != 0U;
  const bool is_wide = (flags & H::kFlagWideNumeric) != 0U;
  if ((is_wide && (!is_numeric || is_double)) ||
      (is_uint64 && (is_double || is_numeric)) || (is_double && is_numeric)) {
    return Status::kCorrupt;
  }
  const auto check_new_count = [&](uint64_t uw) -> StatusOr<int64_t> {
    if (uw >
        static_cast<uint64_t>(INT64_MAX) / static_cast<uint64_t>(hdr.count)) {
      return StatusError(StatusCode::kIsInfinity, "aggregate count overflow");
    }
    return static_cast<int64_t>(static_cast<uint64_t>(hdr.count) * uw);
  };
  if (flags == 0U || flags == H::kFlagUint64) {
    if (flags == 0U ? !IsValidSignedInt64Partial(hdr)
                    : !IsValidUint64Partial(hdr)) {
      return Status::kCorrupt;
    }
    if (weight == 0 || hdr.count == 0) {
      return Value();
    }
    if (weight == 1) {
      return Value::Bytes(std::string(blob));
    }
    const auto uw = static_cast<uint64_t>(weight);
    ASSIGN_OR_RETURN(int64_t, new_count, check_new_count(uw));
    platform::Int128 new_total = 0;
    if (__builtin_mul_overflow(
            hdr.int_total, static_cast<platform::Int128>(weight), &new_total)) {
      return StatusError(StatusCode::kIsInfinity, "aggregate count overflow");
    }
    std::string out(H::kByteSize, '\0');
    EncodePartialSumAvgHeader(out.data(), new_count, new_total, flags);
    return Value::Bytes(std::move(out));
  }
  if (is_double) {
    if (!has_exact || hdr.int_total != 0) {
      return Status::kCorrupt;
    }
    ExactF64Sum src;
    std::string_view tail = hdr.tail;
    try {
      if (!src.Read(&tail) || !tail.empty()) {
        return Status::kCorrupt;
      }
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    if (is_inf_in && !src.InfiniteInput()) {
      return Status::kCorrupt;
    }
    if (weight == 0 || hdr.count == 0) {
      return Value();
    }
    if (weight == 1) {
      return Value::Bytes(std::string(blob));
    }
    const auto uw = static_cast<uint64_t>(weight);
    ASSIGN_OR_RETURN(int64_t, new_count, check_new_count(uw));
    ExactF64Sum scaled;
    if (!scaled.TryAddScaled(src, uw)) {
      return Status::kMemoryLimitExceeded;
    }
    try {
      std::string out(H::kByteSize, '\0');
      EncodePartialSumAvgHeader(out.data(), new_count, platform::Int128{0},
                                flags);
      scaled.Append(&out);
      return Value::Bytes(std::move(out));
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
  }
  if (is_numeric) {
    if (has_exact || is_inf_in || hdr.int_total != 0) {
      return Status::kCorrupt;
    }
    constexpr platform::UInt128 kMaxBound = []() consteval {
      platform::UInt128 v = 1;
      for (int i = 0; i < Numeric128::kMaxPrecision; ++i) v *= 10;
      return v;
    }();
    std::array<uint64_t, 6> limbs{};
    uint8_t scale = 0;
    bool neg = false;
    if (is_wide) {
      constexpr size_t kWideBytes = 6U * sizeof(uint64_t) + 2U;
      if (hdr.tail.size() != kWideBytes) {
        return Status::kCorrupt;
      }
      std::memcpy(limbs.data(), hdr.tail.data(), 6U * sizeof(uint64_t));
      scale = static_cast<uint8_t>(hdr.tail[6U * sizeof(uint64_t)]);
      const auto neg_byte =
          static_cast<uint8_t>(hdr.tail[6U * sizeof(uint64_t) + 1U]);
      const bool zero =
          std::ranges::all_of(limbs, [](uint64_t l) { return l == 0; });
      if (scale > Numeric128::kMaxScale || neg_byte > 1U ||
          (neg_byte == 1U && zero)) {
        return Status::kCorrupt;
      }
      neg = (neg_byte == 1U);
    } else {
      constexpr size_t kCompactBytes = sizeof(int64_t) + sizeof(uint64_t) + 1U;
      if (hdr.tail.size() != kCompactBytes) {
        return Status::kCorrupt;
      }
      int64_t hi = 0;
      uint64_t lo = 0;
      std::memcpy(&hi, hdr.tail.data(), sizeof(hi));
      std::memcpy(&lo, hdr.tail.data() + sizeof(hi), sizeof(lo));
      scale = static_cast<uint8_t>(hdr.tail[sizeof(hi) + sizeof(lo)]);
      const platform::UInt128 bits =
          (static_cast<platform::UInt128>(static_cast<uint64_t>(hi)) << 64) |
          lo;
      neg = hi < 0;
      const platform::UInt128 mag = neg ? (platform::UInt128{0} - bits) : bits;
      if (scale > Numeric128::kMaxScale || mag >= kMaxBound) {
        return Status::kCorrupt;
      }
      neg = neg && mag != 0;
      limbs[0] = static_cast<uint64_t>(mag);
      limbs[1] = static_cast<uint64_t>(mag >> 64);
    }
    if (weight == 0 || hdr.count == 0) {
      return Value();
    }
    if (weight == 1) {
      return Value::Bytes(std::string(blob));
    }
    const auto uw = static_cast<uint64_t>(weight);
    ASSIGN_OR_RETURN(int64_t, new_count, check_new_count(uw));
    platform::UInt128 carry = 0;
    for (uint64_t& limb : limbs) {
      const platform::UInt128 prod = static_cast<platform::UInt128>(limb) *
                                         static_cast<platform::UInt128>(uw) +
                                     carry;
      limb = static_cast<uint64_t>(prod);
      carry = prod >> 64;
    }
    if (carry != 0) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NUMERIC overflow in addition");
    }
    const bool zero =
        std::ranges::all_of(limbs, [](uint64_t l) { return l == 0; });
    if (zero) neg = false;
    const bool fits_compact =
        limbs[2] == 0 && limbs[3] == 0 && limbs[4] == 0 && limbs[5] == 0 &&
        ((static_cast<platform::UInt128>(limbs[1]) << 64) | limbs[0]) <
            kMaxBound;
    if (fits_compact) {
      const platform::UInt128 mag =
          (static_cast<platform::UInt128>(limbs[1]) << 64) | limbs[0];
      const platform::UInt128 tc = neg ? (platform::UInt128{0} - mag) : mag;
      const auto hi = static_cast<int64_t>(static_cast<uint64_t>(tc >> 64));
      const auto lo = static_cast<uint64_t>(tc);
      std::string out(H::kByteSize + sizeof(hi) + sizeof(lo) + 1U, '\0');
      EncodePartialSumAvgHeader(out.data(), new_count, platform::Int128{0},
                                H::kFlagNumeric);
      std::memcpy(out.data() + H::kByteSize, &hi, sizeof(hi));
      std::memcpy(out.data() + H::kByteSize + sizeof(hi), &lo, sizeof(lo));
      out[H::kByteSize + sizeof(hi) + sizeof(lo)] = static_cast<char>(scale);
      return Value::Bytes(std::move(out));
    }
    std::string out(H::kByteSize + 6U * sizeof(uint64_t) + 2U, '\0');
    EncodePartialSumAvgHeader(out.data(), new_count, platform::Int128{0},
                              H::kFlagNumeric | H::kFlagWideNumeric);
    std::memcpy(out.data() + H::kByteSize, limbs.data(), 6U * sizeof(uint64_t));
    out[H::kByteSize + 6U * sizeof(uint64_t)] = static_cast<char>(scale);
    out[H::kByteSize + 6U * sizeof(uint64_t) + 1U] =
        static_cast<char>(neg ? 1U : 0U);
    return Value::Bytes(std::move(out));
  }
  return Status::kCorrupt;
} catch (const std::bad_alloc&) {
  return Status::kMemoryLimitExceeded;
}

ValOr ExecuteFunction(const string& name, const Vals& values) {
  return ExecuteBuiltin(name, values, LookupScalarFunctionId(name));
}
ValOr ExecuteFunctionById(SF id, const string& name, const Vals& values,
                          EvaluationContext* context) {
  return ExecuteBuiltin(name, values, id, context);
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
    return AddOrSubDatetimeOrTimestampInterval(id, base,
                                               args[1]->AsIntervalExpression());
  }
  RET_IF(In(id, SF::kDateBucket, SF::kDatetimeBucket, SF::kTimestampBucket),
         EvaluateTemporalBucket(id, name, args, eval_ctx, eval_fn));
  return ErrArg("Function calls are not yet executable: " + name);
}

namespace {
bool TryIcuCaseMap(SV v, UnicodeCaseMode mode, icu::ByteSink& sink) {
  if (v.empty()) return true;
  if (v.size() > ToSz(kI32Max)) return false;
  UErrorCode err = U_ZERO_ERROR;
  const icu::StringPiece input(v.data(), static_cast<int32_t>(v.size()));
  if (mode == UnicodeCaseMode::kUpper)
    icu::CaseMap::utf8ToUpper("", 0, input, sink, nullptr, err);
  else if (mode == UnicodeCaseMode::kLower)
    icu::CaseMap::utf8ToLower("", 0, input, sink, nullptr, err);
  else
    icu::CaseMap::utf8Fold(0, input, sink, nullptr, err);
  return U_SUCCESS(err);
}
string RunIcuCaseMap(SV v, UnicodeCaseMode mode) {
  string out;
  out.reserve(v.size());
  icu::StringByteSink<string> sink(&out);
  if (!TryIcuCaseMap(v, mode, sink)) {
    out.clear();
    ConvertUnicodeCase(v, mode, {}, false, sink);
  }
  return out;
}
}  // namespace

size_t WriteUnicodeCase(SV v, bool upper, std::span<char> destination) {
  // ICU can expand a code point or decide its case from adjacent input.
  // Use the same whole-string mapping for sizing and writing.
  struct Buffer final : icu::ByteSink {
    explicit Buffer(std::span<char> dst) : output(dst) {}
    void Append(const char* data, int32_t n) override {
      if (n <= 0) return;
      const size_t bytes = ToSz(n);
      if (size <= output.size() && bytes <= output.size() - size)
        std::memcpy(output.data() + size, data, bytes);
      size += bytes;
    }
    std::span<char> output;
    size_t size{};
  } sink(destination);
  const auto mode = upper ? UnicodeCaseMode::kUpper : UnicodeCaseMode::kLower;
  if (!TryIcuCaseMap(v, mode, sink)) {
    sink.size = 0;
    ConvertUnicodeCase(v, mode, {}, false, sink);
  }
  return sink.size;
}

string UnicodeUpper(SV v) { return RunIcuCaseMap(v, UnicodeCaseMode::kUpper); }
string UnicodeLower(SV v) { return RunIcuCaseMap(v, UnicodeCaseMode::kLower); }
string UnicodeCaseFold(SV v) {
  return RunIcuCaseMap(v, UnicodeCaseMode::kFold);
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
  string out;
  out.reserve(value.size());
  icu::StringByteSink<string> sink(&out);
  ConvertUnicodeCase(value, UnicodeCaseMode::kInitcap, delimiters,
                     has_delimiters, sink);
  return out;
}
string FormatFloatingForPrintf(double value, char specifier, int precision,
                               bool alternate_form) {
  int prec = precision < 0 ? 6 : precision;
  char conversion = specifier;
  if (!In(conversion, 'f', 'F', 'e', 'E')) {
    prec = std::max(prec, 1);
    conversion = (specifier == 'G') ? 'G' : 'g';
  }
  auto fmt_v = [=](char* buf, size_t sz) {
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
  const int w = fmt_v(small.data(), small.size());
  RET_IF(w < 0, {});
  RET_IF(ToSz(w) < small.size(), {small.data(), ToSz(w)});
  vector<char> big(ToSz(w) + 1);
  fmt_v(big.data(), big.size());
  return {big.data(), ToSz(w)};
}
bool TryRoundSignedInt64(int64_t v, int64_t digits, bool truncate,
                         int64_t* out) noexcept {
  if (digits >= 0) {
    *out = v;
    return true;
  }
  const uint64_t trunc_digits =
      digits == kI64Min ? ToU64(kI64Max) : uint64_t{0} - ToU64(digits);
  int64_t scale = 1;
  for (uint64_t i = 0; i < trunc_digits; ++i) {
    if (scale > kI64Max / 10) {
      if (!truncate && trunc_digits == 19) {
        const uint64_t mag = v < 0 ? ToU64(-(v + 1)) + 1 : ToU64(v);
        if (mag >= 5'000'000'000'000'000'000ULL) {
          return false;
        }
      }
      *out = 0;
      return true;
    }
    scale *= 10;
  }
  const int64_t rem = v % scale;
  int64_t q = v / scale;
  if (!truncate) {
    if ((v < 0 ? -rem : rem) >= scale / 2) {
      q += v < 0 ? -1 : 1;
    }
    return !__builtin_mul_overflow(q, scale, out);
  }
  *out = q * scale;
  return true;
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
template <typename Fn>
bool TrySto(const string& tok, Fn&& fn, Value* out) {
  try {
    size_t n = 0;
    const auto v = fn(tok, &n);
    RET_IF(n != tok.size(), false);
    *out = Value(v);
    return true;
  } catch (const std::exception&) {
    return false;
  }
}
bool TryJsonU64(SV tok, Value* out) {
  RET_IF(tok.empty() || !std::ranges::all_of(tok, IsDig), false);
  uint64_t v = 0;
  const auto [p, ec] = std::from_chars(tok.data(), tok.data() + tok.size(), v);
  RET_IF(ec != std::errc{} || p != tok.data() + tok.size(), false);
  *out = Value(ToI64(v)).WithUnsigned();
  return true;
}
bool TryParseJsonNumber(SV sv, bool prefer_u64, Value* out) {
  RET_IF(sv.empty(), false);
  RET_IF(prefer_u64 && TryJsonU64(sv, out), true);
  const string tok(sv);
  RET_IF(
      TrySto(
          tok, [](auto& s, size_t* n) { return ToI64(std::stoll(s, n)); }, out),
      true);
  RET_IF(!prefer_u64 && TryJsonU64(sv, out), true);
  return TrySto(tok, [](auto& s, size_t* n) { return std::stod(s, n); }, out);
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
  if (const size_t te = trimmed.find(">[");
      trimmed.starts_with("ARRAY<") && trimmed.back() == ']' && te != kNpos) {
    const string et(trimmed.substr(6, te - 6));
    const SV body = trimmed.substr(te + 2, trimmed.size() - te - 3);
    RET_IF(TrimJson(body).empty(), set(Value::Array({}, et)));
    vector<SV> items;
    RET_IF(!SplitTopLevelCsv(body, true, &items), false);
    Vals els;
    els.reserve(items.size());
    for (const SV item : items) {
      Value el;
      if (item.empty() || item == "NULL" || item == "null") {
        els.emplace_back();
      } else if (IsWrapped(item, '"', '"')) {
        auto s = json_text::DecodeJsonString(item);
        RET_IF(!s, false);
        els.emplace_back(std::move(*s));
      } else if (et == "DATE") {
        ValOr dv = Value::TryDate(item);
        els.emplace_back(dv.HasValue() ? dv.MoveValue() : Value(string(item)));
      } else if (et == "INTERVAL") {
        auto iv = IntervalValue::TryParse(item);
        els.emplace_back(iv.HasValue() ? Value::Interval(iv.Value())
                                       : Value(string(item)));
      } else if (In(SV(et), "TIMESTAMP", "DATETIME", "TIME")) {
        CT ct;
        ValOr tv = Status::kInvalidArgument;
        if (ParseCivilTime(item, &ct)) {
          if (et == "TIMESTAMP") {
            if (auto u = ZoneToUtc(item, ct); u.HasValue()) {
              tv = CivilToTimestampVal(u.Value());
            }
          } else {
            tv = et == "DATETIME" ? CivilToDatetimeVal(ct) : CivilToTimeVal(ct);
          }
        }
        els.emplace_back(tv.HasValue() ? tv.MoveValue() : Value(string(item)));
      } else {
        els.push_back(TryParseJsonNumber(item, et == "UINT64", &el)
                          ? std::move(el)
                          : Value(string(item)));
      }
    }
    return set(Value::Array(std::move(els), et));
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
  RET_IF(
      In(value.type, VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kInterval),
      "\"" + EscapeJsonText(value.AsString()) + "\"");
  RET_IF(IsStr(value) && IsWrapped(Sv(value), '{', '}'), string(Sv(value)));
  RET_IF(IsTextArg(value), "\"" + EscapeJsonText(Sv(value)) + "\"");
  RET_IF(In(value.type, VT::kArray, VT::kStruct),
         json_text::TryToJsonText(value));
  return ErrArg("cannot encode struct member");
}

namespace {
ValOr StructSetAt(const Value& json, const string& path, const Value& new_val,
                  size_t depth) {
  RET_IF(json.IsNull(), json);
  FAIL_IF(depth >= 64, "struct field path exceeds 64 segments");
  const size_t dot = path.find('.');
  const string head = path.substr(0, dot),
               rest = dot == kNpos ? string() : path.substr(dot + 1);
  auto assign_or = [&](const Value& base) -> ValOr {
    return rest.empty() ? ValOr(new_val)
                        : StructSetAt(base, rest, new_val, depth + 1);
  };
  if (json.type == VT::kStruct) {
    auto fields = json.StructFields();
    bool replaced = false;
    for (auto& [k, v] : fields) {
      if (IdentifierEquals(k, head)) {
        replaced = true;
        LET(Value, u, assign_or(v));
        v = std::move(u);
        break;
      }
    }
    if (!replaced) {
      LET(Value, a, assign_or(Value::Struct({})));
      fields.emplace_back(head, std::move(a));
    }
    return Value::Struct(std::move(fields));
  }
  FAIL_IF(!IsStr(json) || !IsWrapped(Sv(json), '{', '}'),
          "struct field assignment requires a STRUCT");
  const string text(Sv(json));
  auto enc_tgt = [&](const string& raw_ex, bool has_ex) -> StatusOr<string> {
    RET_IF(rest.empty(), TryEncodeStructMemberJson(new_val));
    Value nested(string("{}"));
    FAIL_IF(has_ex && !JsonTextToValue(raw_ex, &nested),
            "invalid nested STRUCT member JSON");
    LET(Value, sub, assign_or(nested));
    return TryEncodeStructMemberJson(sub);
  };
  string out = "{";
  bool first = true, replaced = false;
  auto emit = [&](SV k, SV v) {
    out += (first ? "" : ",") + ("\"" + EscapeJsonText(k) + "\":");
    first = false;
    out.append(v);
  };
  for (const auto& [k, vt] :
       SplitJsonObjectMembers(text.substr(1, text.size() - 2))) {
    if (IdentifierEquals(k, head)) {
      replaced = true;
      LET(string, enc, enc_tgt(vt, true));
      emit(k, enc);
    } else {
      emit(k, vt);
    }
  }
  if (!replaced) {
    LET(string, enc, enc_tgt("", false));
    emit(head, enc);
  }
  return Value(out + "}");
}
}  // namespace
ValOr TryStructSetField(const Value& json, const string& path,
                        const Value& new_value) {
  return StructSetAt(json, path, new_value, 0);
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
bool IsRawDatePartTokenArg(SF id, size_t arg_index, const Expression& arg) {
  if (!arg || arg->Type() != TT::kColumnValue) {
    return false;
  }
  const bool tp = In(id, SF::kDateTrunc, SF::kDatetimeTrunc,
                     SF::kTimestampTrunc, SF::kTimeTrunc, SF::kLastDay);
  const bool dp = In(id, SF::kDateDiff, SF::kDatetimeDiff, SF::kTimestampDiff,
                     SF::kTimeDiff);
  return (tp && arg_index == 1) || (dp && arg_index == 2);
}

FunctionCallExpression::FunctionCallExpression(std::string func_name,
                                               std::vector<Expression> args)
    : func_name_(std::move(func_name)), args_(std::move(args)) {
  // ASCII-only lowering: std::tolower follows the global C locale, so a
  // non-C locale could mangle built-in function names (e.g. Turkish 'I').
  std::ranges::transform(func_name_, func_name_.begin(), [](char c) {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
  });
  func_id_ = LookupScalarFunctionId(func_name_);
  for (size_t i = 0; i < args_.size(); ++i) {
    if (IsRawDatePartTokenArg(func_id_, i, args_[i]) &&
        args_[i]->AsColumnValue().GetColumnName().schema.empty()) {
      args_[i] = ConstantValueExp(
          Value(string(args_[i]->AsColumnValue().GetColumnName().name)));
    }
  }
}

std::unordered_set<ColumnName> FunctionCallExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> result;
  for (size_t i = 0; i < args_.size(); ++i) {
    const auto& arg = args_[i];
    if (arg && !IsRawDatePartTokenArg(func_id_, i, arg)) {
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
template <typename EvalArgFn, typename EvalRowStructFn>
ValOr EvalCall(const FunctionCallExpression& call, EvalArgFn&& eval_arg,
               EvalRowStructFn&& eval_rs, const Schema& schema,
               const Schema* right, EvaluationContext* ctx) {
  const SF id = call.FuncId();
  const auto& a = call.Args();
  if (In(id, SF::kDateAdd, SF::kDateSub, SF::kDatetimeAdd, SF::kDatetimeSub,
         SF::kTimestampAdd, SF::kTimestampSub, SF::kTimeAdd, SF::kTimeSub,
         SF::kDateBucket, SF::kDatetimeBucket, SF::kTimestampBucket)) {
    return EvaluateTemporalIntervalFunction(call, eval_arg);
  }
  RET_IF(id == SF::kInternalRowStruct, eval_rs());
  auto prom = [&](size_t s) {
    return IfBranchesPromotedType(a, schema, s, right);
  };
  if (id == SF::kIf) {
    FAIL_IF(a.size() != 3, "IF requires 3 arguments");
    LET(Value, cond, eval_arg(a[0]));
    LET(Value, taken, eval_arg(a[cond.Truthy() ? 1 : 2]));
    return NormalizeIfBranch(std::move(taken), prom(1));
  }
  if (In(id, SF::kIferror, SF::kIserror, SF::kNulliferror)) {
    FAIL_IF(id == SF::kIferror && a.size() != 2,
            "IFERROR requires 2 arguments");
    FAIL_IF(id == SF::kIserror && a.size() != 1, "ISERROR requires 1 argument");
    FAIL_IF(id == SF::kNulliferror && a.size() != 1,
            "NULLIFERROR requires 1 argument");
    auto result = eval_arg(a[0]);
    if (!result.HasValue() && MustAbortEvaluation(result.GetStatus()))
      return result.GetStatus();
    if (id == SF::kIserror) return Value(ToI64(!result.HasValue()));
    if (id == SF::kNulliferror)
      return result.HasValue() ? result.MoveValue() : Value();
    if (result.HasValue())
      return NormalizeIfBranch(result.MoveValue(), prom(0));
    LET(Value, fb, eval_arg(a[1]));
    return NormalizeIfBranch(std::move(fb), prom(0));
  }
  if (In(id, SF::kIfnull, SF::kCoalesce)) {
    FAIL_IF(id == SF::kIfnull && a.size() != 2, "IFNULL requires 2 arguments");
    LET(TT, common, call.CoalesceType(schema, right));
    for (const auto& arg : a) {
      LET(Value, val, eval_arg(arg));
      RET_IF(!val.IsNull(), NormalizeIfBranch(std::move(val), common));
    }
    return Value();
  }
  if (id == SF::kInternalBetween) {
    FAIL_IF(a.size() != 3, "__between requires 3 arguments");
    LET(Value, lhs, eval_arg(a[0]));
    LET(Value, lo, eval_arg(a[1]));
    LET(Value, low, EvalBin(BO::kGreaterThanEquals, lhs, lo));
    RET_IF(!low.IsNull() && IsInt(low) && Iv(low) == 0, Value(int64_t{0}));
    LET(Value, hi, eval_arg(a[2]));
    LET(Value, up, EvalBin(BO::kLessThanEquals, lhs, hi));
    return EvalBin(BO::kAnd, low, up);
  }
  Vals vals;
  vals.reserve(a.size());
  for (const auto& arg : a) {
    if (IsRawDatePartTokenArg(id, vals.size(), arg)) {
      vals.emplace_back(string(arg->AsColumnValue().GetColumnName().name));
      continue;
    }
    LET(Value, val, eval_arg(arg));
    vals.push_back(std::move(val));
  }
  return ExecuteBuiltin(call.FuncName(), vals, id, ctx);
}
template <typename ArgTypeFn>
Type ResolveType(const FunctionCallExpression& call, ArgTypeFn&& eval_arg_t,
                 const Schema& schema, const Schema* right = nullptr) {
  const SF id = call.FuncId();
  const auto& a = call.Args();
  auto try_t = [&](const Expression& arg) -> Type {
    RET_IF(!arg, {TT::kInvalid});
    try {
      return eval_arg_t(arg);
    } catch (const std::exception&) {
      return {TT::kInvalid};
    }
  };
  auto first_t = [&] { return a.empty() ? Type{TT::kInvalid} : try_t(a[0]); };
  static constexpr array<TT, 11> kKindTag{
      TT::kVarChar,   TT::kBigInt,   TT::kDouble, TT::kDate,
      TT::kTimestamp, TT::kDatetime, TT::kTime,   TT::kInterval,
      TT::kArray,     TT::kBytes,    TT::kInvalid};
  static_assert(kKindTag.size() ==
                static_cast<size_t>(ScalarResultKind::kCustom));
  if (const auto sk = ScalarFunctionStaticResult(id);
      sk != ScalarResultKind::kCustom) {
    return {kKindTag[ToSz(sk)]};
  }
  if (id == SF::kDiv) {
    // EvalFixedMathTable returns the exact integer quotient as NUMERIC
    // for a decimal paired with a decimal or an integer.
    if (a.size() == 2) {
      const auto l = try_t(a[0]).GetType(), r = try_t(a[1]).GetType();
      if ((l == TT::kNumeric || r == TT::kNumeric) && l != TT::kDouble &&
          r != TT::kDouble)
        return {TT::kNumeric};
    }
    return {TT::kBigInt};
  }
  if (In(id, SF::kAbs, SF::kSign, SF::kRound, SF::kTrunc, SF::kTruncate,
         SF::kCeil, SF::kCeiling, SF::kFloor, SF::kSafeNegate)) {
    return a.empty() ? Type{TT::kBigInt} : first_t();
  }
  if (In(id, SF::kGreatest, SF::kLeast, SF::kSafeAdd, SF::kSafeSubtract,
         SF::kSafeMultiply, SF::kMod, SF::kSafeDivide)) {
    const bool ext = In(id, SF::kGreatest, SF::kLeast);
    RET_IF(!ext && id != SF::kSafeDivide && a.empty(), {TT::kBigInt});
    Type fv{TT::kInvalid};
    bool num = false;
    for (const auto& arg : a) {
      const Type t = try_t(arg);
      RET_IF(t.GetType() == TT::kDouble, {TT::kDouble});
      num |= (t.GetType() == TT::kNumeric);
      if (fv.GetType() == TT::kInvalid && t.GetType() != TT::kInvalid) {
        fv = t;
      }
    }
    RET_IF(num, {TT::kNumeric});
    return ext ? fv : (id == SF::kSafeDivide ? Type{TT::kDouble} : first_t());
  }
  RET_IF(id == SF::kInternalQuantified, {TT::kBigInt});
  RET_IF(In(id, SF::kInternalGetFieldSafe, SF::kGetField),
         GetFieldResultType(a));
  if (In(id, SF::kCoalesce, SF::kIfnull)) {
    const auto c = call.CoalesceType(schema, right);
    return c.HasValue() ? c.Value() : TT::kInvalid;
  }
  if (id == SF::kNullif) {
    const Type f = first_t();
    return (f.GetType() != TT::kInvalid || a.size() < 2) ? f : try_t(a[1]);
  }
  if (In(id, SF::kIf, SF::kIferror)) {
    const size_t st = id == SF::kIf ? 1 : 0;
    RET_IF(a.size() <= st, {TT::kInvalid});
    if (const TT p = IfBranchesPromotedType(a, schema, st, right);
        p != TT::kInvalid) {
      return {p};
    }
    for (size_t i = st; i < a.size(); ++i) {
      if (const Type t = try_t(a[i]); t.GetType() != TT::kInvalid) {
        return t;
      }
    }
    return {TT::kInvalid};
  }
  RET_IF(In(id, SF::kNulliferror, SF::kDateAdd, SF::kDateSub), first_t());
  // Preserve typed temporal inputs across ADD_MONTHS / DATE_TRUNC /
  // DATE_BUCKET; ADD_MONTHS on plain text keeps its string return.
  if (id == SF::kAddMonths) {
    const TT ft = first_t().GetType();
    RET_IF(ft == TT::kDate || ft == TT::kDatetime, {ft});
  }
  if (In(id, SF::kDateTrunc, SF::kDateBucket)) {
    const TT ft = first_t().GetType();
    RET_IF(ft == TT::kDate || ft == TT::kDatetime || ft == TT::kTimestamp,
           {ft});
    return {TT::kInvalid};
  }
  if (In(id, SF::kRegexpExtract, SF::kRegexpSubstr, SF::kRegexpReplace,
         SF::kReverse, SF::kRepeat, SF::kReplace, SF::kLpad, SF::kRpad,
         SF::kSubstr, SF::kSubstring, SF::kLeft, SF::kRight, SF::kTrim,
         SF::kLtrim, SF::kRtrim, SF::kUpper, SF::kLower))
    return {first_t().GetType() == TT::kBytes ? TT::kBytes : TT::kVarChar};
  if (id == SF::kConcat) {
    bool bytes = false;
    for (const Expression& arg : a) {
      const auto type = try_t(arg).GetType();
      RET_IF(type == TT::kArray, {TT::kArray});
      bytes |= type == TT::kBytes;
    }
    return {bytes ? TT::kBytes : TT::kVarChar};
  }
  return call.FuncName().starts_with("unix_") ? Type{TT::kBigInt}
                                              : Type{TT::kVarChar};
}
}  // namespace

constexpr const char* kEvalFnName = "FunctionCallExpression::Evaluate";
ValOr FunctionCallExpression::TryEvaluate(const Row& row,
                                          const Schema& schema) const {
  return EvalCall(
      *this, [&](const Expression& e) { return e->TryEvaluate(row, schema); },
      [&] { return EvaluateRowStructLiteral(args_, row, schema); }, schema,
      nullptr, nullptr);
}
string FunctionCallExpression::ToString() const {
  std::stringstream ss;
  ss << func_name_ << "(";
  for (size_t i = 0; i < args_.size(); ++i) {
    ss << (i != 0 ? ", " : "");
    if (args_[i]) {
      ss << *args_[i];
    } else {
      ss << "<null>";
    }
  }
  return ss.str() + ")";
}
void FunctionCallExpression::Dump(std::ostream& o) const { o << ToString(); }
ValOr FunctionCallExpression::TryEvaluate(const Row* left,
                                          const Schema& left_schema,
                                          const Row* right,
                                          const Schema& right_schema) const {
  return EvalCall(
      *this,
      [&](const Expression& e) {
        return e->TryEvaluate(left, left_schema, right, right_schema);
      },
      [&] {
        return EvaluateRowStructLiteral(
            args_, (left ? *left : Row()) + (right ? *right : Row()),
            left_schema + right_schema);
      },
      left_schema, &right_schema, nullptr);
}
ValOr FunctionCallExpression::TryEvaluate(const Row& row, const Schema& schema,
                                          EvaluationContext& context) const {
  return EvalCall(
      *this,
      [&](const Expression& e) { return e->TryEvaluate(row, schema, context); },
      [&]() -> ValOr {
        FAIL_IF(args_.size() != 1 || !args_[0],
                "__row_struct requires an alias argument");
        LET(Value, al, args_[0]->TryEvaluate(row, schema, context));
        return EvaluateRowStruct(al, row, schema);
      },
      schema, nullptr, &context);
}
// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
Value FunctionCallExpression::Evaluate(const Row& row,
                                       const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), kEvalFnName);
}
Value FunctionCallExpression::Evaluate(const Row* left,
                                       const Schema& left_schema,
                                       const Row* right,
                                       const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       kEvalFnName);
}
Value FunctionCallExpression::Evaluate(const Row& row, const Schema& schema,
                                       EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context), kEvalFnName);
}
Type FunctionCallExpression::ResultType(const Schema& schema) const {
  return ResolveType(
      *this, [&](const Expression& e) { return e->ResultType(schema); },
      schema);
}
Type FunctionCallExpression::ResultType(const Schema& left_schema,
                                        const Schema& right_schema) const {
  return ResolveType(
      *this,
      [&](const Expression& e) {
        return e->ResultType(left_schema, right_schema);
      },
      left_schema, &right_schema);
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
  for (size_t i = 0; i < args_.size(); ++i) {
    const auto& arg = args_[i];
    FAIL_IF(arg == nullptr, "FUNCTION_CALL has a null argument");
    if (IsRawDatePartTokenArg(func_id_, i, arg)) {
      continue;
    }
    Status s = arg->Validate(context, schema);
    RET_IF(s != Status::kSuccess, s);
  }
  FAIL_IF(args_.size() > ToSz(kI32Max), "FUNCTION_CALL has too many arguments");
  return context.GetOrAddFunction(func_name_, ToInt(args_.size()));
}

bool FunctionCallExpression::IsSafeForSampleEval(int max_depth) const {
  if (max_depth <= 0 || args_.size() > 64 ||
      func_id_ == ScalarFunctionId::kUnknown) {
    return false;
  }
  if (GetFunctionVolatility(func_name_) != Volatility::kImmutable) {
    return false;
  }
  // Reject error-throwing, output-amplifying, and internal proto/quantified
  // helpers during planner-time row-sample evaluation.
  switch (func_id_) {
    case ScalarFunctionId::kError:
    case ScalarFunctionId::kFormat:
    case ScalarFunctionId::kRepeat:
    case ScalarFunctionId::kLpad:
    case ScalarFunctionId::kRpad:
    case ScalarFunctionId::kGenerateArray:
    case ScalarFunctionId::kGenerateDateArray:
    case ScalarFunctionId::kGenerateSeries:
    case ScalarFunctionId::kGenerateTimestampArray:
    case ScalarFunctionId::kInternalCastVector:
    case ScalarFunctionId::kInternalSafeCastVector:
    case ScalarFunctionId::kInternalScalePartialSum:
    case ScalarFunctionId::kInternalQuantified:
    case ScalarFunctionId::kInternalProtoNew:
    case ScalarFunctionId::kInternalProtoSet:
    case ScalarFunctionId::kInternalGetExtension:
    case ScalarFunctionId::kInternalValueTableProto:
    case ScalarFunctionId::kInternalValueTableProtoExisting:
    case ScalarFunctionId::kInternalValueTableValue:
    case ScalarFunctionId::kProtoEnumGuard:
    case ScalarFunctionId::kProtoFieldGuard:
    case ScalarFunctionId::kProtoRepeatedGuard:
      return false;
    default:
      break;
  }
  for (size_t i = 0; i < args_.size(); ++i) {
    const Expression& arg = args_[i];
    if (arg == nullptr) {
      return false;
    }
    if (IsRawDatePartTokenArg(func_id_, i, arg)) {
      continue;
    }
    if (!arg->IsSafeForSampleEval(max_depth - 1)) {
      return false;
    }
  }
  return true;
}

namespace {

StatusOr<Value> TryExtractSketchQuantilesImpl(
    const Value& sketch, int64_t number, std::optional<uint8_t> expected_tc) {
  if (number < 1) {
    return ErrArg(
        "The second argument to KLL_QUANTILES.EXTRACT must be positive");
  }
  if (number > kMaxKllQuantiles) {
    return ErrArg(
        "The second argument to KLL_QUANTILES.EXTRACT cannot be greater than "
        "100000");
  }
  if (sketch.IsNull()) {
    return Value();
  }
  const std::string owned_bytes =
      (sketch.type == ValueType::kVarChar || sketch.type == ValueType::kBytes)
          ? std::string()
          : sketch.AsString();
  const std::string_view bytes =
      (sketch.type == ValueType::kVarChar || sketch.type == ValueType::kBytes)
          ? std::string_view(sketch.value.varchar_value)
          : std::string_view(owned_bytes);
  if (bytes.size() % 2 != 0 || bytes.size() < 44) {
    return ErrArg("Invalid or incompatible sketch");
  }
  std::string raw(bytes.size() / 2, '\0');
  for (size_t i = 0; i < bytes.size(); i += 2) {
    uint8_t byte = 0;
    const char* p = bytes.data() + i;
    if (auto [end, ec] = std::from_chars(p, p + 2, byte, 16);
        ec != std::errc{} || end != p + 2) {
      return ErrArg("Invalid or incompatible sketch");
    }
    raw[i / 2] = static_cast<char>(byte);
  }
  std::string_view sv(raw);
  if (!sv.starts_with("TLHX1") || sv.size() < 22) {
    return ErrArg("Invalid or incompatible sketch");
  }
  sv.remove_prefix(5);
  const uint8_t tc = static_cast<uint8_t>(sv[0]);
  sv.remove_prefix(1);
  if (expected_tc.has_value() && tc != *expected_tc) {
    return ErrArg("Invalid or incompatible sketch");
  }
  uint64_t p_le = 0, cnt_le = 0;
  std::memcpy(&p_le, sv.data(), 8);
  sv.remove_prefix(8);
  std::memcpy(&cnt_le, sv.data(), 8);
  sv.remove_prefix(8);
  const uint64_t cnt = le64toh(cnt_le);
  if (cnt > sv.size() / 4) {
    return ErrArg("Invalid or incompatible sketch");
  }
  std::vector<Value> values;
  values.reserve(static_cast<size_t>(cnt));
  for (uint64_t i = 0; i < cnt; ++i) {
    if (sv.size() < 4) {
      return ErrArg("Invalid or incompatible sketch");
    }
    uint32_t len_le = 0;
    std::memcpy(&len_le, sv.data(), 4);
    sv.remove_prefix(4);
    const uint32_t len = le32toh(len_le);
    if (len > sv.size()) {
      return ErrArg("Invalid or incompatible sketch");
    }
    const std::string_view e = sv.substr(0, len);
    sv.remove_prefix(len);
    if (tc == 1 || tc == 2) {
      if (e.size() != sizeof(int64_t)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      int64_t iv = 0;
      std::memcpy(&iv, e.data(), sizeof(iv));
      // UINT64 sketches store the bit pattern; tag it so values above
      // INT64_MAX sort (and surface) as unsigned.
      values.push_back(tc == 2 ? Value(iv).WithUnsigned() : Value(iv));
    } else if (tc == 3) {
      if (e.size() != sizeof(double)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      double dv = 0;
      std::memcpy(&dv, e.data(), sizeof(dv));
      values.emplace_back(dv);
    } else if (tc == 6) {
      if (e.size() != sizeof(int64_t)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      int64_t dv = 0;
      std::memcpy(&dv, e.data(), sizeof(dv));
      values.push_back(Value::DateFromDays(dv));
    } else if (tc == 7 || tc == 8) {
      int64_t sec = 0;
      int32_t ns = 0;
      if (e.size() != sizeof(sec) + sizeof(ns)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      std::memcpy(&sec, e.data(), sizeof(sec));
      std::memcpy(&ns, e.data() + sizeof(sec), sizeof(ns));
      const TimestampValue ts{.seconds = sec, .nanos = ns, .reserved = 0};
      if (!ts.IsValid()) {
        return ErrArg("Invalid or incompatible sketch");
      }
      values.push_back(tc == 7 ? Value::Timestamp(ts) : Value::Datetime(ts));
    } else if (tc == 9) {
      if (e.size() != sizeof(int64_t)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      int64_t nanos = 0;
      std::memcpy(&nanos, e.data(), sizeof(nanos));
      StatusOr<Value> parsed = Value::TryTimeFromNanos(nanos);
      if (!parsed.HasValue()) {
        return ErrArg("Invalid or incompatible sketch");
      }
      values.push_back(parsed.MoveValue());
    } else if (tc == 10) {
      int64_t months = 0, days = 0, nanos = 0;
      if (e.size() != 3 * sizeof(int64_t)) {
        return ErrArg("Invalid or incompatible sketch");
      }
      std::memcpy(&months, e.data(), sizeof(months));
      std::memcpy(&days, e.data() + sizeof(int64_t), sizeof(days));
      std::memcpy(&nanos, e.data() + (2 * sizeof(int64_t)), sizeof(nanos));
      values.push_back(Value::Interval(
          IntervalValue{.months = months, .days = days, .nanos = nanos}));
    } else {
      values.emplace_back(std::string(e));
    }
  }
  std::sort(values.begin(), values.end(), [](const Value& a, const Value& b) {
    return CompareForOrderBy(a, b) < 0;
  });
  const uint64_t n = static_cast<uint64_t>(values.size());
  const uint64_t num = static_cast<uint64_t>(number);
  std::vector<Value> picked;
  picked.reserve(static_cast<size_t>(num) + 1);
  for (uint64_t i = 0; i <= num; ++i) {
    if (n == 0) {
      picked.emplace_back();
    } else {
      const auto pos =
          static_cast<uint64_t>((static_cast<platform::UInt128>(i) * n) / num);
      picked.push_back(values[static_cast<size_t>(std::min(pos, n - 1))]);
    }
  }
  const char* et = tc == 1    ? "INT64"
                   : tc == 2  ? "UINT64"
                   : tc == 3  ? "DOUBLE"
                   : tc == 6  ? "DATE"
                   : tc == 7  ? "TIMESTAMP"
                   : tc == 8  ? "DATETIME"
                   : tc == 9  ? "TIME"
                   : tc == 10 ? "INTERVAL"
                              : "STRING";
  return Value::Array(std::move(picked), et);
}

}  // namespace

StatusOr<Value> TryExtractSketchQuantiles(const Value& sketch, int64_t number) {
  return TryExtractSketchQuantilesImpl(sketch, number, std::nullopt);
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
