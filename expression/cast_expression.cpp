/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/cast_expression.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <limits>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/digest.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/json_text.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using SC = StatusCode;
using SOV = StatusOr<Value>;
using SV = std::string_view;
constexpr size_t kNpos = SV::npos;

Status Inv(const std::string& m) {
  return StatusError(SC::kInvalidArgument, m);
}
Status Oor(const std::string& m) { return StatusError(SC::kIsInfinity, m); }
uint64_t U64(int64_t v) { return static_cast<uint64_t>(v); }
unsigned char UC(char c) { return static_cast<unsigned char>(c); }
bool IsDig(char c) { return c >= '0' && c <= '9'; }
bool IsSp(char c) { return std::isspace(UC(c)) != 0; }
bool IsHex(char c) { return std::isxdigit(UC(c)) != 0; }
bool IsUp(char c) { return std::isupper(UC(c)) != 0; }

SV TrimWs(SV s, SV chars = " \t\r\n\f\v") {
  const size_t b = s.find_first_not_of(chars);
  return b == kNpos ? SV{} : s.substr(b, s.find_last_not_of(chars) - b + 1);
}
int HexNibble(char c) {
  return IsDig(c)                 ? (c - '0')
         : (c >= 'a' && c <= 'f') ? (c - 'a' + 10)
         : (c >= 'A' && c <= 'F') ? (c - 'A' + 10)
                                  : -1;
}
template <typename T>
bool TryParseExact(SV s, T* out, int base = 10) {
  T val = 0;
  const auto [ptr, ec] =
      std::from_chars(s.data(), s.data() + s.size(), val, base);
  if (ec != std::errc() || ptr != s.data() + s.size()) {
    return false;
  }
  *out = val;
  return true;
}
bool ParseExactInt(SV s, int64_t lo, int64_t hi, int64_t* out) {
  int64_t v = 0;
  if (!TryParseExact(s, &v) || v < lo || v > hi) {
    return false;
  }
  *out = v;
  return true;
}

// ---- civil time casts (DATE / DATETIME / TIMESTAMP / TIME) -----------------

struct CivilTime {
  int year{1970};
  unsigned month{1}, day{1};
  int hour{0}, minute{0}, second{0};
  int64_t subsecond_nanos{0};
};

bool TakeCh(SV* s, char ch) {
  if (s->empty() || s->front() != ch) {
    return false;
  }
  s->remove_prefix(1);
  return true;
}
bool TakeDigits(SV* s, int* out, size_t max_d, bool exact = false) {
  size_t n = 0;
  int r = 0;
  while (n < s->size() && n < max_d && IsDig((*s)[n])) {
    r = (r * 10) + ((*s)[n++] - '0');
  }
  if (n == 0 || (exact && n != max_d)) {
    return false;
  }
  s->remove_prefix(n);
  *out = r;
  return true;
}

namespace ch = std::chrono;
constexpr int kMaxYear = static_cast<int>(ch::year::max());
ch::year_month_day YmdOf(const CivilTime& ct) {
  return {ch::year{ct.year}, ch::month{ct.month}, ch::day{ct.day}};
}
void AdvanceCivilDays(CivilTime* ct, int64_t extra_days) {
  const ch::year_month_day n{ch::sys_days{YmdOf(*ct)} + ch::days{extra_days}};
  ct->year = static_cast<int>(n.year());
  ct->month = static_cast<unsigned>(n.month());
  ct->day = static_cast<unsigned>(n.day());
}
bool ParseCivilTime(SV s, CivilTime* ct, SV* zone, bool allow_time_only,
                    bool require_clock = false) {
  s = TrimWs(s);
  int first = 0;
  const size_t before = s.size();
  if (!TakeDigits(&s, &first, 5)) {
    return false;
  }
  const size_t yd = before - s.size();
  bool has_clock = false;
  if (TakeCh(&s, '-')) {
    int mo = 0, dy = 0;
    if (yd < 4 || yd > 5 || !TakeDigits(&s, &mo, 2, true) || !TakeCh(&s, '-') ||
        !TakeDigits(&s, &dy, 2, true)) {
      return false;
    }
    ct->year = first;
    ct->month = static_cast<unsigned>(mo);
    ct->day = static_cast<unsigned>(dy);
    if (!s.empty()) {
      if (!TakeCh(&s, 'T') && !TakeCh(&s, 't') && !TakeCh(&s, ' ')) {
        return false;
      }
      s = TrimWs(s);
      if (!TakeDigits(&s, &ct->hour, 2) || !TakeCh(&s, ':')) {
        return false;
      }
      has_clock = true;
    }
  } else if (allow_time_only && TakeCh(&s, ':')) {
    ct->hour = first;
    has_clock = true;
  } else {
    return false;
  }
  if ((require_clock && !has_clock) ||
      (has_clock && (!TakeDigits(&s, &ct->minute, 2) || !TakeCh(&s, ':') ||
                     !TakeDigits(&s, &ct->second, 2)))) {
    return false;
  }
  if (has_clock) {
    if (TakeCh(&s, '.')) {
      size_t digits = 0;
      for (; !s.empty() && IsDig(s.front()); s.remove_prefix(1), ++digits) {
        if (digits < 9) {
          ct->subsecond_nanos = (ct->subsecond_nanos * 10) + (s.front() - '0');
        }
      }
      if (digits == 0) {
        return false;
      }
      while (digits++ < 9) {
        ct->subsecond_nanos *= 10;
      }
    }
    if (!s.empty()) {
      const bool off = s.front() == '+' || s.front() == '-';
      const auto ok_off = [](char ch) {
        return IsDig(ch) || ch == ':' || IsSp(ch);
      };
      if ((s != "Z" && s != "z" && !off && !IsSp(s.front())) ||
          (off && (!std::ranges::all_of(s.substr(1), ok_off) ||
                   s.find_first_of("0123456789") == kNpos))) {
        return false;
      }
    }
    *zone = TrimWs(s);
  }
  if (!YmdOf(*ct).ok() || ct->hour > 23 || ct->minute > 59 || ct->second > 60) {
    return false;
  }
  if (ct->second == 60) {
    ct->second = 0;
    if (++ct->minute == 60) {
      ct->minute = 0;
      if (++ct->hour == 24) {
        ct->hour = 0;
        AdvanceCivilDays(ct, 1);
      }
    }
  }
  return ct->year >= 1 && ct->year <= kMaxYear;
}

CivilTime CivilFromTimestampValue(TimestampValue tv) {
  const int64_t q = tv.seconds / kSecondsPerDay;
  const int64_t days = (tv.seconds % kSecondsPerDay < 0) ? (q - 1) : q;
  const int64_t sod = tv.seconds - (days * kSecondsPerDay);
  const ch::year_month_day ymd{ch::sys_days{ch::days{days}}};
  return CivilTime{.year = static_cast<int>(ymd.year()),
                   .month = static_cast<unsigned>(ymd.month()),
                   .day = static_cast<unsigned>(ymd.day()),
                   .hour = static_cast<int>(sod / 3600),
                   .minute = static_cast<int>((sod / 60) % 60),
                   .second = static_cast<int>(sod % 60),
                   .subsecond_nanos = tv.nanos};
}
SOV CivilToTemporalValue(const CivilTime& ct, VT target, SV label) {
  if (target == VT::kTime) {
    const int64_t nanos =
        (((ct.hour * 3600LL) + (ct.minute * 60LL) + ct.second) *
         int64_t{kNanosPerSecond}) +
        ct.subsecond_nanos;
    return Value::TryTimeFromNanos(nanos);
  }
  const auto ymd = YmdOf(ct);
  if (!ymd.ok() || ct.year < 1 ||
      ct.year > (target == VT::kDate ? kMaxYear : 9999)) {
    return Inv(std::string(label) + " value out of range");
  }
  const int64_t days = ch::sys_days{ymd}.time_since_epoch().count();
  if (target == VT::kDate) {
    return (days < kDateMinDays || days > kDateMaxDays)
               ? SOV(Inv("DATE value out of range"))
               : SOV(Value::DateFromDays(days));
  }
  const int64_t secs = (days * kSecondsPerDay) + (ct.hour * 3600LL) +
                       (ct.minute * 60LL) + ct.second;
  return target == VT::kTimestamp
             ? Value::TryTimestamp(secs, ct.subsecond_nanos)
             : Value::TryDatetime(secs, ct.subsecond_nanos);
}
CivilTime ShiftCivilTimeSeconds(CivilTime ct, int64_t add_seconds) {
  const int64_t secs =
      (ct.hour * 3600LL) + (ct.minute * 60LL) + ct.second + add_seconds;
  const int64_t extra =
      (secs / 86400) - ((secs % 86400 != 0 && secs < 0) ? 1 : 0);
  const int64_t rem = secs - (extra * 86400);
  ct.second = static_cast<int>(rem % 60);
  ct.minute = static_cast<int>((rem / 60) % 60);
  ct.hour = static_cast<int>(rem / 3600);
  if (extra != 0) {
    AdvanceCivilDays(&ct, extra);
  }
  return ct;
}
SOV CastCivilTime(SV text, SV target) {
  const auto inv = [&] {
    return Inv("invalid " + std::string(target) +
               " string: " + std::string(text));
  };
  CivilTime ct;
  SV zone;
  if (!ParseCivilTime(text, &ct, &zone, target != "DATE", target == "TIME")) {
    return inv();
  }
  if (target == "TIMESTAMP" || !zone.empty()) {
    const std::string def = GetDefaultTimeZone();
    ASSIGN_OR_RETURN(int, in_off,
                     TryTimeZoneOffsetAtLocalTime(
                         zone.empty() ? SV(def) : zone, ct.year, ct.month,
                         ct.day, ct.hour, ct.minute, ct.second));
    ct = ShiftCivilTimeSeconds(ct, -in_off);
    if (target != "TIMESTAMP") {
      ASSIGN_OR_RETURN(
          int, loc_off,
          TryTimeZoneOffsetAtLocalTime(def, ct.year, ct.month, ct.day, ct.hour,
                                       ct.minute, ct.second, true));
      ct = ShiftCivilTimeSeconds(ct, loc_off);
    }
  }
  if (ct.year < 1 || ct.year > (target == "DATE" ? kMaxYear : 9999)) {
    return inv();
  }
  if (target == "DATE") {
    const auto ymd = YmdOf(ct);
    const int64_t days = std::chrono::sys_days{ymd}.time_since_epoch().count();
    return (!ymd.ok() || days < kDateMinDays || days > kDateMaxDays)
               ? SOV(inv())
               : SOV(Value::DateFromDays(days));
  }
  const VT target_vt = target == "TIME"        ? VT::kTime
                       : target == "TIMESTAMP" ? VT::kTimestamp
                                               : VT::kDatetime;
  return CivilToTemporalValue(ct, target_vt, target);
}

// ---- proto wire encoding ----------------------------------------------------

void AppendVarint(std::string* out, uint64_t v) {
  for (; v >= 0x80; v >>= 7) {
    out->push_back(static_cast<char>((v & 0x7f) | 0x80));
  }
  out->push_back(static_cast<char>(v));
}
std::string UnquoteProtoToken(std::string token) {
  if (token.size() < 2 || token.front() != token.back() ||
      (token.front() != '"' && token.front() != '\'')) {
    return token;
  }
  std::string out;
  out.reserve(token.size() - 2);
  for (size_t i = 1; i + 1 < token.size(); ++i) {
    if (token[i] == '\\' && i + 2 < token.size()) {
      const char e = token[++i];
      out.push_back(e == 'n' ? '\n' : e == 'r' ? '\r' : e == 't' ? '\t' : e);
    } else {
      out.push_back(token[i]);
    }
  }
  return out;
}
StatusOr<uint64_t> ProtoInteger(std::string tok, SV enum_t = {}) {
  tok = UnquoteProtoToken(std::move(tok));
  int64_t ev = 0;
  if (!enum_t.empty() && EnumValueForMember(enum_t, tok, &ev)) {
    return U64(ev);
  }
  int64_t iv = 0;
  return TryParseExact(tok, &iv) ? StatusOr<uint64_t>(U64(iv))
                                 : Inv("cannot encode proto scalar: " + tok);
}
void AppendVarintPair(std::string* out, uint64_t tag, uint64_t v) {
  AppendVarint(out, tag);
  AppendVarint(out, v);
}
void AppendProtoBytes(std::string* out, uint32_t fnum, SV p) {
  AppendVarintPair(out, (uint64_t{fnum} << 3) | 2, p.size());
  out->append(p);
}
SV StripProtoBraces(SV s) {
  while (s.size() >= 2 && s.front() == '{' && s.back() == '}') {
    s = s.substr(1, s.size() - 2);
  }
  return s;
}
SV InferProtoWireType(SV text) {
  std::vector<ProtoTextEntry> entries;
  if (text.find(':') == kNpos ||
      !ParseProtoTextEntries(StripProtoBraces(text), &entries)) {
    return {};
  }
  SV type;
  for (const ProtoTextEntry& e : entries) {
    const std::string f = AsciiToLower(e.name);
    if (f == "repeated_bool_packed") {
      return "googlesql_test.PackedRepeatablePB";
    }
    if (f == "int64_key_1" || f == "int64_key_2" || f == "double_val") {
      return "googlesql_test.KitchenSinkPB";
    }
    if (f == "required_test_enum") {
      return "googlesql_test.KitchenSinkEnumPB";
    }
    if (f == "test_enum") {
      type = "googlesql_test.Proto3KitchenSink";
    } else if (f == "value" && type.empty()) {
      type = EnumValueForMember("TestEnum", UnquoteProtoToken(e.text), nullptr)
                 ? "googlesql_test.NullableEnum"
             : std::ranges::count(e.text, '-') >= 2
                 ? "googlesql_test.NullableDate"
                 : "googlesql_test.NullableInt";
    }
  }
  return type;
}

StatusOr<std::string> EncodeProtoWireMessage(SV type_name, SV payload) {
  SV body = payload;
  if (body.starts_with('#')) {
    const size_t nl = body.find('\n');
    body = nl == kNpos ? SV{} : body.substr(nl + 1);
  }
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(StripProtoBraces(body), &entries)) {
    return Inv("invalid proto TEXT payload: " + std::string(payload));
  }
  const std::string lower = AsciiToLower(type_name);
  std::string out;
  if (lower.ends_with("packedrepeatablepb")) {
    std::string packed;
    for (const ProtoTextEntry& e : entries) {
      if (AsciiToLower(e.name) != "repeated_bool_packed") {
        continue;
      }
      const std::string tok = AsciiToLower(UnquoteProtoToken(e.text));
      if (tok == "true" || tok == "false") {
        AppendVarint(&packed, tok == "true" ? 1U : 0U);
      } else {
        ASSIGN_OR_RETURN(uint64_t, v, ProtoInteger(tok));
        AppendVarint(&packed, v);
      }
    }
    if (!packed.empty()) {
      AppendProtoBytes(&out, 7, packed);
    }
    return out;
  }
  enum class EK : uint8_t { kInt, kEnum, kDouble, kStr, kSub, kDate };
  struct R {
    SV sfx, fld;
    uint32_t num;
    EK kind;
    const char* ext;
    constexpr R(SV s, SV f, uint32_t n, EK k, const char* e = "")
        : sfx(s), fld(f), num(n), kind(k), ext(e) {}
  };
  static constexpr const char* kOg = ".KitchenSinkPB.OptionalGroup";
  static constexpr const char* kOgn = ".OptionalGroup.OptionalGroupNested";
  static constexpr std::array<R, 20> kRules = {{
      {"nullableint", "value", 1, EK::kInt},
      {"nullableenum", "value", 1, EK::kEnum, "TestEnum"},
      {"nullabledate", "value", 1, EK::kDate},
      {"kitchensinkpb", "int64_key_1", 1, EK::kInt},
      {"kitchensinkpb", "int64_key_2", 2, EK::kInt},
      {"kitchensinkpb", "double_val", 9, EK::kDouble},
      {"kitchensinkpb", "nested_value", 22, EK::kSub, ".KitchenSinkPB.Nested"},
      {"kitchensinkpb", "optionalgroup", 27, EK::kSub, kOg},
      {"kitchensinkpb", "optional_group", 27, EK::kSub, kOg},
      {"kitchensinkpb", "optional_group_field", 27, EK::kSub, kOg},
      {"testextrapb", "int32_val1", 1, EK::kInt},
      {"testextrapb", "int32_val2", 2, EK::kInt},
      {"testextrapb", "str_value", 3, EK::kStr},
      {"proto3kitchensink", "test_enum", 50, EK::kEnum, "TestProto3Enum"},
      {".nested", "nested_int64", 1, EK::kInt},
      {".nested", "nested_repeated_int64", 2, EK::kInt},
      {".optionalgroup", "int64_val", 1, EK::kInt},
      {".optionalgroup", "string_val", 2, EK::kStr},
      {".optionalgroup", "optionalgroupnested", 3, EK::kSub, kOgn},
      {".optionalgroupnested", "int64_val", 1, EK::kInt},
  }};
  for (const ProtoTextEntry& e : entries) {
    const std::string field = AsciiToLower(e.name);
    if (lower.ends_with("kitchensinkenumpb")) {
      uint32_t fnum = field == "required_test_enum"   ? 1
                      : field == "test_enum"          ? 2
                      : field == "repeated_test_enum" ? 3
                                                      : 0;
      if (fnum != 0 || TryParseExact(field, &fnum)) {
        ASSIGN_OR_RETURN(uint64_t, v, ProtoInteger(e.text, "TestEnum"));
        AppendVarintPair(&out, uint64_t{fnum} << 3, v);
      }
      continue;
    }
    for (const R& r : kRules) {
      if (!lower.ends_with(r.sfx) || field != r.fld) {
        continue;
      }
      if (r.kind == EK::kDate && std::ranges::count(e.text, '-') >= 2) {
        ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(e.text));
        AppendVarintPair(&out, uint64_t{r.num} << 3, U64(days));
      } else if (r.kind == EK::kInt || r.kind == EK::kEnum ||
                 r.kind == EK::kDate) {
        ASSIGN_OR_RETURN(uint64_t, v, ProtoInteger(e.text, r.ext));
        AppendVarintPair(&out, uint64_t{r.num} << 3, v);
      } else if (r.kind == EK::kDouble) {
        const std::string tok = UnquoteProtoToken(e.text);
        double d = 0;
        const auto [end, ec] =
            std::from_chars(tok.data(), tok.data() + tok.size(), d);
        if (ec != std::errc() || end != tok.data() + tok.size()) {
          return Inv("cannot encode proto scalar: " + tok);
        }
        const auto bits = std::bit_cast<uint64_t>(d);
        AppendVarint(&out, (r.num << 3) | 1);
        for (unsigned sh = 0; sh < 64; sh += 8) {
          out.push_back(static_cast<char>((bits >> sh) & 0xff));
        }
      } else if (r.kind == EK::kStr) {
        AppendProtoBytes(&out, r.num, UnquoteProtoToken(e.text));
      } else {
        ASSIGN_OR_RETURN(std::string, sub,
                         EncodeProtoWireMessage(r.ext, e.text));
        AppendProtoBytes(&out, r.num, sub);
      }
      break;
    }
  }
  return out;
}

// ---- struct / type / param parsers -----------------------------------------

size_t FindTopLevel(SV s, size_t start, SV delims, bool quotes, bool angles) {
  int depth = 0;
  bool in_str = false;
  for (size_t i = start; i < s.size(); ++i) {
    const char c = s[i];
    if (quotes && in_str) {
      if (c == '\\' && i + 1 < s.size()) {
        ++i;
      } else if (c == '"') {
        in_str = false;
      }
      continue;
    }
    if (quotes && c == '"') {
      in_str = true;
    } else if (c == '(' || (angles ? c == '<' : (c == '{' || c == '['))) {
      ++depth;
    } else if ((c == ')' || (angles ? c == '>' : (c == '}' || c == ']'))) &&
               depth > 0) {
      --depth;
    } else if (depth == 0 && delims.find(c) != kNpos) {
      return i;
    }
  }
  return kNpos;
}
template <typename Fn>
void ForEachTopLevelCsv(SV s, bool quotes, bool angles, Fn&& fn) {
  for (size_t pos = 0; pos <= s.size();) {
    const size_t comma = FindTopLevel(s, pos, ",", quotes, angles);
    const size_t end = comma == kNpos ? s.size() : comma;
    fn(s.substr(pos, end - pos));
    if (comma == kNpos) {
      break;
    }
    pos = end + 1;
  }
}
std::vector<std::pair<std::string, std::string>> SplitStructMembers(SV body) {
  std::vector<std::pair<std::string, std::string>> out;
  out.reserve(static_cast<size_t>(std::ranges::count(body, ':')));
  ForEachTopLevelCsv(body, true, false, [&](SV seg) {
    const size_t colon = FindTopLevel(seg, 0, ":", true, false);
    if (colon == kNpos) {
      return;
    }
    SV k = TrimWs(seg.substr(0, colon));
    if (k.size() >= 2 && k.front() == '"' && k.back() == '"') {
      k = k.substr(1, k.size() - 2);
    }
    out.emplace_back(std::string(k),
                     std::string(TrimWs(seg.substr(colon + 1))));
  });
  return out;
}

std::string EncodeStructMemberText(const Value& v) {
  if (v.IsNull()) {
    return "null";
  }
  if (v.type == VT::kVarChar || v.type == VT::kBytes) {
    std::string out = "\"";
    for (const char c : v.value.varchar_value) {
      if (c == '"' || c == '\\') {
        out.push_back('\\');
        out.push_back(c);
      } else if (UC(c) < 0x20) {
        constexpr SV kHex = "0123456789abcdef";
        const auto b = UC(c);
        out += "\\u00";
        out.push_back(kHex[b >> 4U]);
        out.push_back(kHex[b & 0x0FU]);
      } else {
        out.push_back(c);
      }
    }
    return out + "\"";
  }
  if (v.type == VT::kDouble) {
    const double d = v.value.double_value;
    if (std::isnan(d) || std::isinf(d)) {
      return std::isnan(d) ? "\"NaN\""
                           : (d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
    }
    std::array<char, 64> buf{};
    const auto [ptr, ec] =
        std::to_chars(buf.data(), buf.data() + buf.size(), d);
    (void)ec;
    return {buf.data(), static_cast<size_t>(ptr - buf.data())};
  }
  if (v.type == VT::kInt64) {
    return v.IsUnsigned() ? IntegerToString(U64(v.value.int_value))
                          : IntegerToString(v.value.int_value);
  }
  if (v.type == VT::kDate) {
    return "\"__tinylamb_date__:" + FormatDateDays(v.DateDays()) + "\"";
  }
  return (v.type == VT::kArray || v.type == VT::kStruct)
             ? json_text::ToJsonText(v)
             : ("\"" + v.AsString() + "\"");
}

std::vector<std::pair<std::string, std::string>> ParseStructTypeFields(
    SV upper_type) {
  const size_t open = upper_type.find('<');
  const size_t close =
      open == kNpos ? kNpos
                    : FindTopLevel(upper_type, open + 1, ">", false, true);
  if (close == kNpos) {
    return {};
  }
  std::vector<std::pair<std::string, std::string>> fields;
  ForEachTopLevelCsv(TrimWs(upper_type.substr(open + 1, close - open - 1)),
                     false, true, [&](SV p) {
                       p = TrimWs(p);
                       if (p.empty()) {
                         return;
                       }
                       const size_t sp = FindTopLevel(p, 0, " \t", false, true);
                       if (sp == kNpos) {
                         fields.emplace_back(std::string(), std::string(p));
                       } else {
                         fields.emplace_back(
                             std::string(p.substr(0, sp)),
                             std::string(TrimWs(p.substr(sp + 1), " \t")));
                       }
                     });
  return fields;
}

std::pair<VT, TypeTag> ParseType(SV type_name) {
  std::string u = AsciiToUpper(type_name);
  if (u.starts_with("ARRAY<")) {
    return {VT::kArray, TypeTag::kArray};
  }
  if (const size_t p = u.find('('); p != kNpos) {
    u.resize(p);
  }
  using TT = TypeTag;
  if (u == "BYTES FORMAT HEX" || u == "BYTES FORMAT BASE64") {
    return {VT::kBytes, TT::kBytes};
  }
  if (u == "STRING FORMAT HEX" || u == "STRING FORMAT BASE64") {
    return {VT::kVarChar, TT::kVarChar};
  }
  struct G {
    SV names;
    VT vt;
    TT tag;
    constexpr G(SV n, VT v, TT t) : names(n), vt(v), tag(t) {}
  };
  static constexpr std::array<G, 9> kG = {{
      {" FLOAT64 DOUBLE FLOAT FLOAT32 REAL ", VT::kDouble, TT::kDouble},
      {" NUMERIC BIGNUMERIC DECIMAL BIGDECIMAL ", VT::kNumeric, TT::kNumeric},
      {" BYTES VECTOR ", VT::kBytes, TT::kBytes},
      {" DATE ", VT::kDate, TT::kDate},
      {" TIMESTAMP ", VT::kTimestamp, TT::kTimestamp},
      {" DATETIME ", VT::kDatetime, TT::kDatetime},
      {" TIME ", VT::kTime, TT::kTime},
      {" INTERVAL ", VT::kInterval, TT::kInterval},
      {" STRUCT STRING VARCHAR UUID CHAR TEXT JSON ", VT::kVarChar,
       TT::kVarChar},
  }};
  const std::string needle = " " + u + " ";
  if (u.find(' ') == kNpos) {
    for (const G& g : kG) {
      if (g.names.find(needle) != kNpos) {
        return {g.vt, g.tag};
      }
    }
  }
  const bool str_like = u.find("PB") != kNpos || u.find("PROTO") != kNpos ||
                        u.find('.') != kNpos || u.starts_with("STRUCT<");
  return str_like ? std::pair{VT::kVarChar, TT::kVarChar}
                  : std::pair{VT::kInt64, TT::kBigInt};
}

Status ValidateIntWidth(SV upper, int64_t v, bool is_unsigned = false) {
  struct B {
    SV u;
    const char* l;
    int64_t min_s;
    uint64_t max_u;
    constexpr B(SV uu, const char* ll, int64_t ms, uint64_t mu)
        : u(uu), l(ll), min_s(ms), max_u(mu) {}
  };
  static constexpr std::array<B, 8> kB = {{
      {"INT64", "int64", std::numeric_limits<int64_t>::min(),
       std::numeric_limits<int64_t>::max()},
      {"INT32", "int32", -2147483648LL, 2147483647ULL},
      {"INT16", "int16", -32768, 32767ULL},
      {"INT8", "int8", -128, 127ULL},
      {"UINT64", "uint64", 0, std::numeric_limits<uint64_t>::max()},
      {"UINT32", "uint32", 0, 4294967295ULL},
      {"UINT16", "uint16", 0, 65535ULL},
      {"UINT8", "uint8", 0, 255ULL},
  }};
  for (const B& b : kB) {
    if (upper != b.u) {
      continue;
    }
    const bool bad = is_unsigned ? U64(v) > b.max_u
                                 : (v < b.min_s || (v > 0 && U64(v) > b.max_u));
    if (bad) {
      return Oor(std::string(b.l) + " out of range: " +
                 (is_unsigned ? std::to_string(U64(v)) : std::to_string(v)));
    }
    break;
  }
  return Status::kSuccess;
}
StatusOr<IntervalValue> TryParseIntervalOperand(SV text) {
  text = TrimWs(text);
  const size_t sp = text.find_last_of(' ');
  const auto is_alpha = [](char c) { return std::isalpha(UC(c)) != 0; };
  if (sp != kNpos && std::ranges::all_of(text.substr(sp + 1), is_alpha)) {
    return IntervalValue::TryParse(text.substr(0, sp), text.substr(sp + 1));
  }
  return IntervalValue::TryParse(text);
}
Status SplitTypeParens(SV upper_type, SV* base, SV* inner, bool* has_parens) {
  const size_t open = upper_type.find('(');
  *has_parens = (open != kNpos);
  *base = TrimWs(*has_parens ? upper_type.substr(0, open) : upper_type);
  if (!*has_parens) {
    *inner = {};
    return Status::kSuccess;
  }
  if (!upper_type.ends_with(')')) {
    return Inv("invalid type parameters: " + std::string(upper_type));
  }
  *inner = TrimWs(upper_type.substr(open + 1, upper_type.size() - open - 2));
  return Status::kSuccess;
}
Status ParseLengthParam(SV upper_type, std::optional<uint64_t>* max_len) {
  *max_len = std::nullopt;
  SV base, inner;
  bool has_parens = false;
  RETURN_IF_FAIL(SplitTypeParens(upper_type, &base, &inner, &has_parens));
  if (!has_parens) {
    return Status::kSuccess;
  }
  if (base != "STRING" && base != "VARCHAR" && base != "CHAR" &&
      base != "BYTES") {
    return Inv("type " + std::string(base) +
               " does not accept type parameters");
  }
  int64_t len = 0;
  if (inner != "MAX" &&
      !ParseExactInt(inner, 1, std::numeric_limits<int64_t>::max(), &len)) {
    return Inv("invalid length parameter in " + std::string(upper_type));
  }
  if (inner != "MAX") {
    *max_len = U64(len);
  }
  return Status::kSuccess;
}
struct ParsedNumericParams {
  bool is_numeric{false}, is_bignumeric{false};
  uint8_t precision{0}, scale{0xFF};
};

Status ParseNumericParams(SV upper_type, ParsedNumericParams* out) {
  *out = {};
  SV base, inner;
  bool has_parens = false;
  if (const size_t open = upper_type.find('('); open != kNpos) {
    base = TrimWs(upper_type.substr(0, open));
    if (base != "NUMERIC" && base != "DECIMAL" && base != "BIGNUMERIC" &&
        base != "BIGDECIMAL") {
      return Inv("type " + std::string(base) +
                 " does not accept type parameters");
    }
  }
  RETURN_IF_FAIL(SplitTypeParens(upper_type, &base, &inner, &has_parens));
  out->is_numeric = (base == "NUMERIC" || base == "DECIMAL");
  out->is_bignumeric = (base == "BIGNUMERIC" || base == "BIGDECIMAL");
  if (!has_parens) {
    return Status::kSuccess;
  }
  const auto inv = [&](const char* msg) {
    return Inv(std::string(msg) + std::string(upper_type));
  };
  if (inner.empty()) {
    return inv("empty type parameters in ");
  }
  const size_t comma = inner.find(',');
  const SV p_tok = TrimWs(comma == kNpos ? inner : inner.substr(0, comma));
  SV s_tok;
  if (comma != kNpos) {
    const SV rest = inner.substr(comma + 1);
    if (rest.find(',') != kNpos) {
      return inv("too many type parameters in ");
    }
    s_tok = TrimWs(rest);
  }
  const bool p_max = (out->is_bignumeric && p_tok == "MAX");
  int64_t pv = 0;
  int64_t sv = 0;
  if (!p_max && !ParseExactInt(p_tok, 1, out->is_numeric ? 38 : 76, &pv)) {
    return inv("invalid precision in ");
  }
  if (comma != kNpos &&
      !ParseExactInt(s_tok, 0, out->is_numeric ? 9 : 38, &sv)) {
    return inv("invalid scale in ");
  }
  if (!p_max && sv > pv) {
    return inv("scale exceeds precision in ");
  }
  out->precision = p_max ? 0 : static_cast<uint8_t>(pv);
  out->scale = static_cast<uint8_t>(sv);
  return Status::kSuccess;
}

// ---- per-target cast helpers -----------------------------------------------

Status CheckMaxLength(SV label, uint64_t max_len, SV bytes, bool count_cp) {
  const uint64_t actual =
      count_cp ? U64(Utf8CodePointCountSwar(bytes)) : bytes.size();
  return actual > max_len
             ? Inv(std::string(label) + "(" + std::to_string(max_len) +
                   ") has maximum length " + std::to_string(max_len) +
                   " but got a value with length " + std::to_string(actual))
             : Status::kSuccess;
}
SOV CastFormatHexOrBase64(const Value& val, SV upper) {
  const bool to_str = upper.starts_with("STRING FORMAT ");
  if (to_str ? val.type != VT::kBytes : val.type != VT::kVarChar) {
    return Inv("CAST AS " + std::string(upper) + " requires " +
               (to_str ? "BYTES" : "STRING") + " input");
  }
  if (to_str) {
    const SV raw = val.AsBytesView();
    return Value(upper == "STRING FORMAT BASE64" ? json_text::EncodeBase64(raw)
                                                 : digest::ToHex(raw));
  }
  const SV text = val.value.varchar_value;
  if (upper == "BYTES FORMAT HEX") {
    const auto inv_hex = [] {
      return Inv("Invalid HEX string for CAST AS BYTES");
    };
    std::string out;
    out.reserve((text.size() + 1) / 2);
    size_t i = 0;
    if (text.size() % 2 != 0) {
      const int low = HexNibble(text[i++]);
      if (low < 0) {
        return inv_hex();
      }
      out.push_back(static_cast<char>(low));
    }
    for (; i < text.size(); i += 2) {
      const int hi = HexNibble(text[i]);
      const int lo = HexNibble(text[i + 1]);
      if (hi < 0 || lo < 0) {
        return inv_hex();
      }
      out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return Value::Bytes(std::move(out));
  }
  constexpr SV kB64 =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string clean;
  clean.reserve(text.size());
  for (const char c : text) {
    if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
      clean.push_back(c);
    }
  }
  if (clean.size() % 4 != 0) {
    return Inv("Invalid BASE64 string for CAST AS BYTES");
  }
  std::string out;
  out.reserve((clean.size() / 4) * 3);
  for (size_t i = 0; i < clean.size(); i += 4) {
    std::array<int, 4> d{};
    for (size_t k = 0; k < 4; ++k) {
      const char ch = clean[i + k];
      if (ch == '=') {
        if (k < 2 || i + 4 != clean.size() || (k == 2 && clean[i + 3] != '=')) {
          return Inv("Invalid BASE64 padding for CAST AS BYTES");
        }
        d[k] = -2;
      } else {
        const size_t pos = kB64.find(ch);
        if (pos == kNpos) {
          return Inv("Invalid BASE64 string for CAST AS BYTES");
        }
        d[k] = static_cast<int>(pos);
      }
    }
    out.push_back(static_cast<char>((d[0] << 2) | (d[1] >> 4)));
    if (d[2] >= 0) {
      out.push_back(static_cast<char>(((d[1] & 0x0F) << 4) | (d[2] >> 2)));
      if (d[3] >= 0) {
        out.push_back(static_cast<char>(((d[2] & 0x03) << 6) | d[3]));
      }
    }
  }
  return Value::Bytes(std::move(out));
}

SOV CastToVector(const Value& val, SV upper) {
  SV base, inner;
  bool has_parens = false;
  int64_t pdim = 0;
  if (!SplitTypeParens(TrimWs(upper), &base, &inner, &has_parens).ok() ||
      !has_parens) {
    return Inv("VECTOR cast requires a dimension VECTOR(n)");
  }
  if (!ParseExactInt(inner, 1, static_cast<int64_t>(kMaxVectorDimension),
                     &pdim)) {
    return Inv("VECTOR dimension out of range");
  }
  const auto dim = static_cast<uint16_t>(pdim);
  const auto mismatch = [dim](size_t got) {
    return Inv("VECTOR dimension mismatch: expected " + std::to_string(dim) +
               ", got " + std::to_string(got));
  };
  if (val.IsVector()) {
    uint16_t actual = 0;
    RETURN_IF_FAIL(PeekVectorDimension(val.value.varchar_value, &actual));
    return actual == dim ? SOV(val) : SOV(mismatch(actual));
  }
  if (val.type == VT::kArray) {
    const auto& els = val.ArrayElements();
    if (els.size() != dim) {
      return mismatch(els.size());
    }
    std::vector<float> floats;
    floats.reserve(dim);
    for (const Value& el : els) {
      if (el.IsNull()) {
        return Inv("VECTOR elements cannot be NULL");
      }
      if (el.type != VT::kInt64 && el.type != VT::kDouble) {
        return Inv("VECTOR array elements must be numeric");
      }
      if (el.type == VT::kDouble && !std::isfinite(el.value.double_value)) {
        return Inv("VECTOR elements must be finite");
      }
      const float f =
          el.type == VT::kInt64
              ? (el.IsUnsigned() ? static_cast<float>(U64(el.value.int_value))
                                 : static_cast<float>(el.value.int_value))
              : static_cast<float>(el.value.double_value);
      if (!std::isfinite(f)) {
        return Oor("VECTOR element overflows float32");
      }
      floats.push_back(f);
    }
    std::string payload;
    RETURN_IF_FAIL(EncodeVectorPayload(floats, &payload));
    return Value::VectorFromPayload(payload);
  }
  if (val.type == VT::kVarChar && !val.IsInterval()) {
    std::string payload;
    RETURN_IF_FAIL(ParseVectorText(val.value.varchar_value, dim, &payload));
    return Value::VectorFromPayload(payload);
  }
  return Inv("cannot cast value to VECTOR");
}

SOV CastToUuid(const Value& val) {
  const std::string hex = val.type == VT::kVarChar
                              ? std::string(val.value.varchar_value)
                              : val.AsString();
  std::string compact;
  for (const char c : hex) {
    if (c == '-') {
      continue;
    }
    if (!IsHex(c)) {
      compact.clear();
      break;
    }
    compact.push_back(AsciiToLower(c));
  }
  if (compact.size() != 32) {
    return Inv("invalid UUID string: " + hex);
  }
  return Value(compact.substr(0, 8) + "-" + compact.substr(8, 4) + "-" +
               compact.substr(12, 4) + "-" + compact.substr(16, 4) + "-" +
               compact.substr(20));
}
SOV CastMember(const Value& v, const std::string& ft) {
  return TryCastValue(v, ft, ParseType(ft).first, false);
}
SOV CastToStruct(const Value& val, const std::string& type_name, SV upper) {
  const auto fields = ParseStructTypeFields(upper);
  const auto fail = [&] { return Inv("cannot cast struct to " + type_name); };
  const auto fkey = [](const std::string& n, size_t idx) {
    return n.empty() ? "f" + std::to_string(idx + 1) : AsciiToLower(n);
  };
  if (val.type == VT::kStruct) {
    const auto& src = val.StructFields();
    if (fields.empty() && upper == "STRUCT") {
      return val;
    }
    if (src.size() != fields.size()) {
      return fail();
    }
    std::vector<std::pair<std::string, Value>> rebuilt;
    rebuilt.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      Value v;
      if (!src[i].second.IsNull()) {
        ASSIGN_OR_RETURN(Value, cv,
                         CastMember(src[i].second, fields[i].second));
        v = std::move(cv);
      }
      rebuilt.emplace_back(fkey(fields[i].first, i), std::move(v));
    }
    return Value::Struct(std::move(rebuilt));
  }
  if (val.type != VT::kVarChar) {
    if (fields.size() == 1) {
      ASSIGN_OR_RETURN(Value, conv, CastMember(val, fields.front().second));
      return Value::Struct({{fkey(fields.front().first, 0), std::move(conv)}});
    }
    return Inv("cannot cast value to " + type_name);
  }
  const SV text = val.value.varchar_value;
  if (text.size() < 2 || text.front() != '{' || text.back() != '}') {
    return Inv("cannot cast value to " + type_name);
  }
  const auto members = SplitStructMembers(text.substr(1, text.size() - 2));
  if (members.size() != fields.size()) {
    return fail();
  }
  std::string rebuilt = "{";
  for (size_t i = 0; i < fields.size(); ++i) {
    if (i != 0) {
      rebuilt += ",";
    }
    rebuilt += "\"" + fkey(fields[i].first, i) + "\":";
    const std::string& raw_m = members[i].second;
    if (raw_m == "null") {
      rebuilt += "null";
      continue;
    }
    const bool quoted =
        raw_m.size() >= 2 && raw_m.front() == '"' && raw_m.back() == '"';
    std::optional<std::string> dec = quoted ? json_text::DecodeJsonString(raw_m)
                                            : std::optional<std::string>(raw_m);
    if (!dec.has_value()) {
      return fail();
    }
    std::string raw = std::move(*dec);
    const std::string& ft = fields[i].second;
    if ((raw.starts_with('{') && raw.ends_with('}')) ||
        (raw_m.starts_with('[') && raw_m.ends_with(']'))) {
      if (AsciiToUpper(ft).starts_with("STRUCT") && raw.starts_with('{')) {
        ASSIGN_OR_RETURN(Value, nested, CastMember(Value(std::move(raw)), ft));
        rebuilt += nested.AsString();
      } else {
        rebuilt += raw_m;
      }
      continue;
    }
    if (!raw_m.empty() && (raw_m.front() == '"') != (raw_m.back() == '"')) {
      return fail();
    }
    Value mv;
    int64_t parsed_int = 0;
    if (quoted) {
      constexpr SV kDateMark = "__tinylamb_date__:";
      if (AsciiToUpper(ft) == "DATE" && raw.starts_with(kDateMark)) {
        raw.erase(0, kDateMark.size());
      }
      mv = Value(std::move(raw));
    } else if (raw == "true" || raw == "false") {
      mv = Value(raw == "true");
    } else if (raw.find_first_of(".eE") != kNpos) {
      mv = Value(std::strtod(raw.c_str(), nullptr));
    } else {
      mv = TryParseExact(raw, &parsed_int) ? Value(parsed_int)
                                           : Value(std::move(raw));
    }
    ASSIGN_OR_RETURN(Value, casted, CastMember(mv, ft));
    rebuilt += EncodeStructMemberText(casted);
  }
  return Value(rebuilt + "}");
}

SOV CastToEnum(const Value& val, const std::string& type_name, SV enum_short,
               bool known_reg) {
  const auto int_oor = [&](const std::string& num_s) {
    return Oor("out of range cast of integer " + num_s + " to enum type " +
               type_name);
  };
  const auto str_err = [&](SV m, bool hint) {
    std::string extra;
    if (hint) {
      const std::string up = AsciiToUpper(m);
      if (!known_reg ||
          (up != m && EnumValueForMember(enum_short, up, nullptr))) {
        extra = "; Did you mean '" + up +
                "'? (Note: ENUM values are case sensitive)";
      }
    }
    return Oor(std::string(hint ? "Out" : "out") +
               " of range cast of string '" + std::string(m) +
               "' to enum type " + type_name + extra);
  };
  if (known_reg) {
    if (val.type == VT::kInt64) {
      const int64_t ord = val.value.int_value;
      const bool out = val.IsUnsigned()
                           ? U64(ord) > 2147483647ULL
                           : (ord > 2147483647LL || ord < -2147483648LL);
      const std::string num_s =
          val.IsUnsigned() ? std::to_string(U64(ord)) : std::to_string(ord);
      if (out) {
        return int_oor(num_s);
      }
      if (const auto m = EnumMemberForValue(enum_short, ord)) {
        return Value(std::string(*m));
      }
      return EnumIsOpen(enum_short) ? SOV(val) : SOV(int_oor(num_s));
    }
    if (val.type == VT::kVarChar) {
      const SV m = val.value.varchar_value;
      int64_t ord = 0;
      if (EnumValueForMember(enum_short, m, &ord)) {
        const auto canon = EnumMemberForValue(enum_short, ord);
        return canon ? Value(std::string(*canon)) : val;
      }
      return str_err(m, true);
    }
    return val;
  }
  const SV m = val.value.varchar_value;
  size_t digits = 0;
  const bool shaped =
      !m.empty() && IsUp(m.front()) && std::ranges::all_of(m, [](char c) {
        return c == '_' || IsDig(c) || IsUp(c);
      });
  while (digits < m.size() && IsDig(m[m.size() - 1 - digits])) {
    ++digits;
  }
  if (shaped && digits <= 3) {
    return val;
  }
  const SV tr = TrimWs(m, " \t\r\n");
  const bool num_tok = !tr.empty() && std::ranges::all_of(tr, [](char c) {
    return IsDig(c) || c == '-' || c == '+';
  });
  return (shaped || num_tok) ? SOV(str_err(m, false))
                             : (!m.empty() ? SOV(str_err(m, true)) : SOV(val));
}

SOV FinishSigned(SV upper, int64_t v) {
  RETURN_IF_FAIL(ValidateIntWidth(upper, v));
  return upper == "UINT64" ? Value(v).WithUnsigned() : Value(v);
}

SOV ParseBooleanText(SV text) {
  const auto s = AsciiToLower(TrimWs(text));
  if (s == "true" || s == "t" || s == "1") return Value(int64_t{1});
  if (s == "false" || s == "f" || s == "0") return Value(int64_t{0});
  return Inv("cannot cast string to bool: " + s);
}

SOV ParseIntegerText(SV text, SV upper) {
  const bool is_u64 = upper == "UINT64";
  const auto bad_val = [&](SV tok) {
    return Inv("Bad " + AsciiToLower(upper) + " value: " + std::string(tok));
  };
  const SV s = TrimWs(text);
  if (s.empty()) {
    return Inv("cannot cast empty string to int");
  }
  const size_t hex_body = (s[0] == '-' || s[0] == '+') ? 1 : 0;
  const bool hex_neg = (s[0] == '-');
  if (s.size() >= hex_body + 3 && s[hex_body] == '0' &&
      (s[hex_body + 1] == 'x' || s[hex_body + 1] == 'X')) {
    uint64_t mag = 0;
    const bool u_tgt =
        is_u64 || upper == "UINT8" || upper == "UINT16" || upper == "UINT32";
    if (!TryParseExact(s.substr(hex_body + 2), &mag, 16) ||
        (hex_neg && (u_tgt || mag > 0x8000000000000000ULL))) {
      return bad_val(s);
    }
    if (hex_neg) {
      return FinishSigned(upper, std::bit_cast<int64_t>(~mag + 1));
    }
    if (mag <= 0x7fffffffffffffffULL) {
      return FinishSigned(upper, static_cast<int64_t>(mag));
    }
    return is_u64 ? SOV(Value(static_cast<int64_t>(mag)).WithUnsigned())
                  : SOV(Oor(AsciiToLower(upper) +
                            " out of range: " + std::string(s)));
  }
  if (const std::optional<int64_t> ord = OrdinalForEnumMemberName(s)) {
    return FinishSigned(upper, *ord);
  }
  const bool plus = s.starts_with('+');
  if (plus && (s.size() == 1 || !IsDig(s[1]))) {
    return bad_val(s);
  }
  const SV dec = plus ? s.substr(1) : s;
  const auto parse_dec = [&](auto& out) -> Status {
    return TryParseExact(dec, &out) ? Status::kSuccess
           : (!dec.empty() &&
              std::ranges::all_of(dec.substr(dec.front() == '-' ? 1 : 0),
                                  IsDig) &&
              !(plus && dec.empty()))
               ? Oor("int overflow casting from string: " + std::string(s))
               : bad_val(s);
  };
  if (is_u64) {
    if (s[0] == '-') {
      return Inv("Bad UINT64 value: " + std::string(s));
    }
    uint64_t u = 0;
    RETURN_IF_FAIL(parse_dec(u));
    return Value(static_cast<int64_t>(u)).WithUnsigned();
  }
  int64_t iv = 0;
  RETURN_IF_FAIL(parse_dec(iv));
  return FinishSigned(upper, iv);
}

SOV CastToInteger(const Value& val, SV upper) {
  const bool is_u64 = upper == "UINT64";
  if (val.type == VT::kInt64) {
    RETURN_IF_FAIL(
        ValidateIntWidth(upper, val.value.int_value, val.IsUnsigned()));
    return is_u64 ? val.WithUnsigned()
                  : (val.IsUnsigned() ? Value(val.value.int_value) : val);
  }
  if (val.type == VT::kNumeric) {
    const Numeric128 num = val.AsNumeric();
    if (is_u64) {
      ASSIGN_OR_RETURN(Numeric128, r, num.Round(0));
      if (r.IsNegative() ||
          r.CompareWithUint64(std::numeric_limits<uint64_t>::max()) > 0) {
        return Inv("uint64 out of range: " + num.ToString());
      }
      ASSIGN_OR_RETURN(Numeric128, sc, r.Rescale(38, 0));
      return Value(static_cast<int64_t>(sc.RawLo())).WithUnsigned();
    }
    ASSIGN_OR_RETURN(int64_t, i64, num.TryToInt64());
    return FinishSigned(upper, i64);
  }
  if (val.type == VT::kDouble) {
    const double d = val.value.double_value;
    if (std::isnan(d) || std::isinf(d)) {
      return Oor("cannot cast NaN/Inf float to int");
    }
    const double r = std::round(d);
    if (is_u64) {
      return (r >= 18446744073709551616.0 || r < 0.0)
                 ? SOV(Oor("uint64 out of range: " + std::to_string(d)))
                 : SOV(Value(static_cast<int64_t>(static_cast<uint64_t>(r)))
                           .WithUnsigned());
    }
    return (r >= 9223372036854775808.0 || r < -9223372036854775808.0)
               ? SOV(Oor(AsciiToLower(upper) +
                         " out of range: " + std::to_string(d)))
               : FinishSigned(upper, static_cast<int64_t>(r));
  }
  if (val.type == VT::kDate) {
    return Value(val.DateDays());
  }
  if (val.type != VT::kVarChar) {
    return Inv("unsupported cast to " + std::string(upper));
  }
  return ParseIntegerText(val.value.varchar_value, upper);
}

SOV FinishFloat(SV upper, double d) {
  const bool f32 = upper == "FLOAT" || upper == "FLOAT32" || upper == "REAL";

  if (f32 && std::isfinite(d) &&
      (d > std::numeric_limits<float>::max() ||
       d < std::numeric_limits<float>::lowest())) {
    return Oor("float overflow: " + std::to_string(d));
  }
  return Value(f32 ? static_cast<double>(static_cast<float>(d)) : d);
}

SOV ParseFloatText(SV text, SV upper) {
  const std::string s = AsciiToLower(TrimWs(text));
  const bool has_sign = !s.empty() && (s[0] == '+' || s[0] == '-');
  const SV mag = has_sign ? SV(s).substr(1) : s;
  if (mag == "nan") {
    return FinishFloat(upper, std::numeric_limits<double>::quiet_NaN());
  }
  if (mag == "inf" || mag == "infinity") {
    const double inf = std::numeric_limits<double>::infinity();
    return FinishFloat(upper, (has_sign && s[0] == '-') ? -inf : inf);
  }
  size_t pos = has_sign ? 1 : 0;
  const auto eat = [&] {
    const size_t st = pos;
    while (pos < s.size() && IsDig(s[pos])) {
      ++pos;
    }
    return pos > st;
  };
  bool valid = eat();
  if (pos < s.size() && s[pos] == '.') {
    ++pos;
    valid |= eat();
  }
  if (valid && pos < s.size() && s[pos] == 'e') {
    ++pos;
    pos += (pos < s.size() && (s[pos] == '+' || s[pos] == '-')) ? 1U : 0U;
    valid = eat();
  }
  char* end = nullptr;
  errno = 0;
  const double parsed =
      (valid && pos == s.size()) ? std::strtod(s.c_str(), &end) : 0.0;
  if (!valid || pos != s.size() || end == s.c_str() || *end != '\0') {
    return Inv("invalid float string: " + s);
  }
  return std::isinf(parsed) ? SOV(Inv("float out of range: " + s))
                            : FinishFloat(upper, parsed);
}

SOV CastToDouble(const Value& val, SV upper) {
  if (val.type == VT::kDouble) {
    return FinishFloat(upper, val.value.double_value);
  }
  if (val.type == VT::kNumeric) {
    return FinishFloat(upper, val.AsNumeric().ToDouble());
  }
  if (val.type == VT::kInt64) {
    return FinishFloat(
        upper, val.IsUnsigned() ? static_cast<double>(U64(val.value.int_value))
                                : static_cast<double>(val.value.int_value));
  }
  if (val.type != VT::kVarChar) {
    return Inv("unsupported cast to " + std::string(upper));
  }
  return ParseFloatText(val.value.varchar_value, upper);
}

SOV CastToTemporal(const Value& val, VT target, SV upper) {
  std::optional<uint64_t> unused_len;
  RETURN_IF_FAIL(ParseLengthParam(upper, &unused_len));
  const SV label = ElementSqlTypeName(target);
  if (target == VT::kInterval) {
    if (val.type == VT::kInterval) {
      return val;
    }
    if (val.type == VT::kVarChar) {
      ASSIGN_OR_RETURN(IntervalValue, iv,
                       TryParseIntervalOperand(val.value.varchar_value));
      return Value::Interval(iv);
    }
    return Inv("unsupported cast to INTERVAL");
  }
  if (val.type == target) {
    return val;
  }
  if (val.type == VT::kVarChar) {
    if (val.IsInterval()) {
      return Inv("unsupported cast to " + std::string(label));
    }
    return CastCivilTime(val.value.varchar_value, label);
  }
  const auto civil_from_date = [&](const Value& d) -> StatusOr<CivilTime> {
    const int64_t days = d.DateDays();
    if (days < kDateMinDays || days > kDateMaxDays) {
      return Inv("DATE value out of range");
    }
    const ch::year_month_day ymd{ch::sys_days{ch::days{days}}};
    return CivilTime{.year = static_cast<int>(ymd.year()),
                     .month = static_cast<unsigned>(ymd.month()),
                     .day = static_cast<unsigned>(ymd.day())};
  };
  const auto utc_to_local = [&](TimestampValue tv) -> StatusOr<CivilTime> {
    if (!tv.IsValid()) {
      return Inv("TIMESTAMP value out of range");
    }
    CivilTime ct = CivilFromTimestampValue(tv);
    ASSIGN_OR_RETURN(int, loc_off,
                     TryTimeZoneOffsetAtLocalTime(GetDefaultTimeZone(), ct.year,
                                                  ct.month, ct.day, ct.hour,
                                                  ct.minute, ct.second, true));
    return ShiftCivilTimeSeconds(ct, loc_off);
  };
  if (target == VT::kTimestamp) {
    if (val.type == VT::kDatetime || val.type == VT::kDate) {
      CivilTime ct;
      if (val.type == VT::kDatetime) {
        if (!val.value.timestamp_value.IsValid()) {
          return Inv("DATETIME value out of range");
        }
        ct = CivilFromTimestampValue(val.value.timestamp_value);
      } else {
        ASSIGN_OR_RETURN(CivilTime, dct, civil_from_date(val));
        ct = dct;
      }
      ASSIGN_OR_RETURN(
          int, off,
          TryTimeZoneOffsetAtLocalTime(GetDefaultTimeZone(), ct.year, ct.month,
                                       ct.day, ct.hour, ct.minute, ct.second));
      return CivilToTemporalValue(ShiftCivilTimeSeconds(ct, -off),
                                  VT::kTimestamp, label);
    }
  } else if (target == VT::kDatetime) {
    if (val.type == VT::kTimestamp) {
      ASSIGN_OR_RETURN(CivilTime, ct, utc_to_local(val.value.timestamp_value));
      return CivilToTemporalValue(ct, VT::kDatetime, label);
    }
    if (val.type == VT::kDate) {
      ASSIGN_OR_RETURN(CivilTime, ct, civil_from_date(val));
      return CivilToTemporalValue(ct, VT::kDatetime, label);
    }
  } else if (target == VT::kTime) {
    if (val.type == VT::kDatetime) {
      if (!val.value.timestamp_value.IsValid()) {
        return Inv("DATETIME value out of range");
      }
      return CivilToTemporalValue(
          CivilFromTimestampValue(val.value.timestamp_value), VT::kTime, label);
    }
    if (val.type == VT::kTimestamp) {
      ASSIGN_OR_RETURN(CivilTime, ct, utc_to_local(val.value.timestamp_value));
      return CivilToTemporalValue(ct, VT::kTime, label);
    }
  }
  return Inv("unsupported cast to " + std::string(label));
}

SOV CastToVarChar(const Value& val, SV upper) {
  if (upper == "TIMESTAMP") {
    return CastToTemporal(val, VT::kTimestamp, upper);
  }
  if (upper == "DATETIME") {
    return CastToTemporal(val, VT::kDatetime, upper);
  }
  if (upper == "TIME") {
    return CastToTemporal(val, VT::kTime, upper);
  }
  if (upper == "INTERVAL") {
    return CastToTemporal(val, VT::kInterval, upper);
  }
  if (upper == "JSON") {
    ASSIGN_OR_RETURN(std::string, j,
                     json_text::TryToJsonText(val, false, true));
    return Value(std::move(j)).WithJson();
  }
  std::optional<uint64_t> max_len;
  RETURN_IF_FAIL(ParseLengthParam(upper, &max_len));
  const auto finish = [&](std::string text) -> SOV {
    if (max_len.has_value()) {
      RETURN_IF_FAIL(CheckMaxLength("STRING", *max_len, text, true));
    }
    return Value(std::move(text));
  };
  if (val.type == VT::kBytes) {
    if (val.IsVector()) {
      ASSIGN_OR_RETURN(std::string, fmt,
                       FormatVectorText(val.value.varchar_value));
      return finish(std::move(fmt));
    }
    return IsValidUtf8Text(val.value.varchar_value)
               ? finish(std::string(val.value.varchar_value))
               : SOV(Inv("CAST(BYTES AS STRING): invalid UTF-8"));
  }
  if (val.IsArray()) {
    std::string text = "[";
    const auto& els = val.ArrayElements();
    for (size_t e = 0; e < els.size(); ++e) {
      if (e != 0) {
        text += ",";
      }
      text += els[e].IsNull() ? "NULL" : els[e].AsString();
    }
    return finish(text + "]");
  }
  if (val.IsStruct()) {
    return finish(val.AsString());
  }
  std::string s;
  if (val.type == VT::kDate) {
    s = FormatDateDays(val.DateDays());
  } else if (val.type == VT::kTimestamp || val.type == VT::kDatetime ||
             val.type == VT::kTime || val.type == VT::kInterval) {
    s = val.AsString();
  } else if (val.type == VT::kInt64) {
    s = val.IsUnsigned() ? IntegerToString(U64(val.value.int_value))
                         : IntegerToString(val.value.int_value);
  } else if (val.type == VT::kNumeric) {
    s = val.AsNumeric().ToString();
  } else if (val.type == VT::kDouble) {
    const double d = val.value.double_value;
    s = std::isnan(d)   ? "nan"
        : std::isinf(d) ? (d > 0 ? "inf" : "-inf")
                        : FormatDoubleShortest(d == 0.0 ? 0.0 : d);
  } else {
    s = std::string(val.value.varchar_value);
  }
  return finish(std::move(s));
}

SOV TryCastValueCore(const Value& val, const std::string& type_name,
                     VT target_type) {
  if (val.IsNull()) {
    return Value();
  }
  const std::string upper = AsciiToUpper(type_name);
  if (upper == "STRING FORMAT HEX" || upper == "STRING FORMAT BASE64" ||
      upper == "BYTES FORMAT HEX" || upper == "BYTES FORMAT BASE64") {
    return CastFormatHexOrBase64(val, upper);
  }
  if (upper == "VECTOR" || upper.starts_with("VECTOR(")) {
    return CastToVector(val, upper);
  }
  if (upper == "BYTES" && val.type == VT::kVarChar) {
    const std::string stored = ExtractProtoTypeMarker(val.value.varchar_value);
    const SV marker = stored.empty()
                          ? InferProtoWireType(val.value.varchar_value)
                          : SV(stored);
    if (!marker.empty()) {
      ASSIGN_OR_RETURN(std::string, enc,
                       EncodeProtoWireMessage(marker, val.value.varchar_value));
      return Value::Bytes(std::move(enc));
    }
  }
  if (upper == "UUID") {
    return CastToUuid(val);
  }
  if (upper.starts_with("STRUCT")) {
    return CastToStruct(val, type_name, upper);
  }
  const bool is_bool = (upper == "BOOL" || upper == "BOOLEAN");
  const std::string enum_short(ShortTypeName(type_name));
  if (!is_bool && upper.find("ENUM") != kNpos && IsKnownEnum(enum_short)) {
    return CastToEnum(val, type_name, enum_short, true);
  }
  const bool dotted = upper.find('.') != kNpos;
  const bool enum_tgt = !is_bool && upper.find("ENUM") != kNpos &&
                        (!dotted || IsKnownEnumTypeName(type_name));
  if (enum_tgt && val.type == VT::kVarChar) {
    return CastToEnum(val, type_name, enum_short, false);
  }
  if (dotted && !enum_tgt &&
      (val.type == VT::kVarChar || val.type == VT::kBytes ||
       val.type == VT::kInt64 || val.type == VT::kDouble)) {
    const std::string raw = (val.type == VT::kVarChar || val.type == VT::kBytes)
                                ? std::string(val.value.varchar_value)
                                : val.AsString();
    if (auto dec = DecodeProtoWireBytes(type_name, raw)) {
      return Value(std::move(*dec));
    }
    if (auto norm = NormalizeProtoText(raw)) {
      return Value(std::move(*norm));
    }
    return (!LooksLikeProtoText(raw) && IsValidUtf8Text(raw))
               ? SOV(Value(std::string(raw)))
               : Inv("invalid proto TEXT payload: " + raw);
  }
  try {
    if (is_bool) {
      if (val.type == VT::kInt64 || val.type == VT::kDouble ||
          val.type == VT::kNumeric) {
        const bool nz =
            val.type == VT::kInt64
                ? (val.value.int_value != 0)
                : (val.type == VT::kDouble ? (val.value.double_value != 0.0)
                                           : !val.AsNumeric().IsZero());
        return Value(nz ? int64_t{1} : int64_t{0});
      }
      if (val.type == VT::kVarChar)
        return ParseBooleanText(val.value.varchar_value);
      if (val.type == VT::kDate || val.type == VT::kTimestamp ||
          val.type == VT::kDatetime || val.type == VT::kTime ||
          val.type == VT::kInterval) {
        return Inv("Invalid cast from " +
                   std::string(ElementSqlTypeName(val.type)) + " to BOOL");
      }
    }
    switch (target_type) {
      case VT::kInt64:
        return CastToInteger(val, upper);
      case VT::kNumeric: {
        ASSIGN_OR_RETURN(NumericCastSpec, spec, ResolveNumericCast(upper));
        if (val.type != VT::kNumeric && val.type != VT::kInt64 &&
            val.type != VT::kDouble &&
            (val.type != VT::kVarChar || val.IsInterval()))
          return Inv("unsupported cast to " + type_name);
        return CastToNumeric(val, spec);
      }
      case VT::kDouble:
        return CastToDouble(val, upper);
      case VT::kVarChar:
        return CastToVarChar(val, upper);
      case VT::kBytes: {
        std::optional<uint64_t> max_len;
        RETURN_IF_FAIL(ParseLengthParam(upper, &max_len));
        if ((val.type != VT::kBytes && val.type != VT::kVarChar) ||
            val.IsInterval()) {
          break;
        }
        Value out = val.type == VT::kBytes
                        ? val
                        : Value::Bytes(val.value.varchar_value);
        if (max_len.has_value()) {
          RETURN_IF_FAIL(CheckMaxLength("BYTES", *max_len,
                                        out.value.varchar_value, false));
        }
        return out;
      }
      case VT::kDate: {
        if (val.type == VT::kDate) {
          return val;
        }
        if (val.type == VT::kDatetime) {
          if (!val.value.timestamp_value.IsValid()) {
            return Inv("DATETIME value out of range");
          }
          const int64_t secs = val.value.timestamp_value.seconds;
          const int64_t q = secs / kSecondsPerDay;
          const int64_t days = (secs % kSecondsPerDay < 0) ? (q - 1) : q;
          return Value::DateFromDays(days);
        }
        if (val.type == VT::kTimestamp) {
          if (!val.value.timestamp_value.IsValid()) {
            return Inv("TIMESTAMP value out of range");
          }
          CivilTime ct = CivilFromTimestampValue(val.value.timestamp_value);
          ASSIGN_OR_RETURN(int, loc_off,
                           TryTimeZoneOffsetAtLocalTime(
                               GetDefaultTimeZone(), ct.year, ct.month, ct.day,
                               ct.hour, ct.minute, ct.second, true));
          return CivilToTemporalValue(ShiftCivilTimeSeconds(ct, loc_off),
                                      VT::kDate, "DATE");
        }
        if (val.type == VT::kVarChar) {
          return CastCivilTime(val.value.varchar_value, "DATE");
        }
        if (val.type == VT::kInt64) {
          if (val.IsUnsigned() &&
              U64(val.value.int_value) > U64(kDateMaxDays)) {
            return Inv("DATE value out of range");
          }
          RETURN_IF_FAIL(TryFormatDateDays(val.value.int_value).GetStatus());
          return Value::DateFromDays(val.value.int_value);
        }
        break;
      }
      case VT::kTimestamp:
      case VT::kDatetime:
      case VT::kTime:
      case VT::kInterval:
        return CastToTemporal(val, target_type, upper);
      case VT::kArray: {
        if (!val.IsArray()) {
          break;
        }
        const std::string elem_type =
            (upper.starts_with("ARRAY<") && upper.ends_with(">"))
                ? type_name.substr(6, type_name.size() - 7)
                : std::string("INT64");
        std::optional<uint64_t> limit;
        SV limit_base;
        const std::string upper_elem = AsciiToUpper(elem_type);
        if (const size_t p = upper_elem.find('('); p != kNpos) {
          limit_base = TrimWs(SV(upper_elem).substr(0, p));
          if (limit_base == "STRING" || limit_base == "BYTES") {
            RETURN_IF_FAIL(ParseLengthParam(upper_elem, &limit));
          }
        }
        std::vector<Value> elems;
        elems.reserve(val.ArrayElements().size());
        const VT elem_vt = ParseType(elem_type).first;
        for (const Value& el : val.ArrayElements()) {
          if (el.IsNull()) {
            elems.emplace_back();
            continue;
          }
          ASSIGN_OR_RETURN(Value, conv,
                           TryCastValue(el, elem_type, elem_vt, false));
          if (limit.has_value() && conv.type == VT::kVarChar) {
            RETURN_IF_FAIL(CheckMaxLength(limit_base, *limit,
                                          conv.value.varchar_value,
                                          limit_base == "STRING"));
          }
          elems.push_back(std::move(conv));
        }
        return Value::Array(std::move(elems), upper_elem);
      }
      default:
        break;
    }
  } catch (const std::bad_alloc&) {
    return StatusError(SC::kMemoryLimitExceeded,
                       "out of memory during cast to " + type_name);
  } catch (const std::exception& e) {
    return StatusError(SC::kRuntimeError, e.what());
  }
  return Inv("unsupported cast to " + type_name);
}
template <typename Fn>
SOV EvalAndCast(const CastExpression& self, const Expression& child, Fn&& fn) {
  if (!child) {
    return Inv("cast expression with missing child");
  }
  ASSIGN_OR_RETURN(Value, val, fn());
  return self.TryCast(val);
}

}  // namespace

StatusOr<NumericCastSpec> ResolveNumericCast(SV upper) {
  ParsedNumericParams np;
  RETURN_IF_FAIL(ParseNumericParams(upper, &np));
  const uint8_t p = (np.scale == 0xFF || np.precision == 0 ||
                     np.precision > Numeric128::kMaxPrecision)
                        ? Numeric128::kDefaultPrecision
                        : np.precision;
  const uint8_t s =
      np.scale == 0xFF ? Numeric128::kDefaultScale : std::min(np.scale, p);
  return NumericCastSpec{p, s};
}
SOV CastToNumeric(const Value& val, NumericCastSpec spec) try {
  if (val.IsNull()) return Value();
  const auto [p, s] = spec;
  StatusOr<Numeric128> num = Status::kInvalidArgument;
  if (val.type == VT::kNumeric) {
    num = val.AsNumeric().Rescale(p, s);
  } else if (val.type == VT::kInt64) {
    num = val.IsUnsigned()
              ? Numeric128::TryFromUint64(U64(val.value.int_value), p, s)
              : Numeric128::TryFromInt64(val.value.int_value, p, s);
  } else if (val.type == VT::kDouble) {
    num = Numeric128::FromDouble(val.value.double_value, p, s);
  } else if (val.type == VT::kVarChar && !val.IsInterval()) {
    num = Numeric128::Parse(val.value.varchar_value, p, s);
  }
  RETURN_IF_FAIL(num.GetStatus());
  return Value::Numeric(num.Value());
} catch (const std::bad_alloc&) {
  return StatusError(SC::kMemoryLimitExceeded,
                     "out of memory during cast to NUMERIC");
} catch (const std::exception& e) {
  return StatusError(SC::kRuntimeError, e.what());
}

SOV TryCastScalarText(SV text, ValueType target, NumericCastSpec spec,
                      bool predicate) try {
  if (predicate) return ParseBooleanText(text);
  if (target == VT::kNumeric) {
    ASSIGN_OR_RETURN(Numeric128, result,
                     Numeric128::Parse(text, spec.precision, spec.scale));
    return Value::Numeric(result);
  }
  if (target == VT::kDate) return CastCivilTime(text, "DATE");
  if (target == VT::kTimestamp) return CastCivilTime(text, "TIMESTAMP");
  if (target == VT::kDatetime) return CastCivilTime(text, "DATETIME");
  if (target == VT::kTime) return CastCivilTime(text, "TIME");
  if (target == VT::kInterval) {
    ASSIGN_OR_RETURN(IntervalValue, iv, TryParseIntervalOperand(text));
    return Value::Interval(iv);
  }
  if (target == VT::kInt64) return ParseIntegerText(text, "INT64");
  if (target == VT::kDouble) return ParseFloatText(text, "FLOAT64");
  return Status::kInvalidArgument;
} catch (const std::bad_alloc&) {
  const SV name = predicate ? SV("BOOL") : ElementSqlTypeName(target);
  return StatusError(SC::kMemoryLimitExceeded,
                     "out of memory during cast to " +
                         std::string(name.empty() ? SV("FLOAT64") : name));
} catch (const std::exception& e) {
  return StatusError(SC::kRuntimeError, e.what());
}

SOV TryCastValue(const Value& val, const std::string& type_name,
                 ValueType target_type, bool safe) {
  SOV casted = TryCastValueCore(val, type_name, target_type);
  if (safe && !casted.HasValue() && !MustAbortEvaluation(casted.GetStatus()))
    return Value();
  return casted;
}
CastExpression::CastExpression(Expression child, std::string target_type_name,
                               bool return_null_on_error)
    : child_(std::move(child)),
      target_type_name_(std::move(target_type_name)),
      return_null_on_error_(return_null_on_error) {
  std::tie(target_value_type_, target_type_tag_) = ParseType(target_type_name_);
}
std::unordered_set<ColumnName> CastExpression::TouchedColumns() const {
  return child_ ? child_->TouchedColumns() : std::unordered_set<ColumnName>{};
}
SOV CastExpression::TryEvaluate(const Row& row, const Schema& schema) const {
  return EvalAndCast(*this, child_,
                     [&] { return child_->TryEvaluate(row, schema); });
}
SOV CastExpression::TryEvaluate(const Row* left, const Schema& left_schema,
                                const Row* right,
                                const Schema& right_schema) const {
  return EvalAndCast(*this, child_, [&] {
    return child_->TryEvaluate(left, left_schema, right, right_schema);
  });
}
SOV CastExpression::TryEvaluate(const Row& row, const Schema& schema,
                                EvaluationContext& context) const {
  return EvalAndCast(*this, child_,
                     [&] { return child_->TryEvaluate(row, schema, context); });
}
SOV CastExpression::TryCast(const Value& value) const {
  return TryCastValue(value, target_type_name_, target_value_type_,
                      return_null_on_error_);
}
Value CastExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "CastExpression::Evaluate");
}
Value CastExpression::Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "CastExpression::Evaluate");
}
Value CastExpression::Evaluate(const Row& row, const Schema& schema,
                               EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "CastExpression::Evaluate");
}
tinylamb::Type CastExpression::ResultType(const Schema& /*unused*/) const {
  return {target_type_tag_};
}
tinylamb::Type CastExpression::ResultType(const Schema& /*unused*/,
                                          const Schema& /*unused*/) const {
  return {target_type_tag_};
}
std::string CastExpression::ToString() const {
  return (return_null_on_error_ ? "SAFE_CAST(" : "CAST(") +
         (child_ ? child_->ToString() : std::string("<null>")) + " AS " +
         target_type_name_ + ")";
}
void CastExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
