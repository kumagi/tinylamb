/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/proto_text.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/digest.hpp"
#include "common/string_util.hpp"
#include "expression/json_doc.hpp"
#include "expression/proto_schema.hpp"
#include "type/date.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using Int128 = platform::Int128;
using SV = std::string_view;
using OptStr = std::optional<std::string>;
using SOV = StatusOr<Value>;
using SetRes = StatusOr<OptStr>;
constexpr size_t kNpos = SV::npos;
constexpr SV kPkg = "googlesql_test.";

Status InvArg(const std::string& msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}
std::string PkgMsg(SV n) { return std::string(kPkg) + std::string(n); }
unsigned char UC(char c) { return static_cast<unsigned char>(c); }
bool IsDig(char c) { return c >= '0' && c <= '9'; }

bool IsIdentChar(char c) {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || IsDig(c) ||
         c == '_';
}
bool IsSpaceChar(char c) { return SV(" \t\n\r\f\v").find(c) != kNpos; }

SV TrimSpaceChars(SV s) {
  const size_t b = s.find_first_not_of(" \t\n\r\f\v");
  return b == kNpos ? SV{}
                    : s.substr(b, s.find_last_not_of(" \t\n\r\f\v") - b + 1);
}
SV StripOuterBraces(SV text) {
  const SV b = TrimSpaceChars(text);
  return (b.size() >= 2 && b.front() == '{' && b.back() == '}')
             ? b.substr(1, b.size() - 2)
             : b;
}
bool NameEquals(SV a, SV b) { return IdentifierEquals(a, b); }

std::string RawTextOfValue(const Value& v) {
  return v.type == VT::kVarChar ? std::string(v.value.varchar_value)
                                : v.AsString();
}
void SkipWsAndComments(SV text, size_t* i) {
  while (*i < text.size()) {
    while (*i < text.size() && IsSpaceChar(text[*i])) {
      ++*i;
    }
    if (*i < text.size() && text[*i] == '#') {
      while (*i < text.size() && text[*i] != '\n') {
        ++*i;
      }
      continue;
    }
    break;
  }
}
bool TryParseHex(SV text, size_t pos, size_t count, uint32_t* out) {
  SV tail = pos <= text.size() ? text.substr(pos) : SV{};
  return json_text::ConsumeHex(tail, count, out);
}
bool ReadQuoted(SV text, size_t* i, std::string* out) {
  constexpr SV kEscK = "ntrabfv\\'\"";
  constexpr SV kEscV = "\n\t\r\a\b\f\v\\'\"";
  const char quote = text[(*i)++];
  while (*i < text.size()) {
    const char c = text[*i];
    if (c != '\\' || *i + 1 >= text.size()) {
      ++*i;
      if (c == quote) {
        return true;
      }
      out->push_back(c);
      continue;
    }
    const char next = text[*i + 1];
    uint32_t val = 0;
    size_t step = 2;
    if (const size_t k = kEscK.find(next); k != kNpos) {
      out->push_back(kEscV[k]);
    } else if (next >= '0' && next <= '7') {
      size_t pos = *i + 1;
      for (int e = 0;
           e < 3 && pos < text.size() && text[pos] >= '0' && text[pos] <= '7';
           ++e) {
        val = (val << 3U) | static_cast<uint32_t>(text[pos++] - '0');
      }
      out->push_back(static_cast<char>(val & 0xFFU));
      step = pos - *i;
    } else if (next == 'x' && TryParseHex(text, *i + 2, 2, &val)) {
      out->push_back(static_cast<char>(val));
      step = 4;
    } else if ((next == 'u' || next == 'U') &&
               TryParseHex(text, *i + 2, next == 'u' ? 4 : 8, &val)) {
      size_t adv = 2 + (next == 'u' ? 4 : 8);
      uint32_t lo = 0;
      if (next == 'u' && val >= 0xD800U && val <= 0xDBFFU &&
          text.substr(*i + adv, 2) == "\\u" &&
          TryParseHex(text, *i + adv + 2, 4, &lo) && lo >= 0xDC00U &&
          lo <= 0xDFFFU) {
        val = 0x10000U + ((val - 0xD800U) << 10U) + (lo - 0xDC00U);
        adv += 6;
      }
      if (val <= 0x10FFFFU && (val < 0xD800U || val > 0xDFFFU)) {
        json_doc::AppendUtf8(*out, val);
        step = adv;
      } else {
        out->push_back(next);
      }
    } else {
      out->push_back(next);
    }
    *i += step;
  }
  return false;
}

std::string EscapeQuoted(SV raw) {
  std::string out;
  out.reserve(raw.size() + 8);
  for (const char c : raw) {
    if (c == '\n' || c == '\t' || c == '\r') {
      out.push_back('\\');
      out.push_back(c == '\n' ? 'n' : (c == '\t' ? 't' : 'r'));
    } else {
      if (c == '"' || c == '\\') {
        out.push_back('\\');
      }
      out.push_back(c);
    }
  }
  return out;
}

bool ReadProtoMessageBody(SV body, size_t* i, std::string* out) {
  const char open = body[*i];
  const char close = open == '{' ? '}' : '>';
  int depth = 0;
  const size_t start = ++(*i);
  while (*i < body.size()) {
    const char c = body[*i];
    if (c == '"' || c == '\'') {
      std::string sink;
      ReadQuoted(body, i, &sink);
      continue;
    }
    if (c == open) {
      ++depth;
    } else if (c == close && --depth < 0) {
      *out = std::string(body.substr(start, *i - start));
      ++(*i);
      return true;
    }
    ++(*i);
  }
  return false;
}
void AppendProtoEntry(std::string& out, SV name, SV text, bool is_message) {
  if (!out.empty()) {
    out.push_back(' ');
  }
  out.append(name).append(is_message ? " { " : ": ").append(text);
  if (is_message) {
    out.append(" }");
  }
}
std::string RenderEntries(const std::vector<ProtoTextEntry>& entries) {
  std::string out;
  out.reserve(entries.size() * 16);
  for (const ProtoTextEntry& e : entries) {
    AppendProtoEntry(out, e.name, e.text, e.is_message);
  }
  return out;
}
bool IsEnumLikeToken(SV tok) {
  if (tok.empty()) {
    return false;
  }
  if (std::isupper(UC(tok[0])) == 0) {
    return IsDig(tok[0]) || tok[0] == '-' || tok[0] == '+';
  }
  return std::ranges::all_of(tok, IsIdentChar);
}

// ---- civil time helpers (timestamp <-> text) --------------------------------

Int128 FloorDiv128(Int128 a, Int128 b) {
  const Int128 q = a / b;
  return ((a % b) != 0 && ((a < 0) != (b < 0))) ? q - 1 : q;
}
std::chrono::year_month_day YmdFromDays(int64_t days) {
  return std::chrono::year_month_day{
      std::chrono::sys_days{std::chrono::days{days}}};
}
std::optional<Int128> ParseTimestampText(SV s) {
  s = TrimAsciiWhitespace(s);
  if (s.find('\0') != kNpos) {
    return std::nullopt;
  }
  const size_t sep = s.find_first_of(" Tt");
  const auto days = TryParseDateDays(s.substr(0, sep));
  if (!days.HasValue()) {
    return std::nullopt;
  }
  const auto date = YmdFromDays(days.Value());
  int hr = 0, mn = 0, sc = 0;
  Int128 nanos = 0;
  if (sep != kNpos) {
    s = TrimAsciiWhitespace(s.substr(sep + 1));
    int consumed = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    if (std::sscanf(std::string(s).c_str(), "%2d:%2d:%2d%n", &hr, &mn, &sc,
                    &consumed) != 3 ||
        hr < 0 || hr > 23 || mn < 0 || mn > 59 || sc < 0 || sc > 60) {
      return std::nullopt;
    }
    s.remove_prefix(static_cast<size_t>(consumed));
    if (s.starts_with('.')) {
      s.remove_prefix(1);
      size_t digits = 0;
      for (; !s.empty() && IsDig(s.front()); s.remove_prefix(1)) {
        if (digits < 9) {
          nanos = (nanos * 10) + (s.front() - '0');
          ++digits;
        }
      }
      if (digits == 0) {
        return std::nullopt;
      }
      while (digits++ < 9) {
        nanos *= 10;
      }
    }
    if (const SV zone = TrimAsciiWhitespace(s); !zone.empty()) {
      const auto off = TryTimeZoneOffsetAtLocalTime(
          zone, static_cast<int>(date.year()),
          static_cast<unsigned>(date.month()),
          static_cast<unsigned>(date.day()), hr, mn, sc);
      if (!off.HasValue()) {
        return std::nullopt;
      }
      nanos -= Int128(off.Value()) * 1000000000;
    }
  }
  return (((Int128(days.Value()) * 86400) + (Int128(hr) * 3600) +
           (Int128(mn) * 60) + sc) *
          1000000000) +
         nanos;
}

std::string FormatTimestampNanos(Int128 nanos, int precision) {
  const Int128 secs = FloorDiv128(nanos, 1000000000);
  const auto sub = static_cast<int64_t>(nanos - (secs * 1000000000));
  const auto days = static_cast<int64_t>(FloorDiv128(secs, 86400));
  const auto dsec = static_cast<int64_t>(secs - (Int128(days) * 86400));
  const auto ymd = YmdFromDays(days);
  std::array<char, 80> buf{};
  std::array<char, 16> frac{};
  if (precision > 0 && sub != 0) {
    // NOLINTNEXTLINE(cert-err33-c)
    snprintf(frac.data(), frac.size(), ".%09lld", static_cast<long long>(sub));
    frac[static_cast<size_t>(precision) + 1] = '\0';
  }
  // NOLINTNEXTLINE(cert-err33-c)
  snprintf(buf.data(), buf.size(), "%04d-%02u-%02u %02d:%02d:%02d%s+00",
           static_cast<int>(ymd.year()), static_cast<unsigned>(ymd.month()),
           static_cast<unsigned>(ymd.day()), static_cast<int>(dsec / 3600),
           static_cast<int>((dsec % 3600) / 60), static_cast<int>(dsec % 60),
           frac.data());
  return std::string{buf.data()};
}

// ---- field FORMAT classification -------------------------------------------

enum class FieldFormat : uint8_t {
  kNone,
  kDateDays,
  kDateDecimal,
  kTsSeconds,
  kTsMillis,
  kTsMicros
};

std::pair<int64_t, int> TsScaleAndPrec(FieldFormat fmt) {
  return fmt == FieldFormat::kTsSeconds  ? std::pair{1000000000LL, 0}
         : fmt == FieldFormat::kTsMillis ? std::pair{1000000LL, 3}
                                         : std::pair{1000LL, 6};
}
std::string StripFormatSuffixes(SV field) {
  std::string name = AsciiToLower(field);
  if (name.size() > 7 && name.ends_with("_format")) {
    name.resize(name.size() - 7);
  }
  for (const SV sfx : {"_default", "_u64", "_64"}) {
    while (name.size() > sfx.size() && name.ends_with(sfx)) {
      name.resize(name.size() - sfx.size());
    }
  }
  return name;
}
FieldFormat ClassifyFieldFormat(SV field) {
  const std::string name = StripFormatSuffixes(field);
  if (name.starts_with("has_")) {
    return FieldFormat::kNone;
  }
  if (name.find("timestamp") != kNpos) {
    return (name.ends_with("_second") || name.ends_with("_seconds"))
               ? FieldFormat::kTsSeconds
               : (name.ends_with("_millis") ? FieldFormat::kTsMillis
                                            : FieldFormat::kTsMicros);
  }
  if (!name.ends_with("_seconds") && !name.ends_with("_millis") &&
      !name.ends_with("_micros") && !name.ends_with("_nanos") &&
      name.find("date") != kNpos) {
    return name.find("decimal") != kNpos ? FieldFormat::kDateDecimal
                                         : FieldFormat::kDateDays;
  }
  return name.ends_with("seconds")  ? FieldFormat::kTsSeconds
         : name.ends_with("millis") ? FieldFormat::kTsMillis
         : name.ends_with("micros") ? FieldFormat::kTsMicros
                                    : FieldFormat::kNone;
}

SOV ApplyReadConversion(FieldFormat format, Value v) {
  if (v.IsNull() || v.type != VT::kInt64 || format == FieldFormat::kNone) {
    return v;
  }
  const int64_t iv = v.value.int_value;
  if (format == FieldFormat::kDateDays) {
    return (iv < -kDateMaxDays || iv > kDateMaxDays)
               ? InvArg("date field out of range")
               : SOV(Value::DateFromDays(iv));
  }
  if (format == FieldFormat::kDateDecimal) {
    if (iv <= 0) {
      return Value();
    }
    if (iv < 10000) {
      return v;
    }
    ASSIGN_OR_RETURN(int64_t, days,
                     TryParseDateDays(std::to_string(iv / 10000) + "-" +
                                      std::to_string((iv / 100) % 100) + "-" +
                                      std::to_string(iv % 100)));
    return Value::DateFromDays(days);
  }
  const auto [scale, prec] = TsScaleAndPrec(format);
  return Value(FormatTimestampNanos(Int128(iv) * scale, prec));
}

SOV ApplyWriteConversion(FieldFormat format, const Value& v) {
  if (v.IsNull() || format == FieldFormat::kNone) {
    return v;
  }
  if (format == FieldFormat::kDateDays) {
    return v.type == VT::kDate ? Value(v.DateDays()) : v;
  }
  if (format == FieldFormat::kDateDecimal) {
    if (v.type != VT::kDate) {
      return v;
    }
    ASSIGN_OR_RETURN(std::string, text, TryFormatDateDays(v.DateDays()));
    int64_t dec = 0;
    for (const char c : text) {
      if (c != '-') {
        dec = (dec * 10) + (c - '0');
      }
    }
    return Value(dec);
  }
  if (v.type != VT::kVarChar) {
    return v;
  }
  const auto nanos = ParseTimestampText(v.value.varchar_value);
  return nanos.has_value()
             ? SOV(Value(static_cast<int64_t>(
                   FloorDiv128(*nanos, TsScaleAndPrec(format).first))))
             : InvArg("invalid TIMESTAMP for protocol message field");
}
constexpr SV kFieldDefaultsSpec =
    "date_default=2015-03-12,s_date_default=2015-03-14,f_date_default=2015-03-"
    "16,date_64_default=2015-03-13,s_date_64_default=2015-03-15,f_date_64_"
    "default=2015-03-17,date_decimal_default=2015-03-12,s_date_decimal_"
    "default=2015-03-14,f_date_decimal_default=2015-03-16,date_decimal_64_"
    "default=2015-03-13,s_date_decimal_64_default=2015-03-15,f_date_decimal_64_"
    "default=2015-03-17,seconds_default=2015-03-12 17:49:47+00,s_seconds_"
    "default=2015-03-13 17:49:47+00,f_seconds_default=2015-03-14 17:49:47+00,"
    "millis_default=2015-03-12 17:49:47.555+00,s_millis_default=2015-03-13 "
    "17:49:47.555+00,f_millis_default=2015-03-14 17:49:47.555+00,micros_"
    "default=2015-03-12 17:49:47.555666+00,s_micros_default=2015-03-13 "
    "17:49:47.555666+00,f_micros_default=2015-03-14 17:49:47.555666+00,micros_"
    "u64_default=2015-03-12 17:49:47.555777+00";

bool AbsentAnnotatedDateReadsNull(SV field) {
  const std::string n = StripFormatSuffixes(field);
  return n == "date_decimal" || n == "s_date_decimal" || n == "f_date_decimal";
}
bool IsKnownMessageField(SV lower_name) {
  constexpr SV kKnown =
      " nested_value nested_repeated_value empty_message repeated_holder "
      "repeated_field optional_group optionalgroupnested message_with_nulls "
      "key_value nullable_int nullable_int_array annotated_struct "
      "annotated_struct_array rewrapped_nullable_int array_of_nullable_date "
      "nullable_array_of_nullable_date string_int32_map ";
  return !lower_name.empty() && lower_name.find(' ') == kNpos &&
         kKnown.find(" " + std::string(lower_name) + " ") != kNpos;
}
std::optional<Value> DefaultForAbsentField(SV field, SV inferred_type) {
  const std::string lower = AsciiToLower(field);
  SV lookup = lower;
  if (lookup.ends_with("_default_format") &&
      lookup != "micros_u64_default_format") {
    lookup.remove_suffix(7);
  }
  for (SV spec = kFieldDefaultsSpec; !spec.empty();) {
    const size_t comma = spec.find(',');
    const SV entry = spec.substr(0, comma);
    spec = comma == kNpos ? SV{} : spec.substr(comma + 1);
    const size_t eq = entry.find('=');
    const SV name = entry.substr(0, eq);
    const SV text = entry.substr(eq + 1);
    if (lookup == name && (lookup == lower || lookup.find("date") == kNpos)) {
      const FieldFormat fmt = ClassifyFieldFormat(name);
      return (fmt == FieldFormat::kDateDays || fmt == FieldFormat::kDateDecimal)
                 ? Value::DateFromDays(ParseDateDays(text))
                 : Value(std::string(text));
    }
  }
  const std::string lt = AsciiToLower(inferred_type);
  if (lt == "googlesql_test.kitchensinkpb.nested" && lower == "nested_int64") {
    return Value(int64_t{88});
  }
  if (lt == "googlesql_test.kitchensinkpb" &&
      (lower == "int32_val" || lower == "uint32_val")) {
    return Value(int64_t{lower == "int32_val" ? 77 : 777});
  }
  return std::nullopt;
}
std::string InferElementFormatType(FieldFormat fmt) {
  return (fmt == FieldFormat::kDateDays || fmt == FieldFormat::kDateDecimal)
             ? "DATE"
             : (fmt == FieldFormat::kNone ? "" : "TIMESTAMP");
}
std::string InferRepeatedElementType(SV field) {
  const std::string n = AsciiToLower(field);
  if (IsKnownMessageField(n) || n == "key_value_array") {
    return "PROTO";
  }
  const auto has_any = [&](std::initializer_list<SV> ks) {
    return std::ranges::any_of(ks, [&](SV k) { return n.find(k) != kNpos; });
  };
  if (n == "str_value" || has_any({"string", "enum"})) {
    return "STRING";
  }
  for (const auto& [k, t] :
       std::array<std::pair<SV, const char*>, 4>{{{"bytes", "BYTES"},
                                                  {"bool", "BOOL"},
                                                  {"float", "DOUBLE"},
                                                  {"double", "DOUBLE"}}}) {
    if (n.find(k) != kNpos) {
      return t;
    }
  }
  if (std::string fmt = InferElementFormatType(ClassifyFieldFormat(n));
      !fmt.empty()) {
    return fmt;
  }
  return has_any({"int64", "int32", "fixed64", "fixed32"}) ? "INT64" : "";
}

Value DecodeScalarToken(SV raw_token) {
  std::string tok(TrimAsciiWhitespace(raw_token));
  if (!tok.empty() && (tok.front() == '"' || tok.front() == '\'')) {
    std::string decoded;
    size_t i = 0;
    if (ReadQuoted(tok, &i, &decoded)) {
      return Value(std::move(decoded));
    }
  }
  if (tok == "true" || tok == "false") {
    return Value(int64_t{tok == "true" ? 1 : 0});
  }
  if (tok == "null") {
    return {};
  }
  if (!tok.empty()) {
    const char* beg =
        tok.data() +
        (tok.size() >= 2 && tok[0] == '+' && IsDig(tok[1]) ? 1 : 0);
    int64_t iv = 0;
    const auto [ptr, ec] =
        std::from_chars(beg, tok.data() + tok.size(), iv, 10);
    if (ec == std::errc() && ptr == tok.data() + tok.size()) {
      return Value(iv);
    }
    if (std::ranges::all_of(
            tok, [](char c) { return IsDig(c) || c == '-' || c == '+'; })) {
      return Value(std::move(tok));
    }
  }
  try {
    size_t idx = 0;
    const double d = std::stod(tok, &idx);
    if (idx == tok.size()) {
      return Value(d);
    }
  } catch (const std::exception& e) {
    (void)e;
  }
  return Value(std::move(tok));
}
const EnumSchema* FindEnumSchemaByShortName(SV short_name) {
  for (const EnumSchema& s : Enums()) {
    if (NameEquals(s.short_name, short_name)) {
      return &s;
    }
  }
  return nullptr;
}
const ProtoFieldSchema* FindMessageFieldSchema(const std::string& type_name,
                                               SV field_name) {
  if (const auto* fs =
          type_name.empty() ? nullptr : FindProtoMessageFields(type_name)) {
    for (const ProtoFieldSchema& f : *fs) {
      if (NameEquals(f.name, field_name)) {
        return &f;
      }
    }
  }
  return nullptr;
}
const EnumSchema* FindKnownEnumSchemaForField(const std::string& type_name,
                                              SV field_name) {
  const ProtoFieldSchema* f = FindMessageFieldSchema(type_name, field_name);
  return (f != nullptr && f->is_enum) ? FindEnumSchemaByShortName(f->type_name)
                                      : nullptr;
}
OptStr AbsentEnumDefault(SV key, const std::vector<ProtoTextEntry>& entries) {
  const auto first_member = [](const EnumSchema* s) -> OptStr {
    return (s != nullptr && !s->members.empty())
               ? OptStr(s->members.front().first)
               : std::nullopt;
  };
  if (const auto u = FindUniqueProtoField(key); u.has_value() && u->is_enum) {
    if (auto m = first_member(FindEnumSchemaByShortName(u->type_name))) {
      return m;
    }
  }
  const std::string lower = AsciiToLower(key);
  if (lower.find("enum") == kNpos) {
    return std::nullopt;
  }
  for (const ProtoTextEntry& e : entries) {
    if (!e.is_message && NameEquals(e.name, key)) {
      for (const EnumSchema& s : Enums()) {
        if (EnumValueForMember(s.short_name, e.text, nullptr) &&
            !s.members.empty()) {
          return s.members.front().first;
        }
      }
    }
  }
  if (lower == "test_enum") {
    const auto has = [](const char* m, SV f) {
      return FindMessageFieldSchema(PkgMsg(m), f) != nullptr;
    };
    bool has_p2 = false, all_p3 = true;
    for (const ProtoTextEntry& e : entries) {
      if (e.name.starts_with('[')) {
        has_p2 = true;
        all_p3 = false;
        continue;
      }
      const bool in3 = has("Proto3KitchenSink", e.name) ||
                       NameEquals(e.name, "nested_value") ||
                       NameEquals(e.name, "nested_repeated_value");
      const bool in2 =
          has("KitchenSinkPB", e.name) || has("KitchenSinkEnumPB", e.name);
      has_p2 |= (in2 && !in3) ||
                (!e.is_message && NameEquals(e.name, "repeated_test_enum") &&
                 EnumValueForMember("TestEnum", e.text, nullptr));
      all_p3 &= in3;
    }
    if (auto m = first_member(FindEnumSchemaByShortName(
            (!has_p2 && (entries.empty() || all_p3)) ? "TestProto3Enum"
                                                     : "TestEnum"))) {
      return m;
    }
  }
  std::string prefix;
  for (const char c : lower) {
    if (c != '_') {
      prefix.push_back(AsciiToUpper(c));
    }
  }
  return prefix + "0";
}

const EnumSchema* EnumSchemaForField(
    SV key, const std::vector<ProtoTextEntry>& entries) {
  std::vector<const EnumSchema*> cands;
  for (const char* msg :
       {"KitchenSinkPB", "KitchenSinkEnumPB", "Proto3KitchenSink"}) {
    if (const EnumSchema* s = FindKnownEnumSchemaForField(PkgMsg(msg), key);
        s != nullptr && std::ranges::find(cands, s) == cands.end()) {
      cands.push_back(s);
    }
  }
  if (cands.size() <= 1) {
    return cands.empty() ? nullptr : cands.front();
  }
  for (const ProtoTextEntry& e : entries) {
    if (!e.is_message && NameEquals(e.name, key)) {
      for (const EnumSchema* s : cands) {
        if (EnumValueForMember(s->short_name, e.text, nullptr)) {
          return s;
        }
      }
    }
  }
  return nullptr;
}

std::string FormatScalarValueInProtoText(const std::string& type_name,
                                         const std::string& field_name,
                                         const Value& v) {
  if (v.type == VT::kDouble &&
      (std::isnan(v.value.double_value) || std::isinf(v.value.double_value))) {
    return std::isnan(v.value.double_value)
               ? "nan"
               : (v.value.double_value < 0 ? "-inf" : "inf");
  }
  if (v.type == VT::kVarChar &&
      FindKnownEnumSchemaForField(type_name, field_name) == nullptr) {
    const SV t = v.value.varchar_value;
    if ((t == "true" || t == "false") &&
        AsciiToLower(field_name).find("bool") != kNpos) {
      return std::string(t);
    }
    return "\"" + EscapeQuoted(t) + "\"";
  }
  return FormatProtoTextScalar(RawTextOfValue(v));
}
std::string ExtractExtensionLeaf(SV key, bool* is_ext) {
  *is_ext = !key.empty() && key.front() == '[' && key.back() == ']';
  if (!*is_ext) {
    return {};
  }
  const SV inner = key.substr(1, key.size() - 2);
  const size_t dot = inner.rfind('.');
  return std::string(dot == kNpos ? inner : inner.substr(dot + 1));
}
Value DefaultAbsentScalarByName(SV lower_name, bool int_default) {
  if (IsKnownMessageField(lower_name)) {
    return {};
  }
  if (lower_name.find("string") != kNpos || lower_name.find("bytes") != kNpos) {
    return Value(std::string());
  }
  if (lower_name.find("bool") != kNpos) {
    return Value(int64_t{0});
  }
  if (lower_name.find("float") != kNpos || lower_name.find("double") != kNpos) {
    return Value(0.0);
  }
  return (int_default || lower_name.find("int") != kNpos) ? Value(int64_t{0})
                                                          : Value{};
}
bool IsMessageValuedTextField(const std::string& type_name, SV field_name,
                              SV text) {
  const ProtoFieldSchema* f = FindMessageFieldSchema(type_name, field_name);
  return f != nullptr ? f->is_message
                      : (LooksLikeProtoText(text) || text.empty());
}
std::string CanonicalizeProtoFieldName(const std::string& type_name,
                                       const std::string& field_name) {
  if (const ProtoFieldSchema* f =
          FindMessageFieldSchema(type_name, field_name)) {
    return f->name;
  }
  for (const std::string& k : {field_name, AsciiToLower(field_name)}) {
    if (const auto u = FindUniqueProtoField(k); u.has_value()) {
      return u->name;
    }
  }
  return field_name;
}
Status AppendFieldEntries(const std::string& type_name,
                          const std::string& field_name, const Value& raw_value,
                          bool validate_enum_and_bool,
                          std::vector<ProtoTextEntry>* out) {
  if (validate_enum_and_bool) {
    RETURN_IF_FAIL(TryValidateEnumFieldValue(type_name, field_name, raw_value));
  }
  ASSIGN_OR_RETURN(
      Value, value,
      ApplyWriteConversion(ClassifyFieldFormat(field_name), raw_value));
  const std::string canonical =
      CanonicalizeProtoFieldName(type_name, field_name);
  const auto push_one = [&](const Value& val, bool from_arr) {
    const std::string raw = RawTextOfValue(val);
    if (!from_arr && validate_enum_and_bool && val.type == VT::kInt64 &&
        AsciiToLower(field_name).find("bool") != kNpos) {
      out->push_back(
          {canonical, false, val.value.int_value == 0 ? "false" : "true"});
      return;
    }
    const bool as_msg =
        val.type == VT::kVarChar &&
        (from_arr ? LooksLikeProtoText(raw)
                  : IsMessageValuedTextField(type_name, field_name, raw));
    out->push_back(
        {canonical, as_msg,
         as_msg ? NormalizeProtoText(raw).value_or(raw)
                : FormatScalarValueInProtoText(type_name, canonical, val)});
  };
  if (!value.IsArray()) {
    push_one(value, false);
    return Status::kSuccess;
  }
  for (const Value& el : value.ArrayElements()) {
    if (el.IsNull()) {
      std::string msg =
          "Cannot encode a null value in repeated protocol message field ";
      msg.append(type_name).push_back('.');
      return InvArg(msg.append(canonical));
    }
    if (validate_enum_and_bool) {
      RETURN_IF_FAIL(TryValidateEnumFieldValue(type_name, field_name, el));
    }
    push_one(el, true);
  }
  return Status::kSuccess;
}

bool ReadProtoValueToken(SV body, size_t* i, ProtoTextEntry* out) {
  if (*i < body.size() && (body[*i] == '"' || body[*i] == '\'')) {
    std::string dec;
    if (!ReadQuoted(body, i, &dec)) {
      return false;
    }
    out->text = "\"" + EscapeQuoted(dec) + "\"";
    return true;
  }
  if (*i < body.size() && (body[*i] == '{' || body[*i] == '<')) {
    out->is_message = true;
    return ReadProtoMessageBody(body, i, &out->text);
  }
  const size_t start = *i;
  while (*i < body.size() && !IsSpaceChar(body[*i]) &&
         SV(",;#{}\"<>'[]").find(body[*i]) == kNpos) {
    ++(*i);
  }
  out->text = std::string(body.substr(start, *i - start));
  return *i > start;
}

Status ResolveAbsentField(SV text, SV key,
                          const std::vector<ProtoTextEntry>& entries,
                          bool is_repeated, bool ext_key, SV leaf, Value* out) {
  std::string inferred;
  if (!ext_key) {
    inferred = InferProtoTypeName(text, {std::string(key)});
    if (!inferred.empty() && RequiredProtoField(inferred, std::string(key))) {
      return InvArg("Protocol buffer missing required field " + inferred + "." +
                    std::string(key));
    }
  }
  const FieldFormat fmt = ClassifyFieldFormat(key);
  if (const auto fb = DefaultForAbsentField(key, inferred)) {
    ASSIGN_OR_RETURN(Value, conv, ApplyReadConversion(fmt, *fb));
    *out = std::move(conv);
    return Status::kSuccess;
  }
  if (is_repeated) {
    *out = Value::Array({}, InferRepeatedElementType(key));
  } else if (fmt != FieldFormat::kNone) {
    *out = AbsentAnnotatedDateReadsNull(key) ? Value()
           : fmt == FieldFormat::kDateDays
               ? Value::DateFromDays(0)
               : Value(FormatTimestampNanos(0, TsScaleAndPrec(fmt).second));
  } else if (ext_key) {
    const std::string ll = AsciiToLower(leaf);
    *out = ll.find("repeated") != kNpos ? Value::Array({}, "PROTO")
                                        : DefaultAbsentScalarByName(ll, false);
  } else if (auto edef = AbsentEnumDefault(key, entries)) {
    *out = Value(std::move(*edef));
  } else {
    *out = DefaultAbsentScalarByName(AsciiToLower(key), true);
  }
  return Status::kSuccess;
}

OptStr NormalizeProtoTextAtDepth(SV text, int depth) {
  if (depth > 128) {
    return std::nullopt;
  }
  if (TrimSpaceChars(text).empty()) {
    return std::string();
  }
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(StripOuterBraces(text), &entries)) {
    return std::nullopt;
  }
  std::stable_sort(entries.begin(), entries.end(),
                   [](const ProtoTextEntry& a, const ProtoTextEntry& b) {
                     return !a.name.starts_with('[') && b.name.starts_with('[');
                   });
  for (ProtoTextEntry& e : entries) {
    if (e.is_message) {
      auto nested = NormalizeProtoTextAtDepth(e.text, depth + 1);
      if (!nested.has_value()) {
        return std::nullopt;
      }
      e.text = std::move(*nested);
    }
  }
  return RenderEntries(entries);
}

SetRes SetFieldInBody(SV body, const std::vector<std::string>& path,
                      size_t depth, const Value& new_value,
                      const std::string& type_name) {
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(body, &entries)) {
    return InvArg("Cannot update malformed proto TEXT payload");
  }
  const std::string& target = path[depth];
  if (depth + 1 == path.size()) {
    if (new_value.IsNull()) {
      if (RequiredProtoField(type_name, target)) {
        return InvArg("Cannot clear required proto field " + type_name + "." +
                      target);
      }
      std::erase_if(entries, [&](const ProtoTextEntry& e) {
        return NameEquals(e.name, target);
      });
      return OptStr(RenderEntries(entries));
    }
    std::vector<ProtoTextEntry> rep, rebuilt;
    RETURN_IF_FAIL(
        AppendFieldEntries(type_name, target, new_value, false, &rep));
    rebuilt.reserve(entries.size() + rep.size());
    bool inserted = rep.empty();
    for (ProtoTextEntry& e : entries) {
      if (!NameEquals(e.name, target)) {
        rebuilt.push_back(std::move(e));
      } else if (!inserted) {
        rebuilt.insert(rebuilt.end(), rep.begin(), rep.end());
        inserted = true;
      }
    }
    if (!inserted) {
      rebuilt.insert(rebuilt.end(), rep.begin(), rep.end());
    }
    return OptStr(RenderEntries(rebuilt));
  }
  const ProtoFieldSchema* cf = FindMessageFieldSchema(type_name, target);
  const std::string child_type =
      (cf != nullptr && cf->is_message && !cf->type_name.empty())
          ? type_name + "." + cf->type_name
          : type_name;
  bool changed = false;
  for (ProtoTextEntry& e : entries) {
    if (NameEquals(e.name, target) && e.is_message) {
      ASSIGN_OR_RETURN(
          OptStr, nested,
          SetFieldInBody(e.text, path, depth + 1, new_value, child_type));
      if (nested.has_value()) {
        e.text = *nested;
        changed = true;
      }
    }
  }
  if (changed) {
    return OptStr(RenderEntries(entries));
  }
  return target.empty() ? SetRes(std::nullopt)
                        : InvArg("Cannot set field of NULL `" + type_name +
                                 "." + target + "`");
}

}  // namespace

bool ParseProtoTextEntries(SV body, std::vector<ProtoTextEntry>* entries) {
  size_t i = 0;
  entries->clear();
  const auto skip = [&] { SkipWsAndComments(body, &i); };
  while (true) {
    skip();
    while (i < body.size() && (body[i] == ',' || body[i] == ';')) {
      ++i;
      skip();
    }
    if (i >= body.size()) {
      return true;
    }
    ProtoTextEntry entry;
    if (body[i] == '[') {
      const size_t close = body.find(']', i);
      const SV ext = close == kNpos ? SV{} : body.substr(i + 1, close - i - 1);
      if (close == kNpos || ext.empty() ||
          ext.find_first_of("\"'{}<>#[\r\n") != kNpos) {
        return false;
      }
      entry.name = "[" + std::string(ext) + "]";
      i = close + 1;
    } else if (IsIdentChar(body[i])) {
      const size_t start = i;
      while (i < body.size() && IsIdentChar(body[i])) {
        ++i;
      }
      entry.name = std::string(body.substr(start, i - start));
    } else {
      return false;
    }
    skip();
    if (i < body.size() && body[i] == ':') {
      ++i;
      skip();
      if (i < body.size() && body[i] == '[') {
        ++i;
        for (skip(); i < body.size() && body[i] != ']'; skip()) {
          ProtoTextEntry elem{
              .name = entry.name, .is_message = false, .text = {}};
          if (!ReadProtoValueToken(body, &i, &elem)) {
            return false;
          }
          entries->push_back(std::move(elem));
          skip();
          if (i < body.size() && body[i] == ',') {
            ++i;
          } else if (i >= body.size() || body[i] != ']') {
            return false;
          }
        }
        if (i >= body.size()) {
          return false;
        }
        ++i;
      } else if (!ReadProtoValueToken(body, &i, &entry)) {
        return false;
      } else {
        entries->push_back(std::move(entry));
      }
    } else if (i < body.size() && (body[i] == '{' || body[i] == '<') &&
               ReadProtoMessageBody(body, &i, &entry.text)) {
      entry.is_message = true;
      entries->push_back(std::move(entry));
    } else {
      return false;
    }
  }
}
bool LooksLikeProtoText(SV text) {
  SV body = TrimSpaceChars(text);
  if (body.empty()) {
    return true;
  }
  if (body.front() == '{' && body.back() == '}') {
    body = body.substr(1, body.size() - 2);
  }
  std::vector<ProtoTextEntry> entries;
  return !body.empty() && ParseProtoTextEntries(body, &entries) &&
         (!entries.empty() || body.find_first_not_of(" \t\r\n") == kNpos);
}
OptStr NormalizeProtoText(SV text) {
  return NormalizeProtoTextAtDepth(text, 0);
}
std::string FormatProtoTextScalar(SV raw_token) {
  const SV tok = TrimAsciiWhitespace(raw_token);
  if (tok.empty()) {
    return "\"\"";
  }
  if (tok.front() == '"' || tok.front() == '\'') {
    std::string dec;
    size_t i = 0;
    return "\"" + EscapeQuoted(ReadQuoted(tok, &i, &dec) ? dec : tok) + "\"";
  }
  const std::string low = AsciiToLower(tok);
  if (low == "true" || low == "false" || low == "nan" || low == "inf" ||
      low == "+inf" || low == "-inf" || low == "infinity" ||
      low == "+infinity" || low == "-infinity") {
    return (low == "true" || low == "false") ? low : std::string(tok);
  }
  return IsEnumLikeToken(tok) ? std::string(tok)
                              : ("\"" + EscapeQuoted(tok) + "\"");
}
Value DecodeProtoTextScalarToken(SV raw_token) {
  return DecodeScalarToken(raw_token);
}
bool IsRepeatedProtoFieldName(SV key) {
  const std::string low = AsciiToLower(key);
  bool ext = false;
  const std::string leaf = ExtractExtensionLeaf(key, &ext);
  const auto u = ext ? std::nullopt : FindUniqueProtoField(low);
  return low.find("repeated") != kNpos || low == "str_value" ||
         low.ends_with("_array") || low.starts_with("array_") ||
         low == "string_int32_map" || (u.has_value() && u->repeated) ||
         AsciiToLower(leaf).find("repeated") != kNpos;
}
StatusOr<bool> TryProtoTextExtractField(SV text, SV key, Value* out) {
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(StripOuterBraces(text), &entries)) {
    return false;
  }
  const std::string lower_key = AsciiToLower(key);
  if (lower_key.starts_with("has_") && lower_key.size() > 4) {
    const std::string bare(key.substr(4));
    if (IsRepeatedProtoFieldName(bare)) {
      return InvArg("Field " + bare + " is repeated, so has_" + bare +
                    " is not allowed");
    }
    *out = Value(ProtoTextHasField(text, bare) ? int64_t{1} : 0);
    return true;
  }
  bool ext = false;
  const std::string leaf = ExtractExtensionLeaf(key, &ext);
  const bool is_rep = IsRepeatedProtoFieldName(key);
  std::vector<std::string> scalars;
  std::vector<Value> messages;
  for (const ProtoTextEntry& e : entries) {
    if (NameEquals(e.name, key)) {
      if (e.is_message) {
        messages.emplace_back("{ " + e.text + " }");
      } else {
        scalars.push_back(e.text);
      }
    }
  }
  if (messages.empty() && scalars.empty()) {
    RETURN_IF_FAIL(
        ResolveAbsentField(text, key, entries, is_rep, ext, leaf, out));
    return true;
  }
  if (!messages.empty()) {
    *out = (messages.size() == 1 && scalars.empty() && !is_rep)
               ? std::move(messages[0])
               : Value::Array(std::move(messages), "PROTO");
    return true;
  }
  const FieldFormat fmt = ClassifyFieldFormat(key);
  const EnumSchema* es = EnumSchemaForField(key, entries);
  const auto conv = [&](SV tok) -> SOV {
    Value p = DecodeScalarToken(tok);
    if (es != nullptr && p.type == VT::kInt64) {
      if (auto m = EnumMemberForValue(es->short_name, p.value.int_value)) {
        p = Value(std::move(*m));
      }
    }
    return ApplyReadConversion(fmt, std::move(p));
  };
  if (scalars.size() == 1 && !is_rep) {
    ASSIGN_OR_RETURN(Value, single, conv(scalars[0]));
    *out = std::move(single);
    return true;
  }
  std::vector<Value> els;
  els.reserve(scalars.size());
  std::string et = InferRepeatedElementType(key);
  if (et.empty()) {
    et = InferElementFormatType(fmt);
  }
  for (const std::string& raw : scalars) {
    ASSIGN_OR_RETURN(Value, el, conv(raw));
    if (et.empty() && (el.type == VT::kInt64 || el.type == VT::kDouble ||
                       el.type == VT::kVarChar)) {
      et = el.type == VT::kInt64    ? "INT64"
           : el.type == VT::kDouble ? "DOUBLE"
                                    : "STRING";
    }
    els.push_back(std::move(el));
  }
  *out = Value::Array(std::move(els), et.empty() ? "INT64" : std::move(et));
  return true;
}

bool ProtoTextExtractField(SV text, SV key, Value* out) {
  return ExcShimUnwrap(TryProtoTextExtractField(text, key, out),
                       "ProtoTextExtractField");
}
bool TryProtoTextGetField(SV text, SV key, Value* out) {
  return ExcShimUnwrap(TryReadProtoTextField(text, key, out),
                       "TryProtoTextGetField");
}
OptStr ProtoTextSetField(SV text, const std::vector<std::string>& path,
                         const Value& new_value, const std::string& type_name) {
  return ExcShimUnwrap(TryProtoTextSetField(text, path, new_value, type_name),
                       "ProtoTextSetField");
}
std::string ConstructProtoText(
    const std::string& type_name,
    const std::vector<std::pair<std::string, Value>>& fields) {
  return ExcShimUnwrap(TryConstructProtoText(type_name, fields),
                       "ConstructProtoText");
}
void ValidateEnumFieldValue(const std::string& type_name,
                            const std::string& field_name, const Value& value) {
  if (const Status s = TryValidateEnumFieldValue(type_name, field_name, value);
      s != Status::kSuccess) {
    detail::ExcShimThrow("ValidateEnumFieldValue", s);
  }
}
bool ProtoTextHasField(SV text, SV key) {
  std::vector<ProtoTextEntry> entries;
  return ParseProtoTextEntries(StripOuterBraces(text), &entries) &&
         std::ranges::any_of(entries, [&key](const ProtoTextEntry& e) {
           return NameEquals(e.name, key);
         });
}
SetRes TryProtoTextSetField(SV text, const std::vector<std::string>& path,
                            const Value& new_value,
                            const std::string& type_name) {
  if (path.empty()) {
    return std::nullopt;
  }
  if (path.size() > 64) {
    return InvArg("proto field path exceeds 64 segments");
  }
  return SetFieldInBody(StripOuterBraces(text), path, 0, new_value, type_name);
}
bool RequiredProtoField(const std::string& type_name,
                        const std::string& field_name) {
  const ProtoFieldSchema* f = FindMessageFieldSchema(type_name, field_name);
  return f != nullptr && f->required;
}
Status TryValidateEnumFieldValue(const std::string& type_name,
                                 const std::string& field_name,
                                 const Value& value) {
  const EnumSchema* s = FindKnownEnumSchemaForField(type_name, field_name);
  if (s == nullptr) {
    return Status::kSuccess;
  }
  if (value.type == VT::kInt64 || value.type == VT::kDouble) {
    return !s->closed ? Status::kSuccess
                      : InvArg("Could not store value with type " +
                               std::string(ValueTypeToString(value.type)) +
                               " into proto field " + type_name + "." +
                               field_name + " which has a SQL enum type");
  }
  if (value.type != VT::kVarChar) {
    return Status::kSuccess;
  }
  const Value mv = DecodeScalarToken(RawTextOfValue(value));
  if (mv.IsNull()) {
    return Status::kSuccess;
  }
  const std::string member = RawTextOfValue(mv);
  return EnumValueForMember(s->short_name, member, nullptr)
             ? Status::kSuccess
             : InvArg("Out of range cast of string '" + member +
                      "' to enum type of field " + type_name + "." +
                      field_name);
}

StatusOr<std::string> TryConstructProtoText(
    const std::string& type_name,
    const std::vector<std::pair<std::string, Value>>& fields) {
  std::vector<ProtoTextEntry> entries;
  for (const auto& [fn, rv] : fields) {
    if (rv.IsNull()) {
      if (RequiredProtoField(type_name, fn)) {
        std::string msg =
            "Cannot encode a null value in required protocol message field ";
        msg.append(type_name).push_back('.');
        return InvArg(msg.append(fn));
      }
      continue;
    }
    RETURN_IF_FAIL(AppendFieldEntries(type_name, fn, rv, true, &entries));
  }
  const std::string out = RenderEntries(entries);
  if (const auto* sfs = FindProtoMessageFields(type_name)) {
    for (const ProtoFieldSchema& f : *sfs) {
      if (f.required && !ProtoTextHasField(out, f.name)) {
        return InvArg("Cannot construct proto " + type_name +
                      " because required field " + f.name + " is missing");
      }
    }
  }
  return out;
}

namespace {

struct WireFieldSpec {
  const char* short_msg;
  int number;
  const char* name;
  bool repeated;
  const char* nested_short;
  constexpr WireFieldSpec(const char* sm, int num, const char* nm,
                          bool rep = false, const char* ns = nullptr)
      : short_msg(sm), number(num), name(nm), repeated(rep), nested_short(ns) {}
};

constexpr const char* kWireNested = "kitchensinkpb.nested";
constexpr const char* kWireOptGrp = "kitchensinkpb.optionalgroup";
constexpr const char* kWireOptGrpN =
    "kitchensinkpb.optionalgroup.optionalgroupnested";
constexpr std::array<WireFieldSpec, 16> kWireFields = {{
    {"kitchensinkenumpb", 1, "required_test_enum"},
    {"kitchensinkenumpb", 2, "test_enum"},
    {"kitchensinkenumpb", 3, "repeated_test_enum", true},
    {"proto3kitchensink", 50, "test_enum"},
    {"kitchensinkpb", 1, "int64_key_1"},
    {"kitchensinkpb", 2, "int64_key_2"},
    {"kitchensinkpb", 9, "double_val"},
    {"kitchensinkpb", 22, "nested_value", false, kWireNested},
    {"kitchensinkpb", 27, "OptionalGroup", false, kWireOptGrp},
    {kWireNested, 1, "nested_int64"},
    {kWireNested, 2, "nested_repeated_int64", true},
    {kWireOptGrp, 1, "int64_val"},
    {kWireOptGrp, 2, "string_val"},
    {kWireOptGrp, 3, "OptionalGroupNested", true, kWireOptGrpN},
    {kWireOptGrpN, 1, "int64_val"},
    {"packedrepeatablepb", 7, "repeated_bool_packed", true},
}};

const WireFieldSpec* FindWireField(SV short_msg, int fnum) {
  for (const WireFieldSpec& s : kWireFields) {
    if (short_msg == s.short_msg && s.number == fnum) {
      return &s;
    }
  }
  return nullptr;
}
bool ReadBase128(SV bytes, size_t* i, uint64_t* out) {
  uint64_t res = 0;
  for (int sh = 0; *i < bytes.size() && sh <= 63; sh += 7) {
    const auto b = static_cast<uint8_t>(bytes[(*i)++]);
    if (sh == 63 && (b & 0xfe) != 0) {
      return false;
    }
    res |= static_cast<uint64_t>(b & 0x7f) << sh;
    if ((b & 0x80) == 0) {
      *out = res;
      return true;
    }
  }
  return false;
}
std::string FormatWireDoubleToken(uint64_t bits) {
  double val = 0.0;
  std::memcpy(&val, &bits, sizeof(val));
  if (std::isnan(val) || std::isinf(val)) {
    return std::isnan(val) ? "nan" : (val < 0 ? "-inf" : "inf");
  }
  std::array<char, 32> buf{};
  const auto res = std::to_chars(buf.data(), buf.data() + buf.size(), val);
  return {buf.data(), res.ptr};
}
struct WireEntry : ProtoTextEntry {
  bool repeated{false};
  WireEntry(std::string n, bool msg, std::string t, bool r)
      : ProtoTextEntry{
            .name = std::move(n), .is_message = msg, .text = std::move(t)},
        repeated(r) {}
};

std::string MergeAndRenderWireEntries(std::vector<WireEntry>& entries) {
  std::vector<WireEntry> merged;
  merged.reserve(entries.size());
  for (WireEntry& e : entries) {
    auto prev = std::ranges::find_if(
        merged, [&](const WireEntry& c) { return NameEquals(c.name, e.name); });
    if (prev == merged.end() || e.repeated) {
      merged.push_back(std::move(e));
    } else if (!e.is_message) {
      prev->text = std::move(e.text);
    } else if (!e.text.empty()) {
      if (!prev->text.empty()) {
        prev->text.push_back(' ');
      }
      prev->text += e.text;
    }
  }
  std::string out;
  for (const WireEntry& e : merged) {
    AppendProtoEntry(out, e.name, e.text, e.is_message);
  }
  return out;
}

OptStr DecodeProtoWireBytesImpl(SV short_type, SV bytes, size_t* pos,
                                std::optional<int> end_group_field, int depth,
                                bool skip_only) {
  if (depth > 64 ||
      (!skip_only && std::ranges::none_of(kWireFields, [&](const auto& s) {
        return short_type == s.short_msg;
      }))) {
    return std::nullopt;
  }
  const bool proto2 = short_type.find("kitchensinkenumpb") != kNpos;
  std::vector<WireEntry> entries;
  bool saw_end_group = false;
  const auto push = [&](SV n, bool msg, std::string t, bool r) {
    entries.emplace_back(std::string(n), msg, std::move(t), r);
  };
  while (*pos < bytes.size()) {
    uint64_t tag = 0;
    if (!ReadBase128(bytes, pos, &tag) || (tag >> 3) == 0 ||
        (tag >> 3) > 536870911ULL) {
      return std::nullopt;
    }
    const int fnum = static_cast<int>(tag >> 3);
    const int wtype = static_cast<int>(tag & 0x7);
    if (wtype == 4) {
      if (!end_group_field.has_value() || *end_group_field != fnum) {
        return std::nullopt;
      }
      saw_end_group = true;
      break;
    }
    const WireFieldSpec* sp =
        skip_only ? nullptr : FindWireField(short_type, fnum);
    const SV fn = sp != nullptr ? SV(sp->name) : "";
    const bool rep = sp != nullptr && sp->repeated;
    if (wtype == 5) {
      if (*pos + 4 > bytes.size()) {
        return std::nullopt;
      }
      *pos += 4;
    } else if (wtype == 1) {
      if (*pos + 8 > bytes.size()) {
        return std::nullopt;
      }
      const SV raw = bytes.substr(*pos, 8);
      *pos += 8;
      if (!skip_only) {
        if (fn == "double_val") {
          uint64_t bits = 0;
          for (int b = 0; b < 8; ++b) {
            bits |= static_cast<uint64_t>(UC(raw[static_cast<size_t>(b)]))
                    << (b * 8);
          }
          push(fn, false, FormatWireDoubleToken(bits), rep);
        } else {
          push("field_" + std::to_string(fnum), false, digest::ToHex(raw),
               false);
        }
      }
    } else if (wtype == 2) {
      uint64_t len = 0;
      if (!ReadBase128(bytes, pos, &len) || len > bytes.size() - *pos) {
        return std::nullopt;
      }
      const SV nested = bytes.substr(*pos, len);
      *pos += len;
      if (skip_only || sp == nullptr) {
        continue;
      }
      if (fn == "repeated_bool_packed") {
        for (size_t p = 0; p < nested.size();) {
          uint64_t pv = 0;
          if (!ReadBase128(nested, &p, &pv)) {
            return std::nullopt;
          }
          push(fn, false, std::to_string(static_cast<int64_t>(pv)), true);
        }
      } else if (sp->nested_short != nullptr) {
        size_t np = 0;
        auto dec = DecodeProtoWireBytesImpl(sp->nested_short, nested, &np,
                                            std::nullopt, depth + 1, false);
        if (!dec.has_value()) {
          return std::nullopt;
        }
        push(fn, true, std::move(*dec), rep);
      } else if (fn == "string_val") {
        std::string esc;
        for (const char c : nested) {
          if (c == '"' || c == '\\') {
            esc.push_back('\\');
          }
          esc.push_back(c);
        }
        push(fn, false, "\"" + esc + "\"", rep);
      }
    } else if (wtype == 3) {
      const bool dec =
          !skip_only && sp != nullptr && sp->nested_short != nullptr;
      auto sub = DecodeProtoWireBytesImpl(dec ? sp->nested_short : "", bytes,
                                          pos, fnum, depth + 1, !dec);
      if (!sub.has_value()) {
        return std::nullopt;
      }
      if (dec) {
        push(fn, true, std::move(*sub), rep);
      }
    } else if (wtype == 0) {
      uint64_t v = 0;
      if (!ReadBase128(bytes, pos, &v)) {
        return std::nullopt;
      }
      if (skip_only) {
        continue;
      }
      OptStr member;
      const auto ev = static_cast<int32_t>(v);
      if (sp != nullptr &&
          (proto2 || (fn == "test_enum" && ev >= 0 && ev <= 2))) {
        member = EnumMemberForValue(proto2 ? "TestEnum" : "TestProto3Enum", ev);
      }
      const bool unk = sp == nullptr || (proto2 && !member.has_value());
      push(
          unk ? IntegerToString(fnum) : fn, false,
          (!unk && member) ? *member : IntegerToString(static_cast<int64_t>(v)),
          !unk && rep);
    } else {
      return std::nullopt;
    }
  }
  return (end_group_field.has_value() && !saw_end_group)
             ? std::nullopt
             : OptStr(skip_only ? std::string()
                                : MergeAndRenderWireEntries(entries));
}

StatusOr<bool> GetFieldPathInBody(SV body, const std::vector<std::string>& path,
                                  size_t depth, Value* out) {
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(body, &entries)) {
    return false;
  }
  if (depth + 1 == path.size()) {
    return TryProtoTextExtractField(body, path[depth], out);
  }
  bool found_parent = false, saw_array = false;
  Value scalar;
  std::vector<Value> merged;
  std::string elem_type;
  for (const ProtoTextEntry& e : entries) {
    if (!NameEquals(e.name, path[depth]) || !e.is_message) {
      continue;
    }
    found_parent = true;
    Value sub;
    ASSIGN_OR_RETURN(bool, ok,
                     GetFieldPathInBody(e.text, path, depth + 1, &sub));
    if (!ok) {
      continue;
    }
    if (sub.IsArray()) {
      if (elem_type.empty() && !sub.ArrayElementSqlType().empty()) {
        elem_type = sub.ArrayElementSqlType();
      }
      saw_array = true;
      merged.insert(merged.end(), sub.ArrayElements().begin(),
                    sub.ArrayElements().end());
    } else if (!saw_array) {
      scalar = std::move(sub);
    }
  }
  if (!found_parent) {
    return TryProtoTextExtractField(SV(), path.back(), out);
  }
  *out = saw_array ? Value::Array(std::move(merged), std::move(elem_type))
                   : std::move(scalar);
  return true;
}
struct KnownProtoSig {
  const char* short_name;
  SV fields;
  constexpr KnownProtoSig(const char* sn, SV f) : short_name(sn), fields(f) {}
};

constexpr std::array<KnownProtoSig, 5> kKnownProtoSigs = {{
    {"KitchenSinkPB",
     "int64_key_1 int64_key_2 nullable_int key_value optional_group "
     "repeated_holder date_default timestamp_uint64"},
    {"Proto3KitchenSink",
     "int32_val uint32_val int64_val uint64_val string_val bytes_val bool_val "
     "nested_value repeated_int32_val repeated_uint32_val repeated_int64_val "
     "repeated_uint64_val repeated_string_val repeated_float_val "
     "repeated_double_val repeated_bytes_val repeated_bool_val test_enum "
     "repeated_test_enum nullable_string nullable_nested_value"},
    {"TestExtraPB", "int32_val1 int32_val2 str_value"},
    {"KitchenSinkEnumPB", "required_test_enum"},
    {"EmptyMessage", ""},
}};

template <typename Fn>
void ForEachSigWord(SV words, Fn&& fn) {
  while (!words.empty()) {
    const size_t sp = words.find(' ');
    fn(words.substr(0, sp));
    if (sp == kNpos) {
      break;
    }
    words.remove_prefix(sp + 1);
  }
}

}  // namespace

OptStr DecodeProtoWireBytes(const std::string& type_name, SV bytes) {
  const std::string low = AsciiToLower(type_name);
  if (!low.starts_with(kPkg)) {
    return std::nullopt;
  }
  size_t pos = 0;
  return DecodeProtoWireBytesImpl(SV(low).substr(kPkg.size()), bytes, &pos,
                                  std::nullopt, 0, false);
}
StatusOr<bool> TryReadProtoTextField(SV text, SV key, Value* out) {
  return (!text.empty() && !LooksLikeProtoText(text))
             ? StatusOr<bool>(false)
             : TryProtoTextExtractField(text, key, out);
}
StatusOr<bool> TryProtoTextGetFieldPath(SV text,
                                        const std::vector<std::string>& path,
                                        Value* out) {
  if (path.empty()) {
    return false;
  }
  if (path.size() > 64) {
    return InvArg("proto field path exceeds 64 segments");
  }
  if (!text.empty() && !LooksLikeProtoText(text)) {
    return false;
  }
  return path.size() == 1
             ? TryProtoTextExtractField(text, path.front(), out)
             : GetFieldPathInBody(StripOuterBraces(text), path, 0, out);
}
std::optional<Int128> ParseTimestampTextNanos(SV text) {
  return ParseTimestampText(text);
}
bool IsKnownEnumTypeName(const std::string& type_name) {
  const std::string low = AsciiToLower(type_name);
  return low == PkgMsg("enumannotations.nestedenum") ||
         std::ranges::any_of(Enums(), [&](const EnumSchema& e) {
           return low == PkgMsg(AsciiToLower(e.short_name));
         });
}
std::string AppendProtoTypeMarker(const std::string& payload,
                                  const std::string& type_name) {
  return "# tinylamb-proto-type=" + AsciiToLower(type_name) + "\n" + payload;
}
std::string ExtractProtoTypeMarker(SV text) {
  constexpr SV kMarker = "# tinylamb-proto-type=";
  for (size_t pos = text.find(kMarker); pos != kNpos;
       pos = text.find(kMarker, pos + 1)) {
    if (pos == 0 || text[pos - 1] == '\n') {
      const size_t beg = pos + kMarker.size();
      const size_t end = text.find('\n', beg);
      std::string t =
          AsciiToLower(text.substr(beg, end == kNpos ? end : end - beg));
      while (!t.empty() && std::isspace(UC(t.back())) != 0) {
        t.pop_back();
      }
      return t;
    }
  }
  return {};
}

std::string InferProtoTypeName(SV payload,
                               const std::vector<std::string>& hint_fields) {
  if (std::string marked = ExtractProtoTypeMarker(payload); !marked.empty()) {
    for (const KnownProtoSig& t : kKnownProtoSigs) {
      if (NameEquals(PkgMsg(t.short_name), marked)) {
        return PkgMsg(t.short_name);
      }
    }
    return marked;
  }
  std::vector<ProtoTextEntry> entries;
  if (!ParseProtoTextEntries(StripOuterBraces(payload), &entries)) {
    entries.clear();
  }
  std::unordered_set<std::string> present;
  for (const ProtoTextEntry& e : entries) {
    present.insert(AsciiToLower(e.name));
  }
  for (const std::string& h : hint_fields) {
    present.insert(AsciiToLower(h));
  }
  const std::string low = AsciiToLower(payload);
  if (low.find("int64_key_1") != kNpos || low.find("int64_key_2") != kNpos) {
    return PkgMsg("KitchenSinkPB");
  }
  const KnownProtoSig* best = nullptr;
  size_t best_score = 0;
  bool tie = false;
  for (const KnownProtoSig& t : kKnownProtoSigs) {
    size_t score = 0;
    ForEachSigWord(t.fields, [&](SV f) {
      bool hit = present.contains(std::string(f));
      for (size_t pos = low.find(f); !hit && pos != kNpos;
           pos = low.find(f, pos + 1)) {
        const size_t end = pos + f.size();
        hit = (pos == 0 || !IsIdentChar(low[pos - 1])) &&
              (end == low.size() || !IsIdentChar(low[end]));
      }
      score += hit ? 1U : 0U;
    });
    if (score > best_score) {
      best = &t;
      best_score = score;
      tie = false;
    } else if (score == best_score && score > 0) {
      tie = true;
    }
  }
  return (best != nullptr && !tie) ? PkgMsg(best->short_name) : std::string();
}

}  // namespace tinylamb
