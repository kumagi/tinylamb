/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JSON_TEXT_HPP
#define TINYLAMB_JSON_TEXT_HPP

// Shared strict-JSON (RFC 8259) validation and rendering used by PARSE_JSON,
// TO_JSON, and JSON accessor argument checks across expression/ and
// executor/detail/.

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "common/json_string.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb::json_text {

[[nodiscard]] constexpr bool IsJsonSpace(char c) noexcept {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}
inline bool ConsumeHex(std::string_view& s, size_t count, uint32_t* out) {
  if (s.size() < count) {
    return false;
  }
  uint32_t val = 0;
  const std::string_view pfx = s.substr(0, count);
  const auto [p, ec] =
      std::from_chars(pfx.data(), pfx.data() + pfx.size(), val, 16);
  if (ec != std::errc{} || p != pfx.data() + pfx.size()) {
    return false;
  }
  s.remove_prefix(count);
  *out = val;
  return true;
}

// Recursive-descent validator over RFC 8259 JSON with bounded depth (256).
class Validator {
 public:
  explicit Validator(std::string_view text) : text_(text) {}

  [[nodiscard]] bool Valid() {
    pos_ = 0;
    depth_ = 0;
    SkipSpace();
    if (!Value()) {
      return false;
    }
    SkipSpace();
    return pos_ == text_.size();
  }

 private:
  static constexpr int kMaxDepth = 256;

  [[nodiscard]] bool Value() {
    if (depth_ >= kMaxDepth) {
      return false;
    }
    ++depth_;
    const bool ok = ValueAtDepth();
    --depth_;
    return ok;
  }

  [[nodiscard]] bool ValueAtDepth() {
    if (pos_ >= text_.size()) {
      return false;
    }
    const char c = text_[pos_];
    return c == '{'   ? Container('}', true)
           : c == '[' ? Container(']', false)
           : c == '"' ? String()
           : c == 't' ? Literal("true")
           : c == 'f' ? Literal("false")
           : c == 'n' ? Literal("null")
                      : Number();
  }

  [[nodiscard]] bool Take(char c) {
    if (pos_ < text_.size() && text_[pos_] == c) {
      ++pos_;
      return true;
    }
    return false;
  }

  [[nodiscard]] bool Literal(std::string_view word) {
    if (text_.substr(pos_, word.size()) != word) {
      return false;
    }
    pos_ += word.size();
    return true;
  }

  [[nodiscard]] bool ConsumeHex4(uint32_t* out) {
    std::string_view tail = text_.substr(pos_);
    if (!ConsumeHex(tail, 4, out)) {
      return false;
    }
    pos_ += 4;
    return true;
  }

  [[nodiscard]] bool Container(char close, bool expect_keys) {
    ++pos_;
    SkipSpace();
    if (Take(close)) {
      return true;
    }
    while (pos_ < text_.size()) {
      SkipSpace();
      if (expect_keys) {
        if (pos_ >= text_.size() || text_[pos_] != '"' || !String()) {
          return false;
        }
        SkipSpace();
        if (!Take(':')) {
          return false;
        }
        SkipSpace();
      }
      if (!Value()) {
        return false;
      }
      SkipSpace();
      if (Take(close)) {
        return true;
      }
      if (!Take(',')) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool String() {
    ++pos_;  // opening quote
    while (pos_ < text_.size()) {
      const char c = text_[pos_];
      if (c == '"') {
        ++pos_;
        return true;
      }
      if (static_cast<unsigned char>(c) < 0x20) {
        return false;
      }
      if (c != '\\') {
        ++pos_;
        continue;
      }
      if (++pos_ >= text_.size()) {
        return false;
      }
      const char esc = text_[pos_++];
      if (std::string_view("\"\\/bfnrt").find(esc) != std::string_view::npos) {
        continue;
      }
      if (esc != 'u') {
        return false;
      }
      uint32_t code = 0;
      if (!ConsumeHex4(&code)) {
        return false;
      }
      // Surrogate pairs: a high surrogate must pair with a low surrogate.
      if (code >= 0xD800 && code <= 0xDBFF) {
        uint32_t low = 0;
        if (!Literal("\\u") || !ConsumeHex4(&low) || low < 0xDC00 ||
            low > 0xDFFF) {
          return false;
        }
      } else if (code >= 0xDC00 && code <= 0xDFFF) {
        return false;
      }
    }
    return false;
  }

  [[nodiscard]] bool ConsumeDigits() {
    const size_t start = pos_;
    while (pos_ < text_.size() &&
           std::isdigit(static_cast<unsigned char>(text_[pos_])) != 0) {
      ++pos_;
    }
    return pos_ > start;
  }

  [[nodiscard]] bool Number() {
    const size_t start = pos_;
    (void)Take('-');
    if (pos_ >= text_.size() ||
        std::isdigit(static_cast<unsigned char>(text_[pos_])) == 0) {
      return false;
    }
    if (!Take('0') && !ConsumeDigits()) {
      return false;
    }
    if (Take('.') && !ConsumeDigits()) {
      return false;
    }
    if (Take('e') || Take('E')) {
      (void)(Take('+') || Take('-'));
      if (!ConsumeDigits()) {
        return false;
      }
    }
    return pos_ > start;
  }

  void SkipSpace() {
    while (pos_ < text_.size() && IsJsonSpace(text_[pos_])) {
      ++pos_;
    }
  }

  std::string_view text_;
  size_t pos_{0};
  int depth_{0};
};

inline bool IsValid(std::string_view text) {
  return IsValidUtf8Text(text) && Validator(text).Valid();
}
inline void WriteBase64(std::string_view input, char* out) noexcept {
  static constexpr std::string_view kAlphabet =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  for (size_t i = 0; i < input.size(); i += 3) {
    const size_t rem = input.size() - i;
    const auto byte = [&](size_t off) -> uint32_t {
      return rem > off ? static_cast<unsigned char>(input[i + off]) : 0U;
    };
    const uint32_t triple = (byte(0) << 16) | (byte(1) << 8) | byte(2);
    *out++ = kAlphabet[(triple >> 18) & 0x3F];
    *out++ = kAlphabet[(triple >> 12) & 0x3F];
    *out++ = rem > 1 ? kAlphabet[(triple >> 6) & 0x3F] : '=';
    *out++ = rem > 2 ? kAlphabet[triple & 0x3F] : '=';
  }
}

inline std::string EncodeBase64(std::string_view input) {
  std::string out((input.size() + 2) / 3 * 4, '\0');
  WriteBase64(input, out.data());
  return out;
}

// Formats an IntervalValue as a GoogleSQL ISO 8601 duration for TO_JSON /
// CAST(... AS JSON) (e.g. "P1M", "P1Y2M3DT4H5M6.5S", "PT0S").
inline std::string FormatIntervalIso8601(const IntervalValue& iv) {
  if (iv.months == 0 && iv.days == 0 && iv.nanos == 0) {
    return "PT0S";
  }
  std::string out = "P";
  const int64_t years = iv.months / 12;
  const int64_t months = iv.months % 12;
  if (years != 0) {
    AppendInteger(out, years);
    out.push_back('Y');
  }
  if (months != 0) {
    AppendInteger(out, months);
    out.push_back('M');
  }
  if (iv.days != 0) {
    AppendInteger(out, iv.days);
    out.push_back('D');
  }
  if (iv.nanos != 0) {
    out.push_back('T');
    const int64_t total_sec = iv.nanos / kNanosPerSecond;
    const int64_t sub = iv.nanos % kNanosPerSecond;
    const int64_t hours = total_sec / 3600;
    const int64_t mins = (total_sec % 3600) / 60;
    const int64_t secs = total_sec % 60;
    if (hours != 0) {
      AppendInteger(out, hours);
      out.push_back('H');
    }
    if (mins != 0) {
      AppendInteger(out, mins);
      out.push_back('M');
    }
    if (secs != 0 || sub != 0) {
      if (secs == 0 && sub < 0) {
        out += "-0";
      } else {
        AppendInteger(out, secs);
      }
      if (sub != 0) {
        int64_t mag = sub < 0 ? -sub : sub;
        std::array<char, 9> frac{};
        for (size_t i = 9; i > 0; --i) {
          frac[i - 1] = static_cast<char>('0' + (mag % 10));
          mag /= 10;
        }
        size_t len = 9;
        while (len > 0 && frac[len - 1] == '0') {
          --len;
        }
        out.push_back('.');
        out.append(frac.data(), len);
      }
      out.push_back('S');
    }
  }
  return out;
}

inline StatusOr<std::string> TryToJsonText(
    const Value& value, bool stringify_wide_numbers = false,
    bool reject_non_finite_doubles = false) {
  switch (value.type) {
    case ValueType::kVarChar: {
      const std::string_view text = value.value.varchar_value;
      if (!IsValidUtf8Text(text)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TO_JSON: invalid UTF-8 string");
      }
      return value.IsJson() ? std::string(text) : EncodeJsonString(text);
    }
    case ValueType::kBytes:
      if (value.IsVector()) {
        ASSIGN_OR_RETURN(std::string, formatted,
                         FormatVectorText(value.value.varchar_value));
        return EncodeJsonString(formatted);
      }
      return EncodeJsonString(EncodeBase64(value.value.varchar_value));
    case ValueType::kInt64: {
      // BOOL literals inside STRUCTs carry collation tag 4 on kInt64.
      if (value.Collation() == 4) {
        return std::string(value.value.int_value != 0 ? "true" : "false");
      }
      constexpr int64_t kMaxSafe = int64_t{1} << 53;
      const int64_t v = value.value.int_value;
      const bool wide = value.IsUnsigned() ? static_cast<uint64_t>(v) >
                                                 static_cast<uint64_t>(kMaxSafe)
                                           : (v > kMaxSafe || v < -kMaxSafe);
      std::string digits = value.IsUnsigned()
                               ? std::to_string(static_cast<uint64_t>(v))
                               : value.AsString();
      return (stringify_wide_numbers && wide) ? ("\"" + digits + "\"") : digits;
    }
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      if (std::isnan(d) || std::isinf(d)) {
        const char* label =
            std::isnan(d) ? "NaN" : (d > 0 ? "Infinity" : "-Infinity");
        if (reject_non_finite_doubles) {
          return StatusError(
              StatusCode::kIsInfinity,
              std::string(label) + " is not a valid JSON number");
        }
        return "\"" + std::string(label) + "\"";
      }
      return FormatDoubleShortest(d == 0.0 ? 0.0 : d);
    }
    case ValueType::kNumeric:
      return value.AsNumeric().ToString();
    case ValueType::kNull:
      return std::string("null");
    case ValueType::kArray: {
      const auto& elements = value.ArrayElements();
      const std::string_view elem_sql_type = value.ArrayElementSqlType();
      const bool bool_elements =
          elem_sql_type == "BOOL" || elem_sql_type == "BOOLEAN";
      std::string out = "[";
      out.reserve((elements.size() * 4) + 2);
      for (size_t i = 0; i < elements.size(); ++i) {
        if (i != 0U) {
          out += ',';
        }
        if (bool_elements && elements[i].type == ValueType::kInt64) {
          out += elements[i].value.int_value != 0 ? "true" : "false";
        } else {
          ASSIGN_OR_RETURN(std::string, elem_json,
                           TryToJsonText(elements[i], stringify_wide_numbers,
                                         reject_non_finite_doubles));
          out += elem_json;
        }
      }
      out += ']';
      return out;
    }
    case ValueType::kDate:
    case ValueType::kTime:
      return EncodeJsonString(value.AsString());
    case ValueType::kTimestamp: {
      std::string text = FormatTimestampForDisplay(value.value.timestamp_value);
      if (const size_t sp = text.find(' '); sp != std::string::npos) {
        text[sp] = 'T';
      }
      if (text.ends_with("+00")) {
        text.replace(text.size() - 3, 3, "Z");
      }
      return EncodeJsonString(text);
    }
    case ValueType::kDatetime: {
      std::string text = FormatDatetimeForDisplay(value.value.timestamp_value);
      if (const size_t sp = text.find(' '); sp != std::string::npos) {
        text[sp] = 'T';
      }
      return EncodeJsonString(text);
    }
    case ValueType::kInterval:
      return EncodeJsonString(FormatIntervalIso8601(value.AsInterval()));
    case ValueType::kStruct: {
      const auto& fields = value.StructFields();
      std::string out = "{";
      for (size_t i = 0; i < fields.size(); ++i) {
        if (i != 0U) {
          out += ',';
        }
        if (!IsValidUtf8Text(fields[i].first)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TO_JSON: invalid UTF-8 struct field name");
        }
        out += EncodeJsonString(fields[i].first);
        out += ':';
        ASSIGN_OR_RETURN(std::string, field_json,
                         TryToJsonText(fields[i].second, stringify_wide_numbers,
                                       reject_non_finite_doubles));
        out += field_json;
      }
      out += '}';
      return out;
    }
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "TO_JSON: unsupported value type");
}

inline std::string PrettyPrintJson(std::string_view compact) {
  std::string out;
  out.reserve(compact.size() + 32);
  int indent = 0;
  bool in_string = false;
  bool escaped = false;
  auto append_nl = [&] {
    out.push_back('\n');
    out.append(static_cast<size_t>(indent), ' ');
  };
  for (size_t i = 0; i < compact.size(); ++i) {
    const char c = compact[i];
    if (in_string) {
      out.push_back(c);
      if (escaped) {
        escaped = false;
      } else if (c == '\\') {
        escaped = true;
      } else if (c == '"') {
        in_string = false;
      }
      continue;
    }
    if (c == '"') {
      in_string = true;
      out.push_back(c);
    } else if (c == '{' || c == '[') {
      out.push_back(c);
      const char close = (c == '{') ? '}' : ']';
      size_t j = i + 1;
      while (j < compact.size() && IsJsonSpace(compact[j])) {
        ++j;
      }
      if (j < compact.size() && compact[j] == close) {
        out.push_back(close);
        i = j;
      } else {
        indent += 2;
        append_nl();
      }
    } else if (c == '}' || c == ']') {
      indent = std::max(0, indent - 2);
      append_nl();
      out.push_back(c);
    } else if (c == ',') {
      out.push_back(c);
      append_nl();
    } else if (c == ':') {
      out.append(": ");
    } else if (!IsJsonSpace(c)) {
      out.push_back(c);
    }
  }
  return out;
}
inline std::string ToJsonText(const Value& value,
                              bool stringify_wide_numbers = false) {
  auto res = TryToJsonText(value, stringify_wide_numbers);
  return res.HasValue() ? res.MoveValue() : EncodeJsonString(value.AsString());
}

}  // namespace tinylamb::json_text

#endif  // TINYLAMB_JSON_TEXT_HPP
