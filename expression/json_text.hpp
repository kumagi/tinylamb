/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JSON_TEXT_HPP
#define TINYLAMB_JSON_TEXT_HPP

// Shared strict-JSON (RFC 8259) validation.  Used by PARSE_JSON and by the
// JSON accessor argument checks that must reject malformed documents before
// navigating them; the JSON document family itself parses through the
// lenient json_doc parser instead.  Both function evaluators (the AST
// ground-truth evaluator in expression/ and the relational evaluator in
// executor/detail/) include this header so a text accepted by one route is
// accepted by the other.

#include <array>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>
#include <vector>

#include "common/json_string.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb::json_text {

// Recursive-descent validator over RFC 8259 JSON. Trailing whitespace is
// allowed; trailing garbage is not. Nesting depth is bounded: the validator
// runs on untrusted SQL argument text, and an unbounded `[[[[...` descent
// would exhaust the stack (a crash) where a bounded one just reports invalid.
class Validator {
 public:
  explicit Validator(std::string_view text) : text_(text) {}

  // Resets the parse cursor first, so calling `Valid()` twice on the same
  // object returns the same answer instead of failing on the second pass
  // (the descent below consumes `pos_`).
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
  // Deep enough for any real document; shallow enough that the per-level
  // frame (Value -> Object/Array -> Value) cannot exhaust an 8 MiB stack.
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
    switch (text_[pos_]) {
      case '{':
        return Object();
      case '[':
        return Array();
      case '"':
        return String();
      case 't':
        return Literal("true");
      case 'f':
        return Literal("false");
      case 'n':
        return Literal("null");
      default:
        return Number();
    }
  }

  [[nodiscard]] bool Literal(std::string_view word) {
    if (text_.substr(pos_, word.size()) != word) {
      return false;
    }
    pos_ += word.size();
    return true;
  }

  // -1 when `hex` is not a hexadecimal digit.
  [[nodiscard]] static int HexDigit(char hex) {
    if (hex >= '0' && hex <= '9') {
      return hex - '0';
    }
    if (hex >= 'a' && hex <= 'f') {
      return hex - 'a' + 10;
    }
    if (hex >= 'A' && hex <= 'F') {
      return hex - 'A' + 10;
    }
    return -1;
  }

  [[nodiscard]] bool Object() {
    ++pos_;  // '{'
    SkipSpace();
    if (pos_ < text_.size() && text_[pos_] == '}') {
      ++pos_;
      return true;
    }
    while (pos_ < text_.size()) {
      SkipSpace();
      if (pos_ >= text_.size() || text_[pos_] != '"') {
        return false;
      }
      if (!String()) {
        return false;
      }
      SkipSpace();
      if (pos_ >= text_.size() || text_[pos_] != ':') {
        return false;
      }
      ++pos_;
      SkipSpace();
      if (!Value()) {
        return false;
      }
      SkipSpace();
      if (pos_ >= text_.size()) {
        return false;
      }
      if (text_[pos_] == '}') {
        ++pos_;
        return true;
      }
      if (text_[pos_] != ',') {
        return false;
      }
      ++pos_;
    }
    return false;
  }

  [[nodiscard]] bool Array() {
    ++pos_;  // '['
    SkipSpace();
    if (pos_ < text_.size() && text_[pos_] == ']') {
      ++pos_;
      return true;
    }
    while (pos_ < text_.size()) {
      SkipSpace();
      if (!Value()) {
        return false;
      }
      SkipSpace();
      if (pos_ >= text_.size()) {
        return false;
      }
      if (text_[pos_] == ']') {
        ++pos_;
        return true;
      }
      if (text_[pos_] != ',') {
        return false;
      }
      ++pos_;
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
      if (c == '\\') {
        ++pos_;
        if (pos_ >= text_.size()) {
          return false;
        }
        switch (text_[pos_]) {
          case '"':
          case '\\':
          case '/':
          case 'b':
          case 'f':
          case 'n':
          case 'r':
          case 't':
            ++pos_;
            continue;
          case 'u': {
            if (pos_ + 4 >= text_.size()) {
              return false;
            }
            uint32_t code = 0;
            for (size_t i = 1; i <= 4; ++i) {
              const int digit = HexDigit(text_[pos_ + i]);
              if (digit < 0) {
                return false;
              }
              code = (code << 4) | static_cast<uint32_t>(digit);
            }
            pos_ += 5;
            // Surrogate pairs: a high surrogate must be followed by a low
            // one; a lone low surrogate is invalid.
            if (code >= 0xD800 && code <= 0xDBFF) {
              if (pos_ + 6 > text_.size() || text_[pos_] != '\\' ||
                  text_[pos_ + 1] != 'u') {
                return false;
              }
              uint32_t low = 0;
              for (size_t i = 2; i <= 5; ++i) {
                const int digit = HexDigit(text_[pos_ + i]);
                if (digit < 0) {
                  return false;
                }
                low = (low << 4) | static_cast<uint32_t>(digit);
              }
              if (low < 0xDC00 || low > 0xDFFF) {
                return false;
              }
              pos_ += 6;
            } else if (code >= 0xDC00 && code <= 0xDFFF) {
              return false;
            }
            continue;
          }
          default:
            return false;
        }
      }
      ++pos_;
    }
    return false;
  }

  [[nodiscard]] bool Number() {
    const size_t start = pos_;
    if (pos_ < text_.size() && text_[pos_] == '-') {
      ++pos_;
    }
    // int part: either "0" or [1-9][0-9]*
    if (pos_ >= text_.size() ||
        std::isdigit(static_cast<unsigned char>(text_[pos_])) == 0) {
      return false;
    }
    if (text_[pos_] == '0') {
      ++pos_;
    } else {
      while (pos_ < text_.size() &&
             std::isdigit(static_cast<unsigned char>(text_[pos_])) != 0) {
        ++pos_;
      }
    }
    if (pos_ < text_.size() && text_[pos_] == '.') {
      ++pos_;
      if (pos_ >= text_.size() ||
          std::isdigit(static_cast<unsigned char>(text_[pos_])) == 0) {
        return false;
      }
      while (pos_ < text_.size() &&
             std::isdigit(static_cast<unsigned char>(text_[pos_])) != 0) {
        ++pos_;
      }
    }
    if (pos_ < text_.size() && (text_[pos_] == 'e' || text_[pos_] == 'E')) {
      ++pos_;
      if (pos_ < text_.size() && (text_[pos_] == '+' || text_[pos_] == '-')) {
        ++pos_;
      }
      if (pos_ >= text_.size() ||
          std::isdigit(static_cast<unsigned char>(text_[pos_])) == 0) {
        return false;
      }
      while (pos_ < text_.size() &&
             std::isdigit(static_cast<unsigned char>(text_[pos_])) != 0) {
        ++pos_;
      }
    }
    return pos_ > start;
  }

  void SkipSpace() {
    while (pos_ < text_.size()) {
      const char c = text_[pos_];
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
        ++pos_;
      } else {
        break;
      }
    }
  }

  std::string_view text_;
  size_t pos_{0};
  int depth_{0};
};

inline bool IsValid(std::string_view text) {
  return IsValidUtf8Text(text) && Validator(text).Valid();
}

inline std::string EncodeBase64(std::string_view input) {
  static constexpr std::string_view kAlphabet =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve((input.size() + 2) / 3 * 4);
  size_t i = 0;
  while (i + 3 <= input.size()) {
    const auto triple =
        static_cast<uint32_t>((static_cast<unsigned char>(input[i]) << 16) |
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
    const auto b0 = static_cast<uint32_t>(static_cast<unsigned char>(input[i]));
    out.push_back(kAlphabet[(b0 >> 2) & 0x3F]);
    out.push_back(kAlphabet[(b0 & 0x03) << 4]);
    out.push_back('=');
    out.push_back('=');
  } else if (remainder == 2) {
    const auto b0 = static_cast<uint32_t>(static_cast<unsigned char>(input[i]));
    const auto b1 =
        static_cast<uint32_t>(static_cast<unsigned char>(input[i + 1]));
    out.push_back(kAlphabet[(b0 >> 2) & 0x3F]);
    out.push_back(kAlphabet[((b0 & 0x03) << 4) | ((b1 >> 4) & 0x0F)]);
    out.push_back(kAlphabet[(b1 & 0x0F) << 2]);
    out.push_back('=');
  }
  return out;
}

// Renders a Value in JSON text form (GoogleSQL TO_JSON semantics):
// - JSON (kVarChar with IsJson()): validated UTF-8, passes through verbatim.
// - STRING (plain kVarChar): validated UTF-8, always JSON-quoted (even if the
//   text happens to look like "{...}"). Invalid UTF-8 is rejected with
//   kInvalidArgument.
// - BYTES (kBytes): RFC 4648 Base64-encoded JSON string.
// - Numerics render bare (non-finite doubles quoted); arrays & structs recurse;
//   NULL -> null.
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
      if (value.IsJson()) {
        return std::string(text);
      }
      return EncodeJsonString(text);
    }
    case ValueType::kBytes:
      if (value.IsVector()) {
        ASSIGN_OR_RETURN(std::string, formatted,
                         FormatVectorText(value.value.varchar_value));
        return EncodeJsonString(formatted);
      }
      return EncodeJsonString(EncodeBase64(value.value.varchar_value));
    case ValueType::kInt64: {
      // BOOL literals inside STRUCTs carry collation tag 4 on their kInt64
      // payload so TO_JSON / TO_JSON_STRING render true/false instead of 1/0
      // without altering INT64 comparison or arithmetic semantics.
      if (value.Collation() == 4) {
        return value.value.int_value != 0 ? std::string("true")
                                          : std::string("false");
      }
      constexpr int64_t kMaxSafeJsonInt = int64_t{1} << 53;
      constexpr int64_t kMinSafeJsonInt = -kMaxSafeJsonInt;
      constexpr uint64_t kMaxSafeJsonUint = uint64_t{1} << 53;
      if (value.IsUnsigned()) {
        const auto magnitude = static_cast<uint64_t>(value.value.int_value);
        std::string digits = std::to_string(magnitude);
        if (stringify_wide_numbers && magnitude > kMaxSafeJsonUint) {
          return "\"" + digits + "\"";
        }
        return digits;
      }
      const int64_t v = value.value.int_value;
      std::string digits = value.AsString();
      if (stringify_wide_numbers &&
          (v > kMaxSafeJsonInt || v < kMinSafeJsonInt)) {
        return "\"" + digits + "\"";
      }
      return digits;
    }
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      if (std::isnan(d)) {
        if (reject_non_finite_doubles) {
          return StatusError(StatusCode::kIsInfinity,
                             "NaN is not a valid JSON number");
        }
        return std::string("\"NaN\"");
      }
      if (std::isinf(d)) {
        if (reject_non_finite_doubles) {
          return StatusError(StatusCode::kIsInfinity,
                             d > 0 ? "Infinity is not a valid JSON number"
                                   : "-Infinity is not a valid JSON number");
        }
        return std::string(d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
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
      std::vector<std::string> rendered;
      rendered.reserve(elements.size());
      size_t estimated = 2;
      for (const Value& element : elements) {
        if (bool_elements && element.type == ValueType::kInt64) {
          std::string elem_json =
              element.value.int_value != 0 ? "true" : "false";
          estimated += elem_json.size();
          rendered.push_back(std::move(elem_json));
          continue;
        }
        ASSIGN_OR_RETURN(std::string, elem_json,
                         TryToJsonText(element, stringify_wide_numbers,
                                       reject_non_finite_doubles));
        estimated += elem_json.size();
        rendered.push_back(std::move(elem_json));
      }
      if (!elements.empty()) {
        estimated += elements.size() - 1;
      }
      std::string out;
      out.reserve(estimated);
      out += '[';
      for (size_t i = 0; i < rendered.size(); ++i) {
        if (i != 0U) {
          out += ',';
        }
        out += rendered[i];
      }
      out += ']';
      return out;
    }
    case ValueType::kDate:
      return EncodeJsonString(value.AsString());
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

// Formats a valid compact JSON document with 2-space indentation for
// TO_JSON_STRING(value, true).
inline std::string PrettyPrintJson(std::string_view compact) {
  std::string out;
  out.reserve(compact.size() + 32);
  int indent = 0;
  bool in_string = false;
  bool escaped = false;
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
      while (j < compact.size() && (compact[j] == ' ' || compact[j] == '\t' ||
                                    compact[j] == '\n' || compact[j] == '\r')) {
        ++j;
      }
      if (j < compact.size() && compact[j] == close) {
        out.push_back(close);
        i = j;
      } else {
        indent += 2;
        out.push_back('\n');
        out.append(static_cast<size_t>(indent), ' ');
      }
    } else if (c == '}' || c == ']') {
      indent = std::max(0, indent - 2);
      out.push_back('\n');
      out.append(static_cast<size_t>(indent), ' ');
      out.push_back(c);
    } else if (c == ',') {
      out.push_back(c);
      out.push_back('\n');
      out.append(static_cast<size_t>(indent), ' ');
    } else if (c == ':') {
      out.append(": ");
    } else if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
      out.push_back(c);
    }
  }
  return out;
}

inline std::string ToJsonText(const Value& value,
                              bool stringify_wide_numbers = false) {
  auto res = TryToJsonText(value, stringify_wide_numbers);
  if (res.HasValue()) {
    return res.MoveValue();
  }
  return EncodeJsonString(value.AsString());
}

}  // namespace tinylamb::json_text

#endif  // TINYLAMB_JSON_TEXT_HPP
