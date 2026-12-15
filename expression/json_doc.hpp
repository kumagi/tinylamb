/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JSON_DOC_HPP
#define TINYLAMB_JSON_DOC_HPP

// Shared in-memory JSON document model for the JSON function family.

#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/json_string.hpp"
#include "common/status_or.hpp"
#include "expression/json_text.hpp"
#include "type/value.hpp"

namespace tinylamb::json_doc {

struct JVal {
  enum Type : std::uint8_t { kNull, kBool, kNum, kStr, kArr, kObj } type{kNull};
  bool b{false};
  double num{0.0};
  std::string str{};
  std::string_view raw{};
  // Synthetic documents own their source; parsed external documents borrow it.
  std::shared_ptr<const std::string> source_owner{};
  std::vector<std::shared_ptr<JVal>> arr{};
  std::vector<std::pair<std::string, std::shared_ptr<JVal>>> obj{};

  [[nodiscard]] std::string canonical() const {
    switch (type) {
      case kNull:
        return "null";
      case kBool:
        return b ? "true" : "false";
      case kNum: {
        // Preserve original numeric spelling (up to 76 digits) over double.
        if (!raw.empty()) {
          return std::string(raw);
        }
        if (!std::isfinite(num)) {
          return "null";
        }
        if (std::floor(num) == num && std::abs(num) < 1e15) {
          return (num == 0.0 && std::signbit(num))
                     ? "-0"
                     : std::to_string(static_cast<int64_t>(num));
        }
        std::array<char, 32> buf{};
        const auto [end, ec] =
            std::to_chars(buf.data(), buf.data() + buf.size(), num);
        return ec != std::errc()
                   ? std::to_string(num)
                   : std::string(buf.data(),
                                 static_cast<size_t>(end - buf.data()));
      }
      case kStr:
        return json_text::EncodeJsonString(str);
      case kArr:
      case kObj: {
        std::string res = type == kArr ? "[" : "{";
        const size_t n = type == kArr ? arr.size() : obj.size();
        res.reserve(n + 2);
        for (size_t i = 0; i < n; ++i) {
          if (i > 0) {
            res += ',';
          }
          if (type == kArr) {
            if (arr[i]) {
              res += arr[i]->canonical();
            }
          } else {
            json_text::AppendJsonString(res, obj[i].first);
            res += ':';
            res += obj[i].second ? obj[i].second->canonical() : "null";
          }
        }
        res += type == kArr ? ']' : '}';
        return res;
      }
    }
    return "null";
  }
};

inline void SkipWs(std::string_view& s) {
  while (!s.empty() && json_text::IsJsonSpace(s.front())) {
    s.remove_prefix(1);
  }
}
inline std::string_view TrimWs(std::string_view s) {
  SkipWs(s);
  while (!s.empty() && json_text::IsJsonSpace(s.back())) {
    s.remove_suffix(1);
  }
  return s;
}
inline bool ConsumeHex4(std::string_view& s, uint32_t* out) {
  return json_text::ConsumeHex(s, 4, out);
}
inline void AppendUtf8(std::string& res, uint32_t code) {
  if (code < 0x80) {
    res.push_back(static_cast<char>(code));
  } else if (code < 0x800) {
    res.push_back(static_cast<char>(0xC0 | (code >> 6U)));
    res.push_back(static_cast<char>(0x80 | (code & 0x3FU)));
  } else if (code < 0x10000) {
    res.push_back(static_cast<char>(0xE0 | (code >> 12U)));
    res.push_back(static_cast<char>(0x80 | ((code >> 6U) & 0x3FU)));
    res.push_back(static_cast<char>(0x80 | (code & 0x3FU)));
  } else {
    res.push_back(static_cast<char>(0xF0 | (code >> 18U)));
    res.push_back(static_cast<char>(0x80 | ((code >> 12U) & 0x3FU)));
    res.push_back(static_cast<char>(0x80 | ((code >> 6U) & 0x3FU)));
    res.push_back(static_cast<char>(0x80 | (code & 0x3FU)));
  }
}
inline bool TakeChar(std::string_view& s, char ch) {
  if (!s.empty() && s.front() == ch) {
    s.remove_prefix(1);
    return true;
  }
  return false;
}
inline std::string ParseJsonStringToken(std::string_view& s, char quote = '"',
                                        bool* closed = nullptr,
                                        bool* valid = nullptr) {
  bool cd = false;
  bool vd = true;
  bool& is_closed = closed != nullptr ? *closed : cd;
  bool& ok = valid != nullptr ? *valid : vd;
  is_closed = false;
  ok = true;
  std::string res;
  if (!TakeChar(s, quote)) {
    ok = false;
    return res;
  }
  constexpr std::string_view kEscK = "ntrbf\"\\/";
  constexpr std::string_view kEscV = "\n\t\r\b\f\"\\/";
  while (!s.empty()) {
    const char c = s.front();
    s.remove_prefix(1);
    if (c == quote) {
      is_closed = true;
      break;
    }
    if (c != '\\') {
      res += c;
      continue;
    }
    if (s.empty()) {
      ok = false;
      break;
    }
    const char esc = s.front();
    s.remove_prefix(1);
    if (const size_t k = kEscK.find(esc); k != std::string_view::npos) {
      res += kEscV[k];
    } else if (esc == 'u') {
      uint32_t code = 0;
      if (!ConsumeHex4(s, &code)) {
        ok = false;
        res += esc;
        continue;
      }
      if (code >= 0xD800 && code <= 0xDBFF && s.size() >= 6 && s[0] == '\\' &&
          s[1] == 'u') {
        const std::string_view saved = s;
        s.remove_prefix(2);
        uint32_t low = 0;
        if (ConsumeHex4(s, &low) && low >= 0xDC00 && low <= 0xDFFF) {
          code = 0x10000 + (((code - 0xD800) << 10U) | (low - 0xDC00));
        } else {
          s = saved;
        }
      }
      if (code >= 0xD800 && code <= 0xDFFF) {
        ok = false;
        code = 0xFFFD;
      }
      AppendUtf8(res, code);
    } else {
      if (esc != '\'' || quote != '\'') {
        ok = false;
      }
      res += esc;
    }
  }
  return res;
}

inline JVal ParseJsonSimple(std::string_view& s, size_t depth = 0) {
  SkipWs(s);
  JVal v;
  if (depth > 256 || s.empty()) {
    return v;
  }
  const std::string_view start = s;
  if (s.starts_with("null") || s.starts_with("true") ||
      s.starts_with("false")) {
    const char f = s.front();
    v.type = f == 'n' ? JVal::kNull : JVal::kBool;
    v.b = (f == 't');
    s.remove_prefix(f == 'f' ? 5 : 4);
  } else if (s.front() == '"') {
    v.type = JVal::kStr;
    v.str = ParseJsonStringToken(s);
  } else if (TakeChar(s, '[')) {
    v.type = JVal::kArr;
    for (SkipWs(s); !s.empty() && s.front() != ']'; SkipWs(s)) {
      const size_t before = s.size();
      v.arr.push_back(std::make_shared<JVal>(ParseJsonSimple(s, depth + 1)));
      if (s.size() >= before) {
        break;
      }
      SkipWs(s);
      TakeChar(s, ',');
    }
    TakeChar(s, ']');
  } else if (TakeChar(s, '{')) {
    v.type = JVal::kObj;
    std::unordered_map<std::string, size_t> key_index;
    for (SkipWs(s); !s.empty() && s.front() != '}'; SkipWs(s)) {
      if (s.front() != '"') {
        break;
      }
      std::string key = ParseJsonStringToken(s);
      SkipWs(s);
      TakeChar(s, ':');
      auto child = std::make_shared<JVal>(ParseJsonSimple(s, depth + 1));
      const bool dup = !key_index.empty()
                           ? key_index.contains(key)
                           : std::ranges::any_of(v.obj, [&](const auto& p) {
                               return p.first == key;
                             });
      if (!dup) {
        if (!key_index.empty()) {
          key_index.emplace(key, v.obj.size());
        }
        v.obj.emplace_back(std::move(key), std::move(child));
        if (key_index.empty() && v.obj.size() >= 16) {
          key_index.reserve(v.obj.size() * 2);
          for (size_t i = 0; i < v.obj.size(); ++i) {
            key_index.emplace(v.obj[i].first, i);
          }
        }
      }
      SkipWs(s);
      TakeChar(s, ',');
    }
    TakeChar(s, '}');
  } else {
    size_t len = 0;
    while (len < s.size() &&
           (std::isdigit(static_cast<unsigned char>(s[len])) != 0 ||
            s[len] == '-' || s[len] == '+' || s[len] == '.' || s[len] == 'e' ||
            s[len] == 'E')) {
      ++len;
    }
    if (len == 0) {
      return v;
    }
    const std::string num_str(s.substr(0, len));
    s.remove_prefix(len);
    v.type = JVal::kNum;
    v.num = std::strtod(num_str.c_str(), nullptr);
  }
  v.raw = start.substr(0, start.size() - s.size());
  return v;
}
inline std::string_view TypeName(const JVal& v) {
  static constexpr std::array<std::string_view, 6> kT = {
      "null", "boolean", "number", "string", "array", "object"};
  return kT[static_cast<size_t>(v.type)];
}
enum class OpStatus { kOk, kInvalidPath, kOutOfBounds, kExists, kMissing };

struct PathSegment {
  bool is_index{false};
  std::string key{};
  int64_t index{0};
};

inline std::optional<std::vector<PathSegment>> ParsePathSegments(
    std::string_view path) {
  std::vector<PathSegment> segments;
  if (!TakeChar(path, '$')) {
    return std::nullopt;
  }
  const auto read_q = [&](char q) -> std::optional<std::string> {
    bool closed = false, valid = true;
    std::string k = ParseJsonStringToken(path, q, &closed, &valid);
    if (!closed || !valid) {
      return std::nullopt;
    }
    return k;
  };
  while (!path.empty()) {
    if (TakeChar(path, '.')) {
      if (path.empty()) {
        break;
      }
      std::string key;
      if (path.front() == '"') {
        auto qk = read_q('"');
        if (!qk) {
          return std::nullopt;
        }
        key = std::move(*qk);
      } else {
        while (!path.empty() && path.front() != '.' && path.front() != '[') {
          const char ch = path.front();
          if (ch == ']' || ch == '*' || json_text::IsJsonSpace(ch)) {
            return std::nullopt;
          }
          key += ch;
          path.remove_prefix(1);
        }
        if (key.empty()) {
          return std::nullopt;
        }
      }
      segments.push_back(PathSegment{.is_index = false, .key = std::move(key)});
    } else if (TakeChar(path, '[')) {
      SkipWs(path);
      if (!path.empty() && (path.front() == '"' || path.front() == '\'')) {
        auto qk = read_q(path.front());
        SkipWs(path);
        if (!qk || !TakeChar(path, ']')) {
          return std::nullopt;
        }
        segments.push_back(
            PathSegment{.is_index = false, .key = std::move(*qk)});
      } else {
        const bool neg = TakeChar(path, '-');
        const auto is_d = [](char c) {
          return std::isdigit(static_cast<unsigned char>(c)) != 0;
        };
        if (path.empty() || !is_d(path.front())) {
          return std::nullopt;
        }
        int64_t idx = 0;
        while (!path.empty() && is_d(path.front())) {
          const int64_t digit = path.front() - '0';
          if (idx > (std::numeric_limits<int64_t>::max() - digit) / 10) {
            return std::nullopt;
          }
          idx = (idx * 10) + digit;
          path.remove_prefix(1);
        }
        SkipWs(path);
        if (!TakeChar(path, ']')) {
          return std::nullopt;
        }
        segments.push_back(
            PathSegment{.is_index = true, .index = neg ? -idx : idx});
      }
    } else {
      return std::nullopt;
    }
  }
  return segments;
}
template <typename Obj>
inline auto* FindObjChild(Obj& obj, std::string_view key) {
  using ChildPtr = decltype(obj.front().second.get());
  for (auto& [k, child] : obj) {
    if (k == key) {
      return child.get();
    }
  }
  return ChildPtr{nullptr};
}
template <typename Document>
inline const Document* NavigateJsonPath(const Document& root,
                                        std::string_view path) {
  const auto segments = ParsePathSegments(path);
  if (!segments) {
    return nullptr;
  }
  const Document* current = &root;
  for (const PathSegment& segment : *segments) {
    if (current == nullptr) {
      return nullptr;
    }
    if (segment.is_index) {
      if (current->type != Document::kArr || segment.index < 0 ||
          std::cmp_greater_equal(segment.index, current->arr.size())) {
        return nullptr;
      }
      current = current->arr[static_cast<size_t>(segment.index)].get();
    } else {
      current = current->type == Document::kObj
                    ? FindObjChild(current->obj, segment.key)
                    : nullptr;
    }
  }
  return current;
}

inline OpStatus ResolveMutationTarget(JVal& root,
                                      const std::vector<PathSegment>& segments,
                                      bool create_intermediates, JVal** parent,
                                      JVal** slot,
                                      const PathSegment** final_segment) {
  *parent = *slot = nullptr;
  *final_segment = nullptr;
  JVal* cur = &root;
  for (size_t i = 0; i < segments.size(); ++i) {
    const PathSegment& seg = segments[i];
    const bool more = i + 1 < segments.size();
    *final_segment = &seg;
    JVal* next = nullptr;
    if (seg.is_index) {
      if (cur->type != JVal::kArr) {
        return OpStatus::kInvalidPath;
      }
      if (seg.index < 0 || static_cast<size_t>(seg.index) >= cur->arr.size()) {
        return OpStatus::kOutOfBounds;
      }
      next = cur->arr[static_cast<size_t>(seg.index)].get();
    } else {
      if (cur->type != JVal::kObj) {
        return OpStatus::kInvalidPath;
      }
      next = FindObjChild(cur->obj, seg.key);
      if (next == nullptr) {
        if (!more) {
          *parent = cur;
          *slot = nullptr;
          return OpStatus::kOk;
        }
        if (!create_intermediates) {
          return OpStatus::kMissing;
        }
        cur->obj.emplace_back(
            seg.key,
            std::make_shared<JVal>(JVal{
                .type = segments[i + 1].is_index ? JVal::kArr : JVal::kObj}));
        cur = *parent = cur->obj.back().second.get();
        *slot = nullptr;
        continue;
      }
    }
    *parent = cur;
    *slot = next;
    if (more) {
      cur = next;
    }
  }
  return OpStatus::kOk;
}

inline OpStatus WriteAtPath(JVal& root,
                            const std::vector<PathSegment>& segments,
                            std::shared_ptr<JVal> replacement,
                            bool create_missing, bool require_absent) {
  if (segments.empty()) {
    if (require_absent) {
      return OpStatus::kExists;
    }
    root = *replacement;
    return OpStatus::kOk;
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status = ResolveMutationTarget(root, segments, create_missing,
                                                &parent, &slot, &final_segment);
  if (status != OpStatus::kOk) {
    return status;
  }
  if (require_absent && (slot != nullptr || final_segment->is_index)) {
    return OpStatus::kExists;
  }
  if (!require_absent && !create_missing && slot == nullptr) {
    return OpStatus::kMissing;
  }
  if (final_segment->is_index) {
    parent->arr[static_cast<size_t>(final_segment->index)] =
        std::move(replacement);
    return OpStatus::kOk;
  }
  for (auto& [key, child] : parent->obj) {
    if (key == final_segment->key) {
      child = std::move(replacement);
      return OpStatus::kOk;
    }
  }
  parent->obj.emplace_back(final_segment->key, std::move(replacement));
  return OpStatus::kOk;
}
inline OpStatus SetAtPath(JVal& root, const std::vector<PathSegment>& segments,
                          std::shared_ptr<JVal> replacement) {
  return WriteAtPath(root, segments, std::move(replacement),
                     /*create_missing=*/true, /*require_absent=*/false);
}
inline OpStatus InsertAtPath(JVal& root,
                             const std::vector<PathSegment>& segments,
                             std::shared_ptr<JVal> replacement) {
  return WriteAtPath(root, segments, std::move(replacement),
                     /*create_missing=*/true, /*require_absent=*/true);
}
inline OpStatus ReplaceAtPath(JVal& root,
                              const std::vector<PathSegment>& segments,
                              std::shared_ptr<JVal> replacement) {
  return WriteAtPath(root, segments, std::move(replacement),
                     /*create_missing=*/false, /*require_absent=*/false);
}
inline OpStatus RemoveAtPath(JVal& root,
                             const std::vector<PathSegment>& segments) {
  if (segments.empty()) {
    root = JVal{};
    return OpStatus::kOk;
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status = ResolveMutationTarget(root, segments, false, &parent,
                                                &slot, &final_segment);
  if (status != OpStatus::kOk || slot == nullptr) {
    return status;
  }
  if (final_segment->is_index) {
    parent->arr.erase(parent->arr.begin() +
                      static_cast<ptrdiff_t>(final_segment->index));
    return OpStatus::kOk;
  }
  for (auto iter = parent->obj.begin(); iter != parent->obj.end(); ++iter) {
    if (iter->first == final_segment->key) {
      parent->obj.erase(iter);
      return OpStatus::kOk;
    }
  }
  return OpStatus::kOk;
}
inline std::optional<JVal> ParseDocument(std::string_view text) {
  std::string_view rest = text;
  JVal root = ParseJsonSimple(rest);
  SkipWs(rest);
  if (!rest.empty() || root.raw.empty()) {
    return std::nullopt;
  }
  return root;
}

namespace lax {
inline std::optional<double> ParseNumberText(std::string_view text) {
  const std::string_view trimmed = TrimWs(text);
  if (trimmed.empty() || (trimmed.size() >= 2 && trimmed[0] == '0' &&
                          (trimmed[1] == 'x' || trimmed[1] == 'X'))) {
    return std::nullopt;
  }
  std::string buffer(trimmed);
  char* parse_end = nullptr;
  const double value = std::strtod(buffer.c_str(), &parse_end);
  if (parse_end == nullptr || *parse_end != '\0' || !std::isfinite(value)) {
    return std::nullopt;
  }
  return value;
}
inline std::optional<bool> ParseBoolText(std::string_view text) {
  if (text == "true" || text == "TRUE" || text == "True") {
    return true;
  }
  if (text == "false" || text == "FALSE" || text == "False") {
    return false;
  }
  return std::nullopt;
}
}  // namespace lax

enum class ExactIntStatus : uint8_t { kOk, kOutOfRange, kNotInt };

inline ExactIntStatus TryParseExactInt64(std::string_view sv, int64_t* out) {
  sv = TrimWs(sv);
  if (sv.empty()) {
    return ExactIntStatus::kNotInt;
  }
  if (sv.front() == '+') {
    sv.remove_prefix(1);
    if (sv.empty()) {
      return ExactIntStatus::kNotInt;
    }
  }
  int64_t exact = 0;
  const auto [ptr, ec] =
      std::from_chars(sv.data(), sv.data() + sv.size(), exact);
  if (ptr == sv.data() + sv.size()) {
    if (ec == std::errc()) {
      *out = exact;
      return ExactIntStatus::kOk;
    }
    if (ec == std::errc::result_out_of_range) {
      return ExactIntStatus::kOutOfRange;
    }
  }
  return ExactIntStatus::kNotInt;
}

inline Value LaxToInt64(const JVal& v) {
  if (v.type == JVal::kBool) {
    return Value(v.b ? int64_t{1} : int64_t{0});
  }
  if (v.type != JVal::kNum && v.type != JVal::kStr) {
    return {};
  }
  const std::string_view src = v.type == JVal::kNum ? v.raw : v.str;
  if (!src.empty()) {
    int64_t exact = 0;
    const ExactIntStatus st = TryParseExactInt64(src, &exact);
    if (st != ExactIntStatus::kNotInt) {
      return st == ExactIntStatus::kOk ? Value(exact) : Value{};
    }
  }
  double d = v.num;
  if (v.type == JVal::kStr) {
    const std::optional<double> parsed = lax::ParseNumberText(v.str);
    if (!parsed) {
      return {};
    }
    d = *parsed;
  }
  return (std::isfinite(d) && d >= -9223372036854775808.0 &&
          d < 9223372036854775808.0)
             ? Value(static_cast<int64_t>(d))
             : Value{};
}
inline Value LaxToDouble(const JVal& v) {
  switch (v.type) {
    case JVal::kNum:
      return std::isfinite(v.num) ? Value(v.num) : Value{};
    case JVal::kStr: {
      const std::optional<double> parsed = lax::ParseNumberText(v.str);
      return parsed ? Value(*parsed) : Value{};
    }
    case JVal::kBool:
      return Value(v.b ? 1.0 : 0.0);
    default:
      return {};
  }
}
inline Value LaxToBool(const JVal& v) {
  switch (v.type) {
    case JVal::kBool:
      return Value(v.b ? int64_t{1} : int64_t{0});
    case JVal::kNum:
      return std::isfinite(v.num)
                 ? Value(v.num != 0.0 ? int64_t{1} : int64_t{0})
                 : Value{};
    case JVal::kStr: {
      if (const std::optional<bool> flag = lax::ParseBoolText(v.str)) {
        return Value(*flag ? int64_t{1} : int64_t{0});
      }
      const std::optional<double> parsed = lax::ParseNumberText(v.str);
      return parsed ? Value(*parsed != 0.0 ? int64_t{1} : int64_t{0}) : Value{};
    }
    default:
      return {};
  }
}
inline Value LaxToString(const JVal& v) {
  switch (v.type) {
    case JVal::kStr:
      return Value(std::string(v.str));
    case JVal::kNum:
    case JVal::kBool:
    case JVal::kNull:
      return Value(std::string(v.raw));
    default:
      return {};
  }
}

namespace family {

inline StatusOr<JVal> TryJValFromSqlValue(const Value& value) {
  if (value.IsNull()) {
    return JVal{};
  }
  ASSIGN_OR_RETURN(std::string, json_str, json_text::TryToJsonText(value));
  auto text = std::make_shared<const std::string>(std::move(json_str));
  std::string_view rest = *text;
  JVal document = ParseJsonSimple(rest);
  std::vector<JVal*> pending{&document};
  while (!pending.empty()) {
    JVal* node = pending.back();
    pending.pop_back();
    node->source_owner = text;
    for (const auto& child : node->arr) {
      if (child) {
        pending.push_back(child.get());
      }
    }
    for (const auto& [key, child] : node->obj) {
      if (child) {
        pending.push_back(child.get());
      }
    }
  }
  return document;
}
inline std::string TextOf(const Value& value) {
  return value.type == ValueType::kVarChar
             ? std::string(value.value.varchar_value)
             : value.AsString();
}
inline std::string Lower(std::string_view name) { return AsciiToLower(name); }

inline bool IsJsonFamilyFunction(std::string_view func_name) {
  static const std::unordered_set<std::string_view> kNames = {
      "json_type",   "json_keys",    "json_array_length", "json_set",
      "json_insert", "json_replace", "json_remove",       "json_array",
      "json_object", "lax_int64",    "lax_float64",       "lax_bool",
      "lax_string",  "int64",        "float64",           "bool"};
  return kNames.contains(Lower(func_name));
}
inline StatusOr<JVal> ParseStrictDocument(std::string_view text,
                                          const std::string& name) {
  std::optional<JVal> root =
      json_text::IsValid(text) ? ParseDocument(text) : std::nullopt;
  if (!root) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + ": invalid JSON text");
  }
  return std::move(*root);
}
inline Status CheckMutationStatus(OpStatus status, const std::string& name,
                                  const std::string& path_text) {
  if (status == OpStatus::kInvalidPath) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + ": invalid JSON path " + path_text);
  }
  if (status == OpStatus::kOutOfBounds) {
    return StatusError(StatusCode::kInvalidArgument,
                       name + ": JSON array index out of bounds");
  }
  return Status::kSuccess;
}
inline StatusOr<Value> Evaluate(std::string_view func_name,
                                const std::vector<Value>& args) {
  const std::string name = Lower(func_name);
  const auto inv = [&name](const std::string& msg) {
    return StatusError(StatusCode::kInvalidArgument, name + ": " + msg);
  };
  if (name == "json_type" || name == "json_keys" ||
      name == "json_array_length") {
    if (args.empty() || args.size() > 2) {
      return inv("requires 1 or 2 arguments");
    }
    if (args[0].IsNull() || (args.size() == 2 && args[1].IsNull())) {
      return Value();
    }
    const std::string text = TextOf(args[0]);
    ASSIGN_OR_RETURN(JVal, root, ParseStrictDocument(text, name));
    const std::string path = args.size() == 2 ? TextOf(args[1]) : "$";
    if (!ParsePathSegments(path)) {
      return inv("invalid JSON path: " + path);
    }
    const JVal* cur = NavigateJsonPath(root, path);
    if (cur == nullptr) {
      return Value();
    }
    if (name == "json_type") {
      return Value(std::string(TypeName(*cur)));
    }
    if (name == "json_array_length") {
      return cur->type == JVal::kArr
                 ? Value(static_cast<int64_t>(cur->arr.size()))
                 : Value();
    }
    if (cur->type != JVal::kObj) {
      return Value();
    }
    std::vector<Value> keys;
    keys.reserve(cur->obj.size());
    for (const auto& [key, child] : cur->obj) {
      (void)child;
      keys.emplace_back(std::string(key));
    }
    return Value::Array(std::move(keys), "STRING");
  }
  const bool is_rm = name == "json_remove";
  if (is_rm || name == "json_set" || name == "json_insert" ||
      name == "json_replace") {
    if (is_rm ? args.size() < 2 : (args.size() < 3 || args.size() % 2 == 0)) {
      return inv(is_rm ? "requires a JSON document and at least 1 path"
                       : "requires a JSON document and path/value pairs");
    }
    if (args[0].IsNull()) {
      return Value();
    }
    const std::string text = TextOf(args[0]);
    ASSIGN_OR_RETURN(JVal, root, ParseStrictDocument(text, name));
    const size_t step = is_rm ? 1 : 2;
    for (size_t i = 1; i + step - 1 < args.size(); i += step) {
      if (args[i].IsNull()) {
        return Value();
      }
      const std::string ptxt = TextOf(args[i]);
      const auto segs = ParsePathSegments(ptxt);
      if (!segs) {
        return inv("invalid JSON path " + ptxt);
      }
      OpStatus st = OpStatus::kOk;
      if (is_rm) {
        st = RemoveAtPath(root, *segs);
      } else {
        ASSIGN_OR_RETURN(JVal, rv, TryJValFromSqlValue(args[i + 1]));
        st = WriteAtPath(root, *segs, std::make_shared<JVal>(std::move(rv)),
                         name != "json_replace", name == "json_insert");
      }
      RETURN_IF_FAIL(CheckMutationStatus(st, name, ptxt));
    }
    return Value(root.canonical()).WithJson();
  }
  if (name == "json_array") {
    JVal arr{.type = JVal::kArr};
    arr.arr.reserve(args.size());
    for (const Value& a : args) {
      ASSIGN_OR_RETURN(JVal, ev, TryJValFromSqlValue(a));
      arr.arr.push_back(std::make_shared<JVal>(std::move(ev)));
    }
    return Value(arr.canonical()).WithJson();
  }
  if (name == "json_object") {
    if (args.size() % 2 != 0) {
      return inv("requires key/value argument pairs");
    }
    JVal obj{.type = JVal::kObj};
    for (size_t i = 0; i + 1 < args.size(); i += 2) {
      if (args[i].IsNull()) {
        return inv("keys must not be NULL");
      }
      if (args[i].type != ValueType::kVarChar) {
        return inv("keys must be STRING values");
      }
      const std::string key = TextOf(args[i]);
      if (!IsValidUtf8Text(key)) {
        return inv("invalid UTF-8 key");
      }
      if (std::ranges::any_of(obj.obj,
                              [&](const auto& p) { return p.first == key; })) {
        return inv("duplicate key " + key);
      }
      ASSIGN_OR_RETURN(JVal, vd, TryJValFromSqlValue(args[i + 1]));
      obj.obj.emplace_back(key, std::make_shared<JVal>(std::move(vd)));
    }
    return Value(obj.canonical()).WithJson();
  }
  const bool is_lax = name == "lax_int64" || name == "lax_float64" ||
                      name == "lax_bool" || name == "lax_string";
  if (is_lax || name == "int64" || name == "float64" || name == "bool") {
    if (args.size() != 1) {
      return inv("requires 1 argument");
    }
    if (args[0].IsNull()) {
      return Value();
    }
    if (is_lax) {
      std::optional<JVal> root;
      if (args[0].type == ValueType::kVarChar) {
        if (json_text::IsValid(args[0].value.varchar_value)) {
          root = ParseDocument(args[0].value.varchar_value);
        }
      } else if (auto parsed = TryJValFromSqlValue(args[0]);
                 parsed.HasValue()) {
        root = parsed.MoveValue();
      }
      if (!root) {
        return Value();
      }
      return name == "lax_int64"     ? LaxToInt64(*root)
             : name == "lax_float64" ? LaxToDouble(*root)
             : name == "lax_bool"    ? LaxToBool(*root)
                                     : LaxToString(*root);
    }
    if (args[0].type != ValueType::kVarChar || !args[0].IsJson()) {
      return inv("argument must be a JSON value");
    }
    ASSIGN_OR_RETURN(JVal, root,
                     ParseStrictDocument(args[0].value.varchar_value, name));
    if (name == "bool") {
      return root.type == JVal::kBool
                 ? StatusOr<Value>(Value(root.b ? int64_t{1} : int64_t{0}))
                 : inv("JSON value is not a boolean");
    }
    if (name == "float64") {
      return (root.type == JVal::kNum && std::isfinite(root.num))
                 ? StatusOr<Value>(Value(root.num))
                 : inv("JSON value is not a finite number");
    }
    if (root.type != JVal::kNum) {
      return inv("JSON value is not a number");
    }
    int64_t exact = 0;
    if (TryParseExactInt64(root.raw, &exact) == ExactIntStatus::kOk) {
      return Value(exact);
    }
    if (!std::isfinite(root.num) || std::trunc(root.num) != root.num ||
        root.num < -9223372036854775808.0 ||
        root.num >= 9223372036854775808.0) {
      return inv("JSON value cannot be converted to INT64: " +
                 std::string(root.raw));
    }
    return Value(static_cast<int64_t>(root.num));
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unsupported function " + name);
}

}  // namespace family

}  // namespace tinylamb::json_doc

#endif  // TINYLAMB_JSON_DOC_HPP
