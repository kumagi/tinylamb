/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JSON_DOC_HPP
#define TINYLAMB_JSON_DOC_HPP

// Shared in-memory JSON document model for the JSON function family.  This
// parser and path navigator back the constant-fold rewrite
// (expression/rewrite.cpp), the AST ground-truth evaluator
// (expression/function_call_expression.cpp) and the JSON mutation family.
// NOTE: the relational evaluator's accessor functions (JSON_EXTRACT /
// JSON_VALUE / ... in executor/detail/function_eval.cpp) still use their own
// recursive parser (`parse_j`). The two are kept in agreement on what they
// accept (EvaluateJsonFunction rejects text json_text::IsValid rejects, as
// parse_j does) and on escape decoding (\uXXXX / surrogate pairs), but they
// are separate implementations.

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

struct JVal;

struct JVal {
  enum Type : std::uint8_t { kNull, kBool, kNum, kStr, kArr, kObj } type{kNull};
  bool b{false};
  double num{0.0};
  std::string str{};
  std::string_view raw{};
  // Synthetic documents own their source; parsed external documents borrow it.
  // Propagated to descendants so extracting a node retains its raw spelling.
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
        // GoogleSQL keeps the document's original numeric token (up to 76
        // significant digits). Re-rendering through `double` would round it
        // and can even overflow INT64 (9223372036854775807 -> 9.22e18), so
        // prefer the preserved spelling whenever we have one.
        if (!raw.empty()) {
          return std::string(raw);
        }
        if (!std::isfinite(num)) {
          // JSON has no spelling for +-inf; keep the document's own text
          // (e.g. 1e999) rather than inventing a value.
          return raw.empty() ? std::string("null") : std::string(raw);
        }
        if (std::floor(num) == num && std::abs(num) < 1e15) {
          if (num == 0.0 && std::signbit(num)) {
            return {"-0"};
          }
          return std::to_string(static_cast<int64_t>(num));
        }
        // Shortest round-trip form: std::to_string's fixed six decimals
        // silently rounded 3.141592653589793 to 3.141593.
        std::array<char, 32> buffer{};
        const auto [end, ec] =
            std::to_chars(buffer.data(), buffer.data() + buffer.size(), num);
        if (ec != std::errc()) {
          return std::to_string(num);
        }
        return {buffer.data(), static_cast<size_t>(end - buffer.data())};
      }
      case kStr:
        // Full JSON escaping (control bytes as \uXXXX): the re-rendered text
        // must stay parseable by json_text::IsValid.
        return json_text::EncodeJsonString(str);
      case kArr: {
        std::string res = "[";
        res.reserve(arr.size() + 2);
        for (size_t i = 0; i < arr.size(); ++i) {
          if (i > 0) {
            res += ",";
          }
          if (arr[i]) {
            res += arr[i]->canonical();
          }
        }
        res += "]";
        return res;
      }
      case kObj: {
        std::string res = "{";
        res.reserve(obj.size() + 2);
        for (size_t i = 0; i < obj.size(); ++i) {
          if (i > 0) {
            res += ",";
          }
          json_text::AppendJsonString(res, obj[i].first);
          res += ":";
          res += obj[i].second ? obj[i].second->canonical() : "null";
        }
        res += "}";
        return res;
      }
    }
    return "null";
  }
};

inline void SkipWs(std::string_view& s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t' ||
                        s.front() == '\n' || s.front() == '\r')) {
    s.remove_prefix(1);
  }
}

inline std::string ParseJsonStringToken(std::string_view& s, char quote = '"',
                                        bool* closed = nullptr,
                                        bool* valid = nullptr) {
  std::string res;
  if (closed != nullptr) {
    *closed = false;
  }
  if (valid != nullptr) {
    *valid = true;
  }
  if (s.empty() || s.front() != quote) {
    if (valid != nullptr) {
      *valid = false;
    }
    return res;
  }
  s.remove_prefix(1);
  while (!s.empty()) {
    char c = s.front();
    s.remove_prefix(1);
    if (c == quote) {
      if (closed != nullptr) {
        *closed = true;
      }
      break;
    }
    if (c == '\\') {
      if (s.empty()) {
        if (valid != nullptr) {
          *valid = false;
        }
        break;
      }
      char esc = s.front();
      s.remove_prefix(1);
      if (esc == 'n') {
        res += '\n';
      } else if (esc == 't') {
        res += '\t';
      } else if (esc == 'r') {
        res += '\r';
      } else if (esc == 'b') {
        res += '\b';
      } else if (esc == 'f') {
        res += '\f';
      } else if (esc == '"' || esc == '\\' || esc == '/' ||
                 (quote == '\'' && esc == '\'')) {
        res += esc;
      } else if (esc == 'u') {
        // \uXXXX (with UTF-16 surrogate pairs) -> UTF-8, as the validator
        // accepts; appending "u0041" literally corrupted the value.
        const auto hex4 = [&](uint32_t* out) {
          if (s.size() < 4) {
            return false;
          }
          uint32_t code = 0;
          for (size_t j = 0; j < 4; ++j) {
            const char d = s[j];
            code <<= 4U;
            if (d >= '0' && d <= '9') {
              code |= static_cast<uint32_t>(d - '0');
            } else if (d >= 'a' && d <= 'f') {
              code |= static_cast<uint32_t>(d - 'a' + 10);
            } else if (d >= 'A' && d <= 'F') {
              code |= static_cast<uint32_t>(d - 'A' + 10);
            } else {
              return false;
            }
          }
          s.remove_prefix(4);
          *out = code;
          return true;
        };
        uint32_t code = 0;
        if (!hex4(&code)) {
          if (valid != nullptr) {
            *valid = false;
          }
          res += esc;
          continue;
        }
        if (code >= 0xD800 && code <= 0xDBFF && s.size() >= 6 && s[0] == '\\' &&
            s[1] == 'u') {
          std::string_view saved = s;
          s.remove_prefix(2);
          uint32_t low = 0;
          if (hex4(&low) && low >= 0xDC00 && low <= 0xDFFF) {
            code = 0x10000 + (((code - 0xD800) << 10U) | (low - 0xDC00));
          } else {
            s = saved;
          }
        }
        if (code >= 0xD800 && code <= 0xDFFF) {
          if (valid != nullptr) {
            *valid = false;
          }
          code = 0xFFFD;
        }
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
      } else {
        if (valid != nullptr) {
          *valid = false;
        }
        res += esc;
      }
    } else {
      res += c;
    }
  }
  return res;
}

inline JVal ParseJsonSimple(std::string_view& s, size_t depth = 0);

inline JVal ParseJsonSimple(std::string_view& s, size_t depth) {
  SkipWs(s);
  JVal v;
  // Bound recursion: a hostile nest of '[' or '{' would otherwise blow the
  // stack (Bug 68, mirrored in expression_eval.cpp's parse_j).
  // T2407: the strict validator (json_text.hpp kMaxDepth) documents its
  // bound as "shallow enough that the per-level frame cannot exhaust an
  // 8 MiB stack" at 256; parsing 512 here let the lenient parser recurse
  // twice as deep as the budget the sibling component proved safe -- the
  // same input now ends at the same level everywhere.
  constexpr size_t kMaxJsonDepth = 256;
  if (depth > kMaxJsonDepth) {
    return v;
  }
  if (s.empty()) {
    return v;
  }
  std::string_view start = s;
  if (s.starts_with("null")) {
    s.remove_prefix(4);
    v.type = JVal::kNull;
    v.raw = start.substr(0, 4);
    return v;
  }
  if (s.starts_with("true")) {
    s.remove_prefix(4);
    v.type = JVal::kBool;
    v.b = true;
    v.raw = start.substr(0, 4);
    return v;
  }
  if (s.starts_with("false")) {
    s.remove_prefix(5);
    v.type = JVal::kBool;
    v.b = false;
    v.raw = start.substr(0, 5);
    return v;
  }
  if (s.front() == '"') {
    v.type = JVal::kStr;
    v.str = ParseJsonStringToken(s);
    v.raw = start.substr(0, start.size() - s.size());
    return v;
  }
  if (s.front() == '[') {
    s.remove_prefix(1);
    v.type = JVal::kArr;
    SkipWs(s);
    while (!s.empty() && s.front() != ']') {
      const size_t before = s.size();
      v.arr.push_back(std::make_shared<JVal>(ParseJsonSimple(s, depth + 1)));
      // An unrecognized token consumes nothing (empty JVal); without a
      // progress check "[x" would loop forever and exhaust memory.
      if (s.size() >= before) {
        break;
      }
      SkipWs(s);
      if (!s.empty() && s.front() == ',') {
        s.remove_prefix(1);
        SkipWs(s);
      }
    }
    if (!s.empty() && s.front() == ']') {
      s.remove_prefix(1);
    }
    v.raw = start.substr(0, start.size() - s.size());
    return v;
  }
  if (s.front() == '{') {
    s.remove_prefix(1);
    v.type = JVal::kObj;
    SkipWs(s);
    std::unordered_map<std::string, size_t> key_index;
    while (!s.empty() && s.front() != '}') {
      SkipWs(s);
      // SkipWs can consume the last characters, so re-check before front().
      if (s.empty() || s.front() != '"') {
        break;
      }
      std::string key = ParseJsonStringToken(s);
      SkipWs(s);
      if (!s.empty() && s.front() == ':') {
        s.remove_prefix(1);
        SkipWs(s);
      }
      JVal child = ParseJsonSimple(s, depth + 1);
      auto child_ptr = std::make_shared<JVal>(std::move(child));
      // Deduplicate duplicate object keys with first-wins semantics so
      // extraction, JSON_KEYS, JSON_SET, JSON_REMOVE, and canonical output
      // agree and match GoogleSQL compliance (strings.test).
      if (!key_index.empty()) {
        if (!key_index.contains(key)) {
          key_index.emplace(key, v.obj.size());
          v.obj.emplace_back(std::move(key), std::move(child_ptr));
        }
      } else {
        bool duplicate = false;
        for (const auto& [existing_key, existing_val] : v.obj) {
          (void)existing_val;
          if (existing_key == key) {
            duplicate = true;
            break;
          }
        }
        if (!duplicate) {
          v.obj.emplace_back(std::move(key), std::move(child_ptr));
          if (v.obj.size() >= 16) {
            key_index.reserve(v.obj.size() * 2);
            for (size_t i = 0; i < v.obj.size(); ++i) {
              key_index.emplace(v.obj[i].first, i);
            }
          }
        }
      }
      SkipWs(s);
      if (!s.empty() && s.front() == ',') {
        s.remove_prefix(1);
        SkipWs(s);
      }
    }
    if (!s.empty() && s.front() == '}') {
      s.remove_prefix(1);
    }
    v.raw = start.substr(0, start.size() - s.size());
    return v;
  }
  // Number
  size_t len = 0;
  while (len < s.size() &&
         ((std::isdigit(static_cast<unsigned char>(s[len])) != 0) ||
          s[len] == '-' || s[len] == '+' || s[len] == '.' || s[len] == 'e' ||
          s[len] == 'E')) {
    ++len;
  }
  if (len > 0) {
    std::string num_str(s.substr(0, len));
    s.remove_prefix(len);
    v.type = JVal::kNum;
    // strtod saturates instead of throwing: 1e999 becomes +inf (not a
    // silent 0) and 1e-999999 underflows to 0 exactly as IEEE requires.
    v.num = std::strtod(num_str.c_str(), nullptr);
    v.raw = start.substr(0, len);
    return v;
  }
  return v;
}

// BigQuery-style JSONTypeName: the JSON_TYPE spelling for each document kind.
inline std::string_view TypeName(const JVal& v) {
  switch (v.type) {
    case JVal::kObj:
      return "object";
    case JVal::kArr:
      return "array";
    case JVal::kStr:
      return "string";
    case JVal::kNum:
      return "number";
    case JVal::kBool:
      return "boolean";
    case JVal::kNull:
      break;
  }
  return "null";
}

// Mutation statuses for JSON_SET / JSON_INSERT / JSON_REPLACE / JSON_REMOVE.
// The callers translate them into engine error messages.
enum class OpStatus {
  kOk,
  kInvalidPath,  // path syntax error or segment/container type mismatch
  kOutOfBounds,  // array index beyond the current length (no extension)
  kExists,       // JSON_INSERT on an existing path
  kMissing       // JSON_REPLACE on a nonexistent path
};

// One parsed path hop: either an object member name or an array position.
struct PathSegment {
  bool is_index{false};
  std::string key{};
  int64_t index{0};
};

// Splits a `$`-style path into hops.  Accepts the same shapes the reader
// navigator walks: `.name`, `["name"]`, `[index]`, an optional leading `$`,
// and a bare first name.  Returns nullopt on syntax errors or empty names.
inline std::optional<std::vector<PathSegment>> ParsePathSegments(
    std::string_view path) {
  std::vector<PathSegment> segments;
  if (path.empty() || path.front() != '$') {
    return std::nullopt;
  }
  path.remove_prefix(1);
  while (!path.empty()) {
    if (path.front() == '.') {
      path.remove_prefix(1);
      if (path.empty()) {
        // GoogleSQL accepts a single trailing dot (e.g. '$.a.' or '$.').
        break;
      }
      std::string key;
      if (path.front() == '"') {
        bool closed = false;
        bool valid = true;
        key = ParseJsonStringToken(path, '"', &closed, &valid);
        if (!closed || !valid) {
          return std::nullopt;
        }
      } else {
        while (!path.empty() && path.front() != '.' && path.front() != '[') {
          const char ch = path.front();
          if (ch == ']' || ch == '*' || ch == ' ' || ch == '\t' || ch == '\n' ||
              ch == '\r') {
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
    } else if (path.front() == '[') {
      path.remove_prefix(1);
      SkipWs(path);
      if (!path.empty() && (path.front() == '"' || path.front() == '\'')) {
        const char quote = path.front();
        bool closed = false;
        bool valid = true;
        std::string key = ParseJsonStringToken(path, quote, &closed, &valid);
        SkipWs(path);
        if (!closed || !valid || path.empty() || path.front() != ']') {
          return std::nullopt;
        }
        path.remove_prefix(1);
        segments.push_back(
            PathSegment{.is_index = false, .key = std::move(key)});
      } else {
        bool negative = false;
        if (!path.empty() && path.front() == '-') {
          negative = true;
          path.remove_prefix(1);
        }
        bool digits =
            !path.empty() &&
            (std::isdigit(static_cast<unsigned char>(path.front())) != 0);
        if (!digits) {
          return std::nullopt;
        }
        int64_t idx = 0;
        while (!path.empty() &&
               (std::isdigit(static_cast<unsigned char>(path.front())) != 0)) {
          const int64_t digit = path.front() - '0';
          if (idx > (std::numeric_limits<int64_t>::max() - digit) / 10) {
            return std::nullopt;
          }
          idx = (idx * 10) + digit;
          path.remove_prefix(1);
        }
        SkipWs(path);
        if (path.empty() || path.front() != ']') {
          return std::nullopt;
        }
        path.remove_prefix(1);
        segments.push_back(
            PathSegment{.is_index = true, .index = negative ? -idx : idx});
      }
    } else {
      return std::nullopt;
    }
  }
  return segments;
}

// Shared by the AST document and the relational reader's document storage.
// Parse the complete path first: a malformed suffix must not select a prefix.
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
      if (current->type != Document::kObj) {
        return nullptr;
      }
      const Document* found = nullptr;
      for (const auto& [key, child] : current->obj) {
        if (key == segment.key) {
          found = child.get();
          break;
        }
      }
      current = found;
    }
  }
  return current;
}

// Positions `parent`/`slot` on the final hop of `segments` for mutation:
// `slot` is the existing child (nullptr when the final hop is missing) and
// `parent` is always the container owning it.  Returns kOk with
// parent==nullptr when the path is empty (whole-document assignment).
// `create_intermediates` mirrors JSON_SET/JSON_INSERT (missing intermediate
// objects are created); JSON_REPLACE refuses instead.
inline OpStatus ResolveMutationTarget(JVal& root,
                                      const std::vector<PathSegment>& segments,
                                      bool create_intermediates, JVal** parent,
                                      JVal** slot,
                                      const PathSegment** final_segment) {
  *parent = nullptr;
  *slot = nullptr;
  *final_segment = nullptr;
  if (segments.empty()) {
    return OpStatus::kOk;
  }
  JVal* cur = &root;
  for (size_t i = 0; i < segments.size(); ++i) {
    const PathSegment& segment = segments[i];
    *final_segment = &segment;
    if (segment.is_index) {
      if (cur->type != JVal::kArr) {
        return OpStatus::kInvalidPath;
      }
      if (segment.index < 0 ||
          static_cast<size_t>(segment.index) >= cur->arr.size()) {
        return OpStatus::kOutOfBounds;
      }
      *parent = cur;
      *slot = cur->arr[static_cast<size_t>(segment.index)].get();
      if (i + 1 < segments.size()) {
        cur = *slot;
      }
      continue;
    }
    if (cur->type != JVal::kObj) {
      return OpStatus::kInvalidPath;
    }
    JVal* found = nullptr;
    for (auto& [key, child] : cur->obj) {
      if (key == segment.key) {
        found = child.get();
        break;
      }
    }
    if (found == nullptr) {
      if (i + 1 < segments.size()) {
        if (!create_intermediates) {
          return OpStatus::kMissing;
        }
        // Create the missing intermediate with the kind the next segment
        // needs: an array index requires an array parent, not an object.
        const bool next_is_index =
            (i + 1 < segments.size()) && segments[i + 1].is_index;
        cur->obj.emplace_back(
            segment.key, std::make_shared<JVal>(JVal{
                             .type = next_is_index ? JVal::kArr : JVal::kObj}));
        cur = cur->obj.back().second.get();
        *parent = cur;
        *slot = nullptr;
        continue;
      }
      *parent = cur;
      *slot = nullptr;
      return OpStatus::kOk;
    }
    *parent = cur;
    *slot = found;
    if (i + 1 < segments.size()) {
      cur = found;
    }
  }
  return OpStatus::kOk;
}

// JSON_SET semantics: assign `replacement` at `path`, creating intermediate
// objects (and the final member) as needed.  Existing values are replaced.
inline OpStatus SetAtPath(JVal& root, const std::vector<PathSegment>& segments,
                          std::shared_ptr<JVal> replacement) {
  if (segments.empty()) {
    root = *replacement;
    return OpStatus::kOk;
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status =
      ResolveMutationTarget(root, segments, /*create_intermediates=*/true,
                            &parent, &slot, &final_segment);
  if (status != OpStatus::kOk) {
    return status;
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

// JSON_INSERT: like SetAtPath but refuses to overwrite an existing value.
inline OpStatus InsertAtPath(JVal& root,
                             const std::vector<PathSegment>& segments,
                             std::shared_ptr<JVal> replacement) {
  if (segments.empty()) {
    return OpStatus::kExists;  // the whole document always exists
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status =
      ResolveMutationTarget(root, segments, /*create_intermediates=*/true,
                            &parent, &slot, &final_segment);
  if (status != OpStatus::kOk) {
    return status;
  }
  if (slot != nullptr) {
    return OpStatus::kExists;
  }
  if (final_segment->is_index) {
    return OpStatus::kExists;  // in-bounds array slots always exist
  }
  parent->obj.emplace_back(final_segment->key, std::move(replacement));
  return OpStatus::kOk;
}

// JSON_REPLACE: like SetAtPath but refuses to create anything.
inline OpStatus ReplaceAtPath(JVal& root,
                              const std::vector<PathSegment>& segments,
                              std::shared_ptr<JVal> replacement) {
  if (segments.empty()) {
    root = *replacement;
    return OpStatus::kOk;
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status =
      ResolveMutationTarget(root, segments, /*create_intermediates=*/false,
                            &parent, &slot, &final_segment);
  if (status != OpStatus::kOk) {
    return status;
  }
  if (slot == nullptr) {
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
  return OpStatus::kMissing;
}

// JSON_REMOVE: clears the value at `path`.  Missing object members are a
// silent no-op (BigQuery semantics); array positions must be in bounds.
inline OpStatus RemoveAtPath(JVal& root,
                             const std::vector<PathSegment>& segments) {
  if (segments.empty()) {
    root = JVal{};  // removing the whole document yields JSON null
    return OpStatus::kOk;
  }
  JVal* parent = nullptr;
  JVal* slot = nullptr;
  const PathSegment* final_segment = nullptr;
  const OpStatus status =
      ResolveMutationTarget(root, segments, /*create_intermediates=*/false,
                            &parent, &slot, &final_segment);
  if (status != OpStatus::kOk) {
    return status;
  }
  if (slot == nullptr) {
    return OpStatus::kOk;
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

// Parses `text` fully (no trailing garbage) into a document, or returns
// nullopt when the text cannot be parsed at all.  NOTE: this is the
// deliberately lenient document parser, NOT strict RFC 8259 validation --
// it accepts spellings strict JSON rejects ('+1', '01', '{', '[').  Callers
// that need strictness gate on json_text::IsValid first.  Parse failures
// become either an error (the mutating family) or NULL (the LAX_* family).
// The `raw` views
// of the result (and its children) point into `text`, which must outlive the
// document; canonical()/str/num stay self-contained.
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
// Parses `text` as a JSON number the way strtod does, requiring the whole
// (whitespace-trimmed) string to be consumed.
inline std::optional<double> ParseNumberText(std::string_view text) {
  size_t begin = 0;
  size_t end = text.size();
  while (begin < end && (text[begin] == ' ' || text[begin] == '\t' ||
                         text[begin] == '\n' || text[begin] == '\r')) {
    ++begin;
  }
  while (end > begin && (text[end - 1] == ' ' || text[end - 1] == '\t' ||
                         text[end - 1] == '\n' || text[end - 1] == '\r')) {
    --end;
  }
  const std::string_view trimmed = text.substr(begin, end - begin);
  if (trimmed.empty()) {
    return std::nullopt;
  }
  if (trimmed.size() >= 2 && trimmed[0] == '0' &&
      (trimmed[1] == 'x' || trimmed[1] == 'X')) {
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

// LAX_INT64: numbers truncate toward zero, numeric strings parse, booleans
// become 1/0, non-finite / out-of-range / unparsable inputs yield NULL.
inline Value LaxToInt64(const JVal& v) {
  enum class ExactIntStatus : uint8_t { kOk, kOutOfRange, kNotInt };
  auto try_parse_exact_int64 = [](std::string_view sv,
                                  int64_t* out) -> ExactIntStatus {
    while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' ||
                           sv.front() == '\n' || sv.front() == '\r')) {
      sv.remove_prefix(1);
    }
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' ||
                           sv.back() == '\n' || sv.back() == '\r')) {
      sv.remove_suffix(1);
    }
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
  };
  switch (v.type) {
    case JVal::kNum: {
      if (!v.raw.empty()) {
        int64_t exact = 0;
        const ExactIntStatus st = try_parse_exact_int64(v.raw, &exact);
        if (st == ExactIntStatus::kOk) {
          return Value(exact);
        }
        if (st == ExactIntStatus::kOutOfRange) {
          return {};
        }
      }
      const double d = v.num;
      if (!std::isfinite(d) || d >= 9223372036854775808.0 ||
          d < -9223372036854775808.0) {
        return {};
      }
      return Value(static_cast<int64_t>(d));
    }
    case JVal::kStr: {
      int64_t exact = 0;
      const ExactIntStatus st = try_parse_exact_int64(v.str, &exact);
      if (st == ExactIntStatus::kOk) {
        return Value(exact);
      }
      if (st == ExactIntStatus::kOutOfRange) {
        return {};
      }
      const std::optional<double> parsed = lax::ParseNumberText(v.str);
      if (!parsed) {
        return {};
      }
      return LaxToInt64(JVal{.type = JVal::kNum, .num = *parsed});
    }
    case JVal::kBool:
      return Value(v.b ? int64_t{1} : int64_t{0});
    default:
      return {};
  }
}

// LAX_FLOAT64: numbers pass through (non-finite yields NULL), numeric strings
// parse, booleans become 1.0/0.0, everything else yields NULL.
inline Value LaxToDouble(const JVal& v) {
  switch (v.type) {
    case JVal::kNum:
      if (!std::isfinite(v.num)) {
        return {};
      }
      return Value(v.num);
    case JVal::kStr: {
      const std::optional<double> parsed = lax::ParseNumberText(v.str);
      if (!parsed) {
        return {};
      }
      return Value(*parsed);
    }
    case JVal::kBool:
      return Value(v.b ? 1.0 : 0.0);
    default:
      return {};
  }
}

// LAX_BOOL: booleans pass through, finite non-zero numbers are true,
// "true"/"false" strings (and numeric strings) convert, everything else yields
// NULL.
inline Value LaxToBool(const JVal& v) {
  switch (v.type) {
    case JVal::kBool:
      return Value(v.b ? int64_t{1} : int64_t{0});
    case JVal::kNum:
      if (!std::isfinite(v.num)) {
        return {};
      }
      return Value(v.num != 0.0 ? int64_t{1} : int64_t{0});
    case JVal::kStr: {
      if (const std::optional<bool> flag = lax::ParseBoolText(v.str)) {
        return Value(*flag ? int64_t{1} : int64_t{0});
      }
      const std::optional<double> parsed = lax::ParseNumberText(v.str);
      if (!parsed) {
        return {};
      }
      return Value(*parsed != 0.0 ? int64_t{1} : int64_t{0});
    }
    default:
      return {};
  }
}

// LAX_STRING: scalars render as their canonical JSON text, arrays/objects
// yield NULL.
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

// Converts a SQL argument into its JSON document form: NULL becomes JSON
// null; everything else goes through TryToJsonText (rejecting invalid UTF-8
// STRINGs, Base64-encoding BYTES, quoting plain STRINGs, passing JSON values
// through verbatim) and is parsed back.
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

// Same value-to-text rule the function evaluators use for string-ish
// arguments: the VARCHAR payload verbatim, anything else via AsString.
inline std::string TextOf(const Value& value) {
  if (value.type == ValueType::kVarChar) {
    return std::string(value.value.varchar_value);
  }
  return value.AsString();
}

inline std::string Lower(std::string_view name) {
  std::string lowered(name);
  for (char& c : lowered) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return lowered;
}

// True when `name` is one of the family members this evaluator owns.  Both
// function evaluators consult it before their own dispatch so neither grows
// a second, diverging implementation.
inline bool IsJsonFamilyFunction(std::string_view func_name) {
  static const std::unordered_set<std::string_view> kNames = {
      "json_type",   "json_keys",    "json_array_length", "json_set",
      "json_insert", "json_replace", "json_remove",       "json_array",
      "json_object", "lax_int64",    "lax_float64",       "lax_bool",
      "lax_string",  "int64",        "float64",           "bool"};
  return kNames.contains(Lower(func_name));
}

// The shared implementation of the JSON function family:
//
//   JSON_TYPE(json[, path])              -> VARCHAR   kind name
//   JSON_KEYS(json[, path])              -> ARRAY<STRING>
//   JSON_ARRAY_LENGTH(json[, path])      -> INT64
//   JSON_SET/INSERT/REPLACE(json, path, value[, ...]) -> VARCHAR
//   JSON_REMOVE(json, path[, ...])       -> VARCHAR
//   JSON_ARRAY(value[, ...])             -> VARCHAR
//   JSON_OBJECT(key, value[, ...])       -> VARCHAR
//   LAX_INT64/FLOAT64/BOOL/STRING(json)  -> scalar (NULL on failure)
//
// Errors are InvalidArgument, matching PARSE_JSON's rejection of malformed
// input; the LAX_* conversions never error, they yield SQL NULL.
inline StatusOr<Value> Evaluate(std::string_view func_name,
                                const std::vector<Value>& arguments) {
  const std::string name = Lower(func_name);
  const auto invalid_argument = [&name](const std::string& message) {
    return StatusError(StatusCode::kInvalidArgument, name + ": " + message);
  };

  // --- readers over (json, path) ---
  if (name == "json_type" || name == "json_keys" ||
      name == "json_array_length") {
    if (arguments.empty() || arguments.size() > 2) {
      return invalid_argument("requires 1 or 2 arguments");
    }
    if (arguments[0].IsNull() ||
        (arguments.size() == 2 && arguments[1].IsNull())) {
      return Value();
    }
    const std::string text = TextOf(arguments[0]);
    if (!json_text::IsValid(text)) {
      return invalid_argument("invalid JSON text");
    }
    const std::string path = arguments.size() == 2 ? TextOf(arguments[1]) : "$";
    const std::optional<JVal> root = ParseDocument(text);
    if (!root) {
      return invalid_argument("invalid JSON text");
    }
    const std::optional<std::vector<PathSegment>> segments =
        ParsePathSegments(path);
    if (!segments) {
      return invalid_argument("invalid JSON path: " + path);
    }
    const JVal* current = NavigateJsonPath(*root, path);
    if (current == nullptr) {
      return Value();
    }
    if (name == "json_type") {
      return Value(std::string(TypeName(*current)));
    }
    if (name == "json_array_length") {
      if (current->type != JVal::kArr) {
        return Value();
      }
      return Value(static_cast<int64_t>(current->arr.size()));
    }
    if (current->type != JVal::kObj) {
      return Value();
    }
    std::vector<Value> keys;
    keys.reserve(current->obj.size());
    for (const auto& [key, child] : current->obj) {
      keys.emplace_back(std::string(key));
    }
    return Value::Array(std::move(keys), "STRING");
  }

  // --- mutators (json, path, value[, path, value...]) ---
  if (name == "json_set" || name == "json_insert" || name == "json_replace") {
    if (arguments.size() < 3 || arguments.size() % 2 == 0) {
      return invalid_argument("requires a JSON document and path/value pairs");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    const std::string text = TextOf(arguments[0]);
    if (!json_text::IsValid(text)) {
      return invalid_argument("invalid JSON text");
    }
    std::optional<JVal> root = ParseDocument(text);
    if (!root) {
      return invalid_argument("invalid JSON text");
    }
    for (size_t i = 1; i + 1 < arguments.size(); i += 2) {
      if (arguments[i].IsNull()) {
        return Value();
      }
      const std::optional<std::vector<PathSegment>> segments =
          ParsePathSegments(TextOf(arguments[i]));
      if (!segments) {
        return invalid_argument("invalid JSON path " + TextOf(arguments[i]));
      }
      ASSIGN_OR_RETURN(JVal, repl_val, TryJValFromSqlValue(arguments[i + 1]));
      auto replacement = std::make_shared<JVal>(std::move(repl_val));
      OpStatus status = OpStatus::kOk;
      if (name == "json_set") {
        status = SetAtPath(*root, *segments, std::move(replacement));
      } else if (name == "json_insert") {
        status = InsertAtPath(*root, *segments, std::move(replacement));
      } else {
        status = ReplaceAtPath(*root, *segments, std::move(replacement));
      }
      switch (status) {
        case OpStatus::kOk:
          break;
        case OpStatus::kInvalidPath:
          return invalid_argument("invalid JSON path " + TextOf(arguments[i]));
        case OpStatus::kOutOfBounds:
          return invalid_argument("JSON array index out of bounds");
        case OpStatus::kExists:
        case OpStatus::kMissing:
          // GoogleSQL: JSON_INSERT on an existing path and JSON_REPLACE on a
          // missing path are no-ops (the value is returned unchanged), not
          // errors. Continue with the remaining path/value pairs.
          break;
      }
    }
    return Value(root->canonical()).WithJson();
  }

  if (name == "json_remove") {
    if (arguments.size() < 2) {
      return invalid_argument("requires a JSON document and at least 1 path");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    const std::string text = TextOf(arguments[0]);
    if (!json_text::IsValid(text)) {
      return invalid_argument("invalid JSON text");
    }
    std::optional<JVal> root = ParseDocument(text);
    if (!root) {
      return invalid_argument("invalid JSON text");
    }
    for (size_t i = 1; i < arguments.size(); ++i) {
      if (arguments[i].IsNull()) {
        return Value();
      }
      const std::optional<std::vector<PathSegment>> segments =
          ParsePathSegments(TextOf(arguments[i]));
      if (!segments) {
        return invalid_argument("invalid JSON path " + TextOf(arguments[i]));
      }
      const OpStatus status = RemoveAtPath(*root, *segments);
      if (status == OpStatus::kOutOfBounds) {
        return invalid_argument("JSON array index out of bounds");
      }
      if (status == OpStatus::kInvalidPath) {
        return invalid_argument("invalid JSON path " + TextOf(arguments[i]));
      }
    }
    return Value(root->canonical()).WithJson();
  }

  // --- constructors ---
  if (name == "json_array") {
    JVal array{.type = JVal::kArr};
    array.arr.reserve(arguments.size());
    for (const Value& argument : arguments) {
      ASSIGN_OR_RETURN(JVal, elem_val, TryJValFromSqlValue(argument));
      array.arr.push_back(std::make_shared<JVal>(std::move(elem_val)));
    }
    return Value(array.canonical()).WithJson();
  }

  if (name == "json_object") {
    if (arguments.size() % 2 != 0) {
      return invalid_argument("requires key/value argument pairs");
    }
    JVal object{.type = JVal::kObj};
    for (size_t i = 0; i + 1 < arguments.size(); i += 2) {
      if (arguments[i].IsNull()) {
        return invalid_argument("keys must not be NULL");
      }
      if (arguments[i].type != ValueType::kVarChar) {
        return invalid_argument("keys must be STRING values");
      }
      const std::string key = TextOf(arguments[i]);
      if (!IsValidUtf8Text(key)) {
        return invalid_argument("invalid UTF-8 key");
      }
      for (const auto& [existing, child] : object.obj) {
        if (existing == key) {
          return invalid_argument("duplicate key " + key);
        }
      }
      ASSIGN_OR_RETURN(JVal, val_doc, TryJValFromSqlValue(arguments[i + 1]));
      object.obj.emplace_back(key, std::make_shared<JVal>(std::move(val_doc)));
    }
    return Value(object.canonical()).WithJson();
  }

  // --- LAX_* coercions ---
  if (name == "lax_int64" || name == "lax_float64" || name == "lax_bool" ||
      name == "lax_string") {
    if (arguments.size() != 1) {
      return invalid_argument("requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    // A VARCHAR argument carries JSON *text* and must be parsed as a
    // document.  Every other SQL value already has a typed representation:
    // rendering it to text first would conflate e.g. INT64 42 with VARCHAR
    // "42" (and could change the type of a quoted string value), so build its
    // JSON form directly instead of round-tripping through TextOf.
    std::optional<JVal> root;
    if (arguments[0].type == ValueType::kVarChar) {
      if (!json_text::IsValid(arguments[0].value.varchar_value)) {
        return Value();  // the LAX family never errors on malformed input
      }
      // Parsed scalar spellings borrow the input. The argument lives through
      // the LAX conversion, including LAX_STRING's copy of the raw text.
      root = ParseDocument(arguments[0].value.varchar_value);
    } else {
      auto parsed = TryJValFromSqlValue(arguments[0]);
      if (!parsed.HasValue()) {
        return Value();  // the LAX family never errors on malformed input
      }
      root = parsed.MoveValue();
    }
    if (!root) {
      return Value();  // the LAX family never errors on malformed input
    }
    if (name == "lax_int64") {
      return LaxToInt64(*root);
    }
    if (name == "lax_float64") {
      return LaxToDouble(*root);
    }
    if (name == "lax_bool") {
      return LaxToBool(*root);
    }
    return LaxToString(*root);
  }

  // --- strict JSON converters: INT64(JSON), FLOAT64(JSON), BOOL(JSON) ---
  if (name == "int64" || name == "float64" || name == "bool") {
    if (arguments.size() != 1) {
      return invalid_argument("requires 1 argument");
    }
    if (arguments[0].IsNull()) {
      return Value();
    }
    if (arguments[0].type != ValueType::kVarChar || !arguments[0].IsJson()) {
      return invalid_argument("argument must be a JSON value");
    }
    const std::string_view json_text = arguments[0].value.varchar_value;
    if (!json_text::IsValid(json_text)) {
      return invalid_argument("invalid JSON text");
    }
    const std::optional<JVal> root = ParseDocument(json_text);
    if (!root) {
      return invalid_argument("invalid JSON text");
    }
    if (name == "bool") {
      if (root->type != JVal::kBool) {
        return invalid_argument("JSON value is not a boolean");
      }
      return Value(root->b ? int64_t{1} : int64_t{0});
    }
    if (name == "float64") {
      if (root->type != JVal::kNum || !std::isfinite(root->num)) {
        return invalid_argument("JSON value is not a finite number");
      }
      return Value(root->num);
    }
    // name == "int64"
    if (root->type != JVal::kNum) {
      return invalid_argument("JSON value is not a number");
    }
    // Try exact integer parse from raw JSON text first so values above 2^53
    // (up to INT64_MAX / INT64_MIN) do not lose precision via double.
    int64_t exact = 0;
    const char* begin = root->raw.data();
    const char* end = begin + root->raw.size();
    const auto [ptr, ec] = std::from_chars(begin, end, exact);
    if (ec == std::errc{} && ptr == end) {
      return Value(exact);
    }
    // Fall back to finite double check for forms like 1.0 or 1e2.
    if (!std::isfinite(root->num) || std::trunc(root->num) != root->num ||
        root->num < -9223372036854775808.0 ||
        root->num >= 9223372036854775808.0) {
      return invalid_argument("JSON value cannot be converted to INT64: " +
                              std::string(root->raw));
    }
    return Value(static_cast<int64_t>(root->num));
  }

  return StatusError(StatusCode::kInvalidArgument,
                     "unsupported function " + name);
}

}  // namespace family

}  // namespace tinylamb::json_doc

#endif  // TINYLAMB_JSON_DOC_HPP
