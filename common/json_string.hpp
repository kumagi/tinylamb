/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_JSON_STRING_HPP
#define TINYLAMB_COMMON_JSON_STRING_HPP

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "common/string_util.hpp"

namespace tinylamb::json_text {
namespace detail {

inline constexpr std::string_view kEscChars = "\"\\\b\f\n\r\t";
inline constexpr std::string_view kEscNames = "\"\\bfnrt";

}  // namespace detail

inline void AppendJsonString(std::string& out, std::string_view text) {
  out.push_back('"');
  for (const char c : text) {
    if (const size_t idx = detail::kEscChars.find(c);
        idx != std::string_view::npos) {
      out.push_back('\\');
      out.push_back(detail::kEscNames[idx]);
    } else if (static_cast<unsigned char>(c) < 0x20) {
      constexpr std::string_view kHex = "0123456789abcdef";
      const auto b = static_cast<unsigned char>(c);
      out += "\\u00";
      out.push_back(kHex[b >> 4]);
      out.push_back(kHex[b & 0x0fU]);
    } else {
      out.push_back(c);
    }
  }
  out.push_back('"');
}

inline std::string EncodeJsonString(std::string_view text) {
  std::string out;
  const size_t cap = out.max_size();
  size_t encoded_size = 2;
  for (unsigned char b : text) {
    const size_t bytes =
        detail::kEscChars.find(static_cast<char>(b)) != std::string_view::npos
            ? 2
            : (b < 0x20 ? 6 : 1);
    if (bytes > cap - encoded_size) {
      throw std::length_error("encoded JSON string is too large");
    }
    encoded_size += bytes;
  }
  out.reserve(encoded_size);
  if (encoded_size - 2 == text.size()) {
    out.push_back('"');
    out.append(text);
    out.push_back('"');
  } else {
    AppendJsonString(out, text);
  }
  return out;
}

inline std::optional<std::string> TryEncodeJsonString(std::string_view text) {
  if (!IsValidUtf8Text(text)) {
    return std::nullopt;
  }
  return EncodeJsonString(text);
}

inline std::optional<std::string> DecodeJsonString(std::string_view text) {
  if (text.size() < 2 || text.front() != '"' || text.back() != '"' ||
      !IsValidUtf8Text(text)) {
    return std::nullopt;
  }
  std::string out;
  out.reserve(text.size());
  size_t offset = 1;
  const size_t end = text.size() - 1;
  auto hex4 = [&]() -> std::optional<uint32_t> {
    if (end - offset < 4) {
      return std::nullopt;
    }
    uint32_t code = 0;
    for (size_t j = 0; j < 4; ++j) {
      const char d = text[offset++];
      uint32_t v = 0;
      if (d >= '0' && d <= '9') {
        v = static_cast<uint32_t>(d - '0');
      } else if (d >= 'a' && d <= 'f') {
        v = static_cast<uint32_t>(d - 'a' + 10);
      } else if (d >= 'A' && d <= 'F') {
        v = static_cast<uint32_t>(d - 'A' + 10);
      } else {
        return std::nullopt;
      }
      code = (code << 4) | v;
    }
    return code;
  };
  while (offset < end) {
    const char c = text[offset++];
    if (c == '"' || static_cast<unsigned char>(c) < 0x20) {
      return std::nullopt;
    }
    if (c != '\\') {
      out.push_back(c);
      continue;
    }
    if (offset == end) {
      return std::nullopt;
    }
    const char esc = text[offset++];
    if (esc == '/') {
      out.push_back('/');
    } else if (const size_t idx = detail::kEscNames.find(esc);
               idx != std::string_view::npos) {
      out.push_back(detail::kEscChars[idx]);
    } else if (esc == 'u') {
      auto code = hex4();
      if (!code) {
        return std::nullopt;
      }
      if (*code >= 0xD800 && *code <= 0xDBFF) {
        if (end - offset < 6 || text.substr(offset, 2) != "\\u") {
          return std::nullopt;
        }
        offset += 2;
        const auto low = hex4();
        if (!low || *low < 0xDC00 || *low > 0xDFFF) {
          return std::nullopt;
        }
        *code = 0x10000 + (((*code - 0xD800) << 10) | (*low - 0xDC00));
      } else if (*code >= 0xDC00 && *code <= 0xDFFF) {
        return std::nullopt;
      }
      if (*code < 0x80) {
        out.push_back(static_cast<char>(*code));
      } else if (*code < 0x800) {
        out.push_back(static_cast<char>(0xC0 | (*code >> 6)));
        out.push_back(static_cast<char>(0x80 | (*code & 0x3F)));
      } else if (*code < 0x10000) {
        out.push_back(static_cast<char>(0xE0 | (*code >> 12)));
        out.push_back(static_cast<char>(0x80 | ((*code >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (*code & 0x3F)));
      } else {
        out.push_back(static_cast<char>(0xF0 | (*code >> 18)));
        out.push_back(static_cast<char>(0x80 | ((*code >> 12) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | ((*code >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (*code & 0x3F)));
      }
    } else {
      return std::nullopt;
    }
  }
  return out;
}

}  // namespace tinylamb::json_text

#endif  // TINYLAMB_COMMON_JSON_STRING_HPP
