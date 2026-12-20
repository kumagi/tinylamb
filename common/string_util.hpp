/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_STRING_UTIL_HPP
#define TINYLAMB_COMMON_STRING_UTIL_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

// Empty target matches every code-point boundary (`-1` starts at `length`).
[[nodiscard]] inline int64_t InstrEmptyTargetPosition(size_t length,
                                                      int64_t position,
                                                      int64_t occurrence) {
  if (position == 0 || occurrence <= 0) {
    return 0;
  }
  const uint64_t start = position > 0 ? static_cast<uint64_t>(position - 1)
                                      : static_cast<uint64_t>(-(position + 1));
  const auto extra = static_cast<uint64_t>(occurrence - 1);
  if (start > length || extra > length - start) {
    return 0;
  }
  const auto offset = static_cast<size_t>(start + extra);
  const size_t index = position > 0 ? offset : length - offset;
  return index < static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
             ? static_cast<int64_t>(index) + 1
             : 0;
}

template <typename T>
inline void AppendInteger(std::string& out, T value) {
  std::array<char, static_cast<size_t>(std::numeric_limits<T>::digits10) + 3>
      buffer{};
  const auto res =
      std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
  if (res.ec == std::errc{}) {
    out.append(buffer.data(), res.ptr);
  } else {
    out += std::to_string(value);
  }
}

template <typename T>
[[nodiscard]] inline std::string IntegerToString(T value) {
  std::string out;
  AppendInteger(out, value);
  return out;
}

[[nodiscard]] constexpr char AsciiToLower(char c) noexcept {
  return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c;
}

[[nodiscard]] constexpr char AsciiToUpper(char c) noexcept {
  return (c >= 'a' && c <= 'z') ? static_cast<char>(c - 'a' + 'A') : c;
}

// Branchless SWAR ASCII A-Z -> a-z over 8 bytes; non-ASCII bytes preserved.
[[nodiscard]] constexpr uint64_t AsciiToLowerWord(uint64_t w) noexcept {
  constexpr uint64_t kHigh = 0x8080808080808080ULL;
  const uint64_t w_lo = w & 0x7F7F7F7F7F7F7F7FULL;
  const uint64_t is_upper =
      (~w & (w_lo + 0x3F3F3F3F3F3F3F3FULL) & (0xDADADADADADADADAULL - w_lo)) &
      kHigh;
  return w | (is_upper >> 2);
}

[[nodiscard]] inline int64_t Utf8CodePointCountSwar(
    std::string_view s) noexcept {
  const char* p = s.data();
  size_t n = s.size(), cont = 0;
  while (n >= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    cont += static_cast<size_t>(
        std::popcount(w & ~(w << 1) & 0x8080808080808080ULL));
    p += 8;
    n -= 8;
  }
  while (n-- > 0) {
    cont += static_cast<size_t>((static_cast<unsigned char>(*p++) & 0xC0U) ==
                                0x80U);
  }
  return static_cast<int64_t>(s.size() - cont);
}

[[nodiscard]] inline std::string AsciiToLower(std::string_view text) {
  std::string out(text.size(), '\0');
  const char* src = text.data();
  char* dst = out.data();
  size_t n = text.size();
  while (n >= 8) {
    uint64_t w = 0;
    std::memcpy(&w, src, sizeof(w));
    w = AsciiToLowerWord(w);
    std::memcpy(dst, &w, sizeof(w));
    src += 8;
    dst += 8;
    n -= 8;
  }
  while (n-- > 0) {
    *dst++ = AsciiToLower(*src++);
  }
  return out;
}

[[nodiscard]] inline std::string AsciiToUpper(std::string_view text) {
  std::string out(text);
  for (char& c : out) {
    c = AsciiToUpper(c);
  }
  return out;
}

[[nodiscard]] inline bool IdentifierEquals(std::string_view left,
                                           std::string_view right) noexcept {
  if (left == right) [[likely]] {
    return true;
  }
  if (left.size() != right.size()) {
    return false;
  }
  for (size_t i = 0; i < left.size(); ++i) {
    const auto lhs = static_cast<unsigned char>(left[i]);
    const auto rhs = static_cast<unsigned char>(right[i]);
    if (lhs == rhs) {
      continue;
    }
    if (lhs >= 0x80 || rhs >= 0x80) {
      if (std::tolower(lhs) != std::tolower(rhs)) {
        return false;
      }
      continue;
    }
    if (AsciiToLower(static_cast<char>(lhs)) !=
        AsciiToLower(static_cast<char>(rhs))) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline bool ContainsIdentifier(
    const std::vector<std::string>& names, std::string_view name) noexcept {
  return std::ranges::any_of(
      names, [&](const std::string& c) { return IdentifierEquals(c, name); });
}

[[nodiscard]] constexpr std::string_view TrimAsciiWhitespace(
    std::string_view text) noexcept {
  constexpr std::string_view kWs = " \t\n\r";
  const size_t first = text.find_first_not_of(kWs);
  if (first == std::string_view::npos) {
    return {};
  }
  return text.substr(first, text.find_last_not_of(kWs) - first + 1);
}

// Byte length of a valid UTF-8 sequence led by `lead` (1 for ASCII/invalid).
[[nodiscard]] constexpr size_t Utf8SequenceLength(unsigned char lead) noexcept {
  if (lead < 0x80U) {
    return 1;
  }
  if (lead >= 0xC2U && lead <= 0xDFU) {
    return 2;
  }
  if ((lead & 0xF0U) == 0xE0U) {
    return 3;
  }
  return (lead >= 0xF0U && lead <= 0xF4U) ? 4 : 1;
}

[[nodiscard]] inline bool IsValidUtf8Text(std::string_view text) {
  for (size_t i = 0; i < text.size();) {
    const auto lead = static_cast<uint8_t>(text[i]);
    if (lead < 0x80) {
      ++i;
      continue;
    }
    size_t cont = 0;
    uint8_t lo2 = 0x80, hi2 = 0xBF;
    if (lead >= 0xC2 && lead <= 0xDF) {
      cont = 1;
    } else if (lead >= 0xE0 && lead < 0xF0) {
      cont = 2;
      lo2 = lead == 0xE0 ? 0xA0 : 0x80;
      hi2 = lead == 0xED ? 0x9F : 0xBF;
    } else if (lead >= 0xF0 && lead < 0xF5) {
      cont = 3;
      lo2 = lead == 0xF0 ? 0x90 : 0x80;
      hi2 = lead == 0xF4 ? 0x8F : 0xBF;
    } else {
      return false;
    }
    if (i + cont >= text.size()) {
      return false;
    }
    for (size_t c = 1; c <= cont; ++c) {
      const auto b = static_cast<uint8_t>(text[i + c]);
      if (b < (c == 1 ? lo2 : 0x80) || b > (c == 1 ? hi2 : 0xBF)) {
        return false;
      }
    }
    i += cont + 1;
  }
  return true;
}

// Unicode White_Space code points for single-arg TRIM().
// NOLINTNEXTLINE(modernize-avoid-c-arrays): null-terminated UTF-8 byte set.
inline constexpr char kDefaultTrimCutset[] =
    " \t\n\v\f\r"
    "\xC2\x85\xC2\xA0\xE1\x9A\x80"
    "\xE2\x80\x80\xE2\x80\x81\xE2\x80\x82\xE2\x80\x83\xE2\x80\x84"
    "\xE2\x80\x85\xE2\x80\x86\xE2\x80\x87\xE2\x80\x88\xE2\x80\x89"
    "\xE2\x80\x8A\xE2\x80\xA8\xE2\x80\xA9\xE2\x80\xAF\xE2\x81\x9F\xE3\x80\x80";

[[nodiscard]] inline std::string_view TrimCodePoints(std::string_view text,
                                                     std::string_view cutset,
                                                     bool leading,
                                                     bool trailing) {
  // The default descriptor borrows a static string. A custom descriptor
  // borrows the caller's cutset until the end of this call.
  struct Cutset {
    std::array<uint64_t, 4> single_bits{};
    // Each multi-byte point takes at least two bytes. The default
    // therefore fits at compile time without any overflow storage.
    std::array<std::string_view, sizeof(kDefaultTrimCutset) / 2> multi_points{};
    size_t multi_count{};
    constexpr Cutset(std::string_view source,
                     std::vector<std::string_view>* overflow) {
      for (size_t i = 0; i < source.size();) {
        const size_t lo =
            std::min(Utf8SequenceLength(static_cast<unsigned char>(source[i])),
                     source.size() - i);
        const std::string_view pt = source.substr(i, lo);
        if (pt.size() == 1) {
          const auto b = static_cast<unsigned char>(pt[0]);
          single_bits[b >> 6] |= uint64_t{1} << (b & 63U);
        } else if (multi_count < multi_points.size()) {
          multi_points[multi_count++] = pt;
        } else {
          overflow->push_back(pt);
        }
        i += lo;
      }
    }
  };
  static constexpr Cutset whitespace(kDefaultTrimCutset, nullptr);
  std::vector<std::string_view> overflow;
  std::optional<Cutset> custom;
  const auto& points = cutset == kDefaultTrimCutset
                           ? whitespace
                           : custom.emplace(cutset, &overflow);
  const auto in_cutset = [&](std::string_view pt) -> bool {
    if (pt.size() == 1) {
      const auto b = static_cast<unsigned char>(pt[0]);
      return ((points.single_bits[b >> 6] >> (b & 63U)) & 1U) != 0U;
    }
    for (const std::string_view& known :
         std::span(points.multi_points).first(points.multi_count)) {
      if (known == pt) {
        return true;
      }
    }
    return std::ranges::find(overflow, pt) != overflow.end();
  };
  if (leading) {
    while (!text.empty()) {
      const size_t len = std::min(
          Utf8SequenceLength(static_cast<unsigned char>(text[0])), text.size());
      if (in_cutset(text.substr(0, len))) {
        text.remove_prefix(len);
      } else if (len > 1 && in_cutset(text.substr(0, 1))) {
        text.remove_prefix(1);
      } else {
        break;
      }
    }
  }
  if (trailing) {
    while (!text.empty()) {
      size_t start = text.size() - 1;
      while (start > 0 && text.size() - start < 4 &&
             (static_cast<unsigned char>(text[start]) & 0xC0U) == 0x80U) {
        --start;
      }
      size_t len = text.size() - start;
      if (Utf8SequenceLength(static_cast<unsigned char>(text[start])) != len) {
        start = text.size() - 1;
        len = 1;
      }
      if (in_cutset(text.substr(start, len))) {
        text.remove_suffix(len);
      } else if (len > 1 && in_cutset(text.substr(text.size() - 1, 1))) {
        text.remove_suffix(1);
      } else {
        break;
      }
    }
  }
  return text;
}

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_STRING_UTIL_HPP
