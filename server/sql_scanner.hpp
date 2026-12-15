/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SERVER_SQL_SCANNER_HPP
#define TINYLAMB_SERVER_SQL_SCANNER_HPP

#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string_view>

#include "common/string_util.hpp"

namespace tinylamb::pgwire {

[[nodiscard]] constexpr bool IsSqlWordStart(char ch) noexcept {
  return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_';
}

[[nodiscard]] constexpr bool IsSqlWordCont(char ch) noexcept {
  return IsSqlWordStart(ch) || (ch >= '0' && ch <= '9');
}

[[nodiscard]] inline bool IsSqlIdentChar(unsigned char ch) noexcept {
  return std::isalnum(ch) != 0 || ch == '_' || ch == '$';
}

[[nodiscard]] inline std::string_view TrimSqlAscii(
    std::string_view sv) noexcept {
  size_t begin = 0;
  while (begin < sv.size() &&
         std::isspace(static_cast<unsigned char>(sv[begin])) != 0) {
    ++begin;
  }
  size_t end = sv.size();
  while (end > begin &&
         std::isspace(static_cast<unsigned char>(sv[end - 1])) != 0) {
    --end;
  }
  return sv.substr(begin, end - begin);
}

[[nodiscard]] inline bool MatchAsciiKeyword(
    std::string_view sql, size_t pos, std::string_view upper_kw) noexcept {
  if (pos + upper_kw.size() > sql.size()) {
    return false;
  }
  if (pos > 0 && IsSqlIdentChar(static_cast<unsigned char>(sql[pos - 1]))) {
    return false;
  }
  if (pos + upper_kw.size() < sql.size() &&
      IsSqlIdentChar(static_cast<unsigned char>(sql[pos + upper_kw.size()]))) {
    return false;
  }
  for (size_t i = 0; i < upper_kw.size(); ++i) {
    if (AsciiToUpper(sql[pos + i]) != upper_kw[i]) {
      return false;
    }
  }
  return true;
}

// A run of 4 or 5 consecutive quotes (e.g. `''''` or `""""`) is a
// doubled-quote single-quoted literal / identifier, not a triple-quoted
// opener; 3 or 6+ starts a triple-quoted literal (matching sql_template.cpp).
[[nodiscard]] inline bool IsTripleQuoteStart(std::string_view sql, size_t pos,
                                             char quote) noexcept {
  size_t run = 0;
  while (pos + run < sql.size() && sql[pos + run] == quote) {
    ++run;
  }
  return run == 3 || run >= 6;
}

[[nodiscard]] constexpr bool IsLineCommentStart(std::string_view sql,
                                                size_t pos) noexcept {
  return pos < sql.size() &&
         (sql[pos] == '#' ||
          (sql[pos] == '-' && pos + 1 < sql.size() && sql[pos + 1] == '-'));
}

inline void SkipSqlLineComment(std::string_view sql, size_t* pos) noexcept {
  size_t i = *pos;
  i += (i < sql.size() && sql[i] == '#') ? 1U : 2U;
  while (i < sql.size() && sql[i] != '\n' && sql[i] != '\r') {
    ++i;
  }
  *pos = i;
}

inline bool SkipSqlBlockComment(std::string_view sql, size_t* pos) noexcept {
  size_t i = *pos + 2;
  size_t depth = 1;
  while (i < sql.size() && depth > 0) {
    if (sql[i] == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      ++depth;
      i += 2;
    } else if (sql[i] == '*' && i + 1 < sql.size() && sql[i + 1] == '/') {
      --depth;
      i += 2;
    } else {
      ++i;
    }
  }
  *pos = i;
  return depth == 0;
}

[[nodiscard]] inline std::string_view TryParseDollarQuoteTag(
    std::string_view sql, size_t pos,
    bool allow_non_ascii_tag = true) noexcept {
  if (pos >= sql.size() || sql[pos] != '$') {
    return {};
  }
  size_t j = pos + 1;
  if (j < sql.size() && sql[j] != '$') {
    const auto first = static_cast<unsigned char>(sql[j]);
    if (allow_non_ascii_tag) {
      if (std::isalpha(first) == 0 && first != '_' && first < 0x80U) {
        return {};
      }
      ++j;
      while (j < sql.size() && sql[j] != '$') {
        const auto ch = static_cast<unsigned char>(sql[j]);
        if (std::isalnum(ch) == 0 && ch != '_' && ch < 0x80U) {
          return {};
        }
        ++j;
      }
    } else {
      if (!IsSqlWordStart(sql[j])) {
        return {};
      }
      ++j;
      while (j < sql.size() && IsSqlWordCont(sql[j])) {
        ++j;
      }
    }
  }
  if (j >= sql.size() || sql[j] != '$') {
    return {};
  }
  return sql.substr(pos, j - pos + 1);
}

inline bool TrySkipDollarQuotedString(std::string_view sql,
                                      size_t* pos) noexcept {
  const std::string_view tag = TryParseDollarQuoteTag(sql, *pos);
  if (tag.empty()) {
    return false;
  }
  const size_t close = sql.find(tag, *pos + tag.size());
  *pos = close == std::string_view::npos ? sql.size() : close + tag.size();
  return true;
}

inline bool SkipSqlQuoted(std::string_view sql, size_t* pos,
                          bool allow_triple = true) noexcept {
  const size_t start = *pos;
  if (start >= sql.size()) {
    return false;
  }
  const char quote = sql[start];
  if (quote != '\'' && quote != '"' && quote != '`') {
    return false;
  }
  if (allow_triple && quote != '`' && IsTripleQuoteStart(sql, start, quote)) {
    size_t i = start + 3;
    while (i < sql.size()) {
      if (sql[i] == '\\' && i + 1 < sql.size()) {
        i += 2;
        continue;
      }
      if (sql[i] == quote && i + 2 < sql.size() && sql[i + 1] == quote &&
          sql[i + 2] == quote) {
        *pos = i + 3;
        return true;
      }
      ++i;
    }
    *pos = sql.size();
    return false;
  }
  size_t i = start + 1;
  while (i < sql.size()) {
    if (sql[i] == '\\' && i + 1 < sql.size()) {
      i += 2;
      continue;
    }
    if (sql[i] == quote) {
      ++i;
      if (quote != '`' && i < sql.size() && sql[i] == quote) {
        ++i;
        continue;
      }
      *pos = i;
      return true;
    }
    ++i;
  }
  *pos = sql.size();
  return false;
}

inline bool SkipSqlTrivia(std::string_view sql, size_t* pos) noexcept {
  size_t i = *pos;
  while (i < sql.size()) {
    if (std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
      ++i;
      continue;
    }
    if (IsLineCommentStart(sql, i)) {
      SkipSqlLineComment(sql, &i);
      continue;
    }
    if (sql[i] == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      if (!SkipSqlBlockComment(sql, &i)) {
        *pos = i;
        return false;
      }
      continue;
    }
    break;
  }
  *pos = i;
  return true;
}

[[nodiscard]] inline std::string_view StripLeadingSqlTrivia(
    std::string_view sql) noexcept {
  size_t pos = 0;
  static_cast<void>(SkipSqlTrivia(sql, &pos));
  return sql.substr(pos);
}

inline bool SkipSqlLiteralOrComment(std::string_view sql, size_t* pos,
                                    bool allow_triple = true) noexcept {
  if (*pos >= sql.size()) {
    return false;
  }
  const char ch = sql[*pos];
  if (ch == '\'' || ch == '"' || ch == '`') {
    static_cast<void>(SkipSqlQuoted(sql, pos, allow_triple));
    return true;
  }
  if (ch == '$' && TrySkipDollarQuotedString(sql, pos)) {
    return true;
  }
  if (IsLineCommentStart(sql, *pos)) {
    SkipSqlLineComment(sql, pos);
    return true;
  }
  if (ch == '/' && *pos + 1 < sql.size() && sql[*pos + 1] == '*') {
    static_cast<void>(SkipSqlBlockComment(sql, pos));
    return true;
  }
  return false;
}

inline bool TryParseBindParamDigits(std::string_view sql, size_t dollar_pos,
                                    size_t max_index, bool allow_zero,
                                    bool require_ident_boundary,
                                    size_t* out_index, size_t* out_end,
                                    bool* out_overflow = nullptr) noexcept {
  if (dollar_pos + 1 >= sql.size() || sql[dollar_pos] != '$') {
    return false;
  }
  const char first = sql[dollar_pos + 1];
  if (allow_zero ? (first < '0' || first > '9')
                 : (first < '1' || first > '9')) {
    return false;
  }
  size_t j = dollar_pos + 1;
  size_t idx = 0;
  bool overflow = false;
  while (j < sql.size() && sql[j] >= '0' && sql[j] <= '9') {
    const auto digit = static_cast<size_t>(sql[j] - '0');
    if (idx > (max_index - digit) / 10U) {
      overflow = true;
    } else {
      idx = (idx * 10U) + digit;
    }
    ++j;
  }
  if (require_ident_boundary && j < sql.size() && IsSqlWordCont(sql[j])) {
    return false;
  }
  if (out_overflow != nullptr) {
    *out_overflow = overflow;
  }
  if (out_index != nullptr) {
    *out_index = idx;
  }
  if (out_end != nullptr) {
    *out_end = j;
  }
  return true;
}

}  // namespace tinylamb::pgwire

#endif  // TINYLAMB_SERVER_SQL_SCANNER_HPP
