/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/fulltext_analyzer.hpp"

#include <algorithm>
#include <cstring>

#include "common/string_util.hpp"

namespace tinylamb::fulltext {
namespace {

bool InRange(unsigned char b, unsigned char lo, unsigned char hi) {
  return lo <= b && b <= hi;
}

bool IsUnitBoundary(std::string_view text, size_t pos) {
  if (pos == 0 || pos >= text.size()) {
    return true;
  }
  const size_t lowest = pos >= 3 ? pos - 3 : 0;
  for (size_t q = pos; q-- > lowest;) {
    if ((static_cast<unsigned char>(text[q]) & 0xC0U) != 0x80U) {
      return UnitLength(text, q) <= pos - q;
    }
  }
  return true;
}

struct CompiledQuery {
  bool initialized{false};
  std::string text;
  std::vector<std::string> terms;
  bool has_letters{false};
};

const CompiledQuery& Compile(std::string_view query) {
  thread_local CompiledQuery cache;
  if (!cache.initialized || cache.text != query) {
    cache.text.assign(query);
    cache.terms = SplitTerms(query);
    cache.has_letters = std::ranges::any_of(cache.terms, [](const auto& t) {
      return std::ranges::any_of(t,
                                 [](char c) { return 'a' <= c && c <= 'z'; });
    });
    cache.initialized = true;
  }
  return cache;
}

void EmitSegmentBigrams(std::string_view seg, bool append_end,
                        std::vector<std::string>& out) {
  size_t prev_begin = 0;
  size_t prev_len = 0;
  for (size_t pos = 0; pos < seg.size();) {
    const size_t len = UnitLength(seg, pos);
    if (prev_len != 0) {
      out.emplace_back(seg.substr(prev_begin, prev_len + len));
    }
    prev_begin = pos;
    prev_len = len;
    pos += len;
  }
  if (append_end && prev_len != 0) {
    std::string gram(seg.substr(prev_begin, prev_len));
    gram.push_back(kSegmentEnd);
    out.push_back(std::move(gram));
  }
}

}  // namespace

size_t UnitLength(std::string_view text, size_t pos) {
  const size_t rem = text.size() - pos;
  const auto b0 = static_cast<unsigned char>(text[pos]);
  auto b = [&](size_t i) { return static_cast<unsigned char>(text[pos + i]); };
  if (b0 < 0x80) {
    return 1;
  }
  if (InRange(b0, 0xC2, 0xDF)) {
    return rem >= 2 && InRange(b(1), 0x80, 0xBF) ? 2 : 1;
  }
  if (InRange(b0, 0xE0, 0xEF)) {
    return rem >= 3 &&
                   InRange(b(1), b0 == 0xE0 ? 0xA0 : 0x80,
                           b0 == 0xED ? 0x9F : 0xBF) &&
                   InRange(b(2), 0x80, 0xBF)
               ? 3
               : 1;
  }
  if (InRange(b0, 0xF0, 0xF4)) {
    return rem >= 4 &&
                   InRange(b(1), b0 == 0xF0 ? 0x90 : 0x80,
                           b0 == 0xF4 ? 0x8F : 0xBF) &&
                   InRange(b(2), 0x80, 0xBF) && InRange(b(3), 0x80, 0xBF)
               ? 4
               : 1;
  }
  return 1;
}

size_t SeparatorLength(std::string_view text, size_t pos) {
  if (pos >= text.size()) {
    return 0;
  }
  switch (text[pos]) {
    case ' ':
    case '\t':
    case '\n':
    case '\v':
    case '\f':
    case '\r':
      return 1;
    default:
      return text.substr(pos, 3) == "\xE3\x80\x80" ? 3 : 0;
  }
}

std::string FoldAscii(std::string_view text) { return AsciiToLower(text); }

std::vector<std::string> SplitTerms(std::string_view query) {
  const std::string folded = FoldAscii(query);
  std::vector<std::string> terms;
  size_t begin = 0, pos = 0;
  while (pos < folded.size()) {
    if (const size_t sep = SeparatorLength(folded, pos); sep != 0) {
      if (pos > begin) {
        terms.emplace_back(folded.substr(begin, pos - begin));
      }
      pos += sep;
      begin = pos;
    } else {
      pos += UnitLength(folded, pos);
    }
  }
  if (pos > begin) {
    terms.emplace_back(folded.substr(begin, pos - begin));
  }
  return terms;
}

bool ContainsTerm(std::string_view folded_text, std::string_view folded_term) {
  if (folded_term.empty()) {
    return true;
  }
  for (size_t pos = folded_text.find(folded_term);
       pos != std::string_view::npos;
       pos = folded_text.find(folded_term, pos + 1)) {
    if (IsUnitBoundary(folded_text, pos) &&
        IsUnitBoundary(folded_text, pos + folded_term.size())) {
      return true;
    }
  }
  return false;
}

bool MatchesAllTerms(std::string_view body, std::string_view query) {
  const CompiledQuery& compiled = Compile(query);
  if (compiled.terms.empty()) {
    return false;
  }
  std::string_view text = body;
  if (compiled.has_letters) {
    static thread_local std::string folded;
    folded.resize(body.size());
    const char* src = body.data();
    char* dst = folded.data();
    size_t n = body.size();
    while (n >= 8) {
      uint64_t w = 0;
      std::memcpy(&w, src, 8);
      w = AsciiToLowerWord(w);
      std::memcpy(dst, &w, 8);
      src += 8;
      dst += 8;
      n -= 8;
    }
    while (n-- > 0) {
      *dst++ = AsciiToLower(*src++);
    }
    text = folded;
  }
  return std::ranges::all_of(compiled.terms, [&](const std::string& term) {
    return ContainsTerm(text, term);
  });
}

std::vector<std::string> BodyBigrams(std::string_view body) {
  const std::string folded = FoldAscii(body);
  std::vector<std::string> bigrams;
  size_t begin = 0, pos = 0;
  while (pos < folded.size()) {
    if (const size_t sep = SeparatorLength(folded, pos); sep > 0) {
      EmitSegmentBigrams(std::string_view(folded).substr(begin, pos - begin),
                         true, bigrams);
      pos += sep;
      begin = pos;
    } else {
      pos += UnitLength(folded, pos);
    }
  }
  EmitSegmentBigrams(std::string_view(folded).substr(begin, pos - begin), true,
                     bigrams);
  std::ranges::sort(bigrams);
  const auto dup = std::ranges::unique(bigrams);
  bigrams.erase(dup.begin(), dup.end());
  return bigrams;
}

std::vector<std::string> TermBigrams(std::string_view folded_term) {
  std::vector<std::string> bigrams;
  EmitSegmentBigrams(folded_term, false, bigrams);
  return bigrams;
}

bool IsWellFormedUtf8(std::string_view text) {
  for (size_t pos = 0; pos < text.size();) {
    const size_t len = UnitLength(text, pos);
    if (len == 1 && static_cast<unsigned char>(text[pos]) >= 0x80) {
      return false;
    }
    pos += len;
  }
  return true;
}

std::optional<std::string> LikePatternSearchQuery(std::string_view pattern) {
  std::string query, fragment;
  auto flush = [&] {
    if (!fragment.empty() && IsWellFormedUtf8(fragment)) {
      query += fragment;
      query += ' ';
    }
    fragment.clear();
  };
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char c = pattern[i];
    if (c == '\\' && i + 1 == pattern.size()) {
      return std::nullopt;
    }
    if (c == '\\' && i + 1 < pattern.size()) {
      fragment.push_back(pattern[++i]);
    } else if (c == '%' || c == '_') {
      flush();
    } else {
      fragment.push_back(c);
    }
  }
  flush();
  return SplitTerms(query).empty()
             ? std::nullopt
             : std::optional<std::string>(std::move(query));
}

size_t UnitCount(std::string_view text) {
  size_t count = 0;
  for (size_t pos = 0; pos < text.size(); pos += UnitLength(text, pos)) {
    ++count;
  }
  return count;
}

}  // namespace tinylamb::fulltext
