/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/fulltext_analyzer.hpp"

#include <algorithm>

namespace tinylamb::fulltext {

namespace {

bool InRange(unsigned char byte, unsigned char low, unsigned char high) {
  return low <= byte && byte <= high;
}

bool IsContinuation(unsigned char byte) { return (byte & 0xC0U) == 0x80U; }

// Whether `pos` starts a unit, without decoding from the beginning: a byte
// that is not a continuation byte always starts a unit, so only the nearest
// such byte within the last three can own `pos` as one of its tail bytes.
bool IsUnitBoundary(std::string_view text, size_t pos) {
  if (pos == 0 || pos >= text.size()) {
    return true;
  }
  const size_t lowest = pos >= 3 ? pos - 3 : 0;
  for (size_t q = pos; q-- > lowest;) {
    if (!IsContinuation(static_cast<unsigned char>(text[q]))) {
      return UnitLength(text, q) <= pos - q;
    }
  }
  return true;
}

// Terms of the most recent query, per thread: SEARCH_SUBSTRING evaluates the
// same literal for every row of a scan.
struct CompiledQuery {
  bool initialized{false};
  std::string text;
  std::vector<std::string> terms;
  bool has_letters{false};  // some term holds a-z, so the body needs folding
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

}  // namespace

size_t UnitLength(std::string_view text, size_t pos) {
  const size_t remaining = text.size() - pos;
  const auto b0 = static_cast<unsigned char>(text[pos]);
  const auto byte = [&](size_t i) {
    return static_cast<unsigned char>(text[pos + i]);
  };
  if (b0 < 0x80) {
    return 1;
  }
  if (InRange(b0, 0xC2, 0xDF)) {
    return remaining >= 2 && InRange(byte(1), 0x80, 0xBF) ? 2 : 1;
  }
  if (InRange(b0, 0xE0, 0xEF)) {
    if (remaining < 3) {
      return 1;
    }
    const unsigned char low = b0 == 0xE0 ? 0xA0 : 0x80;
    const unsigned char high = b0 == 0xED ? 0x9F : 0xBF;
    return InRange(byte(1), low, high) && InRange(byte(2), 0x80, 0xBF) ? 3 : 1;
  }
  if (InRange(b0, 0xF0, 0xF4)) {
    if (remaining < 4) {
      return 1;
    }
    const unsigned char low = b0 == 0xF0 ? 0x90 : 0x80;
    const unsigned char high = b0 == 0xF4 ? 0x8F : 0xBF;
    return InRange(byte(1), low, high) && InRange(byte(2), 0x80, 0xBF) &&
                   InRange(byte(3), 0x80, 0xBF)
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
      break;
  }
  if (text.substr(pos, 3) == "\xE3\x80\x80") {  // U+3000
    return 3;
  }
  return 0;
}

std::string FoldAscii(std::string_view text) {
  std::string folded(text);
  for (char& c : folded) {
    if ('A' <= c && c <= 'Z') {
      c = static_cast<char>(c - 'A' + 'a');
    }
  }
  return folded;
}

std::vector<std::string> SplitTerms(std::string_view query) {
  const std::string folded = FoldAscii(query);
  std::vector<std::string> terms;
  size_t begin = 0;
  size_t pos = 0;
  while (pos < folded.size()) {
    const size_t separator = SeparatorLength(folded, pos);
    if (separator == 0) {
      pos += UnitLength(folded, pos);
      continue;
    }
    if (pos > begin) {
      terms.emplace_back(folded.substr(begin, pos - begin));
    }
    pos += separator;
    begin = pos;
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
  // Folding only changes A-Z, which no letter-free term can match either
  // way, so the body is folded (into a reused buffer) only when needed.
  std::string_view text = body;
  if (compiled.has_letters) {
    thread_local std::string folded;
    folded.assign(body);
    for (char& c : folded) {
      if ('A' <= c && c <= 'Z') {
        c = static_cast<char>(c - 'A' + 'a');
      }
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
  size_t previous_begin = 0;
  size_t previous_length = 0;  // 0: no open unit in the current segment
  const auto close_segment = [&] {
    if (previous_length != 0) {
      std::string gram(folded.substr(previous_begin, previous_length));
      gram.push_back(kSegmentEnd);
      bigrams.push_back(std::move(gram));
    }
    previous_length = 0;
  };
  for (size_t pos = 0; pos < folded.size();) {
    if (const size_t separator = SeparatorLength(folded, pos); separator > 0) {
      close_segment();
      pos += separator;
      continue;
    }
    const size_t length = UnitLength(folded, pos);
    if (previous_length != 0) {
      bigrams.emplace_back(
          folded.substr(previous_begin, previous_length + length));
    }
    previous_begin = pos;
    previous_length = length;
    pos += length;
  }
  close_segment();
  std::ranges::sort(bigrams);
  const auto duplicates = std::ranges::unique(bigrams);
  bigrams.erase(duplicates.begin(), duplicates.end());
  return bigrams;
}

std::vector<std::string> TermBigrams(std::string_view folded_term) {
  std::vector<std::string> bigrams;
  size_t previous_begin = 0;
  size_t previous_length = 0;
  for (size_t pos = 0; pos < folded_term.size();) {
    const size_t length = UnitLength(folded_term, pos);
    if (previous_length != 0) {
      bigrams.emplace_back(
          folded_term.substr(previous_begin, previous_length + length));
    }
    previous_begin = pos;
    previous_length = length;
    pos += length;
  }
  return bigrams;
}

bool IsWellFormedUtf8(std::string_view text) {
  for (size_t pos = 0; pos < text.size();) {
    const size_t length = UnitLength(text, pos);
    if (length == 1 && static_cast<unsigned char>(text[pos]) >= 0x80) {
      return false;
    }
    pos += length;
  }
  return true;
}

std::optional<std::string> LikePatternSearchQuery(std::string_view pattern) {
  std::string query;
  std::string fragment;
  const auto flush = [&] {
    if (!fragment.empty() && IsWellFormedUtf8(fragment)) {
      query += fragment;
      query += ' ';
    }
    fragment.clear();
  };
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char c = pattern[i];
    if (c == '\\' && i + 1 == pattern.size()) {
      // LIKE rejects a trailing escape; leave that error to the scan.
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
  if (SplitTerms(query).empty()) {
    return std::nullopt;
  }
  return query;
}

size_t UnitCount(std::string_view text) {
  size_t count = 0;
  for (size_t pos = 0; pos < text.size(); pos += UnitLength(text, pos)) {
    ++count;
  }
  return count;
}

}  // namespace tinylamb::fulltext
