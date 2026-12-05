/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/fulltext_analyzer.hpp"

#include <algorithm>

namespace tinylamb::fulltext {

namespace {

bool InRange(unsigned char byte, unsigned char low, unsigned char high) {
  return low <= byte && byte <= high;
}

bool IsWellFormedUtf8(std::string_view text) {
  for (size_t pos = 0; pos < text.size();) {
    const auto lead = static_cast<unsigned char>(text[pos]);
    const size_t length = UnitLength(text, pos);
    if (length == 1 && lead >= 0x80) {
      return false;
    }
    pos += length;
  }
  return true;
}

// Unit boundaries of `text` as a bitmap of size()+1 entries.
std::vector<bool> UnitBoundaries(std::string_view text) {
  std::vector<bool> boundary(text.size() + 1, false);
  for (size_t pos = 0; pos < text.size(); pos += UnitLength(text, pos)) {
    boundary[pos] = true;
  }
  boundary[text.size()] = true;
  return boundary;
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
  if (IsWellFormedUtf8(folded_text) && IsWellFormedUtf8(folded_term)) {
    // A well-formed match starts on a lead byte and ends after a complete
    // scalar, so a byte match is already unit-aligned.
    return folded_text.find(folded_term) != std::string_view::npos;
  }
  const std::vector<bool> boundary = UnitBoundaries(folded_text);
  for (size_t pos = folded_text.find(folded_term);
       pos != std::string_view::npos;
       pos = folded_text.find(folded_term, pos + 1)) {
    if (boundary[pos] && boundary[pos + folded_term.size()]) {
      return true;
    }
  }
  return false;
}

bool MatchesAllTerms(std::string_view body, std::string_view query) {
  const std::vector<std::string> terms = SplitTerms(query);
  if (terms.empty()) {
    return false;
  }
  const std::string folded_body = FoldAscii(body);
  return std::ranges::all_of(terms, [&](const std::string& term) {
    return ContainsTerm(folded_body, term);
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

size_t UnitCount(std::string_view text) {
  size_t count = 0;
  for (size_t pos = 0; pos < text.size(); pos += UnitLength(text, pos)) {
    ++count;
  }
  return count;
}

}  // namespace tinylamb::fulltext
