/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP
#define TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

// The substring analyzer behind SEARCH_SUBSTRING and CREATE SEARCH INDEX
// (docs/FulltextSearch.md). Both the scalar evaluation (the ground truth) and
// the bigram posting index tokenize through this file so the index can never
// disagree with the full scan about what a "character" or a "term" is.
//
// Text is a sequence of units: a well-formed UTF-8 scalar value is one unit,
// and every byte that does not start a well-formed sequence is a unit of its
// own. ASCII letters are folded to lower case; every other unit compares by
// its bytes. Terms are separated by ASCII whitespace and U+3000 (ideographic
// space); a separator never belongs to a term.
namespace tinylamb::fulltext {

// Bumped whenever tokenization changes; a search index built by another
// version must be rebuilt.
inline constexpr uint32_t kAnalyzerVersion = 1;

// Second byte of the "unit at the end of a segment" posting. 0xFF never
// occurs in well-formed UTF-8; an ill-formed 0xFF unit may collide with it,
// which only adds false-positive candidates.
inline constexpr char kSegmentEnd = '\xFF';

// Byte length of the unit starting at `pos` (1..4). `pos` must be < size.
[[nodiscard]] size_t UnitLength(std::string_view text, size_t pos);

// Length of the separator starting at `pos`, or 0 if none starts there.
[[nodiscard]] size_t SeparatorLength(std::string_view text, size_t pos);

[[nodiscard]] std::string FoldAscii(std::string_view text);

// The folded, non-empty terms of a search string, in input order.
[[nodiscard]] std::vector<std::string> SplitTerms(std::string_view query);

// True when `term` occurs in `text` starting and ending on unit boundaries.
// Both arguments must already be folded.
[[nodiscard]] bool ContainsTerm(std::string_view folded_text,
                                std::string_view folded_term);

// SEARCH_SUBSTRING(body, query) for non-NULL arguments: every term occurs in
// the body. A query without terms matches nothing.
[[nodiscard]] bool MatchesAllTerms(std::string_view body,
                                   std::string_view query);

// Sorted, de-duplicated bigrams of a body: for each separator-free segment,
// every adjacent unit pair plus (last unit, kSegmentEnd).
[[nodiscard]] std::vector<std::string> BodyBigrams(std::string_view body);

// Adjacent unit pairs of one folded term, in order (may repeat). A term of a
// single unit has none; look it up by its first-unit prefix instead.
[[nodiscard]] std::vector<std::string> TermBigrams(
    std::string_view folded_term);

// Number of units in `text`.
[[nodiscard]] size_t UnitCount(std::string_view text);

}  // namespace tinylamb::fulltext

#endif  // TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP
