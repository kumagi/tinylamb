/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP
#define TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// Substring analyzer backing SEARCH_SUBSTRING and CREATE SEARCH INDEX.
namespace tinylamb::fulltext {

inline constexpr uint32_t kAnalyzerVersion = 1;
inline constexpr char kSegmentEnd = '\xFF';

[[nodiscard]] size_t UnitLength(std::string_view text, size_t pos);
[[nodiscard]] size_t SeparatorLength(std::string_view text, size_t pos);
[[nodiscard]] std::string FoldAscii(std::string_view text);
[[nodiscard]] std::vector<std::string> SplitTerms(std::string_view query);
[[nodiscard]] bool ContainsTerm(std::string_view folded_text,
                                std::string_view folded_term);
[[nodiscard]] bool MatchesAllTerms(std::string_view body,
                                   std::string_view query);
[[nodiscard]] std::vector<std::string> BodyBigrams(std::string_view body);
[[nodiscard]] std::vector<std::string> TermBigrams(
    std::string_view folded_term);
[[nodiscard]] size_t UnitCount(std::string_view text);
[[nodiscard]] bool IsWellFormedUtf8(std::string_view text);
[[nodiscard]] std::optional<std::string> LikePatternSearchQuery(
    std::string_view pattern);

}  // namespace tinylamb::fulltext

#endif  // TINYLAMB_COMMON_FULLTEXT_ANALYZER_HPP
