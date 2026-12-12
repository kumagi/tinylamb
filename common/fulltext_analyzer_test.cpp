/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/fulltext_analyzer.hpp"

#include <algorithm>
#include <random>
#include <string>
#include <vector>

#include "common/literal_like_pattern.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"

namespace tinylamb::fulltext {
namespace {

std::vector<std::string> Units(std::string_view text) {
  std::vector<std::string> units;
  for (size_t pos = 0; pos < text.size();) {
    const size_t length = UnitLength(text, pos);
    units.emplace_back(text.substr(pos, length));
    pos += length;
  }
  return units;
}

// Reference: unit-sequence containment, no byte tricks.
bool ReferenceContains(std::string_view text, std::string_view term) {
  const auto haystack = Units(text);
  const auto needle = Units(term);
  if (needle.empty()) {
    return true;
  }
  return std::ranges::search(haystack, needle).begin() != haystack.end();
}

TEST(FulltextAnalyzerTest, SplitsOnAsciiWhitespaceAndIdeographicSpace) {
  const std::string query = "  Disk\tTIMEOUT\xE3\x80\x80全文検索  ";

  const auto terms = SplitTerms(query);

  EXPECT_EQ(terms, (std::vector<std::string>{"disk", "timeout", "全文検索"}));
}

TEST(FulltextAnalyzerTest, EmptyAndBlankQueriesHaveNoTermsAndMatchNothing) {
  EXPECT_TRUE(SplitTerms("").empty());
  EXPECT_TRUE(SplitTerms(" \xE3\x80\x80\n").empty());
  EXPECT_FALSE(MatchesAllTerms("anything", ""));
  EXPECT_FALSE(MatchesAllTerms("anything", " \xE3\x80\x80 "));
}

TEST(FulltextAnalyzerTest, MatchesEveryTermAsSubstringIgnoringOrder) {
  EXPECT_TRUE(MatchesAllTerms("Timeout while writing to disk", "disk timeout"));
  EXPECT_TRUE(MatchesAllTerms("diskette timeout", "disk timeout"));
  EXPECT_FALSE(MatchesAllTerms("diskette", "disk timeout"));
  EXPECT_TRUE(MatchesAllTerms("全文検索エンジン", "検索"));
  EXPECT_TRUE(MatchesAllTerms("猫", "猫"));
  EXPECT_FALSE(MatchesAllTerms("人人", "人人人"));
  EXPECT_TRUE(MatchesAllTerms("人人人", "人人人"));
}

TEST(FulltextAnalyzerTest, FoldsOnlyAscii) {
  EXPECT_TRUE(MatchesAllTerms("ABC", "abc"));
  EXPECT_FALSE(MatchesAllTerms("ＡＢＣ", "abc"));  // full-width stays distinct
  EXPECT_FALSE(MatchesAllTerms("Ä", "ä"));
}

TEST(FulltextAnalyzerTest, IllFormedBytesMatchOnlyWholeUnits) {
  // "あ" is E3 81 82; a truncated prefix is two ill-formed units.
  EXPECT_FALSE(ContainsTerm("\xE3\x81\x82", "\xE3\x81"));
  EXPECT_TRUE(ContainsTerm("x\xE3\x81y", "\xE3\x81"));
  EXPECT_TRUE(ContainsTerm("\xFF\xFE", "\xFE"));
}

TEST(FulltextAnalyzerTest, LikePatternsBecomeSupersetQueries) {
  EXPECT_EQ(LikePatternSearchQuery("%全文%"), "全文 ");
  EXPECT_EQ(LikePatternSearchQuery("ab%cd_ef"), "ab cd ef ");
  EXPECT_EQ(LikePatternSearchQuery("%100\\%%"), "100% ");
  EXPECT_EQ(LikePatternSearchQuery("a\\_b"), "a_b ");
  EXPECT_FALSE(LikePatternSearchQuery("%").has_value());
  EXPECT_FALSE(LikePatternSearchQuery("_%_").has_value());
  EXPECT_FALSE(LikePatternSearchQuery("% %").has_value());
  EXPECT_FALSE(LikePatternSearchQuery("%全文\\").has_value());
  // An ill-formed fragment is dropped, the rest still narrows.
  EXPECT_EQ(LikePatternSearchQuery("\xE3\x81%猫"), "猫 ");
}

// Any value LIKE accepts contains every term of the derived query.
TEST(FulltextAnalyzerTest, RandomizedLikeQueriesAreSupersets) {
  auto rng = SeededTestRng(1206);
  const std::vector<std::string> alphabet{"a",    "B",    "あ", "人", " ",
                                          "\xE3", "\x81", "%",  "_",  "\\"};
  const auto random_text = [&](size_t max_length) {
    std::string text;
    const size_t length = rng() % (max_length + 1);
    for (size_t i = 0; i < length; ++i) {
      text += alphabet[rng() % alphabet.size()];
    }
    return text;
  };
  for (int iteration = 0; iteration < 20000; ++iteration) {
    const std::string value = random_text(10);
    const std::string pattern = random_text(5);
    if (!EscapedLikeMatchUtf8(value, pattern)) {
      continue;
    }
    const auto query = LikePatternSearchQuery(pattern);
    if (query) {
      ASSERT_TRUE(MatchesAllTerms(value, *query))
          << "value=" << value << " pattern=" << pattern;
    }
  }
}

TEST(FulltextAnalyzerTest, BodyBigramsCoverEverySegmentEnd) {
  const auto bigrams = BodyBigrams("全文 猫");

  std::vector<std::string> expected{"全文", std::string("文") + kSegmentEnd,
                                    std::string("猫") + kSegmentEnd};
  std::ranges::sort(expected);
  EXPECT_EQ(bigrams, expected);
}

TEST(FulltextAnalyzerTest, BodyBigramsAreFoldedAndDeduplicated) {
  const auto bigrams = BodyBigrams("AAA");

  EXPECT_EQ(bigrams,
            (std::vector<std::string>{"aa", std::string("a") + kSegmentEnd}));
}

TEST(FulltextAnalyzerTest, TermBigramsKeepRepeats) {
  EXPECT_EQ(TermBigrams("人人人"), (std::vector<std::string>{"人人", "人人"}));
  EXPECT_TRUE(TermBigrams("猫").empty());
  EXPECT_EQ(UnitCount("猫a\xFF"), 3U);
}

// Any matching body must contain every bigram of every term and, for a
// one-unit term, some bigram starting with that unit: the index relies on it.
TEST(FulltextAnalyzerTest, RandomizedAgreesWithReferenceAndIndexCovers) {
  auto rng = SeededTestRng(20261206);
  const std::vector<std::string> alphabet{
      "a",    "B",    "あ", "人", " ", "\xE3\x80\x80", "\xE3", "\x81",
      "\x82", "\xFF", "\t", "ア", "z", "\xC3",         "\xA4"};
  const auto random_text = [&](size_t max_length) {
    std::string text;
    const size_t length = rng() % (max_length + 1);
    for (size_t i = 0; i < length; ++i) {
      text += alphabet[rng() % alphabet.size()];
    }
    return text;
  };
  for (int iteration = 0; iteration < 20000; ++iteration) {
    const std::string body = random_text(12);
    const std::string query = random_text(4);

    const bool matched = MatchesAllTerms(body, query);

    const auto terms = SplitTerms(query);
    const std::string folded = FoldAscii(body);
    const bool expected =
        !terms.empty() && std::ranges::all_of(terms, [&](const auto& term) {
          return ReferenceContains(folded, term);
        });
    ASSERT_EQ(matched, expected) << "body=" << body << " query=" << query;
    if (!matched) {
      continue;
    }
    const auto bigrams = BodyBigrams(body);
    for (const std::string& term : terms) {
      for (const std::string& gram : TermBigrams(term)) {
        ASSERT_TRUE(std::ranges::binary_search(bigrams, gram))
            << "body=" << body << " term=" << term;
      }
      if (UnitCount(term) == 1) {
        ASSERT_TRUE(std::ranges::any_of(
            bigrams, [&](const std::string& g) { return g.starts_with(term); }))
            << "body=" << body << " term=" << term;
      }
    }
  }
}

TEST(FulltextAnalyzerTest, SeparatorLengthGuardsOutOfBoundsPosition) {
  const std::string_view text = " a";

  const size_t at_end = SeparatorLength(text, text.size());
  const size_t past_end = SeparatorLength(text, text.size() + 5);
  const size_t empty_zero = SeparatorLength("", 0);

  EXPECT_EQ(at_end, 0U);
  EXPECT_EQ(past_end, 0U);
  EXPECT_EQ(empty_zero, 0U);
}

}  // namespace
}  // namespace tinylamb::fulltext
