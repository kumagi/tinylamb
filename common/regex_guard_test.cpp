/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Unit tests for the std::regex DoS guard (common/regex_guard.hpp): the
// nested-repetition analysis rejects unbounded quantifiers over ambiguous
// operands (variable-length elements, overlapping alternation branches,
// empty-matchable operands) while allowing bounded and deterministic shapes,
// and CompileCheckedRegex funnels rejected and malformed patterns into one
// StatusError channel.

#include "common/regex_guard.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <regex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/statement_deadline.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

TEST(RegexGuardNestedRepetitionTest, RejectsVariableLengthOperands) {
  const std::vector<std::string> rejected = {
      "(a+)+",       // classic nested star
      ".++",         // quantified greedy dot
      "(a?)+",       // empty-matchable operand under '+'
      "a+{2,}*",     // stacked unbounded quantifiers
      "(\\d|\\w)+",  // overlapping one-letter escape classes
      "(x|xy)*",     // branch first-sets overlap
      "(a|a)+",      // identical branches
      "(a|)+",       // empty branch matches empty
      "((a|a)b)+",   // ambiguity propagated through a group
      "(?:a+)*",     // non-capturing group form
      "(a+){2,}",    // unbounded "{m,}" over a variable operand
      "(a+){0,}",    // unbounded "{m,}" lower bound zero
  };
  for (const std::string& pattern : rejected) {
    SCOPED_TRACE(pattern);
    EXPECT_TRUE(RegexPatternHasNestedRepetition(pattern)) << pattern;
  }
}

TEST(RegexGuardNestedRepetitionTest, AllowsDeterministicOrBoundedShapes) {
  const std::vector<std::string> allowed = {
      "abc",              // plain atoms
      "a+",               // deterministic unbounded operand
      "a*b*c*",           // sequential unbounded atoms
      "a.*b.*c",          // sequential dots
      "a+?",              // lazy modifier
      "a{2,4}",           // bounded repeat
      "(a+){3}",          // exact-count repeat of a variable operand
      "(cat|dog|bird)+",  // distinct fixed-length branches
      "(a|bc)*",          // different-length branches with disjoint first sets
      "[0-9]+",           // character class
      "[^a-z]*",          // negated class
      "\\d{4}-\\d{2}",    // escapes with bounded repeat
      "a?b?",             // bounded optionals are fine sequentially
      "^start$",
      "(ab)*",  // fixed-length group under star
      "[[:digit:]]+",
  };
  for (const std::string& pattern : allowed) {
    SCOPED_TRACE(pattern);
    EXPECT_FALSE(RegexPatternHasNestedRepetition(pattern)) << pattern;
  }
}

TEST(RegexGuardCompileTest, Utf8DotSkipsBothLineTerminators) {
  for (bool bytes : {false, true}) {
    EXPECT_EQ(CheckedRegexPosition("\r\nX", ".", 1, 1, 0, bytes).Value(), 3);
  }
  EXPECT_EQ(CheckedRegexPosition("猫", "^.$", 1, 1, 0, false).Value(), 1);
  // U+2028 (LINE SEPARATOR, E2 80 A8) and U+2029 (PARAGRAPH SEPARATOR,
  // E2 80 A9) are ECMAScript line terminators excluded from `.`.
  EXPECT_EQ(CheckedRegexPosition("a\xE2\x80\xA8"
                                 "b",
                                 "a.b", 1, 1, 0, false)
                .Value(),
            0);
  EXPECT_EQ(CheckedRegexPosition("a\xE2\x80\xA9"
                                 "b",
                                 "a.b", 1, 1, 0, false)
                .Value(),
            0);
  EXPECT_EQ(CheckedRegexPosition("a\xE2\x80\xA7"
                                 "b",
                                 "a.b", 1, 1, 0, false)
                .Value(),
            1);
}

TEST(RegexGuardCompileTest, CompilesHealthyPatterns) {
  auto compiled = CompileCheckedRegex("^[a-z]+_[0-9]{2}$");
  ASSERT_TRUE(compiled.HasValue());
  EXPECT_TRUE(std::regex_search("abc_12", compiled.MoveValue()));
  auto recompiled = CompileCheckedRegex("^[a-z]+_[0-9]{2}$");
  ASSERT_TRUE(recompiled.HasValue());
  EXPECT_FALSE(std::regex_search("12_abc", recompiled.MoveValue()));
}

TEST(RegexGuardCompileTest, RejectsAmbiguousPatternsWithOneError) {
  auto rejected = CompileCheckedRegex("(a+)+$");
  EXPECT_FALSE(rejected.HasValue());
  EXPECT_NE(rejected.GetStatus().GetMessage().find("nested repetition"),
            std::string::npos);
}

TEST(RegexGuardCompileTest, RejectsMalformedPatternsWithOneError) {
  auto malformed = CompileCheckedRegex("a([unclosed");
  EXPECT_FALSE(malformed.HasValue());
  EXPECT_NE(malformed.GetStatus().GetMessage().find("invalid regular"),
            std::string::npos);
}

TEST(RegexGuardCompileTest, CachedPatternsKeepIndependentPrograms) {
  for (int pass = 0; pass < 3; ++pass) {
    for (int i = 0; i < 20; ++i) {
      const std::string pattern = "prefix" + std::to_string(i) + "$";
      auto result = CompileCheckedRegex(pattern);
      ASSERT_TRUE(result.HasValue());
      const std::regex& compiled = result.Value();
      EXPECT_TRUE(std::regex_match("prefix" + std::to_string(i), compiled));
    }
  }
  EXPECT_FALSE(CompileCheckedRegex("(a+)+").HasValue());
}

TEST(RegexGuardCompileTest, OneCacheMissPreservesOtherPrograms) {
  static thread_local int compiles = 0;
  static std::atomic<std::uint64_t> invocation{0};
  const std::uint64_t run = invocation.fetch_add(1, std::memory_order_relaxed);
  constexpr auto transform = [](const std::string& pattern) {
    ++compiles;
    return pattern;
  };
  const int before = compiles;
  for (int i = 0; i < 9; ++i) {
    ASSERT_TRUE(
        regex_guard_detail::CompileCheckedPattern<transform>(
            "cache-capacity-" + std::to_string(run) + "-" + std::to_string(i))
            .HasValue());
  }
  ASSERT_EQ(compiles, before + 9);
  ASSERT_TRUE(regex_guard_detail::CompileCheckedPattern<transform>(
                  "cache-capacity-" + std::to_string(run) + "-1")
                  .HasValue());
  EXPECT_EQ(compiles, before + 9);
}

TEST(RegexGuardCompileTest,
     OutputMeasuresBeforeAllocationAndPreservesBorrowing) {
  struct Buffer {
    std::string storage;
    size_t calls{};
  } buf;
  RegexOutput output{&buf, [](void* ctx, size_t size) -> StatusOr<char*> {
                       auto& b = *static_cast<Buffer*>(ctx);
                       ++b.calls;
                       if (size > 32) return Status::kMemoryLimitExceeded;
                       b.storage.resize(size);
                       return b.storage.data();
                     }};
  const std::string input = "ab12ab34";

  ASSIGN_OR_ASSERT_FAIL(std::string_view, borrowed,
                        ReplaceCheckedRegexInto(input, "^ab([0-9]+)ab[0-9]+$",
                                                R"(\1)", false, output));
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, unchanged,
      ReplaceCheckedRegexInto(input, "Z", "_", false, output));

  EXPECT_EQ(borrowed, "12");
  EXPECT_EQ(borrowed.data(), input.data() + 2);
  EXPECT_EQ(unchanged.data(), input.data());
  EXPECT_EQ(buf.calls, 0U);
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, expanded,
      ReplaceCheckedRegexInto(input, "([0-9]+)", R"(<\1|\0>)", false, output));
  EXPECT_EQ(expanded, "ab<12|12>ab<34|34>");
  EXPECT_EQ(expanded, buf.storage);
  EXPECT_EQ(buf.calls, 1U);
  EXPECT_EQ(ReplaceCheckedRegexInto(input, "[ab]", "12345678", false, output)
                .GetStatus(),
            Status::kMemoryLimitExceeded);
  EXPECT_EQ(buf.calls, 2U);
  const std::string block(65536, 'a');
  EXPECT_EQ(
      ReplaceCheckedRegexInto(block, "a", block, false, output).GetStatus(),
      Status::kTooBigData);
  EXPECT_EQ(buf.calls, 2U);
}

TEST(RegexGuardCompileTest, EscapedDotReplacementBorrowsUtf8WithoutAlloc) {
  struct Buffer {
    size_t calls = 0;
    std::string storage;
  } buf;
  const RegexOutput output{&buf, [](void* ctx, size_t size) -> StatusOr<char*> {
                             auto& b = *static_cast<Buffer*>(ctx);
                             ++b.calls;
                             b.storage.resize(size);
                             return b.storage.data();
                           }};
  const std::string input = "https://www.example.com/\xD0\xBF\xD1\x80/path";
  const std::string_view pattern = R"(^https?://(?:www\.)?([^/]+)/[\s\S]*$)";

  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, host,
      ReplaceCheckedRegexInto(input, pattern, R"(\1)", false, output));

  EXPECT_EQ(host, "example.com");
  EXPECT_EQ(host.data(), input.data() + 12);
  EXPECT_EQ(buf.calls, 0U);
}

TEST(RegexGuardCompileTest, ReplacementHonorsCancellationBeforeAllocation) {
  const std::atomic<bool> cancel{true};
  const ScopedStatementDeadline scope(0, &cancel);

  const auto result = ReplaceCheckedRegex("abc", "(b)", R"(\1\1)");

  EXPECT_EQ(result.GetStatus(), Status::kQueryCanceled);
}

TEST(RegexGuardCompileTest, GlobalCapturesMatchStandardReplacementIteration) {
  const std::vector<std::string> inputs{
      "", "a", "ab", "aba", "baab", "éé", std::string("a\0b", 3)};

  for (const auto& input : inputs) {
    for (const auto* pattern :
         {"(a)?b", "(a*)", "(a|b)+", "(b?)", "([ab]+)", "(a)|b", "(^a|b$)"}) {
      SCOPED_TRACE(input);
      SCOPED_TRACE(pattern);
      ASSIGN_OR_ASSERT_FAIL(
          std::string, result,
          ReplaceCheckedRegex(input, pattern, R"(<\1|\0>$)", true));

      EXPECT_EQ(result,
                std::regex_replace(input, std::regex(pattern), "<$01|$&>$$"));
    }
  }
}

TEST(RegexGuardCompileTest, ReplacementUsesGoogleSqlCaptures) {
  auto captured =
      ReplaceCheckedRegex("abc123def", "([a-z]+)([0-9]+)", R"(\2-\1-\0)");
  ASSERT_TRUE(captured.HasValue());
  EXPECT_EQ(captured.Value(), "123-abc-abc123def");
  auto followed_by_digit = ReplaceCheckedRegex("x", "(x)", R"(\19)");
  ASSERT_TRUE(followed_by_digit.HasValue());
  EXPECT_EQ(followed_by_digit.Value(), "x9");
  auto literal = ReplaceCheckedRegex("x", "(x)", R"($1&\\)");
  ASSERT_TRUE(literal.HasValue());
  EXPECT_EQ(literal.Value(), "$1&\\");
  EXPECT_FALSE(ReplaceCheckedRegex("x", "(x)", R"(\2)").HasValue());
  EXPECT_FALSE(ReplaceCheckedRegex("x", "(x)", "\\").HasValue());
}

TEST(RegexGuardCompileTest, ReplacementMatchesReferenceForByteAndEmptyMatches) {
  const std::vector<std::string> patterns{
      "a*",      "(a|b)+", "[^/]+", "^.*$",        R"(\s+)", R"([\s\S]*)",
      R"(a\.b)", "^a$",    "a|",    "[[:space:]]", "(a)?b"};
  const std::vector<std::string> inputs{
      "", "a", "ab", "a.b", "aaab", "a\nb", "a\rb", "a\vb", "a\n", "日本語"};
  for (const auto& pattern : patterns) {
    for (const auto& input : inputs) {
      SCOPED_TRACE(pattern);
      SCOPED_TRACE(input);
      auto result = ReplaceCheckedRegex(input, pattern, "replacement");
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value(),
                std::regex_replace(input, std::regex(pattern), "replacement"));
    }
  }
}

TEST(RegexGuardCompileTest, ReplacementViewsRespectBoundsAndCacheOwnership) {
  std::string input("p:a\0b:s", 7);
  std::string pattern = "!(a)?";
  std::string replacement = R"(!\1$?)";
  const auto run = [&] {
    return ReplaceCheckedRegex(std::string_view(input).substr(2, 3),
                               std::string_view(pattern).substr(1, 3),
                               std::string_view(replacement).substr(1, 3));
  };
  for (int pass = 0; pass < 2; ++pass) {
    auto result = run();
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value(), std::string("a$\0b", 4));
  }
  // All cache keys must own their bytes after the input views expire or change.
  pattern = "!(b)?";
  replacement = R"(!$\1?)";
  auto changed = run();
  ASSERT_TRUE(changed.HasValue());
  EXPECT_EQ(changed.Value(), std::string("a\0$b", 4));
  auto previous = ReplaceCheckedRegex("a", "(a)", R"(\1$)");
  ASSERT_TRUE(previous.HasValue());
  EXPECT_EQ(previous.Value(), "a$");
  auto empty = ReplaceCheckedRegex({}, {}, "x");
  ASSERT_TRUE(empty.HasValue());
  EXPECT_EQ(empty.Value(), "x");
  auto nul_pattern = ReplaceCheckedRegex(std::string_view(input).substr(2, 3),
                                         std::string_view("\0", 1), "_");
  ASSERT_TRUE(nul_pattern.HasValue());
  EXPECT_EQ(nul_pattern.Value(), "a_b");
}

TEST(RegexGuardCompileTest, ReplacementProgramsKeepKeysAndUncachedLimits) {
  for (int pass = 0; pass < 3; ++pass) {
    for (int i = 0; i < 20; ++i) {
      const std::string suffix = std::to_string(i);
      auto result = ReplaceCheckedRegex("v", "(v)", R"(\1)" + suffix);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value(), "v" + suffix);
    }
    auto two = ReplaceCheckedRegex("vw", "(v)(w)", R"(\2)");
    ASSERT_TRUE(two.HasValue());
    EXPECT_EQ(two.Value(), "w");
    EXPECT_FALSE(ReplaceCheckedRegex("v", "(v)", R"(\2)").HasValue());
    EXPECT_FALSE(ReplaceCheckedRegex("v", "(v)", R"(\a)").HasValue());
    const auto rejected = ReplaceCheckedRegex("v", "(v+)+", R"(\a)");
    EXPECT_NE(rejected.GetStatus().GetMessage().find("nested repetition"),
              std::string::npos);
    const std::string large_replacement = std::string(4097, 'x') + "$";
    auto large = ReplaceCheckedRegex("v", "(v)", large_replacement);
    ASSERT_TRUE(large.HasValue());
    EXPECT_EQ(large.Value(), large_replacement);
    // One large character class exercises an uncached pattern without deep
    // recursive regex syntax. Neither size limit may change the result.
    auto long_pattern =
        ReplaceCheckedRegex("a", "[" + std::string(4096, 'a') + "]", "z");
    ASSERT_TRUE(long_pattern.HasValue());
    EXPECT_EQ(long_pattern.Value(), "z");
  }
}

TEST(RegexGuardCompileTest, ZeroCopyViewMatchesReferenceAcrossEdgeCases) {
  const std::string url_pattern = R"(^https?://(?:www\.)?([^/]+)/[\s\S]*$)";
  const std::vector<std::string> urls{
      "",
      "https://www.google.com/search?q=tinylamb&hl=ja",
      "http://yandex.ru:8080/path/to/page\nwith\nnewlines",
      "http://www./backtrack-into-host",
      "https://www.www.example.org/a/b/c",
      "https://no-trailing-slash.example.com",
      "ftp://www.example.com/file",
      std::string("http://host\0with\0nul/tail", 26),
  };
  std::string scratch = "sentinel";
  for (const std::string& url : urls) {
    auto expected = ReplaceCheckedRegex(url, url_pattern, R"(\1)");
    ASSERT_TRUE(expected.HasValue());
    const std::string ref =
        std::regex_replace(url, std::regex(url_pattern), "$01");
    EXPECT_EQ(expected.Value(), ref);

    scratch = "untouched";
    const std::string_view input_view(url);
    auto actual =
        ReplaceCheckedRegexView(input_view, url_pattern, R"(\1)", &scratch);
    ASSERT_TRUE(actual.HasValue());
    EXPECT_EQ(actual.Value(), ref);
    if (!input_view.empty()) {
      // Single-capture or non-match must point directly into `input_view`
      // without touching `scratch`.
      EXPECT_GE(actual.Value().data(), input_view.data());
      EXPECT_LE(actual.Value().data() + actual.Value().size(),
                input_view.data() + input_view.size());
      EXPECT_EQ(scratch, "untouched");
    }
  }

  // Composite replacement on the same anchored pattern uses `scratch` cleanly.
  const std::string sample = "https://www.example.com/index.html";
  auto formatted =
      ReplaceCheckedRegexView(sample, url_pattern, R"(<\1:\0>)", &scratch);
  ASSERT_TRUE(formatted.HasValue());
  EXPECT_EQ(formatted.Value(), "<example.com:" + sample + ">");

  // Disjoint vs overlapping character-class repetitions must both match
  // std::regex (overlapping falls back rather than mis-parsing).
  const std::vector<std::string> tricky_patterns{
      R"(^([a-z]+)([0-9]+)$)",
      R"(^([a-z]+)(?:foo)?$)",
      R"(^(ab|a)[\s\S]*$)",
      R"(^(a|ab)[\s\S]*$)",
      R"(^([^:]+):(?:\/\/)?([^/]+)$)",
  };
  const std::vector<std::string> tricky_inputs{
      "", "abc123", "abcfoo", "abc", "ab", "a", "http://host", "http:host"};
  for (const std::string& pat : tricky_patterns) {
    for (const std::string& in : tricky_inputs) {
      auto view_res = ReplaceCheckedRegexView(in, pat, R"(\1)", &scratch);
      ASSERT_TRUE(view_res.HasValue());
      EXPECT_EQ(std::string(view_res.Value()),
                std::regex_replace(in, std::regex(pat), "$01"))
          << "pattern=" << pat << " input=" << in;
    }
  }
}

// P464: replacement templates over 4096 bytes must still be cached -- the
// old gate re-ran the full CompileReplacement() (nested-repetition scan +
// std::regex + RE2) for every row of a stable large template.
TEST(RegexGuardTest, LargeReplacementTemplateCachedUnderBudget) {
  const std::string pattern = "^x";
  const std::string big(5000, 'r');
  const size_t before = ReplacementProgramFullCompilesForTest();
  for (int call = 0; call < 8; ++call) {
    StatusOr<std::string> out = ReplaceCheckedRegex("xabc", pattern, big);
    ASSERT_TRUE(out.HasValue());
    EXPECT_EQ(out.Value(), big + "abc");
  }
  EXPECT_EQ(ReplacementProgramFullCompilesForTest(), before + 1)
      << "stable >4096-byte template must compile exactly once";

  // Distinct large templates beyond the entry budget stay correct; the
  // budgeted eviction just re-compiles them (one compile each).
  for (int i = 0; i < 12; ++i) {
    const std::string rep = std::string(500, static_cast<char>('a' + i)) + big;
    StatusOr<std::string> out = ReplaceCheckedRegex("xabc", pattern, rep);
    ASSERT_TRUE(out.HasValue());
    EXPECT_EQ(out.Value(), rep + "abc");
    EXPECT_EQ(ReplacementProgramFullCompilesForTest(),
              before + 2 + static_cast<size_t>(i));
  }
}

TEST(RegexGuardTest, CheckedRegexContainsMatchesReferenceAcrossPatterns) {
  struct
      FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                        // scope-owned cleanup.
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;

  const std::vector<std::string> patterns{
      "",
      "a",
      "checkout-[0-9]+-vip",
      "(ab|cd)[0-9]+(xy|zw)",
      "(ab|b)c",  // ThompsonSearch start-injection-at-every-pos trap on "xbc"
      "(abc)+",
      "abc+",
      "a*",
      "a+b?",
      "foo|bar",
      "(foo.*1|foo.*2)",
      "[0-9]{2}-[a-z]{3}",
      "[^0-9]+",
      R"(\d+\s+\w+)",
      "a.b",
      R"(^prefix_[0-9]+$)",
      "(?:ab|cd)*ef",
  };
  const std::vector<std::string> inputs{
      "",
      "a",
      "b",
      "xbc",
      "ab",
      "abc",
      "abcc",
      "abcabc",
      "zzzcheckout-42-vip_ok",
      "checkout-vip",
      "xxcd99zw_tail",
      "xxcdzw",
      "12-abc",
      "1-abc",
      "123\tword_9",
      "a\nb",
      "a\rb",
      "aXb",
      "prefix_123",
      "prefix_123_extra",
      "foo_mid_2",
      "ef",
      "\xE6\x97\xA5"
      "abc\xE6\x9C\xAC",
      std::string("p:a\0b:q", 7),
  };

  for (const std::string& pat : patterns) {
    const std::regex re(pat);
    for (const std::string& in : inputs) {
      SCOPED_TRACE(pat);
      SCOPED_TRACE(in);
      const bool expected = std::regex_search(in.begin(), in.end(), re);
      SetFastRegexDisabledForTest(true);
      auto off = CheckedRegexContains(in, pat);
      ASSERT_TRUE(off.HasValue());
      EXPECT_EQ(off.Value(), expected);
      SetFastRegexDisabledForTest(false);
      auto on = CheckedRegexContains(in, pat);
      ASSERT_TRUE(on.HasValue());
      EXPECT_EQ(on.Value(), expected);
    }
  }

  // Invalid and nested-repetition patterns must still error cleanly.
  EXPECT_FALSE(CheckedRegexContains("aaa", "(a+)+").HasValue());
  EXPECT_FALSE(CheckedRegexContains("abc", "([unclosed").HasValue());
}

TEST(RegexGuardTest, EcmascriptEmptyAndUniversalCharClassesMatchStdRegex) {
  struct FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;
  const std::vector<std::string> patterns{
      "[]", "[^]", "[]a]", "[^]a]", "[]*", "[^]+", "[](a)]",
  };
  const std::vector<std::string> inputs{
      "", "a", "b", "a]", "aa]", "\n", "猫",
  };

  for (const std::string& pat : patterns) {
    const std::regex re(pat);
    for (const std::string& in : inputs) {
      SCOPED_TRACE(pat);
      SCOPED_TRACE(in);
      const bool expected = std::regex_search(in.begin(), in.end(), re);
      SetFastRegexDisabledForTest(true);
      auto off = CheckedRegexContains(in, pat);
      ASSERT_TRUE(off.HasValue());
      EXPECT_EQ(off.Value(), expected);
      SetFastRegexDisabledForTest(false);
      auto on = CheckedRegexContains(in, pat);
      ASSERT_TRUE(on.HasValue());
      EXPECT_EQ(on.Value(), expected);

      auto replaced = ReplaceCheckedRegex(in, pat, "X");
      ASSERT_TRUE(replaced.HasValue());
      EXPECT_EQ(replaced.Value(), std::regex_replace(in, re, "X"));
    }
  }

  auto captured = ReplaceCheckedRegex("a]", "[](a)]", R"(\1)");
  auto universal_capture = ReplaceCheckedRegex("xa]", "[^](a)]", R"(\1)");
  auto nested_after_empty = RegexPatternHasNestedRepetition("[](a+)+");

  ASSERT_TRUE(captured.HasValue());
  EXPECT_EQ(captured.Value(), "a]");
  ASSERT_TRUE(universal_capture.HasValue());
  EXPECT_EQ(universal_capture.Value(), "a");
  EXPECT_TRUE(nested_after_empty);
}

TEST(RegexGuardTest, Utf8PatternPreservesDotAfterPosixBracketClass) {
  const std::string pattern = "[[:digit:].]";
  const std::string trailing_dot = "[[:digit:].].";

  auto match_dot = CheckedRegexContains(".", pattern);
  auto match_digit = CheckedRegexContains("7", pattern);
  auto match_letter = CheckedRegexContains("a", pattern);
  auto pos_dot = CheckedRegexPosition("x.", pattern, 1, 1, 0, false);
  auto utf8_after = CheckedRegexPosition("5猫", trailing_dot, 1, 1, 1, false);
  auto replaced = ReplaceCheckedRegex("a.3b", pattern, "_");

  ASSERT_TRUE(match_dot.HasValue());
  EXPECT_TRUE(match_dot.Value());
  ASSERT_TRUE(match_digit.HasValue());
  EXPECT_TRUE(match_digit.Value());
  ASSERT_TRUE(match_letter.HasValue());
  EXPECT_FALSE(match_letter.Value());
  ASSERT_TRUE(pos_dot.HasValue());
  EXPECT_EQ(pos_dot.Value(), 2);
  ASSERT_TRUE(utf8_after.HasValue());
  EXPECT_EQ(utf8_after.Value(), 3);
  ASSERT_TRUE(replaced.HasValue());
  EXPECT_EQ(replaced.Value(), "a__b");
}

TEST(RegexGuardTest, CheckedRegexPositionHonorsPreviousCharForAnchors) {
  for (bool byte_mode : {false, true}) {
    SCOPED_TRACE(byte_mode ? "bytes" : "utf8");

    auto bol_mid = CheckedRegexPosition("abc", "^b", 2, 1, 0, byte_mode);
    auto bol_after_nl = CheckedRegexPosition("a\nb", "^b", 3, 1, 0, byte_mode);
    auto bow_mid_word =
        CheckedRegexPosition("abc", R"(\bb)", 2, 1, 0, byte_mode);
    auto bow_after_space =
        CheckedRegexPosition("a b", R"(\bb)", 3, 1, 0, byte_mode);
    auto non_bow_mid_word =
        CheckedRegexPosition("abc", R"(\Bb)", 2, 1, 0, byte_mode);

    ASSERT_TRUE(bol_mid.HasValue());
    EXPECT_EQ(bol_mid.Value(), 0);
    ASSERT_TRUE(bol_after_nl.HasValue());
    EXPECT_EQ(bol_after_nl.Value(), 0);
    ASSERT_TRUE(bow_mid_word.HasValue());
    EXPECT_EQ(bow_mid_word.Value(), 0);
    ASSERT_TRUE(bow_after_space.HasValue());
    EXPECT_EQ(bow_after_space.Value(), 3);
    ASSERT_TRUE(non_bow_mid_word.HasValue());
    EXPECT_EQ(non_bow_mid_word.Value(), 2);
  }
}

TEST(RegexGuardNestedRepetitionTest, RejectsHexEscapeAndPosixAliasAmbiguity) {
  const std::vector<std::string> rejected = {
      R"((\x61|a)+$)",      R"((\u0061|a)+$)",           R"(([\x61]|a)+$)",
      R"(([[:d:]x]|\d)+$)", R"(([[:ALPHA:]1]|[a-z])+$)", R"(([[:w:]!]|_)+$)",
      R"(([[:s:]x]| )+$)",
  };

  for (const std::string& pattern : rejected) {
    SCOPED_TRACE(pattern);
    EXPECT_TRUE(RegexPatternHasNestedRepetition(pattern)) << pattern;
  }
}

TEST(RegexGuardTest, ConcurrentRegexCompilationIsThreadSafe) {
  constexpr int kThreads = 8;
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::atomic<int> failures{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);

  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&, t]() {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 16; ++i) {
        const std::string tag =
            "thr_" + std::to_string(t) + "_" + std::to_string(i);
        const std::string pat = "^" + tag + "([0-9]+)$";
        auto raw = CompileCheckedRegex(pat);
        auto utf8 = CompileCheckedUtf8Regex(tag + ".([a-z]+)");
        auto rep = ReplaceCheckedRegex(tag + "99", pat, R"(\1)");
        if (!raw.HasValue() || !utf8.HasValue() || !rep.HasValue() ||
            rep.Value() != "99") {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  while (ready.load(std::memory_order_acquire) < kThreads) {
    std::this_thread::yield();
  }
  go.store(true, std::memory_order_release);
  for (std::thread& w : workers) {
    w.join();
  }

  EXPECT_EQ(failures.load(), 0);
}

TEST(RegexGuardTest, Re2InlineFlagGroupsSupported) {
  ASSIGN_OR_ASSERT_FAIL(bool, m1, CheckedRegexContains("ABC", "(?i)abc"));
  EXPECT_TRUE(m1);

  ASSIGN_OR_ASSERT_FAIL(bool, m2, CheckedRegexContains("ABC", "(?i:abc)"));
  EXPECT_TRUE(m2);

  ASSIGN_OR_ASSERT_FAIL(bool, m3, CheckedRegexContains("aB", "a(?i)b"));
  EXPECT_TRUE(m3);

  ASSIGN_OR_ASSERT_FAIL(bool, m4, CheckedRegexContains("Ab", "a(?i)b"));
  EXPECT_FALSE(m4);

  ASSIGN_OR_ASSERT_FAIL(bool, m5, CheckedRegexContains("a\nb", "(?s)a.b"));
  EXPECT_TRUE(m5);

  ASSIGN_OR_ASSERT_FAIL(bool, m6, CheckedRegexContains("a\nb", "a.b"));
  EXPECT_FALSE(m6);

  ASSIGN_OR_ASSERT_FAIL(bool, m7,
                        CheckedRegexContains("foo\nbar\nbaz", "(?m)^bar$"));
  EXPECT_TRUE(m7);

  ASSIGN_OR_ASSERT_FAIL(std::regex, re,
                        CompileCheckedUtf8Regex("(?i)abc([0-9]+)"));
  std::smatch sm;
  const std::string input = "ABC123";
  ASSERT_TRUE(std::regex_search(input, sm, re));
  EXPECT_EQ(sm[1].str(), "123");
}

TEST(RegexGuardTest, TlsCachesEnforceEntryAndByteCapsAcross500Patterns) {
  constexpr int kPatterns = 500;

  for (int i = 0; i < kPatterns; ++i) {
    const std::string tag = "cap_" + std::to_string(i);
    const std::string byte_pat = "^" + tag + "_([0-9]+)$";
    const std::string utf8_pat = "^" + tag + "._([a-z]+)$";
    const std::string contains_pat = tag + "-[0-9]+";

    auto byte_re = CompileCheckedRegex(byte_pat);
    ASSERT_TRUE(byte_re.HasValue());
    EXPECT_TRUE(std::regex_match(tag + "_42", byte_re.Value()));
    EXPECT_FALSE(std::regex_match(tag + "_xx", byte_re.Value()));

    auto utf8_re = CompileCheckedUtf8Regex(utf8_pat);
    ASSERT_TRUE(utf8_re.HasValue());
    EXPECT_TRUE(std::regex_match(tag + "X_abc", utf8_re.Value()));
    EXPECT_FALSE(std::regex_match(tag + "\n_abc", utf8_re.Value()));

    auto rep = ReplaceCheckedRegex(tag + "_99", byte_pat, R"(\1-ok)");
    ASSERT_TRUE(rep.HasValue());
    EXPECT_EQ(rep.Value(), "99-ok");

    auto hit = CheckedRegexContains("zz_" + tag + "-123_yy", contains_pat);
    ASSERT_TRUE(hit.HasValue());
    EXPECT_TRUE(hit.Value());
    auto miss = CheckedRegexContains("zz_" + tag + "-abc_yy", contains_pat);
    ASSERT_TRUE(miss.HasValue());
    EXPECT_FALSE(miss.Value());

    const RegexTlsCacheSnapshot snap = CurrentThreadRegexCacheStatsForTest();
    EXPECT_LE(snap.byte_pattern.entries, kRegexTlsCacheMaxEntries);
    EXPECT_LE(snap.byte_pattern.bytes, kRegexTlsCacheMaxBytes);
    EXPECT_LE(snap.utf8_pattern.entries, kRegexTlsCacheMaxEntries);
    EXPECT_LE(snap.utf8_pattern.bytes, kRegexTlsCacheMaxBytes);
    EXPECT_LE(snap.replacement.entries, kRegexTlsCacheMaxEntries);
    EXPECT_LE(snap.replacement.bytes, kRegexTlsCacheMaxBytes);
    EXPECT_LE(snap.contains.entries, kRegexTlsCacheMaxEntries);
    EXPECT_LE(snap.contains.bytes, kRegexTlsCacheMaxBytes);
  }

  const RegexTlsCacheSnapshot final_snap =
      CurrentThreadRegexCacheStatsForTest();
  EXPECT_GT(final_snap.byte_pattern.entries, 0U);
  EXPECT_LE(final_snap.byte_pattern.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(final_snap.byte_pattern.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_GT(final_snap.utf8_pattern.entries, 0U);
  EXPECT_LE(final_snap.utf8_pattern.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(final_snap.utf8_pattern.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_GT(final_snap.replacement.entries, 0U);
  EXPECT_LE(final_snap.replacement.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(final_snap.replacement.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_GT(final_snap.contains.entries, 0U);
  EXPECT_LE(final_snap.contains.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(final_snap.contains.bytes, kRegexTlsCacheMaxBytes);

  // An oversized replacement template exceeding the 256 KiB single-entry byte
  // cap must still produce the exact result without being cached.
  const std::string huge_rep(kRegexTlsCacheMaxBytes + 4096, 'q');
  const size_t compiles_before = ReplacementProgramFullCompilesForTest();
  for (int pass = 0; pass < 2; ++pass) {
    auto huge_res = ReplaceCheckedRegex("x1", "^x", huge_rep);
    ASSERT_TRUE(huge_res.HasValue());
    EXPECT_EQ(huge_res.Value(), huge_rep + "1");
  }
  EXPECT_EQ(ReplacementProgramFullCompilesForTest(), compiles_before + 2);
  const RegexTlsCacheSnapshot after_huge =
      CurrentThreadRegexCacheStatsForTest();
  EXPECT_LE(after_huge.replacement.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(after_huge.replacement.bytes, kRegexTlsCacheMaxBytes);

  // An oversized pattern exceeding the 256 KiB single-entry cap must also work
  // accurately without growing any cache past the byte cap.
  const std::string huge_pat = "[" + std::string(20000, 'a') + "]";
  auto huge_contains = CheckedRegexContains("zzza", huge_pat);
  ASSERT_TRUE(huge_contains.HasValue());
  EXPECT_TRUE(huge_contains.Value());
  const RegexTlsCacheSnapshot after_huge_pat =
      CurrentThreadRegexCacheStatsForTest();
  EXPECT_LE(after_huge_pat.byte_pattern.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_LE(after_huge_pat.contains.bytes, kRegexTlsCacheMaxBytes);
}

TEST(RegexGuardTest, CheckedRegexMatchAndExtractParityWithFallback) {
  struct FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;
  SCOPED_TRACE(RegexEngineHasRe2ForTest() ? "re2=on" : "re2=off");

  const std::vector<std::string> patterns{
      "",
      "google",
      "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82",
      "[0-9]+",
      "([0-9]+)",
      "a(b)c",
      "(b)|a",
      "(b?)",
      "(a){2}",
      "^b",
      R"(\bb)",
      R"(\s+)",
      R"(\d+\s+\w+)",
      "[[:digit:]]+",
      "a.b",
      "(?i)abc",
      "(?s)a.b",
      "(?m)^bar$",
      "(a)\\1",
      "a(?=b)",
      "[^/]+",
      R"(^https?://(?:www\.)?([^/]+)/.*$)",
      "\xD1\x89(.).",
  };
  const std::vector<std::string> inputs{
      "",
      "a",
      "aa",
      "ab",
      "abc",
      "abc123def456",
      "a\vb",
      "a\nb",
      "a\rb",
      "a\xE2\x80\xA7"
      "b",
      "a\xE2\x80\xA8"
      "b",
      "a\xE2\x80\xA9"
      "b",
      "foo\nbar\nbaz",
      "ABC",
      "https://www.example.com/"
      "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82",
      "\xD1\x89\xD1\x86\xD1\x84\xD1\x89\xD1\x84\xD1\x84",
      std::string("\xff"
                  "a1b\0c",
                  6),
  };

  for (bool byte_mode : {false, true}) {
    for (const std::string& pat : patterns) {
      for (const std::string& in : inputs) {
        SCOPED_TRACE(byte_mode ? "bytes" : "utf8");
        SCOPED_TRACE(pat);
        SCOPED_TRACE(in);
        SetFastRegexDisabledForTest(true);
        auto m_off = CheckedRegexMatch(in, pat, byte_mode);
        auto e_off = CheckedRegexExtract(in, pat, 1, 1, byte_mode);
        auto e2_off = CheckedRegexExtract(in, pat, 2, 1, byte_mode);
        auto eo_off = CheckedRegexExtract(in, pat, 1, 2, byte_mode);
        SetFastRegexDisabledForTest(false);
        auto m_on = CheckedRegexMatch(in, pat, byte_mode);
        auto e_on = CheckedRegexExtract(in, pat, 1, 1, byte_mode);
        auto e2_on = CheckedRegexExtract(in, pat, 2, 1, byte_mode);
        auto eo_on = CheckedRegexExtract(in, pat, 1, 2, byte_mode);

        ASSERT_EQ(m_on.HasValue(), m_off.HasValue());
        if (m_on.HasValue()) {
          EXPECT_EQ(m_on.Value(), m_off.Value());
        }
        ASSERT_EQ(e_on.HasValue(), e_off.HasValue());
        if (e_on.HasValue()) {
          EXPECT_EQ(e_on.Value(), e_off.Value());
          if (e_on.Value().has_value() && !in.empty()) {
            const std::string_view v = *e_on.Value();
            EXPECT_GE(v.data(), in.data());
            EXPECT_LE(v.data() + v.size(), in.data() + in.size());
          }
        }
        ASSERT_EQ(e2_on.HasValue(), e2_off.HasValue());
        if (e2_on.HasValue()) {
          EXPECT_EQ(e2_on.Value(), e2_off.Value());
        }
        ASSERT_EQ(eo_on.HasValue(), eo_off.HasValue());
        if (eo_on.HasValue()) {
          EXPECT_EQ(eo_on.Value(), eo_off.Value());
        }
      }
    }
  }

  EXPECT_FALSE(CheckedRegexExtract("abc", "a", 0, 1, false).HasValue());
  EXPECT_FALSE(CheckedRegexExtract("abc", "a", 1, 0, false).HasValue());
  EXPECT_FALSE(
      CheckedRegexExtract("nomatch", "prefix(a)(b)", 1, 1, false).HasValue());
  EXPECT_FALSE(CheckedRegexPosition("nomatch", "prefix(a)(b)", 1, 1, 0, false)
                   .HasValue());
  EXPECT_FALSE(CheckedRegexExtract("aaa", "(a+)+", 1, 1, false).HasValue());
  EXPECT_FALSE(CheckedRegexMatch("abc", "([unclosed", false).HasValue());
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::string_view>, past_end,
                        CheckedRegexExtract("abc", "([unclosed", 10, 1, false));
  EXPECT_FALSE(past_end.has_value());
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::string_view>, at_end_empty,
                        CheckedRegexExtract("abc", "", 4, 1, false));
  ASSERT_TRUE(at_end_empty.has_value());
  EXPECT_EQ(*at_end_empty, "");
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::string_view>, repeated_group,
                        CheckedRegexExtract("abaa", "(a){2}", 1, 1, false));
  ASSERT_TRUE(repeated_group.has_value());
  EXPECT_EQ(*repeated_group, "a");
}

TEST(RegexGuardTest, CheckedRegexPositionAndContainsUtf8Parity) {
  struct FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;

  const std::string cyr_url =
      "https://\xD0\xBF\xD1\x80\xD0\xB8\xD0\xBC\xD0\xB5\xD1\x80."
      "\xD1\x80\xD1\x84/checkout-42-vip";
  const std::vector<std::string> patterns{
      "",
      "checkout",
      "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xBC\xD0\xB5\xD1\x80",
      "checkout-[0-9]+-vip",
      R"(^https://.*-vip$)",
      R"(^https://.*\d+$)",
      R"(\s+)",
      "[^/]+",
      "(a)\\1",
      R"(\bb)",
      "a.b",
  };
  const std::vector<std::string> inputs{
      "",
      cyr_url,
      "https://example.com/123",
      "https://example.com/\xD1\x82"
      "99",
      "a\vb",
      "a b",
      "a\xE2\x80\xA8"
      "b",
      "\xE7\x8C\xAB",
  };

  for (const std::string& pat : patterns) {
    for (const std::string& in : inputs) {
      SCOPED_TRACE(pat);
      SCOPED_TRACE(in);
      SetFastRegexDisabledForTest(true);
      auto c_off = CheckedRegexContains(in, pat);
      auto p_off = CheckedRegexPosition(in, pat, 1, 1, 0, false);
      SetFastRegexDisabledForTest(false);
      auto c_on = CheckedRegexContains(in, pat);
      auto p_on = CheckedRegexPosition(in, pat, 1, 1, 0, false);

      ASSERT_EQ(c_on.HasValue(), c_off.HasValue());
      if (c_on.HasValue()) {
        EXPECT_EQ(c_on.Value(), c_off.Value());
      }
      ASSERT_EQ(p_on.HasValue(), p_off.HasValue());
      if (p_on.HasValue()) {
        EXPECT_EQ(p_on.Value(), p_off.Value());
      }
    }
  }

  const std::string cyr = "\xD1\x89\xD1\x86\xD1\x84\xD1\x89\xD1\x84\xD1\x84";
  EXPECT_EQ(CheckedRegexPosition(cyr, "\xD1\x89(.).", 1, 2, 0, false).Value(),
            5);
  EXPECT_EQ(CheckedRegexPosition(cyr, "\xD1\x89(.).", 1, 2, 0, true).Value(),
            9);
  EXPECT_EQ(CheckedRegexPosition("aaa", "aa", 1, 2, 0, false).Value(), 0);
  EXPECT_EQ(CheckedRegexPosition("abcabc", "b", 1, 2, 1, false).Value(), 6);
  EXPECT_EQ(
      CheckedRegexPosition("\xE7\x8C\xAB", "[a-z]", 2, 1, 0, false).Value(), 0);
  EXPECT_FALSE(
      CheckedRegexPosition("\xE7\x8C\xAB", "([a-z])([0-9])", 2, 1, 0, false)
          .HasValue());
}

TEST(RegexGuardTest, ReplaceUtf8DotTailAndSinglePassSliceBoundaries) {
  struct Buffer {
    size_t calls = 0;
    std::string storage;
  } buf;
  const RegexOutput output{&buf, [](void* ctx, size_t size) -> StatusOr<char*> {
                             auto& b = *static_cast<Buffer*>(ctx);
                             ++b.calls;
                             b.storage.resize(size);
                             return b.storage.data();
                           }};
  const std::string_view q29 = R"(^https?://(?:www\.)?([^/]+)/.*$)";
  const std::string utf8_url =
      "https://www.example.com/\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82"
      "/page";

  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, borrowed,
      ReplaceCheckedRegexInto(utf8_url, q29, R"(\1)", false, output));
  const std::string with_lf = utf8_url + "\ntail";
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, lf_out,
      ReplaceCheckedRegexInto(with_lf, q29, R"(\1)", false, output));
  const std::string with_ls = utf8_url + "\xE2\x80\xA8" + "tail";
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, ls_utf8,
      ReplaceCheckedRegexInto(with_ls, q29, R"(\1)", false, output));
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, ls_byte,
      ReplaceCheckedRegexInto(with_ls, q29, R"(\1)", true, output));
  const std::string with_2027 = utf8_url + "\xE2\x80\xA7" + "tail";
  ASSIGN_OR_ASSERT_FAIL(
      std::string_view, ok_2027,
      ReplaceCheckedRegexInto(with_2027, q29, R"(\1)", false, output));

  EXPECT_EQ(borrowed, "example.com");
  EXPECT_EQ(borrowed.data(), utf8_url.data() + 12);
  EXPECT_EQ(lf_out, with_lf);
  EXPECT_EQ(ls_utf8, with_ls);
  EXPECT_EQ(ls_byte, "example.com");
  EXPECT_EQ(ok_2027, "example.com");
  EXPECT_EQ(buf.calls, 0U);
  EXPECT_EQ(ReplaceCheckedRegex("\xE7\x8C\xAB", "^[^/].*$", "X", false).Value(),
            "\xE7\x8C\xAB");
  EXPECT_EQ(ReplaceCheckedRegex("\xE7\x8C\xAB", "^[^/].*$", "X", true).Value(),
            "X");
  EXPECT_EQ(ReplaceCheckedRegex("a\vb", R"(\s+)", "_", false).Value(), "a_b");
  EXPECT_EQ(ReplaceCheckedRegex("a12b34", "[[:digit:]]+", "#", false).Value(),
            "a#b#");

  for (size_t count : {size_t{1}, size_t{63}, size_t{64}, size_t{65},
                       size_t{128}, size_t{200}}) {
    std::string input;
    std::string expected;
    for (size_t i = 0; i < count; ++i) {
      input += "a.";
      expected += "XY.";
    }
    buf.calls = 0;
    ASSIGN_OR_ASSERT_FAIL(
        std::string_view, replaced,
        ReplaceCheckedRegexInto(input, "a", "XY", false, output));
    EXPECT_EQ(replaced, expected);
    EXPECT_EQ(buf.calls, 1U);
  }

  buf.calls = 0;
  ASSIGN_OR_ASSERT_FAIL(std::string_view, erased,
                        ReplaceCheckedRegexInto("aaa", "a", "", false, output));
  EXPECT_EQ(erased, "");
  EXPECT_EQ(buf.calls, 0U);

  const RegexTlsCacheSnapshot snap = CurrentThreadRegexCacheStatsForTest();
  EXPECT_LE(snap.byte_pattern.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(snap.byte_pattern.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_LE(snap.utf8_pattern.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(snap.utf8_pattern.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_LE(snap.replacement.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(snap.replacement.bytes, kRegexTlsCacheMaxBytes);
  EXPECT_LE(snap.contains.entries, kRegexTlsCacheMaxEntries);
  EXPECT_LE(snap.contains.bytes, kRegexTlsCacheMaxBytes);
}

TEST(RegexGuardTest, VerifierEdgeCasesShorthandRangesQuantifiersAndRe2Parity) {
  struct FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;

  // Shorthand-class ranges are invalid in ECMAScript std::regex; trailing/
  // leading dashes remain valid literals.
  for (const char* bad : {R"([\d-z])", R"([\w-z])", R"([\s-z])", R"([\D-z])",
                          R"([\W-z])", R"([\S-z])", R"([\d-z]x)"}) {
    SCOPED_TRACE(bad);
    EXPECT_EQ(CheckedRegexContains("5", bad).GetStatus(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(CheckedRegexMatch("5", bad, false).GetStatus(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(CheckedRegexPosition("5", bad, 1, 1, 0, false).GetStatus(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(CheckedRegexExtract("5", bad, 1, 1, false).GetStatus(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(ReplaceCheckedRegex("5", bad, "X", false).GetStatus(),
              StatusCode::kInvalidArgument);
  }
  EXPECT_TRUE(CheckedRegexContains("-", R"([\d-])").Value());
  EXPECT_TRUE(CheckedRegexContains("-", R"([-\d])").Value());

  // LinearPrefixVM must preserve '+' and '*' on literals before '.*$'.
  EXPECT_EQ(ReplaceCheckedRegex("abbc", "^ab+c.*$", "Z", false).Value(), "Z");
  EXPECT_EQ(ReplaceCheckedRegex("ac", "^ab+c.*$", "Z", false).Value(), "ac");
  EXPECT_EQ(ReplaceCheckedRegex("ac", "^ab*c.*$", "Z", false).Value(), "Z");
  EXPECT_EQ(ReplaceCheckedRegex("abbc", "^ab*c.*$", "Z", false).Value(), "Z");
  EXPECT_EQ(ReplaceCheckedRegex("abbc", "^ab+c$", "Z", false).Value(), "Z");
  EXPECT_EQ(ReplaceCheckedRegex("ac", "^ab*c$", "Z", false).Value(), "Z");
  EXPECT_EQ(ReplaceCheckedRegex("abbc", R"(^ab+c[\s\S]*$)", "Z", false).Value(),
            "Z");

  // RE2 vs RewriteRe2InlineFlags + std::regex parity across POSIX classes,
  // scoped/mid-pattern/disabled multiline, non-word-boundary on UTF-8,
  // case-insensitive POSIX/escaped ranges, and ungreedy non-capturing groups.
  const std::vector<std::pair<std::string, std::string>> parity_cases{
      {"[[:word:]]", "a"},
      {"[[:digit:]-z]", "5"},
      {"[a-[:digit:]]", "5"},
      {"[[:digit:]-]", "-"},
      {"[-[:digit:]]", "-"},
      {"(?m)^a(?-m)$", "a\nb"},
      {"^a(?m)$", "x\na\nb"},
      {"((?m)^a)|^b", "x\nb"},
      {R"([^/]+\B)",
       "\xE7\x8C\xAB"
       "a"},
      {R"(\S+\B)",
       "\xE7\x8C\xAB"
       "a"},
      {R"([\s\S]+\B)",
       "\xE7\x8C\xAB"
       "a"},
      {R"(\B[^/]+)", "a\xE7\x8C\xAB"},
      {R"(\B)",
       "a\xE7\x8C\xAB"
       "b"},
      {"(?i)[[:lower:]]", "A"},
      {"(?i)[[:upper:]]", "a"},
      {R"((?i)[A-\[])", "a"},
      {R"((?i)[A-\\])", "a"},
      {R"((?i)[A-\~])", "B"},
      {R"((?i)[\--Z])", "a"},
      {"(?U)(?:a)", "a"},
  };
  for (const auto& [pat, in] : parity_cases) {
    SCOPED_TRACE(pat);
    SCOPED_TRACE(in);
    SetFastRegexDisabledForTest(true);
    auto c_off = CheckedRegexContains(in, pat);
    auto m_off = CheckedRegexMatch(in, pat, false);
    auto p_off = CheckedRegexPosition(in, pat, 1, 1, 0, false);
    auto e_off = CheckedRegexExtract(in, pat, 1, 1, false);
    SetFastRegexDisabledForTest(false);
    auto c_on = CheckedRegexContains(in, pat);
    auto m_on = CheckedRegexMatch(in, pat, false);
    auto p_on = CheckedRegexPosition(in, pat, 1, 1, 0, false);
    auto e_on = CheckedRegexExtract(in, pat, 1, 1, false);

    ASSERT_EQ(c_on.HasValue(), c_off.HasValue());
    if (c_on.HasValue()) {
      EXPECT_EQ(c_on.Value(), c_off.Value());
    }
    ASSERT_EQ(m_on.HasValue(), m_off.HasValue());
    if (m_on.HasValue()) {
      EXPECT_EQ(m_on.Value(), m_off.Value());
    }
    ASSERT_EQ(p_on.HasValue(), p_off.HasValue());
    if (p_on.HasValue()) {
      EXPECT_EQ(p_on.Value(), p_off.Value());
    }
    ASSERT_EQ(e_on.HasValue(), e_off.HasValue());
    if (e_on.HasValue()) {
      EXPECT_EQ(e_on.Value(), e_off.Value());
    }
  }
}

TEST(RegexGuardTest, CheckedRegexPositionMultilineAnchorAfterNewline) {
  struct FastRegexGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~FastRegexGuard() { SetFastRegexDisabledForTest(false); }
  } guard;

  struct Case {
    std::string_view input;
    std::string_view pattern;
    int64_t position;
    int64_t expected;
  };
  const std::vector<Case> cases{
      {"a\nfoo", "(?m)^foo", 3, 3}, {"abfoo", "(?m)^foo", 3, 0},
      {"a\nfoo", "^foo", 3, 0},     {"abfoo", "^foo", 3, 0},
      {"a\nfoo", "(?m)^foo", 1, 3}, {"foo\nbar", "(?m)^foo", 1, 1},
      {"a\nfoo", "(?m)^foo", 2, 3}, {"a\n\nfoo", "(?m)^foo", 3, 4},
      {"a\rfoo", "(?m)^foo", 3, 3}, {"a b", R"(\bb)", 3, 3},
      {"abc", R"(\bb)", 2, 0},
  };

  for (bool byte_mode : {false, true}) {
    for (const Case& tc : cases) {
      SCOPED_TRACE(byte_mode ? "bytes" : "utf8");
      SCOPED_TRACE(tc.pattern);
      SCOPED_TRACE(tc.input);
      SCOPED_TRACE(tc.position);

      SetFastRegexDisabledForTest(true);
      auto off = CheckedRegexPosition(tc.input, tc.pattern, tc.position, 1, 0,
                                      byte_mode);
      SetFastRegexDisabledForTest(false);
      auto on = CheckedRegexPosition(tc.input, tc.pattern, tc.position, 1, 0,
                                     byte_mode);

      ASSERT_TRUE(off.HasValue());
      ASSERT_TRUE(on.HasValue());
      EXPECT_EQ(off.Value(), tc.expected);
      EXPECT_EQ(on.Value(), tc.expected);
    }
  }
}

}  // namespace tinylamb
