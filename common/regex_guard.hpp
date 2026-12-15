/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_REGEX_GUARD_HPP
#define TINYLAMB_REGEX_GUARD_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#if defined(__GNUC__) && !defined(__clang__)
// GCC 15 reports -Wmaybe-uninitialized inside <regex>'s NFA construction when
// instantiating std::regex in sanitizer builds; the library code is fine.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
#include <regex>
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// std::regex uses a DFS backtracking executor, so an unbounded quantifier
// applied to an ambiguous sub-expression can take exponential time (ReDoS).
// Rejects unbounded quantifiers (`*`, `+`, `{m,}`) over variable-length or
// ambiguous-alternation operands while allowing bounded/deterministic shapes.
[[nodiscard]] bool RegexPatternHasNestedRepetition(std::string_view pattern);

// Per-thread regex cache bounds (X-18): every thread_local regex cache caps
// both entry count and estimated byte footprint so 32T/64T worker pools cannot
// accumulate unbounded unbudgeted TLS memory.
inline constexpr size_t kRegexTlsCacheMaxEntries = 64;
inline constexpr size_t kRegexTlsCacheMaxBytes = size_t{256} << 10;

struct RegexTlsCacheStats {
  size_t entries{0};
  size_t bytes{0};
};

struct RegexTlsCacheSnapshot {
  RegexTlsCacheStats byte_pattern;
  RegexTlsCacheStats utf8_pattern;
  RegexTlsCacheStats replacement;
  RegexTlsCacheStats contains;
};

// Compile `pattern` after the nested-repetition check above; callers get a
// uniform StatusError for both rejected and malformed patterns.
namespace regex_guard_detail {

struct PatternCacheEntry {
  std::string pattern;
  std::regex compiled;
  size_t bytes = 0;
  uint64_t stamp = 0;
};

template <typename Entry>
struct TlsLruCacheState {
  std::vector<Entry> entries;
  size_t used_bytes = 0;
  uint64_t clock = 0;
};

using PatternCacheStateBase = TlsLruCacheState<PatternCacheEntry>;

template <auto Transform>
struct PatternCacheState {
  using Entry = PatternCacheEntry;
  using State = PatternCacheStateBase;

  static State& ThreadLocal() {
    static thread_local State state;
    return state;
  }
};

std::string BytePatternTransform(
    const std::string& original,
    std::regex_constants::syntax_option_type* out_flags);
std::string Utf8PatternTransform(
    const std::string& original,
    std::regex_constants::syntax_option_type* out_flags);
std::string RewriteRe2InlineFlags(
    std::string_view pattern, bool utf8_dot,
    std::regex_constants::syntax_option_type* out_flags);

using PatternTransformFn = std::string (*)(
    const std::string&, std::regex_constants::syntax_option_type*);

StatusOr<std::regex> CompileCheckedPatternImpl(PatternCacheStateBase& state,
                                               const std::string& pattern,
                                               PatternTransformFn transform);

template <auto Transform>
StatusOr<std::regex> CompileCheckedPattern(const std::string& pattern) {
  return CompileCheckedPatternImpl(
      PatternCacheState<Transform>::ThreadLocal(), pattern,
      +[](const std::string& original,
          std::regex_constants::syntax_option_type* out_flags) -> std::string {
        if constexpr (std::is_invocable_v<
                          decltype(Transform), const std::string&,
                          std::regex_constants::syntax_option_type*>) {
          return Transform(original, out_flags);
        } else {
          return std::string(Transform(original));
        }
      });
}

}  // namespace regex_guard_detail

StatusOr<std::regex> CompileCheckedRegex(const std::string& pattern);

// Compiles a STRING-oriented regular expression where an unescaped '.' outside
// character classes matches a single UTF-8 code point (excluding ECMAScript
// LineTerminators) rather than a single byte.
StatusOr<std::regex> CompileCheckedUtf8Regex(const std::string& pattern);

// Runtime toggle for benchmarking / regression verification of fast regex
// search. Lean proofs:
//   - lean/TinylambOpt/RegexMandatoryLiteral.lean (mandatory_search_sound)
//   - lean/TinylambOpt/RegexBitsetNfa.lean +
//     lean/TinylambOpt/ThompsonSearch.lean (compiled_search_iff)
inline std::atomic<bool>& FastRegexDisabledFlag() noexcept {
  static std::atomic<bool> flag =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FAST_REGEX");
  return flag;
}

inline void SetFastRegexDisabledForTest(bool disabled) noexcept {
  FastRegexDisabledFlag().store(disabled, std::memory_order_relaxed);
}

inline void ReloadFastRegexDisabledFromEnv() noexcept {
  FastRegexDisabledFlag().store(
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FAST_REGEX"),
      std::memory_order_relaxed);
}

// Existence regex search (`REGEXP_CONTAINS`), accelerating validated patterns
// with conservative mandatory-literal prefiltering and <=64-state bitset
// Thompson NFA search on pure-ASCII inputs before falling back to std::regex.
StatusOr<bool> CheckedRegexContains(std::string_view input,
                                    std::string_view pattern);

// Find a non-overlapping occurrence and report its one-based position. With
// one capturing group, the position refers to that group's span.
StatusOr<int64_t> CheckedRegexPosition(std::string_view input,
                                       std::string_view pattern,
                                       int64_t position, int64_t occurrence,
                                       int64_t return_position, bool byte_mode);

// GoogleSQL replacement strings use backslash-digit captures and escaped
// backslashes; dollar and ampersand are ordinary text. Translate that small
// replacement language to the ECMAScript formatter used by std::regex.
// A bounded per-thread cache retains compiled patterns and replacement
// programs, never input strings or results. Views need live only for this call.
StatusOr<std::string> ReplaceCheckedRegex(std::string_view input,
                                          std::string_view pattern,
                                          std::string_view replacement,
                                          bool byte_mode = false);

// P464 test hook: number of full replacement-program compiles (cache misses)
// executed on this thread since start.
[[nodiscard]] size_t ReplacementProgramFullCompilesForTest();

// X-18 test hook: current thread's entry counts and byte footprints across all
// per-thread regex caches.
[[nodiscard]] RegexTlsCacheSnapshot
CurrentThreadRegexCacheStatsForTest() noexcept;

// Zero-copy variant of ReplaceCheckedRegex: when the result is a slice of
// `input` (for example on non-match or when an anchored full-input match
// rewrites to a single capture `\0`..`\9`), returns a view directly into
// `input` without touching `*scratch`. Otherwise writes the replacement into
// `*scratch` and returns a view into `*scratch`. Both `input` and `*scratch`
// must outlive the returned view; `scratch` must be non-null.
StatusOr<std::string_view> ReplaceCheckedRegexView(std::string_view input,
                                                   std::string_view pattern,
                                                   std::string_view replacement,
                                                   std::string* scratch,
                                                   bool byte_mode = false);

}  // namespace tinylamb

#endif  // TINYLAMB_REGEX_GUARD_HPP
