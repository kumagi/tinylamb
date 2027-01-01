/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_REGEX_GUARD_HPP
#define TINYLAMB_REGEX_GUARD_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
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

// Rejects unbounded quantifiers over variable-length or ambiguous operands
// to prevent std::regex DFS backtracking blowup (ReDoS).
[[nodiscard]] bool RegexPatternHasNestedRepetition(std::string_view pattern);

// Per-thread regex cache bounds (X-18) to bound TLS memory in worker pools.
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
StatusOr<std::regex> CompileCheckedUtf8Regex(const std::string& pattern);

// Lean proofs:
//   - lean/TinylambOpt/TextMatch/RegexMandatoryLiteral.lean
//   (mandatory_search_sound)
//   - lean/TinylambOpt/TextMatch/RegexBitsetNfa.lean +
//     lean/TinylambOpt/TextMatch/ThompsonSearch.lean (compiled_search_iff)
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

StatusOr<bool> CheckedRegexContains(std::string_view input,
                                    std::string_view pattern);
StatusOr<bool> CheckedRegexMatch(std::string_view input,
                                 std::string_view pattern,
                                 bool byte_mode = false);
StatusOr<int64_t> CheckedRegexPosition(std::string_view input,
                                       std::string_view pattern,
                                       int64_t position, int64_t occurrence,
                                       int64_t return_position, bool byte_mode);
// Extracts the 1-based `occurrence` starting at 1-based `position` (code points
// when `!byte_mode`, bytes when `byte_mode`). Returns the single capturing
// group when present, otherwise the full match; returns std::nullopt when no
// match occurs or the capturing group did not participate. Returned views
// borrow `input`.
[[nodiscard]] StatusOr<std::optional<std::string_view>> CheckedRegexExtract(
    std::string_view input, std::string_view pattern, int64_t position = 1,
    int64_t occurrence = 1, bool byte_mode = false);
StatusOr<std::string> ReplaceCheckedRegex(std::string_view input,
                                          std::string_view pattern,
                                          std::string_view replacement,
                                          bool byte_mode = false);

[[nodiscard]] bool RegexEngineHasRe2ForTest() noexcept;

[[nodiscard]] size_t ReplacementProgramFullCompilesForTest();
[[nodiscard]] RegexTlsCacheSnapshot
CurrentThreadRegexCacheStatsForTest() noexcept;

// Called at most once with the exact nonzero output size. The allocator
// must provide independent storage and must not reenter regex evaluation.
// A borrowed result may instead refer directly to the original input.
struct RegexOutput {
  void* context;
  StatusOr<char*> (*allocate)(void*, size_t);
};
[[nodiscard]] StatusOr<std::string_view> ReplaceCheckedRegexInto(
    std::string_view input, std::string_view pattern,
    std::string_view replacement, bool byte_mode, RegexOutput output);

// Zero-copy variant: returns a view into `input` when the result is a slice of
// `input`; otherwise writes into `*scratch` (`scratch` must be non-null).
StatusOr<std::string_view> ReplaceCheckedRegexView(std::string_view input,
                                                   std::string_view pattern,
                                                   std::string_view replacement,
                                                   std::string* scratch,
                                                   bool byte_mode = false);

}  // namespace tinylamb

#endif  // TINYLAMB_REGEX_GUARD_HPP
