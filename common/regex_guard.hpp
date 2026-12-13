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

#include <array>
#include <atomic>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <locale>
#include <mutex>
#include <new>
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
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

namespace regex_guard_detail {

using CharSet = std::bitset<256>;

inline void AddRange(CharSet& set, unsigned lo, unsigned hi) {
  for (unsigned c = lo; c <= hi && c < 256; ++c) {
    set.set(c);
  }
}

// Character set denoted by a one-letter escape: "\d", "\w", "\s" and
// their negations, plus the usual control escapes. Anything else maps to
// the escaped literal itself ("\+" is '+'); "\b"/"\B" are zero-width and
// handled by the caller via `nullable`.
inline CharSet EscapeCharSet(char e) {
  CharSet set;
  switch (e) {
    case 'd':
      AddRange(set, '0', '9');
      return set;
    case 'D':
      AddRange(set, '0', '9');
      return ~set;
    case 'w':
      AddRange(set, '0', '9');
      AddRange(set, 'a', 'z');
      AddRange(set, 'A', 'Z');
      set.set('_');
      return set;
    case 'W':
      return ~EscapeCharSet('w');
    case 's':
      for (char c : {' ', '\t', '\n', '\v', '\f', '\r'}) {
        set.set(static_cast<unsigned char>(c));
      }
      return set;
    case 'S':
      return ~EscapeCharSet('s');
    case 'n':
      set.set('\n');
      return set;
    case 't':
      set.set('\t');
      return set;
    case 'r':
      set.set('\r');
      return set;
    case 'f':
      set.set('\f');
      return set;
    case 'v':
      set.set('\v');
      return set;
    default:
      set.set(static_cast<unsigned char>(e));
      return set;
  }
}

inline int HexDigitValue(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return 10 + (c - 'a');
  }
  if (c >= 'A' && c <= 'F') {
    return 10 + (c - 'A');
  }
  return -1;
}

// Consumes an escape sequence starting at `pattern[pos] == '\\'` and advances
// `pos` past it. Models ECMAScript escapes (`\xHH`, `\uHHHH`, `\cX`, `\0`,
// `\b` inside character classes, and single-letter escapes) so the guard's
// first-set matches what libstdc++ std::regex actually matches.
inline CharSet ConsumeEscapeCharSet(std::string_view pattern, size_t& pos,
                                    bool in_char_class) {
  const size_t n = pattern.size();
  if (pos + 1 >= n) {
    pos = n;
    return {};
  }
  const char next = pattern[pos + 1];
  if (next == 'x' && pos + 3 < n) {
    const int hi = HexDigitValue(pattern[pos + 2]);
    const int lo = HexDigitValue(pattern[pos + 3]);
    if (hi >= 0 && lo >= 0) {
      CharSet set;
      set.set(static_cast<unsigned char>((hi << 4) | lo));
      pos += 4;
      return set;
    }
  }
  if (next == 'u' && pos + 5 < n) {
    const int d0 = HexDigitValue(pattern[pos + 2]);
    const int d1 = HexDigitValue(pattern[pos + 3]);
    const int d2 = HexDigitValue(pattern[pos + 4]);
    const int d3 = HexDigitValue(pattern[pos + 5]);
    if (d0 >= 0 && d1 >= 0 && d2 >= 0 && d3 >= 0) {
      const unsigned int cp = (static_cast<unsigned int>(d0) << 12) |
                              (static_cast<unsigned int>(d1) << 8) |
                              (static_cast<unsigned int>(d2) << 4) |
                              static_cast<unsigned int>(d3);
      CharSet set;
      if (cp < 256) {
        set.set(static_cast<unsigned char>(cp));
      } else {
        set.set();
      }
      pos += 6;
      return set;
    }
  }
  if (next == 'c' && pos + 2 < n) {
    const char ctrl = pattern[pos + 2];
    if ((ctrl >= 'A' && ctrl <= 'Z') || (ctrl >= 'a' && ctrl <= 'z')) {
      CharSet set;
      set.set(static_cast<unsigned char>(ctrl % 32));
      pos += 3;
      return set;
    }
  }
  if (next == '0') {
    CharSet set;
    set.set(0);
    pos += 2;
    return set;
  }
  if (in_char_class && next == 'b') {
    CharSet set;
    set.set('\b');
    pos += 2;
    return set;
  }
  pos += 2;
  return EscapeCharSet(next);
}

// ASCII approximation of a POSIX "[:name:]" class. std::regex_traits
// lookup_classname folds ASCII case and supports the single-letter aliases
// "d", "w", and "s".
inline CharSet PosixClassSet(std::string_view raw_name) {
  std::string lower;
  lower.reserve(raw_name.size());
  for (char c : raw_name) {
    if (c >= 'A' && c <= 'Z') {
      lower.push_back(static_cast<char>(c - 'A' + 'a'));
    } else {
      lower.push_back(c);
    }
  }
  const std::string_view name = lower;
  CharSet set;
  if (name == "digit" || name == "d") {
    AddRange(set, '0', '9');
  } else if (name == "xdigit") {
    AddRange(set, '0', '9');
    AddRange(set, 'a', 'f');
    AddRange(set, 'A', 'F');
  } else if (name == "alpha") {
    AddRange(set, 'a', 'z');
    AddRange(set, 'A', 'Z');
  } else if (name == "alnum") {
    AddRange(set, 'a', 'z');
    AddRange(set, 'A', 'Z');
    AddRange(set, '0', '9');
  } else if (name == "word" || name == "w") {
    AddRange(set, 'a', 'z');
    AddRange(set, 'A', 'Z');
    AddRange(set, '0', '9');
    set.set('_');
  } else if (name == "lower") {
    AddRange(set, 'a', 'z');
  } else if (name == "upper") {
    AddRange(set, 'A', 'Z');
  } else if (name == "space" || name == "s") {
    for (char c : {' ', '\t', '\n', '\v', '\f', '\r'}) {
      set.set(static_cast<unsigned char>(c));
    }
  } else if (name == "blank") {
    set.set(' ');
    set.set('\t');
  } else if (name == "cntrl") {
    AddRange(set, 0, 31);
    set.set(127);
  } else if (name == "print") {
    AddRange(set, 32, 126);
  } else if (name == "graph") {
    AddRange(set, 33, 126);
  } else if (name == "punct") {
    AddRange(set, 33, 47);
    AddRange(set, 58, 64);
    AddRange(set, 91, 96);
    AddRange(set, 123, 126);
  } else {
    // Unknown POSIX class name: conservatively assume it can overlap any byte
    // so unrecognized std::regex_traits extensions cannot bypass the guard.
    set.set();
  }
  return set;
}

}  // namespace regex_guard_detail

// std::regex uses a DFS backtracking executor, so an unbounded quantifier
// applied to an ambiguous sub-expression can take exponential time while
// tiling a non-matching subject (a REGEXP_REPLACE fuzz probe hung for
// >20 minutes on a 75-byte string). Two ambiguity shapes are caught here:
//
//   * a variable-length operand — "(a+)+", ".++", "(a?)+", "a+{2,}*"; and
//   * an alternation whose branches share a first character — "(a|a)+",
//     "(x|xy)*", "(\d|\w)+".
//     (Alternations of distinct fixed-length branches with disjoint first
//     characters, such as "(a|bc)*", stay allowed.)
//
// The check is conservative: an unbounded quantifier (`*`, `+`, `{m,}`)
// over such an operand is rejected, while lazy modifiers ("a+?"), bounded
// counts ("a{2,4}", "(a+){3}") and sequential repetitions ("a.*b.*c")
// stay allowed. Linear-time engines (RE2) do not need this.
inline bool RegexPatternHasNestedRepetition(std::string_view pattern) {
  using regex_guard_detail::CharSet;
  constexpr int64_t kVar = -1;  // variable-length element marker

  struct Frame {
    // Per open '(' group: for every alternation branch, its fixed length
    // (kVar when variable), the set of possible first characters, whether
    // it can match empty, and whether it already contains an ambiguous
    // alternation (propagated outward so "((a|a)b)+" is still caught).
    std::vector<int64_t> branch_lens;
    std::vector<CharSet> branch_firsts;
    std::vector<bool> branch_nullable;
    std::vector<bool> branch_ambiguous;
    int64_t cur_len = 0;
    CharSet cur_first;
    bool first_done = false;  // a non-nullable element already seen
    bool cur_nullable = true;
    bool cur_ambiguous = false;
  };
  std::vector<Frame> groups;
  groups.reserve(pattern.size());

  // The element in progress: its fixed length (kVar = variable), the set
  // of characters it can start with, whether it can match the empty
  // string, and — for groups — whether its alternation branches overlap.
  // Length stays pending until the element is complete so a quantifier
  // can rewrite it ("a{3}" contributes 3, not 1 + 3).
  int64_t pending_len = 0;
  CharSet pending_first;
  bool pending_nullable = true;
  // Whether the operand itself is dangerous under an unbounded quantifier:
  // it contains a variable-length element (pending_var) or an alternation
  // with overlapping branches (pending_ambiguous). Distinct fixed-length
  // branches — "(cat|dog|bird)" — are deterministic and stay allowed.
  bool pending_var = false;
  bool pending_ambiguous = false;
  bool elem_quantified = false;  // trailing '?' is a laziness modifier

  const auto flush = [&] {
    if (!groups.empty()) {
      Frame& f = groups.back();
      int64_t combined_len = 0;
      if (f.cur_len == kVar || pending_len == kVar ||
          __builtin_add_overflow(f.cur_len, pending_len, &combined_len)) {
        // An unrepresentable fixed length is just an unknown-length operand;
        // it is not a nested-repetition (ReDoS) hazard on its own.
        f.cur_len = kVar;
      } else {
        f.cur_len = combined_len;
      }
      if (!f.first_done) {
        f.cur_first |= pending_first;
        if (!pending_nullable) {
          f.first_done = true;
        }
      }
      if (!pending_nullable) {
        f.cur_nullable = false;
      }
      f.cur_ambiguous = f.cur_ambiguous || pending_ambiguous;
    }
    pending_len = 0;
    pending_first.reset();
    pending_nullable = true;
    pending_var = false;
    pending_ambiguous = false;
  };

  const auto note_atom = [&](int64_t len, CharSet first, bool nullable) {
    flush();
    pending_len = len;
    pending_first = first;
    pending_nullable = nullable;
    pending_var = false;
    pending_ambiguous = false;
    elem_quantified = false;
  };

  size_t i = 0;
  const size_t n = pattern.size();
  while (i < n) {
    const char c = pattern[i];
    if (c == '\\') {
      // \1..\9 are BACKREFERENCES in the ECMAScript evaluator, not literal
      // digits: their length is whatever the group captured (variable, may
      // be empty) and matching them is NP-hard under repetition. Model them
      // as a variable, ambiguous, nullable atom so an unbounded quantifier
      // on (or around) one is rejected like any other ambiguous operand.
      if (i + 1 < n && pattern[i + 1] >= '1' && pattern[i + 1] <= '9') {
        flush();
        pending_len = kVar;
        pending_first = CharSet().set();
        pending_nullable = true;
        pending_var = true;
        pending_ambiguous = true;
        elem_quantified = false;
        i += 2;
        continue;
      }
      CharSet first;
      const bool word_boundary =
          i + 1 < n && (pattern[i + 1] == 'b' || pattern[i + 1] == 'B');
      if (word_boundary) {
        i += 2;
      } else {
        first = regex_guard_detail::ConsumeEscapeCharSet(pattern, i, false);
      }
      note_atom(word_boundary ? 0 : 1, first, word_boundary);
      continue;
    }
    if (c == '[') {
      CharSet first;
      ++i;
      const bool negated = i < n && pattern[i] == '^';
      if (negated) {
        ++i;
      }
      // ECMAScript character classes allow empty `[]` and negated `[^]`;
      // a leading `]` closes the class rather than being treated literally.
      while (i < n && pattern[i] != ']') {
        if (pattern[i] == '\\' && i + 1 < n) {
          const CharSet esc =
              regex_guard_detail::ConsumeEscapeCharSet(pattern, i, true);
          if (i < n && pattern[i] == '-' && i + 1 < n &&
              pattern[i + 1] != ']') {
            // Escape endpoints of ranges are rare and complicated; treat
            // the range as fully covered rather than misjudging overlap.
            first.set();
            ++i;  // consume '-'
            if (pattern[i] == '\\' && i + 1 < n) {
              (void)regex_guard_detail::ConsumeEscapeCharSet(pattern, i, true);
            } else {
              ++i;
            }
            continue;
          }
          first |= esc;
          continue;
        }
        if (pattern[i] == '[' && i + 1 < n &&
            (pattern[i + 1] == ':' || pattern[i + 1] == '.' ||
             pattern[i + 1] == '=')) {
          const char kind = pattern[i + 1];
          size_t j = i + 2;
          while (j + 1 < n && (pattern[j] != kind || pattern[j + 1] != ']')) {
            ++j;
          }
          if (j + 1 < n) {
            if (kind == ':') {
              first |= regex_guard_detail::PosixClassSet(
                  pattern.substr(i + 2, j - i - 2));
            } else if (i + 2 < j) {
              first.set(static_cast<unsigned char>(pattern[i + 2]));
            }
            i = j + 2;
            continue;
          }
          // Unterminated "[.x" — fall through and treat '[' literally.
        }
        if (i + 2 < n && pattern[i + 1] == '-' && pattern[i + 2] != ']') {
          regex_guard_detail::AddRange(
              first, static_cast<unsigned char>(pattern[i]),
              static_cast<unsigned char>(pattern[i + 2]));
          i += 3;
          continue;
        }
        first.set(static_cast<unsigned char>(pattern[i]));
        ++i;
      }
      if (i < n) {
        ++i;  // consume ']'
      }
      if (negated) {
        first.flip();
      }
      note_atom(1, first, false);
      continue;
    }
    if (c == '(') {
      flush();
      groups.push_back(Frame{});
      pending_len = 0;
      pending_first.reset();
      pending_nullable = true;
      pending_var = false;
      pending_ambiguous = false;
      elem_quantified = false;
      ++i;
      if (i < n && pattern[i] == '?') {
        // Group-type marker, not a quantifier: (?: (?= (?! (?<name> (?<=
        // (?<! — consume it here so '?' is not misread as one.
        ++i;
        if (i < n &&
            (pattern[i] == ':' || pattern[i] == '=' || pattern[i] == '!')) {
          ++i;
        } else if (i < n && pattern[i] == '<') {
          ++i;
          if (i < n && (pattern[i] == '=' || pattern[i] == '!')) {
            ++i;
          } else {
            while (i < n && pattern[i] != '>') {
              ++i;  // (?<name>
            }
            if (i < n) {
              ++i;
            }
          }
        }
      }
      continue;
    }
    if (c == ')') {
      int64_t len = 0;
      CharSet first;
      bool nullable = true;
      bool var_elem = false;
      bool ambiguous = false;
      if (!groups.empty()) {
        nullable = false;
        flush();  // complete the in-progress branch's last element
        Frame f = std::move(groups.back());
        groups.pop_back();
        f.branch_lens.push_back(f.cur_len);
        f.branch_firsts.push_back(f.cur_first);
        f.branch_nullable.push_back(f.cur_nullable);
        f.branch_ambiguous.push_back(f.cur_ambiguous);
        bool var = false;
        for (size_t b = 0; b < f.branch_lens.size(); ++b) {
          if (f.branch_lens[b] == kVar) {
            var = true;
            var_elem = true;  // branch contains a variable-length element
          } else if (f.branch_lens[b] != f.branch_lens[0]) {
            var = true;  // distinct fixed lengths: bookkeeping only
          }
          nullable = nullable || f.branch_nullable[b];
          ambiguous = ambiguous || f.branch_ambiguous[b];
          first |= f.branch_firsts[b];
          for (size_t a = 0; a < b; ++a) {
            if ((f.branch_firsts[a] & f.branch_firsts[b]).any()) {
              ambiguous = true;
            }
          }
        }
        len = var ? kVar : f.branch_lens[0];
      }
      ++i;
      pending_len = len;
      pending_first = first;
      pending_nullable = nullable;
      pending_var = var_elem;
      pending_ambiguous = ambiguous;
      elem_quantified = false;
      continue;
    }
    if (c == '|') {
      flush();
      if (!groups.empty()) {
        Frame& f = groups.back();
        f.branch_lens.push_back(f.cur_len);
        f.branch_firsts.push_back(f.cur_first);
        f.branch_nullable.push_back(f.cur_nullable);
        f.branch_ambiguous.push_back(f.cur_ambiguous);
        f.cur_len = 0;
        f.cur_first.reset();
        f.first_done = false;
        f.cur_nullable = true;
        f.cur_ambiguous = false;
      }
      elem_quantified = false;
      ++i;
      continue;
    }
    if (c == '^' || c == '$') {
      ++i;
      note_atom(0, CharSet{}, true);  // zero-width marker
      continue;
    }

    // Quantifiers: '*', '+', '?' and '{m}'/'{m,}'/'{m,n}'. Only a bare
    // '{m}' keeps a fixed length; '{m,}' is the unbounded form.
    bool unbounded = false;
    bool exact = false;
    bool can_be_empty = false;
    int64_t repeat = 0;
    size_t len = 0;  // 0 means c is an ordinary atom, not a quantifier
    if (c == '*') {
      unbounded = true;
      can_be_empty = true;
      len = 1;
    } else if (c == '+') {
      unbounded = true;
      len = 1;
    } else if (c == '?') {
      if (elem_quantified) {
        ++i;  // laziness modifier: part of the previous quantifier
        continue;
      }
      can_be_empty = true;
      len = 1;  // '?' is bounded but length-varying (0 or 1)
    } else if (c == '{') {
      size_t j = i + 1;
      while (j < n && pattern[j] >= '0' && pattern[j] <= '9') {
        ++j;
      }
      if (j > i + 1) {
        int64_t lo = 0;
        for (size_t d = i + 1; d < j; ++d) {
          lo = (lo * 10) + (pattern[d] - '0');
          if (lo > (1 << 20)) {
            break;  // saturating; only ordering matters
          }
        }
        if (j < n && pattern[j] == '}') {
          exact = true;
          repeat = lo;
          can_be_empty = (lo == 0);
          len = j - i + 1;
        } else if (j < n && pattern[j] == ',') {
          size_t k = j + 1;
          while (k < n && pattern[k] >= '0' && pattern[k] <= '9') {
            ++k;
          }
          if (k < n && pattern[k] == '}') {
            unbounded = (k == j + 1);  // "{m,}"
            can_be_empty = (lo == 0);
            len = k - i + 1;
          }
        }
      }
    }
    if (len == 0) {
      ++i;  // ordinary atom (incl. a malformed '{')
      CharSet first;
      if (c == '.') {
        first.set();  // '.' matches anything: overlaps every branch
      } else {
        first.set(static_cast<unsigned char>(c));
      }
      note_atom(1, first, false);
      continue;
    }
    // The quantifier applies to the element in progress. Reject only an
    // unbounded quantifier on an ambiguous operand — a variable-length
    // element, overlapping alternation branches, or an operand that can
    // match both the empty string and real input ("(a|)+"). `?`/`{m,n}`/
    // `{m}` stay allowed on anything (bounded fan-out), as does `*`/`+`/
    // `{m,}` on a deterministic operand ("a+", "(ab)*", "(cat|dog)+").
    if (unbounded && (pending_var || pending_ambiguous ||
                      (pending_nullable && pending_first.any()))) {
      return true;
    }
    int64_t repeated_len = 0;
    if (!exact || pending_len == kVar ||
        __builtin_mul_overflow(pending_len, repeat, &repeated_len)) {
      // Huge *bounded* repetitions are slow but not ReDoS. Treat the length
      // as unknown instead of rejecting the pattern as "nested repetition";
      // an actually unbounded quantifier around it is still caught by the
      // pending_var check above.
      pending_len = kVar;
    } else {
      pending_len = repeated_len;
    }
    pending_var = (pending_len == kVar);
    pending_nullable = can_be_empty || pending_nullable;
    elem_quantified = true;
    i += len;
  }
  return false;
}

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
inline std::mutex& RegexCompileMutex() {
  static std::mutex mu;
  return mu;
}

std::string RewriteRe2InlineFlags(
    std::string_view pattern, bool utf8_dot,
    std::regex_constants::syntax_option_type* out_flags);

inline std::string BytePatternTransform(
    const std::string& original,
    std::regex_constants::syntax_option_type* out_flags) {
  return RewriteRe2InlineFlags(original, /*utf8_dot=*/false, out_flags);
}

inline std::string Utf8PatternTransform(
    const std::string& original,
    std::regex_constants::syntax_option_type* out_flags) {
  return RewriteRe2InlineFlags(original, /*utf8_dot=*/true, out_flags);
}

template <auto Transform>
struct PatternCacheState {
  struct Entry {
    std::string pattern;
    std::regex compiled;
    size_t bytes = 0;
    uint64_t stamp = 0;
  };
  std::vector<Entry> entries;
  size_t used_bytes = 0;
  uint64_t clock = 0;

  static PatternCacheState& ThreadLocal() {
    static thread_local PatternCacheState state;
    return state;
  }
};

template <auto Transform>
StatusOr<std::regex> CompileCheckedPattern(const std::string& pattern) {
  using CacheState = PatternCacheState<Transform>;
  using Entry = typename CacheState::Entry;
  // P464 / X-18: cache compiled patterns per thread under strict entry (<= 64)
  // and byte (<= 256 KiB) caps with LRU eviction; single entries larger than
  // the byte cap are compiled and returned without caching.
  CacheState& state = CacheState::ThreadLocal();
  try {
    for (Entry& entry : state.entries) {
      if (entry.pattern == pattern) {
        entry.stamp = ++state.clock;
        // std::regex is a handle type (libstdc++/libc++ store the NFA behind a
        // shared_ptr), so this value return shares the cached program rather
        // than recompiling or deep-copying it. The StatusOr-by-value API is
        // intentional; keep it so callers own the compiled program.
        return entry.compiled;
      }
    }
    if (RegexPatternHasNestedRepetition(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "regular expression has nested repetition: " + pattern);
    }
    // Serialize std::regex construction across threads and pre-warm the shared
    // classic ctype<char> narrow table before the first compilation: libstdc++
    // lazily populates std::ctype<char>::_M_narrow[256] without locks, which
    // races when multiple threads compile regexes concurrently (#39156).
    std::regex_constants::syntax_option_type syntax_flags =
        std::regex_constants::ECMAScript;
    std::string transformed_storage;
    const std::string* transformed_ptr = nullptr;
    if constexpr (std::is_invocable_v<
                      decltype(Transform), const std::string&,
                      std::regex_constants::syntax_option_type*>) {
      transformed_storage = Transform(pattern, &syntax_flags);
      transformed_ptr = &transformed_storage;
    } else {
      decltype(auto) res = Transform(pattern);
      if constexpr (std::is_lvalue_reference_v<decltype(res)>) {
        transformed_ptr = &res;
      } else {
        transformed_storage = std::move(res);
        transformed_ptr = &transformed_storage;
      }
    }
    const std::string& transformed = *transformed_ptr;
    std::regex compiled = [&] {
      std::scoped_lock lock(RegexCompileMutex());
      static bool ctype_narrow_warmed = false;
      if (!ctype_narrow_warmed) {
        const auto& ctype =
            std::use_facet<std::ctype<char>>(std::locale::classic());
        for (int i = 0; i < 256; ++i) {
          (void)ctype.narrow(static_cast<char>(i), '\0');
        }
        ctype_narrow_warmed = true;
      }
      return std::regex(transformed, syntax_flags);
    }();
    // std::regex exposes no introspection; charge 16x the pattern text plus
    // key storage and fixed overhead as a conservative estimate of its NFA.
    constexpr size_t kFixedBytes = sizeof(Entry) + (size_t{1} << 10);
    size_t bytes = kRegexTlsCacheMaxBytes + 1;
    if (kFixedBytes <= kRegexTlsCacheMaxBytes &&
        pattern.size() <= (kRegexTlsCacheMaxBytes - kFixedBytes) / 17) {
      bytes = kFixedBytes + (pattern.size() * 17);
    }
    if (bytes <= kRegexTlsCacheMaxBytes) {
      while (!state.entries.empty() &&
             (state.entries.size() >= kRegexTlsCacheMaxEntries ||
              state.used_bytes + bytes > kRegexTlsCacheMaxBytes)) {
        size_t victim = 0;
        uint64_t oldest = state.entries[0].stamp;
        for (size_t i = 1; i < state.entries.size(); ++i) {
          if (state.entries[i].stamp < oldest) {
            oldest = state.entries[i].stamp;
            victim = i;
          }
        }
        state.used_bytes -= state.entries[victim].bytes;
        if (victim + 1 != state.entries.size()) {
          state.entries[victim] = std::move(state.entries.back());
        }
        state.entries.pop_back();
      }
      if (state.entries.size() < kRegexTlsCacheMaxEntries &&
          state.used_bytes + bytes <= kRegexTlsCacheMaxBytes) {
        state.entries.push_back(Entry{.pattern = pattern,
                                      .compiled = compiled,
                                      .bytes = bytes,
                                      .stamp = ++state.clock});
        state.used_bytes += bytes;
        return state.entries.back().compiled;
      }
    }
    return compiled;
  } catch (const std::bad_alloc&) {
    // T3722 (ADR 0012): compiling a huge pattern can exhaust memory; that
    // is a resource failure, not the user's regex being invalid.
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "regular expression compilation ran out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kTooBigData,
                       "regular expression is too large to compile");
  } catch (const std::regex_error& error) {
    if (error.code() == std::regex_constants::error_complexity ||
        error.code() == std::regex_constants::error_stack) {
      return StatusError(
          StatusCode::kRuntimeError,
          "regular expression compilation exceeded engine limits");
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid regular expression: " + pattern);
  } catch (...) {
    return StatusError(StatusCode::kRuntimeError,
                       "regular expression compilation failed unexpectedly");
  }
}
}  // namespace regex_guard_detail

inline StatusOr<std::regex> CompileCheckedRegex(const std::string& pattern) {
  return regex_guard_detail::CompileCheckedPattern<
      &regex_guard_detail::BytePatternTransform>(pattern);
}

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
  static std::atomic<bool> flag = [] {
    const char* env =
        ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_FAST_REGEX");
    return env != nullptr && env[0] == '1';
  }();
  return flag;
}

inline void SetFastRegexDisabledForTest(bool disabled) noexcept {
  FastRegexDisabledFlag().store(disabled, std::memory_order_relaxed);
}

inline void ReloadFastRegexDisabledFromEnv() noexcept {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_FAST_REGEX");
  FastRegexDisabledFlag().store(env != nullptr && env[0] == '1',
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

struct DelimitedRegexCapture {
  std::vector<std::string> prefixes;
  uint8_t delimiter;
};

// Describes an anchored single-capture replacement whose result is the
// nonempty run after a literal prefix and before its first delimiter.
// Prefixes are tried in greedy regex order. Unmatched input is unchanged.
StatusOr<std::optional<DelimitedRegexCapture>> DescribeDelimitedRegexCapture(
    std::string_view pattern, std::string_view replacement);

}  // namespace tinylamb

#endif  // TINYLAMB_REGEX_GUARD_HPP
