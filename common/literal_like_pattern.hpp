/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_LITERAL_LIKE_PATTERN_HPP
#define TINYLAMB_COMMON_LITERAL_LIKE_PATTERN_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/platform/process.hpp"
#include "common/string_util.hpp"

namespace tinylamb {

// Lean proofs:
//   - lean/TinylambOpt/TextMatch/LikeSegmentChain.lean (anchored_chain_iff)
//   - lean/TinylambOpt/TextMatch/LikeUnderscore.lean (raw_like_fast_sound)
//   - lean/TinylambOpt/TextMatch/LikeShiftAnd.lean (like_shift_and_sound,
//   shift_and_contains)
inline std::atomic<bool>& FastLikeDisabledFlag() noexcept {
  static std::atomic<bool> flag =
      platform::EnvTruthy("TINYLAMB_DISABLE_FAST_LIKE");
  return flag;
}

inline void SetFastLikeDisabledForTest(bool disabled) noexcept {
  FastLikeDisabledFlag().store(disabled, std::memory_order_relaxed);
}

inline void ReloadFastLikeDisabledFromEnv() noexcept {
  FastLikeDisabledFlag().store(
      platform::EnvTruthy("TINYLAMB_DISABLE_FAST_LIKE"),
      std::memory_order_relaxed);
}

inline bool HasTrailingUnescapedBackslash(std::string_view pattern) noexcept {
  size_t trailing = 0;
  while (trailing < pattern.size() &&
         pattern[pattern.size() - 1 - trailing] == '\\') {
    ++trailing;
  }
  return (trailing % 2) == 1;
}

inline bool HasUnescapedLikeUnderscore(std::string_view pattern) noexcept {
  for (size_t i = 0; i < pattern.size(); ++i) {
    if (pattern[i] == '\\') {
      if (i + 1 < pattern.size()) {
        ++i;
      }
      continue;
    }
    if (pattern[i] == '_') {
      return true;
    }
  }
  return false;
}

// Returns true iff a UTF-8 lead byte in the up to 3 bytes immediately before
// `pos` has `Utf8SequenceLength` reaching strictly past `pos` (so
// `EscapedLikeMatchUtf8`'s `%` retry cursor could skip over `pos`). Always
// false at every code-point boundary of valid UTF-8 text.
[[nodiscard]] inline bool Utf8BoundaryMayBeSwallowed(std::string_view value,
                                                     size_t pos) noexcept {
  if (pos >= 1) {
    const auto b1 = static_cast<uint8_t>(value[pos - 1]);
    if (static_cast<uint8_t>(b1 - 0xC2U) <= (0xF4U - 0xC2U)) {
      return true;
    }
  }
  if (pos >= 2) {
    const auto b2 = static_cast<uint8_t>(value[pos - 2]);
    if (static_cast<uint8_t>(b2 - 0xE0U) <= (0xF4U - 0xE0U)) {
      return true;
    }
  }
  if (pos >= 3) {
    const auto b3 = static_cast<uint8_t>(value[pos - 3]);
    if (static_cast<uint8_t>(b3 - 0xF0U) <= (0xF4U - 0xF0U)) {
      return true;
    }
  }
  return false;
}

// Reference UTF-8 / escape-aware LIKE matcher (semantic ground truth).
inline bool EscapedLikeMatchUtf8(std::string_view value,
                                 std::string_view pattern) {
  size_t v = 0, p = 0, wildcard = std::string_view::npos, retry = 0;
  while (v < value.size()) {
    if (p < pattern.size() && pattern[p] == '%') {
      wildcard = ++p;
      retry = v;
    } else if (p < pattern.size() && pattern[p] == '_') {
      v += std::min(Utf8SequenceLength(static_cast<unsigned char>(value[v])),
                    value.size() - v);
      ++p;
    } else {
      size_t next = p;
      if (next < pattern.size() && pattern[next] == '\\' &&
          next + 1 < pattern.size()) {
        ++next;
      }
      if (next < pattern.size() && pattern[next] == value[v]) {
        ++v;
        p = next + 1;
      } else if (wildcard != std::string_view::npos && retry < value.size()) {
        retry += std::min(
            Utf8SequenceLength(static_cast<unsigned char>(value[retry])),
            value.size() - retry);
        v = retry;
        p = wildcard;
      } else {
        return false;
      }
    }
  }
  while (p < pattern.size() && pattern[p] == '%') {
    ++p;
  }
  return p == pattern.size();
}

// Compiled LIKE matcher (LikeSegmentChain.lean / LikeUnderscore.lean /
// LikeShiftAnd.lean): pure literal chain + ASCII Shift-And with UTF-8 fallback.
struct CompiledLikePattern {
  static constexpr size_t kAlphabet = 128;

  struct Token {
    uint8_t byte{0};
    bool is_wild{false};
  };
  struct WildSegment {
    std::vector<Token> tokens;
    bool use_shift_and{false};
    uint64_t accept_bit{0};
    std::array<uint64_t, kAlphabet> sa_mask{};
  };

  std::string source;
  bool fallback_only{false};
  bool has_any_percent{false};
  bool has_underscore{false};
  bool head_anchor{false};
  bool tail_anchor{false};
  std::string head_literal;
  std::string tail_literal;
  std::vector<std::string> interior_literals;
  std::vector<Token> head_wild;
  std::vector<Token> tail_wild;
  std::vector<WildSegment> interior_wild;

  [[nodiscard]] static bool IsAllAscii(std::string_view v) noexcept {
    return std::ranges::all_of(
        v, [](char ch) { return static_cast<uint8_t>(ch) < kAlphabet; });
  }

  [[nodiscard]] static bool MatchWildAt(
      std::string_view data, const std::vector<Token>& seg) noexcept {
    for (size_t i = 0; i < seg.size(); ++i) {
      if (!seg[i].is_wild && static_cast<uint8_t>(data[i]) != seg[i].byte) {
        return false;
      }
    }
    return true;
  }

  static std::string TokensToString(const std::vector<Token>& toks) {
    std::string s;
    s.reserve(toks.size());
    for (const Token& t : toks) {
      s.push_back(static_cast<char>(t.byte));
    }
    return s;
  }

  static WildSegment BuildWildSegment(std::vector<Token> tokens) {
    WildSegment seg;
    seg.tokens = std::move(tokens);
    if (const size_t len = seg.tokens.size(); len >= 1 && len <= 64) {
      seg.use_shift_and = true;
      seg.accept_bit = uint64_t{1} << (len - 1);
      for (size_t j = 0; j < len; ++j) {
        const uint64_t bit = uint64_t{1} << j;
        if (seg.tokens[j].is_wild) {
          for (uint64_t& m : seg.sa_mask) {
            m |= bit;
          }
        } else {
          seg.sa_mask[seg.tokens[j].byte] |= bit;
        }
      }
    }
    return seg;
  }

  static CompiledLikePattern Compile(std::string_view pattern) {
    CompiledLikePattern out;
    out.source.assign(pattern.data(), pattern.size());

    std::vector<std::vector<Token>> segs(1);
    bool saw_pct = false, lead_pct = false, prev_pct = false;
    bool saw_non_ascii = false;
    for (size_t i = 0; i < pattern.size(); ++i) {
      const char ch = pattern[i];
      if (ch == '%') {
        lead_pct |= (!saw_pct && segs.back().empty());
        saw_pct = prev_pct = true;
        if (!segs.back().empty()) {
          segs.emplace_back();
        }
        continue;
      }
      prev_pct = false;
      if (ch == '_') {
        out.has_underscore = true;
        segs.back().push_back({0, true});
        continue;
      }
      auto b = static_cast<uint8_t>(
          (ch == '\\' && i + 1 < pattern.size()) ? pattern[++i] : ch);
      saw_non_ascii |= (b >= kAlphabet);
      segs.back().push_back({b, false});
    }
    if (out.has_underscore && saw_non_ascii) {
      out.fallback_only = true;
      return out;
    }

    out.has_any_percent = saw_pct;
    if (segs.back().empty() && segs.size() > 1) {
      segs.pop_back();
    }
    if (!saw_pct) {
      out.has_underscore ? (void)(out.head_wild = std::move(segs[0]))
                         : (void)(out.head_literal = TokensToString(segs[0]));
      return out;
    }
    if (segs.size() == 1 && segs[0].empty()) {
      return out;
    }

    size_t lo = 0, hi = segs.size();
    out.head_anchor = !lead_pct;
    out.tail_anchor = !prev_pct;
    auto pop_anchors = [&](auto& head_dst, auto& tail_dst, auto conv) {
      if (out.head_anchor) {
        head_dst = conv(segs[lo++]);
      }
      if (out.tail_anchor) {
        if (lo < hi) {
          tail_dst = conv(segs[--hi]);
        } else {
          out.tail_anchor = false;
        }
      }
    };
    if (!out.has_underscore) {
      pop_anchors(out.head_literal, out.tail_literal, TokensToString);
      out.interior_literals.reserve(hi - lo);
      for (size_t k = lo; k < hi; ++k) {
        out.interior_literals.push_back(TokensToString(segs[k]));
      }
    } else {
      pop_anchors(out.head_wild, out.tail_wild,
                  [](std::vector<Token>& t) { return std::move(t); });
      out.interior_wild.reserve(hi - lo);
      for (size_t k = lo; k < hi; ++k) {
        out.interior_wild.push_back(BuildWildSegment(std::move(segs[k])));
      }
    }
    return out;
  }

  [[nodiscard]] bool Matches(std::string_view value) const {
    const size_t n = value.size();
    if (!fallback_only && !has_underscore) {
      // Lean proof: lean/TinylambOpt/TextMatch/LikeSegmentChain.lean
      // (anchored_chain_iff). Without `_`, bytewise matching is exact on valid
      // UTF-8 (and misses are always exact); `Utf8BoundaryMayBeSwallowed`
      // guards matched `%`-preceded boundaries against malformed UTF-8 leads or
      // continuation-byte needles whose retry cursor diverges.
      if (!has_any_percent) {
        return value == head_literal;
      }
      size_t pos = 0, end = n;
      if (head_anchor) {
        if (end < head_literal.size() || !value.starts_with(head_literal)) {
          return false;
        }
        pos += head_literal.size();
      }
      if (tail_anchor) {
        const size_t tlen = tail_literal.size();
        if (end - pos < tlen ||
            value.substr(end - tlen, tlen) != tail_literal) {
          return false;
        }
        if (Utf8BoundaryMayBeSwallowed(value, end - tlen)) {
          return EscapedLikeMatchUtf8(value, source);
        }
        end -= tlen;
      }
      for (const std::string& seg : interior_literals) {
        if (end - pos < seg.size()) {
          return false;
        }
        const size_t found = value.substr(pos, end - pos).find(seg);
        if (found == std::string_view::npos) {
          return false;
        }
        if (Utf8BoundaryMayBeSwallowed(value, pos + found)) {
          return EscapedLikeMatchUtf8(value, source);
        }
        pos += found + seg.size();
      }
      return true;
    }
    if (fallback_only || !IsAllAscii(value)) {
      // Lean proof: lean/TinylambOpt/TextMatch/LikeUnderscore.lean
      // (raw_like_fast_sound)
      return EscapedLikeMatchUtf8(value, source);
    }
    if (!has_any_percent) {
      return n == head_wild.size() && MatchWildAt(value, head_wild);
    }
    size_t pos = 0, end = n;
    auto match_ends = [&](size_t hlen, auto&& hmatch, size_t tlen,
                          auto&& tmatch) -> bool {
      if (head_anchor) {
        if (end - pos < hlen || !hmatch(value.substr(0, hlen))) {
          return false;
        }
        pos += hlen;
      }
      if (tail_anchor) {
        if (end - pos < tlen || !tmatch(value.substr(end - tlen, tlen))) {
          return false;
        }
        end -= tlen;
      }
      return true;
    };

    if (!match_ends(
            head_wild.size(),
            [&](std::string_view v) { return MatchWildAt(v, head_wild); },
            tail_wild.size(),
            [&](std::string_view v) { return MatchWildAt(v, tail_wild); })) {
      return false;
    }
    for (const WildSegment& seg : interior_wild) {
      const size_t slen = seg.tokens.size();
      if (end - pos < slen) {
        return false;
      }
      bool matched = false;
      if (seg.use_shift_and) {
        // Lean proof: lean/TinylambOpt/TextMatch/LikeShiftAnd.lean
        //   (like_shift_and_sound, shift_and_contains)
        uint64_t state = 0;
        for (size_t i = pos; i < end; ++i) {
          state = ((state << 1U) | uint64_t{1}) &
                  seg.sa_mask[static_cast<unsigned char>(value[i])];
          if ((state & seg.accept_bit) != 0) {
            pos = i + 1;
            matched = true;
            break;
          }
        }
      } else {
        for (size_t s = pos; s + slen <= end; ++s) {
          if (MatchWildAt(value.substr(s, slen), seg.tokens)) {
            pos = s + slen;
            matched = true;
            break;
          }
        }
      }
      if (!matched) {
        return false;
      }
    }
    return true;
  }
};

// Bounded per-thread MRU cache of CompiledLikePattern.
inline bool EscapedLikeMatch(std::string_view value, std::string_view pattern) {
  if (FastLikeDisabledFlag().load(std::memory_order_relaxed)) {
    return EscapedLikeMatchUtf8(value, pattern);
  }
  struct CacheSlot {
    CompiledLikePattern compiled;
    uint64_t stamp{0};
    bool valid{false};
  };
  static thread_local std::array<CacheSlot, 16> cache;
  static thread_local uint64_t clock = 0;

  for (CacheSlot& slot : cache) {
    if (slot.valid && slot.compiled.source == pattern) {
      slot.stamp = ++clock;
      return slot.compiled.Matches(value);
    }
  }
  auto* victim = std::ranges::min_element(cache, {}, [](const CacheSlot& s) {
    return s.valid ? s.stamp : uint64_t{0};
  });
  if (pattern.size() <= 4096) {
    *victim = {.compiled = CompiledLikePattern::Compile(pattern),
               .stamp = ++clock,
               .valid = true};
    return victim->compiled.Matches(value);
  }
  return CompiledLikePattern::Compile(pattern).Matches(value);
}

// Borrowed non-escaping byte LIKE pattern: exact / prefix / suffix / contains.
struct LiteralLikePattern {
  enum class Kind { kExact, kPrefix, kSuffix, kContains };
  Kind kind;
  std::string_view literal;

  static std::optional<LiteralLikePattern> Compile(std::string_view pattern) {
    if (pattern.find('\\') != std::string_view::npos) {
      return std::nullopt;
    }
    const bool leading = pattern.starts_with('%');
    const bool trailing = pattern.ends_with('%');
    const size_t lo = pattern.find_first_not_of('%');
    pattern = lo == std::string_view::npos
                  ? std::string_view{}
                  : pattern.substr(lo, pattern.find_last_not_of('%') - lo + 1);
    if (pattern.find_first_of("%_") != std::string_view::npos) {
      return std::nullopt;
    }
    return LiteralLikePattern{.kind = leading && trailing ? Kind::kContains
                                      : leading           ? Kind::kSuffix
                                      : trailing          ? Kind::kPrefix
                                                          : Kind::kExact,
                              .literal = pattern};
  }
  [[nodiscard]] bool Matches(std::string_view value) const noexcept {
    switch (kind) {
      case Kind::kExact:
        return value == literal;
      case Kind::kPrefix:
        return value.starts_with(literal);
      case Kind::kSuffix:
        return value.ends_with(literal);
      case Kind::kContains:
        return value.find(literal) != std::string_view::npos;
    }
    return false;
  }
};

}  // namespace tinylamb
#endif  // TINYLAMB_COMMON_LITERAL_LIKE_PATTERN_HPP
