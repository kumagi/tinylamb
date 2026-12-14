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

#ifndef TINYLAMB_TABLE_PAX_CHUNK_FSST_LIKE_HPP
#define TINYLAMB_TABLE_PAX_CHUNK_FSST_LIKE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "table/pax_chunk/pax_chunk.hpp"

namespace tinylamb {

// Byte-wise SQL LIKE matcher ('%' = 0+ bytes, '_' = 1 byte, optional escape).
// Used as the reference oracle and fallback for patterns whose DFA exceeds
// FsstLikePattern::kMaxStates.
[[nodiscard]] bool PlainLikeMatch(std::string_view text,
                                  std::string_view pattern,
                                  std::optional<char> escape_char = '\\');

// Compiled byte-level DFA for a SQL LIKE pattern, lifted to FSST symbol
// transitions per row group (Pop, Riedl, Neumann, DaMoN 2026:
// "Compression-Aware LIKE: Matching Patterns in the FSST Domain").
class FsstLikePattern final {
 public:
  static constexpr size_t kMaxTokens = 63;
  static constexpr size_t kMaxStates = 254;

  enum class LikeTokKind : uint8_t {
    kPercent,
    kUnderscore,
    kLiteral,
  };

  struct LikeToken {
    LikeTokKind kind{LikeTokKind::kLiteral};
    uint8_t byte{0};
  };

  explicit FsstLikePattern(std::string_view pattern,
                           std::optional<char> escape_char = '\\');

  [[nodiscard]] bool IsCompiled() const noexcept { return compiled_; }
  [[nodiscard]] bool HasUnderscore() const noexcept { return has_underscore_; }
  [[nodiscard]] std::span<const LikeToken> Tokens() const noexcept {
    return tokens_;
  }
  [[nodiscard]] uint16_t NumStates() const noexcept { return num_states_; }
  [[nodiscard]] uint8_t StartState() const noexcept { return start_state_; }
  [[nodiscard]] uint8_t TerminalThreshold() const noexcept {
    return terminal_threshold_;
  }
  [[nodiscard]] bool IsAccepting(uint8_t state) const noexcept {
    return is_accept_[state] != 0;
  }
  [[nodiscard]] const uint8_t* ByteTrans() const noexcept {
    return byte_trans_.data();
  }
  [[nodiscard]] std::string_view RawPattern() const noexcept {
    return raw_pattern_;
  }
  [[nodiscard]] std::optional<char> EscapeChar() const noexcept {
    return escape_char_;
  }

  // Direct byte-level match using the compiled DFA (falls back to
  // PlainLikeMatch when !IsCompiled()).
  [[nodiscard]] bool MatchPlain(std::string_view text) const;

 private:
  std::string raw_pattern_;
  std::optional<char> escape_char_;
  bool has_underscore_{false};
  std::vector<LikeToken> tokens_;
  bool compiled_{false};
  uint16_t num_states_{0};
  uint8_t start_state_{0};
  uint8_t terminal_threshold_{0};
  std::array<uint8_t, 256> is_accept_{};
  // Flattened [num_states_][256] byte transition table.
  std::vector<uint8_t> byte_trans_;
};

// Region-bound FSST compressed-domain LIKE matcher.
// Lifts the pattern DFA to the region's FSST symbol table once per region so
// each row is matched in a single pass over its compressed code stream without
// decompressing any bytes.
class FsstLikeRegionMatcher final {
 public:
  FsstLikeRegionMatcher() = default;

  // Parses the kFsst region header and precomputes the symbol-domain DFA
  // transition table. Returns false if the region header is malformed.
  [[nodiscard]] bool Bind(const FsstLikePattern& pattern, const char* region,
                          uint32_t row_count, const char* region_end);

  [[nodiscard]] bool IsValid() const noexcept { return valid_; }
  [[nodiscard]] bool UsesCompressedDfa() const noexcept {
    return valid_ && use_compressed_dfa_;
  }
  [[nodiscard]] uint32_t RowCount() const noexcept { return row_count_; }

  // Strict block evaluation for TLCS. Reject malformed codes and offsets
  // even if a terminal DFA state is reached before the end of a row.
  [[nodiscard]] bool MatchMask(std::span<uint8_t> out) const;
  [[nodiscard]] bool MatchRow(uint32_t idx) const;
  [[nodiscard]] uint64_t CountMatches() const;
  [[nodiscard]] PaxSelectionVector MatchSelection() const;

 private:
  const FsstLikePattern* pattern_{nullptr};
  const char* otable_{nullptr};
  const char* stream_{nullptr};
  uint32_t row_count_{0};
  uint32_t stream_len_{0};
  uint16_t nsym_{0};
  bool valid_{false};
  bool use_compressed_dfa_{false};
  std::array<std::string_view, 256> symbols_{};
  // Flattened [num_states][256] symbol transition table for codes 1..nsym.
  std::vector<uint8_t> sym_trans_;
};

// Whole-chunk LIKE filter over a VARCHAR column. Uses FsstLikeRegionMatcher
// for kFsst row groups and falls back to decoding + FsstLikePattern::MatchPlain
// for other varchar encodings.
[[nodiscard]] uint64_t VarcharLikeCount(const PaxChunk& chunk, slot_t col,
                                        std::string_view pattern,
                                        const Schema* sc = nullptr,
                                        std::optional<char> escape_char = '\\');

[[nodiscard]] PaxSelectionVector VarcharLikeSelection(
    const PaxChunk& chunk, slot_t col, std::string_view pattern,
    const Schema* sc = nullptr, std::optional<char> escape_char = '\\');

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_PAX_CHUNK_FSST_LIKE_HPP
