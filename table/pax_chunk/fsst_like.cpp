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

#include "table/pax_chunk/fsst_like.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/string_util.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

namespace {

using LikeTokKind = FsstLikePattern::LikeTokKind;
using LikeToken = FsstLikePattern::LikeToken;

constexpr uint32_t kMinRowsForCompressedDfa = 32;

bool ContainsNonAscii(std::string_view sv) noexcept {
  return std::ranges::any_of(
      sv, [](char c) { return static_cast<uint8_t>(c) >= 0x80U; });
}

std::vector<LikeToken> TokenizeLikePattern(std::string_view pattern,
                                           std::optional<char> escape_char,
                                           bool* has_underscore_out = nullptr) {
  std::vector<LikeToken> tokens;
  tokens.reserve(pattern.size());
  bool has_us = false;
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char ch = pattern[i];
    if (escape_char && ch == *escape_char && i + 1 < pattern.size()) {
      tokens.push_back(
          {LikeTokKind::kLiteral, static_cast<uint8_t>(pattern[++i])});
    } else if (ch == '%') {
      if (tokens.empty() || tokens.back().kind != LikeTokKind::kPercent) {
        tokens.push_back({LikeTokKind::kPercent, 0});
      }
    } else if (ch == '_') {
      has_us = true;
      tokens.push_back({LikeTokKind::kUnderscore, 0});
    } else {
      tokens.push_back({LikeTokKind::kLiteral, static_cast<uint8_t>(ch)});
    }
  }
  if (has_underscore_out != nullptr) {
    *has_underscore_out = has_us;
  }
  return tokens;
}

bool MatchTokensUtf8(std::string_view text,
                     std::span<const LikeToken> tokens) noexcept {
  auto step = [&](size_t i) {
    return i + std::min(Utf8SequenceLength(static_cast<unsigned char>(text[i])),
                        text.size() - i);
  };
  size_t ti = 0, pi = 0, star_pi = std::string_view::npos, star_ti = 0;
  while (ti < text.size()) {
    if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kUnderscore) {
      ti = step(ti);
      ++pi;
    } else if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kLiteral &&
               tokens[pi].byte == static_cast<uint8_t>(text[ti])) {
      ++ti;
      ++pi;
    } else if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kPercent) {
      star_pi = pi++;
      star_ti = ti;
    } else if (star_pi != std::string_view::npos) {
      pi = star_pi + 1;
      ti = (star_ti = step(star_ti));
    } else {
      return false;
    }
  }
  while (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kPercent) {
    ++pi;
  }
  return pi == tokens.size();
}

// Returns -1 on strict corruption, else 0/1 match result.
int EvalFsstRow(const FsstLikePattern& pat, const uint8_t* sym_trans,
                bool use_dfa, bool strict, uint16_t nsym,
                const std::array<std::string_view, 256>& symbols,
                const char* stream, uint32_t begin, uint32_t end,
                std::string* scratch) {
  auto eval_plain = [&](bool check_slice) -> int {
    if (!pax_detail::DecodeFsstStreamSlice(stream, begin, end, nsym, symbols,
                                           SIZE_MAX, check_slice, check_slice,
                                           scratch)) {
      return -1;
    }
    return static_cast<int>(pat.MatchPlain(*scratch));
  };
  if (!use_dfa) {
    return eval_plain(strict);
  }
  uint8_t state = pat.StartState();
  const uint8_t thresh = pat.TerminalThreshold();
  if (!strict && state >= thresh) {
    return static_cast<int>(pat.IsAccepting(state));
  }
  const uint8_t* bt = pat.ByteTrans();
  const bool check_utf8 = pat.HasUnderscore();
  bool saw_non_ascii = false;
  for (uint32_t pos = begin; pos < end;) {
    const auto code = static_cast<uint8_t>(stream[pos++]);
    if (strict && code > nsym) {
      return -1;
    }
    const size_t base = static_cast<size_t>(state) << 8;
    if (code != 0) {
      state = sym_trans[base | code];
    } else {
      if (pos >= end) {
        return strict ? -1 : static_cast<int>(pat.IsAccepting(state));
      }
      const auto lit = static_cast<uint8_t>(stream[pos++]);
      if (check_utf8 && lit >= 0x80U) {
        if (!strict) {
          return eval_plain(false);
        }
        saw_non_ascii = true;
      }
      state = bt[base | lit];
    }
    if (!strict && state >= thresh && !check_utf8) {
      break;
    }
  }
  return saw_non_ascii ? eval_plain(false)
                       : static_cast<int>(pat.IsAccepting(state));
}

}  // namespace

bool PlainLikeMatch(std::string_view text, std::string_view pattern,
                    std::optional<char> escape_char) {
  return MatchTokensUtf8(text, TokenizeLikePattern(pattern, escape_char));
}

FsstLikePattern::FsstLikePattern(std::string_view pattern,
                                 std::optional<char> escape_char)
    : raw_pattern_(pattern),
      escape_char_(escape_char),
      tokens_(TokenizeLikePattern(pattern, escape_char, &has_underscore_)) {
  if (tokens_.size() > kMaxTokens) {
    return;
  }
  uint64_t pct_mask = 0, us_mask = 0;
  std::array<uint64_t, 256> lit_mask{};
  for (size_t i = 0; i < tokens_.size(); ++i) {
    const uint64_t bit = uint64_t{1} << i;
    if (tokens_[i].kind == LikeTokKind::kPercent) {
      pct_mask |= bit;
    } else if (tokens_[i].kind == LikeTokKind::kUnderscore) {
      us_mask |= bit;
    } else {
      lit_mask[tokens_[i].byte] |= bit;
    }
  }
  auto eps = [pct_mask](uint64_t m) noexcept {
    for (uint64_t nxt = 0; (nxt = m | ((m & pct_mask) << 1)) != m;) {
      m = nxt;
    }
    return m;
  };
  const uint64_t start_mask = eps(uint64_t{1});
  std::unordered_map<uint64_t, uint8_t> to_state{{start_mask, 0}};
  std::vector<uint64_t> masks{start_mask};
  std::vector<uint8_t> raw;
  masks.reserve(tokens_.size() + 2);
  raw.reserve((tokens_.size() + 2) * 256);
  for (size_t s = 0; s < masks.size(); ++s) {
    const uint64_t m = masks[s], stay = m & pct_mask, wild = (m & us_mask) << 1;
    const size_t off = s * 256;
    raw.resize(off + 256);
    for (size_t b = 0; b < 256; ++b) {
      const uint64_t nm = eps(stay | wild | ((m & lit_mask[b]) << 1));
      auto [it, inserted] =
          to_state.try_emplace(nm, static_cast<uint8_t>(masks.size()));
      if (inserted) {
        if (masks.size() >= kMaxStates) {
          return;
        }
        masks.push_back(nm);
      }
      raw[off + b] = it->second;
    }
  }
  const size_t nstates = masks.size();
  std::array<uint8_t, 256> remap{};
  uint8_t next_id = 0, sink_id = static_cast<uint8_t>(nstates);
  for (size_t s = 0; s < nstates; ++s) {
    const uint8_t* row = raw.data() + (s * 256);
    const bool is_sink =
        std::all_of(row, row + 256, [s](uint8_t d) { return d == s; });
    remap[s] = is_sink ? --sink_id : next_id++;
  }
  terminal_threshold_ = next_id;
  num_states_ = static_cast<uint16_t>(nstates);
  start_state_ = remap[0];
  is_accept_.fill(0);
  byte_trans_.assign(nstates * 256, 0);
  const uint64_t accept_bit = uint64_t{1} << tokens_.size();
  for (size_t s = 0; s < nstates; ++s) {
    const uint8_t ns = remap[s];
    is_accept_[ns] = static_cast<uint8_t>((masks[s] & accept_bit) != 0);
    const uint8_t* src = raw.data() + (s * 256);
    uint8_t* dst = byte_trans_.data() + (static_cast<size_t>(ns) * 256);
    for (size_t b = 0; b < 256; ++b) {
      dst[b] = remap[src[b]];
    }
  }
  compiled_ = true;
}

bool FsstLikePattern::MatchPlain(std::string_view text) const {
  if (!compiled_ || (has_underscore_ && ContainsNonAscii(text))) {
    return MatchTokensUtf8(text, tokens_);
  }
  uint8_t state = start_state_;
  for (char ch : text) {
    if (state >= terminal_threshold_) {
      break;
    }
    state = byte_trans_[(static_cast<size_t>(state) << 8) |
                        static_cast<uint8_t>(ch)];
  }
  return is_accept_[state] != 0;
}

bool FsstLikeRegionMatcher::Bind(const FsstLikePattern& pattern,
                                 const char* region, uint32_t row_count,
                                 const char* region_end) {
  valid_ = use_compressed_dfa_ = false;
  pattern_ = &pattern;
  row_count_ = row_count;
  otable_ = stream_ = nullptr;
  stream_len_ = nsym_ = 0;
  symbols_.fill({});
  pax_detail::ParsedFsstRegion parsed;
  if (!pax_detail::ParseFsstRegionHeader(region, region_end, row_count, 255,
                                         &parsed)) {
    return false;
  }
  symbols_ = parsed.symbols;
  otable_ = parsed.offsets;
  stream_ = parsed.stream;
  stream_len_ = parsed.stream_len;
  nsym_ = parsed.symbol_count;
  valid_ = true;
  if (!pattern.IsCompiled() || pattern.NumStates() == 0 ||
      row_count < kMinRowsForCompressedDfa ||
      (pattern.HasUnderscore() &&
       std::any_of(symbols_.begin(), symbols_.begin() + nsym_,
                   ContainsNonAscii))) {
    return true;
  }
  const size_t nstates = pattern.NumStates();
  const uint8_t* bt = pattern.ByteTrans();
  sym_trans_.resize(nstates * 256);
  for (size_t s = 0; s < nstates; ++s) {
    uint8_t* row = sym_trans_.data() + (s * 256);
    std::fill(row, row + 256, static_cast<uint8_t>(s));
    for (uint16_t c = 0; c < nsym_; ++c) {
      auto cur = static_cast<uint8_t>(s);
      for (char ch : symbols_[c]) {
        cur = bt[(static_cast<size_t>(cur) << 8) | static_cast<uint8_t>(ch)];
      }
      row[c + 1] = cur;
    }
  }
  use_compressed_dfa_ = true;
  return true;
}

bool FsstLikeRegionMatcher::MatchMask(std::span<uint8_t> out) const {
  if (!valid_ || out.size() != row_count_) {
    return false;
  }
  std::string scratch;
  uint32_t pos = 0;
  for (uint32_t i = 0; i < row_count_; ++i) {
    const char* off = otable_ + (static_cast<size_t>(i) * 4);
    const uint32_t end =
        i + 1 < row_count_ ? pax_detail::ReadBE32(off + 4) : stream_len_;
    if (pax_detail::ReadBE32(off) != pos || end < pos || end > stream_len_) {
      return false;
    }
    const int res =
        EvalFsstRow(*pattern_, sym_trans_.data(), use_compressed_dfa_, true,
                    nsym_, symbols_, stream_, pos, end, &scratch);
    if (res < 0) {
      return false;
    }
    out[i] = static_cast<uint8_t>(res);
    pos = end;
  }
  return true;
}

bool FsstLikeRegionMatcher::MatchRow(uint32_t idx) const {
  if (!valid_ || idx >= row_count_) {
    return false;
  }
  uint32_t begin = 0, end = 0;
  if (!pax_detail::ReadFsstRowSpan(otable_, stream_len_, row_count_, idx,
                                   &begin, &end)) {
    return pattern_->MatchPlain({});
  }
  std::string scratch;
  return EvalFsstRow(*pattern_, sym_trans_.data(), use_compressed_dfa_, false,
                     nsym_, symbols_, stream_, begin, end, &scratch) > 0;
}

uint64_t FsstLikeRegionMatcher::CountMatches() const {
  if (!valid_ || row_count_ == 0) {
    return 0;
  }
  if (use_compressed_dfa_ &&
      pattern_->StartState() >= pattern_->TerminalThreshold()) {
    return pattern_->IsAccepting(pattern_->StartState()) ? row_count_ : 0;
  }
  const bool empty_ok = pattern_->MatchPlain({});
  std::string scratch;
  uint64_t count = 0;
  for (uint32_t i = 0; i < row_count_; ++i) {
    uint32_t begin = 0, end = 0;
    const bool hit =
        pax_detail::ReadFsstRowSpan(otable_, stream_len_, row_count_, i, &begin,
                                    &end)
            ? EvalFsstRow(*pattern_, sym_trans_.data(), use_compressed_dfa_,
                          false, nsym_, symbols_, stream_, begin, end,
                          &scratch) > 0
            : empty_ok;
    count += static_cast<uint64_t>(hit);
  }
  return count;
}

PaxSelectionVector FsstLikeRegionMatcher::MatchSelection() const {
  PaxSelectionVector sv;
  if (!valid_ || row_count_ == 0) {
    return sv;
  }
  sv.bits.assign((static_cast<size_t>(row_count_) + 63U) / 64U, 0ULL);
  const bool const_dfa =
      use_compressed_dfa_ &&
      pattern_->StartState() >= pattern_->TerminalThreshold();
  const bool empty_ok = pattern_->MatchPlain({});
  std::string scratch;
  for (uint32_t i = 0; i < row_count_; ++i) {
    uint32_t begin = 0, end = 0;
    const bool hit =
        const_dfa
            ? pattern_->IsAccepting(pattern_->StartState())
            : (pax_detail::ReadFsstRowSpan(otable_, stream_len_, row_count_, i,
                                           &begin, &end)
                   ? EvalFsstRow(*pattern_, sym_trans_.data(),
                                 use_compressed_dfa_, false, nsym_, symbols_,
                                 stream_, begin, end, &scratch) > 0
                   : empty_ok);
    if (hit) {
      pax_detail::SetLsbBit(sv.bits.data(), i);
      ++sv.count;
    }
  }
  return sv;
}

}  // namespace tinylamb
