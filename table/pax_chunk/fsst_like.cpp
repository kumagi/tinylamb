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
  for (unsigned char c : sv) {
    if (c >= 0x80U) {
      return true;
    }
  }
  return false;
}

std::vector<LikeToken> TokenizeLikePattern(std::string_view pattern,
                                           std::optional<char> escape_char,
                                           bool* has_underscore_out = nullptr) {
  std::vector<LikeToken> tokens;
  tokens.reserve(pattern.size());
  bool has_underscore = false;
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char ch = pattern[i];
    if (escape_char.has_value() && ch == *escape_char &&
        i + 1 < pattern.size()) {
      ++i;
      tokens.push_back(
          {LikeTokKind::kLiteral, static_cast<uint8_t>(pattern[i])});
      continue;
    }
    if (ch == '%') {
      if (tokens.empty() || tokens.back().kind != LikeTokKind::kPercent) {
        tokens.push_back({LikeTokKind::kPercent, 0});
      }
    } else if (ch == '_') {
      has_underscore = true;
      tokens.push_back({LikeTokKind::kUnderscore, 0});
    } else {
      tokens.push_back({LikeTokKind::kLiteral, static_cast<uint8_t>(ch)});
    }
  }
  if (has_underscore_out != nullptr) {
    *has_underscore_out = has_underscore;
  }
  return tokens;
}

bool MatchTokensUtf8(std::string_view text,
                     std::span<const LikeToken> tokens) noexcept {
  size_t ti = 0;
  size_t pi = 0;
  size_t star_pi = std::string_view::npos;
  size_t star_ti = 0;

  while (ti < text.size()) {
    if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kUnderscore) {
      ti += std::min(Utf8SequenceLength(static_cast<unsigned char>(text[ti])),
                     text.size() - ti);
      ++pi;
    } else if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kLiteral &&
               tokens[pi].byte == static_cast<uint8_t>(text[ti])) {
      ++ti;
      ++pi;
    } else if (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kPercent) {
      star_pi = pi;
      star_ti = ti;
      ++pi;
    } else if (star_pi != std::string_view::npos) {
      pi = star_pi + 1;
      star_ti += std::min(
          Utf8SequenceLength(static_cast<unsigned char>(text[star_ti])),
          text.size() - star_ti);
      ti = star_ti;
    } else {
      return false;
    }
  }
  while (pi < tokens.size() && tokens[pi].kind == LikeTokKind::kPercent) {
    ++pi;
  }
  return pi == tokens.size();
}

}  // namespace

bool PlainLikeMatch(std::string_view text, std::string_view pattern,
                    std::optional<char> escape_char) {
  const std::vector<LikeToken> tokens =
      TokenizeLikePattern(pattern, escape_char);
  return MatchTokensUtf8(text, tokens);
}

FsstLikePattern::FsstLikePattern(std::string_view pattern,
                                 std::optional<char> escape_char)
    : raw_pattern_(pattern),
      escape_char_(escape_char),
      has_underscore_(false),
      tokens_(TokenizeLikePattern(pattern, escape_char, &has_underscore_)) {
  if (tokens_.size() > kMaxTokens) {
    return;
  }

  uint64_t percent_mask = 0;
  uint64_t underscore_mask = 0;
  std::array<uint64_t, 256> lit_mask{};
  for (size_t i = 0; i < tokens_.size(); ++i) {
    const uint64_t bit = uint64_t{1} << i;
    if (tokens_[i].kind == LikeTokKind::kPercent) {
      percent_mask |= bit;
    } else if (tokens_[i].kind == LikeTokKind::kUnderscore) {
      underscore_mask |= bit;
    } else {
      lit_mask[tokens_[i].byte] |= bit;
    }
  }
  const uint64_t accept_bit = uint64_t{1} << tokens_.size();

  auto eps_closure = [percent_mask](uint64_t mask) noexcept -> uint64_t {
    for (;;) {
      const uint64_t next = mask | ((mask & percent_mask) << 1);
      if (next == mask) {
        return mask;
      }
      mask = next;
    }
  };

  std::unordered_map<uint64_t, uint8_t> mask_to_state;
  std::vector<uint64_t> state_masks;
  std::vector<uint8_t> raw_trans;
  state_masks.reserve(tokens_.size() + 2);
  raw_trans.reserve((tokens_.size() + 2) * 256);

  const uint64_t start_mask = eps_closure(uint64_t{1});
  mask_to_state.emplace(start_mask, uint8_t{0});
  state_masks.push_back(start_mask);

  for (size_t s = 0; s < state_masks.size(); ++s) {
    const uint64_t mask = state_masks[s];
    const size_t row_off = s * 256;
    raw_trans.resize(row_off + 256);
    const uint64_t stay = mask & percent_mask;
    const uint64_t wild_step = (mask & underscore_mask) << 1;

    for (size_t b = 0; b < 256; ++b) {
      const uint64_t next_mask =
          eps_closure(stay | wild_step | ((mask & lit_mask[b]) << 1));
      auto it = mask_to_state.find(next_mask);
      if (it == mask_to_state.end()) {
        if (state_masks.size() >= kMaxStates) {
          return;  // Fallback to PlainLikeMatch for huge DFAs.
        }
        const auto next_id = static_cast<uint8_t>(state_masks.size());
        mask_to_state.emplace(next_mask, next_id);
        state_masks.push_back(next_mask);
        raw_trans[row_off + b] = next_id;
      } else {
        raw_trans[row_off + b] = it->second;
      }
    }
  }

  // Partition states into non-sink [0..terminal_threshold) and sink states
  // [terminal_threshold..num_states) so the inner loop can short-circuit both
  // accept-sinks and dead-sinks with a single comparison.
  const size_t nstates = state_masks.size();
  std::vector<uint8_t> non_sink;
  std::vector<uint8_t> sink;
  non_sink.reserve(nstates);
  sink.reserve(2);
  for (size_t s = 0; s < nstates; ++s) {
    bool is_sink = true;
    const uint8_t* row = raw_trans.data() + (s * 256);
    for (size_t b = 0; b < 256; ++b) {
      if (row[b] != s) {
        is_sink = false;
        break;
      }
    }
    if (is_sink) {
      sink.push_back(static_cast<uint8_t>(s));
    } else {
      non_sink.push_back(static_cast<uint8_t>(s));
    }
  }

  std::array<uint8_t, 256> remap{};
  uint8_t next_id = 0;
  for (uint8_t old_s : non_sink) {
    remap[old_s] = next_id++;
  }
  terminal_threshold_ = next_id;
  for (uint8_t old_s : sink) {
    remap[old_s] = next_id++;
  }

  num_states_ = static_cast<uint16_t>(nstates);
  start_state_ = remap[0];
  is_accept_.fill(0);
  byte_trans_.assign(nstates * 256, 0);

  for (size_t old_s = 0; old_s < nstates; ++old_s) {
    const uint8_t new_s = remap[old_s];
    if ((state_masks[old_s] & accept_bit) != 0) {
      is_accept_[new_s] = 1;
    }
    const uint8_t* src_row = raw_trans.data() + (old_s * 256);
    uint8_t* dst_row = byte_trans_.data() + (static_cast<size_t>(new_s) * 256);
    for (size_t b = 0; b < 256; ++b) {
      dst_row[b] = remap[src_row[b]];
    }
  }

  compiled_ = true;
}

bool FsstLikePattern::MatchPlain(std::string_view text) const {
  if (!compiled_ || (has_underscore_ && ContainsNonAscii(text))) {
    return MatchTokensUtf8(text, tokens_);
  }
  uint8_t state = start_state_;
  const uint8_t thresh = terminal_threshold_;
  const uint8_t* trans = byte_trans_.data();
  if (state >= thresh) {
    return is_accept_[state] != 0;
  }
  for (char ch : text) {
    state = trans[(static_cast<size_t>(state) << 8) | static_cast<uint8_t>(ch)];
    if (state >= thresh) {
      break;
    }
  }
  return is_accept_[state] != 0;
}

bool FsstLikeRegionMatcher::Bind(const FsstLikePattern& pattern,
                                 const char* region, uint32_t row_count,
                                 const char* region_end) {
  valid_ = false;
  use_compressed_dfa_ = false;
  pattern_ = &pattern;
  row_count_ = row_count;
  otable_ = nullptr;
  stream_ = nullptr;
  stream_len_ = 0;
  nsym_ = 0;
  symbols_.fill(std::string_view{});

  if (region == nullptr || region_end == nullptr || region_end < region) {
    return false;
  }
  const auto region_len = static_cast<size_t>(region_end - region);
  if (region_len < 6) {
    return false;
  }
  const uint16_t nsym = pax_detail::ReadBE16(region);
  const uint32_t tsl = pax_detail::ReadBE32(region + 2);
  if (nsym > 255) {
    return false;
  }
  size_t pos = 6;
  for (uint16_t c = 0; c < nsym; ++c) {
    if (pos >= region_len) {
      return false;
    }
    const auto slen = static_cast<uint8_t>(region[pos++]);
    if (slen > region_len - pos) {
      return false;
    }
    symbols_[c] = std::string_view(region + pos, slen);
    pos += slen;
  }
  const size_t table_bytes = static_cast<size_t>(row_count) * 4;
  if (table_bytes > region_len - pos) {
    return false;
  }
  otable_ = region + pos;
  pos += table_bytes;
  if (tsl > region_len - pos) {
    return false;
  }
  stream_ = region + pos;
  stream_len_ = tsl;
  nsym_ = nsym;
  valid_ = true;

  if (!pattern.IsCompiled() || pattern.NumStates() == 0 ||
      row_count < kMinRowsForCompressedDfa) {
    return true;
  }
  if (pattern.HasUnderscore()) {
    for (uint16_t c = 0; c < nsym; ++c) {
      if (ContainsNonAscii(symbols_[c])) {
        return true;
      }
    }
  }

  const size_t nstates = pattern.NumStates();
  const uint8_t* byte_trans = pattern.ByteTrans();
  sym_trans_.resize(nstates * 256);

  for (size_t s = 0; s < nstates; ++s) {
    uint8_t* row = sym_trans_.data() + (s * 256);
    // Default out-of-range codes (> nsym) to identity, matching
    // VarcharRegionAtFsstFallback which skips codes > nsym.
    std::fill(row, row + 256, static_cast<uint8_t>(s));
    for (uint16_t c = 0; c < nsym; ++c) {
      auto cur = static_cast<uint8_t>(s);
      for (char ch : symbols_[c]) {
        cur = byte_trans[(static_cast<size_t>(cur) << 8) |
                         static_cast<uint8_t>(ch)];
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
  if (!use_compressed_dfa_) {
    std::string decoded;
    uint32_t pos = 0;
    for (uint32_t i = 0; i < row_count_; ++i) {
      const char* offset = otable_ + (static_cast<size_t>(i) * 4);
      if (pax_detail::ReadBE32(offset) != pos) {
        return false;
      }
      const uint32_t end =
          i + 1 < row_count_ ? pax_detail::ReadBE32(offset + 4) : stream_len_;
      if (end < pos || end > stream_len_) {
        return false;
      }
      decoded.clear();
      while (pos < end) {
        const auto code = static_cast<uint8_t>(stream_[pos++]);
        if (code == 0) {
          if (pos == end) {
            return false;
          }
          decoded.push_back(stream_[pos++]);
        } else if (code <= nsym_) {
          const std::string_view sym = symbols_[code - 1];
          decoded.append(sym.data(), sym.size());
        } else {
          return false;
        }
      }
      out[i] = static_cast<uint8_t>(pattern_->MatchPlain(decoded));
    }
    return true;
  }
  const bool check_utf8 = pattern_->HasUnderscore();
  std::string utf8_fallback;
  uint32_t pos = 0;
  for (uint32_t i = 0; i < row_count_; ++i) {
    const char* offset = otable_ + (static_cast<size_t>(i) * 4);
    if (pax_detail::ReadBE32(offset) != pos) {
      return false;
    }
    const uint32_t end =
        i + 1 < row_count_ ? pax_detail::ReadBE32(offset + 4) : stream_len_;
    if (end < pos || end > stream_len_) {
      return false;
    }
    const uint32_t row_begin = pos;
    uint8_t state = pattern_->StartState();
    bool saw_non_ascii_escape = false;
    while (pos < end) {
      const auto code = static_cast<uint8_t>(stream_[pos++]);
      if (code > nsym_) {
        return false;
      }
      const size_t base = static_cast<size_t>(state) << 8;
      if (code != 0) {
        state = sym_trans_[base | code];
      } else {
        if (pos == end) {
          return false;
        }
        const auto lit = static_cast<uint8_t>(stream_[pos++]);
        if (check_utf8 && lit >= 0x80U) {
          saw_non_ascii_escape = true;
        }
        state = pattern_->ByteTrans()[base | lit];
      }
    }
    if (saw_non_ascii_escape) {
      utf8_fallback.clear();
      for (uint32_t p = row_begin; p < end;) {
        const auto c = static_cast<uint8_t>(stream_[p++]);
        if (c == 0) {
          utf8_fallback.push_back(stream_[p++]);
        } else {
          const std::string_view sym = symbols_[c - 1];
          utf8_fallback.append(sym.data(), sym.size());
        }
      }
      out[i] = static_cast<uint8_t>(pattern_->MatchPlain(utf8_fallback));
    } else {
      out[i] = static_cast<uint8_t>(pattern_->IsAccepting(state));
    }
  }
  return true;
}

bool FsstLikeRegionMatcher::MatchRow(uint32_t idx) const {
  if (!valid_ || idx >= row_count_) {
    return false;
  }
  const uint32_t code_off =
      pax_detail::ReadBE32(otable_ + (static_cast<size_t>(idx) * 4));
  const uint32_t next_off =
      (idx + 1 < row_count_)
          ? pax_detail::ReadBE32(otable_ + (static_cast<size_t>(idx + 1) * 4))
          : stream_len_;
  if (code_off > next_off || next_off > stream_len_) {
    return pattern_->MatchPlain(std::string_view{});
  }

  if (!use_compressed_dfa_) {
    std::string decoded;
    const auto* cp = reinterpret_cast<const uint8_t*>(stream_ + code_off);
    const auto* end = reinterpret_cast<const uint8_t*>(stream_ + next_off);
    while (cp < end) {
      const uint8_t code = *cp++;
      if (code == 0) {
        if (cp >= end) {
          break;
        }
        decoded.push_back(static_cast<char>(*cp++));
      } else if (code <= nsym_) {
        decoded.append(symbols_[code - 1].data(), symbols_[code - 1].size());
      }
    }
    return pattern_->MatchPlain(decoded);
  }

  uint8_t state = pattern_->StartState();
  const uint8_t thresh = pattern_->TerminalThreshold();
  if (state >= thresh) {
    return pattern_->IsAccepting(state);
  }
  const uint8_t* sym_trans = sym_trans_.data();
  const uint8_t* byte_trans = pattern_->ByteTrans();
  const auto* cp = reinterpret_cast<const uint8_t*>(stream_ + code_off);
  const auto* end = reinterpret_cast<const uint8_t*>(stream_ + next_off);
  const bool check_utf8 = pattern_->HasUnderscore();
  while (cp < end) {
    const uint8_t code = *cp++;
    if (code != 0) {
      state = sym_trans[(static_cast<size_t>(state) << 8) | code];
    } else {
      if (cp >= end) {
        break;
      }
      const uint8_t lit = *cp++;
      if (check_utf8 && lit >= 0x80U) {
        std::string decoded;
        const auto* dp = reinterpret_cast<const uint8_t*>(stream_ + code_off);
        while (dp < end) {
          const uint8_t dc = *dp++;
          if (dc == 0) {
            if (dp >= end) {
              break;
            }
            decoded.push_back(static_cast<char>(*dp++));
          } else if (dc <= nsym_) {
            decoded.append(symbols_[dc - 1].data(), symbols_[dc - 1].size());
          }
        }
        return pattern_->MatchPlain(decoded);
      }
      state = byte_trans[(static_cast<size_t>(state) << 8) | lit];
    }
    if (state >= thresh && !check_utf8) {
      break;
    }
  }
  return pattern_->IsAccepting(state);
}

uint64_t FsstLikeRegionMatcher::CountMatches() const {
  if (!valid_ || row_count_ == 0) {
    return 0;
  }
  if (use_compressed_dfa_ &&
      pattern_->StartState() >= pattern_->TerminalThreshold()) {
    return pattern_->IsAccepting(pattern_->StartState()) ? row_count_ : 0;
  }
  if (!use_compressed_dfa_) {
    uint64_t count = 0;
    for (uint32_t i = 0; i < row_count_; ++i) {
      if (MatchRow(i)) {
        ++count;
      }
    }
    return count;
  }

  const uint8_t start_state = pattern_->StartState();
  const uint8_t thresh = pattern_->TerminalThreshold();
  const uint8_t* sym_trans = sym_trans_.data();
  const uint8_t* byte_trans = pattern_->ByteTrans();
  const bool empty_accepts = pattern_->IsAccepting(start_state);

  uint64_t count = 0;
  uint32_t code_off = pax_detail::ReadBE32(otable_);
  const bool check_utf8 = pattern_->HasUnderscore();
  std::string utf8_fallback;
  for (uint32_t i = 0; i < row_count_; ++i) {
    const uint32_t next_off =
        (i + 1 < row_count_)
            ? pax_detail::ReadBE32(otable_ + (static_cast<size_t>(i + 1) * 4))
            : stream_len_;
    if (code_off > next_off || next_off > stream_len_) {
      if (empty_accepts) {
        ++count;
      }
      code_off = next_off;
      continue;
    }
    uint8_t state = start_state;
    const auto* cp = reinterpret_cast<const uint8_t*>(stream_ + code_off);
    const auto* end = reinterpret_cast<const uint8_t*>(stream_ + next_off);
    bool fell_back = false;
    while (cp < end) {
      const uint8_t code = *cp++;
      if (code != 0) {
        state = sym_trans[(static_cast<size_t>(state) << 8) | code];
      } else {
        if (cp >= end) {
          break;
        }
        const uint8_t lit = *cp++;
        if (check_utf8 && lit >= 0x80U) {
          utf8_fallback.clear();
          const auto* dp = reinterpret_cast<const uint8_t*>(stream_ + code_off);
          while (dp < end) {
            const uint8_t dc = *dp++;
            if (dc == 0) {
              if (dp >= end) {
                break;
              }
              utf8_fallback.push_back(static_cast<char>(*dp++));
            } else if (dc <= nsym_) {
              utf8_fallback.append(symbols_[dc - 1].data(),
                                   symbols_[dc - 1].size());
            }
          }
          if (pattern_->MatchPlain(utf8_fallback)) {
            ++count;
          }
          fell_back = true;
          break;
        }
        state = byte_trans[(static_cast<size_t>(state) << 8) | lit];
      }
      if (state >= thresh && !check_utf8) {
        break;
      }
    }
    if (!fell_back && pattern_->IsAccepting(state)) {
      ++count;
    }
    code_off = next_off;
  }
  return count;
}

PaxSelectionVector FsstLikeRegionMatcher::MatchSelection() const {
  PaxSelectionVector sv;
  if (!valid_ || row_count_ == 0) {
    return sv;
  }
  sv.bits.assign((static_cast<size_t>(row_count_) + 63U) / 64U, 0ULL);
  if (use_compressed_dfa_ &&
      pattern_->StartState() >= pattern_->TerminalThreshold()) {
    if (pattern_->IsAccepting(pattern_->StartState())) {
      for (uint32_t i = 0; i < row_count_; ++i) {
        sv.bits[i >> 6] |= uint64_t{1} << (i & 63U);
      }
      sv.count = row_count_;
    }
    return sv;
  }
  for (uint32_t i = 0; i < row_count_; ++i) {
    if (MatchRow(i)) {
      sv.bits[i >> 6] |= uint64_t{1} << (i & 63U);
      ++sv.count;
    }
  }
  return sv;
}

uint64_t VarcharLikeCount(const PaxChunk& chunk, slot_t col,
                          std::string_view pattern, const Schema* sc,
                          std::optional<char> escape_char) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (col >= f.column_count) {
    return 0;
  }
  if (sc != nullptr) {
    if (col >= sc->ColumnCount() ||
        sc->GetColumn(col).Type() != ValueType::kVarChar) {
      return 0;
    }
  }
  const FsstLikePattern compiled(pattern, escape_char);
  FsstLikeRegionMatcher matcher;
  uint64_t total = 0;
  const uint32_t ng = std::min<uint32_t>(
      f.row_group_count, static_cast<uint32_t>(f.row_counts.size()));
  for (uint32_t g = 0; g < ng; ++g) {
    const uint32_t rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const size_t off_idx =
        (static_cast<size_t>(g) * static_cast<size_t>(f.column_count)) + col;
    const auto scheme =
        (off_idx < f.encodings.size())
            ? static_cast<PaxChunk::Scheme>(f.encodings[off_idx])
            : PaxChunk::Scheme::kPlain;
    if (scheme == PaxChunk::Scheme::kFsst) {
      const char* r = pax_detail::RegionStartAt(f, g, col, chunk.Data(), 0);
      const char* rend = pax_detail::RegionEndAt(f, g, col, chunk.Data());
      if (r != nullptr && rend != nullptr &&
          matcher.Bind(compiled, r, rc, rend)) {
        total += matcher.CountMatches();
        continue;
      }
    }
    for (uint32_t i = 0; i < rc; ++i) {
      const Value v = chunk.ReadVarcharCellRg(col, g, i);
      const std::string_view sv =
          v.IsNull() ? std::string_view{} : v.value.varchar_value;
      if (compiled.MatchPlain(sv)) {
        ++total;
      }
    }
  }
  return total;
}

PaxSelectionVector VarcharLikeSelection(const PaxChunk& chunk, slot_t col,
                                        std::string_view pattern,
                                        const Schema* sc,
                                        std::optional<char> escape_char) {
  PaxSelectionVector out;
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (col >= f.column_count) {
    return out;
  }
  if (sc != nullptr) {
    if (col >= sc->ColumnCount() ||
        sc->GetColumn(col).Type() != ValueType::kVarChar) {
      return out;
    }
  }
  const size_t total_rows = chunk.TotalRowCount();
  if (total_rows == 0) {
    return out;
  }
  out.bits.assign((total_rows + 63U) / 64U, 0ULL);

  const FsstLikePattern compiled(pattern, escape_char);
  FsstLikeRegionMatcher matcher;
  const uint32_t ng = std::min<uint32_t>(
      f.row_group_count, static_cast<uint32_t>(f.row_counts.size()));
  size_t row_base = 0;
  for (uint32_t g = 0; g < ng; ++g) {
    const uint32_t rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const size_t off_idx =
        (static_cast<size_t>(g) * static_cast<size_t>(f.column_count)) + col;
    const auto scheme =
        (off_idx < f.encodings.size())
            ? static_cast<PaxChunk::Scheme>(f.encodings[off_idx])
            : PaxChunk::Scheme::kPlain;
    bool handled = false;
    if (scheme == PaxChunk::Scheme::kFsst) {
      const char* r = pax_detail::RegionStartAt(f, g, col, chunk.Data(), 0);
      const char* rend = pax_detail::RegionEndAt(f, g, col, chunk.Data());
      if (r != nullptr && rend != nullptr &&
          matcher.Bind(compiled, r, rc, rend)) {
        for (uint32_t i = 0; i < rc; ++i) {
          if (matcher.MatchRow(i)) {
            const size_t global_row = row_base + i;
            out.bits[global_row >> 6] |= uint64_t{1} << (global_row & 63U);
            ++out.count;
          }
        }
        handled = true;
      }
    }
    if (!handled) {
      for (uint32_t i = 0; i < rc; ++i) {
        const Value v = chunk.ReadVarcharCellRg(col, g, i);
        const std::string_view sv =
            v.IsNull() ? std::string_view{} : v.value.varchar_value;
        if (compiled.MatchPlain(sv)) {
          const size_t global_row = row_base + i;
          out.bits[global_row >> 6] |= uint64_t{1} << (global_row & 63U);
          ++out.count;
        }
      }
    }
    row_base += rc;
  }
  return out;
}

}  // namespace tinylamb
