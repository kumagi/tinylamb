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

#include "table/onpair16_compression.hpp"

#include <algorithm>
#include <cstring>

namespace tinylamb {

void OnPair16Encoder::CompressedColumn::DecodeOne(size_t idx,
                                                  std::string* out) const {
  const uint32_t begin = offsets[idx];
  const uint32_t end = offsets[idx + 1];
  const size_t n_toks = end - begin;
  // Reserve enough space including 16-byte SIMD copy slack at the tail.
  out->resize((n_toks * kMaxTokenLen) + kMaxTokenLen);
  char* dst = out->data();
  const auto* bytes_tbl = dict_bytes.data();
  const uint8_t* len_tbl = dict_lens.data();
  const uint16_t* toks = tokens.data() + begin;
  for (size_t i = 0; i < n_toks; ++i) {
    const uint16_t tid = toks[i];
    std::memcpy(dst, bytes_tbl[tid].data(), kMaxTokenLen);
    dst += len_tbl[tid];
  }
  out->resize(static_cast<size_t>(dst - out->data()));
}

void OnPair16Encoder::CompressedColumn::DecodeAll(
    std::string* out_buf, std::vector<uint32_t>* out_offsets) const {
  const size_t n_str = NumStrings();
  out_offsets->resize(n_str + 1);
  // Pre-compute exact decoded byte total in a lightweight pass over token lens.
  size_t total_bytes = 0;
  const uint8_t* len_tbl = dict_lens.data();
  for (const uint16_t tid : tokens) {
    total_bytes += len_tbl[tid];
  }
  out_buf->resize(total_bytes + kMaxTokenLen);
  char* base = out_buf->data();
  char* dst = base;
  const auto* bytes_tbl = dict_bytes.data();
  const uint16_t* toks = tokens.data();
  for (size_t s = 0; s < n_str; ++s) {
    (*out_offsets)[s] = static_cast<uint32_t>(dst - base);
    const uint32_t begin = offsets[s];
    const uint32_t end = offsets[s + 1];
    for (uint32_t i = begin; i < end; ++i) {
      const uint16_t tid = toks[i];
      std::memcpy(dst, bytes_tbl[tid].data(), kMaxTokenLen);
      dst += len_tbl[tid];
    }
  }
  (*out_offsets)[n_str] = static_cast<uint32_t>(dst - base);
  out_buf->resize(total_bytes);
}

void OnPair16Encoder::ResetDictionary() {
  dict_bytes_.clear();
  dict_lens_.clear();
  for (auto& m : short_maps_) {
    m.clear();
  }
  long_buckets_.clear();

  dict_bytes_.resize(256);
  dict_lens_.assign(256, 1);
  for (size_t b = 0; b < 256; ++b) {
    dict_bytes_[b].fill('\0');
    dict_bytes_[b][0] = static_cast<char>(b);
  }
}

uint16_t OnPair16Encoder::AddToken(std::string_view tok) {
  const auto tid = static_cast<uint16_t>(dict_bytes_.size());
  std::array<char, kMaxTokenLen> slot{};
  std::memcpy(slot.data(), tok.data(), tok.size());
  dict_bytes_.push_back(slot);
  dict_lens_.push_back(static_cast<uint8_t>(tok.size()));
  IndexToken(tid, tok);
  return tid;
}

void OnPair16Encoder::IndexToken(uint16_t tid, std::string_view tok) {
  const size_t len = tok.size();
  if (len <= 1 || len > kMaxTokenLen) {
    return;
  }
  if (len <= 8) {
    const uint64_t w = LoadUpTo8(tok);
    short_maps_[len].emplace(w, tid);
    return;
  }
  const uint64_t prefix = LoadUpTo8(tok.substr(0, 8));
  const auto suffix = tok.substr(8);
  const uint64_t sword = LoadUpTo8(suffix);
  auto& bucket = long_buckets_[prefix];
  if (bucket.size() >= kMaxBucketSuffixes) {
    return;
  }
  bucket.push_back(LongSuffix{.suffix_word = sword,
                              .suffix_len = static_cast<uint8_t>(suffix.size()),
                              .token_id = tid});
  // Keep longest suffixes first so first match is the longest prefix match.
  std::sort(bucket.begin(), bucket.end(),
            [](const LongSuffix& a, const LongSuffix& b) {
              return a.suffix_len > b.suffix_len;
            });
}

std::pair<uint16_t, uint8_t> OnPair16Encoder::MatchLongest(
    const char* data, size_t rem) const noexcept {
  if (rem > 8 && !long_buckets_.empty()) {
    uint64_t prefix = 0;
    std::memcpy(&prefix, data, 8);
    const auto it = long_buckets_.find(prefix);
    if (it != long_buckets_.end()) {
      const size_t avail_suf = std::min<size_t>(rem - 8, 8);
      const uint64_t rem_word =
          LoadUpTo8(std::string_view(data + 8, avail_suf));
      for (const LongSuffix& entry : it->second) {
        if (entry.suffix_len <= avail_suf) {
          const uint64_t mask =
              entry.suffix_len == 8
                  ? ~uint64_t{0}
                  : ((uint64_t{1} << (entry.suffix_len * 8U)) - 1ULL);
          if ((rem_word & mask) == entry.suffix_word) {
            return {entry.token_id,
                    static_cast<uint8_t>(8 + entry.suffix_len)};
          }
        }
      }
    }
  }

  const size_t max_short = std::min<size_t>(rem, 8);
  if (max_short >= 2) {
    const uint64_t w = LoadUpTo8(std::string_view(data, max_short));
    for (size_t len = max_short; len >= 2; --len) {
      if (short_maps_[len].empty()) {
        continue;
      }
      const uint64_t mask =
          len == 8 ? ~uint64_t{0} : ((uint64_t{1} << (len * 8U)) - 1ULL);
      const auto it = short_maps_[len].find(w & mask);
      if (it != short_maps_[len].end()) {
        return {it->second, static_cast<uint8_t>(len)};
      }
    }
  }

  return {static_cast<uint16_t>(static_cast<uint8_t>(data[0])), 1};
}

OnPair16Encoder::CompressedColumn OnPair16Encoder::Compress(
    const std::vector<std::string_view>& inputs, size_t max_dict_entries,
    uint32_t merge_threshold) {
  ResetDictionary();
  const size_t dict_cap = std::min(max_dict_entries, kMaxDictSize);
  const uint32_t thresh = std::max<uint32_t>(2, merge_threshold);

  // Phase 1: Single-pass incremental adjacent-pair merging on a strided sample
  // (up to ~20% of inputs, capped at 20,000 strings to keep training fast).
  if (!inputs.empty() && dict_cap > 256) {
    const size_t sample_stride =
        std::max<size_t>(1, inputs.size() / std::min<size_t>(inputs.size(), 20000));
    std::unordered_map<uint32_t, uint32_t> pair_counts;
    pair_counts.reserve(32768);
    std::array<char, kMaxTokenLen> merged_buf{};

    for (size_t s = 0; s < inputs.size() && dict_bytes_.size() < dict_cap;
         s += sample_stride) {
      const std::string_view sv = inputs[s];
      size_t pos = 0;
      bool has_prev = false;
      uint16_t prev_tid = 0;
      while (pos < sv.size()) {
        const auto [tid, mlen] =
            MatchLongest(sv.data() + pos, sv.size() - pos);
        if (has_prev) {
          const size_t combined_len =
              static_cast<size_t>(dict_lens_[prev_tid]) +
              static_cast<size_t>(dict_lens_[tid]);
          if (combined_len <= kMaxTokenLen) {
            const uint32_t pkey =
                (static_cast<uint32_t>(prev_tid) << 16U) | tid;
            const uint32_t cnt = ++pair_counts[pkey];
            if (cnt >= thresh && dict_bytes_.size() < dict_cap) {
              const size_t l1 = dict_lens_[prev_tid];
              const size_t l2 = dict_lens_[tid];
              std::memcpy(merged_buf.data(), dict_bytes_[prev_tid].data(), l1);
              std::memcpy(merged_buf.data() + l1, dict_bytes_[tid].data(), l2);
              const std::string_view merged_sv(merged_buf.data(), l1 + l2);
              // Check if already indexed before adding.
              const auto [existing_tid, existing_len] =
                  MatchLongest(merged_sv.data(), merged_sv.size());
              if (existing_len != merged_sv.size()) {
                (void)existing_tid;
                AddToken(merged_sv);
              }
              pair_counts[pkey] = 0;
            }
          }
        }
        prev_tid = tid;
        has_prev = true;
        pos += mlen;
      }
    }
  }

  // Phase 2: Independent per-string Longest Prefix Match encoding.
  CompressedColumn col;
  col.dict_bytes = dict_bytes_;
  col.dict_lens = dict_lens_;
  col.offsets.resize(inputs.size() + 1);
  col.tokens.reserve(inputs.size() * 4);

  for (size_t s = 0; s < inputs.size(); ++s) {
    col.offsets[s] = static_cast<uint32_t>(col.tokens.size());
    const std::string_view sv = inputs[s];
    col.max_decoded_len = std::max(col.max_decoded_len, sv.size());
    size_t pos = 0;
    while (pos < sv.size()) {
      const auto [tid, mlen] = MatchLongest(sv.data() + pos, sv.size() - pos);
      col.tokens.push_back(tid);
      pos += mlen;
    }
  }
  col.offsets[inputs.size()] = static_cast<uint32_t>(col.tokens.size());
  return col;
}

namespace {

constexpr uint32_t kOnPair16WireMagic = 0x3631504FU;  // "OP16"
constexpr size_t kOnPair16WireHeaderBytes = 16U;

inline void AppendU16Le(std::vector<uint8_t>* out, uint16_t v) {
  out->push_back(static_cast<uint8_t>(v & 0xFFU));
  out->push_back(static_cast<uint8_t>((v >> 8U) & 0xFFU));
}

inline void AppendU32Le(std::vector<uint8_t>* out, uint32_t v) {
  out->push_back(static_cast<uint8_t>(v & 0xFFU));
  out->push_back(static_cast<uint8_t>((v >> 8U) & 0xFFU));
  out->push_back(static_cast<uint8_t>((v >> 16U) & 0xFFU));
  out->push_back(static_cast<uint8_t>((v >> 24U) & 0xFFU));
}

inline uint32_t ReadU32LeUnchecked(const uint8_t* p) noexcept {
  return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8U) |
         (static_cast<uint32_t>(p[2]) << 16U) |
         (static_cast<uint32_t>(p[3]) << 24U);
}

inline uint16_t ReadU16LeUnchecked(const uint8_t* p) noexcept {
  return static_cast<uint16_t>(p[0]) |
         static_cast<uint16_t>(static_cast<uint16_t>(p[1]) << 8U);
}

}  // namespace

bool TryEncodeOnPair16VarChar(std::span<const char> bytes,
                              std::span<const uint32_t> ends,
                              const uint8_t* nulls, uint32_t n,
                              std::vector<uint8_t>* out, bool allow_larger) {
  out->clear();
  if (n == 0 || ends.size() != n) {
    return false;
  }
  const size_t raw_total = bytes.size() + (static_cast<size_t>(n) * 4ULL);
  if (!allow_larger && (n < 16 || bytes.size() < 256)) {
    return false;
  }

  std::vector<std::string_view> inputs(n);
  uint32_t prev_end = 0;
  for (uint32_t r = 0; r < n; ++r) {
    const uint32_t cur_end = ends[r];
    if (cur_end < prev_end || cur_end > bytes.size()) {
      return false;
    }
    if (nulls == nullptr || nulls[r] == 0) {
      inputs[r] = std::string_view(bytes.data() + prev_end, cur_end - prev_end);
    }
    prev_end = cur_end;
  }

  OnPair16Encoder encoder;
  const OnPair16Encoder::CompressedColumn col = encoder.Compress(inputs);
  const auto dict_size = static_cast<uint32_t>(col.dict_lens.size());
  const auto total_tokens = static_cast<uint32_t>(col.tokens.size());
  if (dict_size < 256U || dict_size > OnPair16Encoder::kMaxDictSize) {
    return false;
  }

  // Only store dictionary entries >= 256 (0..255 are implicit 1-byte literals).
  const uint32_t extra_dict = dict_size - 256U;
  size_t dict_payload_bytes = 0;
  for (uint32_t i = 256U; i < dict_size; ++i) {
    dict_payload_bytes += col.dict_lens[i];
  }
  const size_t wire_size = kOnPair16WireHeaderBytes + extra_dict +
                           dict_payload_bytes +
                           (static_cast<size_t>(n) * sizeof(uint32_t)) +
                           (static_cast<size_t>(total_tokens) * sizeof(uint16_t));
  if (!allow_larger && wire_size >= raw_total) {
    return false;
  }

  out->reserve(wire_size);
  AppendU32Le(out, kOnPair16WireMagic);
  AppendU32Le(out, n);
  AppendU32Le(out, dict_size);
  AppendU32Le(out, total_tokens);
  for (uint32_t i = 256U; i < dict_size; ++i) {
    out->push_back(col.dict_lens[i]);
  }
  for (uint32_t i = 256U; i < dict_size; ++i) {
    const uint8_t l = col.dict_lens[i];
    const auto* p = reinterpret_cast<const uint8_t*>(col.dict_bytes[i].data());
    out->insert(out->end(), p, p + l);
  }
  for (uint32_t r = 0; r < n; ++r) {
    AppendU32Le(out, col.offsets[r + 1]);
  }
  for (const uint16_t tid : col.tokens) {
    AppendU16Le(out, tid);
  }
  return out->size() == wire_size;
}

bool DecodeOnPair16VarCharBytes(std::span<const uint8_t> encoded,
                                const uint8_t* nulls, uint32_t n,
                                std::vector<uint8_t>* bytes_out,
                                std::vector<uint32_t>* ends_out,
                                bool lengths_only,
                                std::span<const uint32_t> selected_rows) {
  if (encoded.size() < kOnPair16WireHeaderBytes) {
    return false;
  }
  const uint8_t* const base = encoded.data();
  const uint32_t magic = ReadU32LeUnchecked(base);
  const uint32_t wire_n = ReadU32LeUnchecked(base + 4U);
  const uint32_t dict_size = ReadU32LeUnchecked(base + 8U);
  const uint32_t total_tokens = ReadU32LeUnchecked(base + 12U);
  if (magic != kOnPair16WireMagic || wire_n != n || dict_size < 256U ||
      dict_size > OnPair16Encoder::kMaxDictSize) {
    return false;
  }

  const uint32_t extra_dict = dict_size - 256U;
  size_t pos = kOnPair16WireHeaderBytes;
  if (extra_dict > encoded.size() - pos) {
    return false;
  }
  const uint8_t* const extra_lens = base + pos;
  pos += extra_dict;

  thread_local std::vector<std::array<uint8_t, OnPair16Encoder::kMaxTokenLen>>
      dict_bytes;
  thread_local std::vector<uint8_t> dict_lens;
  if (dict_bytes.size() < 256U) {
    dict_bytes.resize(256U);
    dict_lens.assign(256U, 1U);
    for (size_t b = 0; b < 256U; ++b) {
      dict_bytes[b].fill(0U);
      dict_bytes[b][0] = static_cast<uint8_t>(b);
    }
  }
  dict_bytes.resize(dict_size);
  dict_lens.resize(dict_size);

  size_t dict_payload_bytes = 0;
  for (uint32_t i = 0; i < extra_dict; ++i) {
    const uint8_t l = extra_lens[i];
    if (l == 0U || l > OnPair16Encoder::kMaxTokenLen) {
      return false;
    }
    dict_lens[256U + i] = l;
    dict_payload_bytes += l;
  }
  if (dict_payload_bytes > encoded.size() - pos) {
    return false;
  }
  if (!lengths_only) {
    for (uint32_t i = 0; i < extra_dict; ++i) {
      const uint8_t l = extra_lens[i];
      auto& slot = dict_bytes[256U + i];
      slot.fill(0U);
      std::memcpy(slot.data(), base + pos, l);
      pos += l;
    }
  } else {
    pos += dict_payload_bytes;
  }

  const size_t offsets_bytes = static_cast<size_t>(n) * sizeof(uint32_t);
  const size_t tokens_bytes = static_cast<size_t>(total_tokens) * sizeof(uint16_t);
  if (offsets_bytes + tokens_bytes != encoded.size() - pos) {
    return false;
  }
  const uint8_t* const offsets_ptr = base + pos;
  const uint8_t* const tokens_ptr = offsets_ptr + offsets_bytes;

  const auto read_end = [offsets_ptr](uint32_t r) noexcept -> uint32_t {
    return ReadU32LeUnchecked(offsets_ptr + (static_cast<size_t>(r) * 4U));
  };
  const auto read_tok = [tokens_ptr](uint32_t ti) noexcept -> uint16_t {
    return ReadU16LeUnchecked(tokens_ptr + (static_cast<size_t>(ti) * 2U));
  };

  if (lengths_only) {
    bytes_out->clear();
    ends_out->resize(n);
    uint64_t total = 0;
    uint32_t prev_tok = 0;
    for (uint32_t r = 0; r < n; ++r) {
      const uint32_t cur_tok = read_end(r);
      if (cur_tok < prev_tok || cur_tok > total_tokens) {
        return false;
      }
      if (nulls == nullptr || nulls[r] == 0) {
        for (uint32_t ti = prev_tok; ti < cur_tok; ++ti) {
          const uint16_t tid = read_tok(ti);
          if (tid >= dict_size) {
            return false;
          }
          total += dict_lens[tid];
        }
      }
      (*ends_out)[r] = static_cast<uint32_t>(total);
      prev_tok = cur_tok;
    }
    return true;
  }

  if (!selected_rows.empty()) {
    for (size_t si = 0; si < selected_rows.size(); ++si) {
      if (selected_rows[si] >= n ||
          (si > 0 && selected_rows[si] <= selected_rows[si - 1])) {
        return false;
      }
    }
    // First pass: exact decoded byte total for selected rows only (O(selected)).
    uint64_t total_bytes = 0;
    for (const uint32_t row : selected_rows) {
      if (nulls != nullptr && nulls[row] != 0) {
        continue;
      }
      const uint32_t beg = row == 0 ? 0U : read_end(row - 1U);
      const uint32_t end = read_end(row);
      if (end < beg || end > total_tokens) {
        return false;
      }
      for (uint32_t ti = beg; ti < end; ++ti) {
        const uint16_t tid = read_tok(ti);
        if (tid >= dict_size) {
          return false;
        }
        total_bytes += dict_lens[tid];
      }
    }
    bytes_out->resize(static_cast<size_t>(total_bytes) +
                      OnPair16Encoder::kMaxTokenLen);
    ends_out->resize(n);
    uint8_t* const out_base = bytes_out->data();
    uint32_t packed = 0;
    uint32_t next_row = 0;
    for (const uint32_t row : selected_rows) {
      std::fill_n(ends_out->begin() + next_row, row - next_row, packed);
      if (nulls == nullptr || nulls[row] == 0) {
        const uint32_t beg = row == 0 ? 0U : read_end(row - 1U);
        const uint32_t end = read_end(row);
        for (uint32_t ti = beg; ti < end; ++ti) {
          const uint16_t tid = read_tok(ti);
          std::memcpy(out_base + packed, dict_bytes[tid].data(),
                      OnPair16Encoder::kMaxTokenLen);
          packed += dict_lens[tid];
        }
      }
      (*ends_out)[row] = packed;
      next_row = row + 1U;
    }
    std::fill(ends_out->begin() + next_row, ends_out->end(), packed);
    bytes_out->resize(packed);
    return true;
  }

  // Full column decode with branchless 16-byte SIMD copy.
  uint64_t total_bytes = 0;
  uint32_t prev_tok = 0;
  for (uint32_t r = 0; r < n; ++r) {
    const uint32_t cur_tok = read_end(r);
    if (cur_tok < prev_tok || cur_tok > total_tokens) {
      return false;
    }
    if (nulls == nullptr || nulls[r] == 0) {
      for (uint32_t ti = prev_tok; ti < cur_tok; ++ti) {
        const uint16_t tid = read_tok(ti);
        if (tid >= dict_size) {
          return false;
        }
        total_bytes += dict_lens[tid];
      }
    }
    prev_tok = cur_tok;
  }

  bytes_out->resize(static_cast<size_t>(total_bytes) +
                    OnPair16Encoder::kMaxTokenLen);
  ends_out->resize(n);
  uint8_t* const out_base = bytes_out->data();
  uint32_t written = 0;
  prev_tok = 0;
  for (uint32_t r = 0; r < n; ++r) {
    const uint32_t cur_tok = read_end(r);
    if (nulls == nullptr || nulls[r] == 0) {
      for (uint32_t ti = prev_tok; ti < cur_tok; ++ti) {
        const uint16_t tid = read_tok(ti);
        std::memcpy(out_base + written, dict_bytes[tid].data(),
                    OnPair16Encoder::kMaxTokenLen);
        written += dict_lens[tid];
      }
    }
    (*ends_out)[r] = written;
    prev_tok = cur_tok;
  }
  bytes_out->resize(written);
  return true;
}

}  // namespace tinylamb
