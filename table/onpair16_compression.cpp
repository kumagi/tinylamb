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
    const uint64_t w = LoadUpTo8(tok.data(), len);
    short_maps_[len].emplace(w, tid);
    return;
  }
  const uint64_t prefix = LoadUpTo8(tok.data(), 8);
  const size_t slen = len - 8;
  const uint64_t sword = LoadUpTo8(tok.data() + 8, slen);
  auto& bucket = long_buckets_[prefix];
  if (bucket.size() >= kMaxBucketSuffixes) {
    return;
  }
  bucket.push_back(LongSuffix{sword, static_cast<uint8_t>(slen), tid});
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
      const uint64_t rem_word = LoadUpTo8(data + 8, avail_suf);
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
    const uint64_t w = LoadUpTo8(data, max_short);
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

}  // namespace tinylamb
