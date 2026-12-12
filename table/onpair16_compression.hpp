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

#ifndef TINYLAMB_TABLE_ONPAIR16_COMPRESSION_HPP
#define TINYLAMB_TABLE_ONPAIR16_COMPRESSION_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace tinylamb {

// OnPair16: Short Strings Compression for Fast Random Access (2025).
//
// Dictionary-based string compression with up to 65,536 fixed 2-byte token IDs
// where every token has length <= 16 bytes:
// - Single-pass incremental adjacent-pair merging during training (no global
//   BPE inverted index needed).
// - Two-tier Longest Prefix Matching (LPM):
//   * Short tokens (2..8 bytes): packed into uint64_t in a flat hash table.
//   * Long tokens (9..16 bytes): grouped by 8-byte prefix with inline suffix
//     buckets sorted longest-first.
// - Branchless 16-byte SIMD-friendly decode: each token is stored in a padded
//   16-byte slot so decoding copies 16 bytes in a single unaligned load/store
//   and advances the output pointer by the token's true length.
// - Independent per-string encoding enables O(length) random access without
//   block-level decompression.
class OnPair16Encoder {
 public:
  static constexpr size_t kMaxTokenLen = 16;
  static constexpr size_t kMaxDictSize = 65536;
  static constexpr size_t kMaxBucketSuffixes = 64;

  struct CompressedColumn {
    // Fixed 16-byte padded token table for branchless 16-byte copy decode.
    std::vector<std::array<char, kMaxTokenLen>> dict_bytes;
    std::vector<uint8_t> dict_lens;
    // Per-string token stream offsets: string i occupies
    // tokens[offsets[i] .. offsets[i + 1]).
    std::vector<uint32_t> offsets;
    std::vector<uint16_t> tokens;
    size_t max_decoded_len{0};

    [[nodiscard]] size_t NumStrings() const noexcept {
      return offsets.empty() ? 0 : offsets.size() - 1;
    }

    // Total serialized footprint in bytes (dictionary + offsets + tokens).
    [[nodiscard]] size_t CompressedBytes() const noexcept {
      size_t dict_payload = 0;
      for (uint8_t l : dict_lens) {
        dict_payload += l;
      }
      return dict_payload + dict_lens.size() +
             (offsets.size() * sizeof(uint32_t)) +
             (tokens.size() * sizeof(uint16_t));
    }

    // Random-access point decode of string `idx` into `*out`.
    void DecodeOne(size_t idx, std::string* out) const;

    // Fast full-column decode into a contiguous buffer + end offsets.
    void DecodeAll(std::string* out_buf,
                   std::vector<uint32_t>* out_offsets) const;
  };

  OnPair16Encoder() = default;

  // Trains the dictionary in a single incremental pass over `samples` and
  // compresses all strings in `inputs` independently.
  CompressedColumn Compress(const std::vector<std::string_view>& inputs,
                            size_t max_dict_entries = 16384,
                            uint32_t merge_threshold = 4);

 private:
  struct LongSuffix {
    uint64_t suffix_word{0};
    uint8_t suffix_len{0};
    uint16_t token_id{0};
  };

  void ResetDictionary();
  uint16_t AddToken(std::string_view tok);
  void IndexToken(uint16_t tid, std::string_view tok);
  std::pair<uint16_t, uint8_t> MatchLongest(const char* data,
                                            size_t rem) const noexcept;

  static inline uint64_t LoadUpTo8(const char* p, size_t len) noexcept {
    uint64_t w = 0;
    for (size_t i = 0; i < len; ++i) {
      w |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (i * 8U);
    }
    return w;
  }

  static inline uint64_t PackShortKey(uint64_t word, size_t len) noexcept {
    // Mix length (2..8) into hash key to distinguish zero-byte suffixes.
    return word ^ (static_cast<uint64_t>(len) * 0x9e3779b97f4a7c15ULL);
  }

  std::vector<std::array<char, kMaxTokenLen>> dict_bytes_;
  std::vector<uint8_t> dict_lens_;
  // Short tokens (len 2..8): key = (word, len) -> token_id.
  // Indexed by length [2..8] to avoid collisions between different lengths.
  std::array<std::unordered_map<uint64_t, uint16_t>, 9> short_maps_;
  // Long tokens (len 9..16): 8-byte prefix -> list of suffixes (longest first).
  std::unordered_map<uint64_t, std::vector<LongSuffix>> long_buckets_;
};

// TLCS wire-format helpers for TlcsColumnEncoding::kOnPair16.
// Encodes a VARCHAR block into a self-contained binary frame (returns true only
// if smaller than raw `bytes + 4*n` unless `allow_larger` is true).
bool TryEncodeOnPair16VarChar(std::span<const char> bytes,
                              std::span<const uint32_t> ends,
                              const uint8_t* nulls, uint32_t n,
                              std::vector<uint8_t>* out,
                              bool allow_larger = false);

// Decodes an OnPair16 TLCS VARCHAR frame. Supports full decode, lengths-only
// decode, and O(length) random-access decode of sorted `selected_rows`.
bool DecodeOnPair16VarCharBytes(std::span<const uint8_t> encoded,
                                const uint8_t* nulls, uint32_t n,
                                std::vector<uint8_t>* bytes_out,
                                std::vector<uint32_t>* ends_out,
                                bool lengths_only = false,
                                std::span<const uint32_t> selected_rows = {});

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_ONPAIR16_COMPRESSION_HPP
