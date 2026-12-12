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

#ifndef TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP
#define TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

// Diva: Dynamic Range Filter for Variable-Length Keys and Queries
// (Eslami, Bercea, Dayan — PVLDB 2025 Best Research Paper / SIGMOD 2026
// Highlight).
//
// Partitions the variable-length key space with a sorted directory of shortest
// differentiating pivots. Each block strips the longest common prefix (LCP)
// shared by its boundary pivots and stores only a compact 32-bit big-endian
// differentiating infix per key (4 bytes/key). Supports dynamic Insert (with
// automatic block splitting), Delete (multiset-safe), point lookups
// MayContain(key), and inclusive range queries MayContainRange(lo, hi) with
// zero false negatives.
class DivaRangeFilter {
 public:
  struct Options {
    size_t target_block_size{64};
    size_t max_block_size{160};
  };

  DivaRangeFilter();
  explicit DivaRangeFilter(Options options);

  // Bulk-builds the filter from an arbitrary list of variable-length keys
  // (sorted internally if needed). Replaces any previous contents.
  void Build(std::vector<std::string_view> keys);
  void BuildFromSorted(const std::vector<std::string>& sorted_keys);

  // Dynamic point insert and delete (multiset semantics: deleting a key removes
  // one matching infix so colliding keys remain protected).
  void Insert(std::string_view key);
  bool Delete(std::string_view key);

  // Point and inclusive range membership tests (0% false negative rate).
  [[nodiscard]] bool MayContain(std::string_view key) const;
  [[nodiscard]] bool MayContainRange(std::string_view lo,
                                     std::string_view hi) const;

  [[nodiscard]] size_t KeyCount() const { return key_count_; }
  [[nodiscard]] size_t BlockCount() const { return blocks_.size(); }
  [[nodiscard]] size_t MemoryBytes() const;

 private:
  struct Block {
    uint16_t lcp_len{0};
    // Sorted 32-bit big-endian differentiating infixes starting at lcp_len.
    std::vector<uint32_t> infixes;
  };

  [[nodiscard]] size_t FindBlock(std::string_view key) const;
  static uint32_t ExtractInfix(std::string_view key, size_t lcp_len) noexcept;
  static size_t LcpLength(std::string_view a, std::string_view b) noexcept;
  static std::string ShortestSeparator(std::string_view prev_max,
                                       std::string_view next_min);
  void SplitBlock(size_t block_idx);

  Options options_;
  // Sorted lower-bound pivots: block i covers [pivots_[i], pivots_[i+1]),
  // with pivots_[0] == "" (negative infinity) and upper bound of last block
  // +infinity.
  std::vector<std::string> pivots_;
  std::vector<Block> blocks_;
  size_t key_count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP
