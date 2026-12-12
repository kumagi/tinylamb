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

#include "common/diva_range_filter.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tinylamb {

DivaRangeFilter::DivaRangeFilter() : DivaRangeFilter(Options{}) {}

DivaRangeFilter::DivaRangeFilter(Options options) : options_(options) {
  options_.target_block_size = std::max<size_t>(options_.target_block_size, 4);
  options_.max_block_size =
      std::max(options_.max_block_size, options_.target_block_size * 2);
  pivots_.emplace_back();  // "" = -infinity
  blocks_.emplace_back();
}

size_t DivaRangeFilter::LcpLength(std::string_view a,
                                  std::string_view b) noexcept {
  const size_t limit = std::min(a.size(), b.size());
  size_t i = 0;
  while (i < limit && a[i] == b[i]) {
    ++i;
  }
  return i;
}

uint32_t DivaRangeFilter::ExtractInfix(std::string_view key,
                                       size_t lcp_len) noexcept {
  const size_t sz = key.size();
  const uint32_t b0 =
      (lcp_len < sz) ? static_cast<uint8_t>(key[lcp_len]) : uint32_t{0};
  const uint32_t b1 =
      (lcp_len + 1 < sz) ? static_cast<uint8_t>(key[lcp_len + 1]) : uint32_t{0};
  const uint32_t b2 =
      (lcp_len + 2 < sz) ? static_cast<uint8_t>(key[lcp_len + 2]) : uint32_t{0};
  const uint32_t b3 =
      (lcp_len + 3 < sz) ? static_cast<uint8_t>(key[lcp_len + 3]) : uint32_t{0};
  return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
}

std::string DivaRangeFilter::ShortestSeparator(std::string_view prev_max,
                                               std::string_view next_min) {
  if (prev_max >= next_min) {
    return std::string(next_min);
  }
  const size_t lcp = LcpLength(prev_max, next_min);
  // next_min[0 .. lcp] is strictly > prev_max and <= next_min.
  if (lcp < next_min.size()) {
    return std::string(next_min.substr(0, lcp + 1));
  }
  return std::string(next_min);
}

void DivaRangeFilter::Build(std::vector<std::string_view> keys) {
  if (!std::is_sorted(keys.begin(), keys.end())) {
    std::sort(keys.begin(), keys.end());
  }
  pivots_.clear();
  blocks_.clear();
  key_count_ = 0;

  if (keys.empty()) {
    pivots_.emplace_back();
    blocks_.emplace_back();
    return;
  }

  const size_t n = keys.size();
  const size_t step = options_.target_block_size;
  const size_t min_boundary_block = std::max<size_t>(4, step / 8);

  // Sample shortest differentiating pivots between consecutive blocks.
  // Align splits to sharp LCP drops (prefix-hierarchy boundaries such as
  // tenant/service/directory transitions) so blocks do not straddle unrelated
  // prefixes and lose LCP-stripping resolution.
  std::vector<size_t> block_starts;
  block_starts.push_back(0);
  pivots_.emplace_back();  // Block 0 lower bound is -infinity ("").
  // Keep the unbounded prefix separate so even the first data block
  // strips the shared prefix of binary index keys.
  if (!keys.front().empty()) {
    pivots_.emplace_back(keys.front());
    block_starts.push_back(0);
  }
  size_t block_start = 0;
  for (size_t i = 1; i < n; ++i) {
    if (keys[i] == keys[i - 1]) {
      continue;
    }
    const size_t cur_len = i - block_start;
    bool should_split = (cur_len >= step);
    bool is_lcp_boundary = false;
    if (cur_len >= min_boundary_block) {
      const size_t intra_lcp = LcpLength(keys[block_start], keys[i - 1]);
      const size_t cross_lcp = LcpLength(keys[i - 1], keys[i]);
      if (cross_lcp + 4 <= intra_lcp) {
        should_split = true;
        is_lcp_boundary = true;
      }
    }
    if (should_split) {
      if (is_lcp_boundary) {
        // Close the previous prefix group with an upper-bound sentinel
        // (keys[i-1] + '\0') so its block retains its full intra-group LCP
        // instead of collapsing to the cross-group LCP, while an empty gap
        // block [keys[i-1]+'\0', keys[i]) rejects gap queries in O(1).
        std::string close_pivot(keys[i - 1]);
        close_pivot.push_back('\0');
        if (close_pivot > pivots_.back() && close_pivot < keys[i]) {
          pivots_.push_back(std::move(close_pivot));
          block_starts.push_back(i);
        }
      }
      // Use the full boundary key keys[i] as the pivot so adjacent pivots
      // preserve their full LCP for maximum infix resolution.
      std::string sep(keys[i]);
      if (sep > pivots_.back()) {
        pivots_.push_back(std::move(sep));
        block_starts.push_back(i);
        block_start = i;
      }
    }
  }

  // Append a trailing sentinel pivot strictly > keys.back() so the final data
  // block also has a finite upper bound for full LCP stripping, while an empty
  // trailing block [sentinel, +inf) accepts future dynamic inserts > max key.
  std::string sentinel(keys.back());
  sentinel.push_back('\0');
  if (sentinel > pivots_.back()) {
    pivots_.push_back(std::move(sentinel));
    block_starts.push_back(n);
  }

  const size_t num_blocks = block_starts.size();
  blocks_.resize(num_blocks);

  for (size_t b = 0; b < num_blocks; ++b) {
    const size_t begin = block_starts[b];
    const size_t end = (b + 1 < num_blocks) ? block_starts[b + 1] : n;
    size_t lcp = 0;
    if (b + 1 < num_blocks) {
      lcp = LcpLength(pivots_[b], pivots_[b + 1]);
      if (lcp > std::numeric_limits<uint16_t>::max()) {
        lcp = std::numeric_limits<uint16_t>::max();
      }
    }
    Block& blk = blocks_[b];
    blk.lcp_len = static_cast<uint16_t>(lcp);
    blk.infixes.reserve(end - begin);
    for (size_t i = begin; i < end; ++i) {
      blk.infixes.push_back(ExtractInfix(keys[i], lcp));
    }
    if (!std::is_sorted(blk.infixes.begin(), blk.infixes.end())) {
      std::sort(blk.infixes.begin(), blk.infixes.end());
    }
  }
  key_count_ = n;
}

void DivaRangeFilter::BuildFromSorted(
    const std::vector<std::string>& sorted_keys) {
  std::vector<std::string_view> views;
  views.reserve(sorted_keys.size());
  for (const auto& s : sorted_keys) {
    views.emplace_back(s);
  }
  Build(std::move(views));
}

size_t DivaRangeFilter::FindBlock(std::string_view key) const {
  // pivots_[0] is "" <= every key, so upper_bound always returns >= begin()+1.
  const auto it = std::upper_bound(
      pivots_.begin() + 1, pivots_.end(), key,
      [](std::string_view lhs, const std::string& rhs) { return lhs < rhs; });
  return static_cast<size_t>((it - pivots_.begin()) - 1);
}

void DivaRangeFilter::Insert(std::string_view key) {
  const size_t b = FindBlock(key);
  Block& blk = blocks_[b];
  const uint32_t inf = ExtractInfix(key, blk.lcp_len);
  const auto it = std::lower_bound(blk.infixes.begin(), blk.infixes.end(), inf);
  blk.infixes.insert(it, inf);
  ++key_count_;
  if (blk.infixes.size() > options_.max_block_size) {
    SplitBlock(b);
  }
}

void DivaRangeFilter::SplitBlock(size_t block_idx) {
  Block& blk = blocks_[block_idx];
  const size_t n = blk.infixes.size();
  if (n < 2) {
    return;
  }
  // Pick a split infix near the median that is strictly greater than the
  // minimum infix so the left half is non-empty and the new pivot is strictly
  // > pivots_[block_idx].
  size_t mid = n / 2;
  uint32_t mid_inf = blk.infixes[mid];
  if (mid_inf == blk.infixes.front()) {
    const auto up =
        std::upper_bound(blk.infixes.begin(), blk.infixes.end(), mid_inf);
    if (up == blk.infixes.end()) {
      return;  // All keys in block share identical 32-bit infix; cannot split.
    }
    mid = static_cast<size_t>(up - blk.infixes.begin());
    mid_inf = *up;
  } else {
    // Move to the first occurrence of mid_inf so equal infixes stay together on
    // the right side (>= new_pivot).
    const auto lo =
        std::lower_bound(blk.infixes.begin(), blk.infixes.end(), mid_inf);
    mid = static_cast<size_t>(lo - blk.infixes.begin());
  }

  // Construct new_pivot = pivots_[block_idx][0 .. lcp_len) + minimal
  // big-endian bytes of mid_inf with trailing '\0' bytes stripped so any
  // shorter key whose padded infix == mid_inf stays >= new_pivot (0% FN).
  if (blk.lcp_len > pivots_[block_idx].size()) {
    return;
  }
  const std::array<uint8_t, 4> bytes = {
      static_cast<uint8_t>((mid_inf >> 24) & 0xFFU),
      static_cast<uint8_t>((mid_inf >> 16) & 0xFFU),
      static_cast<uint8_t>((mid_inf >> 8) & 0xFFU),
      static_cast<uint8_t>(mid_inf & 0xFFU),
  };
  size_t len = bytes.size();
  while (len > 1 && bytes[len - 1] == 0) {
    --len;
  }

  std::string new_pivot;
  new_pivot.reserve(static_cast<size_t>(blk.lcp_len) + len);
  new_pivot.append(pivots_[block_idx].data(), blk.lcp_len);
  for (size_t i = 0; i < len; ++i) {
    new_pivot.push_back(static_cast<char>(bytes[i]));
  }

  if (new_pivot <= pivots_[block_idx]) {
    return;
  }
  if (block_idx + 1 < pivots_.size() && new_pivot >= pivots_[block_idx + 1]) {
    return;
  }

  Block right_blk;
  right_blk.lcp_len = blk.lcp_len;
  right_blk.infixes.assign(blk.infixes.begin() + static_cast<std::ptrdiff_t>(mid),
                           blk.infixes.end());
  blk.infixes.resize(mid);

  pivots_.insert(pivots_.begin() + static_cast<std::ptrdiff_t>(block_idx + 1),
                 std::move(new_pivot));
  blocks_.insert(blocks_.begin() + static_cast<std::ptrdiff_t>(block_idx + 1),
                 std::move(right_blk));
}

bool DivaRangeFilter::Delete(std::string_view key) {
  const size_t b = FindBlock(key);
  Block& blk = blocks_[b];
  const uint32_t inf = ExtractInfix(key, blk.lcp_len);
  const auto it = std::lower_bound(blk.infixes.begin(), blk.infixes.end(), inf);
  if (it == blk.infixes.end() || *it != inf) {
    return false;
  }
  blk.infixes.erase(it);
  --key_count_;
  return true;
}

bool DivaRangeFilter::MayContain(std::string_view key) const {
  if (key_count_ == 0) {
    return false;
  }
  const size_t b = FindBlock(key);
  const Block& blk = blocks_[b];
  if (blk.infixes.empty()) {
    return false;
  }
  const uint32_t inf = ExtractInfix(key, blk.lcp_len);
  return std::binary_search(blk.infixes.begin(), blk.infixes.end(), inf);
}

bool DivaRangeFilter::MayContainRange(std::string_view lo,
                                      std::string_view hi) const {
  if (key_count_ == 0 || lo > hi) {
    return false;
  }
  const size_t num_blocks = blocks_.size();
  const size_t first_b = FindBlock(lo);

  for (size_t b = first_b; b < num_blocks; ++b) {
    if (b > first_b && pivots_[b] > hi) {
      break;
    }
    const Block& blk = blocks_[b];
    if (blk.infixes.empty()) {
      continue;
    }
    const bool starts_before_or_at_block = (lo <= pivots_[b]);
    const bool ends_at_or_after_next =
        (b + 1 < num_blocks) && (hi >= pivots_[b + 1]);
    if (starts_before_or_at_block && ends_at_or_after_next) {
      return true;
    }
    const uint32_t eff_lo = starts_before_or_at_block
                                ? uint32_t{0}
                                : ExtractInfix(lo, blk.lcp_len);
    const uint32_t eff_hi =
        ends_at_or_after_next ? std::numeric_limits<uint32_t>::max()
                              : ExtractInfix(hi, blk.lcp_len);
    if (eff_lo > eff_hi) {
      continue;
    }
    const auto it =
        std::lower_bound(blk.infixes.begin(), blk.infixes.end(), eff_lo);
    if (it != blk.infixes.end() && *it <= eff_hi) {
      return true;
    }
  }
  return false;
}

size_t DivaRangeFilter::MemoryBytes() const {
  size_t bytes = pivots_.size() * sizeof(std::string);
  for (const auto& p : pivots_) {
    bytes += p.size();
  }
  bytes += blocks_.size() * sizeof(Block);
  for (const auto& blk : blocks_) {
    bytes += blk.infixes.size() * sizeof(uint32_t);
  }
  return bytes;
}

}  // namespace tinylamb
