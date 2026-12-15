/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
  pivots_.emplace_back();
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
  uint32_t out = 0;
  for (size_t i = 0; i < 4; ++i) {
    out = (out << 8) |
          (lcp_len + i < key.size() ? static_cast<uint8_t>(key[lcp_len + i])
                                    : uint32_t{0});
  }
  return out;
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
  const size_t min_boundary = std::max<size_t>(4, step / 8);
  std::vector<size_t> starts{0};
  pivots_.emplace_back();
  if (!keys.front().empty()) {
    pivots_.emplace_back(keys.front());
    starts.push_back(0);
  }
  auto add_pivot = [&](std::string p, size_t idx) {
    if (p > pivots_.back()) {
      pivots_.push_back(std::move(p));
      starts.push_back(idx);
      return true;
    }
    return false;
  };
  size_t block_start = 0;
  for (size_t i = 1; i < n; ++i) {
    if (keys[i] == keys[i - 1]) {
      continue;
    }
    const size_t cur_len = i - block_start;
    const bool lcp_drop = cur_len >= min_boundary &&
                          LcpLength(keys[i - 1], keys[i]) + 4 <=
                              LcpLength(keys[block_start], keys[i - 1]);
    if (!lcp_drop && cur_len < step) {
      continue;
    }
    if (lcp_drop) {
      std::string close_pivot(keys[i - 1]);
      close_pivot.push_back('\0');
      if (close_pivot < keys[i]) {
        add_pivot(std::move(close_pivot), i);
      }
    }
    if (add_pivot(std::string(keys[i]), i)) {
      block_start = i;
    }
  }
  std::string sentinel(keys.back());
  sentinel.push_back('\0');
  add_pivot(std::move(sentinel), n);

  const size_t num_blocks = starts.size();
  blocks_.resize(num_blocks);
  for (size_t b = 0; b < num_blocks; ++b) {
    const size_t begin = starts[b];
    const size_t end = (b + 1 < num_blocks) ? starts[b + 1] : n;
    const size_t lcp =
        b + 1 < num_blocks
            ? std::min<size_t>(LcpLength(pivots_[b], pivots_[b + 1]),
                               std::numeric_limits<uint16_t>::max())
            : 0;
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
  std::vector<std::string_view> views(sorted_keys.begin(), sorted_keys.end());
  Build(std::move(views));
}

size_t DivaRangeFilter::FindBlock(std::string_view key) const {
  const auto it = std::upper_bound(
      pivots_.begin() + 1, pivots_.end(), key,
      [](std::string_view lhs, const std::string& rhs) { return lhs < rhs; });
  return static_cast<size_t>((it - pivots_.begin()) - 1);
}

void DivaRangeFilter::Insert(std::string_view key) {
  const size_t b = FindBlock(key);
  Block& blk = blocks_[b];
  const uint32_t inf = ExtractInfix(key, blk.lcp_len);
  blk.infixes.insert(
      std::lower_bound(blk.infixes.begin(), blk.infixes.end(), inf), inf);
  ++key_count_;
  if (blk.infixes.size() > options_.max_block_size) {
    SplitBlock(b);
  }
}

void DivaRangeFilter::SplitBlock(size_t block_idx) {
  Block& blk = blocks_[block_idx];
  const size_t n = blk.infixes.size();
  if (n < 2 || blk.lcp_len > pivots_[block_idx].size()) {
    return;
  }
  uint32_t mid_inf = blk.infixes[n / 2];
  auto split_it =
      (mid_inf == blk.infixes.front())
          ? std::upper_bound(blk.infixes.begin(), blk.infixes.end(), mid_inf)
          : std::lower_bound(blk.infixes.begin(), blk.infixes.end(), mid_inf);
  if (split_it == blk.infixes.end()) {
    return;
  }
  mid_inf = *split_it;
  const auto mid = static_cast<size_t>(split_it - blk.infixes.begin());

  std::array<char, 4> bytes{};
  size_t len = 0;
  for (size_t i = 0; i < 4; ++i) {
    bytes[i] = static_cast<char>((mid_inf >> (24 - (i * 8))) & 0xFFU);
    if (i == 0 || bytes[i] != '\0') {
      len = i + 1;
    }
  }
  std::string new_pivot;
  new_pivot.reserve(static_cast<size_t>(blk.lcp_len) + len);
  new_pivot.append(pivots_[block_idx].data(), blk.lcp_len);
  new_pivot.append(bytes.data(), len);
  if (new_pivot <= pivots_[block_idx] ||
      (block_idx + 1 < pivots_.size() && new_pivot >= pivots_[block_idx + 1])) {
    return;
  }

  Block right_blk{.lcp_len = blk.lcp_len,
                  .infixes = {split_it, blk.infixes.end()}};
  blk.infixes.resize(mid);
  const auto off = static_cast<std::ptrdiff_t>(block_idx + 1);
  pivots_.insert(pivots_.begin() + off, std::move(new_pivot));
  blocks_.insert(blocks_.begin() + off, std::move(right_blk));
}

bool DivaRangeFilter::Delete(std::string_view key) {
  Block& blk = blocks_[FindBlock(key)];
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
  const Block& blk = blocks_[FindBlock(key)];
  return !blk.infixes.empty() &&
         std::binary_search(blk.infixes.begin(), blk.infixes.end(),
                            ExtractInfix(key, blk.lcp_len));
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
    const bool starts_at_lo = lo <= pivots_[b];
    const bool ends_at_hi = (b + 1 < num_blocks) && hi >= pivots_[b + 1];
    if (starts_at_lo && ends_at_hi) {
      return true;
    }
    const uint32_t eff_lo = starts_at_lo ? 0 : ExtractInfix(lo, blk.lcp_len);
    const uint32_t eff_hi = ends_at_hi ? std::numeric_limits<uint32_t>::max()
                                       : ExtractInfix(hi, blk.lcp_len);
    if (eff_lo <= eff_hi) {
      const auto it =
          std::lower_bound(blk.infixes.begin(), blk.infixes.end(), eff_lo);
      if (it != blk.infixes.end() && *it <= eff_hi) {
        return true;
      }
    }
  }
  return false;
}

size_t DivaRangeFilter::MemoryBytes() const {
  // Exclude sizeof(*this): callers add it separately; count vector capacities.
  const size_t sso_cap = std::string{}.capacity();
  size_t bytes = (pivots_.capacity() * sizeof(std::string)) +
                 (blocks_.capacity() * sizeof(Block));
  for (const auto& p : pivots_) {
    if (p.capacity() > sso_cap) {
      bytes += p.capacity() + 1;
    }
  }
  for (const auto& blk : blocks_) {
    bytes += blk.infixes.capacity() * sizeof(uint32_t);
  }
  return bytes;
}

}  // namespace tinylamb
