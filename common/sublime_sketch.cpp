/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/sublime_sketch.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include "common/hash.hpp"

namespace tinylamb {
namespace {

constexpr uint64_t kTailSalt = 0x9e3779b97f4a7c15ULL;

constexpr uint64_t SaturatingAddU64(uint64_t a, uint64_t b) noexcept {
  return a > std::numeric_limits<uint64_t>::max() - b
             ? std::numeric_limits<uint64_t>::max()
             : a + b;
}

}  // namespace

inline uint64_t SublimeSketch::Mix64(uint64_t x) noexcept {
  return SplitMix64Finalizer(x ^ kTailSalt);
}

inline size_t SublimeSketch::TailCol(uint64_t hash, size_t row) const noexcept {
  return static_cast<size_t>(
      (((hash >> (row * 16)) & 0xFFFFULL) * tail_width_) >> 16);
}

SublimeSketch::SublimeSketch() : SublimeSketch(Options{}) {}

SublimeSketch::SublimeSketch(Options options) {
  const size_t budget = std::max<size_t>(options.memory_budget_bytes, 1024);
  const double frac = std::clamp(options.heavy_fraction, 0.05, 0.5);
  tail_depth_ = std::clamp<size_t>(options.tail_depth, 1, 4);

  const auto heavy_budget =
      static_cast<size_t>(static_cast<double>(budget) * frac);
  const size_t num_sets =
      std::bit_floor(std::max<size_t>(heavy_budget / sizeof(HeavySet), 4));
  heavy_sets_.resize(num_sets);
  heavy_mask_ = num_sets - 1;

  const size_t overhead = (num_sets * sizeof(HeavySet)) +
                          (tail_overflow_.bucket_count() * sizeof(void*)) +
                          sizeof(*this);
  const size_t tail_budget = (budget > overhead) ? (budget - overhead) : 512;
  tail_width_ =
      std::max<size_t>((tail_budget / tail_depth_) / sizeof(uint16_t), 16);
  tail_counters_.assign(tail_width_ * tail_depth_, 0U);
  max_overflow_entries_ = options.max_overflow_entries > 0
                              ? options.max_overflow_entries
                              : std::clamp<size_t>(budget / 64, 64, 65536);
}

void SublimeSketch::EvictToTail(uint64_t key, uint64_t count) {
  const uint64_t th = Mix64(key) * kTailSalt;
  if (count < kTailSat) {
    const auto clamped = static_cast<uint16_t>(count);
    for (size_t r = 0; r < tail_depth_; ++r) {
      uint16_t& slot = tail_counters_[(r * tail_width_) + TailCol(th, r)];
      slot = std::max(slot, clamped);
    }
    return;
  }
  for (size_t r = 0; r < tail_depth_; ++r) {
    tail_counters_[(r * tail_width_) + TailCol(th, r)] = kTailSat;
  }
  if (auto it = tail_overflow_.find(key); it != tail_overflow_.end()) {
    it->second = std::max(it->second, count);
  } else if (tail_overflow_.size() < max_overflow_entries_) {
    tail_overflow_.emplace(key, count);
  } else {
    tail_overflow_fallback_ = std::max(tail_overflow_fallback_, count);
  }
}

uint64_t SublimeSketch::RecordTailOverflow(uint64_t key, uint16_t min_val,
                                           uint64_t delta) {
  if (auto it = tail_overflow_.find(key); it != tail_overflow_.end()) {
    it->second =
        SaturatingAddU64(std::max<uint64_t>(it->second, min_val), delta);
    return it->second;
  }
  if (tail_overflow_.size() < max_overflow_entries_) {
    const uint64_t next = SaturatingAddU64(
        std::max<uint64_t>(tail_overflow_fallback_, min_val), delta);
    tail_overflow_.emplace(key, next);
    return next;
  }
  tail_overflow_fallback_ = SaturatingAddU64(
      std::max<uint64_t>(tail_overflow_fallback_, min_val), delta);
  return tail_overflow_fallback_;
}

uint64_t SublimeSketch::UpdateTailConservative(uint64_t key, uint64_t hash,
                                               uint64_t delta) {
  const uint64_t th = hash * kTailSalt;
  std::array<size_t, 4> idxs{};
  uint16_t min_val = kTailSat;
  for (size_t r = 0; r < tail_depth_; ++r) {
    const size_t idx = (r * tail_width_) + TailCol(th, r);
    idxs[r] = idx;
    min_val = std::min(min_val, tail_counters_[idx]);
  }
  if (min_val < kTailSat && delta < uint64_t{kTailSat} - min_val) {
    const auto new_val = static_cast<uint16_t>(min_val + delta);
    for (size_t r = 0; r < tail_depth_; ++r) {
      tail_counters_[idxs[r]] = std::max(tail_counters_[idxs[r]], new_val);
    }
    return new_val;
  }
  for (size_t r = 0; r < tail_depth_; ++r) {
    tail_counters_[idxs[r]] = kTailSat;
  }
  return RecordTailOverflow(key, min_val, delta);
}

uint64_t SublimeSketch::QueryTail(uint64_t key, uint64_t hash) const noexcept {
  const uint64_t th = hash * kTailSalt;
  uint16_t best = kTailSat;
  for (size_t r = 0; r < tail_depth_; ++r) {
    best = std::min(best, tail_counters_[(r * tail_width_) + TailCol(th, r)]);
  }
  if (best < kTailSat) {
    return best;
  }
  if (auto it = tail_overflow_.find(key);
      it != tail_overflow_.end() && it->second > kTailSat) {
    return it->second;
  }
  return std::max<uint64_t>(kTailSat, tail_overflow_fallback_);
}

void SublimeSketch::Update(uint64_t key, uint64_t delta) {
  if (delta == 0) {
    return;
  }
  const uint64_t h = Mix64(key);
  HeavySet& set = heavy_sets_[static_cast<size_t>(h) & heavy_mask_];
  for (size_t w = 0; w < kWays; ++w) {
    if (set.keys[w] == key && set.counts[w] != 0) {
      set.counts[w] += delta;
      return;
    }
  }
  size_t min_slot = 0;
  uint64_t min_count = std::numeric_limits<uint64_t>::max();
  for (size_t w = 0; w < kWays; ++w) {
    const uint64_t c = set.counts[w];
    if (c == 0) {
      set.keys[w] = key;
      set.counts[w] = delta;
      return;
    }
    if (c < min_count) {
      min_count = c;
      min_slot = w;
    }
  }
  const uint64_t est = UpdateTailConservative(key, h, delta);
  const uint64_t threshold = min_count + std::max<uint64_t>(1, min_count >> 3);
  if (est >= threshold) {
    const uint64_t evicted_key = std::exchange(set.keys[min_slot], key);
    const uint64_t evicted_count = std::exchange(set.counts[min_slot], est);
    EvictToTail(evicted_key, evicted_count);
  }
}

uint64_t SublimeSketch::Estimate(uint64_t key) const noexcept {
  const uint64_t h = Mix64(key);
  const HeavySet& set = heavy_sets_[static_cast<size_t>(h) & heavy_mask_];
  for (size_t w = 0; w < kWays; ++w) {
    if (set.counts[w] != 0 && set.keys[w] == key) {
      return set.counts[w];
    }
  }
  return QueryTail(key, h);
}

std::vector<std::pair<uint64_t, uint64_t>> SublimeSketch::TopK(size_t k) const {
  std::vector<std::pair<uint64_t, uint64_t>> items;
  items.reserve(heavy_sets_.size() * kWays);
  for (const HeavySet& set : heavy_sets_) {
    for (size_t w = 0; w < kWays; ++w) {
      if (set.counts[w] != 0) {
        items.emplace_back(set.keys[w], set.counts[w]);
      }
    }
  }
  auto cmp = [](const auto& a, const auto& b) {
    return a.second != b.second ? a.second > b.second : a.first < b.first;
  };
  if (k < items.size()) {
    std::partial_sort(items.begin(),
                      items.begin() + static_cast<std::ptrdiff_t>(k),
                      items.end(), cmp);
    items.resize(k);
  } else {
    std::sort(items.begin(), items.end(), cmp);
  }
  return items;
}

size_t SublimeSketch::MemoryBytes() const noexcept {
  constexpr size_t kOverflowEntryBytes = (sizeof(uint64_t) * 2) + sizeof(void*);
  return sizeof(*this) + (heavy_sets_.capacity() * sizeof(HeavySet)) +
         (tail_counters_.capacity() * sizeof(uint16_t)) +
         (tail_overflow_.bucket_count() * sizeof(void*)) +
         (tail_overflow_.size() * kOverflowEntryBytes);
}

void SublimeSketch::Clear() noexcept {
  for (HeavySet& set : heavy_sets_) {
    set.keys.fill(0ULL);
    set.counts.fill(0ULL);
  }
  std::fill(tail_counters_.begin(), tail_counters_.end(), 0U);
  std::unordered_map<uint64_t, uint64_t>().swap(tail_overflow_);
  tail_overflow_fallback_ = 0;
}

}  // namespace tinylamb
