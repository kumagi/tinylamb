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

constexpr size_t kMinMaxOverflowEntries = 64;
constexpr size_t kMaxMaxOverflowEntries = 65536;
constexpr size_t kOverflowBudgetDivisor = 64;

constexpr uint64_t SaturatingAddU64(uint64_t a, uint64_t b) noexcept {
  return a > std::numeric_limits<uint64_t>::max() - b
             ? std::numeric_limits<uint64_t>::max()
             : a + b;
}

size_t FloorPow2(size_t v) noexcept {
  return std::bit_floor(std::max<size_t>(v, 1));
}

}  // namespace

inline uint64_t SublimeSketch::Mix64(uint64_t x) noexcept {
  return SplitMix64Finalizer(x ^ 0x9e3779b97f4a7c15ULL);
}

inline size_t SublimeSketch::TailCol(uint64_t hash, size_t row) const noexcept {
  // Fast multiply-shift reduction (Lemire) from independent 16-bit sub-hashes
  // of a single 64-bit Mix64 hash — uses 100% of the byte budget without
  // power-of-2 rounding waste.
  const uint64_t sub = (hash >> (row * 16)) & 0xFFFFULL;
  return static_cast<size_t>((sub * tail_width_) >> 16);
}

SublimeSketch::SublimeSketch() : SublimeSketch(Options{}) {}

SublimeSketch::SublimeSketch(Options options) {
  const size_t budget = std::max<size_t>(options.memory_budget_bytes, 1024);
  const double frac = std::clamp(options.heavy_fraction, 0.05, 0.5);
  tail_depth_ = std::clamp<size_t>(options.tail_depth, 1, 4);

  const auto heavy_budget =
      static_cast<size_t>(static_cast<double>(budget) * frac);
  const size_t num_sets =
      FloorPow2(std::max<size_t>(heavy_budget / sizeof(HeavySet), 4));
  heavy_sets_.resize(num_sets);
  heavy_mask_ = num_sets - 1;

  const size_t heavy_bytes = num_sets * sizeof(HeavySet);
  const size_t overflow_bucket_bytes =
      tail_overflow_.bucket_count() * sizeof(void*);
  const size_t overhead_bytes =
      heavy_bytes + overflow_bucket_bytes + sizeof(*this);
  const size_t tail_budget =
      (budget > overhead_bytes) ? (budget - overhead_bytes) : 512;
  const size_t per_row_bytes = tail_budget / tail_depth_;
  tail_width_ = std::max<size_t>(per_row_bytes / sizeof(uint16_t), 16);
  tail_counters_.assign(tail_width_ * tail_depth_, 0U);
  max_overflow_entries_ =
      options.max_overflow_entries > 0
          ? options.max_overflow_entries
          : std::clamp<size_t>(budget / kOverflowBudgetDivisor,
                               kMinMaxOverflowEntries, kMaxMaxOverflowEntries);
}

void SublimeSketch::EvictToTail(uint64_t key, uint64_t count) {
  const uint64_t th = Mix64(key) * 0x9e3779b97f4a7c15ULL;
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
  const auto it = tail_overflow_.find(key);
  if (it != tail_overflow_.end()) {
    it->second = std::max(it->second, count);
    return;
  }
  if (tail_overflow_.size() < max_overflow_entries_) {
    tail_overflow_.emplace(key, count);
    return;
  }
  tail_overflow_fallback_ = std::max(tail_overflow_fallback_, count);
}

uint64_t SublimeSketch::RecordTailOverflow(uint64_t key, uint16_t min_val,
                                           uint64_t delta) {
  const auto it = tail_overflow_.find(key);
  if (it != tail_overflow_.end()) {
    it->second =
        SaturatingAddU64(std::max<uint64_t>(it->second, min_val), delta);
    return it->second;
  }
  if (tail_overflow_.size() < max_overflow_entries_) {
    const uint64_t base = std::max<uint64_t>(tail_overflow_fallback_, min_val);
    const uint64_t next = SaturatingAddU64(base, delta);
    tail_overflow_.emplace(key, next);
    return next;
  }
  tail_overflow_fallback_ = SaturatingAddU64(
      std::max<uint64_t>(tail_overflow_fallback_, min_val), delta);
  return tail_overflow_fallback_;
}

uint64_t SublimeSketch::UpdateTailConservative(uint64_t key, uint64_t hash,
                                               uint64_t delta) {
  const uint64_t th = hash * 0x9e3779b97f4a7c15ULL;
  if (tail_depth_ == 4) {
    const size_t i0 = TailCol(th, 0);
    const size_t i1 = tail_width_ + TailCol(th, 1);
    const size_t i2 = (2 * tail_width_) + TailCol(th, 2);
    const size_t i3 = (3 * tail_width_) + TailCol(th, 3);
    const uint16_t v0 = tail_counters_[i0];
    const uint16_t v1 = tail_counters_[i1];
    const uint16_t v2 = tail_counters_[i2];
    const uint16_t v3 = tail_counters_[i3];
    const uint16_t min_val = std::min({v0, v1, v2, v3});
    if (min_val < kTailSat && delta < uint64_t{kTailSat} - min_val) {
      const auto new_val = static_cast<uint16_t>(min_val + delta);
      tail_counters_[i0] = std::max(v0, new_val);
      tail_counters_[i1] = std::max(v1, new_val);
      tail_counters_[i2] = std::max(v2, new_val);
      tail_counters_[i3] = std::max(v3, new_val);
      return new_val;
    }
    tail_counters_[i0] = kTailSat;
    tail_counters_[i1] = kTailSat;
    tail_counters_[i2] = kTailSat;
    tail_counters_[i3] = kTailSat;
    return RecordTailOverflow(key, min_val, delta);
  }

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
  const uint64_t th = hash * 0x9e3779b97f4a7c15ULL;
  uint16_t best = kTailSat;
  for (size_t r = 0; r < tail_depth_; ++r) {
    best = std::min(best, tail_counters_[(r * tail_width_) + TailCol(th, r)]);
  }
  if (best < kTailSat) {
    return best;
  }
  auto it = tail_overflow_.find(key);
  if (it != tail_overflow_.end() && it->second > kTailSat) {
    return it->second;
  }
  return std::max<uint64_t>(kTailSat, tail_overflow_fallback_);
}

void SublimeSketch::Update(uint64_t key, uint64_t delta) {
  if (delta == 0) {
    return;
  }
  // Single 64-bit hash feeds both the heavy-hitter set index and all 4 tail
  // rows. Hot keys under Zipfian skew hit the 4-way set in 1 cache line with
  // zero tail accesses.
  const uint64_t h = Mix64(key);
  HeavySet& set = heavy_sets_[static_cast<size_t>(h) & heavy_mask_];

  for (size_t w = 0; w < kWays; ++w) {
    if (set.keys[w] == key && set.counts[w] != 0) {
      set.counts[w] += delta;
      return;
    }
  }

  size_t min_slot = 0;
  uint64_t min_count = set.counts[0];
  if (min_count == 0) {
    set.keys[0] = key;
    set.counts[0] = delta;
    return;
  }
  for (size_t w = 1; w < kWays; ++w) {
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
  // Hysteresis-guarded promotion: only displace a resident heavy hitter when
  // the challenger clearly exceeds it, avoiding ping-pong thrashing under tail
  // collisions while strictly preserving Estimate(k) >= true_freq(k).
  const uint64_t threshold = min_count + std::max<uint64_t>(1, min_count >> 3);
  if (est >= threshold) {
    const uint64_t evicted_key = set.keys[min_slot];
    const uint64_t evicted_count = set.counts[min_slot];
    set.keys[min_slot] = key;
    set.counts[min_slot] = est;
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
  if (k < items.size()) {
    std::partial_sort(
        items.begin(), items.begin() + static_cast<std::ptrdiff_t>(k),
        items.end(), [](const auto& a, const auto& b) {
          return a.second != b.second ? a.second > b.second : a.first < b.first;
        });
    items.resize(k);
  } else {
    std::sort(items.begin(), items.end(), [](const auto& a, const auto& b) {
      return a.second != b.second ? a.second > b.second : a.first < b.first;
    });
  }
  return items;
}

size_t SublimeSketch::MemoryBytes() const noexcept {
  // Account for object footprint, reserved vector capacities, hash bucket
  // array, and per-node storage for unordered_map entries.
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
