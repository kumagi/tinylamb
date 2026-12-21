/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/sublime_sketch.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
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
  heavy_exact_.assign(num_sets, 0U);
  heavy_mask_ = num_sets - 1;

  const size_t overhead = (num_sets * sizeof(HeavySet)) +
                          (heavy_exact_.capacity() * sizeof(uint8_t)) +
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
  return tail_overflow_fallback_ = SaturatingAddU64(
             std::max<uint64_t>(tail_overflow_fallback_, min_val), delta);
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
  const size_t set_idx = static_cast<size_t>(h) & heavy_mask_;
  HeavySet& set = heavy_sets_[set_idx];
  uint8_t& exact_mask = heavy_exact_[set_idx];
  for (size_t w = 0; w < kWays; ++w) {
    if (set.keys[w] == key && set.counts[w] != 0) {
      if (set.counts[w] > std::numeric_limits<uint64_t>::max() - delta) {
        set.counts[w] = std::numeric_limits<uint64_t>::max();
        exact_mask &= static_cast<uint8_t>(~(1U << w));
      } else {
        set.counts[w] += delta;
      }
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
      exact_mask |= static_cast<uint8_t>(1U << w);
      return;
    }
    if (c < min_count) {
      min_count = c;
      min_slot = w;
    }
  }
  const uint64_t est = UpdateTailConservative(key, h, delta);
  const uint64_t threshold =
      SaturatingAddU64(min_count, std::max<uint64_t>(1, min_count >> 3));
  if (est >= threshold) {
    const uint64_t evicted_key = std::exchange(set.keys[min_slot], key);
    const uint64_t evicted_count = std::exchange(set.counts[min_slot], est);
    exact_mask &= static_cast<uint8_t>(~(1U << min_slot));
    EvictToTail(evicted_key, evicted_count);
  }
}

bool SublimeSketch::Merge(const SublimeSketch& other) {
  if (heavy_sets_.size() != other.heavy_sets_.size() ||
      tail_width_ != other.tail_width_ || tail_depth_ != other.tail_depth_) {
    return false;
  }
  if (&other == this) {
    SublimeSketch copy(other);
    return Merge(copy);
  }

  struct Candidate {
    uint64_t key{0};
    uint64_t count{0};
    bool exact{false};
  };

  // Merge heavy sets first while both tails are still unmodified so one-sided
  // keys can be paired with the other sketch's pre-merge QueryTail upper bound.
  std::vector<std::pair<uint64_t, uint64_t>> evicted;
  for (size_t s = 0; s < heavy_sets_.size(); ++s) {
    HeavySet& a = heavy_sets_[s];
    const HeavySet& b = other.heavy_sets_[s];
    const uint8_t a_exact = heavy_exact_[s];
    const uint8_t b_exact = other.heavy_exact_[s];

    std::array<Candidate, kWays * 2> cands{};
    size_t n = 0;
    std::array<bool, kWays> b_matched{};

    for (size_t wa = 0; wa < kWays; ++wa) {
      if (a.counts[wa] == 0) {
        continue;
      }
      const uint64_t key = a.keys[wa];
      const uint64_t ca = a.counts[wa];
      const bool ex_a = (a_exact & static_cast<uint8_t>(1U << wa)) != 0;
      bool matched = false;
      for (size_t wb = 0; wb < kWays; ++wb) {
        if (!b_matched[wb] && b.counts[wb] != 0 && b.keys[wb] == key) {
          b_matched[wb] = true;
          matched = true;
          const uint64_t cb = b.counts[wb];
          const bool ex_b = (b_exact & static_cast<uint8_t>(1U << wb)) != 0;
          const bool overflow = ca > std::numeric_limits<uint64_t>::max() - cb;
          cands[n++] = Candidate{
              .key = key,
              .count = SaturatingAddU64(ca, cb),
              .exact = ex_a && ex_b && !overflow,
          };
          break;
        }
      }
      if (!matched) {
        const uint64_t tb = other.QueryTail(key, Mix64(key));
        const bool overflow = ca > std::numeric_limits<uint64_t>::max() - tb;
        cands[n++] = Candidate{
            .key = key,
            .count = SaturatingAddU64(ca, tb),
            .exact = ex_a && tb == 0 && !overflow,
        };
      }
    }

    for (size_t wb = 0; wb < kWays; ++wb) {
      if (b_matched[wb] || b.counts[wb] == 0) {
        continue;
      }
      const uint64_t key = b.keys[wb];
      const uint64_t cb = b.counts[wb];
      const bool ex_b = (b_exact & static_cast<uint8_t>(1U << wb)) != 0;
      const uint64_t ta = QueryTail(key, Mix64(key));
      const bool overflow = cb > std::numeric_limits<uint64_t>::max() - ta;
      cands[n++] = Candidate{
          .key = key,
          .count = SaturatingAddU64(cb, ta),
          .exact = ex_b && ta == 0 && !overflow,
      };
    }

    std::sort(cands.begin(), cands.begin() + n,
              [](const Candidate& lhs, const Candidate& rhs) {
                if (lhs.count != rhs.count) {
                  return lhs.count > rhs.count;
                }
                if (lhs.exact != rhs.exact) {
                  return lhs.exact;
                }
                return lhs.key < rhs.key;
              });

    const size_t keep = std::min(n, kWays);
    uint8_t new_exact = 0;
    for (size_t w = 0; w < keep; ++w) {
      a.keys[w] = cands[w].key;
      a.counts[w] = cands[w].count;
      if (cands[w].exact) {
        new_exact |= static_cast<uint8_t>(1U << w);
      }
    }
    for (size_t w = keep; w < kWays; ++w) {
      a.keys[w] = 0;
      a.counts[w] = 0;
    }
    heavy_exact_[s] = new_exact;
    for (size_t i = keep; i < n; ++i) {
      evicted.emplace_back(cands[i].key, cands[i].count);
    }
  }

  // Merge tail_overflow_ using pre-merge QueryTail on both sketches.
  uint64_t overflow_spill_fallback = 0;
  std::unordered_map<uint64_t, uint64_t> merged_overflow;
  if (!tail_overflow_.empty() || !other.tail_overflow_.empty()) {
    std::vector<std::pair<uint64_t, uint64_t>> entries;
    entries.reserve(tail_overflow_.size() + other.tail_overflow_.size());
    auto in_merged_heavy = [this](uint64_t key, uint64_t h) {
      const HeavySet& set = heavy_sets_[static_cast<size_t>(h) & heavy_mask_];
      for (size_t w = 0; w < kWays; ++w) {
        if (set.counts[w] != 0 && set.keys[w] == key) {
          return true;
        }
      }
      return false;
    };
    for (const auto& [key, _] : tail_overflow_) {
      const uint64_t h = Mix64(key);
      if (in_merged_heavy(key, h)) {
        continue;
      }
      const uint64_t combined =
          SaturatingAddU64(QueryTail(key, h), other.QueryTail(key, h));
      if (combined > kTailSat) {
        entries.emplace_back(key, combined);
      }
    }
    for (const auto& [key, _] : other.tail_overflow_) {
      if (tail_overflow_.find(key) != tail_overflow_.end()) {
        continue;
      }
      const uint64_t h = Mix64(key);
      if (in_merged_heavy(key, h)) {
        continue;
      }
      const uint64_t combined =
          SaturatingAddU64(QueryTail(key, h), other.QueryTail(key, h));
      if (combined > kTailSat) {
        entries.emplace_back(key, combined);
      }
    }
    if (entries.size() > max_overflow_entries_) {
      std::sort(entries.begin(), entries.end(),
                [](const auto& lhs, const auto& rhs) {
                  if (lhs.second != rhs.second) {
                    return lhs.second > rhs.second;
                  }
                  return lhs.first < rhs.first;
                });
      for (size_t i = max_overflow_entries_; i < entries.size(); ++i) {
        overflow_spill_fallback =
            std::max(overflow_spill_fallback, entries[i].second);
      }
      entries.resize(max_overflow_entries_);
    }
    merged_overflow.reserve(entries.size());
    for (const auto& [key, val] : entries) {
      merged_overflow.emplace(key, val);
    }
  }

  // Elementwise saturating add of tail counters. For any key absent from both
  // heavy sets and both overflow maps that ends up saturated in every row, its
  // true merged count is bounded by min_r max_{col: a+b>=kTailSat} (ua + ub).
  const uint64_t a_sat_bound =
      std::max<uint64_t>(kTailSat, tail_overflow_fallback_);
  const uint64_t b_sat_bound =
      std::max<uint64_t>(kTailSat, other.tail_overflow_fallback_);
  uint64_t min_row_sat_max = std::numeric_limits<uint64_t>::max();
  for (size_t r = 0; r < tail_depth_; ++r) {
    const size_t base = r * tail_width_;
    uint64_t row_sat_max = 0;
    for (size_t c = 0; c < tail_width_; ++c) {
      const uint16_t av = tail_counters_[base + c];
      const uint16_t bv = other.tail_counters_[base + c];
      const uint32_t sum = static_cast<uint32_t>(av) + bv;
      if (sum >= kTailSat) {
        tail_counters_[base + c] = kTailSat;
        const uint64_t ua = (av == kTailSat) ? a_sat_bound : av;
        const uint64_t ub = (bv == kTailSat) ? b_sat_bound : bv;
        row_sat_max = std::max(row_sat_max, SaturatingAddU64(ua, ub));
      } else {
        tail_counters_[base + c] = static_cast<uint16_t>(sum);
      }
    }
    min_row_sat_max = std::min(min_row_sat_max, row_sat_max);
  }

  tail_overflow_ = std::move(merged_overflow);
  tail_overflow_fallback_ =
      std::max({tail_overflow_fallback_, other.tail_overflow_fallback_,
                overflow_spill_fallback, min_row_sat_max});

  for (const auto& [key, count] : evicted) {
    EvictToTail(key, count);
  }
  return true;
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

std::optional<uint64_t> SublimeSketch::ExactHeavyCount(
    uint64_t key) const noexcept {
  const uint64_t h = Mix64(key);
  const size_t set_idx = static_cast<size_t>(h) & heavy_mask_;
  const HeavySet& set = heavy_sets_[set_idx];
  const uint8_t exact_mask = heavy_exact_[set_idx];
  for (size_t w = 0; w < kWays; ++w) {
    if (set.counts[w] != 0 && set.keys[w] == key) {
      if ((exact_mask & static_cast<uint8_t>(1U << w)) != 0) {
        return set.counts[w];
      }
      return std::nullopt;
    }
  }
  return std::nullopt;
}

size_t SublimeSketch::MemoryBytes() const noexcept {
  constexpr size_t kOverflowEntryBytes = (sizeof(uint64_t) * 2) + sizeof(void*);
  return sizeof(*this) + (heavy_sets_.capacity() * sizeof(HeavySet)) +
         (heavy_exact_.capacity() * sizeof(uint8_t)) +
         (tail_counters_.capacity() * sizeof(uint16_t)) +
         (tail_overflow_.bucket_count() * sizeof(void*)) +
         (tail_overflow_.size() * kOverflowEntryBytes);
}

}  // namespace tinylamb
