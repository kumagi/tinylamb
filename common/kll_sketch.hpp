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

#ifndef TINYLAMB_COMMON_KLL_SKETCH_HPP
#define TINYLAMB_COMMON_KLL_SKETCH_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <utility>
#include <vector>

namespace tinylamb {

// Randomized KLL Compactor Quantile Sketch
// (Karnin, Lang, Liberty, FOCS'16; Chen & Song, "Randomized Sketches for
// Quantile in LSM-tree Based Store", SIGMOD 2025).
//
// Maintains a hierarchy of exponentially-shrinking compactors (capacity at
// level h is max(floor, round(k * (2/3)^(H - 1 - h)))), with precomputed
// per-level thresholds and a 64-item level-0 batch buffer to amortize
// compaction overhead. Achieves O((1/eps) * sqrt(log(1/delta))) bounded space
// independent of stream length N, exact min/max endpoints, O(1) amortized
// updates, and associative merging across partitions or immutable storage
// blocks.
template <typename T, typename Compare = std::less<T>>
class KllSketch {
 public:
  static constexpr uint16_t kDefaultK = 200;

  explicit KllSketch(uint16_t k = kDefaultK, Compare comp = Compare{},
                     uint64_t seed = 0x9E3779B97F4A7C15ULL)
      : k_(std::max<uint16_t>(k, 8)), comp_(std::move(comp)), rng_state_(seed) {
    levels_.resize(1);
    RecomputeCaps();
    levels_[0].reserve(caps_[0]);
  }

  void Update(const T& item) {
    if (n_ == 0) [[unlikely]] {
      min_item_ = item;
      max_item_ = item;
    } else {
      if (comp_(item, min_item_)) [[unlikely]] {
        min_item_ = item;
      }
      if (comp_(max_item_, item)) [[unlikely]] {
        max_item_ = item;
      }
    }
    ++n_;
    levels_[0].push_back(item);
    ++total_retained_;
    if (levels_[0].size() >= caps_[0]) [[unlikely]] {
      Compress(/*full_scan=*/false);
    }
  }

  void Merge(const KllSketch& other) {
    if (other.n_ == 0) {
      return;
    }
    if (n_ == 0) {
      min_item_ = other.min_item_;
      max_item_ = other.max_item_;
    } else {
      if (comp_(other.min_item_, min_item_)) {
        min_item_ = other.min_item_;
      }
      if (comp_(max_item_, other.max_item_)) {
        max_item_ = other.max_item_;
      }
    }
    n_ += other.n_;
    if (other.levels_.size() > levels_.size()) {
      levels_.resize(other.levels_.size());
      RecomputeCaps();
    }
    for (size_t h = 0; h < other.levels_.size(); ++h) {
      levels_[h].insert(levels_[h].end(), other.levels_[h].begin(),
                        other.levels_[h].end());
      total_retained_ += other.levels_[h].size();
    }
    Compress(/*full_scan=*/true);
  }

  // Returns exact (min, max) and `num_buckets + 1` evenly spaced approximate
  // quantiles for normalized ranks i / num_buckets (i = 0..num_buckets).
  [[nodiscard]] std::vector<T> Quantiles(int64_t num_buckets) const {
    std::vector<T> out;
    if (n_ == 0 || num_buckets <= 0) {
      return out;
    }
    out.reserve(static_cast<size_t>(num_buckets) + 1);

    struct WeightedItem {
      const T* item;
      uint64_t weight;
    };
    std::vector<WeightedItem> cdf;
    cdf.reserve(total_retained_);
    uint64_t total_weight = 0;
    for (size_t h = 0; h < levels_.size(); ++h) {
      const uint64_t w = uint64_t{1} << h;
      for (const T& val : levels_[h]) {
        cdf.push_back(WeightedItem{.item = &val, .weight = w});
        total_weight += w;
      }
    }
    std::sort(cdf.begin(), cdf.end(),
              [this](const WeightedItem& a, const WeightedItem& b) {
                return comp_(*a.item, *b.item);
              });

    size_t idx = 0;
    uint64_t cum = cdf.empty() ? 0 : cdf[0].weight;
    for (int64_t i = 0; i <= num_buckets; ++i) {
      if (i == 0) {
        out.push_back(min_item_);
        continue;
      }
      if (i == num_buckets) {
        out.push_back(max_item_);
        continue;
      }
      const uint64_t target = static_cast<uint64_t>(
          (static_cast<long double>(i) * static_cast<long double>(total_weight)) /
          static_cast<long double>(num_buckets));
      while (idx + 1 < cdf.size() && cum <= target) {
        ++idx;
        cum += cdf[idx].weight;
      }
      out.push_back(*cdf[idx].item);
    }
    return out;
  }

  [[nodiscard]] T Quantile(double phi) const {
    if (n_ == 0) {
      return T{};
    }
    if (phi <= 0.0) {
      return min_item_;
    }
    if (phi >= 1.0) {
      return max_item_;
    }
    struct WeightedItem {
      const T* item;
      uint64_t weight;
    };
    std::vector<WeightedItem> cdf;
    cdf.reserve(total_retained_);
    uint64_t total_weight = 0;
    for (size_t h = 0; h < levels_.size(); ++h) {
      const uint64_t w = uint64_t{1} << h;
      for (const T& val : levels_[h]) {
        cdf.push_back(WeightedItem{.item = &val, .weight = w});
        total_weight += w;
      }
    }
    std::sort(cdf.begin(), cdf.end(),
              [this](const WeightedItem& a, const WeightedItem& b) {
                return comp_(*a.item, *b.item);
              });
    const uint64_t target = static_cast<uint64_t>(
        phi * static_cast<double>(total_weight));
    uint64_t cum = 0;
    for (const auto& wi : cdf) {
      cum += wi.weight;
      if (cum > target) {
        return *wi.item;
      }
    }
    return max_item_;
  }

  [[nodiscard]] uint64_t Count() const noexcept { return n_; }
  [[nodiscard]] size_t RetainedCount() const noexcept {
    return total_retained_;
  }
  [[nodiscard]] size_t NumLevels() const noexcept { return levels_.size(); }
  [[nodiscard]] const T& Min() const noexcept { return min_item_; }
  [[nodiscard]] const T& Max() const noexcept { return max_item_; }

 private:
  void RecomputeCaps() {
    const size_t H = levels_.size();
    caps_.resize(H);
    double cap = static_cast<double>(k_);
    for (size_t i = 0; i < H; ++i) {
      const size_t level = H - 1 - i;
      const size_t floor_cap = (level == 0) ? 64U : 8U;
      caps_[level] =
          std::max<size_t>(floor_cap, static_cast<size_t>(std::llround(cap)));
      cap *= (2.0 / 3.0);
    }
  }

  bool NextCoinFlip() noexcept {
    rng_state_ += 0x9E3779B97F4A7C15ULL;
    uint64_t z = rng_state_;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return ((z ^ (z >> 31)) & 1U) != 0;
  }

  void Compress(bool full_scan) {
    for (size_t h = 0; h < levels_.size(); ++h) {
      if (levels_[h].size() < caps_[h]) {
        if (!full_scan) {
          break;
        }
        continue;
      }
      if (h + 1 == levels_.size()) {
        levels_.emplace_back();
        RecomputeCaps();
      }
      auto& cur = levels_[h];
      auto& next = levels_[h + 1];
      std::sort(cur.begin(), cur.end(), comp_);

      const size_t sz = cur.size();
      const size_t pairs = sz / 2;
      const size_t parity = NextCoinFlip() ? 1U : 0U;
      next.reserve(next.size() + pairs);
      for (size_t i = 0; i < pairs; ++i) {
        next.push_back(std::move(cur[i * 2 + parity]));
      }
      if ((sz & 1U) != 0) {
        T leftover = std::move(cur.back());
        cur.clear();
        cur.push_back(std::move(leftover));
      } else {
        cur.clear();
      }
      total_retained_ -= pairs;
    }
  }

  uint16_t k_;
  Compare comp_;
  uint64_t rng_state_;
  uint64_t n_{0};
  size_t total_retained_{0};
  T min_item_{};
  T max_item_{};
  std::vector<std::vector<T>> levels_;
  std::vector<size_t> caps_;
};

// Observability & opt-out control (`TINYLAMB_DISABLE_KLL_QUANTILES=1`) for
// APPROX_QUANTILES streaming aggregation.
[[nodiscard]] bool KllQuantilesEnabled() noexcept;
[[nodiscard]] uint64_t KllQuantilesQueriesExecuted() noexcept;
void RecordKllQuantilesQuery() noexcept;
void ResetKllQuantilesStats() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_KLL_SKETCH_HPP
