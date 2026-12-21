/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATS_XBOUND_SKETCH_HPP
#define TINYLAMB_TABLE_STATS_XBOUND_SKETCH_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace tinylamb::stats {

// Compact KMV / Theta Sketch (k = 64 smallest 64-bit hashes, <= 512 bytes)
// supporting exact parallel merge, unbiased NDV estimation, Theta intersection
// cardinality, and xBound (PVLDB 2025) join lower-bound estimation.
class ThetaSketch {
 public:
  static constexpr size_t kDefaultK = 64;

  explicit ThetaSketch(size_t k = kDefaultK) : k_(std::max<size_t>(2, k)) {}

  // SplitMix64 mixer so sequential integer keys are uniformly hashed.
  static uint64_t MixHash(uint64_t x) noexcept {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  }

  void ObserveHash(uint64_t h) {
    if (h == std::numeric_limits<uint64_t>::max()) {
      h = std::numeric_limits<uint64_t>::max() - 1;
    }
    if (hashes_.size() == k_ && h >= hashes_.back()) {
      return;
    }
    auto it = std::lower_bound(hashes_.begin(), hashes_.end(), h);
    if (it != hashes_.end() && *it == h) {
      return;  // Already tracked.
    }
    hashes_.insert(it, h);
    if (hashes_.size() > k_) {
      theta_ = hashes_.back();
      hashes_.pop_back();
    }
  }

  void ObserveKey(uint64_t raw_key) { ObserveHash(MixHash(raw_key)); }

  void Merge(const ThetaSketch& other) {
    if (other.hashes_.empty()) {
      return;
    }
    const uint64_t min_theta = std::min(theta_, other.theta_);
    std::vector<uint64_t> merged;
    merged.reserve(std::min(k_, hashes_.size() + other.hashes_.size()));
    size_t i = 0, j = 0;
    while ((i < hashes_.size() || j < other.hashes_.size()) &&
           merged.size() < k_) {
      uint64_t next = 0;
      if (i < hashes_.size() &&
          (j == other.hashes_.size() || hashes_[i] < other.hashes_[j])) {
        next = hashes_[i++];
      } else if (j < other.hashes_.size() &&
                 (i == hashes_.size() || other.hashes_[j] < hashes_[i])) {
        next = other.hashes_[j++];
      } else {
        next = hashes_[i];
        ++i;
        ++j;
      }
      if (next >= min_theta) {
        break;
      }
      if (merged.empty() || merged.back() != next) {
        merged.push_back(next);
      }
    }
    if (merged.size() == k_ &&
        (i < hashes_.size() || j < other.hashes_.size())) {
      uint64_t next_bound = min_theta;
      if (i < hashes_.size()) next_bound = std::min(next_bound, hashes_[i]);
      if (j < other.hashes_.size()) {
        next_bound = std::min(next_bound, other.hashes_[j]);
      }
      theta_ = next_bound;
    } else {
      theta_ = min_theta;
    }
    hashes_ = std::move(merged);
  }

  [[nodiscard]] bool Empty() const noexcept { return hashes_.empty(); }
  [[nodiscard]] size_t Size() const noexcept { return hashes_.size(); }
  [[nodiscard]] uint64_t Theta() const noexcept { return theta_; }
  [[nodiscard]] const std::vector<uint64_t>& Hashes() const noexcept {
    return hashes_;
  }

  [[nodiscard]] double EstimateDistinct() const noexcept {
    if (hashes_.empty()) {
      return 0.0;
    }
    if (theta_ == std::numeric_limits<uint64_t>::max()) {
      return static_cast<double>(hashes_.size());
    }
    const double p = static_cast<double>(theta_) /
                     static_cast<double>(std::numeric_limits<uint64_t>::max());
    if (p <= 0.0) {
      return static_cast<double>(hashes_.size());
    }
    return static_cast<double>(hashes_.size()) / p;
  }

  // Theta-sketch intersection NDV estimate: |A ∩ B|.
  [[nodiscard]] static double EstimateIntersectionDistinct(
      const ThetaSketch& a, const ThetaSketch& b) noexcept {
    if (a.Empty() || b.Empty()) {
      return 0.0;
    }
    const uint64_t t = std::min(a.theta_, b.theta_);
    size_t i = 0, j = 0, common = 0;
    while (i < a.hashes_.size() && j < b.hashes_.size()) {
      const uint64_t ha = a.hashes_[i];
      const uint64_t hb = b.hashes_[j];
      if (ha >= t || hb >= t) {
        break;
      }
      if (ha < hb) {
        ++i;
      } else if (hb < ha) {
        ++j;
      } else {
        ++common;
        ++i;
        ++j;
      }
    }
    if (common == 0) {
      return 0.0;
    }
    if (t == std::numeric_limits<uint64_t>::max()) {
      return static_cast<double>(common);
    }
    const double p = static_cast<double>(t) /
                     static_cast<double>(std::numeric_limits<uint64_t>::max());
    return p > 0.0 ? static_cast<double>(common) / p : 0.0;
  }

  // xBound (PVLDB 2025) conservative lower bound on equi-join matches using
  // Theta-sketch domain overlap and average per-key multiplicities.
  [[nodiscard]] static double EstimateJoinLowerBound(const ThetaSketch& a,
                                                     const ThetaSketch& b,
                                                     double left_nn,
                                                     double right_nn) noexcept {
    if (left_nn <= 0.0 || right_nn <= 0.0) {
      return 0.0;
    }
    const double inter_ndv = EstimateIntersectionDistinct(a, b);
    if (inter_ndv <= 0.0) {
      return 0.0;
    }
    const double ndv_a = std::max(1.0, a.EstimateDistinct());
    const double ndv_b = std::max(1.0, b.EstimateDistinct());
    // Each matched distinct key produces at least 1 row; scale conservatively
    // by min average multiplicity when both sides are dense.
    const double avg_a = std::max(1.0, left_nn / ndv_a);
    const double avg_b = std::max(1.0, right_nn / ndv_b);
    return std::min(left_nn * right_nn, inter_ndv * std::min(avg_a, avg_b));
  }

  bool operator==(const ThetaSketch& other) const noexcept {
    return k_ == other.k_ && theta_ == other.theta_ && hashes_ == other.hashes_;
  }

 private:
  size_t k_{kDefaultK};
  uint64_t theta_{std::numeric_limits<uint64_t>::max()};
  std::vector<uint64_t> hashes_;
};

}  // namespace tinylamb::stats

#endif  // TINYLAMB_TABLE_STATS_XBOUND_SKETCH_HPP
