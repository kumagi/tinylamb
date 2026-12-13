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

#ifndef TINYLAMB_COMMON_GRAFITE_FILTER_HPP
#define TINYLAMB_COMMON_GRAFITE_FILTER_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace tinylamb {

// SIGMOD 2024: Grafite Optimal Range Filter
// (Marco Costa, Paolo Ferragina, Giorgio Vinciguerra,
//  "Grafite: Taming Adversarial Queries with Optimal Range Filters",
//  Proc. ACM Manag. Data 2(1), 2024, arXiv:2311.15380).
//
// Maps signed int64 keys via an order-preserving bijection and a randomized
// locality-preserving hash h(u) = (u + r) mod 2^L (with L = ceil(log2 n) + b),
// then stores the sorted unique hashes in an Elias-Fano succinct array (~b + 2
// bits/key). Guarantees ZERO false negatives for all point and range queries
// [lo, hi] across [INT64_MIN, INT64_MAX] and achieves provably optimal
// worst-case FPR <= (hi - lo + 1) / 2^b even under adversarial correlated
// queries clustered near existing keys.
class GrafiteFilter {
 public:
  static constexpr uint8_t kDefaultExtraBits = 8;

  // Builds an immutable Grafite range filter over `keys`.
  // `extra_bits` controls the precision parameter b (default 8 -> ~10.1 bpk,
  // point FPR <= 1/256 ~ 0.39%). `seed` randomizes the locality-preserving
  // shift r (defeating adversarial correlated queries).
  [[nodiscard]] static std::shared_ptr<const GrafiteFilter> Build(
      std::span<const int64_t> keys, uint8_t extra_bits = kDefaultExtraBits,
      uint64_t seed = 0x9E3779B97F4A7C15ULL);

  // Returns false iff NO key in [lo, hi] (inclusive) can exist in the filter.
  // Guaranteed zero false negatives.
  [[nodiscard]] bool MayContainRange(int64_t lo, int64_t hi) const noexcept;

  // Point lookup convenience wrapper (equivalent to MayContainRange(k, k)).
  [[nodiscard]] bool MayContain(int64_t key) const noexcept {
    return MayContainRange(key, key);
  }

  [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
  [[nodiscard]] size_t KeyCount() const noexcept { return count_; }
  [[nodiscard]] size_t SizeBytes() const noexcept;

  // Opt-out via TINYLAMB_DISABLE_GRAFITE_FILTER=1.
  [[nodiscard]] static bool Enabled() noexcept;

  // Process-wide observability counters for tests and telemetry.
  static void RecordFilterBuilt() noexcept;
  static void RecordBlockPruned() noexcept;
  [[nodiscard]] static uint64_t FiltersBuilt() noexcept;
  [[nodiscard]] static uint64_t BlocksPruned() noexcept;
  static void ResetStats() noexcept;

 private:
  static constexpr size_t kSelect0Step = 64;

  [[nodiscard]] static uint64_t ToOrderPreserving(int64_t key) noexcept {
    return static_cast<uint64_t>(key) ^ (uint64_t{1} << 63U);
  }

  [[nodiscard]] uint64_t GetLow(size_t idx) const noexcept;
  [[nodiscard]] size_t Select0(size_t zero_idx) const noexcept;
  [[nodiscard]] std::optional<uint64_t> Successor(uint64_t target) const noexcept;

  size_t count_{0};
  uint8_t universe_bits_{0};  // L in [1, 64]
  uint8_t low_bits_{0};       // l in [0, 63]
  uint64_t mask_l_{0};        // (1 << L) - 1, or ~0ULL when L == 64
  uint64_t low_mask_{0};      // (1 << low_bits_) - 1
  uint64_t shift_{0};         // random shift r
  uint64_t min_hash_{0};
  uint64_t max_hash_{0};
  size_t upper_num_bits_{0};
  std::vector<uint64_t> upper_bits_;
  std::vector<uint32_t> select0_samples_;
  std::vector<uint64_t> lower_bits_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_GRAFITE_FILTER_HPP
