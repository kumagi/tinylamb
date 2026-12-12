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

#ifndef TINYLAMB_COMMON_SUBLIME_SKETCH_HPP
#define TINYLAMB_COMMON_SUBLIME_SKETCH_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tinylamb {

// Standard Count-Min Sketch (baseline for apples-to-apples comparison at equal
// memory budget).
class CountMinSketch {
 public:
  CountMinSketch(size_t width_pow2, size_t depth = 4);

  void Update(uint64_t key, uint64_t delta = 1) noexcept;
  [[nodiscard]] uint64_t Estimate(uint64_t key) const noexcept;
  [[nodiscard]] size_t MemoryBytes() const noexcept;
  void Clear() noexcept;

 private:
  static inline uint64_t MixHash(uint64_t key, uint64_t seed) noexcept;

  size_t width_{0};
  size_t mask_{0};
  size_t depth_{4};
  std::vector<uint64_t> counters_;
};

// Sublime: Sublinear Error & Space for Unbounded Skewed Streams
// (Eslami, Bercea, Pagh, Dayan — SIGMOD 2026 Best Research Paper Honorable
// Mention).
//
// Decouples heavy hitters from tail keys in unbounded skewed streams using a
// cache-line-aligned 4-way set-associative heavy-hitter filter in front of a
// compact 16-bit conservative-update Count-Min tail sketch:
// - Hot keys hit the 4-way heavy-hitter filter directly (1 cache-line probe,
//   zero pollution of the tail sketch).
// - Because heavy hitters are isolated in 64-bit counters, the tail sketch only
//   stores small cold-key counts in 16-bit counters (4x wider than 64-bit CMS
//   at the same byte budget, with exact overflow spillover for unbounded
//   streams so Estimate(k) >= true_freq(k) always holds).
// - Hysteresis-guarded promotion prevents ping-pong thrashing between heavy
//   hitters and noisy tail collisions.
class SublimeSketch {
 public:
  struct Options {
    // Total memory budget in bytes (split between heavy-hitter filter and tail
    // sketch). Default: 32 KiB.
    size_t memory_budget_bytes{32768};
    // Fraction of memory allocated to the 4-way heavy-hitter filter (0.05..0.5).
    double heavy_fraction{0.25};
    // Number of hash rows in the tail sketch (1..4).
    size_t tail_depth{4};
  };

  SublimeSketch();
  explicit SublimeSketch(Options options);

  void Update(uint64_t key, uint64_t delta = 1) noexcept;
  [[nodiscard]] uint64_t Estimate(uint64_t key) const noexcept;

  // Returns up to k highest-count keys currently tracked in the heavy-hitter
  // filter, sorted descending by estimated count.
  [[nodiscard]] std::vector<std::pair<uint64_t, uint64_t>> TopK(size_t k) const;

  [[nodiscard]] size_t MemoryBytes() const noexcept;
  [[nodiscard]] size_t HeavyCapacity() const noexcept {
    return heavy_sets_.size() * kWays;
  }
  [[nodiscard]] size_t TailWidth() const noexcept { return tail_width_; }
  void Clear() noexcept;

 private:
  static constexpr size_t kWays = 4;
  static constexpr uint16_t kTailSat = 0xFFFFU;

  struct alignas(64) HeavySet {
    std::array<uint64_t, kWays> keys{};
    std::array<uint64_t, kWays> counts{};
  };

  static inline uint64_t Mix64(uint64_t x) noexcept;
  inline size_t TailCol(uint64_t hash, size_t row) const noexcept;
  void EvictToTail(uint64_t key, uint64_t count) noexcept;
  uint64_t UpdateTailConservative(uint64_t key, uint64_t hash,
                                  uint64_t delta) noexcept;
  [[nodiscard]] uint64_t QueryTail(uint64_t key, uint64_t hash) const noexcept;

  size_t heavy_mask_{0};
  std::vector<HeavySet> heavy_sets_;
  size_t tail_width_{0};
  size_t tail_depth_{4};
  std::vector<uint16_t> tail_counters_;
  std::unordered_map<uint64_t, uint64_t> tail_overflow_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SUBLIME_SKETCH_HPP
