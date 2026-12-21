/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_SUBLIME_SKETCH_HPP
#define TINYLAMB_COMMON_SUBLIME_SKETCH_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tinylamb {

// SublimeSketch (SIGMOD'26): 4-way heavy-hitter set-associative filter +
// 16-bit conservative-update Count-Min tail sketch + exact overflow map
// (preserves Estimate(k) >= true_freq(k)).
class SublimeSketch {
 public:
  struct Options {
    size_t memory_budget_bytes{32768};
    double heavy_fraction{0.25};
    size_t tail_depth{4};
    size_t max_overflow_entries{0};  // 0 => derived from budget in [64, 65536]
  };

  SublimeSketch();
  explicit SublimeSketch(Options options);

  void Update(uint64_t key, uint64_t delta = 1);
  // Merges |other| into *this, preserving Estimate(k) >= true_freq(k) even
  // across uint16_t tail saturation. Returns false without modifying *this if
  // heavy/tail dimensions differ.
  bool Merge(const SublimeSketch& other);
  [[nodiscard]] uint64_t Estimate(uint64_t key) const noexcept;
  // Returns the exact count of |key| iff it resides in the heavy filter and
  // was never promoted from the tail, merged with a non-zero tail estimate or
  // inexact slot, or saturated at UINT64_MAX.
  [[nodiscard]] std::optional<uint64_t> ExactHeavyCount(
      uint64_t key) const noexcept;

  [[nodiscard]] size_t MemoryBytes() const noexcept;
  [[nodiscard]] size_t HeavyCapacity() const noexcept {
    return heavy_sets_.size() * kWays;
  }
  [[nodiscard]] size_t TailWidth() const noexcept { return tail_width_; }
  [[nodiscard]] size_t MaxOverflowEntries() const noexcept {
    return max_overflow_entries_;
  }

 private:
  static constexpr size_t kWays = 4;
  static constexpr uint16_t kTailSat = 0xFFFFU;

  struct alignas(64) HeavySet {
    std::array<uint64_t, kWays> keys{};
    std::array<uint64_t, kWays> counts{};
  };
  static_assert(sizeof(HeavySet) == 64);

  static inline uint64_t Mix64(uint64_t x) noexcept;
  inline size_t TailCol(uint64_t hash, size_t row) const noexcept;
  void EvictToTail(uint64_t key, uint64_t count);
  uint64_t RecordTailOverflow(uint64_t key, uint16_t min_val, uint64_t delta);
  uint64_t UpdateTailConservative(uint64_t key, uint64_t hash, uint64_t delta);
  [[nodiscard]] uint64_t QueryTail(uint64_t key, uint64_t hash) const noexcept;

  size_t heavy_mask_{0};
  std::vector<HeavySet> heavy_sets_;
  // 4-bit exactness mask per HeavySet (kept out-of-line so HeavySet stays 64B).
  std::vector<uint8_t> heavy_exact_;
  size_t tail_width_{0};
  size_t tail_depth_{4};
  size_t max_overflow_entries_{0};
  std::vector<uint16_t> tail_counters_;
  std::unordered_map<uint64_t, uint64_t> tail_overflow_;
  uint64_t tail_overflow_fallback_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SUBLIME_SKETCH_HPP
