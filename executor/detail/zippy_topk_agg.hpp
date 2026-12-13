/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace tinylamb::relational_detail::partitioned_detail {

// PVLDB 2024 "Zippy: Cache-Efficient Top-k Aggregation over High Cardinality
// Large Datasets" (Siddiqui et al.).
//
// Single-pass L1-cache-resident (~80 KB) branchless exact Top-K aggregator for
// single integer/date group keys with monotone non-negative aggregates
// (`COUNT(*)` or non-negative `SUM(INT64)`):
//   - Direct-mapped hot table (`kHotSlots = 4096`, 16-byte interleaved
//     `{key, agg}` slots = 64 KB) admits keys until `kHotCap` (1024) without
//     ever evicting. Every admitted hot key holds its 100% exact aggregate.
//   - Every non-admitted (cold) key accumulates into a fixed `kColdBuckets =
//     2048` upper-bound sketch (`cold_upper_`, 16 KB). Because hot keys are
//     never evicted and all increments are >= 0, every cold key's true
//     aggregate is <= `cold_upper_[b] <= max(cold_upper_)`.
//   - Steady-state frozen batch loops (`AddCountBatch`, `AddSumBatch`) are
//     branchless (`CSEL` target selection between `&hot_[slot].agg` and
//     `&cold_upper_[b]`) with deferred sign-bit overflow detection, eliminating
//     branch mispredictions on mixed hot/cold streams.
//   - Exactness certificate: if `!cold_used_` (every distinct key was
//     admitted), OR if at least `topk_cap` hot groups have non-null aggregates
//     and the `topk_cap`-th largest aggregate `tau` satisfies `tau >
//     max(cold_upper_)`, then every true Top-K group (including all ties at
//     `tau`) is guaranteed to be in `hot_` with its exact aggregate.
class ZippyTopKAggregator {
 public:
  static constexpr size_t kHotSlots = 4096;
  static constexpr size_t kHotMask = kHotSlots - 1;
  static constexpr size_t kHotPairMask = kHotMask & ~size_t{1};
  static constexpr size_t kHotCap = 1024;
  static constexpr size_t kColdBuckets = 2048;
  static constexpr size_t kColdMask = kColdBuckets - 1;
  static constexpr int64_t kEmptyKey = std::numeric_limits<int64_t>::min();

  struct alignas(16) HotSlot {
    int64_t key{kEmptyKey};
    int64_t agg{0};
  };

  struct Entry {
    bool key_is_null{false};
    bool agg_is_null{false};
    int64_t key{0};
    int64_t agg{0};
  };

  ZippyTopKAggregator() { Reset(); }

  void Reset() noexcept;

  // COUNT(*) updates (increment = 1).
  void AddCount(int64_t key) noexcept;
  void AddNullKeyCount() noexcept;
  void AddCountBatch(const int64_t* keys, size_t n) noexcept;

  // SUM(INT64) updates. Negative values or signed int64 overflow set
  // `invalid_ = true` so the caller cleanly falls back.
  void AddSum(int64_t key, int64_t val) noexcept;
  void AddNullValKey(int64_t key) noexcept;
  void AddNullKeySum(int64_t val) noexcept;
  void AddNullKeyNullVal() noexcept;
  void AddSumBatch(const int64_t* keys, const int64_t* vals, size_t n) noexcept;

  bool TryExtractExactTopK(size_t topk_cap, std::vector<Entry>* out,
                           int64_t* out_tau = nullptr) const;

  [[nodiscard]] bool IsInvalid() const noexcept { return invalid_; }
  [[nodiscard]] bool IsFrozen() const noexcept { return frozen_; }
  [[nodiscard]] size_t HotCount() const noexcept { return hot_count_; }
  [[nodiscard]] int64_t MaxColdUpper() const noexcept;

 private:
  static uint64_t FastHash(uint64_t x) noexcept {
    x *= 0x9e3779b97f4a7c15ULL;
    return x ^ (x >> 32);
  }

  void AddColdHash(uint64_t h, int64_t val) noexcept;

  std::array<HotSlot, kHotSlots> hot_{};
  std::array<int64_t, kColdBuckets> cold_upper_{};
  // Only consulted when `saw_null_val_` is true; 1 = slot has non-null agg.
  std::array<uint8_t, kHotSlots> hot_has_val_{};

  size_t hot_count_{0};
  bool frozen_{false};
  bool cold_used_{false};
  bool invalid_{false};
  bool saw_null_val_{false};

  bool has_min_key_{false};
  bool min_key_has_val_{false};
  int64_t min_key_agg_{0};

  bool has_null_key_{false};
  bool null_key_has_val_{false};
  int64_t null_key_agg_{0};
};

// Opt-in gate: Zippy runs single-threaded over the full input and is disabled
// by default so it does not preempt parallel Top-K paths. Enable with
// `TINYLAMB_ENABLE_ZIPPY_TOPK=1` (overridden by
// `TINYLAMB_DISABLE_ZIPPY_TOPK=1`).
bool IsZippyTopKEnabled() noexcept;

uint64_t ZippyTopKActivationsForTest() noexcept;
void RecordZippyTopKActivation() noexcept;
void ResetZippyTopKActivationsForTest() noexcept;

}  // namespace tinylamb::relational_detail::partitioned_detail
