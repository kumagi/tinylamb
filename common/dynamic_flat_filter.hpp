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

#ifndef TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP
#define TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/hash.hpp"

namespace tinylamb {

// Opt-in gate: returns true only when TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER is
// set to a truthy value and TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER is not set to
// a truthy value.
[[nodiscard]] bool IsDynamicFlatFilterEnabled() noexcept;

// Dynamic Flat Filter (DFF): A Unified Framework for Scalable and Stable
// Fingerprint-Based Filters (Yang Du, Shankui Ji, He Huang, et al. — SIGMOD
// 2026).
//
// Maintains a single flat array of cache-aligned 8-slot fingerprint buckets
// (16 bytes/bucket, 4 buckets per 64B cache line) so every point query checks
// a SINGLE flat bucket instead of probing a chain of sub-filters:
// - Uses MSB prefix routing (`bucket = hash >> (64 - depth)`) combined with
//   prefix-embedded fingerprints so doubling from 2^depth to 2^(depth+1)
//   splits each bucket in place using ONLY stored fingerprints (no original
//   keys required).
// - Supports O(1) dynamic Insert, Delete, and Contains with 0% false negatives
//   and bounded worst-case insertion latency (no cuckoo eviction cascades).
class DynamicFlatFilter {
 public:
  static constexpr size_t kSlotsPerBucket = 8;
  static constexpr uint8_t kMaxDoublings = 7;
  // Hard default upper bound on flat directory memory (16 MiB) so pathological
  // or unbounded streaming builds cannot OOM the process.
  static constexpr size_t kDefaultMaxMemoryBytes = size_t{16} * 1024 * 1024;
  // Upper bound on entries in the O(1) open-addressed overflow table before
  // transitioning to `saturated_` (sound pass-through, 0% false negatives).
  static constexpr size_t kMaxOverflowEntries = 4096;
  static constexpr size_t kMaxOverflowTableSlots = 8192;

  explicit DynamicFlatFilter(size_t initial_expected_keys = 8192,
                             size_t max_memory_bytes = kDefaultMaxMemoryBytes,
                             bool deduplicate = true);

  // Inserts `key`, dynamically doubling the flat bucket directory in place if
  // load exceeds target utilization (without needing previously inserted keys).
  // In deduplicate mode (default, sound for insert-only filters), duplicate
  // fingerprints in the same bucket are skipped so repeated keys never trigger
  // spurious doublings or overflow.
  void Insert(uint64_t key);

  // Returns true if `key` may be present (0% false negatives).
  [[nodiscard]] bool Contains(uint64_t key) const noexcept;

  // Deletes one matching fingerprint for `key`. Returns true if removed.
  // Callers that rely on multiset deletion semantics must construct with
  // `deduplicate = false`.
  bool Delete(uint64_t key) noexcept;

  [[nodiscard]] size_t Size() const noexcept { return count_; }
  [[nodiscard]] size_t BucketCount() const noexcept { return buckets_.size(); }
  [[nodiscard]] size_t OverflowCount() const noexcept {
    return overflow_count_;
  }
  [[nodiscard]] uint8_t Doublings() const noexcept { return doublings_; }
  [[nodiscard]] bool Saturated() const noexcept { return saturated_; }
  [[nodiscard]] size_t MaxMemoryBytes() const noexcept {
    return max_memory_bytes_;
  }
  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return sizeof(*this) + (buckets_.capacity() * sizeof(Bucket)) +
           (overflow_table_.capacity() * sizeof(uint64_t));
  }

 private:
  struct alignas(16) Bucket {
    std::array<uint16_t, kSlotsPerBucket> slots{};
  };

  static uint64_t Mix64(uint64_t x) noexcept {
    return SplitMix64Finalizer(x ^ 0x9e3779b97f4a7c15ULL);
  }

  [[nodiscard]] static uint64_t PackOverflowTag(uint32_t b,
                                                uint16_t fp) noexcept {
    // Bit 0 of `fp` is always 1, so a packed tag is never 0 (empty sentinel).
    return (static_cast<uint64_t>(b) << 16U) | static_cast<uint64_t>(fp);
  }

  [[nodiscard]] size_t BucketIndex(uint64_t h) const noexcept {
    return static_cast<size_t>(h >> (64U - depth_));
  }

  // Extracts the active fingerprint masked to the currently valid MSB bits
  // plus bit 0 = 1 (occupied sentinel; 0 always means empty).
  [[nodiscard]] uint16_t Fingerprint(uint64_t h) const noexcept {
    const auto raw = static_cast<uint16_t>(h >> (48U - depth_));
    return static_cast<uint16_t>((raw & valid_fp_mask_) | 1U);
  }

  [[nodiscard]] bool CanDouble() const noexcept {
    return !saturated_ && doublings_ < kMaxDoublings && depth_ < 28 &&
           buckets_.size() <= (max_memory_bytes_ / (2 * sizeof(Bucket)));
  }

  void MarkSaturated() noexcept;
  [[nodiscard]] bool OverflowContains(uint32_t b, uint16_t fp) const noexcept;
  bool OverflowInsert(uint32_t b, uint16_t fp);
  bool OverflowDelete(uint32_t b, uint16_t fp) noexcept;
  void DoubleDirectory();

  uint8_t depth_{10};
  uint8_t doublings_{0};
  uint16_t valid_fp_mask_{0xFFFFU};
  bool deduplicate_{true};
  bool saturated_{false};
  size_t max_memory_bytes_{kDefaultMaxMemoryBytes};
  size_t count_{0};
  std::vector<Bucket> buckets_;
  // Bounded O(1) open-addressed overflow hash table storing PackOverflowTag(b,
  // fp) entries (0 = empty). Capped at kMaxOverflowEntries to prevent O(N^2)
  // probe degradation or unbounded memory growth.
  std::vector<uint64_t> overflow_table_;
  size_t overflow_count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP
