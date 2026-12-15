/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP
#define TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/hash.hpp"

namespace tinylamb {

[[nodiscard]] bool IsDynamicFlatFilterEnabled() noexcept;

// Dynamic Flat Filter (SIGMOD'26): cache-aligned 8-slot fingerprint buckets
// with MSB prefix routing (`h >> (64 - depth)`), in-place directory doubling,
// and a bounded overflow table (degrades to saturated pass-through on OOM).
class DynamicFlatFilter {
 public:
  static constexpr size_t kSlotsPerBucket = 8;
  static constexpr uint8_t kMaxDoublings = 7;
  static constexpr size_t kDefaultMaxMemoryBytes = size_t{16} * 1024 * 1024;
  static constexpr size_t kMaxOverflowEntries = 4096;
  static constexpr size_t kMaxOverflowTableSlots = 8192;

  explicit DynamicFlatFilter(size_t initial_expected_keys = 8192,
                             size_t max_memory_bytes = kDefaultMaxMemoryBytes,
                             bool deduplicate = true);

  void Insert(uint64_t key);
  [[nodiscard]] bool Contains(uint64_t key) const noexcept;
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
    return (static_cast<uint64_t>(b) << 16U) | static_cast<uint64_t>(fp);
  }
  [[nodiscard]] size_t BucketIndex(uint64_t h) const noexcept {
    return static_cast<size_t>(h >> (64U - depth_));
  }
  // Bit 0 == 1 marks an occupied slot (0 == empty).
  [[nodiscard]] uint16_t Fingerprint(uint64_t h) const noexcept {
    const auto raw = static_cast<uint16_t>(h >> (48U - depth_));
    return static_cast<uint16_t>((raw & valid_fp_mask_) | 1U);
  }
  [[nodiscard]] bool CanDouble() const noexcept {
    return !saturated_ && doublings_ < kMaxDoublings && depth_ < 28 &&
           buckets_.size() <= (max_memory_bytes_ / (2 * sizeof(Bucket)));
  }

  void MarkSaturated() noexcept;
  [[nodiscard]] bool FindOverflowSlot(uint64_t tag,
                                      size_t* idx_out) const noexcept;
  [[nodiscard]] bool OverflowContains(uint32_t b, uint16_t fp) const noexcept {
    size_t idx = 0;
    return FindOverflowSlot(PackOverflowTag(b, fp), &idx);
  }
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
  std::vector<uint64_t> overflow_table_;
  size_t overflow_count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_DYNAMIC_FLAT_FILTER_HPP
