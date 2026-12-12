/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_RELATIONAL_ORDER_DOMAIN_HPP
#define TINYLAMB_EXECUTOR_RELATIONAL_ORDER_DOMAIN_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <utility>

namespace tinylamb::relational_detail {

// Mergeable bounds for a strided bitmap. The gcd of the gaps within each
// slice and the distance between their minima is the gcd for the union.
struct OrderKeyDomain {
  int64_t low{std::numeric_limits<int64_t>::max()};
  int64_t high{std::numeric_limits<int64_t>::min()};
  uint64_t stride{0};
  size_t count{0};

  void Observe(int64_t key) noexcept {
    if (count != 0 && stride != 1) {
      stride = std::gcd(stride, Distance(key, low));
    }
    low = std::min(low, key);
    high = std::max(high, key);
    ++count;
  }
  void Merge(const OrderKeyDomain& other) noexcept {
    if (other.count == 0) {
      return;
    }
    if (count == 0) {
      *this = other;
      return;
    }
    stride = std::gcd(std::gcd(stride, other.stride), Distance(low, other.low));
    low = std::min(low, other.low);
    high = std::max(high, other.high);
    count += other.count;
  }
  [[nodiscard]] uint64_t Words() const noexcept {
    if (count == 0) {
      return 0;
    }
    // Divide before rounding so the full signed range cannot wrap.
    return ((Distance(low, high) / std::max<uint64_t>(stride, 1)) / 64) + 1;
  }

 private:
  static uint64_t Distance(int64_t a, int64_t b) noexcept {
    return static_cast<uint64_t>(std::max(a, b)) -
           static_cast<uint64_t>(std::min(a, b));
  }
};

// Summary of one or more disjoint runs of a single order. Before the
// first late supplier we retain an arbitrary supplier for the distinct
// test. Afterwards retain only the late supplier. A second distinct late
// supplier permanently disqualifies the order. Zero denotes an empty slot.
struct OrderWitness {
  static constexpr uint64_t kMultiple = uint64_t{1} << 63;
  static constexpr uint64_t kRejected = ~uint64_t{0};
  static constexpr uint64_t kMaxCount = (uint64_t{1} << 31) - 2;

  uint64_t bits{0};

  [[nodiscard]] int64_t Supplier() const noexcept {
    return static_cast<int64_t>(static_cast<uint32_t>(bits)) - 1;
  }
  [[nodiscard]] uint64_t LateCount() const noexcept {
    return (bits & ~kMultiple) >> 32;
  }
  [[nodiscard]] bool Qualifies() const noexcept {
    return bits != kRejected && (bits & kMultiple) != 0 && LateCount() != 0;
  }
  // False requests the full-width fallback. The caller joins all writers
  // before reading any of the final summaries.
  bool MergeRun(int64_t supplier, uint64_t late_count, bool multiple,
                bool multiple_late) noexcept {
    std::atomic_ref<uint64_t> slot(bits);
    if (multiple_late) {
      slot.store(kRejected, std::memory_order_relaxed);
      return true;
    }
    if (supplier < 0 ||
        std::cmp_greater_equal(supplier,
                               std::numeric_limits<uint32_t>::max()) ||
        late_count > kMaxCount) {
      return false;
    }
    OrderWitness prev{slot.load(std::memory_order_relaxed)};
    while (prev.bits != kRejected) {
      const bool different = prev.bits != 0 && prev.Supplier() != supplier;
      const bool conflict =
          different && prev.LateCount() != 0 && late_count != 0;
      const uint64_t count = prev.LateCount() + late_count;
      if (count > kMaxCount) {
        return false;
      }
      const uint64_t retained =
          static_cast<uint64_t>(prev.LateCount() != 0U ? prev.Supplier()
                                                       : supplier) +
          1;
      const uint64_t next =
          conflict ? kRejected
                   : retained | (count << 32) | (prev.bits & kMultiple) |
                         ((different || multiple) ? kMultiple : 0);
      if (slot.compare_exchange_weak(prev.bits, next,
                                     std::memory_order_relaxed)) {
        break;
      }
    }
    return true;
  }
};

}  // namespace tinylamb::relational_detail
#endif
