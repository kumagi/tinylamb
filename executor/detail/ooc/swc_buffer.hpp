/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>

#include "common/query_grant.hpp"

namespace tinylamb::ooc {

// Budget check for per-worker 64-byte Software Write Combining (SWC) buffers
// used by radix scatter passes (`wave_e_design.md` §2.3 L8b).
struct SwcPolicy {
  static constexpr size_t kCacheLineBytes = 64;
  static constexpr size_t kMaxUngrantedBytes = size_t{1} << 20;

  static bool TryReserve(
      size_t workers, size_t fanout, QueryMemoryGrant* grant,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache_out) noexcept {
    if (workers == 0 || fanout == 0 ||
        fanout > std::numeric_limits<size_t>::max() / kCacheLineBytes) {
      return false;
    }
    const size_t per_worker = fanout * kCacheLineBytes;
    if (workers > std::numeric_limits<size_t>::max() / per_worker) {
      return false;
    }
    const size_t total_bytes = workers * per_worker;
    if (grant == nullptr) {
      return total_bytes <= kMaxUngrantedBytes;
    }
    cache_out->emplace(grant, /*refill_bytes=*/0);
    if (!(*cache_out)->Reserve(total_bytes)) {
      cache_out->reset();
      return false;
    }
    return true;
  }
};

// Per-destination 64-byte (one cache line) Software Write Combining buffer for
// radix partition scatter into a pre-allocated contiguous output array.
// Flushes deterministically on line fill, explicit FlushAll(), and destruction
// (covering yield, spill, error return, and publish).
template <typename T, size_t kFanout>
class SwcPartitionScatter {
 public:
  static constexpr size_t kCacheLineBytes = SwcPolicy::kCacheLineBytes;
  static constexpr size_t kSlots = kCacheLineBytes / sizeof(T);
  static_assert(sizeof(T) > 0 && kCacheLineBytes % sizeof(T) == 0);
  static_assert(kSlots > 0);
  static_assert(kFanout > 0);

  SwcPartitionScatter(T* dst, size_t* offsets) noexcept
      : dst_(dst), offsets_(offsets) {}

  SwcPartitionScatter(const SwcPartitionScatter&) = delete;
  SwcPartitionScatter& operator=(const SwcPartitionScatter&) = delete;
  SwcPartitionScatter(SwcPartitionScatter&&) = delete;
  SwcPartitionScatter& operator=(SwcPartitionScatter&&) = delete;

  ~SwcPartitionScatter() noexcept { FlushAll(); }

  // Allocates the cache-line buffer array without throwing; returns false so
  // callers fall back to direct writes under OOM.
  [[nodiscard]] bool Init() noexcept {
    if (dst_ == nullptr || offsets_ == nullptr) {
      return false;
    }
    lines_.reset(new (std::nothrow) Line[kFanout]);
    if (!lines_) {
      return false;
    }
    counts_.fill(0);
    return true;
  }

  void Push(size_t bucket, const T& value) noexcept {
    Line& line = lines_[bucket];
    size_t c = counts_[bucket];
    line.values[c++] = value;
    if (c == kSlots) {
      std::memcpy(dst_ + offsets_[bucket], line.values.data(),
                  kSlots * sizeof(T));
      offsets_[bucket] += kSlots;
      counts_[bucket] = 0;
    } else {
      counts_[bucket] = static_cast<uint8_t>(c);
    }
  }

  void FlushBucket(size_t bucket) noexcept {
    if (!lines_) {
      return;
    }
    const size_t c = counts_[bucket];
    if (c == 0) {
      return;
    }
    std::memcpy(dst_ + offsets_[bucket], lines_[bucket].values.data(),
                c * sizeof(T));
    offsets_[bucket] += c;
    counts_[bucket] = 0;
  }

  void FlushAll() noexcept {
    if (!lines_) {
      return;
    }
    for (size_t b = 0; b < kFanout; ++b) {
      FlushBucket(b);
    }
  }

 private:
  struct alignas(kCacheLineBytes) Line {
    std::array<T, kSlots> values{};
  };
  static_assert(sizeof(Line) == kCacheLineBytes);

  T* dst_{nullptr};
  size_t* offsets_{nullptr};
  std::unique_ptr<Line[]> lines_;
  std::array<uint8_t, kFanout> counts_{};
};

}  // namespace tinylamb::ooc

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
