/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif
#if defined(__AVX2__)
#include <immintrin.h>
#endif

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

// Streams one 64-byte cache line from `src` (64B-aligned) to `dst`. Uses
// non-temporal stores when `dst` satisfies the ISA alignment requirement
// (AVX2 32B, SSE2/AArch64 16B); otherwise falls back to `std::memcpy`.
// Returns true iff a non-temporal store was issued (caller must fence).
[[nodiscard]] inline bool StreamStoreLine64(void* dst,
                                            const void* src) noexcept {
  const auto addr = reinterpret_cast<uintptr_t>(dst);
#if defined(__AVX2__)
  if ((addr & 31U) == 0U) {
    const auto* s = static_cast<const char*>(src);
    auto* d = static_cast<char*>(dst);
    const __m256i v0 = _mm256_load_si256(reinterpret_cast<const __m256i*>(s));
    const __m256i v1 =
        _mm256_load_si256(reinterpret_cast<const __m256i*>(s + 32));
    _mm256_stream_si256(reinterpret_cast<__m256i*>(d), v0);
    _mm256_stream_si256(reinterpret_cast<__m256i*>(d + 32), v1);
    return true;
  }
#elif defined(__SSE2__)
  if ((addr & 15U) == 0U) {
    const auto* s = static_cast<const char*>(src);
    auto* d = static_cast<char*>(dst);
    for (size_t off = 0; off < 64; off += 16) {
      const __m128i v =
          _mm_load_si128(reinterpret_cast<const __m128i*>(s + off));
      _mm_stream_si128(reinterpret_cast<__m128i*>(d + off), v);
    }
    return true;
  }
#elif defined(__aarch64__)
  if ((addr & 15U) == 0U) {
    using Vec128 = uint64_t __attribute__((vector_size(16)));
    const auto* s = static_cast<const Vec128*>(src);
    auto* d = static_cast<Vec128*>(dst);
    __builtin_nontemporal_store(s[0], d + 0);
    __builtin_nontemporal_store(s[1], d + 1);
    __builtin_nontemporal_store(s[2], d + 2);
    __builtin_nontemporal_store(s[3], d + 3);
    return true;
  }
#else
  (void)addr;
#endif
  std::memcpy(dst, src, SwcPolicy::kCacheLineBytes);
  return false;
}

inline void StreamStoreFence() noexcept {
#if defined(__SSE2__)
  _mm_sfence();
#else
  std::atomic_thread_fence(std::memory_order_release);
#endif
}

// Per-destination 64-byte (one cache line) Software Write Combining buffer for
// radix partition scatter into a pre-allocated contiguous output array.
// Flushes deterministically on line fill, explicit FlushAll()/FlushRange(), and
// destruction (covering yield, spill, error return, and publish).
template <typename T, size_t kFanout>
class SwcPartitionScatter {
 public:
  static constexpr size_t kCacheLineBytes = SwcPolicy::kCacheLineBytes;
  static constexpr size_t kSlots = kCacheLineBytes / sizeof(T);
  static_assert(sizeof(T) > 0 && kCacheLineBytes % sizeof(T) == 0);
  static_assert(kSlots > 0);
  static_assert(kFanout > 0);

  SwcPartitionScatter(T* dst, size_t* offsets,
                      bool use_nt_stores = false) noexcept
      : dst_(dst), offsets_(offsets), use_nt_stores_(use_nt_stores) {}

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
      if (use_nt_stores_) {
        if (StreamStoreLine64(dst_ + offsets_[bucket], line.values.data())) {
          used_nt_ = true;
        }
      } else {
        std::memcpy(dst_ + offsets_[bucket], line.values.data(),
                    kSlots * sizeof(T));
      }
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

  void FlushRange(size_t active_fanout) noexcept {
    if (!lines_) {
      return;
    }
    const size_t limit = active_fanout < kFanout ? active_fanout : kFanout;
    for (size_t b = 0; b < limit; ++b) {
      FlushBucket(b);
    }
    if (used_nt_) {
      StreamStoreFence();
      used_nt_ = false;
    }
  }

  void FlushAll() noexcept { FlushRange(kFanout); }

  [[nodiscard]] bool UsedNonTemporalStores() const noexcept { return used_nt_; }

 private:
  struct alignas(kCacheLineBytes) Line {
    std::array<T, kSlots> values{};
  };
  static_assert(sizeof(Line) == kCacheLineBytes);

  T* dst_{nullptr};
  size_t* offsets_{nullptr};
  bool use_nt_stores_{false};
  bool used_nt_{false};
  std::unique_ptr<Line[]> lines_;
  std::array<uint8_t, kFanout> counts_{};
};

}  // namespace tinylamb::ooc

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
