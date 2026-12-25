/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>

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

// Shared L8b 64-byte SWC radix scatter helper over physical row indices for
// columnar TileView spill (`RecursivePartitioner`, `GraceBucketRef`).
// Rows with `bucket_ids[i] == kSwcSkipBucket` are skipped (e.g., Grace bloom
// filter rejections). `counts_out` and `cursor_buf` must each hold at least
// `fanout + 1` elements; `scattered_out` must hold at least `bucket_ids.size()`
// elements. Returns total kept rows written into `scattered_out`.
inline constexpr size_t kMaxSwcRadixFanout = 64;
inline constexpr size_t kSwcRadixMinRows = 128;
inline constexpr size_t kSwcRadixNtThresholdBytes = size_t{4} << 20;
inline constexpr uint32_t kSwcSkipBucket = std::numeric_limits<uint32_t>::max();

[[nodiscard]] inline size_t ScatterRowIndicesWithSwc(
    size_t fanout, std::span<const uint32_t> bucket_ids,
    std::span<const uint32_t> phys_rows, QueryMemoryGrant* grant,
    size_t* counts_out, size_t* cursor_buf, uint32_t* scattered_out,
    bool* used_swc_out = nullptr) noexcept {
  if (used_swc_out != nullptr) *used_swc_out = false;
  if (fanout == 0 || bucket_ids.empty() ||
      phys_rows.size() < bucket_ids.size() || counts_out == nullptr ||
      cursor_buf == nullptr || scattered_out == nullptr) {
    if (counts_out != nullptr && fanout > 0) {
      std::fill_n(counts_out, fanout + 1, size_t{0});
    }
    return 0;
  }
  const size_t n = bucket_ids.size();
  std::fill_n(counts_out, fanout + 1, size_t{0});
  size_t kept = 0;
  for (size_t i = 0; i < n; ++i) {
    const uint32_t b = bucket_ids[i];
    if (b == kSwcSkipBucket || b >= fanout) continue;
    ++counts_out[b + 1];
    ++kept;
  }
  if (kept == 0) {
    return 0;
  }
  for (size_t b = 0; b < fanout; ++b) {
    counts_out[b + 1] += counts_out[b];
  }
  std::copy_n(counts_out, fanout + 1, cursor_buf);

  bool used_swc = false;
  if (fanout <= kMaxSwcRadixFanout && kept >= kSwcRadixMinRows) {
    std::optional<QueryMemoryGrant::LocalBatchCache> swc_cache;
    if (SwcPolicy::TryReserve(1, fanout, grant, &swc_cache)) {
      const bool use_nt = kept * sizeof(uint32_t) >= kSwcRadixNtThresholdBytes;
      SwcPartitionScatter<uint32_t, kMaxSwcRadixFanout> swc(scattered_out,
                                                            cursor_buf, use_nt);
      if (swc.Init()) {
        for (size_t i = 0; i < n; ++i) {
          const uint32_t b = bucket_ids[i];
          if (b == kSwcSkipBucket || b >= fanout) continue;
          swc.Push(b, phys_rows[i]);
        }
        swc.FlushRange(fanout);
        used_swc = true;
      }
    }
  }
  if (!used_swc) {
    for (size_t i = 0; i < n; ++i) {
      const uint32_t b = bucket_ids[i];
      if (b == kSwcSkipBucket || b >= fanout) continue;
      scattered_out[cursor_buf[b]++] = phys_rows[i];
    }
  }
  if (used_swc_out != nullptr) *used_swc_out = used_swc;
  return kept;
}

}  // namespace tinylamb::ooc

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_SWC_BUFFER_HPP
