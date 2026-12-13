/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_SCRATCH_ARENA_HPP
#define TINYLAMB_COMMON_SCRATCH_ARENA_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/container_util.hpp"

namespace tinylamb {

// Default high-water mark (256 KiB) for reusable scratch buffers/arenas so
// 32T/64T worker thread-local buffers stay warm for steady-state batches
// without retaining multi-MiB RSS spikes indefinitely.
inline constexpr size_t kDefaultScratchHighWaterMarkBytes = size_t{256} << 10;

// Reusable contiguous byte buffer with configurable high-water-mark shrink on
// Reset(). Intended for per-task or per-thread encoding, compression, and
// serialization scratch that must avoid both repeated malloc/free churn and
// unbounded RSS retention.
class ScratchBuffer {
 public:
  explicit ScratchBuffer(
      size_t high_water_mark_bytes = kDefaultScratchHighWaterMarkBytes) noexcept
      : high_water_mark_bytes_(high_water_mark_bytes) {}

  ScratchBuffer(const ScratchBuffer&) = delete;
  ScratchBuffer& operator=(const ScratchBuffer&) = delete;
  ScratchBuffer(ScratchBuffer&& other) noexcept
      : buf_(std::move(other.buf_)),
        high_water_mark_bytes_(other.high_water_mark_bytes_) {
    other.buf_.clear();
  }
  ScratchBuffer& operator=(ScratchBuffer&& other) noexcept {
    if (this != &other) {
      buf_ = std::move(other.buf_);
      high_water_mark_bytes_ = other.high_water_mark_bytes_;
      other.buf_.clear();
    }
    return *this;
  }
  ~ScratchBuffer() = default;

  // Ensures backing capacity for at least `bytes` using geometric growth. When
  // `bytes` fits within `high_water_mark_bytes_`, clamps doubling at the
  // high-water mark so Reset() does not unnecessarily evict a warm buffer.
  void Reserve(size_t bytes) {
    if (bytes <= buf_.capacity()) {
      return;
    }
    if (bytes <= high_water_mark_bytes_) {
      const size_t cap = buf_.capacity();
      const size_t doubled =
          cap > high_water_mark_bytes_ / 2 ? high_water_mark_bytes_ : cap * 2;
      const size_t target =
          std::min(high_water_mark_bytes_, std::max(bytes, doubled));
      buf_.reserve(target);
      return;
    }
    ReserveGeometric(buf_, bytes - buf_.size());
  }

  // Resizes the buffer to `bytes` (using geometric capacity growth) and returns
  // a mutable span over the active slice.
  [[nodiscard]] std::span<uint8_t> AcquireBytes(size_t bytes) {
    Reserve(bytes);
    buf_.resize(bytes);
    return {buf_.data(), buf_.size()};
  }

  // Resizes the buffer to hold `count` trivially copyable `T` elements (with
  // alignment guaranteed for types up to alignof(std::max_align_t), or
  // explicitly aligned inside the backing store for over-aligned types) and
  // starts element lifetimes.
  template <typename T>
    requires std::is_trivially_copyable_v<T> &&
             std::is_trivially_destructible_v<T>
  [[nodiscard]] std::span<T> AcquireTyped(size_t count) {
    if (count == 0) {
      buf_.clear();
      return {};
    }
    if (count > std::numeric_limits<size_t>::max() / sizeof(T)) {
      throw std::length_error("ScratchBuffer::AcquireTyped size overflow");
    }
    const size_t total_bytes = count * sizeof(T);
    constexpr size_t kAlign = alignof(T);
    const size_t extra_pad =
        kAlign > alignof(std::max_align_t) ? (kAlign - 1) : 0;
    if (extra_pad > std::numeric_limits<size_t>::max() - total_bytes) {
      throw std::length_error("ScratchBuffer::AcquireTyped alignment overflow");
    }
    const size_t needed = total_bytes + extra_pad;
    Reserve(needed);
    buf_.resize(needed);
    void* raw = buf_.data();
    size_t space = buf_.size();
    void* aligned = std::align(kAlign, total_bytes, raw, space);
    if (aligned == nullptr) {
      throw std::bad_alloc();
    }
    auto* typed = static_cast<T*>(aligned);
    std::uninitialized_default_construct_n(typed, count);
    return {typed, count};
  }

  // Clears logical size to 0. Retains backing capacity when within
  // `high_water_mark_bytes_`; frees oversized spikes without allocating.
  void Reset() noexcept {
    buf_.clear();
    if (buf_.capacity() > high_water_mark_bytes_) {
      std::vector<uint8_t>().swap(buf_);
    }
  }

  // Unconditionally releases all backing memory.
  void Release() noexcept { std::vector<uint8_t>().swap(buf_); }

  [[nodiscard]] uint8_t* Data() noexcept { return buf_.data(); }
  [[nodiscard]] const uint8_t* Data() const noexcept { return buf_.data(); }
  [[nodiscard]] size_t Size() const noexcept { return buf_.size(); }
  [[nodiscard]] size_t Capacity() const noexcept { return buf_.capacity(); }
  [[nodiscard]] size_t HighWaterMarkBytes() const noexcept {
    return high_water_mark_bytes_;
  }
  void SetHighWaterMarkBytes(size_t bytes) noexcept {
    high_water_mark_bytes_ = bytes;
    if (buf_.empty() && buf_.capacity() > high_water_mark_bytes_) {
      std::vector<uint8_t>().swap(buf_);
    }
  }
  [[nodiscard]] std::vector<uint8_t>& Storage() noexcept { return buf_; }
  [[nodiscard]] const std::vector<uint8_t>& Storage() const noexcept {
    return buf_;
  }

 private:
  std::vector<uint8_t> buf_;
  size_t high_water_mark_bytes_{kDefaultScratchHighWaterMarkBytes};
};

// Bump-pointer reusable scratch arena supporting multiple simultaneous byte and
// typed slices with pointer stability until Reset()/Release(). Keeps one
// primary slab up to `high_water_mark_bytes_` warm across Reset() cycles and
// releases overflow slabs automatically on Reset().
class ScratchArena {
 public:
  class ScopedReset {
   public:
    explicit ScopedReset(ScratchArena& arena) noexcept : arena_(arena) {}
    ScopedReset(const ScopedReset&) = delete;
    ScopedReset& operator=(const ScopedReset&) = delete;
    ScopedReset(ScopedReset&&) = delete;
    ScopedReset& operator=(ScopedReset&&) = delete;
    ~ScopedReset() noexcept { arena_.Reset(); }

   private:
    ScratchArena& arena_;
  };

  explicit ScratchArena(
      size_t high_water_mark_bytes = kDefaultScratchHighWaterMarkBytes) noexcept
      : high_water_mark_bytes_(high_water_mark_bytes) {}

  ScratchArena(const ScratchArena&) = delete;
  ScratchArena& operator=(const ScratchArena&) = delete;
  ScratchArena(ScratchArena&& other) noexcept
      : primary_(std::move(other.primary_)),
        overflow_slabs_(std::move(other.overflow_slabs_)),
        primary_offset_(std::exchange(other.primary_offset_, 0)),
        overflow_offset_(std::exchange(other.overflow_offset_, 0)),
        used_bytes_(std::exchange(other.used_bytes_, 0)),
        overflow_capacity_bytes_(
            std::exchange(other.overflow_capacity_bytes_, 0)),
        high_water_mark_bytes_(other.high_water_mark_bytes_) {}

  ScratchArena& operator=(ScratchArena&& other) noexcept {
    if (this != &other) {
      primary_ = std::move(other.primary_);
      overflow_slabs_ = std::move(other.overflow_slabs_);
      primary_offset_ = std::exchange(other.primary_offset_, 0);
      overflow_offset_ = std::exchange(other.overflow_offset_, 0);
      used_bytes_ = std::exchange(other.used_bytes_, 0);
      overflow_capacity_bytes_ =
          std::exchange(other.overflow_capacity_bytes_, 0);
      high_water_mark_bytes_ = other.high_water_mark_bytes_;
    }
    return *this;
  }
  ~ScratchArena() = default;

  [[nodiscard]] void* AllocateRaw(
      size_t bytes, size_t alignment = alignof(std::max_align_t)) {
    const size_t align = alignment == 0 ? 1 : alignment;
    if ((align & (align - 1)) != 0) {
      throw std::invalid_argument(
          "ScratchArena::AllocateRaw alignment must be a power of two");
    }
    if (bytes == 0) {
      return nullptr;
    }

    // Fast path: bump inside primary slab if it fits.
    if (void* ptr = TryBumpInSlab(primary_, primary_offset_, bytes, align);
        ptr != nullptr) {
      used_bytes_ += bytes;
      return ptr;
    }

    // If the primary slab is completely unused and this allocation fits within
    // the high-water mark, grow the primary slab (clamped to high-water mark)
    // so steady-state allocations stay inside the single reusable slab.
    const size_t pad_bound =
        align > alignof(std::max_align_t) ? (align - 1) : 0;
    if (pad_bound > std::numeric_limits<size_t>::max() - bytes) {
      throw std::length_error("ScratchArena::AllocateRaw alignment overflow");
    }
    const size_t worst_case = bytes + pad_bound;
    if (primary_offset_ == 0 && overflow_slabs_.empty() &&
        worst_case <= high_water_mark_bytes_) {
      size_t target = std::max<size_t>(kMinPrimarySlabBytes, worst_case);
      if (primary_.size() > 0 &&
          primary_.size() <= high_water_mark_bytes_ / 2) {
        target = std::max(target, primary_.size() * 2);
      }
      target = std::min(target, high_water_mark_bytes_);
      std::vector<uint8_t>(target).swap(primary_);
      if (void* ptr = TryBumpInSlab(primary_, primary_offset_, bytes, align);
          ptr != nullptr) {
        used_bytes_ += bytes;
        return ptr;
      }
    }

    // Try the most recent overflow slab before allocating a new one.
    if (!overflow_slabs_.empty()) {
      if (void* ptr = TryBumpInSlab(overflow_slabs_.back(), overflow_offset_,
                                    bytes, align);
          ptr != nullptr) {
        used_bytes_ += bytes;
        return ptr;
      }
    }

    // Allocate a new overflow slab sized to hold this request cleanly.
    const size_t prev_slab = overflow_slabs_.empty()
                                 ? primary_.size()
                                 : overflow_slabs_.back().size();
    const size_t doubled = prev_slab > std::numeric_limits<size_t>::max() / 2
                               ? worst_case
                               : prev_slab * 2;
    const size_t slab_bytes =
        std::max({worst_case, kMinPrimarySlabBytes,
                  std::min<size_t>(doubled, kMaxAutoGrowthSlabBytes)});
    std::vector<uint8_t> slab(slab_bytes);
    size_t slab_offset = 0;
    void* ptr = TryBumpInSlab(slab, slab_offset, bytes, align);
    if (ptr == nullptr) {
      throw std::bad_alloc();
    }
    const size_t cap = slab.capacity();
    overflow_slabs_.push_back(std::move(slab));
    overflow_offset_ = slab_offset;
    overflow_capacity_bytes_ += cap;
    used_bytes_ += bytes;
    return ptr;
  }

  [[nodiscard]] std::span<uint8_t> AllocateBytes(
      size_t bytes, size_t alignment = alignof(std::max_align_t)) {
    if (bytes == 0) {
      return {};
    }
    auto* ptr = static_cast<uint8_t*>(AllocateRaw(bytes, alignment));
    return {ptr, bytes};
  }

  template <typename T>
    requires std::is_trivially_destructible_v<T> &&
             std::is_default_constructible_v<T>
  [[nodiscard]] std::span<T> Allocate(size_t count) {
    if (count == 0) {
      return {};
    }
    if (count > std::numeric_limits<size_t>::max() / sizeof(T)) {
      throw std::length_error("ScratchArena::Allocate size overflow");
    }
    void* raw = AllocateRaw(count * sizeof(T), alignof(T));
    auto* typed = static_cast<T*>(raw);
    std::uninitialized_default_construct_n(typed, count);
    return {typed, count};
  }

  template <typename T>
    requires std::is_trivially_destructible_v<T> &&
             std::is_default_constructible_v<T>
  [[nodiscard]] std::span<T> AllocateZeroed(size_t count) {
    if (count == 0) {
      return {};
    }
    if (count > std::numeric_limits<size_t>::max() / sizeof(T)) {
      throw std::length_error("ScratchArena::AllocateZeroed size overflow");
    }
    void* raw = AllocateRaw(count * sizeof(T), alignof(T));
    auto* typed = static_cast<T*>(raw);
    std::uninitialized_value_construct_n(typed, count);
    return {typed, count};
  }

  // Rewinds all bump pointers to zero, freeing any overflow slabs and shrinking
  // the primary slab if it exceeds `high_water_mark_bytes_`.
  void Reset() noexcept {
    primary_offset_ = 0;
    overflow_offset_ = 0;
    used_bytes_ = 0;
    overflow_capacity_bytes_ = 0;
    std::vector<std::vector<uint8_t>>().swap(overflow_slabs_);
    if (primary_.capacity() > high_water_mark_bytes_) {
      std::vector<uint8_t>().swap(primary_);
    }
  }

  // Unconditionally releases both primary and overflow slabs back to the heap.
  void Release() noexcept {
    primary_offset_ = 0;
    overflow_offset_ = 0;
    used_bytes_ = 0;
    overflow_capacity_bytes_ = 0;
    std::vector<std::vector<uint8_t>>().swap(overflow_slabs_);
    std::vector<uint8_t>().swap(primary_);
  }

  [[nodiscard]] size_t UsedBytes() const noexcept { return used_bytes_; }
  [[nodiscard]] size_t CapacityBytes() const noexcept {
    return primary_.capacity() + overflow_capacity_bytes_;
  }
  [[nodiscard]] size_t PrimaryCapacityBytes() const noexcept {
    return primary_.capacity();
  }
  [[nodiscard]] size_t OverflowSlabCount() const noexcept {
    return overflow_slabs_.size();
  }
  [[nodiscard]] size_t HighWaterMarkBytes() const noexcept {
    return high_water_mark_bytes_;
  }
  void SetHighWaterMarkBytes(size_t bytes) noexcept {
    high_water_mark_bytes_ = bytes;
    if (used_bytes_ == 0 && primary_.capacity() > high_water_mark_bytes_) {
      std::vector<uint8_t>().swap(primary_);
    }
  }

 private:
  static constexpr size_t kMinPrimarySlabBytes = size_t{4} << 10;
  static constexpr size_t kMaxAutoGrowthSlabBytes = size_t{4} << 20;

  static void* TryBumpInSlab(std::vector<uint8_t>& slab, size_t& offset,
                             size_t bytes, size_t align) noexcept {
    if (offset >= slab.size()) {
      return nullptr;
    }
    void* cur = slab.data() + offset;
    size_t space = slab.size() - offset;
    void* aligned = std::align(align, bytes, cur, space);
    if (aligned == nullptr) {
      return nullptr;
    }
    offset = static_cast<size_t>(static_cast<uint8_t*>(aligned) - slab.data()) +
             bytes;
    return aligned;
  }

  std::vector<uint8_t> primary_;
  std::vector<std::vector<uint8_t>> overflow_slabs_;
  size_t primary_offset_{0};
  size_t overflow_offset_{0};
  size_t used_bytes_{0};
  size_t overflow_capacity_bytes_{0};
  size_t high_water_mark_bytes_{kDefaultScratchHighWaterMarkBytes};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SCRATCH_ARENA_HPP
