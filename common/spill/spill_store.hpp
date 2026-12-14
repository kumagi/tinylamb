/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_SPILL_SPILL_STORE_HPP
#define TINYLAMB_COMMON_SPILL_SPILL_STORE_HPP

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb {

using SpillSegmentId = uint64_t;
inline constexpr SpillSegmentId kInvalidSpillSegmentId = 0;

struct SpillStoreOptions {
  // Optional directory for unlinked spill backing files. When empty AND
  // `temp_dir_set` is false, reads `TINYLAMB_TEMP_DIR` if set, otherwise
  // uses OS temporary directory.
  std::filesystem::path temp_dir;
  // T2066: Set to true when the caller intentionally supplied `temp_dir`.
  // The value is then honoured verbatim — an empty string means "current
  // working directory" instead of being silently folded into "unspecified"
  // and re-pointed at TINYLAMB_TEMP_DIR / OS temp by a config wrapper that
  // passed "" for a missing setting.
  bool temp_dir_set{false};
  // Optional explicit temp limit in bytes. When 0 and `use_global_temp_limit`
  // is true, reads `ProcessMemoryBudget::Global().TempLimitBytes()`.
  size_t temp_limit_bytes{0};
  bool use_global_temp_limit{true};
  // Number of independent temp-file stripes (each with its own mutex, lazy fd,
  // and free-extent pool) to eliminate single-inode kernel i_rwsem contention
  // under high concurrency. Clamped to [1, SpillStore::kMaxStripeCount].
  size_t stripe_count{8};
};

struct SpillStoreStats {
  uint64_t bytes_written{0};
  uint64_t bytes_read{0};
  uint64_t current_active_bytes{0};
  uint64_t peak_active_bytes{0};
  // Sum of backing file lengths across stripes and its peak, including
  // uncommitted bytes written by a failed append until the stripe truncates.
  uint64_t physical_file_bytes{0};
  uint64_t peak_physical_file_bytes{0};
  uint64_t segments_created{0};
  uint64_t segments_dropped{0};
  uint64_t live_segments{0};
  uint64_t blocks_reused{0};
  int open_fds{0};
};

// Block-multiplexed temporary storage manager (ADR 0005, CMN-02 multi-stripe).
//
// Uses at most `stripe_count` (default 8, clamped to [1, 16]) open file
// descriptors for unlinked temp files regardless of how many logical spill
// segments (partitions, sorted runs, hash buckets) exist simultaneously. Each
// stripe's descriptor is opened lazily by the first Append mapped to that
// stripe (`segment_id % stripe_count`) and kept until store destruction. When
// a stripe becomes empty, its backing file is normally truncated to zero (a
// failed best-effort truncation may leave stale bytes). Space from dropped
// segments is recycled at 64 KiB block granularity via an extent-coalesced
// free list, and contiguous runs up to 1 MiB (16 blocks) are coalesced into a
// single Pwrite/Pread syscall.
class SpillStore {
 public:
  static constexpr size_t kBlockSize = 64ULL * 1024ULL;
  static constexpr size_t kDefaultStripeCount = 8;
  static constexpr size_t kMaxStripeCount = 16;
  static constexpr size_t kMaxCoalesceBlocks = 16;
  static constexpr size_t kMaxCoalesceBytes = kMaxCoalesceBlocks * kBlockSize;

  explicit SpillStore(SpillStoreOptions options = {});
  // Waits for in-flight Read() and Append() calls across all stripes to finish
  // before tearing down stripe mutexes, segment maps, and backing fds, so
  // operations running unlocked PreadAll/PwriteAll can always complete their
  // bookkeeping. Starting a *new* operation on a store whose destruction has
  // begun is still the caller's bug; guard that with
  // LifetimeToken()/DropSegmentIfAlive.
  ~SpillStore();

  SpillStore(const SpillStore&) = delete;
  SpillStore& operator=(const SpillStore&) = delete;
  SpillStore(SpillStore&&) = delete;
  SpillStore& operator=(SpillStore&&) = delete;

  // Allocates a new logical spill segment without opening files or reserving
  // disk blocks until data is actually appended.
  [[nodiscard]] StatusOr<SpillSegmentId> AllocateSegment();

  // Releases all blocks owned by `id` back to its stripe's free-extent pool.
  // Safe to call with `kInvalidSpillSegmentId` or an already-dropped ID.
  void DropSegment(SpillSegmentId id) noexcept;

  // Appends `len` bytes to logical segment `id`. Checks aggregate temp-space
  // limits before reserving new blocks and rolls back newly reserved blocks on
  // any I/O or disk-space error.
  [[nodiscard]] Status Append(SpillSegmentId id, const void* data, size_t len);

  // Reads exactly `len` bytes from logical segment `id` starting at `offset`.
  // Safe for concurrent readers on finalized segments. A concurrent
  // DropSegment/Clear defers block reclamation until in-flight reads finish,
  // so a read never observes reused blocks or a truncated file.
  [[nodiscard]] Status Read(SpillSegmentId id, uint64_t offset, void* dst,
                            size_t len) const;

  // Best-effort kernel page-cache release for completed blocks strictly before
  // `up_to_offset` in segment `id`.
  void ReleaseSegmentPageCache(SpillSegmentId id, uint64_t up_to_offset) const;

  [[nodiscard]] StatusOr<uint64_t> SegmentSize(SpillSegmentId id) const;

  // Drops every segment across all stripes; each stripe's backing file is
  // truncated once no writes/reads on that stripe are in progress.
  void Clear() noexcept;

  [[nodiscard]] SpillStoreStats Stats() const;
  // A return value of zero means temporary storage has no configured limit.
  [[nodiscard]] size_t EffectiveTempLimitBytes() const noexcept;
  [[nodiscard]] size_t StripeCount() const noexcept { return stripe_count_; }

  // Total blocks handed to platform::AdviseDontNeed since construction.
  // Read-path advises are deduplicated per segment lifetime (#1094);
  // Append may advise completed blocks once earlier. Tests pin the
  // O(1)-per-block bound on sequential reads.
  [[nodiscard]] uint64_t AdviseDontNeedCalls() const noexcept {
    return advise_calls_.load(std::memory_order_relaxed);
  }
  // Number of physical coalesced Pwrite / Pread operations issued since
  // construction (test/telemetry hook to verify contiguous block coalescing).
  [[nodiscard]] uint64_t PhysicalWriteOps() const noexcept {
    return physical_write_ops_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t PhysicalReadOps() const noexcept {
    return physical_read_ops_.load(std::memory_order_relaxed);
  }

  struct LifetimeAnchor {
    mutable std::shared_mutex mu;
    SpillStore* store{nullptr};
  };
  using LifetimeTokenHandle = std::weak_ptr<const LifetimeAnchor>;

  [[nodiscard]] LifetimeTokenHandle LifetimeToken() const noexcept {
    return alive_anchor_;
  }
  static void DropSegmentIfAlive(SpillStore* store,
                                 const LifetimeTokenHandle& token,
                                 SpillSegmentId id) noexcept {
    if (store == nullptr || id == kInvalidSpillSegmentId) {
      return;
    }
    const auto anchor = token.lock();
    if (!anchor) {
      return;
    }
    std::shared_lock lk(anchor->mu);
    if (anchor->store == store) {
      store->DropSegment(id);
    }
  }

 private:
  struct FreeExtent {
    uint32_t start{0};
    uint32_t count{0};
  };

  struct SegmentState {
    std::vector<uint32_t> blocks;
    uint64_t logical_bytes{0};
    bool write_in_progress{false};
    bool pending_drop{false};
    // Number of in-flight operations that copied this segment's block numbers
    // into a plan and are still using them outside stripe.mu (Read()'s
    // PreadAll and ReleaseSegmentPageCache()'s AdviseDontNeed).
    // DropSegment/Clear/Append must not return these blocks to the free pool
    // (or truncate the stripe file) until the count reaches zero, or a reader
    // would see another segment's rewritten bytes and a stale hint could evict
    // its pages. Guarded by stripe.mu.
    mutable size_t active_reads{0};
    // Count of blocks already handed to AdviseDontNeed by
    // ReleaseSegmentPageCache; each block is advised at most once per
    // segment lifetime (O(1) amortized syscalls instead of O(B^2) on
    // sequential reads). Guarded by stripe.mu.
    mutable size_t advised_blocks{0};
  };

  struct alignas(64) Stripe {
    mutable std::mutex mu;
    mutable std::condition_variable reads_done_cv;
    // Read() and Append() calls on this stripe that released `mu` for
    // PreadAll/PwriteAll/AdviseDontNeed and have not yet finished bookkeeping.
    mutable size_t active_reads_total{0};
    size_t active_writes_total{0};
    bool destroying{false};
    int fd{-1};
    uint32_t next_block_index{0};
    uint64_t active_blocks{0};
    // Blocks that could not be pushed back onto `free_extents` on OOM during
    // noexcept cleanup. They remain unreferenced by any segment, still occupy
    // temp-file space until this stripe drains and truncates, and count toward
    // the aggregate temp-space limit alongside `active_blocks`.
    uint64_t leaked_blocks{0};
    uint64_t free_block_count{0};
    uint64_t current_active_bytes{0};
    uint64_t physical_file_bytes{0};
    uint64_t segments_created{0};
    uint64_t segments_dropped{0};
    uint64_t live_segments{0};
    uint64_t blocks_reused{0};
    std::vector<FreeExtent> free_extents;
    std::unordered_map<SpillSegmentId, SegmentState> segments;
  };

  Stripe& StripeFor(SpillSegmentId id) noexcept {
    return stripes_[static_cast<size_t>(id % stripe_count_)];
  }
  const Stripe& StripeFor(SpillSegmentId id) const noexcept {
    return stripes_[static_cast<size_t>(id % stripe_count_)];
  }

  [[nodiscard]] Status EnsureFileOpenLocked(Stripe& stripe);
  void ReturnBlocksLocked(Stripe& stripe,
                          const std::vector<uint32_t>& blocks) noexcept;
  void MaybeTruncateWhenEmptyLocked(Stripe& stripe) noexcept;
  void RecordStripePhysicalExtentLocked(Stripe& stripe,
                                        uint64_t written_extent) noexcept;
  void ReleaseGlobalTempBytes(uint64_t bytes) noexcept;

  SpillStoreOptions options_;
  size_t stripe_count_{kDefaultStripeCount};
  std::unique_ptr<Stripe[]> stripes_;

  alignas(64) std::atomic<SpillSegmentId> next_segment_id_{1};
  alignas(64) std::atomic<uint64_t> total_accounted_blocks_{0};
  alignas(64) std::atomic<uint64_t> peak_active_bytes_{0};
  alignas(64) std::atomic<uint64_t> total_physical_bytes_{0};
  alignas(64) std::atomic<uint64_t> peak_physical_file_bytes_{0};
  alignas(64) std::atomic<uint64_t> global_temp_reserved_bytes_{0};
  alignas(64) std::atomic<uint64_t> bytes_written_{0};
  alignas(64) mutable std::atomic<uint64_t> bytes_read_{0};
  alignas(64) mutable std::atomic<uint64_t> advise_calls_{0};
  alignas(64) mutable std::atomic<uint64_t> physical_write_ops_{0};
  alignas(64) mutable std::atomic<uint64_t> physical_read_ops_{0};

  std::shared_ptr<LifetimeAnchor> alive_anchor_{
      std::make_shared<LifetimeAnchor>()};
};

// Buffered sequential writer onto one `SpillStore` segment.
// Holds at most `buffer_bytes` of staging RAM (configurable so high-fanout
// partitioners remain strictly within small operator budgets, while callers
// with ample budget can pass larger multi-block sizes up to
// `SpillStore::kMaxCoalesceBytes` for coalesced writes). Drops the segment
// automatically on destruction if destroyed before `Finish()`.
class SpillSegmentWriter {
 public:
  explicit SpillSegmentWriter(SpillStore* store,
                              size_t buffer_bytes = SpillStore::kBlockSize);
  ~SpillSegmentWriter();

  SpillSegmentWriter(const SpillSegmentWriter&) = delete;
  SpillSegmentWriter& operator=(const SpillSegmentWriter&) = delete;
  SpillSegmentWriter(SpillSegmentWriter&& other) noexcept;
  SpillSegmentWriter& operator=(SpillSegmentWriter&& other) noexcept;

  // Allocates the underlying logical segment if not yet open.
  [[nodiscard]] Status EnsureOpen();

  // Appends arbitrary bytes; lazily allocates the backing segment on first
  // write if desired.
  [[nodiscard]] Status Write(const void* data, size_t len);
  [[nodiscard]] Status Write(std::string_view sv) {
    return Write(sv.data(), sv.size());
  }

  template <typename T>
  [[nodiscard]] Status WritePod(const T& val) {
    return Write(&val, sizeof(T));
  }

  // Flushes buffered staging bytes to `SpillStore`.
  [[nodiscard]] Status Flush();

  // Flushes remaining bytes and transfers ownership of the completed
  // `SpillSegmentId` to the caller. A zero-byte store returns
  // `kInvalidSpillSegmentId` unless keep_empty is true (the default).
  [[nodiscard]] StatusOr<SpillSegmentId> Finish(bool keep_empty = true);

  // Explicit cleanup discarding buffered data and dropping any opened segment.
  // Returns void by design: abort is best-effort teardown with no failure
  // channel — callers must not look for a Status to check.
  void Abort() noexcept;

  [[nodiscard]] SpillSegmentId SegmentId() const noexcept { return id_; }
  // Logical (persisted + still-buffered) byte offset in the segment. Used by
  // callers as the seek offset for a chunk just handed to Write(), so it must
  // remain stable while a flush is retried; `bytes_written_` itself counts
  // only bytes a successful Append persisted.
  [[nodiscard]] uint64_t BytesWritten() const noexcept {
    return bytes_written_ + buffer_.size();
  }

 private:
  SpillStore* store_{nullptr};
  SpillStore::LifetimeTokenHandle store_alive_;
  size_t buffer_capacity_{SpillStore::kBlockSize};
  SpillSegmentId id_{kInvalidSpillSegmentId};
  std::vector<uint8_t> buffer_;
  uint64_t bytes_written_{0};
  bool finished_{false};
};

// Buffered sequential reader over one `SpillStore` segment (the caller decides
// when the segment is sealed). Uses at most `buffer_bytes` of read-ahead RAM
// (supports multi-block read-ahead up to `SpillStore::kMaxCoalesceBytes` and
// beyond seamlessly) and releases completed kernel page-cache blocks
// progressively.
class SpillSegmentReader {
 public:
  SpillSegmentReader(const SpillStore* store, SpillSegmentId id,
                     size_t buffer_bytes = SpillStore::kBlockSize);

  [[nodiscard]] Status Open();
  [[nodiscard]] Status Seek(uint64_t offset);
  [[nodiscard]] Status ReadExact(void* dst, size_t len);
  [[nodiscard]] StatusOr<size_t> ReadUpTo(void* dst, size_t len);

  template <typename T>
  [[nodiscard]] Status ReadPod(T* out) {
    return ReadExact(out, sizeof(T));
  }

  [[nodiscard]] uint64_t Offset() const noexcept { return cursor_; }
  [[nodiscard]] uint64_t TotalSize() const noexcept { return total_size_; }
  [[nodiscard]] bool Eof() const noexcept {
    return opened_ && cursor_ >= total_size_;
  }
  [[nodiscard]] uint64_t Remaining() const noexcept {
    return cursor_ < total_size_ ? (total_size_ - cursor_) : 0;
  }

 private:
  [[nodiscard]] Status Refill();

  const SpillStore* store_{nullptr};
  // Guard against outliving the store (the writer has the same token).
  SpillStore::LifetimeTokenHandle store_alive_;
  SpillSegmentId id_{kInvalidSpillSegmentId};
  size_t buffer_capacity_{SpillStore::kBlockSize};
  uint64_t total_size_{0};
  uint64_t cursor_{0};
  uint64_t buf_start_{0};
  size_t buf_pos_{0};
  size_t buf_len_{0};
  uint64_t last_advised_offset_{0};
  std::vector<uint8_t> buffer_;
  bool opened_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SPILL_SPILL_STORE_HPP
