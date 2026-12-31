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
  std::filesystem::path temp_dir;
  // T2066: honor an explicit temp_dir verbatim (even "" -> cwd).
  bool temp_dir_set{false};
  size_t temp_limit_bytes{0};
  bool use_global_temp_limit{true};
  // Clamped to [1, SpillStore::kMaxStripeCount].
  size_t stripe_count{8};
};

struct SpillStoreStats {
  uint64_t bytes_written{0};
  uint64_t bytes_read{0};
  uint64_t current_active_bytes{0};
  uint64_t peak_active_bytes{0};
  uint64_t physical_file_bytes{0};
  uint64_t peak_physical_file_bytes{0};
  uint64_t segments_created{0};
  uint64_t segments_dropped{0};
  uint64_t live_segments{0};
  uint64_t blocks_reused{0};
  int open_fds{0};
};

// Block-multiplexed temporary storage manager (ADR 0005, CMN-02 multi-stripe).
class SpillStore {  // NOLINT(clang-analyzer-optin.performance.Padding)
 public:
  static constexpr size_t kBlockSize = 64ULL * 1024ULL;
  static constexpr size_t kDefaultStripeCount = 8;
  static constexpr size_t kMaxStripeCount = 16;
  static constexpr size_t kMaxCoalesceBlocks = 16;
  static constexpr size_t kMaxCoalesceBytes = kMaxCoalesceBlocks * kBlockSize;
  static constexpr size_t kWriteAdviseWindowBlocks = 64;
  static constexpr size_t kWriteAdviseWindowBytes =
      kWriteAdviseWindowBlocks * kBlockSize;

  explicit SpillStore(SpillStoreOptions options = {});
  ~SpillStore();

  SpillStore(const SpillStore&) = delete;
  SpillStore& operator=(const SpillStore&) = delete;
  SpillStore(SpillStore&&) = delete;
  SpillStore& operator=(SpillStore&&) = delete;

  [[nodiscard]] StatusOr<SpillSegmentId> AllocateSegment();
  void DropSegment(SpillSegmentId id) noexcept;
  [[nodiscard]] Status Append(SpillSegmentId id, const void* data, size_t len);
  [[nodiscard]] Status Read(SpillSegmentId id, uint64_t offset, void* dst,
                            size_t len) const;
  void ReleaseSegmentPageCache(SpillSegmentId id, uint64_t up_to_offset) const;
  [[nodiscard]] StatusOr<uint64_t> SegmentSize(SpillSegmentId id) const;
  void Clear() noexcept;

  [[nodiscard]] SpillStoreStats Stats() const;
  [[nodiscard]] size_t EffectiveTempLimitBytes() const noexcept;
  [[nodiscard]] size_t StripeCount() const noexcept { return stripe_count_; }
  [[nodiscard]] uint64_t AdviseDontNeedCalls() const noexcept {
    return advise_calls_.load(std::memory_order_relaxed);
  }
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
                                 SpillSegmentId id) noexcept;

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
    // In-flight Read()/ReleaseSegmentPageCache() callers holding copied block
    // numbers outside stripe.mu; defers block reuse and truncation until zero.
    size_t active_reads{0};
    // Blocks already passed to AdviseDontNeed on read (at most once).
    size_t advised_blocks{0};
    // Completed blocks already passed to write-path writeback + AdviseDontNeed.
    size_t write_advised_blocks{0};
  };
  using SegmentMap = std::unordered_map<SpillSegmentId, SegmentState>;

  struct alignas(64) Stripe {
    mutable std::mutex mu;
    std::condition_variable reads_done_cv;
    size_t active_reads_total{0};
    size_t active_writes_total{0};
    bool destroying{false};
    int fd{-1};
    uint32_t next_block_index{0};
    uint64_t active_blocks{0};
    // Unreferenced blocks whose return to `free_extents` hit OOM in noexcept
    // cleanup; counted against the temp limit until the stripe truncates.
    uint64_t leaked_blocks{0};
    uint64_t free_block_count{0};
    uint64_t physical_file_bytes{0};
    uint64_t segments_created{0};
    uint64_t segments_dropped{0};
    uint64_t live_segments{0};
    uint64_t blocks_reused{0};
    std::vector<FreeExtent> free_extents;
    SegmentMap segments;
  };

  Stripe& StripeFor(SpillSegmentId id) const noexcept {
    return stripes_[static_cast<size_t>(id % stripe_count_)];
  }
  static SegmentState* FindLiveSegmentLocked(Stripe& stripe,
                                             SpillSegmentId id) noexcept;
  static void MarkDroppedLocked(Stripe& stripe, SegmentState& seg) noexcept;
  void ReclaimIfDrainedLocked(Stripe& stripe, SegmentMap::iterator& it,
                              bool erase) const noexcept;
  static void NotifyIfDrainedLocked(Stripe& stripe) noexcept;

  [[nodiscard]] Status EnsureFileOpenLocked(Stripe& stripe);
  [[nodiscard]] Status ReserveAccountedBlocks(size_t needed,
                                              uint64_t limit_blocks);
  void ReleaseAccountedBlocks(uint64_t blocks) const noexcept;
  void ReturnBlocksLocked(Stripe& stripe,
                          const std::vector<uint32_t>& blocks) const noexcept;
  void MaybeTruncateWhenEmptyLocked(Stripe& stripe) const noexcept;
  void RecordStripePhysicalExtentLocked(Stripe& stripe,
                                        uint64_t written_extent) noexcept;
  void FinishSegmentIoLocked(Stripe& stripe, SpillSegmentId id, bool is_write,
                             bool force_truncate) const noexcept;
  void ReleaseReadPin(Stripe& stripe, SpillSegmentId id) const noexcept;
  void AdviseSegmentBlocks(SpillSegmentId id, uint64_t up_to_offset,
                           size_t min_blocks, bool write_path,
                           bool sync_writeback) const;

  SpillStoreOptions options_;
  size_t stripe_count_{kDefaultStripeCount};
  std::unique_ptr<Stripe[]> stripes_;  // NOLINT(modernize-avoid-c-arrays)

  alignas(64) std::atomic<SpillSegmentId> next_segment_id_{1};
  alignas(64) mutable std::atomic<uint64_t> total_accounted_blocks_{0};
  alignas(64) std::atomic<uint64_t> peak_active_bytes_{0};
  alignas(64) mutable std::atomic<uint64_t> total_physical_bytes_{0};
  alignas(64) std::atomic<uint64_t> peak_physical_file_bytes_{0};
  alignas(64) mutable std::atomic<uint64_t> global_temp_reserved_bytes_{0};
  alignas(64) std::atomic<uint64_t> bytes_written_{0};
  alignas(64) mutable std::atomic<uint64_t> bytes_read_{0};
  alignas(64) mutable std::atomic<uint64_t> advise_calls_{0};
  alignas(64) mutable std::atomic<uint64_t> physical_write_ops_{0};
  alignas(64) mutable std::atomic<uint64_t> physical_read_ops_{0};

  std::shared_ptr<LifetimeAnchor> alive_anchor_{
      std::make_shared<LifetimeAnchor>()};
};

// Buffered sequential writer onto one `SpillStore` segment.
class SpillSegmentWriter {
 public:
  explicit SpillSegmentWriter(SpillStore* store,
                              size_t buffer_bytes = SpillStore::kBlockSize);
  ~SpillSegmentWriter();

  SpillSegmentWriter(const SpillSegmentWriter&) = delete;
  SpillSegmentWriter& operator=(const SpillSegmentWriter&) = delete;
  SpillSegmentWriter(SpillSegmentWriter&& other) noexcept;
  SpillSegmentWriter& operator=(SpillSegmentWriter&& other) noexcept;

  [[nodiscard]] Status EnsureOpen();
  [[nodiscard]] Status Write(const void* data, size_t len);
  [[nodiscard]] Status Write(std::string_view sv) {
    return Write(sv.data(), sv.size());
  }

  template <typename T>
  [[nodiscard]] Status WritePod(const T& val) {
    return Write(&val, sizeof(T));
  }

  [[nodiscard]] Status Flush();
  [[nodiscard]] StatusOr<SpillSegmentId> Finish(bool keep_empty = true);
  // Best-effort teardown with no failure channel.
  void Abort() noexcept;

  [[nodiscard]] SpillSegmentId SegmentId() const noexcept { return id_; }
  // Persisted + buffered byte offset (stable across flush retries).
  [[nodiscard]] uint64_t BytesWritten() const noexcept {
    return bytes_written_ + buffer_.size();
  }

 private:
  [[nodiscard]] Status EnsureOpenPinned(SpillStore& store);
  [[nodiscard]] Status FlushPinned(SpillStore& store);

  SpillStore* store_{nullptr};
  SpillStore::LifetimeTokenHandle store_alive_;
  size_t buffer_capacity_{SpillStore::kBlockSize};
  SpillSegmentId id_{kInvalidSpillSegmentId};
  std::vector<uint8_t> buffer_;
  uint64_t bytes_written_{0};
  bool finished_{false};
};

// Buffered sequential reader over one `SpillStore` segment.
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
  void ResetBuffer(uint64_t start) noexcept;
  void AdviseCompleted(const SpillStore& store);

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
