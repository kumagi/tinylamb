/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_LOGGER_HPP
#define TINYLAMB_LOGGER_HPP

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// Fields are grouped by locking domain (enqueue/work/durable), not by size.
// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding)
class Logger final {
 public:
  // A nonzero errno from the hook injects a sync failure without closing fd.
  // The hook is copied under a mutex, then invoked without that mutex.
  static void SetBeforeSyncHookForTest(std::function<int(int)> hook);

  struct SyncStats {
    uint64_t count;
    uint64_t nanoseconds;
  };
  [[nodiscard]] SyncStats GetSyncStats() const {
    // Seqlock pairs count+ns from the flush worker.
    for (;;) {
      const uint64_t before = sync_seq_.load(std::memory_order_acquire);
      if ((before & 1U) != 0) {
        continue;
      }
      const SyncStats snapshot{// NOLINT(modernize-use-designated-initializers)
                               sync_count_.load(std::memory_order_relaxed),
                               sync_ns_.load(std::memory_order_relaxed)};
      std::atomic_thread_fence(std::memory_order_acquire);
      if (sync_seq_.load(std::memory_order_relaxed) == before) {
        return snapshot;
      }
    }
  }

  static constexpr size_t kMaxRecordSize =
      (size_t{16} << 20) - (size_t{64} << 10);
  // Segments: index 0 is `<logfile>`, others `<logfile>.<20-digit>`; size in
  // `<logfile>.meta`.
  static constexpr size_t kDefaultLogSegmentSize = size_t{16} << 20;
  static constexpr size_t kDefaultReadAheadBytes = size_t{1} << 20;
  static constexpr uint64_t kMaxSegmentSize = uint64_t{1} << 40;  // 1 TiB

  static std::filesystem::path SegmentPath(const std::filesystem::path& base,
                                           uint64_t index);
  static std::filesystem::path SegmentMetadataPath(
      const std::filesystem::path& base);
  static constexpr size_t SegmentIndex(lsn_t lsn, size_t segment_size) {
    return static_cast<size_t>(lsn / segment_size);
  }
  static StatusOr<uint64_t> FindHighestSegment(
      const std::filesystem::path& base, bool* any);
  static StatusOr<uint64_t> FindLowestSegment(const std::filesystem::path& base,
                                              bool* any);

  // Opens (or creates) the WAL segment series at `logfile` and starts the flush
  // worker. Legacy single-file logs migrate lazily via EnsureLegacyMigrated().
  static StatusOr<std::unique_ptr<Logger>> Create(
      const std::filesystem::path& logfile,
      size_t buffer_size = size_t{1024} * 1024 * 8, size_t every_ms = 1,
      size_t segment_size = kDefaultLogSegmentSize,
      bool preallocate_new_series = false, bool allow_torn_footer = false);
  [[nodiscard]] bool FixedSizeSegments() const { return fixed_size_segments_; }
  static StatusOr<bool> FixedSizeSegmentFormat(
      const std::filesystem::path& base);
  static StatusOr<std::pair<bool, size_t>> SegmentFormatAndSize(
      const std::filesystem::path& base);
  static StatusOr<size_t> SegmentLogicalSize(const std::filesystem::path& base,
                                             uint64_t index,
                                             size_t segment_size,
                                             bool allow_torn_footer = false);
  static StatusOr<size_t> SegmentLogicalSizeFromFd(
      int fd, uint64_t index, size_t segment_size, bool fixed_size,
      bool allow_torn_footer = false);
  // Serializes validation with footer writes from this live logger.
  [[nodiscard]] StatusOr<size_t> ReadSegmentLogicalSize(
      uint64_t index, bool allow_torn_footer) const;
  [[nodiscard]] StatusOr<size_t> ReadSegmentLogicalSizeFromFd(
      int fd, uint64_t index, bool allow_torn_footer) const;
  Logger(const Logger&) = delete;
  Logger(Logger&&) = delete;
  Logger& operator=(const Logger&) = delete;
  Logger& operator=(Logger&&) = delete;
  ~Logger();

  Status Finish();

  // Defer unrequested background syncs to a 200 ms backstop; explicit barriers,
  // rolls, and Finish() stay immediate.
  void SetCommitDrivenSync(bool enabled) {
    commit_driven_sync_.store(enabled, std::memory_order_relaxed);
  }

  // Bytes written to segment files (may not be fsynced yet).
  [[nodiscard]] lsn_t CommittedLSN() const { return flushed_lsn_; }
  // Bytes that have survived fdatasync.
  [[nodiscard]] lsn_t DurableLSN() const {
    return durable_lsn_.load(std::memory_order_acquire);
  }
  [[nodiscard]] lsn_t BufferedLSN() const { return buffered_lsn_; }
  [[nodiscard]] lsn_t RingFloorLSN() const {
    return ring_floor_lsn_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t SegmentSize() const { return segment_size_; }
  [[nodiscard]] Status CheckAppendSize(size_t size) const;

  // Appends payload to the ring buffer and returns its starting LSN (pass a
  // post-call BufferedLSN() to WaitForDurable() for durability of this record).
  StatusOr<lsn_t> AddLog(std::string_view payload);
  Status WaitForDurable(lsn_t lsn);
  // Resets the WAL tail and LSN cursors after --force recovery truncation.
  Status TruncateTo(lsn_t valid_end);
  // Clears the torn-footer gate when recovery confirms `verified_end` intact.
  bool ConfirmRecoveryEnd(lsn_t verified_end);
  // Materializes deferred `.meta` write / legacy single-file WAL migration.
  Status EnsureLegacyMigrated();
  // Copies [lsn, lsn+len) from the ring buffer via non-blocking shared lock;
  // returns false if any byte is unavailable or on writer contention.
  bool TryCopyBuffered(lsn_t lsn, char* dst, size_t len) const;
  void AdviseOldBytesDurable(lsn_t before) const;
  // Deletes whole segments strictly below `floor` (never current_segment_),
  // checking the boundary validator; returns the new lowest retained LSN or 0.
  // Notify outside segment_mu_ after each removed segment. A long sweep
  // must not pin all unlinked segment descriptors until its final fsync.
  lsn_t RecycleUpTo(lsn_t floor, const std::function<void(lsn_t)>& retire = {});
  void SetRecycleBoundaryValidator(std::function<bool(lsn_t)> validator);
  [[nodiscard]] lsn_t LowestRetainedLSN() const;

  [[nodiscard]] int Fd() const {
    std::scoped_lock segment_guard(segment_mu_);
    return dst_;
  }

  [[nodiscard]] bool Failed() const {
    return failed_.load(std::memory_order_acquire);
  }
  [[nodiscard]] int ErrorNumber() const {
    return error_number_.load(std::memory_order_acquire);
  }

  friend std::ostream& operator<<(std::ostream& o, const Logger& l) {
    o << "Logger(committed_lsn=" << l.flushed_lsn_.load()
      << ", durable_lsn=" << l.durable_lsn_.load()
      << ", buffered_lsn=" << l.buffered_lsn_.load()
      << ", finish=" << l.finish_.load() << ", failed=" << l.Failed()
      << ", errno=" << l.ErrorNumber() << ")";
    return o;
  }

 private:
  friend struct LoggerDetail;
  explicit Logger(std::filesystem::path logfile, size_t buffer_size,
                  size_t every_ms, size_t segment_size);
  int SyncSegment(bool run_hook = true);
  void LoggerWork();
  Status RollToLocked(uint64_t index);
  Status EnsureLegacyMigratedLocked();
  void CloseDstLocked();
  void AdvanceDurable(lsn_t to);
  void NotifyWorker();
  void SetFailed(int err);
  [[nodiscard]] Status CheckFailed() const;
  [[nodiscard]] Status CheckNotFinished() const;
  void DrainAndStopWorker();

  std::atomic<uint64_t> sync_seq_{0};  // odd while updating stats
  std::atomic<uint64_t> sync_count_{0};
  std::atomic<uint64_t> sync_ns_{0};
  std::filesystem::path base_path_;
  size_t segment_size_ = kDefaultLogSegmentSize;
  alignas(64) mutable std::mutex segment_mu_;
  // Leaf mutex; writer takes segment_mu_ first, readers take it alone.
  alignas(64) mutable std::mutex footer_mu_;
  uint64_t current_segment_ = 0;
  bool fixed_size_segments_{false};
  uint64_t footer_generation_{0};
  uint64_t lowest_segment_ = 0;  // cursor skipping recycled prefix

  std::atomic<bool> finish_ = false;
  alignas(64) std::atomic<bool> failed_{false};
  alignas(64) std::atomic<int> error_number_{0};
  alignas(64) std::atomic<lsn_t> flushed_lsn_{0};
  alignas(64) std::atomic<lsn_t> durable_lsn_{0};
  // Sleep hint paired via Dekker seq_cst fence with AddLog's buffered_lsn_.
  alignas(64) std::atomic<bool> worker_sleeping_{false};
  alignas(64) std::atomic<int> pending_durable_waiters_{0};
  int full_buffer_waiters_{0};  // guarded by work_mu_
  ProcessMemoryCharge wal_buffer_charge_{MemoryPoolKind::kTx};
  bool wal_buffer_emergency_{false};
  std::string buffer_;
  std::chrono::milliseconds sync_interval_{1};
  std::atomic<bool> commit_driven_sync_{false};
  int dst_ = -1;
  std::function<bool(lsn_t)> recycle_boundary_validator_;
  alignas(64) std::mutex enqueue_latch_;
  alignas(64) std::mutex work_mu_;
  std::condition_variable work_cv_;
  alignas(64) std::mutex durable_mu_;
  std::condition_variable durable_cv_;
  // Gates durable_lsn_ after --force torn-footer repair until TruncateTo or
  // ConfirmRecoveryEnd validates the prefix.
  std::atomic<bool> pending_truncation_{false};
  // Deferred `.meta` write / legacy single-file fold for fail-closed opens.
  std::atomic<bool> pending_meta_write_{false};
  std::atomic<bool> pending_legacy_migration_{false};
  alignas(64) std::atomic<lsn_t> buffered_lsn_{0};
  // Lowest LSN whose bytes entered this process's ring buffer.
  alignas(64) std::atomic<lsn_t> ring_floor_lsn_{0};
  // Leaf shared mutex: exclusive in AddLog/TruncateTo, try_lock_shared in
  // TryCopyBuffered.
  mutable std::shared_mutex ring_mu_;
  std::thread worker_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_LOGGER_HPP
