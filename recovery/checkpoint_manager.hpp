/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_CHECKPOINT_MANAGER_HPP
#define TINYLAMB_CHECKPOINT_MANAGER_HPP

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <mutex>
#include <ostream>
#include <string>
#include <string_view>
#include <thread>

#include "common/constants.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

class TransactionManager;
class PageManager;

class CheckpointManager {
 public:
  CheckpointManager(const CheckpointManager&) = delete;
  CheckpointManager& operator=(const CheckpointManager&) = delete;
  CheckpointManager(CheckpointManager&&) = delete;
  CheckpointManager& operator=(CheckpointManager&&) = delete;

  CheckpointManager(std::string_view path, TransactionManager* tm,
                    PageManager* pm, size_t interval = 5);
  ~CheckpointManager() { Stop(); }

  void Start();  // Restart-safe after Stop().
  void Stop();
  void RequestCompaction();

  void WorkerThreadTask();

  StatusOr<lsn_t> WriteCheckpoint(const std::function<void()>& func_for_test =
                                      []() {});
  void SetWalRetentionWarnBytesForTest(uint64_t bytes) noexcept {
    wal_retention_warn_bytes_override_.store(bytes, std::memory_order_release);
    last_wal_retention_warn_ms_.store(0, std::memory_order_release);
    wal_retention_warn_count_.store(0, std::memory_order_release);
  }
  void SetWalLagCheckpointBytesForTest(uint64_t bytes) noexcept {
    wal_lag_checkpoint_bytes_override_.store(bytes, std::memory_order_release);
  }
  [[nodiscard]] uint64_t WalLagCheckpointBytes() const noexcept {
    const uint64_t override_bytes =
        wal_lag_checkpoint_bytes_override_.load(std::memory_order_acquire);
    if (override_bytes != 0) {
      return override_bytes;
    }
    const uint64_t warn_bytes = DefaultWalRetentionWarnBytes();
    return warn_bytes >= 2 ? warn_bytes / 2 : warn_bytes;
  }
  [[nodiscard]] uint64_t WalRetentionWarnCountForTest() const noexcept {
    return wal_retention_warn_count_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t WorkerCheckpointsForTest() const noexcept {
    return worker_checkpoints_.load(std::memory_order_acquire);
  }

  friend std::ostream& operator<<(std::ostream& o,
                                  const CheckpointManager& cm) {
    o << "CheckpointManager(start=" << cm.start_.load()
      << ", interval=" << cm.interval_seconds_ << ", path=" << cm.database_path_
      << ")";
    return o;
  }

 private:
  std::atomic<bool> start_{false};
  std::atomic<bool> stop_{false};
  bool compaction_requested_{false};
  std::string database_path_;
  TransactionManager* const tm_;
  PageManager* const pm_;
  size_t interval_seconds_;
  std::mutex checkpoint_mu_;
  std::mutex worker_wait_mu_;
  // Serializes Start()/Stop() outside worker_wait_mu_ so SetCompactionCallback
  // runs before worker_wait_mu_ (compaction_cb_mu_ -> worker_wait_mu_).
  std::mutex lifecycle_mu_;
  std::condition_variable worker_wait_cv_;
  static uint64_t DefaultWalRetentionWarnBytes() noexcept;
  void SetCallback(bool on);
  lsn_t CaptureReplayFrontier(txn_id_t* oldest_txn_out,
                              lsn_t* snap_lsn_out) const;
  std::atomic<uint64_t> wal_retention_warn_bytes_override_{
      std::numeric_limits<uint64_t>::max()};
  std::atomic<int64_t> last_wal_retention_warn_ms_{0};
  std::atomic<uint64_t> wal_retention_warn_count_{0};
  // Bytes of retained WAL that trigger a periodic watchdog checkpoint (0 =
  // half of DefaultWalRetentionWarnBytes()).
  std::atomic<uint64_t> wal_lag_checkpoint_bytes_override_{0};
  // Distinguishes consumed vs newly arrived RequestCompaction calls.
  uint64_t request_generation_ = 0;
  std::atomic<uint64_t> worker_checkpoints_{0};
  // Frontiers recorded by last WriteCheckpoint to skip idle watchdog cycles.
  std::atomic<lsn_t> last_checkpoint_snap_lsn_{0};
  std::atomic<lsn_t> last_checkpoint_replay_lsn_{0};
  std::atomic<bool> no_logger_warned_{false};
  std::thread checkpoint_worker_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_CHECKPOINT_MANAGER_HPP
