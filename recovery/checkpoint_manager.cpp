/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "recovery/checkpoint_manager.hpp"

#include <algorithm>
#include <chrono>
#include <utility>
#include <vector>

#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {
namespace {
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRel = std::memory_order_release;
constexpr auto kRlx = std::memory_order_relaxed;
using SC = StatusCode;
}  // namespace

void CheckpointManager::SetCallback(bool on) {
  if (pm_ != nullptr) {
    pm_->SetCompactionCallback(on ? [this] { RequestCompaction(); }
                                  : std::function<void()>{nullptr});
  }
}

CheckpointManager::CheckpointManager(std::string_view path,
                                     TransactionManager* tm, PageManager* pm,
                                     size_t interval)
    : database_path_(path), tm_(tm), pm_(pm), interval_seconds_(interval) {
  if (interval_seconds_ == 0) {
    return;
  }
  SetCallback(true);
  ScopeExit rollback([this] { SetCallback(false); });
  checkpoint_worker_ = std::thread([this] { WorkerThreadTask(); });
  rollback.Release();
}

void CheckpointManager::Start() {
  // Lock order: lifecycle_mu_ -> compaction_cb_mu_ -> worker_wait_mu_.
  std::scoped_lock lifecycle_guard(lifecycle_mu_);
  if (interval_seconds_ == 0) {
    LOG(WARN) << "CheckpointManager::Start() ignored: checkpointing is "
                 "disabled (interval_seconds == 0)";
    return;
  }
  const bool registered = stop_.load(kAcq) && pm_ != nullptr;
  if (registered) {
    SetCallback(true);
  }
  {
    std::unique_lock lk(worker_wait_mu_);
    if (stop_.load(kAcq) && !checkpoint_worker_.joinable()) {
      stop_.store(false, kRel);
      ScopeExit rollback([&] {
        stop_.store(true, kRel);
        lk.unlock();
        if (registered) {
          SetCallback(false);
        }
      });
      checkpoint_worker_ = std::thread([this] { WorkerThreadTask(); });
      rollback.Release();
    }
    start_.store(true, kRel);
  }
  worker_wait_cv_.notify_all();
}

void CheckpointManager::Stop() {
  std::scoped_lock lifecycle_guard(lifecycle_mu_);
  SetCallback(false);
  {
    std::scoped_lock lk(worker_wait_mu_);
    stop_.store(true, kRel);
    start_.store(false, kRel);
  }
  worker_wait_cv_.notify_all();
  if (checkpoint_worker_.joinable()) {
    checkpoint_worker_.join();
  }
}

void CheckpointManager::RequestCompaction() {
  {
    std::scoped_lock lk(worker_wait_mu_);
    compaction_requested_ = true;
    ++request_generation_;
  }
  worker_wait_cv_.notify_one();
}

lsn_t CheckpointManager::CaptureReplayFrontier(txn_id_t* oldest_txn_out,
                                               lsn_t* snap_lsn_out) const {
  lsn_t oldest_active = std::numeric_limits<lsn_t>::max();
  txn_id_t oldest_txn = 0;
  std::scoped_lock lk(tm_->transaction_table_lock);
  if (snap_lsn_out != nullptr) {
    *snap_lsn_out = tm_->logger_->BufferedLSN();
  }
  for (const auto& [txn_id, txn] : tm_->active_transactions_) {
    std::scoped_lock cg(txn->chain_mu_);
    if (const lsn_t fl = txn->FirstLSN();
        txn->HasLogRecord() && fl < oldest_active) {
      oldest_active = fl;
      oldest_txn = txn_id;
    }
  }
  if (oldest_txn_out != nullptr) {
    *oldest_txn_out = oldest_txn;
  }
  return oldest_active;
}

void CheckpointManager::WorkerThreadTask() {
  const auto interval = std::chrono::seconds(interval_seconds_);
  auto stopped = [this] { return stop_.load(kAcq); };
  auto wait_tick = [&](auto&& pred) {
    std::unique_lock lk(worker_wait_mu_);
    worker_wait_cv_.wait_for(lk, interval, pred);
    return lk;
  };
  while (!stopped()) {
    bool requested = false;
    uint64_t gen = 0;
    {
      auto lk = wait_tick([this, &stopped] {
        return stopped() || (start_.load(kAcq) && compaction_requested_);
      });
      if (stopped() || interval_seconds_ == 0) {
        return;
      }
      if (!start_.load(kAcq)) {
        continue;
      }
      requested = compaction_requested_;
      gen = request_generation_;
    }
    if (!requested) {
      if (tm_ == nullptr || tm_->logger_ == nullptr) {
        if (!no_logger_warned_.exchange(true, kRlx)) {
          LOG(WARN) << "CheckpointManager: no transaction logger; background "
                       "checkpointing is idle (no WAL lag to measure)";
        }
        continue;
      }
      const lsn_t dur = tm_->logger_->DurableLSN();
      const uint64_t thr = WalLagCheckpointBytes();
      auto over = [thr](lsn_t hi, lsn_t lo) {
        return hi > lo && static_cast<uint64_t>(hi - lo) >= thr;
      };
      const lsn_t snap = last_checkpoint_snap_lsn_.load(kAcq);
      if (!over(dur, tm_->logger_->LowestRetainedLSN()) ||
          (snap > 0 && !over(dur, snap) &&
           std::min(dur, CaptureReplayFrontier(nullptr, nullptr)) <=
               last_checkpoint_replay_lsn_.load(kAcq))) {
        continue;
      }
    }
    bool ok = false;
    try {
      if (const auto res = WriteCheckpoint(); res.HasValue()) {
        ok = true;
      } else {
        LOG(ERROR) << "Background compaction failed: " << res.GetStatus();
      }
    } catch (...) {
      LOG(ERROR) << "Background compaction threw: "
                 << StatusFromCurrentException("unknown exception");
    }
    if (ok) {
      worker_checkpoints_.fetch_add(1, kRel);
      std::scoped_lock lk(worker_wait_mu_);
      if (requested && request_generation_ == gen) {
        compaction_requested_ = false;
      }
    } else if (requested) {
      wait_tick([this, &stopped, gen] {
        return stopped() || request_generation_ != gen;
      });
    }
  }
}

StatusOr<lsn_t> CheckpointManager::WriteCheckpoint(
    const std::function<void()>& func_for_test) {
  // checkpoint_mu_ sits above transaction_table_lock / chain_mu_ (rule 8).
  std::scoped_lock guard(checkpoint_mu_);
  if (tm_ == nullptr || tm_->logger_ == nullptr || pm_ == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       (tm_ == nullptr || tm_->logger_ == nullptr)
                           ? "cannot checkpoint without a transaction logger"
                           : "cannot checkpoint without a page manager");
  }
  auto& log = *tm_->logger_;
  if (tm_->FailStopped() || log.Failed()) {
    return StatusError(SC::kIOError,
                       "cannot checkpoint a failed transaction engine");
  }
  if (func_for_test) {
    try {
      func_for_test();
    } catch (...) {
      return StatusFromCurrentException("checkpoint test hook failed");
    }
  }
  lsn_t snap_lsn = 0;
  txn_id_t oldest_txn = 0;
  const lsn_t oldest_first = CaptureReplayFrontier(&oldest_txn, &snap_lsn);
  if (snap_lsn == 0) {
    return lsn_t{0};
  }
  const lsn_t replay_lsn = std::min(snap_lsn, oldest_first);
  std::vector<std::pair<page_id_t, PageManager::TableLayoutMeta>> layout_meta;
  lsn_t durable_target = snap_lsn;
  {
    // Quiesce in-flight PreCommit layout-meta append/apply windows so the
    // snapshot never includes a higher-LSN kTableLayoutMeta without an earlier
    // concurrent one (checkpoint_mu_ -> layout_commit_mu_ -> leaf lock).
    auto barrier = tm_->AcquireLayoutCommitBarrier();
    layout_meta = pm_->SnapshotTableLayoutMeta();
    durable_target = std::max(durable_target, log.BufferedLSN());
  }
  RETURN_IF_FAIL(log.WaitForDurable(durable_target));
  RETURN_IF_FAIL(pm_->WriteFuzzyCheckpoint(replay_lsn, &layout_meta));
  try {
    log.RecycleUpTo(replay_lsn, [rm = tm_->recovery_](lsn_t retained) {
      if (rm) rm->RetireReadSegments(retained);
    });
    log.AdviseOldBytesDurable(replay_lsn);
  } catch (...) {
    return StatusFromCurrentException("WAL recycle failed after checkpoint");
  }
  const lsn_t low = log.LowestRetainedLSN(), dur = log.DurableLSN();
  const uint64_t retained = dur > low ? (dur - low) : 0;
  const uint64_t over = wal_retention_warn_bytes_override_.load(kAcq);
  const uint64_t warn =
      over != ~uint64_t{0} ? over : DefaultWalRetentionWarnBytes();
  if (warn != 0 && retained >= warn) {
    namespace ch = std::chrono;
    const int64_t now_ms = ch::duration_cast<ch::milliseconds>(
                               ch::steady_clock::now().time_since_epoch())
                               .count();
    int64_t last = last_wal_retention_warn_ms_.load(kRlx);
    if ((last == 0 || now_ms - last >= 60'000) &&
        last_wal_retention_warn_ms_.compare_exchange_strong(
            last, now_ms == 0 ? 1 : now_ms, kRlx)) {
      wal_retention_warn_count_.fetch_add(1, kRlx);
      LOG(WARN) << "WAL retention is high: " << retained
                << " bytes retained (warn threshold=" << warn
                << "B, lowest_retained_lsn=" << low << ", durable_lsn=" << dur
                << ", replay_anchor_lsn=" << replay_lsn
                << ", oldest_active_txn=" << oldest_txn
                << ", oldest_active_first_lsn="
                << (oldest_txn != 0 ? std::to_string(oldest_first) : "none")
                << "). Finish or abort long-running transactions to recycle "
                   "old WAL segments.";
    }
  }
  last_checkpoint_snap_lsn_.store(snap_lsn, kRel);
  last_checkpoint_replay_lsn_.store(replay_lsn, kRel);
  return replay_lsn;
}

uint64_t CheckpointManager::DefaultWalRetentionWarnBytes() noexcept {
  return platform::ReadEnvUnsignedSize("TINYLAMB_WAL_RETENTION_WARN_BYTES",
                                       size_t{64} << 20);
}

}  // namespace tinylamb
