/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_TRANSACTION_MANAGER_HPP
#define TINYLAMB_TRANSACTION_MANAGER_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/status_or.hpp"
#include "page/page_type.hpp"
#include "page/row_position.hpp"
#include "transaction/gc_wakeup.hpp"

namespace tinylamb {

namespace detail {
template <typename T>
inline void AtomicFetchMax(
    std::atomic<T>& dst, T val,
    std::memory_order ok = std::memory_order_relaxed) noexcept {
  T cur = dst.load(std::memory_order_relaxed);
  while (cur < val &&
         !dst.compare_exchange_weak(cur, val, ok, std::memory_order_relaxed)) {
  }
}

[[nodiscard]] size_t CapByTxPool(size_t cap, size_t floor,
                                 size_t divisor) noexcept;
[[nodiscard]] inline Status FailStoppedError() {
  return StatusError(StatusCode::kIOError,
                     "transaction manager is fail-stopped");
}
}  // namespace detail

struct TransactionRuntimeStats {
  uint64_t wal_sync_count{0}, wal_sync_ns{0};
  uint64_t wal_buffered_bytes{0}, wal_durable_bytes{0};
  uint64_t wal_wait_count{0}, wal_wait_ns{0};
  uint64_t write_intent_attempts{0}, write_intent_conflicts{0};
  uint64_t write_intent_wait_timeouts{0}, write_intent_holder_abort_giveups{0};
  uint64_t write_intent_mutex_wait_ns{0}, commit_shard_mutex_wait_ns{0};
  uint64_t active_transactions{0}, version_chains{0};
  uint64_t oldest_snapshot_ts{0}, current_commit_ts{0};
  uint64_t index_undo_reserved_pages{0}, index_gate_contended_acquires{0};
  uint64_t index_gate_wait_ns{0}, index_gate_long_waits{0};
  uint64_t table_tail_wait_count{0}, table_tail_wait_ns{0};
  uint64_t index_only_visible_serves{0}, index_scan_prefetch_pages{0};
  uint64_t wal_reread_activations{0}, wal_reread_bytes{0};
  uint64_t write_set_spills{0}, write_set_spilled_bytes{0};
  uint64_t version_spills{0}, version_spill_bytes{0};
  uint64_t version_payload_resident_bytes{0};
};

class Logger;
class PageManager;
class Transaction;
class RecoveryManager;
class SpillStore;
enum class TransactionStatus : uint_fast8_t;
struct LogRecord;
struct RowPosition;

class TransactionManager {
 public:
  // Non-copyable; held via smart pointer and raw back-pointers.
  TransactionManager(const TransactionManager&) = delete;
  TransactionManager& operator=(const TransactionManager&) = delete;
  TransactionManager(TransactionManager&&) = delete;
  TransactionManager& operator=(TransactionManager&&) = delete;
  TransactionManager(PageManager* pm, Logger* l, RecoveryManager* r);
  ~TransactionManager();

  Transaction Begin(bool read_only = false);

  // Advances next_txn_id_ after recovery (call with max_seen_id + 1).
  void SeedNextTransactionId(txn_id_t next_id) {
    detail::AtomicFetchMax(next_txn_id_, next_id);
  }

  // When external_durability_target != nullptr, caller must WaitForWalDurable.
  Status PreCommit(Transaction& txn,
                   lsn_t* external_durability_target = nullptr);

  void SetSynchronousCommit(bool enabled) {
    synchronous_commit_.store(enabled);
  }
  [[nodiscard]] bool SynchronousCommit() const {
    return synchronous_commit_.load();
  }
  void SetMetricsEnabled(bool enabled) {
    metrics_enabled_.store(enabled, std::memory_order_relaxed);
  }
  struct WaitEdgeWindow {
    uint64_t start{0};
    uint64_t end{0};
  };

  // Lean proof:
  // lean/TinylambOpt/ResearchProofs/RestartRaces/Goal_Concurrency_CycleInstant.lean
  // (sound): a non-empty set of closed wait-edge observation intervals
  // [start, end] forces a simultaneous cycle instant iff max(start) <=
  // min(end). Note: when called on a mutex-consistent snapshot taken under
  // wait_for_mu_ (where every edge ends at the same snap_gen >= since_gen),
  // simultaneity is already guaranteed by the mutex snapshot; this helper also
  // remains sound for independently-sampled edge windows.
  [[nodiscard]] static bool IsSimultaneousWaitCycle(
      const std::vector<WaitEdgeWindow>& windows) noexcept;

  enum class DeadlockPolicy : uint8_t {
    kLegacy = 0,
    kWaitDie = 1,
    kWoundWait = 2,
    kDeadlockDetect = 3,
    kNoWait = 4,
  };
  void SetDeadlockPolicy(DeadlockPolicy policy) {
    std::scoped_lock lock(deadlock_detector_mutex_);
    deadlock_policy_.store(static_cast<uint8_t>(policy),
                           std::memory_order_release);
    if (policy == DeadlockPolicy::kDeadlockDetect) {
      if (!deadlock_detector_.joinable()) {
        deadlock_detector_stop_.store(false, std::memory_order_release);
        try {
          deadlock_detector_ = std::thread([this] { DeadlockDetectorLoop(); });
        } catch (...) {
          LOG(WARN) << "Deadlock detector start failed; using kWoundWait";
          deadlock_policy_.store(
              static_cast<uint8_t>(DeadlockPolicy::kWoundWait),
              std::memory_order_release);
        }
      }
    } else if (deadlock_detector_.joinable()) {
      StopDeadlockDetectorLocked();
    }
  }
  [[nodiscard]] DeadlockPolicy GetDeadlockPolicy() const {
    return static_cast<DeadlockPolicy>(
        deadlock_policy_.load(std::memory_order_acquire));
  }
  void SetWriteIntentWaitLimit(std::chrono::milliseconds limit) {
    write_intent_wait_limit_ms_.store(static_cast<int64_t>(limit.count()),
                                      std::memory_order_release);
  }
  [[nodiscard]] std::chrono::milliseconds GetWriteIntentWaitLimit() const {
    return std::chrono::milliseconds(
        write_intent_wait_limit_ms_.load(std::memory_order_acquire));
  }
  void SetMaxConcurrentIntentWaiters(size_t limit) {
    max_concurrent_intent_waiters_.store(limit, std::memory_order_release);
  }
  [[nodiscard]] size_t GetMaxConcurrentIntentWaiters() const {
    return max_concurrent_intent_waiters_.load(std::memory_order_acquire);
  }
  static constexpr std::chrono::milliseconds kDurabilityIntentWaitFloor{60'000};
  void BeginDurabilityBarrier() noexcept {
    durability_barrier_waits_.fetch_add(1, std::memory_order_acq_rel);
  }
  void EndDurabilityBarrier() noexcept {
    durability_barrier_waits_.fetch_sub(1, std::memory_order_acq_rel);
  }
  class [[nodiscard]] DurabilityBarrierGuard {
   public:
    explicit DurabilityBarrierGuard(TransactionManager& tm) : tm_(&tm) {
      tm_->BeginDurabilityBarrier();
    }
    ~DurabilityBarrierGuard() { tm_->EndDurabilityBarrier(); }
    DurabilityBarrierGuard(const DurabilityBarrierGuard&) = delete;
    DurabilityBarrierGuard& operator=(const DurabilityBarrierGuard&) = delete;
    DurabilityBarrierGuard(DurabilityBarrierGuard&&) = delete;
    DurabilityBarrierGuard& operator=(DurabilityBarrierGuard&&) = delete;

   private:
    TransactionManager* tm_;
  };
  Status WaitForWalDurable(lsn_t lsn);
  [[nodiscard]] TransactionRuntimeStats RuntimeStats() const;
  [[nodiscard]] bool FailStopped() const {
    return fail_stop_.load(std::memory_order_acquire);
  }

  Status Abort(Transaction& txn);

  StatusOr<lsn_t> CompensateUpdateLog(txn_id_t txn_id, page_id_t pid,
                                      slot_t slot, std::string_view redo,
                                      lsn_t undo_next_lsn = 0);
  bool AcquireWriteIntent(
      Transaction& txn, const RowPosition& rp, bool wait,
      std::optional<std::string_view> before = std::nullopt);
  [[nodiscard]] bool HasForeignWriteIntent(const Transaction& txn,
                                           const RowPosition& rp) const;
  [[nodiscard]] bool HoldsWriteIntent(const Transaction& txn,
                                      const RowPosition& rp) const;
  Status WaitForRowWriteIntent(Transaction& txn, const RowPosition& rp);

  void SetWalRereadThresholdBytesForTest(size_t bytes) noexcept {
    wal_reread_threshold_bytes_.store(bytes, std::memory_order_release);
  }
  void SetWriteSetSpillThresholdForTest(size_t entries) noexcept {
    write_set_spill_threshold_entries_.store(entries,
                                             std::memory_order_release);
  }
  void SetVersionSpillThresholdBytesForTest(size_t bytes) noexcept {
    version_spill_threshold_bytes_.store(bytes, std::memory_order_release);
  }
  void SetGcPinWarnThresholdsForTest(uint64_t chain_limit,
                                     uint64_t age_commits) noexcept {
    gc_pin_warn_chain_limit_.store(chain_limit, std::memory_order_release);
    gc_pin_warn_age_commits_.store(age_commits, std::memory_order_release);
    last_gc_pin_warn_ms_.store(0, std::memory_order_release);
  }
  [[nodiscard]] uint64_t GcPinWarnCountForTest() const noexcept {
    return gc_pin_warn_count_.load(std::memory_order_acquire);
  }

  [[nodiscard]] uint64_t CurrentCommitTimestamp() const {
    return commit_timestamp_.load();
  }
  [[nodiscard]] uint64_t StableTimestamp() const {
    return stable_timestamp_.load(std::memory_order_acquire);
  }
  using CatalogCommitCallback = std::function<void(uint64_t commit_ts)>;
  void SetCatalogCommitCallback(CatalogCommitCallback cb);
  // Returns nullopt when the caller's physical page image is authoritative.
  StatusOr<std::optional<std::string>> ReadVersion(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical,
      bool resolve_head = true) const {
    return ReadVersionImpl(txn, rp, physical, resolve_head, false);
  }
  StatusOr<std::optional<std::string>> ReadLatestVersion(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical) const {
    return ReadVersionImpl(txn, rp, physical, false, true);
  }
  [[nodiscard]] bool HasVersionChain(const RowPosition& rp) const;
  [[nodiscard]] bool HasPageVersionChains(page_id_t pid) const;
  [[nodiscard]] bool HasAnyPageVersionChains() const noexcept {
    if (fail_stop_.load(std::memory_order_acquire)) {
      return true;
    }
    return std::ranges::any_of(page_chain_counts_, [](const auto& slot) {
      return slot.value.load(std::memory_order_acquire) != 0;
    });
  }
  void SweepCommittedVersionChains() {
    GarbageCollectVersions(nullptr, nullptr, /*force_full_scan=*/true);
  }
  void VisitLiveVersionImages(
      const std::function<void(std::string_view)>& visitor) const;
  void RecordIndexOnlyVisibleServe() const {
    index_only_visible_serves_.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordIndexScanPrefetch() const {
    index_scan_prefetch_pages_.fetch_add(1, std::memory_order_relaxed);
  }
  void InvalidatePageVersions(page_id_t pid, Transaction* reclaimer);
  void CommitRecycledPageAllocation(Transaction& txn, page_id_t pid);
  Status ReserveIndexUndoBytes(Transaction& txn, page_id_t pid, size_t bytes);
  static int ReservationBisectMode();
  static constexpr size_t kIndexMutationShardCount = 256;
  static_assert((kIndexMutationShardCount & (kIndexMutationShardCount - 1)) ==
                0);
  [[nodiscard]] static size_t IndexMutationShardIndex(page_id_t root) {
    return static_cast<size_t>(SplitMix64(root) &
                               (kIndexMutationShardCount - 1));
  }
  [[nodiscard]] size_t IndexUndoReservedBytes(page_id_t pid,
                                              txn_id_t self) const;
  // Latch-free waits (kConflicts at deadline).
  Status WaitForIndexReservationDrain(page_id_t pid, txn_id_t self,
                                      std::chrono::milliseconds limit) const;
  [[nodiscard]] bool HasForeignIndexReservations(txn_id_t self) const;
  Status WaitForAllIndexReservationsDrain(
      txn_id_t self, std::chrono::milliseconds limit) const {
    return WaitForAllIndexReservationsDrain(self, limit, nullptr);
  }
  Status WaitForAllIndexReservationsDrain(txn_id_t self,
                                          std::chrono::milliseconds limit,
                                          const Transaction* watcher) const;
  [[nodiscard]] std::string DebugDumpIndexReservations(page_id_t pid) const;
  [[nodiscard]] std::string DebugDumpAllIndexReservations(
      txn_id_t except) const;
  [[nodiscard]] bool IsActive(txn_id_t id) const;
  [[nodiscard]] bool HasOtherCatalogDirtyTransactions(txn_id_t self) const;
  [[nodiscard]] bool IsAborting(txn_id_t id) const {
    return AbortStartedNs(id) != 0;
  }
  [[nodiscard]] int64_t AbortStartedNs(txn_id_t id) const;
  [[nodiscard]] bool IsRunningUncommitted(txn_id_t id) const;
  Status RegisterVersionWrite(Transaction& txn, const RowPosition& rp,
                              std::optional<std::string_view> before,
                              std::optional<std::string_view> after);
  [[nodiscard]] bool SnapshotSeesRow(const Transaction& txn,
                                     const RowPosition& rp) const;
  bool ReleaseWriteIntent(Transaction& txn, const RowPosition& rp) {
    return DropPendingVersion(txn, rp, false);
  }
  [[nodiscard]] std::string DebugDumpVersionChains(page_id_t pid) const;
  [[nodiscard]] bool RequiresHistoricalRead(const Transaction& txn) const {
    return IndexKeysMayBeStale(txn);
  }
  [[nodiscard]] bool IndexKeysMayBeStale(const Transaction& txn) const;
  [[nodiscard]] bool IndexKeysMayBeStale(const Transaction& txn,
                                         page_id_t index_root) const;

  class IndexReadGuard {
   public:
    IndexReadGuard() = default;
    explicit IndexReadGuard(std::shared_mutex& mutex);
    static IndexReadGuard Borrowed() noexcept {
      IndexReadGuard g;
      g.borrowed_ = true;
      return g;
    }
    IndexReadGuard(IndexReadGuard&& other) noexcept
        : lock_(std::move(other.lock_)),
          tracked_mutex_(std::exchange(other.tracked_mutex_, nullptr)),
          borrowed_(std::exchange(other.borrowed_, false)) {}
    IndexReadGuard& operator=(IndexReadGuard&& other) noexcept;
    IndexReadGuard(const IndexReadGuard&) = delete;
    IndexReadGuard& operator=(const IndexReadGuard&) = delete;
    ~IndexReadGuard();
    [[nodiscard]] bool HoldsLock() const noexcept {
      return lock_.owns_lock() || borrowed_;
    }

   private:
    friend class TransactionManager;
    std::shared_lock<std::shared_mutex> lock_;
    std::shared_mutex* tracked_mutex_{nullptr};
    bool borrowed_{false};
  };
  [[nodiscard]] std::optional<std::vector<std::string>>
  IndexKeyChangesSinceSnapshot(const Transaction& txn, page_id_t index_root,
                               const IndexReadGuard& guard) const;
  void TrackIndexKeyMutation(txn_id_t owner, page_id_t index_root,
                             std::string_view key);
  void DisableIndexKeyTracking() {
    index_key_tracking_complete_.store(false, std::memory_order_release);
  }
  [[nodiscard]] std::pair<uint64_t, bool> IndexKeyHistoryStateForTest(
      page_id_t index_root) const {
    const IndexKeyHistory& h =
        index_key_history_[IndexMutationShardIndex(index_root)];
    return {h.forgotten_through_ts, h.precise};
  }
  [[nodiscard]] size_t IndexReservationOwnerEntriesForTest() const noexcept {
    return index_reservation_owner_entries_.load(std::memory_order_acquire);
  }
  void CorruptIndexReservationOwnerSummaryForTest(page_id_t pid, txn_id_t owner,
                                                  bool erase_entry);
  [[nodiscard]] IndexReadGuard AcquireIndexReadGuard(
      page_id_t index_root) const {
    return IndexReadGuard(
        index_gates_[IndexMutationShardIndex(index_root)].value);
  }
  [[nodiscard]] std::unique_lock<std::shared_mutex> AcquireIndexWriteGuard(
      page_id_t index_root) const;
  [[nodiscard]] std::vector<std::unique_lock<std::shared_mutex>>
  AcquireIndexWriteGuards(const std::vector<page_id_t>& index_roots) const;

  StatusOr<lsn_t> AddLog(const LogRecord& lr);
  lsn_t CommittedLSN() const;
  void WireDurabilityWaiter();
  PageManager* GetPageManager() { return page_manager_; }
  friend std::ostream& operator<<(std::ostream& o,
                                  const TransactionManager& tm);

 private:
  friend class RecoveryManager;
  friend class CheckpointManager;
  friend class Transaction;

  FlatHashMap<txn_id_t, Transaction*> active_transactions_;
  alignas(64) std::atomic<txn_id_t> next_txn_id_{1};
  struct SpilledVersionSegment {
    std::shared_ptr<SpillStore> store;
    uint64_t segment_id{0};
    SpilledVersionSegment(std::shared_ptr<SpillStore> s, uint64_t id);
    SpilledVersionSegment(const SpilledVersionSegment&) = delete;
    SpilledVersionSegment& operator=(const SpilledVersionSegment&) = delete;
    SpilledVersionSegment(SpilledVersionSegment&&) = delete;
    SpilledVersionSegment& operator=(SpilledVersionSegment&&) = delete;
    ~SpilledVersionSegment();
  };
  using SegPtr = std::shared_ptr<const SpilledVersionSegment>;
  using SegVec = std::vector<SegPtr>;
  struct SpilledPayloadRef {
    SegPtr segment;
    uint64_t offset{0};
    uint32_t length{0};
    uint32_t crc32{0};
  };
  struct VersionPayload {
    bool has_value{false};
    bool spilled{false};
    uint64_t seq{0};
    std::string inline_data;
    SpilledPayloadRef spill;

    [[nodiscard]] size_t InlineBytes() const noexcept {
      return (!spilled && has_value) ? inline_data.size() : 0;
    }
  };
  struct CommittedVersion {
    uint64_t begin_ts{0};
    uint64_t end_ts{std::numeric_limits<uint64_t>::max()};
    VersionPayload payload;
    lsn_t commit_lsn{0};  // D4: commit durable LSN for reader dependency.
  };
  struct PendingVersion {
    txn_id_t owner{0};
    std::thread::id owner_thread{};
    VersionPayload payload;
    bool staged{false};
  };
  struct VersionChain {
    std::vector<CommittedVersion> committed;
    std::optional<PendingVersion> pending;
  };
  [[nodiscard]] Status CommitVersions(Transaction& txn, lsn_t commit_lsn);
  void AbortVersions(Transaction& txn);
  void ForgetTransaction(Transaction& txn) noexcept;
  void GarbageCollectVersions(mvcc::GcSweepWakeupFence* out_fence = nullptr,
                              bool* out_fence_valid = nullptr,
                              bool force_full_scan = false);

  [[nodiscard]] uint64_t AllocatePendingCommit();
  void PublishCommit(uint64_t ts);
  static constexpr uint64_t kGcCommitThreshold = 8;
  static constexpr uint64_t kGcFullScanChainLimit = 8192;
  static constexpr size_t kGcPassDivisor = 4;
  static constexpr uint64_t kGcPinWarnAgeCommits = 100'000;
  void StartGcWorker();
  void StopDeadlockDetectorLocked() noexcept;
  void GcWorkerLoop();
  void MaybeWarnGcPin(const std::optional<uint64_t>& oldest_snapshot,
                      txn_id_t oldest_snapshot_txn, uint64_t total_chains);
  void MoveActiveTransaction(Transaction* from, Transaction* to);

  static constexpr size_t kVersionShardCount = 256;
  static_assert(std::has_single_bit(kVersionShardCount));

  template <typename T>
  struct alignas(64) CacheLineSlot {
    T value{};
  };

  struct alignas(64) VersionShard {
    mutable std::mutex mutex;
    std::condition_variable write_intent_released;
    std::atomic<uint32_t> waiter_count{0};
    std::unordered_map<RowPosition, VersionChain> versions;
  };

  [[nodiscard]] static constexpr size_t VersionShardIndex(
      const RowPosition& rp) noexcept {
    return static_cast<size_t>(
        SplitMix64(HashCombine64(rp.page_id, static_cast<uint64_t>(rp.slot))) &
        (kVersionShardCount - 1));
  }
  static constexpr size_t kPageChainShardCount = 256;
  static_assert(std::has_single_bit(kPageChainShardCount));
  [[nodiscard]] static constexpr size_t PageChainShardIndex(
      page_id_t pid) noexcept {
    return static_cast<size_t>(SplitMix64(pid) & (kPageChainShardCount - 1));
  }
  [[nodiscard]] bool VersionShardIdle(const RowPosition& rp) const {
    return page_chain_counts_[PageChainShardIndex(rp.page_id)].value.load(
               std::memory_order_acquire) == 0;
  }
  static constexpr size_t kIndexReservationShardCount = 64;
  static_assert(std::has_single_bit(kIndexReservationShardCount));
  struct alignas(64) IndexReservationShard {
    mutable std::mutex mutex;
    mutable std::condition_variable released;
    std::unordered_map<page_id_t, std::unordered_map<txn_id_t, uint64_t>> bytes;
    std::unordered_map<txn_id_t, size_t> owner_pages;
  };
  [[nodiscard]] static constexpr size_t IndexReservationShardIndex(
      page_id_t pid) noexcept {
    return static_cast<size_t>(SplitMix64(pid) &
                               (kIndexReservationShardCount - 1));
  }
  std::array<IndexReservationShard, kIndexReservationShardCount>
      index_reservations_;
  alignas(64) mutable std::atomic<size_t> index_reservation_owner_entries_{0};
  alignas(64) std::atomic<uint64_t> reservation_release_epoch_{0};
  mutable std::mutex reservation_drain_mu_;
  mutable std::condition_variable reservation_drain_cv_;
  static void ClearTxnStagedWalState(Transaction& txn) noexcept;
  void ReleaseIndexUndoReservations(Transaction& txn);
  bool DropPendingVersion(Transaction& txn, const RowPosition& rp,
                          bool require_staged);
  void PurgePageVersions(page_id_t pid, txn_id_t keep_owner);
  [[nodiscard]] static const PendingVersion* PendingLocked(
      const VersionShard& shard, const RowPosition& rp);
  [[nodiscard]] static const CommittedVersion* FindVisibleVersion(
      const VersionChain& chain, uint64_t ts) noexcept;
  [[nodiscard]] txn_id_t PendingOwner(const RowPosition& rp) const;
  Status CheckIntentEntry(Transaction& txn) const;
  Status WaitForIntentReleaseLocked(
      std::unique_lock<std::mutex>& lock, VersionShard& shard, Transaction& txn,
      const RowPosition& rp, const char* debug_phase, DeadlockPolicy policy,
      bool check_wait_for_cycle, bool track_wait_for_edge,
      bool measure_conflicts);
  bool FinishAcquireWriteIntentLocked(std::unique_lock<std::mutex>& lock,
                                      VersionShard& shard, Transaction& txn,
                                      const RowPosition& rp,
                                      std::optional<std::string_view> before);
  [[nodiscard]] StatusOr<std::optional<std::string>> ReadVersionImpl(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical, bool resolve_head,
      bool latest_only) const;
  struct LsmCandidates {
    bool indexed{false}, has_log{false};
    lsn_t first{0}, cur{0}, end{0};
    std::vector<lsn_t> lsns;
  };
  static LsmCandidates CollectPendingLsmCandidateLsns(
      const Transaction& txn, std::span<const uint64_t> sorted_hashes,
      bool descending);
  template <typename Fn>
  static void WithVersionShard(VersionShard& shard, Fn&& fn);
  template <typename Fn>
  void ForEachVersionShard(Fn&& fn, size_t begin = 0,
                           size_t count = kVersionShardCount);
  using VersionMapIter =
      std::unordered_map<RowPosition, VersionChain>::iterator;
  VersionMapIter EraseChainLocked(VersionShard& shard, VersionMapIter it,
                                  SegVec* drops);
  VersionChain& GetOrCreateVersionChain(VersionShard& shard,
                                        const RowPosition& rp);
  void ForgetVersionChain(const RowPosition& rp);
  void MarkPendingIndexMutation(page_id_t index_root);
  void ResolveIndexMutations(Transaction& txn,
                             std::optional<uint64_t> commit_ts);
  [[nodiscard]] uint64_t ForgetThroughTsForDisable() const noexcept {
    return commit_timestamp_.load(std::memory_order_acquire) + 1;
  }
  void FinishIndexKeyChanges(txn_id_t owner, page_id_t index_root,
                             std::optional<uint64_t> commit_ts);
  void NotePublishedCommitLsn(lsn_t lsn) noexcept {
    if (lsn != 0) {
      detail::AtomicFetchMax(last_published_commit_lsn_, lsn,
                             std::memory_order_release);
    }
  }
  [[nodiscard]] lsn_t LastPublishedCommitLsn() const noexcept {
    return last_published_commit_lsn_.load(std::memory_order_acquire);
  }

  alignas(64) std::atomic<bool> index_key_tracking_complete_{true};
  std::atomic<bool> synchronous_commit_{true};
  mutable std::atomic<bool> fail_stop_{false};
  std::atomic<bool> metrics_enabled_{false};
  std::atomic<bool> gc_stop_{false};
  std::atomic<uint8_t> deadlock_policy_{
      static_cast<uint8_t>(DeadlockPolicy::kDeadlockDetect)};
  std::atomic<bool> deadlock_detector_stop_{false};

  alignas(64) std::atomic<lsn_t> last_published_commit_lsn_{0};
  alignas(64) std::atomic<uint64_t> commit_timestamp_{0};
  alignas(64) std::atomic<uint64_t> stable_timestamp_{0};
  alignas(64) mutable std::mutex pending_commits_mutex_;
  std::set<uint64_t> unpublished_commits_;
  alignas(64) std::atomic<uint64_t> max_committed_begin_ts_{0};
  struct alignas(64) IndexMutationShardState {
    std::atomic<uint64_t> max_ts{0};
    std::atomic<uint64_t> pending{0};
  };
  std::array<IndexMutationShardState, kIndexMutationShardCount>
      index_mutation_shards_{};
  alignas(64) std::atomic<uint64_t> pending_index_mutation_count_{0};
  mutable std::array<CacheLineSlot<std::shared_mutex>, kIndexMutationShardCount>
      index_gates_{};
  struct PendingIndexKeys {
    txn_id_t owner;
    page_id_t root;
    std::vector<std::string> keys;
  };
  struct CommittedIndexKey {
    page_id_t root;
    uint64_t commit_ts;
    std::string key;
  };
  struct IndexKeyHistory {
    bool precise{true};
    size_t pending_bytes{0}, pending_keys{0}, history_bytes{0};
    uint64_t forgotten_through_ts{0};
    std::vector<PendingIndexKeys> pending;
    std::deque<CommittedIndexKey> committed;
    void Disable(uint64_t forget_through_ts) noexcept {
      precise = false;
      forgotten_through_ts = std::max(forget_through_ts, forgotten_through_ts);
      pending.clear();
      committed.clear();
      pending_bytes = pending_keys = history_bytes = 0;
    }
  };
  static std::vector<PendingIndexKeys>::iterator FindPendingIndexKeys(
      IndexKeyHistory& history, txn_id_t owner, page_id_t root);
  std::array<IndexKeyHistory, kIndexMutationShardCount> index_key_history_{};
  mutable std::array<VersionShard, kVersionShardCount> version_shards_;
  std::array<CacheLineSlot<std::atomic<int64_t>>, kPageChainShardCount>
      page_chain_counts_{};
  struct alignas(64) PageChainShard {
    mutable std::mutex mutex;
    FlatHashMap<page_id_t, uint32_t> counts;
  };
  mutable std::array<PageChainShard, kPageChainShardCount> page_chain_shards_{};
  FlatHashMap<txn_id_t, uint64_t> active_snapshots_;
  PageManager* const page_manager_;
  Logger* const logger_;
  RecoveryManager* const recovery_;
  alignas(64) mutable std::mutex transaction_table_lock;
  alignas(64) std::atomic<uint64_t> wal_wait_count_{0};
  std::atomic<uint64_t> wal_wait_ns_{0};
  alignas(64) mutable std::atomic<uint64_t> index_gate_contended_acquires_{0};
  mutable std::atomic<uint64_t> index_gate_wait_ns_{0};
  mutable std::atomic<uint64_t> index_gate_long_waits_{0};
  alignas(64) mutable std::atomic<uint64_t> index_only_visible_serves_{0};
  alignas(64) mutable std::atomic<uint64_t> index_scan_prefetch_pages_{0};
  alignas(64) std::atomic<uint64_t> write_intent_attempts_{0};
  std::atomic<uint64_t> write_intent_conflicts_{0};
  std::atomic<uint64_t> write_intent_mutex_wait_ns_{0};
  std::atomic<uint64_t> commit_shard_mutex_wait_ns_{0};

  static constexpr size_t kDefaultWalRereadThresholdBytes = size_t{4} << 20;
  static constexpr size_t kDefaultWriteSetSpillEntries = 4096;
  std::atomic<size_t> wal_reread_threshold_bytes_{
      kDefaultWalRereadThresholdBytes};
  std::atomic<size_t> write_set_spill_threshold_entries_{
      kDefaultWriteSetSpillEntries};
  std::atomic<uint64_t> wal_reread_activations_{0};
  mutable std::atomic<uint64_t> wal_reread_bytes_{0};
  std::atomic<uint64_t> write_set_spills_{0};
  std::atomic<uint64_t> write_set_spilled_bytes_{0};
  mutable std::mutex write_set_spill_mu_;
  std::shared_ptr<SpillStore> write_set_spill_store_;

  static constexpr size_t kDefaultVersionSpillThresholdBytes = size_t{4} << 20;
  static constexpr size_t kVersionSpillSegmentBytes = size_t{256} << 10;
  std::atomic<size_t> version_spill_threshold_bytes_{
      kDefaultVersionSpillThresholdBytes};
  alignas(64) std::atomic<uint64_t> next_version_payload_seq_{1};
  alignas(64) std::atomic<uint64_t> version_payload_resident_bytes_{0};
  alignas(64) std::atomic<size_t> version_payload_kTx_charged_{0};
  std::atomic<uint64_t> version_spills_{0};
  std::atomic<uint64_t> version_spill_bytes_{0};
  std::atomic<bool> version_spill_running_{false};
  std::atomic<size_t> version_spill_shard_cursor_{0};
  mutable std::mutex version_spill_mu_;
  std::shared_ptr<SpillStore> version_spill_store_;
  std::shared_ptr<SpilledVersionSegment> active_version_segment_;
  size_t active_version_segment_bytes_{0};
  std::atomic<int64_t> last_version_spill_warn_ms_{0};

  [[nodiscard]] size_t EffectiveVersionSpillThresholdBytes() const noexcept {
    return detail::CapByTxPool(
        version_spill_threshold_bytes_.load(std::memory_order_acquire),
        size_t{4} << 10, 4);
  }
  [[nodiscard]] bool ShouldSpillVersions() const noexcept {
    return version_payload_resident_bytes_.load(std::memory_order_relaxed) >
           EffectiveVersionSpillThresholdBytes();
  }
  [[nodiscard]] uint64_t TotalPageChains() const noexcept;
  struct SnapshotHorizon {
    std::optional<uint64_t> oldest_snapshot;
    txn_id_t oldest_txn{0};
    uint64_t gc_horizon{0};
    lsn_t durable_lsn{std::numeric_limits<lsn_t>::max()};
    size_t active_count{0};
  };
  [[nodiscard]] SnapshotHorizon CaptureSnapshotHorizon() const;
  std::string FormatActiveTxnState(txn_id_t id, bool prefix_status,
                                   bool include_tid) const;
  void AddVersionPayloadBytes(size_t bytes) noexcept;
  void ReleaseVersionPayloadBytes(size_t bytes) noexcept;
  void ReleaseAndCollectPayload(VersionPayload* payload,
                                SegVec* drops) noexcept;
  void AssignInlinePayload(VersionPayload* dst,
                           std::optional<std::string> value,
                           SegPtr* displaced_seg = nullptr) noexcept;
  bool InstallBaseVersionLocked(VersionChain* chain,
                                std::optional<std::string> before);
  [[nodiscard]] static StatusOr<std::optional<std::string>>
  ReadSpilledVersionPayload(const SpilledPayloadRef& ref);
  [[nodiscard]] bool WoundActiveTxnAndNotifyShards(txn_id_t target,
                                                   bool notify_table_tail);
  void InvalidateAllActiveVersionReadCaches() const;
  void RollbackCommitVersions(uint64_t commit_ts, lsn_t commit_lsn);
  [[nodiscard]] static size_t SumForeignIndexBytesLocked(
      const IndexReservationShard& shard, page_id_t pid, txn_id_t self);
  void ReleaseChainLocked(VersionChain* chain, SegVec* drops) noexcept;
  Status RunAbortUndo(Transaction& txn, const char* ctx, bool fail_stop_on_err,
                      bool fail_stop_on_throw) noexcept;
  Status AppendTerminatorLogLocked(Transaction& txn, LogRecord&& lr,
                                   lsn_t* start_out = nullptr,
                                   lsn_t* end_out = nullptr);
  void FinishTxnFailureNoexcept(Transaction& txn, TransactionStatus status,
                                const char* context, bool release_edges,
                                bool abort_ool, bool set_fail_stop) noexcept;
  struct BackwardWalkResult {
    bool finished{false}, bad_prev{false};
    lsn_t failed_lsn{0};
  };
  template <typename Visitor>
  bool ReplayWalLsnsImpl(std::span<const lsn_t> lsns, lsn_t end_lsn,
                         uint64_t txn_id, const char* ctx,
                         Visitor&& on_record) const;
  template <typename Visitor>
  BackwardWalkResult WalkWalBackwardImpl(lsn_t cur, lsn_t first,
                                         uint64_t txn_id, const char* ctx,
                                         Visitor&& on_record) const;
  void MaybeSpillColdVersionPayloads() noexcept;
  void SpillColdVersionPayloadsLockedSweep();
  void ResetActiveVersionSegmentIfIdle() noexcept;

  [[nodiscard]] bool CanWalReread() const noexcept {
    return logger_ != nullptr && recovery_ != nullptr;
  }
  [[nodiscard]] size_t EffectiveWalRereadThresholdBytes() const noexcept {
    return detail::CapByTxPool(
        wal_reread_threshold_bytes_.load(std::memory_order_acquire),
        size_t{4} << 10, 4);
  }
  [[nodiscard]] size_t EffectiveWriteSetSpillThresholdEntries() const noexcept {
    return detail::CapByTxPool(
        write_set_spill_threshold_entries_.load(std::memory_order_acquire), 16,
        size_t{320});
  }
  [[nodiscard]] std::shared_ptr<SpillStore> GetOrCreateWriteSetSpillStore();
  void RecordWalRereadActivation() noexcept {
    wal_reread_activations_.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordWalRereadBytes(size_t bytes) const noexcept {
    wal_reread_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  }
  void RecordWriteSetSpill(uint64_t bytes, bool initial_spill) noexcept {
    if (initial_spill) {
      write_set_spills_.fetch_add(1, std::memory_order_relaxed);
    }
    if (bytes > 0) {
      write_set_spilled_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
  }
  bool ReadWalRecordAt(lsn_t lsn, LogRecord* dst,
                       size_t* bytes_read_out = nullptr) const;
  bool WalkWalRecordsForward(
      txn_id_t owner, lsn_t first_lsn, lsn_t end_lsn,
      const std::function<void(lsn_t, LogRecord&)>& on_record,
      const char* caller_name) const;
  Status ApplyTransactionAbortRecords(Transaction& txn);
  Status ApplyTransactionCommitRecords(Transaction& txn, lsn_t commit_start,
                                       lsn_t commit_end);
  bool FindPendingLsmWriteViaWal(const Transaction& txn, page_id_t root,
                                 std::string_view key, std::string* value,
                                 bool* deleted) const;
  Status ForEachPendingLsmWritesBatchViaWal(
      const Transaction& txn, page_id_t root,
      std::span<const std::string_view> keys,
      const std::function<void(size_t, const LogRecord&)>& fn) const;

  // Declared last so background worker only starts after members initialize.
  alignas(64) std::atomic<uint64_t> commits_since_gc_{0};
  alignas(64) std::atomic<size_t> gc_cursor_{0};
  std::mutex gc_mutex_;
  std::condition_variable gc_cv_;
  std::thread gc_worker_;
  std::atomic<uint64_t> gc_pin_warn_chain_limit_{kGcFullScanChainLimit};
  std::atomic<uint64_t> gc_pin_warn_age_commits_{kGcPinWarnAgeCommits};
  std::atomic<int64_t> last_gc_pin_warn_ms_{0};
  std::atomic<uint64_t> gc_pin_warn_count_{0};
  static constexpr std::chrono::milliseconds kGcPinWarnInterval{10 * 60 * 1000};

  std::atomic<int64_t> write_intent_wait_limit_ms_{5'000};
  std::atomic<size_t> max_concurrent_intent_waiters_{0};
  alignas(64) mutable std::atomic<size_t> active_intent_waiters_{0};

  class IntentWaiterSlotGuard;
  static int64_t WriteIntentWaitLimitMsFromEnv();
  std::atomic<int64_t> last_intent_timeout_warn_ms_{0};
  static constexpr std::chrono::milliseconds kIntentTimeoutWarnInterval{60 *
                                                                        1000};
  std::atomic<uint64_t> write_intent_wait_timeouts_{0};
  std::atomic<int64_t> durability_barrier_waits_{0};
  std::atomic<uint64_t> write_intent_holder_abort_giveups_{0};
  // Released before WAL fsync or Abort() (docs/lock_order.md rule 2a).
  mutable std::shared_mutex layout_commit_mu_;
  std::thread deadlock_detector_;
  mutable std::mutex deadlock_detector_mutex_;
  mutable std::mutex wait_for_mu_;
  struct WaitForEdge {
    RowPosition row;
    txn_id_t holder{};
    uint64_t since_gen{0};
  };
  FlatHashMap<txn_id_t, WaitForEdge> wait_for_edges_;
  alignas(64) std::atomic<int64_t> wait_for_edge_count_{0};
  std::atomic<uint64_t> wait_for_generation_{0};
  void DeadlockDetectorLoop();
  std::mutex deadlock_detector_mu_;
  std::condition_variable deadlock_detector_cv_;
  void AddWaitForEdge(txn_id_t waiter, txn_id_t holder, RowPosition row);
  [[nodiscard]] bool ExtendIntentDeadlineForDurabilityBarrier(
      std::chrono::steady_clock::time_point wait_begin,
      std::chrono::steady_clock::time_point* deadline) const;
  void RecordIntentWaitTimeout(const Transaction& txn, const RowPosition& rp);
  void RemoveWaitForEdge(txn_id_t waiter);
  void RemoveWaitForEdgesOf(txn_id_t holder);

  void NotifyCatalogCommitted(uint64_t commit_ts) noexcept;
  mutable std::mutex catalog_commit_cb_mu_;
  std::shared_ptr<const CatalogCommitCallback> catalog_commit_cb_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TRANSACTION_MANAGER_HPP
