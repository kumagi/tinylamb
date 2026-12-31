/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
#include <iosfwd>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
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
#include "common/status_or.hpp"
#include "page/page_type.hpp"
#include "page/row_position.hpp"
#include "transaction/gc_wakeup.hpp"

namespace tinylamb {

namespace detail {
inline constexpr auto kRlx = std::memory_order_relaxed;
inline constexpr auto kAcq = std::memory_order_acquire;
inline constexpr auto kRel = std::memory_order_release;
inline constexpr auto kAcqRel = std::memory_order_acq_rel;

template <typename T>
inline void AtomicFetchMax(std::atomic<T>& dst, T val,
                           std::memory_order ok = kRlx) noexcept {
  T cur = dst.load(kRlx);
  while (cur < val && !dst.compare_exchange_weak(cur, val, ok, kRlx)) {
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
  uint64_t index_gate_contended_acquires{0};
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

class TransactionManager {  // NOLINT(clang-analyzer-optin.performance.Padding)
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

  void SetSynchronousCommit(bool e) { synchronous_commit_.store(e); }
  [[nodiscard]] bool SynchronousCommit() const {
    return synchronous_commit_.load();
  }
  void SetMetricsEnabled(bool e) { metrics_enabled_.store(e, detail::kRlx); }
  struct WaitEdgeWindow {
    uint64_t start{0}, end{0};
  };

  // Lean proof:
  // lean/TinylambOpt/Transactions/DeadlockCycleInstant.lean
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
  void SetDeadlockPolicy(DeadlockPolicy policy);
  [[nodiscard]] DeadlockPolicy GetDeadlockPolicy() const {
    return static_cast<DeadlockPolicy>(deadlock_policy_.load(detail::kAcq));
  }
  void SetWriteIntentWaitLimit(std::chrono::milliseconds lim) {
    write_intent_wait_limit_ms_.store(lim.count(), detail::kRel);
  }
  [[nodiscard]] std::chrono::milliseconds GetWriteIntentWaitLimit() const {
    return std::chrono::milliseconds(
        write_intent_wait_limit_ms_.load(detail::kAcq));
  }
  void SetMaxConcurrentIntentWaiters(size_t lim) {
    max_concurrent_intent_waiters_.store(lim, detail::kRel);
  }
  [[nodiscard]] size_t GetMaxConcurrentIntentWaiters() const {
    return max_concurrent_intent_waiters_.load(detail::kAcq);
  }
  static constexpr std::chrono::milliseconds kDurabilityIntentWaitFloor{60'000};
  void BeginDurabilityBarrier() noexcept {
    durability_barrier_waits_.fetch_add(1, detail::kAcqRel);
  }
  void EndDurabilityBarrier() noexcept {
    durability_barrier_waits_.fetch_sub(1, detail::kAcqRel);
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
    return fail_stop_.load(detail::kAcq);
  }
  Status Abort(Transaction& txn);
  bool AcquireWriteIntent(
      Transaction& txn, const RowPosition& rp, bool wait,
      std::optional<std::string_view> before = std::nullopt);
  [[nodiscard]] bool HasForeignWriteIntent(const Transaction& txn,
                                           const RowPosition& rp) const;
  [[nodiscard]] bool HoldsWriteIntent(const Transaction& txn,
                                      const RowPosition& rp) const;
  Status WaitForRowWriteIntent(Transaction& txn, const RowPosition& rp);

  void SetWalRereadThresholdBytesForTest(size_t b) noexcept {
    wal_reread_threshold_bytes_.store(b, detail::kRel);
  }
  void SetWriteSetSpillThresholdForTest(size_t n) noexcept {
    write_set_spill_threshold_entries_.store(n, detail::kRel);
  }
  void SetVersionSpillThresholdBytesForTest(size_t b) noexcept {
    version_spill_threshold_bytes_.store(b, detail::kRel);
  }
  void SetGcPinWarnThresholdsForTest(uint64_t chain_limit,
                                     uint64_t age_commits) noexcept {
    gc_pin_warn_chain_limit_.store(chain_limit, detail::kRel);
    gc_pin_warn_age_commits_.store(age_commits, detail::kRel);
    last_gc_pin_warn_ms_.store(0, detail::kRel);
  }
  [[nodiscard]] uint64_t GcPinWarnCountForTest() const noexcept {
    return gc_pin_warn_count_.load(detail::kAcq);
  }
  [[nodiscard]] uint64_t CurrentCommitTimestamp() const {
    return commit_timestamp_.load();
  }
  // Highest commit timestamp allocated to a non-stats-only transaction (data
  // or catalog). Used by index builds so background/sync auto-analyze commits
  // to the statistics tree do not spuriously invalidate an open snapshot.
  [[nodiscard]] uint64_t CurrentDataCommitTimestamp() const {
    return last_data_commit_timestamp_.load();
  }
  [[nodiscard]] uint64_t StableTimestamp() const {
    return stable_timestamp_.load(detail::kAcq);
  }
  using CatalogCommitCallback = std::function<void(uint64_t commit_ts)>;
  // Empty `tables` indicates a full stats-cache invalidation.
  using StatsCommitCallback = std::function<void(
      uint64_t commit_ts, std::span<const std::string> tables)>;
  void SetCatalogCommitCallback(CatalogCommitCallback cb);
  void SetStatsCommitCallback(StatsCommitCallback cb);
  // Briefly quiesces in-flight PreCommit layout-meta WAL append/apply windows
  // (used by CheckpointManager before snapshotting PageManager layout meta).
  [[nodiscard]] std::unique_lock<std::shared_mutex>
  AcquireLayoutCommitBarrier() {
    return std::unique_lock<std::shared_mutex>(layout_commit_mu_);
  }
  // Returns nullopt when caller's physical page image is authoritative.
  StatusOr<std::optional<std::string>> ReadVersion(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical, bool resolve_head = true) const;
  StatusOr<std::optional<std::string>> ReadLatestVersion(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical) const;
  [[nodiscard]] bool HasVersionChain(const RowPosition& rp) const;
  [[nodiscard]] bool HasPageVersionChains(page_id_t pid) const;
  [[nodiscard]] bool HasAnyPageVersionChains() const noexcept {
    return fail_stop_.load(detail::kAcq) ||
           std::ranges::any_of(page_chain_counts_, [](const auto& s) {
             return s.value.load(detail::kAcq) != 0;
           });
  }
  void SweepCommittedVersionChains();
  void VisitLiveVersionImages(
      const std::function<void(std::string_view)>& visitor) const;
  void RecordIndexOnlyVisibleServe() const {
    index_only_visible_serves_.fetch_add(1, detail::kRlx);
  }
  void RecordIndexScanPrefetch() const {
    index_scan_prefetch_pages_.fetch_add(1, detail::kRlx);
  }
  void InvalidatePageVersions(page_id_t pid, Transaction* reclaimer);
  void CommitRecycledPageAllocation(Transaction& txn, page_id_t pid);
  static constexpr size_t kIndexMutationShardCount = 256;
  static_assert((kIndexMutationShardCount & (kIndexMutationShardCount - 1)) ==
                0);
  [[nodiscard]] static size_t IndexMutationShardIndex(page_id_t root) {
    return static_cast<size_t>(SplitMix64(root) &
                               (kIndexMutationShardCount - 1));
  }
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
  [[nodiscard]] uint64_t IndexMutationEpoch(
      page_id_t index_root) const noexcept;

  class IndexGate {
   public:
    void LockShared() noexcept {
      std::unique_lock<std::mutex> lk(mu_);
      cv_.wait(lk, [&] { return !writer_ && waiting_writers_ == 0; });
      ++readers_;
    }
    [[nodiscard]] bool TryLockShared() noexcept {
      std::scoped_lock lk(mu_);
      if (writer_ || waiting_writers_ > 0) {
        return false;
      }
      ++readers_;
      return true;
    }
    void UnlockShared() noexcept {
      std::unique_lock<std::mutex> lk(mu_);
      const bool notify = (--readers_ == 0 && waiting_writers_ > 0);
      lk.unlock();
      if (notify) {
        cv_.notify_all();
      }
    }
    void LockExclusive() noexcept {
      std::unique_lock<std::mutex> lk(mu_);
      ++waiting_writers_;
      cv_.wait(lk, [&] { return !writer_ && readers_ == 0; });
      --waiting_writers_;
      writer_ = true;
    }
    void UnlockExclusive() noexcept {
      std::unique_lock<std::mutex> lk(mu_);
      writer_ = false;
      lk.unlock();
      cv_.notify_all();
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    uint32_t readers_{0};
    uint32_t waiting_writers_{0};
    bool writer_{false};
  };

  class IndexWriteGuard {
   public:
    IndexWriteGuard() = default;
    explicit IndexWriteGuard(IndexGate& gate) noexcept
        : gate_(&gate), owned_(true) {
      gate_->LockExclusive();
    }
    IndexWriteGuard(IndexWriteGuard&& o) noexcept
        : gate_(std::exchange(o.gate_, nullptr)),
          owned_(std::exchange(o.owned_, false)) {}
    IndexWriteGuard& operator=(IndexWriteGuard&& o) noexcept {
      if (this != &o) {
        unlock();
        gate_ = std::exchange(o.gate_, nullptr);
        owned_ = std::exchange(o.owned_, false);
      }
      return *this;
    }
    IndexWriteGuard(const IndexWriteGuard&) = delete;
    IndexWriteGuard& operator=(const IndexWriteGuard&) = delete;
    ~IndexWriteGuard() { unlock(); }
    [[nodiscard]] bool owns_lock() const noexcept { return owned_; }
    void unlock() noexcept {
      if (owned_) {
        owned_ = false;
        gate_->UnlockExclusive();
      }
    }

   private:
    IndexGate* gate_{nullptr};
    bool owned_{false};
  };

  class IndexReadGuard {
   public:
    IndexReadGuard() = default;
    explicit IndexReadGuard(IndexGate& gate);
    static IndexReadGuard Borrowed() noexcept {
      IndexReadGuard g;
      g.borrowed_ = true;
      return g;
    }
    IndexReadGuard(IndexReadGuard&& o) noexcept
        : tracked_gate_(std::exchange(o.tracked_gate_, nullptr)),
          owner_count_(std::move(o.owner_count_)),
          lock_owned_(std::exchange(o.lock_owned_, false)),
          borrowed_(std::exchange(o.borrowed_, false)) {}
    IndexReadGuard& operator=(IndexReadGuard&& o) noexcept;
    IndexReadGuard(const IndexReadGuard&) = delete;
    IndexReadGuard& operator=(const IndexReadGuard&) = delete;
    ~IndexReadGuard();
    [[nodiscard]] bool HoldsLock() const noexcept {
      return lock_owned_ || borrowed_;
    }
    // True iff pausing this handle releases every L3 shard held by the
    // calling thread (no nested guard on this shard or any other shard).
    [[nodiscard]] bool IsSoleOwner() const noexcept;

   private:
    friend class TransactionManager;
    IndexGate* tracked_gate_{nullptr};
    // Shared with acquiring thread's tls_read_gates slot so cross-thread
    // release decrements the acquiring thread's count without dangling or UB.
    std::shared_ptr<std::atomic<uint32_t>> owner_count_;
    bool lock_owned_{false};
    bool borrowed_{false};
  };
  [[nodiscard]] std::optional<std::vector<std::string>>
  IndexKeyChangesSinceSnapshot(const Transaction& txn, page_id_t index_root,
                               const IndexReadGuard& guard) const;
  void TrackIndexKeyMutation(txn_id_t owner, page_id_t index_root,
                             std::string_view key);
  void DisableIndexKeyTracking() {
    index_key_tracking_complete_.store(false, detail::kRel);
  }
  [[nodiscard]] std::pair<uint64_t, bool> IndexKeyHistoryStateForTest(
      page_id_t root) const {
    const auto& h = index_key_history_[IndexMutationShardIndex(root)];
    return {h.forgotten_through_ts, h.precise};
  }
  // True iff the calling thread holds any IndexReadGuard (L3) on any shard.
  [[nodiscard]] static bool ThreadHoldsIndexReadGuard() noexcept;
  [[nodiscard]] IndexReadGuard AcquireIndexReadGuard(
      page_id_t index_root) const {
    return IndexReadGuard(
        index_gates_[IndexMutationShardIndex(index_root)].value);
  }
  [[nodiscard]] IndexWriteGuard AcquireIndexWriteGuard(
      page_id_t index_root) const;
  [[nodiscard]] std::vector<IndexWriteGuard> AcquireIndexWriteGuards(
      const std::vector<page_id_t>& index_roots) const;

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

  using Ms = std::chrono::milliseconds;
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
    uint32_t length{0}, crc32{0};
  };
  struct VersionPayload {
    bool has_value{false}, spilled{false};
    uint64_t seq{0};
    std::string inline_data;
    SpilledPayloadRef spill;
    [[nodiscard]] size_t InlineBytes() const noexcept {
      return (!spilled && has_value) ? inline_data.size() : 0;
    }
  };
  struct CommittedVersion {
    uint64_t begin_ts{0}, end_ts{std::numeric_limits<uint64_t>::max()};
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
  static constexpr uint64_t kGcCommitThreshold = 8,
                            kGcFullScanChainLimit = 8192,
                            kGcPinWarnAgeCommits = 100'000;
  static constexpr size_t kGcPassDivisor = 4, kVersionShardCount = 256,
                          kPageChainShardCount = 256;
  static_assert(std::has_single_bit(kVersionShardCount) &&
                std::has_single_bit(kPageChainShardCount));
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
  static constexpr size_t VersionShardIndex(const RowPosition& rp) noexcept {
    return static_cast<size_t>(
        SplitMix64(HashCombine64(rp.page_id, static_cast<uint64_t>(rp.slot))) &
        (kVersionShardCount - 1));
  }
  static constexpr size_t PageChainShardIndex(page_id_t pid) noexcept {
    return static_cast<size_t>(SplitMix64(pid) & (kPageChainShardCount - 1));
  }
  bool VersionShardIdle(const RowPosition& rp) const {
    return page_chain_counts_[PageChainShardIndex(rp.page_id)].value.load(
               detail::kAcq) == 0;
  }

  Status CommitVersions(Transaction& txn, lsn_t commit_lsn);
  void AbortVersions(Transaction& txn);
  void ForgetTransaction(Transaction& txn) noexcept;
  void GarbageCollectVersions(mvcc::GcSweepWakeupFence* out_fence = nullptr,
                              bool* out_valid = nullptr,
                              bool force_full_scan = false);
  uint64_t AllocatePendingCommit(bool stats_only = false);
  void PublishCommit(uint64_t ts);
  void StartDeadlockDetectorLocked(bool warn_only);
  void DeadlockDetectorLoop();
  void GcWorkerLoop();
  void MoveActiveTransaction(Transaction* from, Transaction* to);
  static void ClearTxnStagedWalState(Transaction& txn) noexcept;
  bool DropPendingVersion(Transaction& txn, const RowPosition& rp,
                          bool require_staged);
  void PurgePageVersions(page_id_t pid, txn_id_t keep_owner);
  bool AcquireOrWaitWriteIntent(Transaction& txn, const RowPosition& rp,
                                bool acquire, bool wait,
                                std::optional<std::string_view> before,
                                Status* status_out);
  Status WaitForIntentReleaseLocked(std::unique_lock<std::mutex>& lock,
                                    VersionShard& shard, Transaction& txn,
                                    const RowPosition& rp, const char* phase,
                                    DeadlockPolicy policy, bool check_cycle,
                                    bool track_edge, bool measure);
  StatusOr<std::optional<std::string>> ReadVersionImpl(
      const Transaction& txn, const RowPosition& rp,
      std::optional<std::string_view> physical, bool resolve_head,
      bool latest_only) const;
  using VersionMapIter =
      std::unordered_map<RowPosition, VersionChain>::iterator;
  VersionMapIter EraseChainLocked(VersionShard& shard, VersionMapIter it,
                                  SegVec* drops);
  VersionChain& GetOrCreateVersionChain(VersionShard& shard,
                                        const RowPosition& rp);
  void ForgetVersionChain(const RowPosition& rp);
  void ResolveIndexMutations(Transaction& txn, std::optional<uint64_t> ts);
  bool ShouldSpillVersions() const noexcept;
  uint64_t TotalPageChains() const noexcept;
  struct SnapshotHorizon {
    std::optional<uint64_t> oldest_snapshot;
    txn_id_t oldest_txn{0};
    uint64_t gc_horizon{0};
    lsn_t durable_lsn{std::numeric_limits<lsn_t>::max()};
    size_t active_count{0};
  };
  SnapshotHorizon CaptureSnapshotHorizon() const;
  std::string FormatActiveTxnState(txn_id_t id, bool prefix, bool tid) const;
  void AdjustVersionPayloadBytes(size_t bytes, bool add) noexcept;
  void ReleaseAndCollectPayload(VersionPayload* payload,
                                SegVec* drops) noexcept;
  void AssignInlinePayload(VersionPayload* dst,
                           std::optional<std::string> value,
                           SegPtr* displaced = nullptr) noexcept;
  bool InstallBaseVersionLocked(VersionChain* chain,
                                std::optional<std::string> before);
  bool WoundActiveTxnAndNotifyShards(txn_id_t target, bool notify_tail);
  void ReleaseChainLocked(VersionChain* chain, SegVec* drops) noexcept;
  Status RunAbortUndo(Transaction& txn, const char* ctx, bool fs_err,
                      bool fs_throw) noexcept;
  Status AppendTerminatorLogLocked(Transaction& txn, LogRecord&& lr,
                                   lsn_t* start_out = nullptr,
                                   lsn_t* end_out = nullptr);
  void FinishTxnFailureNoexcept(Transaction& txn, TransactionStatus status,
                                const char* ctx, bool rel_edges, bool abort_ool,
                                bool set_fs) noexcept;
  void MaybeSpillColdVersionPayloads() noexcept;
  void RollbackCommittedVersions(uint64_t ts, lsn_t commit_lsn) noexcept;
  void ResetActiveVersionSegmentIfIdle() noexcept;
  std::shared_ptr<SpillStore> GetOrCreateWriteSetSpillStore();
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
  void AddWaitForEdge(txn_id_t waiter, txn_id_t holder, RowPosition row);
  void RemoveWaitForEdge(txn_id_t waiter);
  void RemoveWaitForEdgesOf(txn_id_t holder);
  void NotifyCatalogCommitted(uint64_t commit_ts) noexcept;
  void NotifyStatsCommitted(uint64_t commit_ts,
                            std::span<const std::string> tables) noexcept;

  alignas(64) std::atomic<bool> index_key_tracking_complete_{true};
  std::atomic<bool> synchronous_commit_{true};
  mutable std::atomic<bool> fail_stop_{false};
  std::atomic<bool> metrics_enabled_{false}, gc_stop_{false};
  std::atomic<uint8_t> deadlock_policy_{
      static_cast<uint8_t>(DeadlockPolicy::kDeadlockDetect)};
  std::atomic<bool> deadlock_detector_stop_{false};

  alignas(64) std::atomic<lsn_t> last_published_commit_lsn_{0};
  alignas(64) std::atomic<uint64_t> commit_timestamp_{0};
  alignas(64) std::atomic<uint64_t> last_data_commit_timestamp_{0};
  alignas(64) std::atomic<uint64_t> stable_timestamp_{0};
  alignas(64) mutable std::mutex pending_commits_mutex_;
  std::set<uint64_t> unpublished_commits_;
  alignas(64) std::atomic<uint64_t> max_committed_begin_ts_{0};
  struct alignas(64) IndexMutationShardState {
    std::atomic<uint64_t> max_ts{0}, pending{0}, epoch{0};
  };
  std::array<IndexMutationShardState, kIndexMutationShardCount>
      index_mutation_shards_{};
  alignas(64) std::atomic<uint64_t> pending_index_mutation_count_{0};
  mutable std::array<CacheLineSlot<IndexGate>, kIndexMutationShardCount>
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
  };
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
  alignas(64) std::atomic<uint64_t> wal_wait_count_{0}, wal_wait_ns_{0};
  alignas(64) mutable std::atomic<uint64_t> index_gate_contended_acquires_{0};
  mutable std::atomic<uint64_t> index_gate_wait_ns_{0},
      index_gate_long_waits_{0};
  alignas(64) mutable std::atomic<uint64_t> index_only_visible_serves_{0};
  alignas(64) mutable std::atomic<uint64_t> index_scan_prefetch_pages_{0};
  alignas(64) std::atomic<uint64_t> write_intent_attempts_{0};
  std::atomic<uint64_t> write_intent_conflicts_{0},
      write_intent_mutex_wait_ns_{0}, commit_shard_mutex_wait_ns_{0};

  static constexpr size_t kDefaultWalRereadThresholdBytes = size_t{4} << 20,
                          kDefaultWriteSetSpillEntries = 4096,
                          kDefaultVersionSpillThresholdBytes = size_t{4} << 20,
                          kVersionSpillSegmentBytes = size_t{256} << 10;
  std::atomic<size_t> wal_reread_threshold_bytes_{
      kDefaultWalRereadThresholdBytes},
      write_set_spill_threshold_entries_{kDefaultWriteSetSpillEntries},
      version_spill_threshold_bytes_{kDefaultVersionSpillThresholdBytes};
  std::atomic<uint64_t> wal_reread_activations_{0}, write_set_spills_{0},
      write_set_spilled_bytes_{0}, version_spills_{0}, version_spill_bytes_{0};
  mutable std::atomic<uint64_t> wal_reread_bytes_{0};
  mutable std::mutex write_set_spill_mu_, version_spill_mu_;
  std::shared_ptr<SpillStore> write_set_spill_store_, version_spill_store_;
  alignas(64) std::atomic<uint64_t> next_version_payload_seq_{1};
  alignas(64) std::atomic<uint64_t> version_payload_resident_bytes_{0};
  alignas(64) std::atomic<size_t> version_payload_kTx_charged_{0};
  std::atomic<bool> version_spill_running_{false};
  std::atomic<size_t> version_spill_shard_cursor_{0};
  std::shared_ptr<SpilledVersionSegment> active_version_segment_;
  size_t active_version_segment_bytes_{0};
  std::atomic<int64_t> last_version_spill_warn_ms_{0};

  // Declared last so background worker only starts after members initialize.
  alignas(64) std::atomic<uint64_t> commits_since_gc_{0};
  alignas(64) std::atomic<size_t> gc_cursor_{0};
  std::mutex gc_mutex_;
  std::condition_variable gc_cv_;
  std::thread gc_worker_;
  std::atomic<uint64_t> gc_pin_warn_chain_limit_{kGcFullScanChainLimit},
      gc_pin_warn_age_commits_{kGcPinWarnAgeCommits};
  std::atomic<int64_t> last_gc_pin_warn_ms_{0}, gc_pin_warn_count_{0};
  static constexpr Ms kGcPinWarnInterval{10 * 60 * 1000};

  std::atomic<int64_t> write_intent_wait_limit_ms_{5'000};
  std::atomic<size_t> max_concurrent_intent_waiters_{0};
  alignas(64) mutable std::atomic<size_t> active_intent_waiters_{0};
  std::atomic<int64_t> last_intent_timeout_warn_ms_{0},
      durability_barrier_waits_{0};
  static constexpr Ms kIntentTimeoutWarnInterval{60 * 1000};
  std::atomic<uint64_t> write_intent_wait_timeouts_{0},
      write_intent_holder_abort_giveups_{0};
  // Released before WAL fsync or Abort() (docs/lock_order.md rule 2a).
  mutable std::shared_mutex layout_commit_mu_;
  std::thread deadlock_detector_;
  mutable std::mutex deadlock_detector_mutex_, wait_for_mu_;
  struct WaitForEdge {
    RowPosition row;
    txn_id_t holder{};
    uint64_t since_gen{0};
  };
  FlatHashMap<txn_id_t, WaitForEdge> wait_for_edges_;
  alignas(64) std::atomic<int64_t> wait_for_edge_count_{0};
  std::atomic<uint64_t> wait_for_generation_{0};
  std::mutex deadlock_detector_mu_;
  std::condition_variable deadlock_detector_cv_;
  mutable std::mutex catalog_commit_cb_mu_;
  std::shared_ptr<const CatalogCommitCallback> catalog_commit_cb_;
  std::shared_ptr<const StatsCommitCallback> stats_commit_cb_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TRANSACTION_MANAGER_HPP
