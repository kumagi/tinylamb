/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAGE_MANAGER_HPP
#define TINYLAMB_PAGE_MANAGER_HPP

#include <array>
#include <atomic>
#include <bit>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "page/out_of_line_store.hpp"
#include "page/page.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "recovery/log_record.hpp"

namespace tinylamb {

class Transaction;
class TransactionManager;
class SpillStore;

enum class TableTailResolution : uint8_t {
  kPublish,
  kDiscard,
  kPoison,
};

// Ref-counted `<db>.lsm.<gen>` fd owner so checkpoint rotation never
// invalidates live run block offsets.
struct ManagedLsmFile {
  ManagedLsmFile() = default;
  ManagedLsmFile(int fd_in, uint64_t gen_in) : fd(fd_in), generation(gen_in) {}
  ManagedLsmFile(const ManagedLsmFile&) = delete;
  ManagedLsmFile& operator=(const ManagedLsmFile&) = delete;
  ManagedLsmFile(ManagedLsmFile&&) = delete;
  ManagedLsmFile& operator=(ManagedLsmFile&&) = delete;
  ~ManagedLsmFile();
  int fd{-1};
  uint64_t generation{0};
};

// Immutable disk-backed sorted run in an LSM-Tree index.
struct LsmSortedRun {
  using Entry = LsmRunEntry;
  uint64_t generation{0};
  uint64_t run_id{0};
  uint64_t entry_count{0};
  // In-memory tombstone count (subset of entry_count; not persisted in v7
  // checkpoints because checkpoint merges run with drop_tombstones=true).
  uint64_t tombstone_count{0};
  bool has_tombstones{false};  // Recorded by stream writer; unused by readers.
  std::vector<LsmRunBlockMeta> blocks{};
  std::shared_ptr<const ManagedLsmFile> file{};

  [[nodiscard]] uint64_t DiskBytes() const noexcept;
};

// Per-tree state for an LSM-Tree index or catalog.
struct LsmTreeState {
  struct MemEntry {
    std::string value{};
    bool deleted{false};
    uint64_t generation{0};
    lsn_t write_lsn{0};  // Uncommitted mutation LSN (diagnostics).
    std::vector<txn_id_t> uncommitted_owners{};
  };
  struct CommittedEntry {
    std::string value{};
    bool deleted{false};
    lsn_t committed_lsn{0};
  };

  mutable std::shared_mutex mutex;
  uint64_t next_generation{
      1};  // Bumped under `mutex` on lookup-visible changes.
  uint64_t destroy_epoch{0};
  size_t active_uncommitted_ops{0};
  bool destroyed{false};
  txn_id_t destroyed_by_txn{0};
  [[nodiscard]] bool DestroyVisibleTo(txn_id_t reader) const noexcept {
    return destroyed && (destroyed_by_txn == 0 || destroyed_by_txn == reader);
  }
  bool committed_destroyed{false};
  lsn_t committed_destroy_lsn{0};
  bool flushing_immutable{false};
  bool compacting{false};
  bool dirty_since_checkpoint{true};
  size_t accounted_bytes{0};
  size_t accounted_committed_bytes{0};
  size_t accounted_emergency_bytes{0};
  size_t accounted_untracked_bytes{0};
  size_t committed_mem_bytes{0};
  size_t committed_mutations_since_flush{0};
  size_t memtable_bytes{0};
  size_t immutable_mem_bytes{0};
  size_t immutable_mutations_since_flush{0};
  size_t runs_bytes{0};
  uint64_t runs_disk_bytes{0};
  uint64_t runs_entry_count{0};
  uint64_t runs_tombstone_count{0};
  uint64_t committed_mem_tombstones{0};
  uint64_t immutable_mem_tombstones{0};
  uint64_t memtable_tombstones{0};

  // Live MemTable (only active uncommitted mutations).
  std::map<std::string, MemEntry, std::less<>> memtable;
  // Committed staging buffer flushed into immutable disk-backed SortedRuns.
  std::map<std::string, CommittedEntry, std::less<>> committed_mem;
  // Frozen snapshot of `committed_mem` currently streaming to `<db>.lsm`.
  std::map<std::string, CommittedEntry, std::less<>> immutable_mem;
  // Immutable SortedRuns ordered from oldest to newest.
  std::vector<LsmSortedRun> runs;

  static constexpr size_t kCompactionThreshold = 4;

  static size_t CommittedEntryBytes(std::string_view key,
                                    const CommittedEntry& c) noexcept {
    return key.size() + c.value.size() + 64;
  }
  static size_t MemEntryBytes(std::string_view key,
                              const MemEntry& m) noexcept {
    return key.size() + m.value.size() +
           (m.uncommitted_owners.capacity() * sizeof(txn_id_t)) + 96;
  }
  static size_t RunBytes(const LsmSortedRun& r) noexcept;

  void SetCommittedEntryLocked(std::string key, CommittedEntry entry);

  template <typename Fn>
  void MutateMemtableEntryLocked(std::string_view key, Fn&& fn) {
    ++next_generation;  // lookup-visible (P3834/386)
    auto it = memtable.find(key);
    if (it == memtable.end()) {
      it = memtable.emplace(std::string(key), MemEntry{}).first;
    } else {
      memtable_bytes -= MemEntryBytes(it->first, it->second);
      if (it->second.deleted) {
        --memtable_tombstones;
      }
    }
    std::forward<Fn>(fn)(it->second);
    memtable_bytes += MemEntryBytes(it->first, it->second);
    if (it->second.deleted) {
      ++memtable_tombstones;
    }
  }

  template <typename Fn>
  void UpdateOrEraseMemtableEntryLocked(std::string_view key, Fn&& fn) {
    auto it = memtable.find(key);
    if (it == memtable.end()) {
      return;
    }
    ++next_generation;  // erase/owner change is lookup-visible (P3834/386)
    memtable_bytes -= MemEntryBytes(it->first, it->second);
    if (it->second.deleted) {
      --memtable_tombstones;
    }
    if (fn(it->second)) {
      memtable_bytes += MemEntryBytes(it->first, it->second);
      if (it->second.deleted) {
        ++memtable_tombstones;
      }
    } else {
      memtable.erase(it);
    }
  }

  void MoveCommittedToImmutableLocked() noexcept;
  void ClearImmutableLocked() noexcept;
  void RestoreImmutableToCommittedLocked();
  void AppendRunLocked(LsmSortedRun run);
  void ReplaceRunRangeLocked(size_t start_idx, size_t count,
                             std::optional<LsmSortedRun> replacement);
  void ClearAllEntriesLocked() noexcept;

  [[nodiscard]] size_t EstimateCommittedMemBytesLocked() const noexcept {
    return committed_mem_bytes;
  }
  [[nodiscard]] size_t EstimateTotalMemoryBytesLocked() const noexcept {
    return committed_mem_bytes + memtable_bytes + immutable_mem_bytes +
           runs_bytes;
  }
};

// LSM Block & Tree Storage Manager.
// Manages unbounded row blocks for tables and LSM-Trees for indexes/catalogs,
// along with fuzzy checkpointing and commit-filtered fuzzy recovery.
class PageManager {  // NOLINT(clang-analyzer-optin.performance.Padding)
 public:
  static constexpr uint32_t kFuzzyCheckpointVersion = 8;

  // Durable per-table layout epoch and committed DML mutation counters
  // (keyed by table first_pid; persisted in snapshot v8 and WAL v12).
  struct TableLayoutMeta {
    uint64_t layout_epoch{1};
    uint64_t committed_mutations{0};
    uint64_t committed_deleted_mutations{0};
    lsn_t last_lsn{std::numeric_limits<lsn_t>::max()};
    bool operator==(const TableLayoutMeta&) const = default;
  };

  static StatusOr<std::unique_ptr<PageManager>> Create(
      std::string_view db_name, size_t capacity = 0,
      bool initialize_meta = true);
  PageManager(const PageManager&) = delete;
  PageManager& operator=(const PageManager&) = delete;
  PageManager(PageManager&&) = delete;
  PageManager& operator=(PageManager&&) = delete;
  ~PageManager();

  StatusOr<PageRef> GetPage(page_id_t page_id, bool shared = false);
  static Status InitializeMetaPage() { return Status::kSuccess; }

  StatusOr<PageRef> AllocateNewPage(Transaction& txn, PageType new_page_type);
  Status DestroyPage(Transaction& txn, Page* target);
  std::vector<page_id_t> ReserveFreshPageIds(size_t count);

  class ColumnarStubInstallGuard {
   public:
    ColumnarStubInstallGuard() = default;
    ColumnarStubInstallGuard(const ColumnarStubInstallGuard&) = delete;
    ColumnarStubInstallGuard& operator=(const ColumnarStubInstallGuard&) =
        delete;
    ColumnarStubInstallGuard(ColumnarStubInstallGuard&& o) noexcept
        : s_(std::move(o.s_)) {
      o.s_ = {};
    }
    ColumnarStubInstallGuard& operator=(ColumnarStubInstallGuard&& o) noexcept;
    ~ColumnarStubInstallGuard();

    [[nodiscard]] bool Active() const noexcept { return s_.active; }
    [[nodiscard]] const std::vector<page_id_t>& InstalledPids() const noexcept {
      return s_.installed_pids;
    }
    void Commit() noexcept;
    Status Rollback() noexcept;

   private:
    friend class PageManager;
    struct State {
      PageManager* pm{nullptr};
      std::unique_lock<std::shared_mutex> stub_install_lk{};
      page_id_t first_pid{0};
      lsn_t commit_lsn{0};
      bool has_prev_table_tail{false};
      page_id_t prev_table_tail{0};
      std::vector<page_id_t> old_pids;
      std::vector<std::shared_ptr<Page>> old_pages;
      std::vector<std::pair<page_id_t, EvictedPageDesc>> evicted_descs;
      std::vector<page_id_t> installed_pids;
      std::vector<page_id_t> added_pids;
      std::vector<page_id_t> retired_old_pids;
      std::vector<std::pair<page_id_t, uint64_t>> retired_overlays;
      bool active{false};
    };
    State s_;
  };

  StatusOr<ColumnarStubInstallGuard> BeginColumnarStubReplacement(
      page_id_t first_pid, const std::vector<page_id_t>& old_pids,
      const std::vector<uint32_t>& block_row_counts, lsn_t commit_lsn,
      const std::vector<page_id_t>& extra_stub_pids = {});

  Status HydrateColumnarStubPage(page_id_t page_id,
                                 std::vector<std::string>&& encoded_rows);

  // Table tail coordination for concurrent appends.
  page_id_t GetTableTail(page_id_t first_page, page_id_t catalog_hint);
  page_id_t GetTableTailFor(txn_id_t viewer, page_id_t first_page,
                            page_id_t catalog_hint);
  Status TryReserveTableTail(txn_id_t owner, page_id_t first_page,
                             page_id_t expected);
  Status ReserveTableTail(txn_id_t owner, page_id_t first_page,
                          page_id_t expected);
  Status ReserveTableTail(Transaction& txn, page_id_t first_page,
                          page_id_t expected);
  Status WaitForTableTailPage(txn_id_t viewer, page_id_t first_page,
                              page_id_t page_id);
  Status WaitForTableTailPage(Transaction& txn, page_id_t first_page,
                              page_id_t page_id);
  Status LinkReservedTableTail(txn_id_t owner, page_id_t first_page,
                               page_id_t predecessor, page_id_t successor);
  // Wait-free snapshot stop when tail page is another txn's unpublished growth.
  [[nodiscard]] bool TailPageInvisibleToSnapshot(const Transaction& viewer,
                                                 page_id_t first_page,
                                                 page_id_t page_id);
  Status CheckTableTailPage(txn_id_t viewer, page_id_t first_page,
                            page_id_t page_id);
  Status WaitForTableTailQuiescence(page_id_t first_page, txn_id_t requester);
  void ResolveTableTailReservations(txn_id_t owner,
                                    TableTailResolution resolution) noexcept;
  void CancelTableTailReservation(txn_id_t owner, page_id_t first_page);
  void AdvanceTableTail(page_id_t first_page, page_id_t expected,
                        page_id_t next);
  void ForgetTableTail(page_id_t first_page);
  void NotifyTableTailWaiters();

  // LSM-Tree Index operations (arbitrary key and value sizes).
  Status LsmInsert(Transaction& txn, page_id_t tree_id, std::string_view key,
                   std::string_view value);
  // Puts empty-valued `prefixes[i] + suffix` under one kLsmPutBatch WAL record.
  Status LsmInsertBatch(Transaction& txn, page_id_t tree_id,
                        std::string_view suffix,
                        const std::vector<std::string>& prefixes,
                        size_t* inserted = nullptr);
  Status LsmUpdate(Transaction& txn, page_id_t tree_id, std::string_view key,
                   std::string_view value);
  Status LsmDelete(Transaction& txn, page_id_t tree_id, std::string_view key);
  Status LsmMutateExisting(Transaction& txn, page_id_t tree_id,
                           std::string_view key,
                           std::optional<std::string_view> new_val);
  void RecordLsmMemtableMutationLocked(LsmTreeState& tree, std::string_view key,
                                       lsn_t lsn, txn_id_t owner,
                                       std::optional<std::string_view> value);
  StatusOr<std::string> LsmRead(page_id_t tree_id, std::string_view key,
                                const Transaction* reader = nullptr) const;
  std::unique_ptr<LsmScanCursor> OpenLsmScanCursor(
      page_id_t tree_id, std::string_view begin, std::string_view end,
      const Transaction* reader = nullptr, bool ascending = true) const;
  // Bumps after any page alloc/destroy or row-page next link mutation/undo.
  [[nodiscard]] uint64_t RowChainEpoch() const noexcept {
    return row_chain_epoch_.load(std::memory_order_acquire);
  }
  void NoteRowChainChange() noexcept {
    row_chain_epoch_.fetch_add(1, std::memory_order_acq_rel);
  }
  [[nodiscard]] size_t LsmEstimateRangeCount(page_id_t tree_id,
                                             std::string_view begin,
                                             std::string_view end,
                                             size_t cap) const;
  struct LsmTreeApproxStats {
    uint64_t approximate_entries{0};
    size_t run_count{0};
    uint64_t tombstone_count{0};  // Subset of approximate_entries.
    uint16_t level_count{0};      // 0 when no disk runs, 1 for size-tiered.
    uint64_t size_bytes{0};       // On-disk SSTable bytes + memtable estimate.
  };
  // O(1) snapshot of memtable sizes + maintained runs_entry_count and run count
  // (no iteration or I/O). Same lock order as LsmEstimateRangeCount.
  [[nodiscard]] LsmTreeApproxStats LsmApproxStats(page_id_t tree_id) const;
  Status LsmDestroy(Transaction& txn, page_id_t tree_id);

  // Transaction lifecycle hooks (commit baseline promotion & in-memory undo).
  struct TransactionCommitState {
    page_id_t last_lsm_tree{0};
    bool any_lsm_commit{false};
    size_t applied_count{0};
  };

  void BeginTransactionCommit(txn_id_t txn_id);
  Status ApplyTransactionCommitRecord(txn_id_t txn_id, lsn_t commit_lsn,
                                      const LogRecord& r,
                                      TransactionCommitState* state);
  void FinishTransactionCommit(txn_id_t txn_id,
                               const TransactionCommitState& state);
  // kLsmPutBatch commit: the effect of one kLsmPut commit per key.
  Status ApplyLsmPutBatchCommit(txn_id_t txn_id, lsn_t commit_lsn,
                                const LogRecord& r,
                                TransactionCommitState* state);
  Status ApplyTransactionCommit(txn_id_t txn_id, lsn_t commit_lsn,
                                const std::vector<LogRecord>& records);

  void BeginTransactionAbort(txn_id_t txn_id);
  Status ApplyTransactionAbortRecord(txn_id_t txn_id, const LogRecord& r);
  void FinishTransactionAbort(txn_id_t txn_id);
  Status ApplyTransactionAbort(txn_id_t txn_id,
                               const std::vector<LogRecord>& records);

  // Fuzzy checkpoint & fuzzy crash recovery.
  Status WriteFuzzyCheckpoint(
      lsn_t replay_start_lsn,
      const std::vector<std::pair<page_id_t, TableLayoutMeta>>*
          layout_meta_override = nullptr);
  // Requires quiescence (returns kConflicts if any PageRef is still live).
  Status LoadFuzzyCheckpoint(lsn_t* replay_start_lsn_out,
                             bool* loaded_out = nullptr);
  Status ReplayCommittedRecord(lsn_t lsn, const LogRecord& record);

  // Per-table persistent layout epoch & committed mutation tracking (strict
  // leaf lock `table_layout_meta_mu_`).
  void ApplyTableLayoutMeta(page_id_t first_pid, uint64_t layout_epoch,
                            uint64_t mutation_delta, uint16_t meta_flags,
                            lsn_t record_lsn, lsn_t commit_end_lsn,
                            bool is_replay,
                            uint64_t deleted_mutation_delta = 0);
  void AdvanceTableLayoutEpoch(page_id_t first_pid, uint64_t layout_epoch);
  [[nodiscard]] std::optional<TableLayoutMeta> GetTableLayoutMeta(
      page_id_t first_pid) const;
  [[nodiscard]] std::vector<std::pair<page_id_t, TableLayoutMeta>>
  SnapshotTableLayoutMeta() const;
  void SetCompactionCallback(std::function<void()> callback);
  void SetDurableWaiter(std::function<Status(lsn_t)> waiter);
  using ColumnarStubHydrator =
      std::function<StatusOr<std::vector<std::string>>(page_id_t, slot_t)>;
  void SetColumnarStubHydrator(ColumnarStubHydrator hydrator);
  void SetRecoveryDestroyFloorLsns(std::unordered_map<page_id_t, lsn_t> floors);
  void ClearRecoveryDestroyFloorLsns();
  void SetBufferPoolLimitBytesForTest(size_t limit_bytes) {
    test_buffer_pool_limit_bytes_.store(limit_bytes, std::memory_order_release);
  }
  Status EvictColdPagesForTest(size_t target_bytes);
  [[nodiscard]] size_t ResidentBytes() const noexcept {
    return resident_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t EvictedPageCount() const noexcept {
    return evicted_page_count_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] bool IsPageEvicted(page_id_t pid) const noexcept {
    if (evicted_page_count_.load(std::memory_order_relaxed) == 0) {
      return false;
    }
    std::scoped_lock lk(blocks_meta_mu_);
    return evicted_pages_.Contains(pid);
  }
  [[nodiscard]] size_t EvictedDirBytes() const noexcept {
    std::scoped_lock lk(blocks_meta_mu_);
    return evicted_pages_.Bytes();
  }
  [[nodiscard]] size_t UncommittedSpillCount() const noexcept {
    std::scoped_lock lk(blocks_meta_mu_);
    return uncommitted_spills_.size();
  }
  [[nodiscard]] uint64_t UncommittedSpillEvictions() const noexcept {
    return uncommitted_spill_evictions_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t UncommittedSpillFaults() const noexcept {
    return uncommitted_spill_faults_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t LastCheckpointDiskFixupPeakEntries() const noexcept {
    return last_checkpoint_disk_fixup_peak_entries_.load(
        std::memory_order_relaxed);
  }
  [[nodiscard]] size_t LastCheckpointLsmTreesRewritten() const noexcept {
    return last_checkpoint_lsm_trees_rewritten_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t LastCheckpointLsmTreesSkipped() const noexcept {
    return last_checkpoint_lsm_trees_skipped_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t TotalLsmWriteBufferBytes() const noexcept {
    return total_lsm_mem_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t LsmBlockCacheBytes() const noexcept {
    return lsm_cache_.CachedBytes();
  }
  [[nodiscard]] txn_id_t MaxCommittedTxnId() const noexcept {
    return max_committed_txn_id_.load(std::memory_order_acquire);
  }
  void DropAllState();
  // Test hook: clears all manager state, including indexes and spill state.
  void DropAllPages() { DropAllState(); }
  Status FlushAllPagesForTest() { return WriteFuzzyCheckpoint(0); }
  // Uncommitted LSM bookkeeping left on `tree_id`: memtable entries plus
  // active uncommitted operations. Zero once every writer has finished.
  [[nodiscard]] size_t LsmUncommittedStateForTest(page_id_t tree_id) const;
  void FlushLsmBuffersForTest(page_id_t hint_tree_id) {
    MaybeFlushLsmWriteBuffers(hint_tree_id);
  }
  // Historical alias that returns this PageManager (PagePool is retired).
  PageManager* GetPool() { return this; }
  void CloseDatabaseFile();

  [[nodiscard]] const std::string& DbPath() const { return db_name_; }
  [[nodiscard]] uint64_t CacheHits() const noexcept {
    return cache_hits_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t CacheMisses() const noexcept {
    return cache_misses_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t EvictedFaultIns() const noexcept {
    return evicted_faultins_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] static size_t PinnedPageCount() noexcept { return 0; }
  [[nodiscard]] uint64_t TailWaitCount() const noexcept {
    return tail_wait_count_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t TailWaitNs() const noexcept {
    return tail_wait_ns_.load(std::memory_order_relaxed);
  }

  friend std::ostream& operator<<(std::ostream& o, const PageManager& pm) {
    o << "PageManager(db=" << pm.db_name_ << ")";
    return o;
  }

  [[nodiscard]] OutOfLineStore& GetOutOfLineStore() noexcept {
    return ool_store_;
  }
  [[nodiscard]] const OutOfLineStore& GetOutOfLineStore() const noexcept {
    return ool_store_;
  }
  void CommitOutOfLineValues(txn_id_t txn_id) { ool_store_.CommitTxn(txn_id); }
  void AbortOutOfLineValues(txn_id_t txn_id) { ool_store_.AbortTxn(txn_id); }

 private:
  PageManager(std::string db_name, int lock_fd);

  LsmTreeState* GetOrCreateTreeLocked(page_id_t tree_id) const;
  LsmTreeState* FindTreeLocked(page_id_t tree_id) const;
  LsmTreeState* GetOrCreateTree(page_id_t tree_id) const;
  LsmTreeState* FindTree(page_id_t tree_id) const;
  StatusOr<page_id_t> PopOrAllocFreePidLocked(
      const std::unordered_set<page_id_t>* exclude_pids,
      bool check_resident_blocks, bool* recycled_out,
      std::vector<page_id_t>* skipped_free_ids);
  void ReinsertFreeIdsLocked(std::span<const page_id_t> pids);
  void InitCommittedAllocPageLocked(Page& page, lsn_t lsn, bool preserve_owner);
  static void ApplyCommittedRowPageLinkLocked(Page& page, bool is_next,
                                              page_id_t target_pid, lsn_t lsn,
                                              bool update_live);
  static bool RunWindowMatches(const std::vector<LsmSortedRun>& live,
                               size_t start_idx,
                               const std::vector<LsmSortedRun>& snap) noexcept;
  uint64_t TakeUncommittedSpillLocked(page_id_t pid);
  void FinishUncommittedLsmOpLocked(LsmTreeState& tree);
  void AcquireLsmAppendWindow(uint64_t* append_start,
                              std::shared_ptr<const ManagedLsmFile>* run_file);
  void TruncateLsmTailSafe(
      uint64_t append_start,
      const std::shared_ptr<const ManagedLsmFile>& file_hint);

  Status ReserveTableTailImpl(txn_id_t owner, page_id_t first_page,
                              page_id_t expected, const Transaction* watcher);
  Status WaitForTableTailPageImpl(txn_id_t viewer, page_id_t first_page,
                                  page_id_t page_id,
                                  const Transaction* watcher);
  template <typename PollFn>
  Status WaitForTableTailConditionLocked(std::unique_lock<std::mutex>& lock,
                                         page_id_t first_page,
                                         const Transaction* watcher,
                                         const char* wait_phase,
                                         bool* waited_out, PollFn&& poll_fn);
  struct LockedPageGuard;
  StatusOr<bool> AcquireLockedPage(page_id_t pid, bool track_max_pid,
                                   bool retry_io, LockedPageGuard* out);
  void ClearTransientStateForCheckpointLoadLocked(bool close_files) noexcept;
  struct CheckpointContext;
  class CheckpointWriter;
  class CheckpointReader;
  struct EvictionDirtyCandidate;
  struct BlockShard;
  void DrainDeferredEvictionPids(bool try_locks_only);
  static void RequeueEvictionLocked(BlockShard& shard, Page& p);
  void FinalizeEvictLocked(
      BlockShard& shard,
      FlatHashMap<page_id_t, std::shared_ptr<Page>>::iterator cur_it,
      page_id_t pid, Page& page, RowPage& rp, const EvictedPageDesc& desc);
  Status TryFlushEvictionBatch(size_t target_bytes, bool try_locks_only,
                               bool allow_uncommitted, bool* make_progress);
  void ApplyDiskBlockFixupLocked(page_id_t pid, uint64_t new_off,
                                 uint32_t new_len, uint32_t new_gen,
                                 bool has_src_desc,
                                 const EvictedPageDesc& src_desc,
                                 bool has_src_seq, uint64_t src_seq,
                                 bool clear_dirty_on_seq,
                                 std::unordered_set<uint64_t>* pinned_gens);
  Status ReadEvictedBlockRaw(const EvictedPageDesc& desc, std::string* dst);
  void ScanCheckpointState(CheckpointContext* ctx);
  Status PrepareCheckpointLsmTrees(CheckpointContext* ctx);
  Status FlushCompactedBlocksBuf(CheckpointContext* ctx);
  Status AppendInlineCheckpointPage(CheckpointWriter* writer, page_id_t pid,
                                    page_id_t prev_pid, page_id_t next_pid,
                                    lsn_t link_lsn, lsn_t* max_lsn_io);
  Status StreamCheckpointPages(CheckpointContext* ctx,
                               CheckpointWriter* writer);
  void CleanupUncommittedCheckpoint(CheckpointContext* ctx) noexcept;
  void InstallCheckpointLsmAndBlocks(CheckpointContext* ctx, int dir_sync_rc,
                                     Status* fixup_status);
  Status LoadCheckpointChunk(CheckpointReader* reader, uint32_t chunk_count,
                             bool has_blocks_file, uint64_t blocks_file_size,
                             uint32_t block_file_gen_u32);
  Status LoadCheckpointTrees(
      CheckpointReader* reader, bool has_lsm_file, uint64_t ckpt_lsm_gen,
      std::unordered_map<uint64_t, uint64_t>* lsm_gen_sizes,
      std::unordered_set<uint64_t>* loaded_lsm_gens);

  Status LsmProbeAndWrite(Transaction& txn, page_id_t tree_id,
                          std::string_view key,
                          std::optional<std::string_view> val, bool is_insert);
  void MaybeFlushAndEvict(bool any_lsm, page_id_t tree_id);
  [[nodiscard]] size_t EffectiveBufferPoolLimit() const noexcept;
  [[nodiscard]] size_t EffectiveLsmWriteBufferLimit() const noexcept;
  [[nodiscard]] size_t EffectiveLsmBlockCacheLimit() const noexcept;
  [[nodiscard]] std::string BlocksFilePath(uint64_t generation) const;
  [[nodiscard]] std::string LsmFilePath(uint64_t generation) const;
  static constexpr size_t kNumBlockShards = 64;
  static_assert(std::has_single_bit(kNumBlockShards));
  static_assert(kNumBlockShards <= 64);
  static constexpr size_t kBlockShardMask = kNumBlockShards - 1;

  struct alignas(64) BlockShard {
    mutable std::mutex mu;
    FlatHashMap<page_id_t, std::shared_ptr<Page>> blocks;
    std::deque<page_id_t> eviction_fifo;
  };

  struct AllBlockShardsLock {
    std::array<std::unique_lock<std::mutex>, kNumBlockShards> locks;
    explicit AllBlockShardsLock(
        std::array<BlockShard, kNumBlockShards>& shards) {
      for (size_t i = 0; i < kNumBlockShards; ++i) {
        locks[i] = std::unique_lock<std::mutex>(shards[i].mu);
      }
    }
    AllBlockShardsLock(const AllBlockShardsLock&) = delete;
    AllBlockShardsLock& operator=(const AllBlockShardsLock&) = delete;
    AllBlockShardsLock(AllBlockShardsLock&&) = delete;
    AllBlockShardsLock& operator=(AllBlockShardsLock&&) = delete;
    ~AllBlockShardsLock() = default;
  };

  [[nodiscard]] static constexpr size_t BlockShardIndex(
      page_id_t pid) noexcept {
    return static_cast<size_t>(SplitMix64(pid) & kBlockShardMask);
  }
  [[nodiscard]] BlockShard& BlockShardFor(page_id_t pid) noexcept {
    return block_shards_[BlockShardIndex(pid)];
  }
  [[nodiscard]] const BlockShard& BlockShardFor(page_id_t pid) const noexcept {
    return block_shards_[BlockShardIndex(pid)];
  }
  void AdvanceCommittedMaxPageId(page_id_t pid) noexcept {
    page_id_t cur = committed_max_page_id_.load(std::memory_order_relaxed);
    while (pid > cur && !committed_max_page_id_.compare_exchange_weak(
                            cur, pid, std::memory_order_acq_rel,
                            std::memory_order_relaxed)) {
    }
  }

  void AccountPageMemoryLocked(Page& p) noexcept;
  void ReleasePageMemoryOnEraseLocked(Page& p) noexcept;
  void AccountEvictedDirDeltaLocked(ssize_t bytes_delta) noexcept;
  void EraseEvictedDescLocked(page_id_t pid) noexcept;
  void ReleaseAllAccountedMemory() noexcept;
  static void NotePageTouchedLocked(BlockShard& shard, Page& p);
  void CloseBlocksFileLocked();
  void CloseLsmFileLocked();
  void CleanupStaleBlocksFiles(uint64_t keep_generation) const;
  void CleanupStaleLsmFiles(uint64_t keep_generation) const;
  void CleanupStaleLsmFiles(
      const std::unordered_set<uint64_t>& keep_generations) const;
  Status OpenOrCreateBlocksFileLocked(uint64_t generation, bool truncate,
                                      uint64_t* file_size_out = nullptr);
  Status OpenOrCreateLsmFileLocked(uint64_t generation, bool truncate,
                                   uint64_t* file_size_out = nullptr) const;
  StatusOr<std::shared_ptr<Page>> EnsureEvictedPageResident(
      page_id_t pid, const EvictedPageDesc& desc);
  Status EnsurePidResident(page_id_t pid);
  [[nodiscard]] bool ShouldSkipRecoveryByDestroyFloorLocked(page_id_t pid,
                                                            lsn_t lsn) const;
  Status EnsureRecoveryStubHydrated(page_id_t pid, lsn_t lsn, bool* skip_out);
  void MaybeEvictIfOverBudget(size_t target_bytes);
  size_t TryEvictForReclaim(size_t bytes_needed) noexcept;
  Status EvictBatch(size_t target_bytes, bool try_locks_only = false);
  StatusOr<page_id_t> AllocateNextPageIdLocked();
  Status WaitForDurableLSN(lsn_t lsn);
  // WAL-before-data barrier for reflected commits (see
  // docs/recovery_invariants.md).
  void NoteCommitReflected(lsn_t commit_end) noexcept;
  [[nodiscard]] lsn_t ReflectedCommitDurableTarget() const noexcept {
    return max_reflected_commit_end_.load(std::memory_order_acquire);
  }
  void AccountTreeMemoryLocked(LsmTreeState& tree) noexcept;
  void ReleaseAllTreeMemoryLocked() noexcept;
  StatusOr<std::optional<LsmRunEntry>> LsmFindInSortedRunsLocked(
      const LsmTreeState& tree, std::string_view key,
      bool* touched_disk_out) const;
  void TruncateLsmAppendTailLocked(uint64_t append_start,
                                   const std::shared_ptr<const ManagedLsmFile>&
                                       expected_file) const noexcept;
  Status ApplyCommittedLsmPutOrDeleteLocked(LsmTreeState& tree,
                                            const LogRecord& r,
                                            lsn_t effective_lsn, bool is_replay,
                                            bool* applied_out = nullptr);
  void ApplyCommittedLsmDestroyLocked(LsmTreeState& tree, lsn_t effective_lsn,
                                      bool is_replay);
  StatusOr<bool> LsmLookupLiveLocked(const LsmTreeState& tree,
                                     std::string_view key,
                                     std::string* value_out,
                                     bool ignore_pending_destroy = false,
                                     bool* touched_disk_out = nullptr) const;
  StatusOr<bool> LsmLookupCommittedLocked(const LsmTreeState& tree,
                                          std::string_view key,
                                          std::string* value_out,
                                          lsn_t* lsn_out = nullptr) const;
  // Committed-source lookup used by the lazy scan cursor's open-time
  // resolution of foreign-owned uncommitted memtable keys: checks
  // committed_mem -> immutable_mem -> disk runs (newest first) and reports
  // the winning entry including tombstones. Returns false when no committed
  // source holds `key`.
  StatusOr<bool> LsmLookupCommittedBaselineLocked(const LsmTreeState& tree,
                                                  std::string_view key,
                                                  std::string* value_out,
                                                  bool* deleted_out) const;
  Status FlushTreeCommittedMemToDisk(page_id_t tree_id, LsmTreeState* tree);
  Status CompactTreeRunsToDisk(page_id_t tree_id, LsmTreeState* tree,
                               bool drop_tombstones);
  void MaybeFlushLsmWriteBuffers(page_id_t hint_tree_id);

  // LSM file rotation barrier (stream guard -> tree mutex lock order).
  class LsmStreamGuard {
   public:
    explicit LsmStreamGuard(PageManager* pm) : pm_(pm) {
      pm_->BeginLsmStream();
    }
    ~LsmStreamGuard() { pm_->EndLsmStream(); }
    LsmStreamGuard(const LsmStreamGuard&) = delete;
    LsmStreamGuard& operator=(const LsmStreamGuard&) = delete;
    LsmStreamGuard(LsmStreamGuard&&) = delete;
    LsmStreamGuard& operator=(LsmStreamGuard&&) = delete;

   private:
    PageManager* pm_;
  };
  void BeginLsmStream() {
    std::unique_lock lk(lsm_file_mu_);
    lsm_stream_cv_.wait(lk, [this] { return !lsm_rotating_; });
    ++lsm_stream_users_;
  }
  void EndLsmStream() {
    {
      std::scoped_lock lk(lsm_file_mu_);
      --lsm_stream_users_;
    }
    lsm_stream_cv_.notify_all();
  }
  // Blocks new streams until checkpoint fd swap & stale-file cleanup finish.
  class LsmRotationGuard {
   public:
    explicit LsmRotationGuard(PageManager* pm) : pm_(pm) {
      std::unique_lock lk(pm_->lsm_file_mu_);
      pm_->lsm_rotating_ = true;
      pm_->lsm_stream_cv_.wait(lk, [pm] { return pm->lsm_stream_users_ == 0; });
    }
    ~LsmRotationGuard() {
      {
        std::scoped_lock lk(pm_->lsm_file_mu_);
        pm_->lsm_rotating_ = false;
      }
      pm_->lsm_stream_cv_.notify_all();
    }
    LsmRotationGuard(const LsmRotationGuard&) = delete;
    LsmRotationGuard& operator=(const LsmRotationGuard&) = delete;
    LsmRotationGuard(LsmRotationGuard&&) = delete;
    LsmRotationGuard& operator=(LsmRotationGuard&&) = delete;

   private:
    PageManager* pm_;
  };

  std::string db_name_;
  mutable std::mutex checkpoint_io_mu_;
  int lock_fd_{-1};

  // 64-sharded resident block map and per-shard eviction FIFO
  // (`SplitMix64(pid) & 63`).
  // Lock order (docs/lock_order.md):
  //   eviction_mu_ -> Page::Latch() -> block_shards_[0..63].mu (ascending)
  //     -> blocks_meta_mu_ -> trees_mu_ -> blocks_file_mu_ -> lsm_file_mu_
  mutable std::array<BlockShard, kNumBlockShards> block_shards_;

  // Never acquired on resident GetPage hits.
  mutable std::mutex blocks_meta_mu_;
  EvictedPageTable evicted_pages_;
  size_t evicted_dir_emergency_bytes_{0};
  size_t evicted_dir_untracked_bytes_{0};
  page_id_t max_page_id_{10};
  std::atomic<page_id_t> committed_max_page_id_{10};
  BoundedFreeIdSet free_ids_;
  std::unordered_map<txn_id_t, std::vector<page_id_t>> pending_destroyed_pages_;
  bool checkpoint_tracking_faultins_{false};
  std::vector<page_id_t> checkpoint_faulted_pids_;

  mutable std::mutex eviction_mu_;
  size_t eviction_shard_cursor_{0};
  std::unordered_set<page_id_t> deferred_eviction_pids_;
  alignas(64) std::atomic<size_t> resident_bytes_{0};
  alignas(64) std::atomic<uint64_t> row_chain_epoch_{0};
  std::atomic<size_t> resident_emergency_bytes_{0};
  std::atomic<size_t> resident_untracked_bytes_{0};
  std::atomic<size_t> test_buffer_pool_limit_bytes_{0};
  std::atomic<size_t> evicted_page_count_{0};
  page_id_t last_replay_pid_{0};
  uint32_t same_page_replay_streak_{0};
  std::shared_ptr<SpillStore> uncommitted_spill_store_;
  mutable std::mutex uncommitted_spill_store_mu_;
  FlatHashMap<page_id_t, uint64_t> uncommitted_spills_;
  std::atomic<uint64_t> uncommitted_spill_evictions_{0};
  std::atomic<uint64_t> uncommitted_spill_faults_{0};
  std::atomic<size_t> last_checkpoint_disk_fixup_peak_entries_{0};
  std::atomic<size_t> last_checkpoint_lsm_trees_rewritten_{0};
  std::atomic<size_t> last_checkpoint_lsm_trees_skipped_{0};
  [[nodiscard]] std::shared_ptr<SpillStore> GetOrCreateUncommittedSpillStore();
  void DropUncommittedSpillSegment(uint64_t seg_id) noexcept;
  struct ReclaimBridge {
    std::mutex mu;
    PageManager* pm{nullptr};
  };
  std::shared_ptr<ReclaimBridge> reclaim_bridge_;
  ScopedReclaimHook reclaim_hook_;

  struct ManagedBlockFile {
    ManagedBlockFile() = default;
    ManagedBlockFile(int fd_in, uint64_t gen_in)
        : fd(fd_in), generation(gen_in) {}
    ManagedBlockFile(const ManagedBlockFile&) = delete;
    ManagedBlockFile& operator=(const ManagedBlockFile&) = delete;
    ManagedBlockFile(ManagedBlockFile&&) = delete;
    ManagedBlockFile& operator=(ManagedBlockFile&&) = delete;
    ~ManagedBlockFile();
    int fd{-1};
    uint64_t generation{0};
  };
  [[nodiscard]] std::shared_ptr<const ManagedBlockFile> GetBlockFileHandle(
      uint64_t generation) const;

  mutable std::mutex blocks_file_mu_;
  int blocks_fd_{-1};
  uint64_t blocks_generation_{0};
  uint64_t blocks_append_offset_{0};
  std::shared_ptr<const ManagedBlockFile> active_block_file_;
  mutable std::unordered_map<uint64_t, std::shared_ptr<const ManagedBlockFile>>
      retained_block_files_;

  mutable std::mutex lsm_file_mu_;
  mutable std::atomic<int> lsm_fd_{
      -1};  // Loaded under tree latch; swapped under lsm_file_mu_.
  mutable std::shared_ptr<const ManagedLsmFile> active_lsm_file_;
  mutable std::unordered_map<uint64_t, std::shared_ptr<const ManagedLsmFile>>
      retained_lsm_files_;
  mutable uint64_t lsm_generation_{0};
  mutable uint64_t lsm_append_offset_{0};
  // Serializes complete SSTable append streams so a failed stream can reclaim
  // its tail without truncating blocks written by another stream.
  mutable std::mutex lsm_append_mu_;
  bool lsm_rotating_{false};
  uint32_t lsm_stream_users_{0};
  std::condition_variable lsm_stream_cv_;
  mutable std::atomic<uint64_t> next_lsm_run_id_{1};
  mutable LsmBlockCache lsm_cache_;
  alignas(64) mutable std::atomic<size_t> total_lsm_mem_bytes_{0};
  mutable std::atomic<size_t> total_committed_lsm_mem_bytes_{0};
  mutable std::atomic<size_t> total_lsm_mem_emergency_bytes_{0};
  mutable std::atomic<size_t> total_lsm_mem_untracked_bytes_{0};

  mutable std::mutex trees_mu_;
  mutable std::unordered_map<page_id_t, std::unique_ptr<LsmTreeState>>
      lsm_trees_;

  static constexpr size_t kCompactionPersistOpsThreshold = 131072;

  alignas(64) std::atomic<txn_id_t> max_committed_txn_id_{0};
  // Largest commit end passed to commit reflection; see NoteCommitReflected.
  alignas(64) std::atomic<lsn_t> max_reflected_commit_end_{0};
  alignas(64) std::atomic<size_t> unpersisted_committed_ops_{0};
  mutable std::mutex compaction_cb_mu_;
  std::function<void()> compaction_cb_;
  mutable std::mutex durable_waiter_mu_;
  std::function<Status(lsn_t)> durable_waiter_;
  mutable std::mutex stub_hydrator_mu_;
  ColumnarStubHydrator stub_hydrator_;
  // Shared by checkpoint emission, exclusive by columnar-stub swap (<
  // Page::Latch()).
  mutable std::shared_mutex stub_install_mu_;
  std::unordered_map<page_id_t, lsn_t> recovery_destroy_floors_;

  alignas(64) mutable std::atomic<uint64_t> cache_hits_{0};
  alignas(64) mutable std::atomic<uint64_t> cache_misses_{0};
  alignas(64) mutable std::atomic<uint64_t> evicted_faultins_{0};

  struct TailReservation {
    txn_id_t owner{0};
    page_id_t predecessor{0};
    page_id_t new_tail{0};
  };
  struct PendingTailLink {
    txn_id_t owner{0};
    page_id_t first_page{0};
    page_id_t predecessor{0};
    bool poisoned{false};
  };
  std::mutex table_tails_mu_;
  std::condition_variable table_tails_cv_;
  std::unordered_map<page_id_t, page_id_t> table_tails_;
  std::unordered_map<page_id_t, TailReservation> tail_reservations_;
  std::unordered_map<page_id_t, PendingTailLink> unpublished_tail_pages_;
  std::atomic<uint64_t> tail_wait_count_{0};
  std::atomic<uint64_t> tail_wait_ns_{0};
  // Strict leaf lock guarding durable per-table layout_epoch and
  // committed_mutations (never acquires any other lock).
  mutable std::mutex table_layout_meta_mu_;
  std::unordered_map<page_id_t, TableLayoutMeta> table_layout_meta_;
  OutOfLineStore ool_store_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_MANAGER_HPP
