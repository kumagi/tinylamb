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

// Ref-counted owner of an open `<db>.lsm.<gen>` file descriptor. Each
// LsmSortedRun holds a shared_ptr to the exact file its block offsets point
// into, so checkpoint fd rotation never pairs old run metadata with a newly
// compacted file or closes a file while a reader is still accessing it.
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

// Immutable disk-backed sorted run in an LSM-Tree index (payload lives in
// `<db>.lsm.<gen>`; RAM retains only sparse block fence metadata).
struct LsmSortedRun {
  using Entry = LsmRunEntry;
  uint64_t generation{0};
  uint64_t run_id{0};
  uint64_t entry_count{0};
  // Computed by the stream writer but currently unused by readers (no
  // tombstone-priority compaction policy yet); do not trust it for decisions
  // until a reader is wired up and verified.
  bool has_tombstones{false};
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
    // WAL LSN of the mutation that created this uncommitted entry. Kept for
    // diagnostics so a memtable entry can be correlated with its log record;
    // committed_lsn is still assigned from the commit record at promotion.
    lsn_t write_lsn{0};
    // T4580: a single "latest uncommitted txn" scalar was removed here --
    // it was written at five sites, maintained by the reclaim helpers'
    // out-parameter, and read nowhere. uncommitted_owners is the sole
    // visibility bookkeeping (see has_foreign_uncommitted below it).
    std::vector<txn_id_t> uncommitted_owners{};
  };
  struct CommittedEntry {
    std::string value{};
    bool deleted{false};
    lsn_t committed_lsn{0};
  };

  mutable std::shared_mutex mutex;
  // Version allocator AND revalidation epoch: every transition that can
  // change what LsmLookupLiveLocked returns for any key (memtable mutation,
  // commit promotion, rollback erase, flush move, clear-all, destroyed
  // flips) bumps it.  The LsmInsert/LsmUpdate/LsmDelete two-phase writers
  // capture it under the shared probe latch and re-run the probe when it
  // moved (P3834/386).  All bumps happen under `mutex`.
  uint64_t next_generation{1};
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
    }
    std::forward<Fn>(fn)(it->second);
    memtable_bytes += MemEntryBytes(it->first, it->second);
  }

  template <typename Fn>
  void UpdateOrEraseMemtableEntryLocked(std::string_view key, Fn&& fn) {
    auto it = memtable.find(key);
    if (it == memtable.end()) {
      return;
    }
    ++next_generation;  // erase/owner change is lookup-visible (P3834/386)
    memtable_bytes -= MemEntryBytes(it->first, it->second);
    if (fn(it->second)) {
      memtable_bytes += MemEntryBytes(it->first, it->second);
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
  void ReplaceRunPrefixLocked(size_t prefix_count,
                              std::optional<LsmSortedRun> replacement) {
    ReplaceRunRangeLocked(0, prefix_count, std::move(replacement));
  }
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
class PageManager {
 public:
  static constexpr uint32_t kFuzzyCheckpointVersion = 5;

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
  StatusOr<std::vector<page_id_t>> ReplaceTableChainWithColumnarStubs(
      page_id_t first_pid, const std::vector<page_id_t>& old_pids,
      const std::vector<uint32_t>& block_row_counts, lsn_t commit_lsn,
      const std::vector<page_id_t>& extra_stub_pids = {});

  class ColumnarStubInstallGuard {
   public:
    ColumnarStubInstallGuard() = default;
    ColumnarStubInstallGuard(const ColumnarStubInstallGuard&) = delete;
    ColumnarStubInstallGuard& operator=(const ColumnarStubInstallGuard&) =
        delete;
    ColumnarStubInstallGuard(ColumnarStubInstallGuard&& o) noexcept;
    ColumnarStubInstallGuard& operator=(ColumnarStubInstallGuard&& o) noexcept;
    ~ColumnarStubInstallGuard();

    [[nodiscard]] bool Active() const noexcept { return active_; }
    [[nodiscard]] const std::vector<page_id_t>& InstalledPids() const noexcept {
      return installed_pids_;
    }
    void Commit() noexcept;
    Status Rollback() noexcept;

   private:
    friend class PageManager;
    void Reset() noexcept;
    void MoveFrom(ColumnarStubInstallGuard&& o) noexcept;
    PageManager* pm_{nullptr};
    std::unique_lock<std::shared_mutex> stub_install_lk_{};
    page_id_t first_pid_{0};
    lsn_t commit_lsn_{0};
    bool has_prev_table_tail_{false};
    page_id_t prev_table_tail_{0};
    std::vector<page_id_t> old_pids_;
    std::vector<std::shared_ptr<Page>> old_pages_;
    std::vector<std::pair<page_id_t, EvictedPageDesc>> evicted_descs_;
    std::vector<page_id_t> installed_pids_;
    std::vector<page_id_t> added_pids_;
    std::vector<page_id_t> retired_old_pids_;
    std::vector<std::pair<page_id_t, uint64_t>> retired_overlays_;
    bool active_{false};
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
  // Snapshot readers only: true when |page_id| is an unpublished tail page
  // of |first_page| owned by another transaction that has not committed.
  // Everything on (and after) such a page is that owner's uncommitted
  // growth, invisible to |viewer|'s snapshot, so a scan ends the chain there
  // instead of blocking on the owner (who may stay open for minutes).
  // Writers that must append past the tail keep using WaitForTableTailPage.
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
  // Puts the empty-valued keys prefixes[i] + suffix under ONE kLsmPutBatch
  // WAL record (`prefixes` sorted, unique, at most
  // LogRecord::kMaxLsmBatchKeys). Keys already live in memory (this
  // transaction's or committed) are skipped; a key only a sorted run holds is
  // written again, which is an idempotent overwrite for an empty value. A key
  // owned only by other running transactions is a conflict (its owner may
  // still abort and take it away). A tree written through this call must hold
  // only empty values and see no per-key update/delete (search-index posting
  // trees): its commit (ApplyLsmPutBatchCommit) trusts that a sorted run
  // never holds a different value for the key.
  // `*inserted` (optional) receives the number of keys written; zero writes
  // no WAL.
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
  // Lazy ascending or descending range scan: takes a one-shot visibility
  // snapshot at open time, then yields resolved live (key, value) pairs on
  // demand so early-terminating consumers (LIMIT pushdown, DESC LIMIT 1) never
  // materialize the whole range. The returned cursor owns a duplicated LSM
  // file descriptor, so it stays readable across LSM file-generation
  // rotation; `reader` provides MVCC/transaction-local visibility filtering.
  std::unique_ptr<LsmScanCursor> OpenLsmScanCursor(
      page_id_t tree_id, std::string_view begin, std::string_view end,
      const Transaction* reader = nullptr, bool ascending = true) const;
  // Approximate entry count of [begin, end] (inclusive; empty `end` means
  // unbounded above) without decoding a run block. Memory overlays are
  // counted entry by entry; each disk run adds the entry counts of the blocks
  // the range overlaps, counting a block the range may only partly cover
  // (the first and the last one) as half. Tombstones, versions shadowed by a
  // newer source and other transactions' uncommitted keys are counted too,
  // so this ranks ranges by size; it is not a visible-row count. Counting
  // stops once the total reaches `cap`.
  // Moves whenever a page is allocated or destroyed or a row page's next
  // link is set or undone, after the change: a cache of a table's page chain
  // built between two equal reads of it is still exact (Table::ChainOrdinals).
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
  Status WriteFuzzyCheckpoint(lsn_t replay_start_lsn);
  // Startup/recovery only: callers must ensure quiescence (no active PageRef
  // or LSM scan/tree handles) before calling LoadFuzzyCheckpoint. Returns
  // StatusCode::kConflicts if any resident page still has an external PageRef.
  Status LoadFuzzyCheckpoint(lsn_t* replay_start_lsn_out,
                             bool* loaded_out = nullptr);
  Status ReplayCommittedRecord(lsn_t lsn, const LogRecord& record);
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
  [[nodiscard]] bool IsRecoveryDestroyFloorCandidate(page_id_t pid) const;
  [[nodiscard]] bool ShouldSkipRecoveryByDestroyFloorLocked(page_id_t pid,
                                                            lsn_t lsn) const;
  Status EnsureRecoveryStubHydrated(page_id_t pid, lsn_t lsn, bool* skip_out);
  void MaybeEvictIfOverBudget(size_t target_bytes);
  size_t TryEvictForReclaim(size_t bytes_needed) noexcept;
  Status EvictBatch(size_t target_bytes, bool try_locks_only = false);
  StatusOr<page_id_t> AllocateNextPageIdLocked();
  Status WaitForDurableLSN(lsn_t lsn);
  // WAL-before-data for committed images. A commit is reflected into page /
  // LSM committed state before its kCommit is durable, and committed slot
  // LSNs name the update records, not the commit. Every blocks-file write and
  // every snapshot therefore also waits for the newest commit end reflected
  // so far, read after the image was captured (tlaplus/TxSpill.tla,
  // CheckpointManagerTest.SnapshotDoesNotPersistCommitWhoseCommitRecordIsNotDurable).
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

  // LSM file rotation barrier (checkpoint safety).  A flush or compaction
  // stream appends to `lsm_fd_` across many blocks, dropping and re-taking
  // `lsm_file_mu_` between blocks; checkpoint rotation swaps that fd and
  // deletes the old generation file.  Without serialization a run streamed
  // into the old file ends up with block offsets that no longer resolve
  // against the live fd (wrong bytes or IO failure).  Every writer that
  // streams into the LSM file holds `LsmStreamGuard` from before its first
  // tree-latch acquisition until its run registration completes; rotation
  // sets `lsm_rotating_`, waits for the user count to drain, then swaps.
  // Latch order is always stream guard -> tree mutex (never the reverse).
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
  // Checkpoint-side counterpart of `LsmStreamGuard`: held from before the
  // per-tree run snapshot until the new generation's fd swap, run-list
  // replacement and stale-file removal are done.  While held, no flush or
  // compaction can stream into or register against the old fd, so every run
  // still referenced after the swap lives in exactly one (open) file.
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

  // Protects global page-ID allocator, evicted descriptor table, uncommitted
  // spill map, and pending-destroy / recovery-floor metadata. Never acquired on
  // resident GetPage hits.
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
  // Pages popped from a shard's eviction_fifo whose requeue missed
  // shard.mu.try_lock() under try_locks_only=true; drained on the next
  // EvictBatch so they cannot be permanently orphaned from eviction.
  std::unordered_set<page_id_t> deferred_eviction_pids_;
  alignas(64) std::atomic<size_t> resident_bytes_{0};
  alignas(64) std::atomic<uint64_t> row_chain_epoch_{0};
  std::atomic<size_t> resident_emergency_bytes_{0};
  std::atomic<size_t> resident_untracked_bytes_{0};
  std::atomic<size_t> test_buffer_pool_limit_bytes_{0};
  std::atomic<size_t> evicted_page_count_{0};
  // Last row page touched by ReplayCommittedRecord: skip redundant per-record
  // evictions while consecutive WAL records mutate the same page (avoids
  // fdatasync + full-page decode thrashing under tiny buffer pools), bounded by
  // same_page_replay_streak_ and a hard headroom cap so long same-page runs
  // cannot blow past the buffer pool budget.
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
  // Readers (LsmLookup*Locked, MergeLsmSourcesToFd argument capture) may load
  // this while holding only a tree latch; checkpoint swaps it under
  // lsm_file_mu_. Keep it atomic so those loads are not a data race. The
  // LsmRotationGuard barrier (lsm_rotating_ / lsm_stream_users_) delays
  // rotating/closing the old fd until active append/stream users have finished.
  mutable std::atomic<int> lsm_fd_{-1};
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
  // Serializes fuzzy-checkpoint block emission (shared) against atomic
  // table-chain stub installation (exclusive) so a checkpoint never captures a
  // mixed row-page/columnar-stub snapshot of the same table chain. Acquired
  // strictly before Page::Latch() and blocks_mu_.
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
  OutOfLineStore ool_store_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_MANAGER_HPP
