/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TRANSACTION_HPP
#define TINYLAMB_TRANSACTION_HPP

#include <algorithm>
#include <atomic>
#include <chrono>
#include <compare>
#include <cstddef>
#include <deque>
#include <functional>
#include <iosfwd>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/spill/spill_store.hpp"
#include "common/statement_deadline.hpp"
#include "page/out_of_line_store.hpp"
#include "page/page.hpp"
#include "page/row_position.hpp"
#include "recovery/log_record.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {

class CheckpointManager;
class PageManager;

class TransactionWriteSet final {
 public:
  using value_type = RowPosition;
  using size_type = std::size_t;
  TransactionWriteSet();
  ~TransactionWriteSet();
  TransactionWriteSet(const TransactionWriteSet&) = delete;
  TransactionWriteSet& operator=(const TransactionWriteSet&) = delete;
  TransactionWriteSet(TransactionWriteSet&& o) noexcept;
  TransactionWriteSet& operator=(TransactionWriteSet&& o) noexcept;
  // Resident (in-memory) membership only; consult manager when IsDiskSpilled().
  [[nodiscard]] bool contains(const value_type& value) const;
  [[nodiscard]] bool IsDiskSpilled() const noexcept { return disk_spilled_; }
  bool TryInsert(const value_type& value,
                 const std::shared_ptr<SpillStore>& store, size_t max_entries,
                 uint64_t* spilled_bytes, bool* initial_spill,
                 Status* error_out = nullptr);
  size_type erase(const value_type& value);
  size_type erase_if(const std::function<bool(const RowPosition&)>& predicate);
  Status ForEach(const std::function<Status(const RowPosition&)>& fn);
  void clear();
  [[nodiscard]] bool empty() const noexcept { return total_count_ == 0; }
  [[nodiscard]] size_type size() const noexcept { return total_count_; }

 private:
  static constexpr size_type kSmallCapacity = 64;
  static constexpr size_t kEntryChargeBytes = 40, kSpillBufferBytes = 8192,
                          kSpillTailCapacity = 1024;
  void MoveFrom(TransactionWriteSet&& o) noexcept;
  struct Less {
    bool operator()(const RowPosition& a, const RowPosition& b) const noexcept {
      return a.page_id != b.page_id ? a.page_id < b.page_id : a.slot < b.slot;
    }
  };
  std::vector<RowPosition> small_, spill_tail_;
  std::unordered_set<RowPosition> spill_;
  std::shared_ptr<SpillStore> spill_store_;
  std::unique_ptr<SpillSegmentWriter> segment_writer_;
  uint64_t spill_segment_id_{0};
  ProcessMemoryCharge mem_charge_{MemoryPoolKind::kTx, 0, false};
  size_t total_count_{0};
  bool spilled_{false}, disk_spilled_{false};
};

enum class TransactionStatus : uint_fast8_t {
  kUnknown,
  kRunning,
  kCommitted,
  kAborted,
};

class TransactionFinishHook {
 public:
  TransactionFinishHook() = default;
  virtual ~TransactionFinishHook() = default;
  TransactionFinishHook(const TransactionFinishHook&) = delete;
  TransactionFinishHook& operator=(const TransactionFinishHook&) = delete;
  TransactionFinishHook(TransactionFinishHook&&) = delete;
  TransactionFinishHook& operator=(TransactionFinishHook&&) = delete;
  virtual void OnTransactionFinished(TransactionStatus status) noexcept = 0;
};

std::ostream& operator<<(std::ostream& o, const TransactionStatus& t);

class Transaction final {
 public:
  Transaction() = default;  // For test purpose only.
  Transaction(txn_id_t txn_id, TransactionManager* tm, bool read_only = false);
  Transaction(const Transaction& o) = delete;
  ~Transaction() noexcept;
  Transaction(Transaction&& o) noexcept;
  Transaction& operator=(const Transaction& o) = delete;
  Transaction& operator=(Transaction&& o) noexcept;

  void SetStatus(TransactionStatus status) {
    status_.store(status, detail::kRlx);
  }
  void AddFinishHook(std::shared_ptr<TransactionFinishHook> hook);
  void FinalizeFinishHooks() noexcept;
  bool IsFinished() const {
    const auto s = status_.load(detail::kRlx);
    return s == TransactionStatus::kCommitted ||
           s == TransactionStatus::kAborted;
  }
  [[nodiscard]] bool IsManagerAttached() const noexcept {
    return tm_ != nullptr;
  }
  lsn_t PrevLSN() const { return prev_lsn_.load(detail::kRlx); }
  lsn_t FirstLSN() const { return first_lsn_.load(detail::kRlx); }
  [[nodiscard]] bool HasLogRecord() const {
    return has_log_.load(detail::kAcq);
  }
  // End LSN (start + bytes) of latest WAL record; use for page stamps.
  lsn_t PrevRecordEndLSN() const { return prev_end_lsn_.load(detail::kRlx); }

  // D4: running max of observed committed version durable LSNs.
  void RecordDurabilityDependence(lsn_t durable_lsn) const {
    detail::AtomicFetchMax(durability_dependence_, durable_lsn);
  }
  [[nodiscard]] lsn_t DurabilityDependence() const {
    return durability_dependence_.load(detail::kAcq);
  }

  bool AddReadSet(const RowPosition& rp);
  bool AddWriteSet(const RowPosition& rp) {
    return AddWriteSetImpl(rp, true, std::nullopt);
  }
  [[nodiscard]] bool HasWriteSet(const RowPosition& rp) const {
    return (write_set_.IsDiskSpilled() && tm_ != nullptr)
               ? tm_->HoldsWriteIntent(*this, rp)
               : write_set_.contains(rp);
  }
  [[nodiscard]] bool IsWalRereadMode() const noexcept {
    return wal_reread_mode_;
  }
  [[nodiscard]] bool IsWriteSetDiskSpilled() const noexcept {
    return write_set_.IsDiskSpilled();
  }
  bool AddWriteSet(const RowPosition& rp, std::string_view before) {
    return AddWriteSetImpl(rp, true, before);
  }
  bool TryAddWriteSet(const RowPosition& rp) {
    return AddWriteSetImpl(rp, false, std::nullopt);
  }
  [[nodiscard]] bool WriteIntentUnavailable(const RowPosition& rp) const;
  [[nodiscard]] bool SnapshotSeesRow(const RowPosition& rp) const {
    return tm_ != nullptr && tm_->SnapshotSeesRow(*this, rp);
  }
  void ReleaseWriteIntent(const RowPosition& rp);
  StatusOr<std::string_view> ReadVersion(
      const RowPosition& rp, std::optional<std::string_view> physical,
      bool resolve_head = true);
  [[nodiscard]] StatusOr<std::optional<std::string>> ReadLatestVersion(
      const RowPosition& rp, std::optional<std::string_view> physical) const {
    if (tm_ != nullptr) {
      return tm_->ReadLatestVersion(*this, rp, physical);
    }
    return physical ? StatusOr<std::optional<std::string>>(std::nullopt)
                    : Status::kNotExists;
  }
  [[nodiscard]] bool HasForeignWriteIntent(const RowPosition& rp) const {
    return tm_ != nullptr && tm_->HasForeignWriteIntent(*this, rp);
  }
  Status WaitForRowWriteIntent(const RowPosition& rp) {
    return tm_ == nullptr ? Status::kSuccess
                          : tm_->WaitForRowWriteIntent(*this, rp);
  }
  Status RegisterVersionWrite(const RowPosition& rp,
                              std::optional<std::string_view> before,
                              std::optional<std::string_view> after);
  bool CancelStagedVersion(const RowPosition& rp);
  void MarkFailed() noexcept { failed_.store(true, detail::kRel); }
  [[nodiscard]] bool IsFailed() const noexcept {
    return failed_.load(detail::kAcq);
  }
  void InvalidateVersionReadCache() { write_epoch_.fetch_add(1, detail::kRel); }

  static void SetDefaultStatementTimeoutForTest(
      std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] static std::chrono::milliseconds
  DefaultStatementTimeout() noexcept;
  void SetStatementTimeout(std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] std::chrono::milliseconds StatementTimeout() const noexcept {
    const int64_t ms = statement_timeout_ms_.load(detail::kAcq);
    return ms >= 0 ? std::chrono::milliseconds(ms) : DefaultStatementTimeout();
  }
  void BeginStatementTimer() noexcept;
  [[nodiscard]] bool HasStatementTimeout() const noexcept {
    return statement_deadline_ns_.load(detail::kAcq) != 0;
  }
  [[nodiscard]] int64_t StatementDeadlineNs() const noexcept {
    return statement_deadline_ns_.load(detail::kAcq);
  }
  [[nodiscard]] Status CheckStatementTimeout() const noexcept;
  // Async-signal-safe cancellation trigger.
  void Cancel() noexcept;
  [[nodiscard]] bool IsCanceled() const noexcept {
    return canceled_.load(detail::kAcq);
  }
  [[nodiscard]] std::shared_ptr<const std::atomic<bool>>
  CancelSignal() noexcept;
  using ScopedThreadStatementDeadline = ScopedStatementDeadline;
  [[nodiscard]] static Status CheckThreadStatementTimeout() noexcept;
  [[nodiscard]] static int64_t ThreadStatementDeadlineNs() noexcept {
    return ::tinylamb::ThreadStatementDeadlineNs();
  }
  [[nodiscard]] static const std::atomic<bool>*
  ThreadStatementCancelFlag() noexcept {
    return ::tinylamb::ThreadStatementCancelFlag();
  }

  [[nodiscard]] txn_id_t ID() const { return txn_id_; }
  [[nodiscard]] uint64_t SnapshotTimestamp() const { return snapshot_ts_; }
  [[nodiscard]] bool HasCommitsAfterSnapshot() const {
    return tm_ != nullptr && tm_->CurrentCommitTimestamp() != snapshot_ts_;
  }
  // True iff any non-stats-only (data or catalog) commit was allocated after
  // this transaction's snapshot.
  [[nodiscard]] bool HasDataCommitsAfterSnapshot() const {
    return tm_ != nullptr && tm_->CurrentDataCommitTimestamp() > snapshot_ts_;
  }
  [[nodiscard]] bool RequiresHistoricalRead() const {
    return tm_ != nullptr && tm_->RequiresHistoricalRead(*this);
  }
  [[nodiscard]] bool IndexKeysMayBeStale() const {
    return tm_ != nullptr && tm_->IndexKeysMayBeStale(*this);
  }
  [[nodiscard]] bool IndexKeysMayBeStale(page_id_t index_root) const {
    return tm_ != nullptr && tm_->IndexKeysMayBeStale(*this, index_root);
  }
  [[nodiscard]] uint64_t IndexMutationEpoch(
      page_id_t index_root) const noexcept {
    return tm_ == nullptr ? 0 : tm_->IndexMutationEpoch(index_root);
  }
  [[nodiscard]] bool HasTransactionManager() const { return tm_ != nullptr; }
  [[nodiscard]] TransactionManager::IndexReadGuard AcquireIndexReadGuard(
      page_id_t index_root) const {
    return tm_ == nullptr ? TransactionManager::IndexReadGuard{}
                          : tm_->AcquireIndexReadGuard(index_root);
  }
  [[nodiscard]] TransactionManager::IndexWriteGuard AcquireIndexWriteGuard(
      page_id_t index_root) const {
    return tm_ == nullptr ? TransactionManager::IndexWriteGuard{}
                          : tm_->AcquireIndexWriteGuard(index_root);
  }
  [[nodiscard]] std::vector<TransactionManager::IndexWriteGuard>
  AcquireIndexWriteGuards(const std::vector<page_id_t>& index_roots) const {
    return tm_ == nullptr ? std::vector<TransactionManager::IndexWriteGuard>{}
                          : tm_->AcquireIndexWriteGuards(index_roots);
  }
  [[nodiscard]] bool HasPageVersionChains(page_id_t page_id) const {
    return tm_ != nullptr && tm_->HasPageVersionChains(page_id);
  }
  [[nodiscard]] bool HasAnyPageVersionChains() const noexcept {
    return tm_ != nullptr && tm_->HasAnyPageVersionChains();
  }
  void SweepCommittedVersionChains() const {
    if (tm_ != nullptr) {
      tm_->SweepCommittedVersionChains();
    }
  }
  [[nodiscard]] bool WriteSetEmpty() const noexcept {
    return write_set_.empty();
  }
  void RecordIndexOnlyVisibleServe() const {
    if (tm_ != nullptr) {
      tm_->RecordIndexOnlyVisibleServe();
    }
  }
  void RecordPublishedCommitDurabilityDependence() const;
  void NoteMutatedTableIncarnation(const std::shared_ptr<TableIncarnation>& inc,
                                   page_id_t first_pid = 0);
  void NoteTableMutationDelta(page_id_t first_pid, uint64_t delta,
                              uint64_t deleted_delta = 0);
  void NoteTableStatsReset(page_id_t first_pid,
                           const std::shared_ptr<TableIncarnation>& inc,
                           uint64_t stats_gen, uint64_t initial_mutations,
                           uint64_t initial_deleted_mutations = 0);
  void NoteTableCreated(page_id_t first_pid,
                        const std::shared_ptr<TableIncarnation>& inc,
                        bool unshared = false);
  void ClearCreatedTableUnshared(
      const std::shared_ptr<TableIncarnation>& inc) noexcept;
  void NoteTableDropped(page_id_t first_pid);
  [[nodiscard]] bool CanPreBumpSameTxnStats(page_id_t first_pid,
                                            uint64_t analyzed_gen) const;
  void MarkStatsPreBumped(page_id_t first_pid, uint64_t analyzed_gen);
  [[nodiscard]] bool HasDurableTableLayoutMeta() const noexcept;
  [[nodiscard]] bool NeedsExclusiveLayoutCommit() const noexcept;
  void AddLayoutGenerationCheck(std::shared_ptr<TableIncarnation> inc,
                                uint64_t expected_generation) {
    if (inc != nullptr) {
      layout_generation_checks_.push_back(
          {std::move(inc), expected_generation});
    }
  }
  void AddLiveIncarnationCheck(std::shared_ptr<TableIncarnation> inc) {
    if (inc != nullptr) {
      live_incarnation_checks_.push_back(std::move(inc));
    }
  }
  void AdvanceOwnLayoutGenerationCheck(
      const std::shared_ptr<TableIncarnation>& inc, uint64_t delta);
  void BumpMutatedTableLayoutGenerations() noexcept;
  void RecordIndexScanPrefetch() const {
    if (tm_ != nullptr) {
      tm_->RecordIndexScanPrefetch();
    }
  }
  void MarkIndexKeysChanged(
      page_id_t index_root,
      std::optional<std::string_view> encoded_key = std::nullopt);
  [[nodiscard]] std::optional<std::vector<std::string>>
  IndexKeyChangesSinceSnapshot(
      page_id_t root, const TransactionManager::IndexReadGuard& guard) const {
    return tm_ != nullptr
               ? tm_->IndexKeyChangesSinceSnapshot(*this, root, guard)
               : std::optional<std::vector<std::string>>(std::in_place);
  }
  [[nodiscard]] bool IsReadOnly() const { return read_only_; }
  void Wound() noexcept { wounded_.store(true, detail::kRel); }
  [[nodiscard]] bool IsWounded() const noexcept {
    return wounded_.load(detail::kAcq);
  }
  void MarkAbortStarted() noexcept;
  [[nodiscard]] bool IsAbortStarted() const noexcept {
    return abort_started_ns_.load(detail::kAcq) != 0;
  }
  [[nodiscard]] int64_t AbortStartedNs() const noexcept {
    return abort_started_ns_.load(detail::kAcq);
  }
  void MarkCatalogDirty() noexcept { catalog_dirty_.store(true, detail::kRel); }
  [[nodiscard]] bool IsCatalogDirty() const noexcept {
    return catalog_dirty_.load(detail::kAcq);
  }
  void MarkStatsDirty(std::string_view canonical_lower = {});
  [[nodiscard]] bool IsStatsDirty() const noexcept {
    return stats_dirty_.load(detail::kAcq);
  }
  // Marks an internal statistics-publication transaction that writes solely to
  // the statistics tree (never user tables, user indexes, or catalog_).
  void MarkStatsOnly() noexcept { stats_only_ = true; }
  [[nodiscard]] bool IsStatsOnlyCommit() const noexcept;
  // Empty span when IsStatsDirty() means all tables must be invalidated.
  [[nodiscard]] std::span<const std::string> StatsDirtyTables() const noexcept {
    return stats_dirty_all_ ? std::span<const std::string>{}
                            : std::span<const std::string>(stats_dirty_tables_);
  }
  void DebugSetPhase(const char* phase) const noexcept {
    debug_phase_.store(phase, detail::kRlx);
  }
  void DebugSetTid(int64_t tid) noexcept {
    debug_tid_.store(tid, detail::kRlx);
  }
  [[nodiscard]] bool NoWaitForConflicts() const {
    return tm_ != nullptr && tm_->GetDeadlockPolicy() ==
                                 TransactionManager::DeadlockPolicy::kNoWait;
  }
  void NoteWaitForHolder(txn_id_t holder, RowPosition row) const;
  void ClearWaitForHolder() const;
  enum class IntentWaitFailure : uint8_t {
    kNone = 0,
    kConflict = 1,
    kWounded = 2,
    kHolderAborting = 3,
    kTimeout = 4,
    kFailStopped = 5,
  };
  void RecordIntentWaitFailure(IntentWaitFailure reason) {
    intent_wait_failure_ = reason;
  }
  [[nodiscard]] IntentWaitFailure LastIntentWaitFailure() const {
    return intent_wait_failure_;
  }
  void RecordWriteSetFailure(Status status) {
    write_set_failure_status_ = std::move(status);
  }
  [[nodiscard]] Status LastWriteSetFailureStatus(
      const Status& fallback = Status::kConflicts) const {
    return write_set_failure_status_ != Status::kSuccess
               ? write_set_failure_status_
               : fallback;
  }

  Status PreCommit() { return PreCommitImpl(nullptr); }
  StatusOr<lsn_t> PrepareCommitForDurableReply();
  Status Abort();

  StatusOr<lsn_t> AppendLog(const LogRecord& lr);
  StatusOr<lsn_t> AppendLog(LogRecord&& record);

  StatusOr<lsn_t> InsertLog(page_id_t pid, slot_t slot, std::string_view redo) {
    return AppendLog(
        LogRecord::InsertingLogRecord(0, txn_id_, pid, slot, redo));
  }
  StatusOr<OutOfLineValueId> WriteOutOfLineValue(std::string_view payload);
  [[nodiscard]] TxnOutOfLineResolver MakeOutOfLineResolver() const;
  [[nodiscard]] OutOfLineStore* OutOfLineStorePtr() const noexcept;
  StatusOr<lsn_t> UpdateLog(page_id_t pid, slot_t slot, std::string_view redo,
                            std::string_view undo) {
    return AppendLog(
        LogRecord::UpdatingLogRecord(0, txn_id_, pid, slot, redo, undo));
  }
  StatusOr<lsn_t> AppendPhysicalUpdateCompensation(page_id_t pid, slot_t slot,
                                                   std::string_view redo) {
    return AppendLog(
        LogRecord::CompensateUpdatingLogRecord(0, txn_id_, pid, slot, redo));
  }
  StatusOr<lsn_t> DeleteLog(page_id_t pid, slot_t slot, std::string_view undo) {
    return AppendLog(LogRecord::DeletingLogRecord(0, txn_id_, pid, slot, undo));
  }
  StatusOr<lsn_t> SetRowPageNextLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo) {
    return AppendLog(
        LogRecord::SetRowPageNextLogRecord(0, txn_id_, pid, redo, undo));
  }
  StatusOr<lsn_t> SetRowPagePrevLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo) {
    return AppendLog(
        LogRecord::SetRowPagePrevLogRecord(0, txn_id_, pid, redo, undo));
  }
  StatusOr<lsn_t> LsmPutLog(page_id_t root, std::string_view key,
                            std::string_view value,
                            std::string_view prev_value = {},
                            bool had_prev = false) {
    return AppendLog(LogRecord::LsmPutLogRecord(0, txn_id_, root, key, value,
                                                prev_value, had_prev));
  }
  StatusOr<lsn_t> LsmPutBatchLog(page_id_t root, std::string_view suffix,
                                 const std::vector<std::string>& prefixes);
  StatusOr<lsn_t> LsmDeleteLog(page_id_t root, std::string_view key,
                               std::string_view prev_value = {}) {
    return AppendLog(
        LogRecord::LsmDeleteLogRecord(0, txn_id_, root, key, prev_value));
  }
  StatusOr<lsn_t> LsmDestroyLog(page_id_t root) {
    return AppendLog(LogRecord::LsmDestroyLogRecord(0, txn_id_, root));
  }

  bool FindPendingLsmWrite(page_id_t root, std::string_view key,
                           std::string* value, bool* deleted) const;
  Status ForEachPendingLsmWrite(
      page_id_t root, std::string_view key,
      const std::function<void(const LogRecord&)>& fn) const;
  Status ForEachPendingLsmWritesBatch(
      page_id_t root, std::span<const std::string_view> keys,
      const std::function<void(size_t, const LogRecord&)>& fn) const;

  StatusOr<lsn_t> AllocatePageLog(page_id_t page_id, PageType new_page_type) {
    return AppendLog(
        LogRecord::AllocatePageLogRecord(0, txn_id_, page_id, new_page_type));
  }
  StatusOr<lsn_t> DestroyPageLog(
      page_id_t page_id, PageType /*old_page_type*/ = PageType::kUnknown,
      std::string_view /*old_page_body*/ = {}) {
    return AppendLog(LogRecord::DestroyPageLogRecord(0, txn_id_, page_id));
  }

  [[nodiscard]] Status CommitWait() const;
  PageManager* GetPageManager() {
    return tm_ == nullptr ? nullptr : tm_->GetPageManager();
  }
  void InvalidatePageVersions(page_id_t pid) {
    if (tm_ != nullptr) {
      tm_->InvalidatePageVersions(pid, this);
    }
  }
  void RecordRecycledPageAllocation(page_id_t pid) {
    recycled_page_allocations_.push_back(pid);
  }
  [[nodiscard]] std::string DebugDumpVersionChains(page_id_t pid) const {
    return tm_ != nullptr ? tm_->DebugDumpVersionChains(pid) : "";
  }
  [[nodiscard]] bool IsTransactionRunningUncommitted(txn_id_t id) const {
    return tm_ != nullptr && tm_->IsRunningUncommitted(id);
  }
  [[nodiscard]] bool IsTransactionActive(txn_id_t id) const {
    return tm_ != nullptr && tm_->IsActive(id);
  }
  [[nodiscard]] bool HasOtherCatalogDirtyTransactions() const {
    return tm_ != nullptr && tm_->HasOtherCatalogDirtyTransactions(txn_id_);
  }
  friend std::ostream& operator<<(std::ostream& o, const Transaction& t);
  bool operator==(const Transaction& rhs) const = delete;

 private:
  friend class TransactionManager;
  friend class CheckpointManager;

  static constexpr size_t kMaxDiagnosticReadSetEntries = 1024;

  Status PreCommitImpl(lsn_t* external_durability_target);
  Status UnwindAbortWithoutRecoveryNoexcept(Status* undo_error_out) noexcept;
  void FinishRunningNoexcept() noexcept;
  bool AddWriteSetImpl(const RowPosition& rp, bool wait,
                       std::optional<std::string_view> before);
  bool TryInsertWriteSet(const RowPosition& rp, Status* error_out = nullptr);

  // Per-thread version cache shard; heap-boxed strings preserve string_view
  // stability on retirement, and write_epoch_ invalidates stale entries.
  struct VersionCacheEntry {
    uint64_t epoch{0};
    std::unique_ptr<std::string> value;
  };
  struct VersionCacheShard {
    std::mutex mutex;
    std::unordered_map<RowPosition, VersionCacheEntry> entries;
    size_t entries_bytes{0};
    std::deque<std::unique_ptr<std::string>> retired;
    size_t retired_bytes{0};
  };
  VersionCacheShard& ThreadShard();
  [[nodiscard]] static uint64_t NextShardEpoch() noexcept;

 public:
  [[nodiscard]] uint64_t WriteEpoch() const {
    return write_epoch_.load(detail::kAcq);
  }
  [[nodiscard]] size_t VersionReadCacheBytesForTest();
  [[nodiscard]] bool HasPendingWalStateForTest() const noexcept;
  [[nodiscard]] bool IsPendingWalDegradedForTest() const noexcept;
  [[nodiscard]] size_t PendingWalLsmRunsForTest() const noexcept;
  void ForcePendingWalDegradedForTest() noexcept;

 private:
  txn_id_t txn_id_{static_cast<txn_id_t>(-1)};
  uint64_t snapshot_ts_{0}, shard_epoch_{0};
  size_t read_set_count_{0}, staged_bytes_{0};
  std::atomic<uint64_t> write_epoch_{0};
  std::unique_ptr<std::mutex> read_state_mutex_{std::make_unique<std::mutex>()};
  std::atomic<lsn_t> prev_lsn_{0}, prev_end_lsn_{0}, first_lsn_{0};
  mutable std::atomic<lsn_t> durability_dependence_{0};
  TransactionManager* tm_{nullptr};
  mutable std::atomic<const char*> debug_phase_{nullptr};
  std::atomic<int64_t> debug_tid_{0}, statement_timeout_ms_{-1},
      statement_deadline_ns_{0};
  std::vector<page_id_t> recycled_page_allocations_, mutated_index_roots_;
  std::vector<LogRecord> staged_records_;
  ProcessMemoryCharge staged_charge_{MemoryPoolKind::kTx, 0, /*forced=*/false};

  static constexpr size_t kPendingLsmBlockSlots = 256, kMaxPendingLsmRuns = 16;

  struct PendingLsmSlot {
    uint64_t hash64{0};
    lsn_t rec_lsn{0};
    auto operator<=>(const PendingLsmSlot&) const = default;
  };
  static_assert(sizeof(PendingLsmSlot) == 16);

  struct SpilledSegmentHandle {
    std::shared_ptr<SpillStore> store;
    SpillStore::LifetimeTokenHandle store_alive;
    SpillSegmentId segment_id{kInvalidSpillSegmentId};
    SpilledSegmentHandle(std::shared_ptr<SpillStore> s, SpillSegmentId id);
    SpilledSegmentHandle(const SpilledSegmentHandle&) = delete;
    SpilledSegmentHandle& operator=(const SpilledSegmentHandle&) = delete;
    SpilledSegmentHandle(SpilledSegmentHandle&&) = delete;
    SpilledSegmentHandle& operator=(SpilledSegmentHandle&&) = delete;
    ~SpilledSegmentHandle();
  };

  struct SpilledLsmRun {
    uint64_t min_hash{0}, max_hash{0};
    std::shared_ptr<const SpilledSegmentHandle> segment;
    size_t entry_count{0};
    std::vector<uint64_t> block_max_hashes;
  };

  struct PendingWalState {
    PendingWalState() = default;
    ~PendingWalState();
    PendingWalState(const PendingWalState&) = delete;
    PendingWalState& operator=(const PendingWalState&) = delete;
    PendingWalState(PendingWalState&&) = delete;
    PendingWalState& operator=(PendingWalState&&) = delete;
    void DegradeInline() noexcept {
      degraded = true;
      std::vector<lsn_t>().swap(own_lsns_inline);
      std::vector<PendingLsmSlot>().swap(lsm_inline);
    }
    bool degraded{false};
    size_t own_lsn_inline_cap{64}, lsm_inline_cap{128},
        spill_writer_buf_bytes{512};
    std::vector<lsn_t> own_lsns_inline;
    std::unique_ptr<SpillSegmentWriter> own_lsns_writer;
    std::vector<PendingLsmSlot> lsm_inline;
    std::vector<SpilledLsmRun> lsm_runs;
    ProcessMemoryCharge mem_charge{MemoryPoolKind::kTx, 0, /*forced=*/false};
  };

  class PendingLsmKeyMatcher {
   public:
    explicit PendingLsmKeyMatcher(std::span<const std::string_view> keys);
    void DispatchRecord(
        page_id_t root, const LogRecord& record,
        const std::function<void(size_t, const LogRecord&)>& fn);

   private:
    struct KeyEntry {
      std::string_view key;
      size_t index{0};
      auto operator<=>(const KeyEntry&) const = default;
    };
    struct IndexRange {
      uint32_t begin{0}, end{0};
    };
    [[nodiscard]] IndexRange Lookup(std::string_view key) const noexcept;

    std::vector<KeyEntry> sorted_;
    FlatHashMap<std::string_view, IndexRange> map_;
    bool use_map_{false};
    size_t max_key_len_{0};
    std::string scratch_, prev_scratch_;
    std::vector<std::string_view> batch_prefixes_scratch_;
  };

  static constexpr bool IsWalPayloadType(LogType type) noexcept {
    return type != LogType::kBegin && type != LogType::kCommit &&
           type != LogType::kAbort && type != LogType::kBeginCheckpoint &&
           type != LogType::kEndCheckpoint && type != LogType::kValueChunk &&
           type != LogType::kValueSeal && type != LogType::kTableLayoutMeta;
  }
  static uint64_t HashPendingLsmKey(page_id_t root,
                                    std::string_view key) noexcept;
  static bool MatchPendingLsmWrite(const LogRecord& rec, page_id_t root,
                                   std::string_view key, std::string* value,
                                   bool* deleted);
  void FlushPendingWalStateOutsideLock(bool need_own, bool need_lsm,
                                       size_t wanted) noexcept;
  bool TryFlushPendingWalState(bool need_own, bool need_lsm, size_t wanted);

  std::unique_ptr<PendingWalState> pending_wal_state_;
  std::mutex finish_hooks_mu_;
  std::vector<std::shared_ptr<TransactionFinishHook>> finish_hooks_;
  std::string serialization_scratch_;
  // Never moved: active_transactions_ may briefly point to a moved-from txn.
  mutable std::mutex chain_mu_;
  std::unordered_set<RowPosition> read_set_;
  struct LayoutGenerationCheck {
    std::shared_ptr<TableIncarnation> incarnation;
    uint64_t expected_generation{0};
  };
  struct PendingTableLayoutMeta {
    page_id_t first_pid{0};
    std::weak_ptr<TableIncarnation> incarnation;
    uint64_t mutation_delta{0};
    uint64_t deleted_mutation_delta{0};
    uint64_t stats_gen{0};
    uint64_t expected_pre_bump_gen{0};
    bool mutated{false};
    bool stats_reset{false};
    bool mutated_after_stats_reset{false};
    bool created{false};
    bool created_unshared{false};
    bool dropped{false};
  };
  PendingTableLayoutMeta& GetOrAddPendingTableLayoutMeta(page_id_t first_pid);
  std::vector<std::weak_ptr<TableIncarnation>> mutated_incarnations_;
  std::vector<PendingTableLayoutMeta> pending_table_layout_meta_;
  std::vector<std::string> stats_dirty_tables_;
  bool stats_dirty_all_{false};
  bool stats_only_{false};
  std::vector<LayoutGenerationCheck> layout_generation_checks_;
  std::vector<std::shared_ptr<TableIncarnation>> live_incarnation_checks_;
  std::unordered_map<std::thread::id, std::unique_ptr<VersionCacheShard>>
      version_read_caches_;
  TransactionWriteSet write_set_;
  std::shared_ptr<SpillStore> write_set_spill_store_;
  bool wal_reread_mode_{false}, read_only_{false};
  std::atomic<bool> has_log_{false}, finish_hooks_finalized_{false},
      failed_{false}, wounded_{false}, canceled_{false}, catalog_dirty_{false},
      stats_dirty_{false};
  std::atomic<TransactionStatus> status_{TransactionStatus::kUnknown};
  static_assert(std::atomic<bool>::is_always_lock_free &&
                std::atomic<int64_t>::is_always_lock_free &&
                std::atomic<std::atomic<bool>*>::is_always_lock_free);
  std::shared_ptr<std::atomic<bool>> cancel_state_;
  std::atomic<std::atomic<bool>*> cancel_ptr_{nullptr};
  std::atomic<int64_t> abort_started_ns_{0};
  IntentWaitFailure intent_wait_failure_{IntentWaitFailure::kNone};
  Status write_set_failure_status_{Status::kSuccess};
  void MoveStateFrom(Transaction&& o) noexcept;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TRANSACTION_HPP
