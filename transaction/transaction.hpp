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
                 const std::shared_ptr<SpillStore>& spill_store,
                 size_t max_in_memory_entries, uint64_t* spilled_bytes_out,
                 bool* initial_spill_out, Status* error_out = nullptr);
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
  Status FlushTailToWriter(uint64_t* spilled_bytes_out);
  struct Less {
    bool operator()(const RowPosition& a, const RowPosition& b) const noexcept {
      return a.page_id != b.page_id ? a.page_id < b.page_id : a.slot < b.slot;
    }
  };
  std::vector<RowPosition> small_{}, spill_tail_{};
  std::unordered_set<RowPosition> spill_{};
  std::shared_ptr<SpillStore> spill_store_{};
  std::unique_ptr<SpillSegmentWriter> segment_writer_{};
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
    status_.store(status, std::memory_order_relaxed);
  }
  void AddFinishHook(std::shared_ptr<TransactionFinishHook> hook);
  void FinalizeFinishHooks() noexcept;
  bool IsFinished() const {
    const TransactionStatus s = status_.load(std::memory_order_relaxed);
    return s == TransactionStatus::kCommitted ||
           s == TransactionStatus::kAborted;
  }
  [[nodiscard]] bool IsManagerAttached() const noexcept {
    return tm_ != nullptr;
  }
  lsn_t PrevLSN() const { return prev_lsn_.load(std::memory_order_relaxed); }
  lsn_t FirstLSN() const { return first_lsn_.load(std::memory_order_relaxed); }
  [[nodiscard]] bool HasLogRecord() const {
    return has_log_.load(std::memory_order_acquire);
  }
  // End LSN (start + bytes) of latest WAL record; use for page stamps.
  lsn_t PrevRecordEndLSN() const {
    return prev_end_lsn_.load(std::memory_order_relaxed);
  }

  // D4: running max of observed committed version durable LSNs.
  void RecordDurabilityDependence(lsn_t durable_lsn) const {
    detail::AtomicFetchMax(durability_dependence_, durable_lsn);
  }
  [[nodiscard]] lsn_t DurabilityDependence() const {
    return durability_dependence_.load(std::memory_order_acquire);
  }

  bool AddReadSet(const RowPosition& rp);
  bool AddWriteSet(const RowPosition& rp) {
    return AddWriteSetImpl(rp, true, std::nullopt);
  }
  [[nodiscard]] bool HasWriteSet(const RowPosition& rp) const {
    if (write_set_.IsDiskSpilled() && tm_ != nullptr) {
      return tm_->HoldsWriteIntent(*this, rp);
    }
    return write_set_.contains(rp);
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
  void MarkFailed() noexcept { failed_.store(true, std::memory_order_release); }
  [[nodiscard]] bool IsFailed() const noexcept {
    return failed_.load(std::memory_order_acquire);
  }
  void InvalidateVersionReadCache() {
    write_epoch_.fetch_add(1, std::memory_order_release);
  }

  static void SetDefaultStatementTimeoutForTest(
      std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] static std::chrono::milliseconds
  DefaultStatementTimeout() noexcept;
  void SetStatementTimeout(std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] std::chrono::milliseconds StatementTimeout() const noexcept {
    const int64_t ms = statement_timeout_ms_.load(std::memory_order_acquire);
    return ms >= 0 ? std::chrono::milliseconds(ms) : DefaultStatementTimeout();
  }
  void BeginStatementTimer() noexcept;
  [[nodiscard]] bool HasStatementTimeout() const noexcept {
    return statement_deadline_ns_.load(std::memory_order_acquire) != 0;
  }
  [[nodiscard]] int64_t StatementDeadlineNs() const noexcept {
    return statement_deadline_ns_.load(std::memory_order_acquire);
  }
  [[nodiscard]] Status CheckStatementTimeout() const noexcept;
  // Async-signal-safe cancellation trigger.
  void Cancel() noexcept;
  [[nodiscard]] bool IsCanceled() const noexcept {
    return canceled_.load(std::memory_order_acquire);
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
  [[nodiscard]] bool RequiresHistoricalRead() const {
    return tm_ != nullptr && tm_->RequiresHistoricalRead(*this);
  }
  [[nodiscard]] bool IndexKeysMayBeStale() const {
    return tm_ != nullptr && tm_->IndexKeysMayBeStale(*this);
  }
  [[nodiscard]] bool IndexKeysMayBeStale(page_id_t index_root) const {
    return tm_ != nullptr && tm_->IndexKeysMayBeStale(*this, index_root);
  }
  [[nodiscard]] bool HasTransactionManager() const { return tm_ != nullptr; }
  [[nodiscard]] TransactionManager::IndexReadGuard AcquireIndexReadGuard(
      page_id_t index_root) const {
    return tm_ == nullptr ? TransactionManager::IndexReadGuard{}
                          : tm_->AcquireIndexReadGuard(index_root);
  }
  [[nodiscard]] std::unique_lock<std::shared_mutex> AcquireIndexWriteGuard(
      page_id_t index_root) const {
    return tm_ == nullptr ? std::unique_lock<std::shared_mutex>{}
                          : tm_->AcquireIndexWriteGuard(index_root);
  }
  [[nodiscard]] std::vector<std::unique_lock<std::shared_mutex>>
  AcquireIndexWriteGuards(const std::vector<page_id_t>& index_roots) const {
    return tm_ == nullptr ? std::vector<std::unique_lock<std::shared_mutex>>{}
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
  void NoteMutatedTableIncarnation(
      const std::shared_ptr<TableIncarnation>& inc);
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
  [[nodiscard]] std::string DebugDumpIndexReservations(page_id_t pid) const {
    return tm_ == nullptr ? "" : tm_->DebugDumpIndexReservations(pid);
  }
  [[nodiscard]] size_t IndexUndoReservedBytes(page_id_t pid) const {
    return tm_ == nullptr ? 0 : tm_->IndexUndoReservedBytes(pid, txn_id_);
  }
  Status WaitIndexReservationsDrain(page_id_t pid) const {
    return tm_ == nullptr ? Status::kSuccess
                          : tm_->WaitForIndexReservationDrain(
                                pid, txn_id_, tm_->GetWriteIntentWaitLimit());
  }
  [[nodiscard]] bool HasForeignIndexReservations() const {
    return tm_ != nullptr && tm_->HasForeignIndexReservations(txn_id_);
  }
  Status WaitAllIndexReservationsDrain() const {
    return WaitAllIndexReservationsDrain(tm_ == nullptr
                                             ? std::chrono::milliseconds(0)
                                             : tm_->GetWriteIntentWaitLimit());
  }
  Status WaitAllIndexReservationsDrain(std::chrono::milliseconds limit) const {
    return tm_ == nullptr
               ? Status::kSuccess
               : tm_->WaitForAllIndexReservationsDrain(txn_id_, limit, this);
  }
  void NoteIndexReservationDrainExhausted() const noexcept {
    index_drain_exhausted_.fetch_add(1, std::memory_order_relaxed);
  }
  bool ConsumeIndexReservationDrainExhausted() const noexcept {
    return index_drain_exhausted_.exchange(0, std::memory_order_relaxed) != 0;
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
  void Wound() noexcept { wounded_.store(true, std::memory_order_release); }
  [[nodiscard]] bool IsWounded() const noexcept {
    return wounded_.load(std::memory_order_acquire);
  }
  void MarkAbortStarted() noexcept;
  [[nodiscard]] bool IsAbortStarted() const noexcept {
    return abort_started_ns_.load(std::memory_order_acquire) != 0;
  }
  [[nodiscard]] int64_t AbortStartedNs() const noexcept {
    return abort_started_ns_.load(std::memory_order_acquire);
  }
  void MarkCatalogDirty() noexcept {
    catalog_dirty_.store(true, std::memory_order_release);
  }
  [[nodiscard]] bool IsCatalogDirty() const noexcept {
    return catalog_dirty_.load(std::memory_order_acquire);
  }
  void DebugSetPhase(const char* phase) const noexcept {
    debug_phase_.store(phase, std::memory_order_relaxed);
  }
  void DebugSetTid(int64_t tid) noexcept {
    debug_tid_.store(tid, std::memory_order_relaxed);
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
  StatusOr<lsn_t> AppendLog(LogRecord&& lr) {
    return AppendLogImpl(std::move(lr));
  }

  StatusOr<lsn_t> InsertLog(page_id_t pid, slot_t slot, std::string_view redo) {
    return AppendLog(
        LogRecord::InsertingLogRecord(prev_lsn_, txn_id_, pid, slot, redo));
  }
  StatusOr<OutOfLineValueId> WriteOutOfLineValue(std::string_view payload);
  [[nodiscard]] TxnOutOfLineResolver MakeOutOfLineResolver() const;
  [[nodiscard]] OutOfLineStore* OutOfLineStorePtr() const noexcept;
  StatusOr<lsn_t> UpdateLog(page_id_t pid, slot_t slot, std::string_view redo,
                            std::string_view undo) {
    return AppendLog(LogRecord::UpdatingLogRecord(prev_lsn_, txn_id_, pid, slot,
                                                  redo, undo));
  }
  StatusOr<lsn_t> AppendPhysicalUpdateCompensation(page_id_t pid, slot_t slot,
                                                   std::string_view redo) {
    return AppendLog(LogRecord::CompensateUpdatingLogRecord(prev_lsn_, txn_id_,
                                                            pid, slot, redo));
  }
  StatusOr<lsn_t> DeleteLog(page_id_t pid, slot_t slot, std::string_view undo) {
    return AppendLog(
        LogRecord::DeletingLogRecord(prev_lsn_, txn_id_, pid, slot, undo));
  }
  StatusOr<lsn_t> SetRowPageNextLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo) {
    return AppendLog(LogRecord::SetRowPageNextLogRecord(prev_lsn_, txn_id_, pid,
                                                        redo, undo));
  }
  StatusOr<lsn_t> SetRowPagePrevLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo) {
    return AppendLog(LogRecord::SetRowPagePrevLogRecord(prev_lsn_, txn_id_, pid,
                                                        redo, undo));
  }
  StatusOr<lsn_t> LsmPutLog(page_id_t root, std::string_view key,
                            std::string_view value,
                            std::string_view prev_value = {},
                            bool had_prev = false) {
    return AppendLog(LogRecord::LsmPutLogRecord(prev_lsn_, txn_id_, root, key,
                                                value, prev_value, had_prev));
  }
  StatusOr<lsn_t> LsmPutBatchLog(page_id_t root, std::string_view suffix,
                                 const std::vector<std::string>& prefixes);
  StatusOr<lsn_t> LsmDeleteLog(page_id_t root, std::string_view key,
                               std::string_view prev_value = {}) {
    return AppendLog(LogRecord::LsmDeleteLogRecord(prev_lsn_, txn_id_, root,
                                                   key, prev_value));
  }
  StatusOr<lsn_t> LsmDestroyLog(page_id_t root) {
    return AppendLog(LogRecord::LsmDestroyLogRecord(prev_lsn_, txn_id_, root));
  }

  bool FindPendingLsmWrite(page_id_t root, std::string_view key,
                           std::string* value, bool* deleted) const;
  Status ForEachPendingLsmWrite(
      page_id_t root, std::string_view key,
      const std::function<void(const LogRecord&)>& fn) const;
  Status ForEachPendingLsmWritesBatch(
      page_id_t root, std::span<const std::string_view> keys,
      const std::function<void(size_t, const LogRecord&)>& fn) const;

  Status ReserveIndexUndoBytes(page_id_t pid, size_t bytes) {
    return (bytes == 0 || tm_ == nullptr)
               ? Status::kSuccess
               : tm_->ReserveIndexUndoBytes(*this, pid, bytes);
  }
  StatusOr<lsn_t> AllocatePageLog(page_id_t page_id, PageType new_page_type) {
    return AppendLog(LogRecord::AllocatePageLogRecord(prev_lsn_, txn_id_,
                                                      page_id, new_page_type));
  }
  StatusOr<lsn_t> DestroyPageLog(
      page_id_t page_id, PageType /*old_page_type*/ = PageType::kUnknown,
      std::string_view /*old_page_body*/ = {}) {
    return AppendLog(
        LogRecord::DestroyPageLogRecord(prev_lsn_, txn_id_, page_id));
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
  [[nodiscard]] bool CacheEntryCurrent(uint64_t entry_epoch) const {
    return entry_epoch == write_epoch_.load(std::memory_order_acquire);
  }

 public:
  [[nodiscard]] uint64_t WriteEpoch() const {
    return write_epoch_.load(std::memory_order_acquire);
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
  std::vector<page_id_t> recycled_page_allocations_{}, mutated_index_roots_{};
  std::vector<std::pair<page_id_t, uint64_t>> index_undo_reservations_{};
  std::vector<LogRecord> staged_records_{};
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

  [[nodiscard]] static constexpr bool IsWalPayloadType(LogType type) noexcept {
    return type != LogType::kBegin && type != LogType::kCommit &&
           type != LogType::kAbort && type != LogType::kBeginCheckpoint &&
           type != LogType::kEndCheckpoint && type != LogType::kValueChunk &&
           type != LogType::kValueSeal;
  }
  [[nodiscard]] static uint64_t HashPendingLsmKey(
      page_id_t root, std::string_view key) noexcept;
  [[nodiscard]] static uint64_t HashPendingLsmSplitKey(
      page_id_t root, std::string_view prefix,
      std::string_view suffix) noexcept;
  static void AppendRecordToPendingWalStateLocked(PendingWalState* pws,
                                                  const LogRecord& record,
                                                  lsn_t rec_lsn);
  [[nodiscard]] static size_t ComputePendingWalResidentBytesLocked(
      const PendingWalState& pws) noexcept;
  static StatusOr<SpilledLsmRun> CompactPendingLsmRuns(
      const std::shared_ptr<SpillStore>& store,
      const std::vector<SpilledLsmRun>& runs,
      const std::vector<PendingLsmSlot>& sorted_tail, size_t writer_buf_bytes);
  static bool MatchPendingLsmWrite(const LogRecord& rec, page_id_t root,
                                   std::string_view key, std::string* value,
                                   bool* deleted);
  static bool CollectMultiHashRunLsns(const SpilledLsmRun& run,
                                      std::span<const uint64_t> hashes,
                                      std::vector<PendingLsmSlot>* read_buf,
                                      std::vector<lsn_t>* out);
  void FlushPendingWalStateOutsideLock(bool need_own_flush, bool need_lsm_flush,
                                       size_t wanted_charge_bytes) noexcept;
  StatusOr<lsn_t> AppendLogImpl(LogRecord&& record);

  std::unique_ptr<PendingWalState> pending_wal_state_{};
  std::mutex finish_hooks_mu_{};
  std::vector<std::shared_ptr<TransactionFinishHook>> finish_hooks_;
  std::string serialization_scratch_{};
  // Never moved: active_transactions_ may briefly point to a moved-from txn.
  mutable std::mutex chain_mu_{};
  std::unordered_set<RowPosition> read_set_{};
  struct LayoutGenerationCheck {
    std::shared_ptr<TableIncarnation> incarnation;
    uint64_t expected_generation{0};
  };
  std::vector<std::weak_ptr<TableIncarnation>> mutated_incarnations_{};
  std::vector<LayoutGenerationCheck> layout_generation_checks_{};
  std::vector<std::shared_ptr<TableIncarnation>> live_incarnation_checks_{};
  std::unordered_map<std::thread::id, std::unique_ptr<VersionCacheShard>>
      version_read_caches_{};
  TransactionWriteSet write_set_{};
  std::shared_ptr<SpillStore> write_set_spill_store_{};
  mutable std::atomic<uint32_t> index_drain_exhausted_{0};
  bool wal_reread_mode_{false}, read_only_{false};
  std::atomic<bool> has_log_{false}, finish_hooks_finalized_{false},
      failed_{false}, wounded_{false}, canceled_{false}, catalog_dirty_{false};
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
