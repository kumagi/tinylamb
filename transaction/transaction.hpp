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
#include <cstddef>
#include <deque>
#include <functional>
#include <iterator>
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
#include <variant>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/spill/spill_store.hpp"
#include "page/out_of_line_store.hpp"
#include "page/page.hpp"
#include "page/row_position.hpp"
#include "recovery/log_record.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {

class TransactionManager;
class CheckpointManager;
class PageManager;
class Logger;
struct Row;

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

 private:
  template <typename VectorIterator, typename SetIterator>
  class BasicIterator {
   public:
    using iterator_category = std::forward_iterator_tag;
    using value_type = RowPosition;
    using difference_type = std::ptrdiff_t;
    using pointer = const RowPosition*;
    using reference = const RowPosition&;

    BasicIterator() = default;
    BasicIterator(VectorIterator vector_iterator)
        : value_(std::in_place_index<0>, vector_iterator) {}
    BasicIterator(SetIterator set_iterator)
        : value_(std::in_place_index<1>, set_iterator) {}

    reference operator*() const {
      if (std::holds_alternative<VectorIterator>(value_)) {
        return *std::get<VectorIterator>(value_);
      }
      return *std::get<SetIterator>(value_);
    }

    pointer operator->() const { return std::addressof(operator*()); }

    BasicIterator& operator++() {
      if (std::holds_alternative<VectorIterator>(value_)) {
        ++std::get<VectorIterator>(value_);
      } else {
        ++std::get<SetIterator>(value_);
      }
      return *this;
    }

    BasicIterator operator++(int) {
      BasicIterator previous = *this;
      ++*this;
      return previous;
    }

    friend bool operator==(const BasicIterator& lhs, const BasicIterator& rhs) {
      return lhs.value_ == rhs.value_;
    }

    friend bool operator!=(const BasicIterator& lhs, const BasicIterator& rhs) {
      return !(lhs == rhs);
    }

   private:
    friend class TransactionWriteSet;
    std::variant<VectorIterator, SetIterator> value_;
  };

 public:
  using iterator = BasicIterator<std::vector<RowPosition>::iterator,
                                 std::unordered_set<RowPosition>::iterator>;

 private:
  // Only resident erase operations use these iterators. Public enumeration
  // must propagate errors from reading a spilled segment through ForEach.
  iterator ResidentBegin() {
    return spilled_ ? iterator(spill_.begin()) : iterator(small_.begin());
  }
  iterator ResidentEnd() {
    return spilled_ ? iterator(spill_.end()) : iterator(small_.end());
  }

 public:
  // Checks membership in resident (in-memory) storage only. When
  // IsDiskSpilled() is true, flushed entries on disk are not consulted here;
  // callers must check TransactionManager write-intent ownership instead.
  [[nodiscard]] bool contains(const value_type& value) const {
    if (disk_spilled_) {
      return std::ranges::any_of(
          spill_tail_, [&value](const RowPosition& rp) { return rp == value; });
    }
    if (spilled_) {
      return spill_.contains(value);
    }
    const auto position =
        std::lower_bound(small_.begin(), small_.end(), value, Less{});
    return position != small_.end() && *position == value;
  }

  [[nodiscard]] bool IsDiskSpilled() const noexcept { return disk_spilled_; }

  bool TryInsert(const value_type& value,
                 const std::shared_ptr<SpillStore>& spill_store,
                 size_t max_in_memory_entries, uint64_t* spilled_bytes_out,
                 bool* initial_spill_out, Status* error_out = nullptr);

  size_type erase(const value_type& value);

  iterator erase(iterator position) {
    if (spilled_) {
      if (std::holds_alternative<std::unordered_set<RowPosition>::iterator>(
              position.value_)) {
        if (total_count_ > 0) {
          --total_count_;
        }
        mem_charge_.Release(kEntryChargeBytes);
        return {
            spill_.erase(std::get<std::unordered_set<RowPosition>::iterator>(
                position.value_))};
      }
      return ResidentEnd();
    }
    if (std::holds_alternative<std::vector<RowPosition>::iterator>(
            position.value_)) {
      auto vector_position =
          std::get<std::vector<RowPosition>::iterator>(position.value_);
      const auto offset = vector_position - small_.begin();
      small_.erase(vector_position);
      if (total_count_ > 0) {
        --total_count_;
      }
      return {small_.begin() + offset};
    }
    return ResidentEnd();
  }

  template <typename Predicate>
  size_type erase_if(Predicate predicate) {
    if (disk_spilled_) {
      const size_type removed = std::erase_if(spill_tail_, predicate);
      total_count_ = total_count_ >= removed ? total_count_ - removed : 0;
      return removed;
    }
    size_type removed = 0;
    for (auto position = ResidentBegin(); position != ResidentEnd();) {
      if (predicate(*position)) {
        position = erase(position);
        ++removed;
      } else {
        ++position;
      }
    }
    return removed;
  }

  Status ForEach(const std::function<Status(const RowPosition&)>& fn);

  void clear();

  [[nodiscard]] bool empty() const noexcept { return total_count_ == 0; }
  [[nodiscard]] size_type size() const noexcept { return total_count_; }

 private:
  static constexpr size_type kSmallCapacity = 64;
  static constexpr size_t kEntryChargeBytes = 40;
  static constexpr size_t kSpillBufferBytes = 8192;
  static constexpr size_t kSpillTailCapacity = 1024;

  Status FlushTailToWriter(uint64_t* spilled_bytes_out);

  struct Less {
    bool operator()(const RowPosition& lhs, const RowPosition& rhs) const {
      if (lhs.page_id != rhs.page_id) {
        return lhs.page_id < rhs.page_id;
      }
      return lhs.slot < rhs.slot;
    }
  };

  std::vector<RowPosition> small_{};
  std::unordered_set<RowPosition> spill_{};
  std::vector<RowPosition> spill_tail_{};
  std::shared_ptr<SpillStore> spill_store_{};
  std::unique_ptr<SpillSegmentWriter> segment_writer_{};
  uint64_t spill_segment_id_{0};  // kInvalidSpillSegmentId
  ProcessMemoryCharge mem_charge_{MemoryPoolKind::kTx, 0, /*forced=*/false};
  size_t total_count_{0};
  bool spilled_{false};
  bool disk_spilled_{false};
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
  Transaction& operator=(Transaction&& o) noexcept {
    if (this == &o) {
      return *this;
    }
    cancel_ptr_.store(nullptr, std::memory_order_release);
    cancel_state_.reset();
    FinishRunningNoexcept();
    txn_id_ = o.txn_id_;
    snapshot_ts_ = o.snapshot_ts_;
    read_set_ = std::move(o.read_set_);
    write_set_ = std::move(o.write_set_);
    write_set_spill_store_ = std::move(o.write_set_spill_store_);
    recycled_page_allocations_ = std::move(o.recycled_page_allocations_);
    mutated_index_roots_ = std::move(o.mutated_index_roots_);
    mutated_incarnations_ = std::move(o.mutated_incarnations_);
    layout_generation_checks_ = std::move(o.layout_generation_checks_);
    live_incarnation_checks_ = std::move(o.live_incarnation_checks_);
    index_undo_reservations_ = std::move(o.index_undo_reservations_);
    staged_records_ = std::move(o.staged_records_);
    wal_reread_mode_ = o.wal_reread_mode_;
    pending_wal_state_ = std::move(o.pending_wal_state_);
    staged_bytes_ = o.staged_bytes_;
    staged_charge_ = std::move(o.staged_charge_);
    read_set_count_ = o.read_set_count_;
    o.wal_reread_mode_ = false;
    o.staged_bytes_ = 0;
    o.read_set_count_ = 0;
    shard_epoch_ = NextShardEpoch();
    o.shard_epoch_ = 0;
    write_epoch_.store(o.write_epoch_.load(std::memory_order_acquire),
                       std::memory_order_release);
    version_read_caches_ = std::move(o.version_read_caches_);
    read_state_mutex_ = std::move(o.read_state_mutex_);
    serialization_scratch_ = std::move(o.serialization_scratch_);
    finish_hooks_ = std::move(o.finish_hooks_);
    finish_hooks_finalized_.store(
        o.finish_hooks_finalized_.load(std::memory_order_acquire),
        std::memory_order_release);
    failed_.store(o.failed_.load(std::memory_order_acquire),
                  std::memory_order_release);
    // chain_mu_ is deliberately NOT transferred: every Transaction object
    // owns a fresh mutex. Transferring (nulling the moved-from object's)
    // opened a window where the checkpoint's active-transaction snapshot --
    // running between Begin()'s registry unlock and the move constructor's
    // registry repoint -- dereferenced a moved-from null mutex.
    prev_lsn_.store(o.prev_lsn_.load(std::memory_order_relaxed),
                    std::memory_order_relaxed);
    first_lsn_.store(o.first_lsn_.load(std::memory_order_relaxed),
                     std::memory_order_relaxed);
    has_log_.store(o.has_log_.load(std::memory_order_relaxed),
                   std::memory_order_relaxed);
    prev_end_lsn_.store(o.prev_end_lsn_.load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
    status_.store(o.status_.load(std::memory_order_relaxed),
                  std::memory_order_relaxed);
    transaction_manager_ = o.transaction_manager_;
    read_only_ = o.read_only_;
    durability_dependence_.store(
        o.durability_dependence_.load(std::memory_order_acquire),
        std::memory_order_release);
    // Carry the victim/cancel flags: a Wound()/Cancel() issued right before
    // the move would otherwise be forgotten and the victim would keep running
    // (and keep its write intents) forever.
    wounded_.store(o.wounded_.load(std::memory_order_acquire),
                   std::memory_order_release);
    canceled_.store(o.canceled_.load(std::memory_order_acquire),
                    std::memory_order_release);
    cancel_state_ = std::move(o.cancel_state_);
    cancel_ptr_.store(cancel_state_.get(), std::memory_order_release);
    o.cancel_ptr_.store(nullptr, std::memory_order_release);
    abort_started_ns_.store(o.abort_started_ns_.load(std::memory_order_acquire),
                            std::memory_order_release);
    intent_wait_failure_ = o.intent_wait_failure_;
    write_set_failure_status_ = std::move(o.write_set_failure_status_);
    // T389 (P422): the move constructor transfers the statement timer and
    // debug fields; move-assign must mirror it exactly or a moved-assign'd
    // Transaction keeps the moved-from statement's deadline (leaking a stale
    // timeout into the new statement) or loses an explicit one.
    statement_timeout_ms_.store(
        o.statement_timeout_ms_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
    statement_deadline_ns_.store(
        o.statement_deadline_ns_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
    debug_phase_.store(o.debug_phase_.load(std::memory_order_relaxed),
                       std::memory_order_relaxed);
    debug_tid_.store(o.debug_tid_.load(std::memory_order_relaxed),
                     std::memory_order_relaxed);
    // Copy catalog_dirty_ BEFORE repointing active_transactions_ so a
    // concurrent HasOtherCatalogDirtyTransactions() reader cannot observe the
    // new object with a stale `false`.
    catalog_dirty_.store(o.catalog_dirty_.load(std::memory_order_acquire),
                         std::memory_order_release);
    if (o.transaction_manager_ != nullptr) {
      o.transaction_manager_->MoveActiveTransaction(&o, this);
    }
    // Neutralize the moved-from object (PageRef-style): it no longer owns a
    // registry slot or manager services.
    o.transaction_manager_ = nullptr;
    o.finish_hooks_.clear();
    o.finish_hooks_finalized_ = true;
    // A Wound()/Cancel() arriving at the old handle must not be lost: the
    // registry now points at the new object, so keep the flags observable
    // there.
    o.wounded_.store(false, std::memory_order_release);
    if (o.canceled_.exchange(false, std::memory_order_acq_rel)) {
      Cancel();
    }
    o.abort_started_ns_.store(0, std::memory_order_release);
    o.catalog_dirty_.store(false, std::memory_order_release);
    return *this;
  }

  void SetStatus(TransactionStatus status) {
    // Relaxed: the checkpoint thread reads status_ and prev_lsn_ for its
    // ActiveTransactionTable snapshot while holding transaction_table_lock;
    // the relaxed atomics keep the field reads themselves race-free.
    // Consumers only need a self-consistent per-field value, not cross-field
    // ordering.
    status_.store(status, std::memory_order_relaxed);
  }
  // Registers a completion callback. After finalization, invoke it
  // immediately with the terminal status, outside the registration lock.
  void AddFinishHook(std::shared_ptr<TransactionFinishHook> hook);
  void FinalizeFinishHooks() noexcept;
  bool IsFinished() const {
    const TransactionStatus current = status_.load(std::memory_order_relaxed);
    return current == TransactionStatus::kCommitted ||
           current == TransactionStatus::kAborted;
  }
  // False once this Transaction has been moved-from or detached by
  // ~TransactionManager() during database teardown/crash-reopen.
  [[nodiscard]] bool IsManagerAttached() const noexcept {
    return transaction_manager_ != nullptr;
  }
  lsn_t PrevLSN() const { return prev_lsn_.load(std::memory_order_relaxed); }
  // Start LSN of this transaction's FIRST WAL record. The checkpoint's
  // recycle floor takes the minimum over active transactions so a segment
  // an undo chain may still walk into is never recycled; zero also denotes
  // no record, so use HasLogRecord() to distinguish that case.
  lsn_t FirstLSN() const { return first_lsn_.load(std::memory_order_relaxed); }
  [[nodiscard]] bool HasLogRecord() const {
    return has_log_.load(std::memory_order_acquire);
  }
  // End LSN (= start + record bytes) of this transaction's most recently
  // appended WAL record.  Page stamps must use this, not PrevLSN(): the
  // durability gate waits for DurableLSN() >= page_lsn, and waiting on the
  // record's START only proves the bytes BEFORE it are durable, so a page
  // could reach disk while its own modifying record is still volatile
  // (WAL-before-data violation, docs/recovery_invariants.md).
  lsn_t PrevRecordEndLSN() const {
    return prev_end_lsn_.load(std::memory_order_relaxed);
  }

  // D4 (docs/design.md): WAL durability and external visibility are separate.
  // A reader that observes another transaction's committed MVCC version
  // records that commit's durable LSN here (running maximum).  Before any
  // result derived from it reaches the user -- including for a read-only
  // transaction -- the commit path waits for this LSN to be durable.  A zero
  // value means the transaction observed nothing that needs a barrier.
  void RecordDurabilityDependence(lsn_t durable_lsn) const {
    lsn_t cur = durability_dependence_.load(std::memory_order_relaxed);
    while (cur < durable_lsn &&
           !durability_dependence_.compare_exchange_weak(
               cur, durable_lsn, std::memory_order_relaxed)) {
    }
  }
  [[nodiscard]] lsn_t DurabilityDependence() const {
    return durability_dependence_.load(std::memory_order_acquire);
  }

  bool AddReadSet(const RowPosition& rp);
  bool AddWriteSet(const RowPosition& rp);
  [[nodiscard]] bool HasWriteSet(const RowPosition& rp) const {
    if (write_set_.IsDiskSpilled() && transaction_manager_ != nullptr) {
      return transaction_manager_->HoldsWriteIntent(*this, rp);
    }
    return write_set_.contains(rp);
  }
  [[nodiscard]] bool IsWalRereadMode() const noexcept {
    return wal_reread_mode_;
  }
  [[nodiscard]] bool IsWriteSetDiskSpilled() const noexcept {
    return write_set_.IsDiskSpilled();
  }
  // Like AddWriteSet, but installs `before` as the chain's base committed
  // version so concurrent readers keep seeing the old row until the write is
  // staged (prevents a phantom kNotExists during the intent window).
  bool AddWriteSet(const RowPosition& rp, std::string_view before);
  bool TryAddWriteSet(const RowPosition& rp);
  // Non-mutating counterpart for RowPage::Insert's locked-hole accounting:
  // mirrors TryAddWriteSet's "cannot acquire" verdict (no manager, failed /
  // finished / read-only / wounded txn, fail-stopped manager all count as
  // unavailable) and otherwise asks the manager whether another transaction
  // holds the intent.  Never acquires or releases anything.
  [[nodiscard]] bool WriteIntentUnavailable(const RowPosition& rp) const;
  // True when the position's committed chain still serves a live row under
  // this transaction's snapshot.  RowPage::Insert consults this before
  // reusing a deleted slot: an insert staged at a position whose old row is
  // still visible to the inserter's own snapshot would mask that row behind
  // the pending staged value (ReadVersion serves pending first), silently
  // dropping it from every scan the snapshot is entitled to.
  [[nodiscard]] bool SnapshotSeesRow(const RowPosition& rp) const;
  // Drops a previously acquired, still-unstaged write intent (used when
  // Insert picked a hole that SnapshotSeesRow disqualifies).  Staged or
  // foreign intents are left untouched.
  void ReleaseWriteIntent(const RowPosition& rp);
  // resolve_head=false is a pure snapshot read: an unstaged write intent
  // this transaction happens to hold on the position does NOT upgrade the
  // result to the newest committed version.  Write-path resolution keeps
  // the default (head under an own intent).
  StatusOr<std::string_view> ReadVersion(
      const RowPosition& rp, std::optional<std::string_view> physical,
      bool resolve_head = true);
  [[nodiscard]] StatusOr<std::optional<std::string>> ReadLatestVersion(
      const RowPosition& rp, std::optional<std::string_view> physical) const {
    if (transaction_manager_ == nullptr) {
      if (!physical) {
        return Status::kNotExists;
      }
      return std::optional<std::string>();
    }
    return transaction_manager_->ReadLatestVersion(*this, rp, physical);
  }
  [[nodiscard]] bool HasForeignWriteIntent(const RowPosition& rp) const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->HasForeignWriteIntent(*this, rp);
  }
  Status WaitForRowWriteIntent(const RowPosition& rp) {
    if (transaction_manager_ == nullptr) {
      return Status::kSuccess;
    }
    return transaction_manager_->WaitForRowWriteIntent(*this, rp);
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

  // Per-statement timeout enforcement (`TINYLAMB_STATEMENT_TIMEOUT_MS` default
  // or per-transaction override).  Checked at statement prepare/execution
  // boundaries and periodically inside long scan/DML loops.
  static void SetDefaultStatementTimeoutForTest(
      std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] static std::chrono::milliseconds
  DefaultStatementTimeout() noexcept;
  void SetStatementTimeout(std::chrono::milliseconds timeout) noexcept;
  [[nodiscard]] std::chrono::milliseconds StatementTimeout() const noexcept;
  void BeginStatementTimer() noexcept;
  [[nodiscard]] bool HasStatementTimeout() const noexcept {
    return statement_deadline_ns_.load(std::memory_order_acquire) != 0;
  }
  [[nodiscard]] int64_t StatementDeadlineNs() const noexcept {
    return statement_deadline_ns_.load(std::memory_order_acquire);
  }
  [[nodiscard]] Status CheckStatementTimeout() const noexcept;
  // Async-signal-safe cancellation trigger (SIGINT handler safe): marks the
  // transaction canceled, expires its statement deadline immediately so
  // HasStatementTimeout() sees a tripped deadline, and signals any attached
  // CancelSignal() handle.
  void Cancel() noexcept {
    canceled_.store(true, std::memory_order_release);
    statement_deadline_ns_.store(1, std::memory_order_release);
    if (std::atomic<bool>* sig = cancel_ptr_.load(std::memory_order_acquire);
        sig != nullptr) {
      sig->store(true, std::memory_order_release);
    }
  }
  [[nodiscard]] bool IsCanceled() const noexcept {
    return canceled_.load(std::memory_order_acquire);
  }
  // Shared lifetime-safe cancel signal for long-lived executors that may
  // outlive TransactionContext while still needing prompt async cancellation.
  [[nodiscard]] std::shared_ptr<const std::atomic<bool>>
  CancelSignal() noexcept;
  // Thread-local deadline propagation for blocking executor operators
  // (Aggregation / CrossJoin) inside StatementTimeoutExecutor pulls.
  class ScopedThreadStatementDeadline {
   public:
    explicit ScopedThreadStatementDeadline(
        int64_t deadline_ns,
        const std::atomic<bool>* cancel_flag = nullptr) noexcept;
    ~ScopedThreadStatementDeadline();
    ScopedThreadStatementDeadline(const ScopedThreadStatementDeadline&) =
        delete;
    ScopedThreadStatementDeadline& operator=(
        const ScopedThreadStatementDeadline&) = delete;
    ScopedThreadStatementDeadline(ScopedThreadStatementDeadline&&) = delete;
    ScopedThreadStatementDeadline& operator=(ScopedThreadStatementDeadline&&) =
        delete;

   private:
    int64_t prev_deadline_ns_{0};
    const std::atomic<bool>* prev_cancel_flag_{nullptr};
  };
  [[nodiscard]] static Status CheckThreadStatementTimeout() noexcept;
  [[nodiscard]] static int64_t ThreadStatementDeadlineNs() noexcept;
  [[nodiscard]] static const std::atomic<bool>*
  ThreadStatementCancelFlag() noexcept;

  [[nodiscard]] txn_id_t ID() const { return txn_id_; }
  [[nodiscard]] uint64_t SnapshotTimestamp() const { return snapshot_ts_; }
  [[nodiscard]] bool HasCommitsAfterSnapshot() const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->CurrentCommitTimestamp() != snapshot_ts_;
  }
  [[nodiscard]] bool RequiresHistoricalRead() const;
  [[nodiscard]] bool IndexKeysMayBeStale() const;
  [[nodiscard]] bool IndexKeysMayBeStale(page_id_t index_root) const;
  [[nodiscard]] bool HasTransactionManager() const {
    return transaction_manager_ != nullptr;
  }
  [[nodiscard]] TransactionManager::IndexReadGuard AcquireIndexReadGuard(
      page_id_t index_root) const {
    if (transaction_manager_ == nullptr) {
      return {};
    }
    return transaction_manager_->AcquireIndexReadGuard(index_root);
  }
  [[nodiscard]] std::unique_lock<std::shared_mutex> AcquireIndexWriteGuard(
      page_id_t index_root) const {
    if (transaction_manager_ == nullptr) {
      return {};
    }
    return transaction_manager_->AcquireIndexWriteGuard(index_root);
  }
  [[nodiscard]] std::vector<std::unique_lock<std::shared_mutex>>
  AcquireIndexWriteGuards(const std::vector<page_id_t>& index_roots) const {
    if (transaction_manager_ == nullptr) {
      return {};
    }
    return transaction_manager_->AcquireIndexWriteGuards(index_roots);
  }
  [[nodiscard]] bool HasPageVersionChains(page_id_t page_id) const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->HasPageVersionChains(page_id);
  }
  [[nodiscard]] bool HasAnyPageVersionChains() const noexcept {
    return transaction_manager_ != nullptr &&
           transaction_manager_->HasAnyPageVersionChains();
  }
  void SweepCommittedVersionChains() const {
    if (transaction_manager_ != nullptr) {
      transaction_manager_->SweepCommittedVersionChains();
    }
  }
  [[nodiscard]] bool WriteSetEmpty() const noexcept {
    return write_set_.empty();
  }
  // Counts one row served by the index-only visibility-map fast path (see
  // IndexScanIterator::TryReadIndexOnly).
  void RecordIndexOnlyVisibleServe() const {
    if (transaction_manager_ != nullptr) {
      transaction_manager_->RecordIndexOnlyVisibleServe();
    }
  }
  void RecordPublishedCommitDurabilityDependence() const {
    if (transaction_manager_ != nullptr) {
      const lsn_t published = transaction_manager_->LastPublishedCommitLsn();
      if (published != 0) {
        RecordDurabilityDependence(published);
      }
    }
  }
  void NoteMutatedTableIncarnation(
      const std::shared_ptr<TableIncarnation>& inc) {
    if (inc == nullptr) {
      return;
    }
    const TableIncarnation* raw = inc.get();
    for (const auto& existing : mutated_incarnations_) {
      if (auto locked = existing.lock();
          locked != nullptr && locked.get() == raw) {
        return;
      }
    }
    mutated_incarnations_.emplace_back(inc);
  }
  // Registers a pre-commit layout-generation assertion (used by CREATE INDEX
  // so a concurrent DML committing between the build scan and DDL PreCommit
  // cannot leave rows missing from the new index).
  void AddLayoutGenerationCheck(std::shared_ptr<TableIncarnation> inc,
                                uint64_t expected_generation) {
    if (inc != nullptr) {
      layout_generation_checks_.push_back(
          LayoutGenerationCheck{.incarnation = std::move(inc),
                                .expected_generation = expected_generation});
    }
  }
  // Require `inc` to remain live (or dropped only by this transaction itself)
  // when PreCommit promotes this transaction's catalog changes. Prevents a
  // concurrent RenameTable from resurrecting a table dropped after the rename
  // buffered its catalog entries.
  void AddLiveIncarnationCheck(std::shared_ptr<TableIncarnation> inc) {
    if (inc != nullptr) {
      live_incarnation_checks_.push_back(std::move(inc));
    }
  }
  // Accounts for layout-generation bumps performed by THIS transaction itself
  // after registering a check (e.g. an explicit-block DML after CREATE INDEX
  // using the refreshed Table image that already maintains the new index).
  void AdvanceOwnLayoutGenerationCheck(
      const std::shared_ptr<TableIncarnation>& inc, uint64_t delta) {
    if (inc == nullptr || layout_generation_checks_.empty()) {
      return;
    }
    for (auto& check : layout_generation_checks_) {
      if (check.incarnation == inc) {
        check.expected_generation += delta;
      }
    }
  }
  void BumpMutatedTableLayoutGenerations() noexcept {
    for (const auto& weak_inc : mutated_incarnations_) {
      if (auto inc = weak_inc.lock()) {
        inc->BumpLayoutGeneration();
      }
    }
    mutated_incarnations_.clear();
  }
  // Counts one row page warmed by the index-scan prefetcher (see
  // IndexScan::StepIterators).
  void RecordIndexScanPrefetch() const {
    if (transaction_manager_ != nullptr) {
      transaction_manager_->RecordIndexScanPrefetch();
    }
  }
  // Diagnostic: render the outstanding reservation owners on |pid| (test
  // support for the reservation regressions; not on any hot path).
  [[nodiscard]] std::string DebugDumpIndexReservations(page_id_t pid) const {
    return transaction_manager_ == nullptr
               ? ""
               : transaction_manager_->DebugDumpIndexReservations(pid);
  }
  // Bytes on |pid| that OTHER transactions' unresolved undo may still claim
  // (see TransactionManager::ReserveIndexUndoBytes). Admission checks
  // subtract it from free_size_; callers without a manager (recovery redo)
  // read zero. Own reservations never block own operations: the reverse-chain
  // undo frees a later op's bytes before an earlier op's undo re-claims them.
  [[nodiscard]] size_t IndexUndoReservedBytes(page_id_t pid) const {
    return transaction_manager_ == nullptr
               ? 0
               : transaction_manager_->IndexUndoReservedBytes(pid, txn_id_);
  }
  // Latch-free wait for the OTHER transactions' reservations on |pid| to
  // resolve (bounded by the write-intent wait limit; kConflicts at the
  // deadline). Callers must have released the page latch first; see
  // TransactionManager::WaitForIndexReservationDrain.
  Status WaitIndexReservationsDrain(page_id_t pid) const {
    if (transaction_manager_ == nullptr) {
      return Status::kSuccess;
    }
    return transaction_manager_->WaitForIndexReservationDrain(
        pid, txn_id_, transaction_manager_->GetWriteIntentWaitLimit());
  }
  [[nodiscard]] bool HasForeignIndexReservations() const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->HasForeignIndexReservations(txn_id_);
  }
  // Coarse drain: wait until no OTHER transaction holds ANY index-undo
  // reservation (bounded by the write-intent wait limit; kConflicts at the
  // deadline). Latch-free by contract.
  Status WaitAllIndexReservationsDrain() const {
    return WaitAllIndexReservationsDrain(
        transaction_manager_ == nullptr
            ? std::chrono::milliseconds(0)
            : transaction_manager_->GetWriteIntentWaitLimit());
  }
  // Explicit-budget variant for callers that hold a lock the drain must not
  // ride. A zero limit with a null manager still reports success.
  Status WaitAllIndexReservationsDrain(std::chrono::milliseconds limit) const {
    if (transaction_manager_ == nullptr) {
      return Status::kSuccess;
    }
    return transaction_manager_->WaitForAllIndexReservationsDrain(txn_id_,
                                                                  limit, this);
  }
  // the index-undo reservation drain set this when their
  // short budget expires: the kNoSpace they return then means "a foreign
  // index-undo reservation outlived the budget", not "the page is genuinely
  // full". Table::IndexInsert/IndexDelete consume it to re-run the guarded
  // RMW with the write gate released -- the release is what lets the
  // reservation owners finish and is why the guarded body cannot just wait
  // longer. Statement-scoped: a Transaction move does not carry it.
  void NoteIndexReservationDrainExhausted() const noexcept {
    index_drain_exhausted_.fetch_add(1, std::memory_order_relaxed);
  }
  bool ConsumeIndexReservationDrainExhausted() const noexcept {
    return index_drain_exhausted_.exchange(0, std::memory_order_relaxed) != 0;
  }
  // Index insertions need no stale-key fallback: MVCC hides rows newer than
  // the snapshot. Deletion/replacement can remove a key an old snapshot still
  // needs, so Table records those roots here and commit publishes their epoch.
  void MarkIndexKeysChanged(
      page_id_t index_root,
      std::optional<std::string_view> encoded_key = std::nullopt) {
    if (transaction_manager_ != nullptr && !encoded_key) {
      transaction_manager_->DisableIndexKeyTracking();
    }
    // Transactions touch a handful of index roots at most; a linear scan
    // avoids building a hashtable per transaction (a measurable share of the
    // TPC-C malloc/rehash profile).
    if (std::find(mutated_index_roots_.begin(), mutated_index_roots_.end(),
                  index_root) == mutated_index_roots_.end()) {
      mutated_index_roots_.push_back(index_root);
      if (transaction_manager_ != nullptr) {
        transaction_manager_->MarkPendingIndexMutation(index_root);
      }
    }
    if (transaction_manager_ != nullptr && encoded_key) {
      transaction_manager_->TrackIndexKeyMutation(ID(), index_root,
                                                  *encoded_key);
    }
  }
  [[nodiscard]] std::optional<std::vector<std::string>>
  IndexKeyChangesSinceSnapshot(
      page_id_t root, const TransactionManager::IndexReadGuard& guard) const {
    return transaction_manager_ != nullptr
               ? transaction_manager_->IndexKeyChangesSinceSnapshot(*this, root,
                                                                    guard)
               : std::optional<std::vector<std::string>>(std::in_place);
  }
  [[nodiscard]] bool IsReadOnly() const { return read_only_; }

  // Marks this transaction as wounded (Wound-Wait victim or a deadlock-
  // detector victim). AcquireWriteIntent checks this on every entry; the
  // next call returns false and the caller aborts the transaction, releasing
  // the held intent cleanly. Idempotent.
  void Wound() noexcept { wounded_.store(true, std::memory_order_release); }
  [[nodiscard]] bool IsWounded() const noexcept {
    return wounded_.load(std::memory_order_acquire);
  }
  // Set when TransactionManager::Abort begins unwinding this transaction.
  // A waiter blocked on this transaction's write intent checks the flag:
  // an aborting holder will roll its write back, so waiting for the intent
  // is pointless -- and the holder's undo walk may need the very page latch
  // the waiter is holding (RowPage ops run exclusively latched), which makes
  // the wait a latch cycle only the WAITER can break. Bounded by no timeout:
  // the flag is definitive, unlike the (last-resort) wait deadline.
  void MarkAbortStarted() noexcept {
    int64_t expected = 0;
    const int64_t now_ns = std::max<int64_t>(
        1, std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
               .count());
    (void)abort_started_ns_.compare_exchange_strong(
        expected, now_ns, std::memory_order_acq_rel, std::memory_order_acquire);
  }
  [[nodiscard]] bool IsAbortStarted() const noexcept {
    return abort_started_ns_.load(std::memory_order_acquire) != 0;
  }
  [[nodiscard]] int64_t AbortStartedNs() const noexcept {
    return abort_started_ns_.load(std::memory_order_acquire);
  }
  // Set when the transaction buffers a catalog (view definition) write.
  // T485: an Abort rolls those writes back without moving the schema-epoch
  // counter, so the abort path must bump the epoch for caches that were
  // stamped from the transaction-local catalog view to go stale.
  void MarkCatalogDirty() noexcept {
    catalog_dirty_.store(true, std::memory_order_release);
  }
  [[nodiscard]] bool IsCatalogDirty() const noexcept {
    return catalog_dirty_.load(std::memory_order_acquire);
  }
  // Diagnostic (round 9): where this transaction is currently parked, set
  // just before each potentially-blocking engine wait (write-intent wait,
  // tail reservation wait, durability barrier, undo walk, WAL append) and
  // cleared after. Read by RecordIntentWaitTimeout's holder dump so a
  // timeout postmortem names WHERE the blocking holder is stuck, not just
  // that it is. Best-effort: never load-bearing for correctness.
  void DebugSetPhase(const char* phase) const noexcept {
    debug_phase_.store(phase, std::memory_order_relaxed);
  }
  // Diagnostic (round 9): OS thread that runs this transaction, so a stall
  // postmortem can sample /proc/<pid>/task/<tid>/wchan for the holder.
  void DebugSetTid(int64_t tid) noexcept {
    debug_tid_.store(tid, std::memory_order_relaxed);
  }
  [[nodiscard]] bool NoWaitForConflicts() const;
  void NoteWaitForHolder(txn_id_t holder, RowPosition row) const;
  void ClearWaitForHolder() const;
  // Why the last AcquireWriteIntent (via AddWriteSet) returned false.  Owner-
  // thread confined: written by the thread that runs the transaction's writes
  // and read by that same thread's executor to build the conflict diagnostic.
  enum class IntentWaitFailure : uint8_t {
    kNone = 0,
    kConflict = 1,  // policy rejected the wait (wait-die) or try-lock lost
    kWounded = 2,   // this transaction is a deadlock/wound victim
    kHolderAborting = 3,  // the intent holder has started rolling back
    kTimeout = 4,  // the write-intent wait limit fired (latch-cycle hatch)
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

  Status PreCommit();
  // Commit publication without blocking this execution thread. The caller
  // must pass the returned own/dependency target to WaitForWalDurable and
  // surface any failure BEFORE delivering results or a commit acknowledgment.
  StatusOr<lsn_t> PrepareCommitForDurableReply();
  Status Abort();

  // Appends `lr` to the WAL, links it into this transaction's prev_lsn
  // chain, and records the record's END LSN for page stamping.  Returns the
  // record's start LSN (the chain pointer).
  StatusOr<lsn_t> AppendLog(const LogRecord& lr);
  StatusOr<lsn_t> AppendLog(LogRecord&& lr);

  // Log the action. Returns LSN.
  StatusOr<lsn_t> InsertLog(page_id_t pid, slot_t slot, std::string_view redo);
  // Stages an out-of-line BYTES/VARCHAR value in the DB's OutOfLineStore and
  // emits kValueChunk + kValueSeal WAL records under this transaction's owner
  // chain. Updating FirstLSN on the first chunk prevents checkpoint WAL
  // recycling from truncating chunks before the row image is written.
  StatusOr<OutOfLineValueId> WriteOutOfLineValue(std::string_view payload);
  [[nodiscard]] TxnOutOfLineResolver MakeOutOfLineResolver() const;
  [[nodiscard]] OutOfLineStore* OutOfLineStorePtr() const noexcept;
  StatusOr<lsn_t> UpdateLog(page_id_t pid, slot_t slot, std::string_view redo,
                            std::string_view undo);
  StatusOr<lsn_t> AppendPhysicalUpdateCompensation(page_id_t pid, slot_t slot,
                                                   std::string_view redo);
  StatusOr<lsn_t> DeleteLog(page_id_t pid, slot_t slot, std::string_view undo);

  StatusOr<lsn_t> SetRowPageNextLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo);
  StatusOr<lsn_t> SetRowPagePrevLog(page_id_t pid, page_id_t redo,
                                    page_id_t undo);

  StatusOr<lsn_t> LsmPutLog(page_id_t root, std::string_view key,
                            std::string_view value,
                            std::string_view prev_value = {},
                            bool had_prev = false);
  // kLsmPutBatch: new empty-valued keys prefixes[i] + suffix (sorted).
  StatusOr<lsn_t> LsmPutBatchLog(page_id_t root, std::string_view suffix,
                                 const std::vector<std::string>& prefixes);
  StatusOr<lsn_t> LsmDeleteLog(page_id_t root, std::string_view key,
                               std::string_view prev_value = {});
  StatusOr<lsn_t> LsmDestroyLog(page_id_t root);

  // Recover this transaction's latest write when a shared LSM key's live
  // entry has since been overwritten by another uncommitted transaction.
  bool FindPendingLsmWrite(page_id_t root, std::string_view key,
                           std::string* value, bool* deleted) const;

  Status ForEachPendingLsmWrite(
      page_id_t root, std::string_view key,
      const std::function<void(const LogRecord&)>& fn) const;

  Status ForEachPendingLsmWritesBatch(
      page_id_t root, std::span<const std::string_view> keys,
      const std::function<void(size_t, const LogRecord&)>& fn) const;

  Status ReserveIndexUndoBytes(page_id_t pid, size_t bytes);

  StatusOr<lsn_t> AllocatePageLog(page_id_t page_id, PageType new_page_type);
  StatusOr<lsn_t> DestroyPageLog(page_id_t page_id,
                                 PageType old_page_type = PageType::kUnknown,
                                 std::string_view old_page_body = {});

  // Prepared mainly for testing.
  // Using this function is discouraged to get performance of flush pipelining.
  // Note this waits for WAL DURABILITY (fsync), not merely the committed-LSN
  // visibility point: it blocks until the transaction's latest record and
  // its observed commit dependencies are durable.
  // Returns WAL failure instead of polling forever when the writer stops.
  [[nodiscard]] Status CommitWait() const;

  PageManager* GetPageManager() {
    return transaction_manager_ == nullptr
               ? nullptr
               : transaction_manager_->GetPageManager();
  }

  // Drops MVCC version chains left by a previous incarnation of |pid|.
  // Invoked by PageManager::AllocateNewPage when it takes a page id from
  // the bounded free-id set; see TransactionManager::InvalidatePageVersions.
  void InvalidatePageVersions(page_id_t pid) {
    if (transaction_manager_ != nullptr) {
      transaction_manager_->InvalidatePageVersions(pid, this);
    }
  }

  void RecordRecycledPageAllocation(page_id_t pid) {
    recycled_page_allocations_.push_back(pid);
  }

  // Diagnostic dump of every version chain on |pid|; empty string when no
  // transaction manager is attached.  Session-fuzzer mismatch reports only.
  [[nodiscard]] std::string DebugDumpVersionChains(page_id_t pid) const {
    return transaction_manager_ != nullptr
               ? transaction_manager_->DebugDumpVersionChains(pid)
               : "";
  }

  // Whether |id| still names a live transaction.  Used by the page
  // allocator to keep a page id whose destroy is still undoable out of the
  // allocation path.
  // See TransactionManager::IsRunningUncommitted: |id|'s writes are
  // invisible to every live snapshot (snapshot readers may skip its
  // unpublished table-tail pages instead of waiting for it).
  [[nodiscard]] bool IsTransactionRunningUncommitted(txn_id_t id) const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->IsRunningUncommitted(id);
  }
  [[nodiscard]] bool IsTransactionActive(txn_id_t id) const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->IsActive(id);
  }
  [[nodiscard]] bool HasOtherCatalogDirtyTransactions() const {
    return transaction_manager_ != nullptr &&
           transaction_manager_->HasOtherCatalogDirtyTransactions(txn_id_);
  }
  friend std::ostream& operator<<(std::ostream& o, const Transaction& t) {
    o << "Transaction(id=" << t.txn_id_ << ", status=" << t.status_
      << ", prev_lsn=" << t.prev_lsn_ << ", read_set=" << t.read_set_count_
      << ", write_set=" << t.write_set_.size() << ")";
    return o;
  }

  // Transaction is not a value object. Never try to compare by its attributes.
  bool operator==(const Transaction& rhs) const = delete;

 private:
  friend class TransactionManager;
  friend class CheckpointManager;

  static constexpr size_t kMaxDiagnosticReadSetEntries = 1024;

  Status PreCommitImpl(lsn_t* external_durability_target);
  void FinishRunningNoexcept() noexcept;
  bool AddWriteSetImpl(const RowPosition& rp, bool wait,
                       std::optional<std::string_view> before);
  bool TryInsertWriteSet(const RowPosition& rp, Status* error_out = nullptr);

  // Version cache sharded per reading thread, each with its own lock.  Scan
  // workers read concurrently through one transaction: steady-state reads
  // touch only their own (uncontended) shard, and a shard eviction can only
  // invalidate string views previously handed to the SAME thread, which by
  // construction consumed them before its next read.  The shard map itself is
  // guarded by read_state_mutex_; per-call access goes through a thread-local
  // shortcut so it is taken once per thread, not once per row.
  //
  // Every entry carries the transaction's write epoch at insertion time.
  // RegisterVersionWrite bumps the epoch, so entries in all shards go stale
  // at once without cross-thread erasure (which would dangle views other
  // workers still hold).  A cached entry may be served only while
  // CacheEntryCurrent(entry.epoch) holds -- see ReadVersion for where this
  // is enforced; it is what keeps any worker under this transaction from
  // reading a pre-write value out of its shard's cache.
  struct VersionCacheEntry {
    uint64_t epoch{0};
    // Heap-boxed so moving an entry into `retired` on epoch refresh or
    // eviction preserves string_view stability even for SSO strings.
    std::unique_ptr<std::string> value;
  };
  struct VersionCacheShard {
    std::mutex mutex;
    std::unordered_map<RowPosition, VersionCacheEntry> entries;
    size_t entries_bytes{0};
    // Strings evicted from `entries` (or served directly for read-write
    // transactions) while a caller may still hold a string_view into them.
    // Each string is heap-boxed in a unique_ptr and held in a deque so
    // push_back/pop_front and retirement from `entries` preserve the
    // underlying character buffer address (even for SSO strings) and trim in
    // O(1). Bounded by both entry count and byte size (while always keeping at
    // least kMinRetiredViews recent strings) so wide rows scanned across
    // parallel workers cannot accumulate hundreds of MiB over a long-lived
    // transaction.
    std::deque<std::unique_ptr<std::string>> retired;
    size_t retired_bytes{0};
  };
  // Returns this calling thread's version cache shard in this transaction.
  VersionCacheShard& ThreadShard();
  [[nodiscard]] static uint64_t NextShardEpoch() noexcept;
  [[nodiscard]] bool CacheEntryCurrent(uint64_t entry_epoch) const {
    return entry_epoch == write_epoch_.load(std::memory_order_acquire);
  }

 public:
  // Current write generation; bumped by every RegisterVersionWrite.  Cache
  // entries tagged with any older generation are logically invalidated.
  [[nodiscard]] uint64_t WriteEpoch() const {
    return write_epoch_.load(std::memory_order_acquire);
  }
  // Total payload bytes currently retained in the calling thread's version
  // read cache shard (both live entries and retired keep-alive strings).
  [[nodiscard]] size_t VersionReadCacheBytesForTest() {
    VersionCacheShard& shard = ThreadShard();
    std::scoped_lock shard_lock(shard.mutex);
    return shard.entries_bytes + shard.retired_bytes;
  }
  [[nodiscard]] bool HasPendingWalStateForTest() const noexcept;
  [[nodiscard]] bool IsPendingWalDegradedForTest() const noexcept;
  [[nodiscard]] size_t PendingWalLsmRunsForTest() const noexcept;
  void ForcePendingWalDegradedForTest() noexcept;

 private:
  txn_id_t txn_id_{static_cast<txn_id_t>(-1)};
  uint64_t snapshot_ts_{0};
  size_t read_set_count_{0};
  size_t staged_bytes_{0};
  // Process-wide generation, unique across every Transaction ever created.
  // Thread-local shard caches key on it so a destroyed transaction whose
  // address (or even id, across Database instances) is reused can never be
  // mistaken for the cached owner.
  uint64_t shard_epoch_{0};
  // Write generation for version cache invalidation (see VersionCacheEntry).
  std::atomic<uint64_t> write_epoch_{0};
  // A read-only query may hand page morsels to multiple scan workers.  The
  // version cache and read set are transaction-local, so guard them while
  // preserving a single MVCC snapshot across those workers.
  std::unique_ptr<std::mutex> read_state_mutex_{std::make_unique<std::mutex>()};
  // Relaxed atomics: writers (the owning thread, via AddLog/SetStatus) do
  // not hold transaction_table_lock, but the checkpoint thread reads both
  // fields for its ActiveTransactionTable snapshot while holding it.  The
  // atomics remove the data race; no cross-field ordering is required.
  std::atomic<lsn_t> prev_lsn_{0};
  // End LSN of the record that starts at prev_lsn_ (see PrevRecordEndLSN).
  std::atomic<lsn_t> prev_end_lsn_{0};
  // Start LSN of the first record this transaction ever appended (see
  // FirstLSN). Written once in AppendLog under chain_mu_ (guarded by
  // !has_log_) with a relaxed store before has_log_ is published with
  // release, so a concurrent reader observing HasLog() sees the earliest
  // value.
  std::atomic<lsn_t> first_lsn_{0};
  // D4: highest dependency commit LSN observed by this transaction (see
  // RecordDurabilityDependence).  Updated from const read paths.
  mutable std::atomic<lsn_t> durability_dependence_{0};
  // Not owned by this class.
  TransactionManager* transaction_manager_{nullptr};
  // See DebugSetPhase (round 9 stall postmortem aid). Mutable: diagnostic
  // observers (and const-context park sites) tag the current phase.
  mutable std::atomic<const char*> debug_phase_{nullptr};
  std::atomic<int64_t> debug_tid_{0};
  // Statement timeout policy (-1 = use process default, 0 = disabled, >0 = ms)
  // and active deadline (steady_clock nanoseconds; 0 = no active deadline).
  std::atomic<int64_t> statement_timeout_ms_{-1};
  std::atomic<int64_t> statement_deadline_ns_{0};
  std::vector<page_id_t> recycled_page_allocations_{};
  // Index roots whose delete/update keys this transaction removed. A vector
  // with linear dedup in MarkIndexKeysChanged: the per-transaction count is
  // tiny, and an unordered_set here showed up as hashtable rehash churn on
  // every transaction in the TPC-C profile.
  std::vector<page_id_t> mutated_index_roots_{};
  // Accumulated (page, bytes) pairs this transaction's undo may still claim;
  // linear dedup like mutated_index_roots_ -- a transaction touches a handful
  // of index pages at most. Cleared by the manager when the reservation is
  // released (ForgetTransaction), so a repeated finish cannot double-release.
  std::vector<std::pair<page_id_t, uint64_t>> index_undo_reservations_{};
  std::vector<LogRecord> staged_records_{};
  ProcessMemoryCharge staged_charge_{MemoryPoolKind::kTx, 0, /*forced=*/false};

  static constexpr size_t kPendingLsmBlockSlots = 256;
  static constexpr size_t kMaxPendingLsmRuns = 16;

  struct PendingLsmSlot {
    uint64_t hash64{0};
    lsn_t rec_lsn{0};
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
    uint64_t min_hash{0};
    uint64_t max_hash{0};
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

    bool degraded{false};
    size_t own_lsn_inline_cap{64};
    size_t lsm_inline_cap{128};
    size_t spill_writer_buf_bytes{512};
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
    [[nodiscard]] size_t KeyCount() const noexcept { return sorted_.size(); }
    [[nodiscard]] std::string_view KeyAt(size_t i) const noexcept {
      return sorted_[i].key;
    }

   private:
    struct KeyEntry {
      std::string_view key;
      size_t index{0};
    };
    struct IndexRange {
      uint32_t begin{0};
      uint32_t end{0};
    };
    [[nodiscard]] IndexRange Lookup(std::string_view key) const noexcept;

    std::vector<KeyEntry> sorted_;
    FlatHashMap<std::string_view, IndexRange> map_;
    bool use_map_{false};
    size_t max_key_len_{0};
    std::string scratch_;
    std::string prev_scratch_;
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
  static StatusOr<SpilledLsmRun> WriteSortedPendingLsmRun(
      const std::shared_ptr<SpillStore>& store,
      const std::vector<PendingLsmSlot>& slots, size_t writer_buf_bytes);
  static StatusOr<SpilledLsmRun> CompactPendingLsmRuns(
      const std::shared_ptr<SpillStore>& store,
      const std::vector<SpilledLsmRun>& runs,
      const std::vector<PendingLsmSlot>& sorted_tail, size_t writer_buf_bytes);
  static bool CollectSingleHashRunLsns(const SpilledLsmRun& run,
                                       uint64_t target_hash,
                                       std::vector<lsn_t>* out);
  static bool CollectMultiHashRunLsns(
      const SpilledLsmRun& run, std::span<const uint64_t> sorted_unique_hashes,
      std::vector<PendingLsmSlot>* read_buf, std::vector<lsn_t>* out);
  void FlushPendingWalStateOutsideLock(bool need_own_flush, bool need_lsm_flush,
                                       size_t wanted_charge_bytes) noexcept;

  StatusOr<lsn_t> AppendLogImpl(LogRecord&& record);

  std::unique_ptr<PendingWalState> pending_wal_state_{};
  std::mutex finish_hooks_mu_{};
  std::vector<std::shared_ptr<TransactionFinishHook>> finish_hooks_;
  std::string serialization_scratch_{};
  // Serializes WAL chain maintenance ({AppendLog, PreCommit's commit record,
  // Abort's terminator} + the prev_lsn_/status stores) against the
  // checkpoint's active-transaction snapshot, which takes this mutex per
  // transaction while reading status_/PrevLSN/FirstLSN.  Per-transaction by
  // design: a manager-wide lock there serialized every WAL append of every
  // transaction on one contended mutex.  Owned per OBJECT and never moved:
  // the registry may briefly reference a moved-from Transaction (between
  // Begin()'s registry unlock and the move's re-registration), so this
  // mutex must stay valid and lockable on the moved-from object too.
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
  // Owner-thread confined: writes are issued from the transaction's owning
  // thread only (reads may register concurrently from join workers, hence
  // read_state_mutex_; writes also drive AcquireWriteIntent whose shard
  // locks must never nest under a transaction-local mutex).
  TransactionWriteSet write_set_{};
  // Lazily-cached handle to the manager's write-set spill store (P472):
  // immutable once created, so TryInsertWriteSet takes the global
  // creation mutex at most once per transaction.
  std::shared_ptr<SpillStore> write_set_spill_store_{};
  // In-gate drain-budget exhaustion signal; see
  // NoteIndexReservationDrainExhausted. Mutable: the index-undo drains run
  // in const-adjacent contexts and Table consumes it from a const method.
  mutable std::atomic<uint32_t> index_drain_exhausted_{0};
  bool wal_reread_mode_{false};
  std::atomic<bool> has_log_{false};
  std::atomic<bool> finish_hooks_finalized_{false};
  std::atomic<TransactionStatus> status_{TransactionStatus::kUnknown};
  std::atomic<bool> failed_{false};
  bool read_only_{false};
  // Set by an older transaction's Wound-Wait preemption or by a deadlock
  // detector that chose this transaction as a victim. AcquireWriteIntent
  // checks this on every entry; the next call returns false and the caller
  // aborts the transaction, releasing the held intent cleanly.
  static_assert(std::atomic<bool>::is_always_lock_free);
  static_assert(std::atomic<int64_t>::is_always_lock_free);
  static_assert(std::atomic<std::atomic<bool>*>::is_always_lock_free);
  std::atomic<bool> wounded_{false};
  std::atomic<bool> canceled_{false};
  std::shared_ptr<std::atomic<bool>> cancel_state_;
  std::atomic<std::atomic<bool>*> cancel_ptr_{nullptr};
  // Set by TransactionManager::Abort when the undo walk begins (steady_clock
  // nanoseconds since epoch, 0 when not aborting); see MarkAbortStarted for why
  // waiters consult it.
  std::atomic<int64_t> abort_started_ns_{0};
  // Set on the owner thread via MarkCatalogDirty (release) and read across
  // threads by TransactionManager::HasOtherCatalogDirtyTransactions (acquire,
  // under transaction_table_lock, without Database::catalog_mu_).
  std::atomic<bool> catalog_dirty_{false};
  // Last write-intent acquisition failure reason (owner-thread confined).
  IntentWaitFailure intent_wait_failure_{IntentWaitFailure::kNone};
  Status write_set_failure_status_{Status::kSuccess};
  friend class TransactionManager;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TRANSACTION_HPP
