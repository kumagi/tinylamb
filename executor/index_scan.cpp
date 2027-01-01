/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index_scan.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdlib>
#include <iterator>
#include <memory>
#include <ostream>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/row_position.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct BatchedRejectCounts {
  std::array<uint64_t, 8> counts{};

  void Add(size_t idx) {
    if (idx < counts.size()) {
      ++counts[idx];
    }
  }

  template <typename Entries>
  void Flush(const Entries& entries) {
    for (size_t i = 0; i < entries.size() && i < counts.size(); ++i) {
      if (counts[i] != 0) {
        entries[i].group->RecordRejected(counts[i]);
        counts[i] = 0;
      }
    }
  }
};

// Prefetch distance ahead of `iter_`; disabled via
// TINYLAMB_DISABLE_INDEX_SCAN_PREFETCH=1.
inline constexpr size_t kIndexScanPrefetchDistance = 8;

bool IndexScanPrefetchDisabled() {
  return ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_INDEX_SCAN_PREFETCH");
}

TransactionManager::IndexReadGuard AcquireScanIndexReadGuard(
    Transaction& txn, const Index& index, bool lock_rows,
    TransactionManager::IndexReadGuard index_read_guard) {
  if (index_read_guard.HoldsLock()) {
    return index_read_guard;
  }
  if (lock_rows) {
    return {};
  }
  return txn.AcquireIndexReadGuard(index.Root());
}

std::optional<IntegerPeekCompare> CompileIntegerPeek(
    const Expression& expression, const Schema& schema) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = expression->AsBinaryExpression();
  Expression column = binary.Left(), constant = binary.Right();
  auto op = binary.Op();
  bool flipped = false;
  if (column->Type() == TypeTag::kConstantValue &&
      constant->Type() == TypeTag::kColumnValue) {
    std::swap(column, constant);
    flipped = true;
  }
  if (column->Type() != TypeTag::kColumnValue ||
      constant->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const int offset = schema.Offset(column->AsColumnValue().GetColumnName());
  const Value& value = constant->AsConstantValue().GetValue();
  if (offset < 0 || value.IsUnsigned()) {
    return std::nullopt;
  }
  const Column& declared = schema.GetColumn(static_cast<size_t>(offset));
  if (declared.IsUnsigned() || declared.Type() != value.type ||
      (value.type != ValueType::kInt64 && value.type != ValueType::kDate)) {
    return std::nullopt;
  }
  if (flipped) {
    if (op == BinaryOperation::kLessThan) {
      op = BinaryOperation::kGreaterThan;
    } else if (op == BinaryOperation::kLessThanEquals) {
      op = BinaryOperation::kGreaterThanEquals;
    } else if (op == BinaryOperation::kGreaterThan) {
      op = BinaryOperation::kLessThan;
    } else if (op == BinaryOperation::kGreaterThanEquals) {
      op = BinaryOperation::kLessThanEquals;
    }
  }
  if (!IsComparison(op)) {
    return std::nullopt;
  }
  return IntegerPeekCompare{.column = static_cast<slot_t>(offset),
                            .op = op,
                            .constant = value.value.int_value};
}

std::string FormatKeyParts(const std::vector<Value>& parts) {
  std::ostringstream ks;
  if (parts.empty()) {
    ks << Value();
  } else if (parts.size() == 1) {
    ks << parts.front();
  } else {
    ks << "(";
    for (size_t i = 0; i < parts.size(); ++i) {
      if (i > 0) {
        ks << ", ";
      }
      ks << parts[i];
    }
    ks << ")";
  }
  return ks.str();
}

Status IntentLockErrorStatus(const Table& table, const Transaction& txn) {
  Status ws_err = txn.LastWriteSetFailureStatus();
  if (ws_err != Status::kSuccess && ws_err != Status::kConflicts) {
    return ws_err;
  }
  const char* reason = "conflicting writer holds the write intent";
  using F = Transaction::IntentWaitFailure;
  switch (txn.LastIntentWaitFailure()) {
    case F::kWounded:
      reason = "aborted as a deadlock/wound victim";
      break;
    case F::kHolderAborting:
      reason = "intent holder is aborting (rolled back)";
      break;
    case F::kTimeout:
      reason = "wait timed out (latch-cycle escape hatch)";
      break;
    case F::kFailStopped:
      reason = "engine is fail-stopped";
      break;
    case F::kConflict:
    case F::kNone:
      break;
  }
  return StatusError(StatusCode::kConflicts,
                     "write intent unavailable on table " +
                         std::string(table.GetSchema().Name()) + ": " + reason);
}

}  // namespace

IndexScan::IndexScan(Transaction& txn, const Table& table, const Index& index,
                     const Value& begin, const Value& end, bool ascending,
                     Expression where, const Schema& sc, bool lock_rows,
                     bool wait_for_write_intent,
                     TransactionManager::IndexReadGuard index_read_guard,
                     bool prefetch)
    : IndexScan(
          txn, table, index,
          begin.IsNull() ? std::vector<Value>{} : std::vector<Value>{begin},
          end.IsNull() ? std::vector<Value>{} : std::vector<Value>{end},
          ascending, std::move(where), sc, lock_rows, wait_for_write_intent,
          std::move(index_read_guard), prefetch) {}

IndexScan::IndexScan(Transaction& txn, const Table& table, const Index& index,
                     const std::vector<Value>& begin_key,
                     const std::vector<Value>& end_key, bool ascending,
                     Expression where, Schema sc, bool lock_rows,
                     bool wait_for_write_intent,
                     TransactionManager::IndexReadGuard index_read_guard,
                     bool prefetch, size_t skip_prefix_cols)
    : txn_(txn),
      table_(table),
      index_(index),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      skip_prefix_cols_(skip_prefix_cols),
      skip_suffix_begin_(skip_prefix_cols > 0 ? begin_key
                                              : std::vector<Value>{}),
      skip_suffix_end_(skip_prefix_cols > 0 ? end_key : std::vector<Value>{}),
      skip_next_prefix_begin_(skip_prefix_cols > 0
                                  ? std::optional<std::string>(std::string{})
                                  : std::nullopt),
      index_read_guard_(AcquireScanIndexReadGuard(txn, index, lock_rows,
                                                  std::move(index_read_guard))),
      iter_(skip_prefix_cols > 0 || MissingIndexReadGuard()
                ? nullptr
                : new IndexScanIterator(table, index, txn, begin_key, end_key,
                                        ascending, lock_rows,
                                        &index_read_guard_)),
      cond_(std::move(where)),
      schema_(std::move(sc)),
      prefetch_enabled_(prefetch) {
  was_stale_ = !lock_rows_ && txn_.IndexKeysMayBeStale(index_.Root());
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(index_.Root());
  if (MissingIndexReadGuard()) {
    FailWith(Status::kConflicts);
    return;
  }
  if (skip_prefix_cols_ > 0) {
    // Compile peeks against a dummy-free path by compiling once directly.
    cond_conjuncts_ = SplitConjuncts(cond_);
    compiled_integer_peeks_.clear();
    if (!lock_rows_) {
      std::vector<Expression> residual;
      residual.reserve(cond_conjuncts_.size());
      for (const Expression& conjunct : cond_conjuncts_) {
        if (auto peek = CompileIntegerPeek(conjunct, schema_)) {
          compiled_integer_peeks_.push_back(*peek);
        } else {
          residual.push_back(conjunct);
        }
      }
      cond_conjuncts_ = std::move(residual);
    }
    (void)AdvanceSkipScanPrefix();
    ReleaseIndexReadGuard();
    return;
  }
  CompileIntegerPeeks();
  OpenPrefetch(begin_key, end_key);
  ReleaseIndexReadGuard();
}

IndexScan::IndexScan(
    Transaction& txn, const Table& table, const Index& index,
    std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
    bool ascending, Expression where, Schema sc, bool lock_rows,
    bool wait_for_write_intent,
    TransactionManager::IndexReadGuard index_read_guard, bool prefetch)
    : txn_(txn),
      table_(table),
      index_(index),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      index_read_guard_(AcquireScanIndexReadGuard(txn, index, lock_rows,
                                                  std::move(index_read_guard))),
      cond_(std::move(where)),
      schema_(std::move(sc)),
      prefetch_enabled_(prefetch) {
  was_stale_ = !lock_rows_ && txn_.IndexKeysMayBeStale(index_.Root());
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(index_.Root());
  range_count_ = ranges.size();
  if (MissingIndexReadGuard()) {
    FailWith(Status::kConflicts);
    return;
  }
  if (!ranges.empty()) {
    if (!ascending_ && range_count_ > 1) {
      std::ranges::reverse(ranges);
    }
    if (range_count_ > 1) {
      multi_range_bounds_ = "[" + FormatKeyParts(ranges.front().first) +
                            " .. " + FormatKeyParts(ranges.back().second) + "]";
    }
    iter_ = std::make_unique<IndexScanIterator>(
        table_, index_, txn_, ranges.front().first, ranges.front().second,
        ascending_, lock_rows_, &index_read_guard_);
    CompileIntegerPeeks();
    OpenPrefetch(ranges.front().first, ranges.front().second);
    pending_.assign(std::make_move_iterator(ranges.begin()) + 1,
                    std::make_move_iterator(ranges.end()));
  }
  ReleaseIndexReadGuard();
}

void IndexScan::CompileIntegerPeeks() {
  // Compiled once in the constructor and reused across multi-range OpenRange()
  // calls so IN-list scans do not re-split `cond_` per range. Locking scans
  // must reserve the row intent before testing its head image.
  cond_conjuncts_ = SplitConjuncts(cond_);
  compiled_integer_peeks_.clear();
  if (lock_rows_) {
    return;
  }
  std::vector<Expression> residual;
  residual.reserve(cond_conjuncts_.size());
  for (const Expression& conjunct : cond_conjuncts_) {
    if (auto peek = CompileIntegerPeek(conjunct, schema_)) {
      compiled_integer_peeks_.push_back(*peek);
    } else {
      residual.push_back(conjunct);
    }
  }
  cond_conjuncts_ = std::move(residual);
  iter_->integer_peeks_ = compiled_integer_peeks_;
}

void IndexScan::OpenRange(const std::vector<Value>& begin_key,
                          const std::vector<Value>& end_key) {
  iter_ = std::make_unique<IndexScanIterator>(table_, index_, txn_, begin_key,
                                              end_key, ascending_, lock_rows_,
                                              &index_read_guard_);
  iter_->integer_peeks_ = compiled_integer_peeks_;
  iter_->projection_ = projection_;
  iter_->sparse_projection_ = sparse_projection_;
  OpenPrefetch(begin_key, end_key);
}

void IndexScan::OpenEncodedRange(const std::string& raw_begin,
                                 const std::string& raw_end) {
  iter_ = std::make_unique<IndexScanIterator>(
      table_, index_, txn_, std::vector<Value>{}, std::vector<Value>{},
      ascending_, lock_rows_, &index_read_guard_);
  if (iter_->GetStatus() != Status::kSuccess) {
    prefetch_iter_.reset();
    return;
  }
  iter_->invalidated_ = false;
  iter_->value_offset_ = -1;
  iter_->value_list_.clear();
  iter_->entry_loaded_ = false;
  iter_->current_entry_composite_ = false;
  iter_->has_last_composite_prefix_ = false;
  iter_->current_key_prefix_.clear();
  iter_->last_composite_key_prefix_.clear();
  iter_->current_row_resolved_ = false;
  iter_->pos_ = RowPosition();
  iter_->keys_.Clear();
  iter_->include_.Clear();
  iter_->current_row_.Clear();
  iter_->integer_peeks_ = compiled_integer_peeks_;
  iter_->projection_ = projection_;
  iter_->sparse_projection_ = sparse_projection_;
  iter_->iter_ =
      LsmIndexIterator(&iter_->bpt_, &txn_, raw_begin, raw_end, ascending_);
  if (!iter_->iter_.IsValid()) {
    iter_->status_ = iter_->iter_.GetStatus();
    if (iter_->status_ == Status::kSuccess) {
      txn_.RecordPublishedCommitDurabilityDependence();
    }
    iter_->Clear();
    prefetch_iter_.reset();
    return;
  }
  if (!lock_rows_) {
    iter_->iter_.EnableStableLeafCache();
  } else {
    iter_->iter_.DisableStableLeafCache();
  }
  iter_->UpdateIteratorState();
  if (!iter_->IsValid() && iter_->status_ == Status::kSuccess) {
    txn_.RecordPublishedCommitDurabilityDependence();
  }
  OpenEncodedPrefetch(raw_begin, raw_end);
}

void IndexScan::OpenPrefetch(const std::vector<Value>& begin_key,
                             const std::vector<Value>& end_key) {
  prefetch_iter_.reset();
  last_prefetched_page_id_.reset();
  if (!prefetch_enabled_ || IndexScanPrefetchDisabled()) {
    return;
  }
  prefetch_iter_ = std::make_unique<IndexScanIterator>(
      table_, index_, txn_, begin_key, end_key, ascending_, lock_rows_,
      &index_read_guard_);
  PrimePrefetch();
}

void IndexScan::OpenEncodedPrefetch(const std::string& raw_begin,
                                    const std::string& raw_end) {
  prefetch_iter_.reset();
  last_prefetched_page_id_.reset();
  if (!prefetch_enabled_ || IndexScanPrefetchDisabled()) {
    return;
  }
  prefetch_iter_ = std::make_unique<IndexScanIterator>(
      table_, index_, txn_, std::vector<Value>{}, std::vector<Value>{},
      ascending_, lock_rows_, &index_read_guard_);
  if (prefetch_iter_->GetStatus() != Status::kSuccess) {
    prefetch_iter_.reset();
    return;
  }
  prefetch_iter_->invalidated_ = false;
  prefetch_iter_->value_offset_ = -1;
  prefetch_iter_->value_list_.clear();
  prefetch_iter_->entry_loaded_ = false;
  prefetch_iter_->current_entry_composite_ = false;
  prefetch_iter_->has_last_composite_prefix_ = false;
  prefetch_iter_->current_key_prefix_.clear();
  prefetch_iter_->last_composite_key_prefix_.clear();
  prefetch_iter_->current_row_resolved_ = false;
  prefetch_iter_->pos_ = RowPosition();
  prefetch_iter_->keys_.Clear();
  prefetch_iter_->include_.Clear();
  prefetch_iter_->current_row_.Clear();
  prefetch_iter_->iter_ = LsmIndexIterator(&prefetch_iter_->bpt_, &txn_,
                                           raw_begin, raw_end, ascending_);
  if (!prefetch_iter_->iter_.IsValid()) {
    prefetch_iter_->Clear();
    prefetch_iter_.reset();
    return;
  }
  if (!lock_rows_) {
    prefetch_iter_->iter_.EnableStableLeafCache();
  } else {
    prefetch_iter_->iter_.DisableStableLeafCache();
  }
  prefetch_iter_->UpdateIteratorState();
  PrimePrefetch();
}

void IndexScan::PrimePrefetch() {
  if (prefetch_iter_ == nullptr || !prefetch_iter_->IsValid()) {
    return;
  }
  std::array<page_id_t, kIndexScanPrefetchDistance> pages{};
  size_t count = 0;
  for (size_t i = 0;
       i < kIndexScanPrefetchDistance && prefetch_iter_->IsValid(); ++i) {
    ++(*prefetch_iter_);
    if (!prefetch_iter_->IsValid()) {
      break;
    }
    const RowPosition ahead = prefetch_iter_->Position();
    if (!ahead.IsValid() || last_prefetched_page_id_ == ahead.page_id) {
      continue;
    }
    const bool already_queued = std::any_of(
        pages.begin(), pages.begin() + static_cast<std::ptrdiff_t>(count),
        [&](page_id_t pid) { return pid == ahead.page_id; });
    last_prefetched_page_id_ = ahead.page_id;
    if (!already_queued) {
      pages[count++] = ahead.page_id;
    }
  }
  WarmPrefetchPages(std::span<const page_id_t>(pages.data(), count));
}

void IndexScan::AdvancePrefetch() {
  if (prefetch_iter_ == nullptr || !prefetch_iter_->IsValid()) {
    return;
  }
  ++(*prefetch_iter_);
  if (!prefetch_iter_->IsValid()) {
    return;
  }
  const RowPosition ahead = prefetch_iter_->Position();
  if (!ahead.IsValid() || last_prefetched_page_id_ == ahead.page_id) {
    return;
  }
  last_prefetched_page_id_ = ahead.page_id;
  const std::array<page_id_t, 1> pages{ahead.page_id};
  WarmPrefetchPages(pages);
}

void IndexScan::WarmPrefetchPages(std::span<const page_id_t> page_ids) {
  if (page_ids.empty() || !ok()) {
    return;
  }
  if (txn_.HasTransactionManager() &&
      (index_read_guard_.HoldsLock()
           ? !index_read_guard_.IsSoleOwner()
           : TransactionManager::ThreadHoldsIndexReadGuard())) {
    // A nested/same-thread IndexReadGuard holds L3 on this or another shard,
    // so pausing our handle cannot drop every L3 before latching a heap page
    // (L2). Prefetch is best-effort, so skip warming rather than inverting
    // lock order.
    return;
  }
  bool paused_guard = false;
  if (index_read_guard_.HoldsLock()) {
    // Release L3 before latching heap pages (L2) to preserve docs/lock_order.md
    // (L2 Page::Latch before L3 IndexReadGuard).
    paused_guard = true;
    index_read_guard_ = TransactionManager::IndexReadGuard{};
  }
  const ScopeExit reacquire([&] {
    if (!paused_guard) {
      return;
    }
    index_read_guard_ = txn_.AcquireIndexReadGuard(index_.Root());
    // lock_rows_ scans resolve live heads with the stable leaf cache disabled
    // and never validate the epoch at batch boundaries (NextBatch takes no
    // guard for them), so a range insert during this gap is already
    // tolerated; only non-locking scans depend on a stable index snapshot.
    if ((!index_read_guard_.HoldsLock() && txn_.HasTransactionManager()) ||
        (!lock_rows_ &&
         (txn_.IndexMutationEpoch(index_.Root()) != initial_mutation_epoch_ ||
          (!was_stale_ && txn_.IndexKeysMayBeStale(index_.Root()))))) {
      FailWith(Status::kConflicts);
    }
  });
  // Best-effort warm: fetch and immediately release each row page so the main
  // iterator's own fetch becomes a buffer-pool hit, while ensuring L2 is always
  // released before `reacquire` takes L3. A failed warm is ignored; the main
  // path re-fetches and surfaces the error with its own status.
  for (const page_id_t pid : page_ids) {
    StatusOr<PageRef> warm = txn_.GetPageManager()->GetPage(pid, true);
    if (warm.HasValue()) {
      txn_.RecordIndexScanPrefetch();
    }
  }
}

void IndexScan::StepIterators() {
  ++(*iter_);
  AdvancePrefetch();
}

bool IndexScan::AdvanceSkipScanPrefix() {
  if (skip_prefix_cols_ != 1 || !skip_next_prefix_begin_.has_value()) {
    return false;
  }
  if (txn_.CheckStatementTimeout() != Status::kSuccess ||
      Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
    Status ts = txn_.CheckStatementTimeout();
    if (ts == Status::kSuccess) {
      ts = Transaction::CheckThreadStatementTimeout();
    }
    FailWith(ts);
    skip_next_prefix_begin_.reset();
    iter_.reset();
    return false;
  }
  LsmIndex bpt(index_.Root());
  LsmIndexIterator probe(&bpt, &txn_, *skip_next_prefix_begin_, "",
                         /*ascending=*/true);
  if (const Status ps = probe.GetStatus(); ps != Status::kSuccess) {
    FailWith(ps);
    skip_next_prefix_begin_.reset();
    iter_.reset();
    return false;
  }
  if (!probe.IsValid()) {
    skip_next_prefix_begin_.reset();
    iter_.reset();
    return false;
  }
  Row key_row;
  bool is_comp = false;
  RowPosition comp_pos;
  if (const Status ds = IndexScanIterator::DecodeIndexKeyOrComposite(
          probe.KeyView(), index_.sc_.key_.size(), &key_row, nullptr, &is_comp,
          &comp_pos);
      ds != Status::kSuccess || key_row.Count() == 0) {
    FailWith(ds != Status::kSuccess
                 ? ds
                 : StatusError(StatusCode::kCorrupt,
                               "skip scan decoded empty index key"));
    skip_next_prefix_begin_.reset();
    iter_.reset();
    return false;
  }
  const Value v0 = key_row[0];
  if (v0.IsNull()) {
    // NULL encodes to a 1-byte `0x00` tag, strictly below every non-NULL key
    // (`tag >= 0x01`). Seek directly into `[0x00 || suffix_begin,
    // 0x00 || suffix_end || 0xFF]` and advance past all NULL-prefixed keys
    // (`0x00 || 0xFF`) so NULL leading keys skip-scan without degrading to a
    // full index scan.
    const std::string null_pfx =
        IndexSchema::EncodeKeyValue(Value(), index_.sc_.KeyCollation(0));
    std::string raw_beg = null_pfx;
    for (size_t i = 0;
         i < skip_suffix_begin_.size() && !skip_suffix_begin_[i].IsNull();
         ++i) {
      raw_beg += IndexSchema::EncodeKeyValue(skip_suffix_begin_[i],
                                             index_.sc_.KeyCollation(1 + i));
    }
    std::string raw_end = null_pfx;
    for (size_t i = 0;
         i < skip_suffix_end_.size() && !skip_suffix_end_[i].IsNull(); ++i) {
      raw_end += IndexSchema::EncodeKeyValue(skip_suffix_end_[i],
                                             index_.sc_.KeyCollation(1 + i));
    }
    raw_end.push_back(static_cast<char>(0xFF));
    std::string next_pfx = null_pfx;
    next_pfx.push_back(static_cast<char>(0xFF));
    if (skip_last_prefix_key_.has_value() &&
        *skip_last_prefix_key_ >= next_pfx) {
      FailWith(StatusError(StatusCode::kCorrupt,
                           "skip scan prefix did not advance"));
      skip_next_prefix_begin_.reset();
      iter_.reset();
      return false;
    }
    skip_last_prefix_key_ = next_pfx;
    skip_next_prefix_begin_ = std::move(next_pfx);
    OpenEncodedRange(raw_beg, raw_end);
    return true;
  }
  std::string next_pfx =
      IndexSchema::EncodeKeyValue(v0, index_.sc_.KeyCollation(0));
  next_pfx.push_back(static_cast<char>(0xFF));
  if (skip_last_prefix_key_.has_value() && *skip_last_prefix_key_ >= next_pfx) {
    FailWith(
        StatusError(StatusCode::kCorrupt, "skip scan prefix did not advance"));
    skip_next_prefix_begin_.reset();
    iter_.reset();
    return false;
  }
  skip_last_prefix_key_ = next_pfx;
  skip_next_prefix_begin_ = std::move(next_pfx);
  std::vector<Value> full_beg;
  std::vector<Value> full_end;
  full_beg.reserve(1 + skip_suffix_begin_.size());
  full_end.reserve(1 + skip_suffix_end_.size());
  full_beg.push_back(v0);
  full_end.push_back(v0);
  full_beg.insert(full_beg.end(), skip_suffix_begin_.begin(),
                  skip_suffix_begin_.end());
  full_end.insert(full_end.end(), skip_suffix_end_.begin(),
                  skip_suffix_end_.end());
  OpenRange(full_beg, full_end);
  return true;
}

bool IndexScan::MissingIndexReadGuard() const {
  // Non-locking scans must open their iterators under the scan-owned guard.
  // If it could not be taken (TryLockShared under a higher shard), letting
  // IndexScanIterator acquire its own L3 would leave a lock that neither
  // ReleaseIndexReadGuard() nor WarmPrefetchPages() can drop before L2.
  return !lock_rows_ && !index_read_guard_.HoldsLock() &&
         txn_.HasTransactionManager();
}

void IndexScan::ReleaseIndexReadGuard() {
  index_read_guard_ = TransactionManager::IndexReadGuard();
}

std::optional<slot_t> IndexScan::ResolveFilterTableCol(slot_t out_col) const {
  const Schema& out_schema = projected_schema_ ? *projected_schema_ : schema_;
  if (out_col >= out_schema.ColumnCount()) {
    return std::nullopt;
  }
  slot_t tcol = out_col;
  if (projection_.has_value()) {
    if (out_col >= projection_->size()) {
      return std::nullopt;
    }
    tcol = (*projection_)[out_col];
  }
  if (tcol >= schema_.ColumnCount()) {
    return std::nullopt;
  }
  if (sparse_projection_.has_value() &&
      std::ranges::find(*sparse_projection_, tcol) ==
          sparse_projection_->end()) {
    return std::nullopt;
  }
  return tcol;
}

bool IndexScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  if (started_ || group == nullptr || group->empty()) {
    return false;
  }
  const std::optional<slot_t> tcol_opt = ResolveFilterTableCol(column);
  if (!tcol_opt.has_value()) {
    return false;
  }
  const slot_t table_column = *tcol_opt;
  const ValueType declared = schema_.GetColumn(table_column).Type();
  const bool is_varchar = declared == ValueType::kVarChar;
  if (is_varchar) {
    if ((!group->HasStringFilter() && !group->RejectsAll()) ||
        (type != ValueType::kNull && type != ValueType::kVarChar) ||
        varchar_runtime_filters_.size() >= 7) {
      return false;
    }
    varchar_runtime_filters_.push_back(
        VarcharRuntimeFilterEntry{.group = group, .output_col = column});
  } else {
    if ((declared != ValueType::kInt64 && declared != ValueType::kDate &&
         declared != ValueType::kTime) ||
        (type != ValueType::kNull && declared != type) ||
        runtime_filters_.size() >= 8) {
      return false;
    }
    runtime_filters_.push_back(IntRuntimeFilterEntry{
        .group = group,
        .output_col = column,
        .type = type != ValueType::kNull ? type : declared});
  }
  runtime_filter_rejects_all_ =
      runtime_filter_rejects_all_ || group->RejectsAll();
  RecordRuntimeFilterPushdown(std::string(table_.GetSchema().Name()),
                              {table_column}, /*is_string=*/is_varchar,
                              /*is_composite=*/false, group);
  return true;
}

bool IndexScan::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  if (started_ || group == nullptr || group->empty() || columns.size() < 2 ||
      columns.size() != types.size() ||
      columns.size() != case_insensitive.size() ||
      (!group->HasStringFilter() && !group->RejectsAll()) ||
      composite_runtime_filters_.size() >= 7) {
    return false;
  }
  std::vector<slot_t> table_cols;
  table_cols.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const std::optional<slot_t> tcol_opt = ResolveFilterTableCol(columns[i]);
    if (!tcol_opt.has_value()) {
      return false;
    }
    const Column& cdef = schema_.GetColumn(*tcol_opt);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kTime &&
         cdef.Type() != ValueType::kVarChar) ||
        (types[i] != ValueType::kNull && types[i] != cdef.Type())) {
      return false;
    }
    table_cols.push_back(*tcol_opt);
  }
  composite_runtime_filters_.push_back(CompositeRuntimeFilterEntry{
      .group = group,
      .output_cols = columns,
      .types = types,
      .case_insensitive = case_insensitive,
  });
  runtime_filter_rejects_all_ =
      runtime_filter_rejects_all_ || group->RejectsAll();
  RecordRuntimeFilterPushdown(std::string(table_.GetSchema().Name()),
                              std::move(table_cols), /*is_string=*/false,
                              /*is_composite=*/true, group);
  return true;
}

size_t IndexScan::NextBatch(DataChunk* destination, size_t max_rows) {
  started_ = true;
  destination->Reset(projected_schema_ ? *projected_schema_ : schema_,
                     max_rows);
  if (!ok() || max_rows == 0 || !iter_ || runtime_filter_rejects_all_) {
    if (!iter_ || runtime_filter_rejects_all_) {
      ReleaseIndexReadGuard();
    }
    return 0;
  }
  const auto abort_scan = [&](const Status& st) -> size_t {
    ReleaseIndexReadGuard();
    FailWith(st);
    return destination->Size();
  };
  // Acquire L3 only for the duration of this batch so idle sibling IndexScans
  // on the same thread never hold shared guards across each other.
  const bool need_guard = !lock_rows_ && !index_read_guard_.HoldsLock() &&
                          txn_.HasTransactionManager();
  if (need_guard) {
    index_read_guard_ = txn_.AcquireIndexReadGuard(index_.Root());
    if (!index_read_guard_.HoldsLock() ||
        txn_.IndexMutationEpoch(index_.Root()) != initial_mutation_epoch_ ||
        (!was_stale_ && txn_.IndexKeysMayBeStale(index_.Root()))) {
      destination->Reset();
      return abort_scan(Status::kConflicts);
    }
  }
  const ScopeExit release_on_exit([&] {
    if (need_guard) {
      ReleaseIndexReadGuard();
    }
  });
  if (txn_.CheckStatementTimeout() != Status::kSuccess ||
      Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
    Status ts = txn_.CheckStatementTimeout();
    if (ts == Status::kSuccess) {
      ts = Transaction::CheckThreadStatementTimeout();
    }
    destination->Reset();
    return abort_scan(ts);
  }
  Row dst;
  std::string tuple_buf;
  BatchedRejectCounts int_rej, vc_rej, comp_rej;
  struct RejectGuard {
    BatchedRejectCounts &i, &v, &c;
    const IndexScan& s;
    RejectGuard(BatchedRejectCounts& ii, BatchedRejectCounts& vv,
                BatchedRejectCounts& cc, const IndexScan& ss)
        : i(ii), v(vv), c(cc), s(ss) {}
    RejectGuard(const RejectGuard&) = delete;
    RejectGuard& operator=(const RejectGuard&) = delete;
    RejectGuard(RejectGuard&&) = delete;
    RejectGuard& operator=(RejectGuard&&) = delete;
    ~RejectGuard() {
      i.Flush(s.runtime_filters_);
      v.Flush(s.varchar_runtime_filters_);
      c.Flush(s.composite_runtime_filters_);
    }
  } guard(int_rej, vc_rej, comp_rej, *this);
  while (destination->Size() < max_rows) {
    while (!iter_->IsValid()) {
      if (const Status st = iter_->GetStatus(); st != Status::kSuccess) {
        return abort_scan(st);
      }
      if (skip_prefix_cols_ > 0) {
        if (!AdvanceSkipScanPrefix()) {
          if (!ok()) {
            destination->Reset();
          }
          ReleaseIndexReadGuard();
          return destination->Size();
        }
        if (!ok()) {
          destination->Reset();
          return abort_scan(GetStatus());
        }
        continue;
      }
      if (pending_offset_ == pending_.size()) {
        ReleaseIndexReadGuard();
        return destination->Size();
      }
      auto range = std::move(pending_[pending_offset_++]);
      OpenRange(range.first, range.second);
      if (!ok()) {
        destination->Reset();
        return abort_scan(GetStatus());
      }
    }
    const RowPosition pointed_row = iter_->Position();
    const bool already_reserved = lock_rows_ && txn_.HasWriteSet(pointed_row);
    txn_.DebugSetPhase("indexscan-lock");
    const bool locked = !lock_rows_ || (wait_for_write_intent_
                                            ? txn_.AddWriteSet(pointed_row)
                                            : txn_.TryAddWriteSet(pointed_row));
    txn_.DebugSetPhase(nullptr);
    if (!locked) {
      return abort_scan(IntentLockErrorStatus(table_, txn_));
    }
    ++rows_visited_;
    const auto release_intent = [&]() {
      if (lock_rows_ && !already_reserved) {
        txn_.ReleaseWriteIntent(pointed_row);
      }
    };
    dst = (cond_ || lock_rows_) ? **iter_ : std::move(**iter_);
    if (iter_->GetStatus() != Status::kSuccess) {
      release_intent();
      return abort_scan(iter_->GetStatus());
    }
    StepIterators();
    if (!ok()) {
      release_intent();
      destination->Reset();
      return abort_scan(GetStatus());
    }
    if (!dst.IsValid()) {
      ++rows_skipped_invalid_;
      release_intent();
      continue;
    }
    const auto matches_rf = [&]() -> bool {
      for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
        const auto& rf = runtime_filters_[ri];
        if (rf.output_col >= dst.Count() || dst[rf.output_col].IsNull() ||
            rf.group->RejectsAll() ||
            (dst[rf.output_col].type == rf.type &&
             !dst[rf.output_col].IsUnsigned() &&
             rf.group->Reject(dst[rf.output_col].value.int_value))) {
          int_rej.Add(ri);
          return false;
        }
      }
      for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
        const auto& vf = varchar_runtime_filters_[vi];
        if (vf.output_col >= dst.Count() || dst[vf.output_col].IsNull() ||
            (dst[vf.output_col].type == ValueType::kVarChar &&
             vf.group->RejectString(dst[vf.output_col].value.varchar_value))) {
          vc_rej.Add(vi);
          return false;
        }
      }
      for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
        const auto& cf = composite_runtime_filters_[ci];
        tuple_buf.clear();
        bool bad = false, type_ok = true;
        for (size_t i = 0; i < cf.output_cols.size(); ++i) {
          const slot_t oc = cf.output_cols[i];
          if (oc >= dst.Count() || dst[oc].IsNull()) {
            bad = true;
            break;
          }
          const Value& v = dst[oc];
          if (v.type == ValueType::kInt64 || v.type == ValueType::kDate ||
              v.type == ValueType::kTime) {
            AppendTupleKeyInt64(&tuple_buf, v.value.int_value);
          } else if (v.type == ValueType::kVarChar) {
            AppendTupleKeyString(&tuple_buf, v.value.varchar_value,
                                 cf.case_insensitive[i]);
          } else {
            type_ok = false;
            break;
          }
        }
        if (bad || (type_ok && cf.group->RejectString(tuple_buf))) {
          comp_rej.Add(ci);
          return false;
        }
      }
      return true;
    };
    if (!matches_rf()) {
      ++rows_filtered_residual_;
      release_intent();
      continue;
    }
    if (!cond_conjuncts_.empty()) {
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          cond_conjuncts_, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(dst, schema_);
          });
      if (!pass.HasValue()) {
        release_intent();
        return abort_scan(pass.GetStatus());
      }
      if (!pass.Value()) {
        ++rows_filtered_residual_;
        release_intent();
        continue;
      }
    }
    ++rows_emitted_;
    destination->Append(std::move(dst), pointed_row);
  }
  return destination->Size();
}

bool IndexScan::EnforcesIntegerPredicate(const Expression& predicate) const {
  if (lock_rows_ || projection_ || !iter_) {
    return false;
  }
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    const auto peek = CompileIntegerPeek(conjunct, schema_);
    if (!peek) {
      return false;
    }
    const auto& expected = *peek;
    if (std::ranges::none_of(iter_->integer_peeks_, [&](const auto& actual) {
          return actual.column == expected.column && actual.op == expected.op &&
                 actual.constant == expected.constant;
        })) {
      return false;
    }
  }
  return true;
}

bool IndexScan::TrySetProjection(const std::vector<NamedExpression>& columns,
                                 const Schema& output_schema) {
  if (lock_rows_ || projection_ || !cond_conjuncts_.empty() ||
      index_.RetainsDeletedEntries() || columns.empty() ||
      !runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
      !composite_runtime_filters_.empty()) {
    return false;
  }
  std::vector<slot_t> slots;
  slots.reserve(columns.size());
  for (const auto& column : columns) {
    if (!column.expression ||
        column.expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int offset =
        schema_.Offset(column.expression->AsColumnValue().GetColumnName());
    if (offset < 0 ||
        (!slots.empty() && std::cmp_greater_equal(slots.back(), offset))) {
      return false;
    }
    slots.push_back(static_cast<slot_t>(offset));
  }
  projection_ = std::move(slots);
  sparse_projection_.reset();
  if (iter_) {
    iter_->projection_ = projection_;
    iter_->sparse_projection_.reset();
  }
  projected_schema_ = output_schema;
  return true;
}

bool IndexScan::TrySetSparseProjection(
    const std::vector<NamedExpression>& columns,
    const Expression& extra_predicate) {
  if (!ok() || !iter_ || lock_rows_ || projection_ || sparse_projection_ ||
      columns.empty() || !runtime_filters_.empty() ||
      !varchar_runtime_filters_.empty() ||
      !composite_runtime_filters_.empty()) {
    return false;
  }
  const size_t col_count = table_.GetSchema().ColumnCount();
  if (col_count <= 1) {
    return false;
  }
  std::vector<slot_t> needed;
  needed.reserve(col_count);
  const auto add_expr = [&](const Expression& expr) -> bool {
    if (!expr) {
      return true;
    }
    // A per-row subquery call reads its correlated outer columns from the
    // whole input row through region captures, which TouchedColumns() does
    // not report. Decode every column rather than hand it NULL captures.
    if (relational_detail::ContainsQuery(expr)) {
      return false;
    }
    for (const ColumnName& col : expr->TouchedColumns()) {
      const int off = schema_.Offset(col);
      if (off < 0 || std::cmp_greater_equal(off, col_count)) {
        return false;
      }
      needed.push_back(static_cast<slot_t>(off));
    }
    return true;
  };
  for (const auto& item : columns) {
    if (!add_expr(item.expression)) {
      return false;
    }
  }
  if (!add_expr(cond_) || !add_expr(extra_predicate)) {
    return false;
  }
  if (index_.RetainsDeletedEntries()) {
    needed.insert(needed.end(), index_.sc_.key_.begin(), index_.sc_.key_.end());
  }
  std::ranges::sort(needed);
  needed.erase(std::unique(needed.begin(), needed.end()), needed.end());
  if (needed.empty() || needed.size() >= col_count ||
      iter_->SetSparseProjection(needed) != Status::kSuccess) {
    return false;
  }
  sparse_projection_ = std::move(needed);
  return true;
}

void IndexScan::Dump(std::ostream& o, int /*indent*/) const {
  if (skip_prefix_cols_ > 0) {
    o << "IndexSkipScan: " << table_.GetSchema().Name() << " with "
      << index_.sc_.name_ << " skip=" << skip_prefix_cols_;
  } else if (range_count_ > 1) {
    o << "IndexScan: " << table_.GetSchema().Name() << " x" << range_count_
      << " points";
    if (!multi_range_bounds_.empty()) {
      o << " " << multi_range_bounds_;
    }
  } else if (!iter_) {
    o << "IndexScan: " << table_.GetSchema().Name() << " empty";
  } else {
    o << "IndexScan: ";
    iter_->Dump(o, 0);
  }
  if (!ascending_) {
    o << " reverse";
  }
  if (cond_) {
    o << " WHERE " << *cond_;
  }
  if (!compiled_integer_peeks_.empty()) {
    o << " peeks=" << compiled_integer_peeks_.size();
  }
  if (rows_visited_ > 0 || rows_emitted_ > 0) {
    o << " (visited=" << rows_visited_
      << " skipped=" << (rows_skipped_invalid_ + rows_filtered_residual_)
      << " peek_skipped=" << rows_skipped_invalid_
      << " residual_skipped=" << rows_filtered_residual_
      << " emitted=" << rows_emitted_ << ")";
  }
}

}  // namespace tinylamb
