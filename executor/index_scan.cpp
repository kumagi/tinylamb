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

//
// Created by kumagi on 22/06/19.
//

#include "index_scan.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdlib>
#include <iterator>
#include <memory>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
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
  static constexpr size_t kInline = 8;
  std::array<uint64_t, kInline> inline_counts{};
  std::vector<uint64_t> extra_counts;

  void Add(size_t idx) {
    if (idx < kInline) {
      ++inline_counts[idx];
    } else {
      const size_t extra_idx = idx - kInline;
      if (extra_counts.size() <= extra_idx) {
        extra_counts.resize(extra_idx + 1, 0);
      }
      ++extra_counts[extra_idx];
    }
  }

  template <typename Entries>
  void Flush(const Entries& entries) {
    const size_t n = std::min(entries.size(), kInline);
    for (size_t i = 0; i < n; ++i) {
      if (inline_counts[i] != 0) {
        entries[i].group->RecordRejected(inline_counts[i]);
        inline_counts[i] = 0;
      }
    }
    for (size_t i = 0; i < extra_counts.size() && i + kInline < entries.size();
         ++i) {
      if (extra_counts[i] != 0) {
        entries[i + kInline].group->RecordRejected(extra_counts[i]);
        extra_counts[i] = 0;
      }
    }
  }
};

// IndexScan prefetch: how many entries the look-ahead cursor runs ahead of
// the main iterator.  One prefetch per main step keeps the lead constant, so
// the page the scan is about to need is fetched while the previous row is
// still being processed -- the I/O is grouped ahead of the consumer instead
// of interleaved one page at a time.  A/B hatch:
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
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
      break;
    case BinaryOperation::kLessThan:
      if (flipped) {
        op = BinaryOperation::kGreaterThan;
      }
      break;
    case BinaryOperation::kLessThanEquals:
      if (flipped) {
        op = BinaryOperation::kGreaterThanEquals;
      }
      break;
    case BinaryOperation::kGreaterThan:
      if (flipped) {
        op = BinaryOperation::kLessThan;
      }
      break;
    case BinaryOperation::kGreaterThanEquals:
      if (flipped) {
        op = BinaryOperation::kLessThanEquals;
      }
      break;
    default:
      return std::nullopt;
  }
  return IntegerPeekCompare{.column = static_cast<slot_t>(offset),
                            .op = op,
                            .constant = value.value.int_value};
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
                     bool prefetch)
    : txn_(txn),
      table_(table),
      index_(index),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      index_read_guard_(AcquireScanIndexReadGuard(txn, index, lock_rows,
                                                  std::move(index_read_guard))),
      iter_(new IndexScanIterator(table, index, txn, begin_key, end_key,
                                  ascending, lock_rows, &index_read_guard_)),
      cond_(std::move(where)),
      schema_(std::move(sc)),
      prefetch_enabled_(prefetch) {
  CompileIntegerPeeks();
  OpenPrefetch(begin_key, end_key);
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
      // Contract: at least one range. Callers build one entry per distinct
      // IN value.
      iter_(ranges.empty()
                ? nullptr
                : new IndexScanIterator(table, index, txn, ranges.front().first,
                                        ranges.front().second, ascending,
                                        lock_rows, &index_read_guard_)),
      cond_(std::move(where)),
      schema_(std::move(sc)),
      prefetch_enabled_(prefetch) {
  range_count_ = ranges.size();
  if (!ranges.empty()) {
    if (range_count_ > 1) {
      auto format_key = [](const std::vector<Value>& parts) -> std::string {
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
      };
      std::ostringstream bs;
      bs << "[" << format_key(ranges.front().first) << " .. "
         << format_key(ranges.back().second) << "]";
      multi_range_bounds_ = bs.str();
    }
    CompileIntegerPeeks();
    // Open the prefetch from the untouched first range before moving any of
    // the remaining ranges into pending_, so a later widening of the move
    // range cannot feed a moved-from key here.
    OpenPrefetch(ranges.front().first, ranges.front().second);
    pending_.assign(std::make_move_iterator(ranges.begin()) + 1,
                    std::make_move_iterator(ranges.end()));
  } else {
    ReleaseIndexReadGuard();
  }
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

void IndexScan::OpenPrefetch(const std::vector<Value>& begin_key,
                             const std::vector<Value>& end_key) {
  prefetch_iter_.reset();
  if (!prefetch_enabled_ || IndexScanPrefetchDisabled()) {
    return;
  }
  prefetch_iter_ = std::make_unique<IndexScanIterator>(
      table_, index_, txn_, begin_key, end_key, ascending_, lock_rows_,
      &index_read_guard_);
  for (size_t i = 0;
       i < kIndexScanPrefetchDistance && prefetch_iter_->IsValid(); ++i) {
    AdvancePrefetch();
  }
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
  if (!ahead.IsValid()) {
    return;
  }
  // Best-effort warm: fetch and immediately release the row page so the main
  // iterator's own fetch becomes a buffer-pool hit.  A failed warm is
  // ignored; the main path re-fetches and surfaces the error with its own
  // status.
  StatusOr<PageRef> warm = txn_.GetPageManager()->GetPage(ahead.page_id, true);
  if (warm.HasValue()) {
    txn_.RecordIndexScanPrefetch();
  }
}

void IndexScan::StepIterators() {
  ++(*iter_);
  AdvancePrefetch();
}

void IndexScan::ReleaseIndexReadGuard() {
  index_read_guard_ = TransactionManager::IndexReadGuard();
}

bool IndexScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  if (started_ || group == nullptr || group->empty()) {
    return false;
  }
  const Schema& out_schema = projected_schema_ ? *projected_schema_ : schema_;
  if (column >= out_schema.ColumnCount()) {
    return false;
  }
  slot_t table_column = column;
  if (projection_.has_value()) {
    if (column >= projection_->size()) {
      return false;
    }
    table_column = (*projection_)[column];
  }
  if (table_column >= schema_.ColumnCount()) {
    return false;
  }
  if (sparse_projection_.has_value() &&
      std::ranges::find(*sparse_projection_, table_column) ==
          sparse_projection_->end()) {
    return false;
  }
  const ValueType declared = schema_.GetColumn(table_column).Type();
  if (declared == ValueType::kVarChar) {
    if (!group->HasStringFilter() && !group->RejectsAll()) {
      return false;
    }
    if (type != ValueType::kNull && type != ValueType::kVarChar) {
      return false;
    }
    constexpr size_t kMaxVarcharRuntimeFilters = 7;
    if (varchar_runtime_filters_.size() >= kMaxVarcharRuntimeFilters) {
      return false;
    }
    varchar_runtime_filters_.push_back(
        VarcharRuntimeFilterEntry{.group = group, .output_col = column});
    runtime_filter_rejects_all_ =
        runtime_filter_rejects_all_ || group->RejectsAll();
    RecordRuntimeFilterPushdown(std::string(table_.GetSchema().Name()),
                                {table_column}, /*is_string=*/true,
                                /*is_composite=*/false, group);
    return true;
  }
  if (declared != ValueType::kInt64 && declared != ValueType::kDate) {
    return false;
  }
  if (type != ValueType::kNull && declared != type) {
    return false;
  }
  constexpr size_t kMaxIntRuntimeFilters = 8;
  if (runtime_filters_.size() >= kMaxIntRuntimeFilters) {
    return false;
  }
  runtime_filters_.push_back(IntRuntimeFilterEntry{
      .group = group,
      .output_col = column,
      .type = type != ValueType::kNull ? type : declared});
  runtime_filter_rejects_all_ =
      runtime_filter_rejects_all_ || group->RejectsAll();
  RecordRuntimeFilterPushdown(std::string(table_.GetSchema().Name()),
                              {table_column}, /*is_string=*/false,
                              /*is_composite=*/false, group);
  return true;
}

bool IndexScan::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  if (started_ || group == nullptr || group->empty() || columns.size() < 2 ||
      columns.size() != types.size() ||
      columns.size() != case_insensitive.size()) {
    return false;
  }
  if (!group->HasStringFilter() && !group->RejectsAll()) {
    return false;
  }
  const Schema& out_schema = projected_schema_ ? *projected_schema_ : schema_;
  std::vector<slot_t> table_cols;
  table_cols.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const slot_t out_col = columns[i];
    if (out_col >= out_schema.ColumnCount()) {
      return false;
    }
    const slot_t tcol = projection_.has_value() ? (out_col < projection_->size()
                                                       ? (*projection_)[out_col]
                                                       : schema_.ColumnCount())
                                                : out_col;
    if (tcol >= schema_.ColumnCount()) {
      return false;
    }
    if (sparse_projection_.has_value() &&
        std::ranges::find(*sparse_projection_, tcol) ==
            sparse_projection_->end()) {
      return false;
    }
    const Column& cdef = schema_.GetColumn(tcol);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kVarChar)) {
      return false;
    }
    if (types[i] != ValueType::kNull && types[i] != cdef.Type()) {
      return false;
    }
    table_cols.push_back(tcol);
  }
  constexpr size_t kMaxCompositeRuntimeFilters = 7;
  if (composite_runtime_filters_.size() >= kMaxCompositeRuntimeFilters) {
    return false;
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
  const auto check_timeout = [&]() -> bool {
    if (const Status ts = txn_.CheckStatementTimeout();
        ts != Status::kSuccess) {
      ReleaseIndexReadGuard();
      FailWith(ts);
      destination->Reset();
      return false;
    }
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      ReleaseIndexReadGuard();
      FailWith(ts);
      destination->Reset();
      return false;
    }
    return true;
  };
  if (!check_timeout()) {
    return 0;
  }
  Row dst;
  std::string tuple_buf;
  BatchedRejectCounts int_rejected;
  BatchedRejectCounts varchar_rejected;
  BatchedRejectCounts composite_rejected;
  struct RejectFlushGuard {
    BatchedRejectCounts& ic;
    BatchedRejectCounts& vc;
    BatchedRejectCounts& cc;
    const std::vector<IntRuntimeFilterEntry>& rf;
    const std::vector<VarcharRuntimeFilterEntry>& vf;
    const std::vector<CompositeRuntimeFilterEntry>& cf;
    ~RejectFlushGuard() {
      if (!rf.empty()) {
        ic.Flush(rf);
      }
      if (!vf.empty()) {
        vc.Flush(vf);
      }
      if (!cf.empty()) {
        cc.Flush(cf);
      }
    }
  } reject_flush_guard{
      int_rejected,     varchar_rejected,         composite_rejected,
      runtime_filters_, varchar_runtime_filters_, composite_runtime_filters_};
  while (destination->Size() < max_rows) {
    while (!iter_->IsValid()) {
      // A range iterator that stopped early latched the reason (page-pool /
      // IO failure) in GetStatus(); advancing to the next pending range
      // would silently truncate the result set (table/iterator_base.hpp).
      const Status status = iter_->GetStatus();
      if (status != Status::kSuccess) {
        ReleaseIndexReadGuard();
        FailWith(status);
        return destination->Size();
      }
      if (pending_offset_ == pending_.size()) {
        ReleaseIndexReadGuard();
        return destination->Size();
      }
      auto range = std::move(pending_[pending_offset_++]);
      OpenRange(range.first, range.second);
    }
    const RowPosition pointed_row = iter_->Position();
    const bool already_reserved = lock_rows_ && txn_.HasWriteSet(pointed_row);
    txn_.DebugSetPhase("indexscan-lock");
    const bool locked = !lock_rows_ || (wait_for_write_intent_
                                            ? txn_.AddWriteSet(pointed_row)
                                            : txn_.TryAddWriteSet(pointed_row));
    txn_.DebugSetPhase(nullptr);
    if (!locked) {
      const Status ws_err = txn_.LastWriteSetFailureStatus();
      if (ws_err != Status::kSuccess && ws_err != Status::kConflicts) {
        ReleaseIndexReadGuard();
        FailWith(ws_err);
        return destination->Size();
      }
      const char* reason = "conflicting writer holds the write intent";
      using Failure = Transaction::IntentWaitFailure;
      switch (txn_.LastIntentWaitFailure()) {
        case Failure::kWounded:
          reason = "aborted as a deadlock/wound victim";
          break;
        case Failure::kHolderAborting:
          reason = "intent holder is aborting (rolled back)";
          break;
        case Failure::kTimeout:
          reason = "wait timed out (latch-cycle escape hatch)";
          break;
        case Failure::kFailStopped:
          reason = "engine is fail-stopped";
          break;
        case Failure::kConflict:
        case Failure::kNone:
          break;
      }
      ReleaseIndexReadGuard();
      FailWith(StatusError(StatusCode::kConflicts,
                           "write intent unavailable on table " +
                               std::string(table_.GetSchema().Name()) + ": " +
                               reason));
      return destination->Size();
    }
    ++rows_visited_;
    if (cond_ || lock_rows_) {
      dst = **iter_;
    } else {
      dst = std::move(**iter_);
    }
    StepIterators();
    if (!dst.IsValid()) {
      ++rows_skipped_invalid_;
      if (lock_rows_ && !already_reserved) {
        txn_.ReleaseWriteIntent(pointed_row);
      }
      continue;
    }
    if (!runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
        !composite_runtime_filters_.empty()) {
      bool rf_rejected = false;
      for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
        const IntRuntimeFilterEntry& rf = runtime_filters_[ri];
        if (rf.output_col >= dst.Count() || dst[rf.output_col].IsNull() ||
            rf.group->RejectsAll() ||
            (dst[rf.output_col].type == rf.type &&
             !dst[rf.output_col].IsUnsigned() &&
             rf.group->Reject(dst[rf.output_col].value.int_value))) {
          int_rejected.Add(ri);
          rf_rejected = true;
          break;
        }
      }
      if (!rf_rejected) {
        for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
          const VarcharRuntimeFilterEntry& vf = varchar_runtime_filters_[vi];
          if (vf.output_col >= dst.Count() || dst[vf.output_col].IsNull() ||
              (dst[vf.output_col].type == ValueType::kVarChar &&
               vf.group->RejectString(
                   dst[vf.output_col].value.varchar_value))) {
            varchar_rejected.Add(vi);
            rf_rejected = true;
            break;
          }
        }
      }
      if (!rf_rejected && !composite_runtime_filters_.empty()) {
        for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
          const CompositeRuntimeFilterEntry& cf =
              composite_runtime_filters_[ci];
          tuple_buf.clear();
          bool any_null = false;
          bool type_ok = true;
          for (size_t i = 0; i < cf.output_cols.size(); ++i) {
            const slot_t oc = cf.output_cols[i];
            if (oc >= dst.Count() || dst[oc].IsNull()) {
              any_null = true;
              break;
            }
            const Value& v = dst[oc];
            if (v.type == ValueType::kInt64 || v.type == ValueType::kDate) {
              AppendTupleKeyInt64(&tuple_buf, v.value.int_value);
            } else if (v.type == ValueType::kVarChar) {
              AppendTupleKeyString(&tuple_buf, v.value.varchar_value,
                                   cf.case_insensitive[i]);
            } else {
              type_ok = false;
              break;
            }
          }
          if (any_null || (type_ok && cf.group->RejectString(tuple_buf))) {
            composite_rejected.Add(ci);
            rf_rejected = true;
            break;
          }
        }
      }
      if (rf_rejected) {
        ++rows_filtered_residual_;
        if (lock_rows_ && !already_reserved) {
          txn_.ReleaseWriteIntent(pointed_row);
        }
        continue;
      }
    }
    if (!cond_conjuncts_.empty()) {
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          cond_conjuncts_, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(dst, schema_);
          });
      if (!pass.HasValue()) {
        if (lock_rows_ && !already_reserved) {
          txn_.ReleaseWriteIntent(pointed_row);
        }
        ReleaseIndexReadGuard();
        FailWith(pass.GetStatus());
        return destination->Size();
      }
      if (!pass.Value()) {
        ++rows_filtered_residual_;
        if (lock_rows_ && !already_reserved) {
          txn_.ReleaseWriteIntent(pointed_row);
        }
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
  if (lock_rows_ || projection_ || sparse_projection_ || columns.empty() ||
      !runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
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
    for (const ColumnName& col : expr->TouchedColumns()) {
      const int offset = schema_.Offset(col);
      if (offset < 0 || std::cmp_greater_equal(offset, col_count)) {
        return false;
      }
      needed.push_back(static_cast<slot_t>(offset));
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
    for (const slot_t key_col : index_.sc_.key_) {
      needed.push_back(key_col);
    }
  }
  std::ranges::sort(needed);
  needed.erase(std::unique(needed.begin(), needed.end()), needed.end());
  if (needed.empty() || needed.size() >= col_count) {
    return false;
  }
  if (iter_->SetSparseProjection(needed) != Status::kSuccess) {
    return false;
  }
  sparse_projection_ = std::move(needed);
  return true;
}

void IndexScan::Dump(std::ostream& o, int /*indent*/) const {
  if (range_count_ > 1) {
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
namespace tinylamb {

void IndexSkipScanExecutor::Dump(std::ostream& o, int indent) const {
  o << "IndexSkipScan\n" << std::string(static_cast<size_t>(indent) + 2, ' ');
  inner_->Dump(o, indent + 2);
}

}  // namespace tinylamb
