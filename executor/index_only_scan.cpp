/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index_only_scan.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <ostream>
#include <utility>
#include <vector>

#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/index_schema.hpp"
#include "page/row_position.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"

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

TransactionManager::IndexReadGuard AcquireOnlyScanIndexReadGuard(
    Transaction& txn, const Index& index,
    TransactionManager::IndexReadGuard index_read_guard) {
  if (index_read_guard.HoldsLock()) {
    return index_read_guard;
  }
  return txn.AcquireIndexReadGuard(index.Root());
}

Schema ExtractSubSchema(const std::vector<slot_t>& slots,
                        const Schema& input_schema) {
  std::vector<Column> cols;
  cols.reserve(slots.size());
  for (slot_t s : slots) {
    cols.push_back(input_schema.GetColumn(s));
  }
  return {"", std::move(cols)};
}

}  // namespace

IndexOnlyScan::IndexOnlyScan(
    Transaction& txn, const Table& table, const Index& index,
    const Value& begin, const Value& end, bool ascending, Expression where,
    const Schema& sc, TransactionManager::IndexReadGuard index_read_guard)
    : IndexOnlyScan(
          txn, table, index,
          begin.IsNull() ? std::vector<Value>{} : std::vector<Value>{begin},
          end.IsNull() ? std::vector<Value>{} : std::vector<Value>{end},
          ascending, std::move(where), sc, std::move(index_read_guard)) {}

IndexOnlyScan::IndexOnlyScan(
    Transaction& txn, const Table& table, const Index& index,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
    bool ascending, Expression where, const Schema& sc,
    TransactionManager::IndexReadGuard index_read_guard)
    : table_(table),
      index_(index),
      txn_(txn),
      index_read_guard_(AcquireOnlyScanIndexReadGuard(
          txn, index, std::move(index_read_guard))),
      iter_(MissingIndexReadGuard()
                ? nullptr
                : std::make_unique<IndexScanIterator>(
                      table, index, txn, begin_key, end_key, ascending, false,
                      &index_read_guard_)),
      cond_(std::move(where)),
      cond_conjuncts_(SplitConjuncts(cond_)),
      key_schema_(KeySchema(index, sc)),
      value_schema_(ValueSchema(index, sc)),
      output_schema_(OutputSchema(index, sc)),
      include_offsets_(index.sc_.include_),
      output_table_cols_(OutputTableColumns(index)),
      table_name_(table.GetSchema().Name()),
      ascending_(ascending),
      nonunique_keys_(index.sc_.mode_ == IndexMode::kNonUnique) {
  was_stale_ = txn_.IndexKeysMayBeStale(index_.Root());
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(index_.Root());
  if (MissingIndexReadGuard()) {
    FailWith(Status::kConflicts);
    return;
  }
  constant_true_ = cond_ && cond_->Type() == TypeTag::kConstantValue &&
                   cond_->AsConstantValue().GetValue().Truthy();
  key_only_condition_ = nonunique_keys_ && !cond_conjuncts_.empty();
  cond_programs_.reserve(cond_conjuncts_.size());
  for (const auto& conjunct : cond_conjuncts_)
    if (conjunct) cond_programs_.emplace_back(conjunct, output_schema_);

  // Evaluators borrow immutable bindings. Only key-dependent verdicts can
  // survive a change of INCLUDE payload within the same duplicate list.
  evaluators_.reserve(cond_programs_.size());
  for (const auto& program : cond_programs_) {
    auto& evaluator = evaluators_.emplace_back(&program);
    key_only_condition_ &= evaluator.ReadsOnlyPrefix(key_schema_.ColumnCount());
  }
  index_read_guard_ = TransactionManager::IndexReadGuard();
}

IndexOnlyScan::IndexOnlyScan(
    Transaction& txn, const Table& table, const Index& index,
    std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
    bool ascending, Expression where, const Schema& sc,
    TransactionManager::IndexReadGuard index_read_guard)
    : table_(table),
      index_(index),
      txn_(txn),
      range_count_(ranges.size()),
      index_read_guard_(AcquireOnlyScanIndexReadGuard(
          txn, index, std::move(index_read_guard))),
      cond_(std::move(where)),
      cond_conjuncts_(SplitConjuncts(cond_)),
      key_schema_(KeySchema(index, sc)),
      value_schema_(ValueSchema(index, sc)),
      output_schema_(OutputSchema(index, sc)),
      include_offsets_(index.sc_.include_),
      output_table_cols_(OutputTableColumns(index)),
      table_name_(table.GetSchema().Name()),
      ascending_(ascending),
      nonunique_keys_(index.sc_.mode_ == IndexMode::kNonUnique) {
  was_stale_ = txn_.IndexKeysMayBeStale(index_.Root());
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(index_.Root());
  if (MissingIndexReadGuard()) {
    FailWith(Status::kConflicts);
    return;
  }
  constant_true_ = cond_ && cond_->Type() == TypeTag::kConstantValue &&
                   cond_->AsConstantValue().GetValue().Truthy();
  key_only_condition_ = nonunique_keys_ && !cond_conjuncts_.empty();
  cond_programs_.reserve(cond_conjuncts_.size());
  for (const auto& conjunct : cond_conjuncts_)
    if (conjunct) cond_programs_.emplace_back(conjunct, output_schema_);
  evaluators_.reserve(cond_programs_.size());
  for (const auto& program : cond_programs_) {
    auto& evaluator = evaluators_.emplace_back(&program);
    key_only_condition_ &= evaluator.ReadsOnlyPrefix(key_schema_.ColumnCount());
  }
  if (!ranges.empty()) {
    if (!ascending_ && range_count_ > 1) {
      std::ranges::reverse(ranges);
    }
    if (range_count_ > 1) {
      multi_range_bounds_ = "x" + std::to_string(range_count_) + " points";
    }
    OpenRange(ranges.front().first, ranges.front().second);
    pending_.assign(std::make_move_iterator(ranges.begin()) + 1,
                    std::make_move_iterator(ranges.end()));
  }
  index_read_guard_ = TransactionManager::IndexReadGuard();
}

void IndexOnlyScan::OpenRange(const std::vector<Value>& begin_key,
                              const std::vector<Value>& end_key) {
  condition_key_generation_.reset();
  condition_key_passed_ = false;
  iter_ = std::make_unique<IndexScanIterator>(table_, index_, txn_, begin_key,
                                              end_key, ascending_, false,
                                              &index_read_guard_);
}

bool IndexOnlyScan::MissingIndexReadGuard() const {
  // Mirror IndexScan: fail closed if the scan-owned guard could not be taken
  // (e.g. TryLockShared under a higher shard) so IndexScanIterator never
  // retries into an unreleasable internal L3 lock.
  return !index_read_guard_.HoldsLock() && txn_.HasTransactionManager();
}

Schema IndexOnlyScan::KeySchema(const Index& idx, const Schema& input_schema) {
  return ExtractSubSchema(idx.sc_.key_, input_schema);
}

Schema IndexOnlyScan::ValueSchema(const Index& idx,
                                  const Schema& input_schema) {
  return ExtractSubSchema(idx.sc_.include_, input_schema);
}

std::vector<slot_t> IndexOnlyScan::OutputTableColumns(const Index& idx) {
  const IndexSchema& is = idx.sc_;
  std::vector<slot_t> slots;
  slots.reserve(is.key_.size() + is.include_.size());
  for (const slot_t key : is.key_) {
    slots.push_back(key);
  }
  for (const slot_t included : is.include_) {
    if (std::find(is.key_.begin(), is.key_.end(), included) == is.key_.end()) {
      slots.push_back(included);
    }
  }
  return slots;
}

Schema IndexOnlyScan::OutputSchema(const Index& idx,
                                   const Schema& input_schema) {
  return ExtractSubSchema(OutputTableColumns(idx), input_schema);
}

bool IndexOnlyScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  if (started_ || group == nullptr || group->empty() ||
      column >= output_schema_.ColumnCount() ||
      column >= output_table_cols_.size()) {
    return false;
  }
  const Column& cdef = output_schema_.GetColumn(column);
  const ValueType declared = cdef.Type();
  const bool is_varchar = declared == ValueType::kVarChar;
  if (is_varchar) {
    if ((!group->HasStringFilter() && !group->RejectsAll()) ||
        (type != ValueType::kNull && type != ValueType::kVarChar) ||
        (CollationOf(cdef.GetCollation()) == Collation::kCaseInsensitive &&
         !group->StringCaseInsensitive() && !group->RejectsAll()) ||
        varchar_runtime_filters_.size() >= 7) {
      return false;
    }
    varchar_runtime_filters_.push_back(
        VarcharRuntimeFilterEntry{.group = group, .output_col = column});
  } else {
    if (cdef.IsUnsigned() ||
        (declared != ValueType::kInt64 && declared != ValueType::kDate &&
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
  RecordRuntimeFilterPushdown(table_name_, {output_table_cols_[column]},
                              /*is_string=*/is_varchar, /*is_composite=*/false,
                              group);
  return true;
}

bool IndexOnlyScan::TryEnableKeyDeduplication() {
  // A residual or INCLUDE payload can distinguish rows sharing a key. Keep
  // those scans on the ordinary row-wise path rather than picking one row.
  if (!ok() || !nonunique_keys_ || range_count_ > 1 || !iter_ ||
      key_schema_.ColumnCount() != 1 || value_schema_.ColumnCount() != 0 ||
      (cond_ && !constant_true_)) {
    return false;
  }
  distinct_keys_ = true;
  iter_->SetDistinctKeysMode(true);
  return true;
}

size_t IndexOnlyScan::NextBatch(DataChunk* destination, size_t max_rows) {
  started_ = true;
  destination->Reset(output_schema_, max_rows);
  if (!ok() || max_rows == 0 || !iter_ || runtime_filter_rejects_all_) {
    if (!iter_ || runtime_filter_rejects_all_) {
      index_read_guard_ = TransactionManager::IndexReadGuard();
    }
    return 0;
  }
  const auto fail_batch = [&](Status status) -> size_t {
    index_read_guard_ = TransactionManager::IndexReadGuard();
    FailWith(std::move(status));
    destination->Reset();
    return 0;
  };
  // Acquire L3 only for the duration of this batch so idle sibling scans on
  // the same thread never hold shared guards across each other.
  const bool need_guard =
      !index_read_guard_.HoldsLock() && txn_.HasTransactionManager();
  if (need_guard) {
    index_read_guard_ = txn_.AcquireIndexReadGuard(index_.Root());
    if (!index_read_guard_.HoldsLock() ||
        txn_.IndexMutationEpoch(index_.Root()) != initial_mutation_epoch_ ||
        (!was_stale_ && txn_.IndexKeysMayBeStale(index_.Root()))) {
      return fail_batch(Status::kConflicts);
    }
  }
  const ScopeExit release_on_exit([&] {
    if (need_guard) {
      index_read_guard_ = TransactionManager::IndexReadGuard();
    }
  });
  if (const Status ts = Transaction::CheckThreadStatementTimeout();
      ts != Status::kSuccess) {
    return fail_batch(ts);
  }
  Row dst;
  BatchedRejectCounts int_rej, vc_rej;
  struct RejectGuard {
    BatchedRejectCounts &i, &v;
    const IndexOnlyScan& s;
    RejectGuard(BatchedRejectCounts& ii, BatchedRejectCounts& vv,
                const IndexOnlyScan& ss)
        : i(ii), v(vv), s(ss) {}
    RejectGuard(const RejectGuard&) = delete;
    RejectGuard& operator=(const RejectGuard&) = delete;
    RejectGuard(RejectGuard&&) = delete;
    RejectGuard& operator=(RejectGuard&&) = delete;
    ~RejectGuard() {
      i.Flush(s.runtime_filters_);
      v.Flush(s.varchar_runtime_filters_);
    }
  } guard(int_rej, vc_rej, *this);
  const auto matches_rf = [&](const Row& row) -> bool {
    for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
      const auto& rf = runtime_filters_[ri];
      if (rf.output_col >= row.Count() || row[rf.output_col].IsNull() ||
          rf.group->RejectsAll() ||
          (row[rf.output_col].type == rf.type &&
           !row[rf.output_col].IsUnsigned() &&
           rf.group->Reject(row[rf.output_col].value.int_value))) {
        int_rej.Add(ri);
        return false;
      }
    }
    for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
      const auto& vf = varchar_runtime_filters_[vi];
      if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
          vf.group->RejectsAll()) {
        vc_rej.Add(vi);
        return false;
      }
      const Value& val = row[vf.output_col];
      if (val.type == ValueType::kVarChar &&
          (!val.IsCaseInsensitive() || vf.group->StringCaseInsensitive()) &&
          vf.group->RejectString(val.value.varchar_value)) {
        vc_rej.Add(vi);
        return false;
      }
    }
    return true;
  };
  size_t steps = 0;
  while (destination->Size() < max_rows) {
    while (!iter_->IsValid()) {
      if (const Status status = iter_->GetStatus(); !status.ok()) {
        return fail_batch(status);
      }
      if (pending_offset_ == pending_.size()) {
        index_read_guard_ = TransactionManager::IndexReadGuard();
        return destination->Size();
      }
      auto range = std::move(pending_[pending_offset_++]);
      OpenRange(range.first, range.second);
    }
    if ((steps++ & 255U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        return fail_batch(ts);
      }
    }
    // Advancing below can load the next key. Capture this entry's identity
    // first; the iterator increments it whenever it decodes a value list.
    const size_t key_generation = iter_->ValueListsDecoded();
    if (!iter_->TryReadIndexOnly(&dst)) {
      const Row& heap_row = **iter_;
      if (const Status status = iter_->GetStatus(); !status.ok()) {
        return fail_batch(status);
      }
      if (!heap_row.IsValid()) {
        ++(*iter_);
        continue;
      }
      if (include_offsets_.empty()) {
        dst = iter_->GetKey();
      } else {
        const Row& key = iter_->GetKey();
        std::vector<Value> combined;
        combined.reserve(key.Count() + include_offsets_.size());
        combined.insert(combined.end(), key.values_.begin(), key.values_.end());
        for (slot_t offset : include_offsets_) {
          if (offset >= heap_row.Count()) {
            return fail_batch(
                StatusError(StatusCode::kInvalidArgument,
                            "index only scan INCLUDE offset out of range"));
          }
          combined.push_back(heap_row[offset]);
        }
        dst = Row(std::move(combined));
      }
    }
    if (distinct_keys_ && dst.IsValid()) {
      iter_->AdvanceToNextKey();
    } else {
      ++(*iter_);
    }
    if (!dst.IsValid()) {
      continue;
    }
    if ((!runtime_filters_.empty() || !varchar_runtime_filters_.empty()) &&
        !matches_rf(dst)) {
      continue;
    }
    if (cond_ && !constant_true_) {
      if (key_only_condition_ && condition_key_generation_ == key_generation) {
        if (!condition_key_passed_) {
          continue;
        }
        destination->Append(std::move(dst));
        continue;
      }
      size_t predicate_index = 0;
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          cond_conjuncts_, [&](const Expression& conjunct) -> StatusOr<Value> {
            ASSIGN_OR_RETURN(std::optional<bool>, verdict,
                             evaluators_[predicate_index++].Match(dst));
            if (verdict) return Value(static_cast<int64_t>(*verdict));
            return conjunct->TryEvaluate(dst, output_schema_);
          });
      if (!pass.HasValue()) {
        return fail_batch(pass.GetStatus());
      }
      if (key_only_condition_) {
        condition_key_generation_ = key_generation;
        condition_key_passed_ = pass.Value();
      }
      if (!pass.Value()) {
        continue;
      }
    }
    destination->Append(std::move(dst));
  }
  if (const Status status = iter_->GetStatus(); !status.ok()) {
    return fail_batch(status);
  }
  return destination->Size();
}

void IndexOnlyScan::Dump(std::ostream& o, int /*indent*/) const {
  if (range_count_ > 1) {
    o << "IndexOnlyScan: " << table_name_ << " " << multi_range_bounds_;
  } else if (!iter_) {
    o << "IndexOnlyScan: " << table_name_ << " empty";
  } else {
    o << "IndexOnlyScan: " << *iter_;
  }
  if (!ascending_) {
    o << " reverse";
  }
  if (distinct_keys_) {
    o << " distinct-keys";
  }
  if (cond_) {
    o << " WHERE " << *cond_;
  }
}

}  // namespace tinylamb
