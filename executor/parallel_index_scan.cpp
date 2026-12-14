/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/parallel_index_scan.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <ostream>
#include <utility>
#include <vector>

#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/index_scan.hpp"
#include "executor/query_memory.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/index_schema.hpp"
#include "page/row_position.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"

namespace tinylamb {

ParallelIndexScan::ParallelIndexScan(
    Transaction& txn, const Table& table, const Index& index,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
    bool ascending, size_t worker_count, size_t leaves_per_morsel,
    TransactionManager::IndexReadGuard index_read_guard)
    : txn_(&txn),
      table_(&table),
      index_(&index),
      ascending_(ascending),
      schema_(table.GetSchema()),
      index_read_guard_(index_read_guard.HoldsLock()
                            ? std::move(index_read_guard)
                            : txn.AcquireIndexReadGuard(index.Root())) {
  StatusOr<TableLease> lease = table.AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    worker_status_ = lease.GetStatus();
    return;
  }
  table_lease_ = lease.MoveValue();
  key_slots_.assign(index.sc_.key_.begin(), index.sc_.key_.end());
  // ParallelIndexScan: key-range boundaries turn the key range into
  // half-open morsels [b_i, b_{i+1}); the first morsel starts at the scan's
  // own begin and the last ends at its own end.  A navigation failure falls
  // back to a single morsel (the serial shape); the worker's own scan
  // surfaces the failure with a status.
  std::vector<std::vector<Value>> splits;
  StatusOr<std::vector<Row>> boundaries =
      IndexScanIterator::PartitionBoundaries(index, txn, begin_key, end_key,
                                             leaves_per_morsel);
  if (boundaries.HasValue()) {
    splits.reserve(boundaries.Value().size());
    for (Row& row : boundaries.Value()) {
      splits.push_back(std::move(row.values_));
    }
  }
  std::vector<Value> cursor = begin_key;
  for (std::vector<Value>& split : splits) {
    if (split == cursor) {
      continue;  // Duplicate boundary: the morsel would be empty.
    }
    // IndexScanIterator::EncodeParts stops at the first NULL, so a split key
    // containing a NULL (e.g. [NULL, 1024] on a composite index) would
    // truncate to an empty/prefix seek bound and cause the next morsel to
    // re-scan earlier rows. Skip such boundaries so those rows stay in one
    // morsel.
    if (std::ranges::any_of(split, [](const Value& v) { return v.IsNull(); })) {
      continue;
    }
    Morsel morsel;
    morsel.begin_key = cursor;
    morsel.end_key = split;
    morsel.exclusive_end = true;
    morsels_.push_back(std::move(morsel));
    cursor = std::move(split);
  }
  Morsel tail;
  tail.begin_key = cursor;
  tail.end_key = end_key;
  tail.exclusive_end = false;
  morsels_.push_back(std::move(tail));
  if (!ascending_) {
    std::reverse(morsels_.begin(), morsels_.end());
  }
  morsel_chunks_.resize(morsels_.size());
  morsels_done_.assign(morsels_.size(), 0);
  worker_count_ =
      std::min(ParallelWorkerCount(std::max<size_t>(1, morsels_.size())),
               std::max<size_t>(1, worker_count));
}

ParallelIndexScan::~ParallelIndexScan() = default;

void ParallelIndexScan::Start(size_t /*batch_size*/) { started_ = true; }

bool ParallelIndexScan::KeyEqualsBoundary(
    const Row& row, const std::vector<Value>& boundary) const {
  if (boundary.size() > key_slots_.size()) {
    return false;
  }
  for (size_t key = 0; key < boundary.size(); ++key) {
    const Value& actual = row[key_slots_[key]];
    const Value& expected = boundary[key];
    if (index_->sc_.KeyCollation(key) == Collation::kCaseInsensitive &&
        actual.type == ValueType::kVarChar &&
        expected.type == ValueType::kVarChar && !actual.IsInterval() &&
        !expected.IsInterval()) {
      if (FoldCaseForCollation(actual.value.varchar_value) !=
          FoldCaseForCollation(expected.value.varchar_value)) {
        return false;
      }
      continue;
    }
    if (!(actual == expected)) {
      return false;
    }
  }
  return true;
}

Status ParallelIndexScan::DecodeMorsel(size_t morsel_index, size_t batch_size) {
  try {
    if (morsels_done_[morsel_index] != 0) {
      return Status::kSuccess;
    }
    if (cancelled_.load(std::memory_order_relaxed)) {
      return Status::kSuccess;
    }
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      return ts;
    }
    const Morsel& morsel = morsels_[morsel_index];
    IndexScan scan(*txn_, *table_, *index_, morsel.begin_key, morsel.end_key,
                   ascending_, Expression(), schema_, false, true,
                   TransactionManager::IndexReadGuard::Borrowed());
    DataChunk chunk;
    chunk.Initialize(table_->GetSchema(), batch_size);
    DataChunk batch;
    bool reached_boundary = false;
    while (!reached_boundary && scan.NextBatch(&batch, batch_size) != 0) {
      if (cancelled_.load(std::memory_order_relaxed)) {
        return Status::kSuccess;
      }
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        return ts;
      }
      for (size_t i = 0; i < batch.Size(); ++i) {
        Row row = batch.RowAt(i);
        if (morsel.exclusive_end && KeyEqualsBoundary(row, morsel.end_key)) {
          if (!ascending_) {
            continue;
          }
          reached_boundary = true;
          break;
        }
        chunk.Append(std::move(row), batch.PositionAt(i));
        if (chunk.Size() == batch_size) {
          morsel_chunks_[morsel_index].push_back(std::move(chunk));
          chunk = DataChunk{};
          chunk.Initialize(table_->GetSchema(), batch_size);
        }
      }
    }
    if (scan.GetStatus() != Status::kSuccess) {
      return scan.GetStatus();
    }
    if (!chunk.Empty()) {
      morsel_chunks_[morsel_index].push_back(std::move(chunk));
    }
    morsels_done_[morsel_index] = 1;
    return Status::kSuccess;
  } catch (...) {
    return StatusFromCurrentException("parallel index scan worker failed");
  }
}

size_t ParallelIndexScan::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  if (const Status ts = Transaction::CheckThreadStatementTimeout();
      ts != Status::kSuccess) {
    FailWith(ts);
    return 0;
  }

  Start(kDefaultVectorSize);
  if (worker_error_ != Status::kSuccess || worker_status_ != Status::kSuccess) {
    FailWith(worker_error_ != Status::kSuccess ? worker_error_
                                               : worker_status_);
    destination->Reset();
    return 0;
  }
  while (destination->Size() < max_rows) {
    if (pending_) {
      while (pending_offset_ < pending_->Size() &&
             destination->Size() < max_rows) {
        destination->AppendFrom(*pending_, pending_offset_++);
      }
      if (pending_offset_ == pending_->Size()) {
        pending_.reset();
        pending_offset_ = 0;
      } else {
        return destination->Size();
      }
    }

    while (next_out_morsel_ < morsels_.size() &&
           morsels_done_[next_out_morsel_] != 0 &&
           morsel_chunks_[next_out_morsel_].empty()) {
      ++next_out_morsel_;
    }
    if (next_out_morsel_ >= morsels_.size()) {
      return destination->Size();
    }
    if (morsels_done_[next_out_morsel_] == 0) {
      const size_t wave_begin = next_out_morsel_;
      const size_t remaining = morsels_.size() - wave_begin;
      size_t wave_count =
          std::min({worker_count_, ParallelWorkerCount(remaining), remaining});
      if (ProcessMemoryBudget::Global().UnderMemoryPressure() ||
          QueryMemoryBudget::Global().Remaining() < (size_t{4} << 20)) {
        wave_count = 1;
      }
      std::vector<Status> wave_errors(wave_count, Status::kSuccess);
      cancelled_.store(false, std::memory_order_release);
      const Status run_st = RunParallelTasks(wave_count, [&](size_t offset) {
        const Status st = DecodeMorsel(wave_begin + offset, kDefaultVectorSize);
        if (st != Status::kSuccess) {
          wave_errors[offset] = st;
          cancelled_.store(true, std::memory_order_release);
        }
      });
      for (size_t offset = 0; offset < wave_count; ++offset) {
        if (wave_errors[offset] != Status::kSuccess) {
          FailWith(wave_errors[offset]);
          destination->Reset();
          return 0;
        }
      }
      if (run_st != Status::kSuccess) {
        FailWith(run_st);
        destination->Reset();
        return 0;
      }
      continue;
    }

    DataChunk chunk = std::move(morsel_chunks_[next_out_morsel_].front());
    morsel_chunks_[next_out_morsel_].pop_front();

    if (destination->Size() == 0 && chunk.Size() <= max_rows) {
      // Whole-chunk handover keeps the chunk's zone maps intact (move
      // instead of a row-wise re-append).
      *destination = std::move(chunk);
      return destination->Size();
    }
    const size_t room = max_rows - destination->Size();
    if (chunk.Size() > room) {
      pending_ = std::move(chunk);
      pending_offset_ = 0;
      while (destination->Size() < max_rows) {
        destination->AppendFrom(*pending_, pending_offset_++);
      }
      return destination->Size();
    }
    for (size_t index = 0; index < chunk.Size(); ++index) {
      destination->AppendFrom(chunk, index);
    }
  }
  return destination->Size();
}

void ParallelIndexScan::Dump(std::ostream& out, int /*indent*/) const {
  out << "ParallelIndexScan: " << table_->GetSchema().Name() << " with "
      << index_->sc_.name_ << " (" << worker_count_ << " workers, "
      << morsels_.size() << " morsels)";
  if (!ascending_) {
    out << " reverse";
  }
}

}  // namespace tinylamb
