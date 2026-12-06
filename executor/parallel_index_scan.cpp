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
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/index_scan.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/index_schema.hpp"
#include "page/row_position.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {
template <typename Callback>
class ScopeExit {  // NOLINT(cppcoreguidelines-special-member-functions):
                   // scope-owned cleanup.

 public:
  explicit ScopeExit(Callback callback) : callback_(std::move(callback)) {}
  ~ScopeExit() { callback_(); }

 private:
  Callback callback_;
};
}  // namespace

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
  morsel_chunk_.resize(morsels_.size());
  morsels_done_.assign(morsels_.size(), false);
  worker_count_ = std::min(std::max<size_t>(1, worker_count),
                           std::max<size_t>(1, morsels_.size()));
}

ParallelIndexScan::~ParallelIndexScan() {
  {
    std::scoped_lock lock(mutex_);
    cancelled_.store(true, std::memory_order_release);
  }
  ready_cv_.notify_all();
  space_cv_.notify_all();
  // jthread joins in its destructor.  Join while the mutexes and condition
  // variables used by workers are still alive.
  workers_.clear();
}

void ParallelIndexScan::Start(size_t batch_size) {
  std::scoped_lock lock(mutex_);
  if (started_) {
    return;
  }
  started_ = true;
  workers_.reserve(worker_count_);
  for (size_t worker = 0; worker < worker_count_; ++worker) {
    try {
      workers_.emplace_back(
          [this, batch_size, worker] { RunWorker(batch_size, worker); });
      // Publish the worker while still holding mutex_: RunWorker decrements
      // this counter on exit, so setting it once after the loop leaves a
      // window in which a fast worker can underflow it.
      ++active_workers_;
    } catch (...) {
      // Thread creation can fail (e.g. resource_unavailable).  Static
      // rotation gives worker w sole ownership of morsels w, w+W, ...; a
      // worker that never started leaves those morsels unread. Stop the
      // launched workers as well and surface the sticky error before any
      // row is handed out, so a caller cannot mistake a partial scan for a
      // complete (empty) result.
      if (worker_error_ == Status::kSuccess) {
        worker_error_ =
            StatusFromCurrentException("parallel index scan worker failed");
      }
      cancelled_.store(true, std::memory_order_release);
      space_cv_.notify_all();
      break;
    }
  }
  ready_cv_.notify_all();
}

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

void ParallelIndexScan::RunWorker(size_t batch_size, size_t worker_index) {
  ScopeExit completion([this] {
    {
      std::scoped_lock lock(mutex_);
      --active_workers_;
    }
    ready_cv_.notify_all();
    space_cv_.notify_all();
  });
  try {
    // Static rotation: worker w scans morsels w, w+W, w+2W, ... .  Fixed
    // ownership is what makes the ordered handoff deadlock-free: the owner of
    // the morsel the consumer waits for is never blocked behind a later one
    // it has not claimed yet.
    for (size_t morsel_index = worker_index; morsel_index < morsels_.size();
         morsel_index += worker_count_) {
      if (cancelled_.load(std::memory_order_relaxed)) {
        return;
      }
      const Morsel& morsel = morsels_[morsel_index];
      IndexScan scan(*txn_, *table_, *index_, morsel.begin_key, morsel.end_key,
                     ascending_, Expression(), schema_, false, true,
                     TransactionManager::IndexReadGuard::Borrowed());
      DataChunk chunk;
      chunk.Initialize(table_->GetSchema(), batch_size);
      DataChunk batch;
      bool scan_failed = false;
      bool reached_boundary = false;
      while (!reached_boundary && scan.NextBatch(&batch, batch_size) != 0) {
        if (cancelled_.load(std::memory_order_relaxed)) {
          return;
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
            if (!Deposit(morsel_index, std::move(chunk))) {
              return;
            }
            chunk = DataChunk{};
            chunk.Initialize(table_->GetSchema(), batch_size);
          }
        }
      }
      if (scan.GetStatus() != Status::kSuccess) {
        std::scoped_lock lock(mutex_);
        if (worker_status_ == Status::kSuccess) {
          worker_status_ = scan.GetStatus();
        }
        cancelled_.store(true, std::memory_order_release);
        scan_failed = true;
      }
      if (!scan_failed && !chunk.Empty()) {
        if (!Deposit(morsel_index, std::move(chunk))) {
          return;
        }
        chunk = DataChunk{};
      }
      {
        // The morsel is fully decoded and all of its chunks are queued; the
        // consumer may now advance past it once it drained them (an empty
        // morsel records only this flag).
        std::scoped_lock lock(mutex_);
        morsels_done_[morsel_index] = true;
      }
      ready_cv_.notify_all();
    }
  } catch (...) {
    std::scoped_lock lock(mutex_);
    if (worker_error_ == Status::kSuccess) {
      worker_error_ =
          StatusFromCurrentException("parallel index scan worker failed");
    }
    cancelled_.store(true, std::memory_order_release);
  }
}

bool ParallelIndexScan::Deposit(size_t morsel_index, DataChunk chunk) {
  std::unique_lock lock(mutex_);
  // Backpressure: the deposit waits while the consumer has not drained the
  // previous chunk of this morsel.  Progress is unconditional -- the owner of
  // the morsel the consumer waits for is exactly this thread, and it only
  // waits for a slot the consumer will drain in morsel order.
  space_cv_.wait(lock, [&] {
    return cancelled_.load(std::memory_order_relaxed) ||
           !morsel_chunk_[morsel_index].has_value();
  });
  if (cancelled_.load(std::memory_order_relaxed)) {
    return false;
  }
  morsel_chunk_[morsel_index] = std::move(chunk);
  lock.unlock();
  ready_cv_.notify_one();
  return true;
}

size_t ParallelIndexScan::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }

  // Workers use a fixed chunk size; per-consumer max_rows is absorbed by the
  // pending_ split below so the first caller cannot dictate global capacity.
  Start(kDefaultVectorSize);
  const auto report_worker_failure = [&] {
    const Status& status =
        worker_error_ != Status::kSuccess ? worker_error_ : worker_status_;
    if (status == Status::kSuccess) {
      return false;
    }
    FailWith(status);
    destination->Reset();
    return true;
  };
  while (destination->Size() < max_rows) {
    if (pending_) {
      {
        std::scoped_lock lock(mutex_);
        if (report_worker_failure()) {
          return 0;
        }
      }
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

    std::unique_lock lock(mutex_);
    ready_cv_.wait(lock, [&] {
      return cancelled_.load(std::memory_order_relaxed) ||
             worker_error_ != Status::kSuccess ||
             worker_status_ != Status::kSuccess ||
             next_out_morsel_ >= morsels_.size() ||
             morsels_done_[next_out_morsel_] ||
             morsel_chunk_[next_out_morsel_].has_value();
    });
    if (report_worker_failure()) {
      return 0;
    }
    if (cancelled_.load(std::memory_order_relaxed)) {
      return destination->Size();
    }
    if (next_out_morsel_ >= morsels_.size()) {
      return destination->Size();
    }
    auto& slot_opt = morsel_chunk_[next_out_morsel_];
    if (!slot_opt.has_value()) {
      // The morsel finished with nothing queued (all rows filtered out or
      // the range was empty): advance past it instead of reporting a false
      // end-of-scan.
      ++next_out_morsel_;
      space_cv_.notify_all();
      continue;
    }
    DataChunk chunk = std::move(*slot_opt);
    slot_opt.reset();
    lock.unlock();
    // Whichever producer is parked on this slot must observe the freed one;
    // one random wakeup cannot guarantee that.
    space_cv_.notify_all();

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
