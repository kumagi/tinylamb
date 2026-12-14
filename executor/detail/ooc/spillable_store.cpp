/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/spillable_store.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

#include "common/container_util.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {

SpillableStore::SpillableStore(Options options)
    : options_(options),
      spill_store_alive_(options_.spill_store != nullptr
                             ? options_.spill_store->LifetimeToken()
                             : SpillStore::LifetimeTokenHandle{}) {
  if (options_.grant != nullptr) {
    if (options_.register_consumer_guard) {
      consumer_guard_.emplace(options_.grant);
    }
    const size_t refill =
        options_.memory_budget_bytes > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(65536, options_.memory_budget_bytes / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(options_.grant, refill);
  }
}

SpillableStore::~SpillableStore() { Reset(); }

size_t SpillableStore::EffectiveBudgetBytes() const noexcept {
  size_t b = options_.memory_budget_bytes;
  if (options_.grant != nullptr) {
    const size_t grant_op = options_.grant->OperatorBudgetBytes();
    if (b == 0 || grant_op < b) {
      b = grant_op;
    }
  }
  return b;
}

size_t SpillableStore::EffectiveIoBufferBytes() const noexcept {
  const size_t budget = EffectiveBudgetBytes();
  // EffectiveBudgetBytes() already folds in the grant's operator budget. When
  // there is a budget, clamp the buffer to a quarter of it (4 KiB floor) so it
  // cannot grow the reserved footprint. With no budget the caller has
  // explicitly opted out of reservation accounting, so honor io_buffer_bytes
  // as given: silently capping an explicit tuning value would only regress
  // sequential spill throughput.
  if (budget > 0) {
    return std::min(options_.io_buffer_bytes,
                    std::max<size_t>(4096, budget / 4));
  }
  return options_.io_buffer_bytes;
}

size_t SpillableStore::StagingFlushBytes() const noexcept {
  const size_t budget = EffectiveBudgetBytes();
  if (budget == 0) {
    return 256ULL << 10;
  }
  return std::max<size_t>(4096, std::min<size_t>(budget / 4, 256ULL << 10));
}

Status SpillableStore::FlushStagingChunk() {
  if (staging_chunk_.Empty()) {
    if (staging_reserved_bytes_ > 0 && grant_cache_.has_value()) {
      grant_cache_->Release(staging_reserved_bytes_);
      staging_reserved_bytes_ = 0;
    }
    return Status::kSuccess;
  }
  // Transfer the existing charge along with the staged rows. On I/O failure
  // both still belong to staging and an independent consumer cannot take it.
  RETURN_IF_FAIL(
      AppendReadyChunk(std::move(staging_chunk_), staging_reserved_bytes_));
  staging_chunk_.Reset();
  staging_bytes_ = 0;
  staging_reserved_bytes_ = 0;
  return Status::kSuccess;
}

Status SpillableStore::SpillChunk(const DataChunk& chunk) {
  if (writer_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillableStore missing SpillSegmentWriter");
  }
  const uint64_t before = writer_->BytesWritten();
  Status st = WriteDataChunk(writer_.get(), chunk, &scratch_codec_,
                             StagingFlushBytes());
  if (st != Status::kSuccess) {
    // Release scratch capacity on failed spill so transient frame allocation
    // does not leave residual uncharged or inflated reservation across retries.
    ReleaseCodecScratch();
    // Abort the segment so no half-built file leaks on disk. If nothing had
    // been written to the segment yet (empty transition followed by first-chunk
    // failure), revert spilled_ so the caller can cleanly retry (e.g. a failed
    // staging flush that still retains its staged rows and charge). Once prior
    // chunks were already written, retrying into the same segment would risk
    // corrupting it, so latch failure_status_ and release all pinned grant.
    writer_->Abort();
    writer_.reset();
    if (before == 0 && spilled_bytes_ == 0) {
      spilled_ = false;
      return st;
    }
    staging_chunk_.Reset();
    staging_bytes_ = 0;
    staging_reserved_bytes_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    mem_chunks_cap_reserved_bytes_ = 0;
    scratch_reserved_bytes_ = 0;
    failure_status_ = st;
    return st;
  }
  TrimCodecScratch();
  spilled_bytes_ += writer_->BytesWritten() - before;
  return Status::kSuccess;
}

void SpillableStore::ReleaseCodecScratch() noexcept {
  std::string().swap(scratch_codec_);
  if (grant_cache_.has_value() && scratch_reserved_bytes_ > 0) {
    grant_cache_->Release(scratch_reserved_bytes_);
  }
  scratch_reserved_bytes_ = 0;
}

void SpillableStore::SyncCodecScratchCharge() noexcept {
  if (!grant_cache_.has_value()) {
    return;
  }
  const size_t cap = scratch_codec_.capacity();
  if (cap > scratch_reserved_bytes_) {
    const size_t delta = cap - scratch_reserved_bytes_;
    if (grant_cache_->Reserve(delta)) {
      scratch_reserved_bytes_ += delta;
    } else {
      // Drop oversized scratch capacity when grant cannot back it.
      std::string().swap(scratch_codec_);
      if (scratch_reserved_bytes_ > 0) {
        grant_cache_->Release(scratch_reserved_bytes_);
        scratch_reserved_bytes_ = 0;
      }
    }
  } else if (scratch_reserved_bytes_ > cap) {
    grant_cache_->Release(scratch_reserved_bytes_ - cap);
    scratch_reserved_bytes_ = cap;
  }
}

void SpillableStore::TrimCodecScratch() {
  const size_t threshold =
      std::max<size_t>(64ULL << 10, StagingFlushBytes() * 4);
  if (scratch_codec_.capacity() > threshold) {
    ReleaseCodecScratch();
  } else {
    SyncCodecScratchCharge();
  }
}

Status SpillableStore::TransitionToSpill() {
  if (spilled_) {
    return Status::kSuccess;
  }
  if (options_.spill_store == nullptr) {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "SpillableStore exceeded memory budget with no SpillStore configured");
  }
  auto writer = std::make_unique<SpillSegmentWriter>(options_.spill_store,
                                                     EffectiveIoBufferBytes());
  // Every failure path below leaves mem_chunks_ intact and spilled_ false, so
  // the caller may retry. Abort the half-built segment explicitly on each of
  // them instead of relying on the local unique_ptr's destructor: the writer
  // drops the same segment either way, but making it explicit keeps the
  // cleanup contract true for every I/O boundary, not just Flush().
  Status opened = writer->EnsureOpen();
  if (opened != Status::kSuccess) {
    writer->Abort();
    return opened;
  }
  for (size_t i = 0; i < mem_chunks_.size(); ++i) {
    if ((i & 15U) == 0) {
      if (const Status cancel_st = Transaction::CheckThreadStatementTimeout();
          !cancel_st.ok()) {
        ReleaseCodecScratch();
        writer->Abort();
        return cancel_st;
      }
    }
    const Status st = WriteDataChunk(writer.get(), mem_chunks_[i],
                                     &scratch_codec_, StagingFlushBytes());
    if (st != Status::kSuccess) {
      ReleaseCodecScratch();
      writer->Abort();
      return st;
    }
    TrimCodecScratch();
  }
  Status flush = writer->Flush();
  if (flush != Status::kSuccess) {
    ReleaseCodecScratch();
    writer->Abort();
    return flush;
  }
  spilled_bytes_ += writer->BytesWritten();
  writer_ = std::move(writer);
  // Swap with an empty vector to release capacity without allocating.
  std::vector<DataChunk>().swap(mem_chunks_);
  if (grant_cache_.has_value()) {
    if (staging_reserved_bytes_ == 0 && scratch_reserved_bytes_ == 0) {
      grant_cache_->ReleaseAll();
    } else {
      grant_cache_->Release(mem_bytes_ + mem_chunks_cap_reserved_bytes_);
    }
  }
  mem_bytes_ = 0;
  mem_chunks_cap_reserved_bytes_ = 0;
  spilled_ = true;
  return Status::kSuccess;
}

Status SpillableStore::ForceSpill() {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (sealed_ || options_.spill_store == nullptr) {
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (!spilled_) {
    if (!mem_chunks_.empty() || !staging_chunk_.Empty()) {
      RETURN_IF_FAIL(TransitionToSpill());
    }
  }
  if (!staging_chunk_.Empty()) {
    RETURN_IF_FAIL(FlushStagingChunk());
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  return Status::kSuccess;
}

template <typename ChunkRef>
Status SpillableStore::AppendChunkImpl(ChunkRef&& chunk) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (sealed_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot append to sealed SpillableStore");
  }
  if (chunk.Empty()) {
    // A zero-row batch carries no rows: do not flush staging or trigger a
    // spill just because the pipeline produced an empty chunk after a filter.
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(FlushStagingChunk());

  return AppendReadyChunk(std::forward<ChunkRef>(chunk), 0);
}

template <typename ChunkRef>
Status SpillableStore::AppendReadyChunk(ChunkRef&& chunk, size_t reserved) {
  const size_t chunk_rows = chunk.Size();
  if (spilled_) {
    RETURN_IF_FAIL(SpillChunk(chunk));
    if (grant_cache_) {
      grant_cache_->Release(reserved);
    }
    total_rows_ += chunk_rows;
    return Status::kSuccess;
  }

  const size_t chunk_bytes = EstimateChunkMemoryBytes(chunk);
  const size_t budget = EffectiveBudgetBytes();
  const bool arbiter_spill = options_.grant != nullptr &&
                             options_.grant->SpillRequested() &&
                             options_.spill_store != nullptr;
  bool need_spill = options_.force_spill ||
                    ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
                    arbiter_spill;
  const size_t resident_limit =
      budget == 0 ? std::numeric_limits<size_t>::max() : budget;
  size_t vec_cap_delta = 0;
  if (mem_chunks_.size() + 1 > mem_chunks_.capacity()) {
    const size_t doubled =
        mem_chunks_.capacity() > 0 ? mem_chunks_.capacity() * 2 : size_t{1};
    const size_t next_cap = std::max(mem_chunks_.size() + 1, doubled);
    const size_t next_cap_bytes = next_cap * sizeof(DataChunk);
    if (next_cap_bytes > mem_chunks_cap_reserved_bytes_) {
      vec_cap_delta = next_cap_bytes - mem_chunks_cap_reserved_bytes_;
    }
  }
  if (!need_spill &&
      chunk_bytes > resident_limit - std::min(mem_bytes_, resident_limit)) {
    need_spill = true;
  }
  const size_t extra = chunk_bytes - std::min(reserved, chunk_bytes);
  size_t extra_reserved = 0;
  if (!need_spill && grant_cache_.has_value()) {
    const size_t total_need =
        extra > std::numeric_limits<size_t>::max() - vec_cap_delta
            ? std::numeric_limits<size_t>::max()
            : extra + vec_cap_delta;
    if (!grant_cache_->Reserve(total_need)) {
      need_spill = true;
    } else {
      extra_reserved = extra;
      mem_chunks_cap_reserved_bytes_ += vec_cap_delta;
    }
  }

  if (need_spill) {
    if (grant_cache_ && vec_cap_delta > 0 && extra_reserved > 0) {
      // TransitionToSpill releases mem_chunks_cap_reserved_bytes_, so reset
      // extra_reserved handling cleanly if TransitionToSpill fails.
    }
    Status transition = TransitionToSpill();
    if (transition != Status::kSuccess) {
      if (grant_cache_ && extra_reserved > 0) {
        grant_cache_->Release(extra_reserved);
      }
      return transition;
    }
    Status spilled = SpillChunk(chunk);
    if (spilled != Status::kSuccess) {
      if (grant_cache_) {
        if (failure_status_ != Status::kSuccess) {
          grant_cache_->Release(reserved + extra_reserved);
        } else if (extra_reserved > 0) {
          grant_cache_->Release(extra_reserved);
        }
      }
      return spilled;
    }
    if (grant_cache_) {
      grant_cache_->Release(reserved + extra_reserved);
      grant_cache_->FlushUnusedCache();
    }
    if (arbiter_spill) {
      (void)options_.grant->ReleaseUnusedGrantForReclaim();
    }
    total_rows_ += chunk_rows;
    return Status::kSuccess;
  }

  const Status push_st = RunAllocSafeWithRollback(
      [&]() -> Status {
        ReserveGeometric(mem_chunks_, 1);
        mem_chunks_.push_back(std::forward<ChunkRef>(chunk));
        return Status::kSuccess;
      },
      [&]() noexcept {
        if (grant_cache_) {
          if (extra_reserved > 0) {
            grant_cache_->Release(extra_reserved);
          }
          const size_t actual_cap = mem_chunks_.capacity() * sizeof(DataChunk);
          if (mem_chunks_cap_reserved_bytes_ > actual_cap) {
            grant_cache_->Release(mem_chunks_cap_reserved_bytes_ - actual_cap);
            mem_chunks_cap_reserved_bytes_ = actual_cap;
          }
        }
      },
      "spillable store chunk buffer allocation failed");
  if (!push_st.ok()) {
    return push_st;
  }
  if (grant_cache_) {
    const size_t actual_cap = mem_chunks_.capacity() * sizeof(DataChunk);
    if (mem_chunks_cap_reserved_bytes_ > actual_cap) {
      grant_cache_->Release(mem_chunks_cap_reserved_bytes_ - actual_cap);
      mem_chunks_cap_reserved_bytes_ = actual_cap;
    }
  }
  if (grant_cache_ && reserved > chunk_bytes) {
    grant_cache_->Release(reserved - chunk_bytes);
  }
  mem_bytes_ += chunk_bytes;
  peak_mem_bytes_ = std::max(peak_mem_bytes_, mem_bytes_);
  total_rows_ += chunk_rows;
  return Status::kSuccess;
}

Status SpillableStore::AppendChunk(const DataChunk& chunk) {
  return AppendChunkImpl(chunk);
}

Status SpillableStore::AppendChunk(DataChunk&& chunk) {
  return AppendChunkImpl(std::move(chunk));
}

Status SpillableStore::AppendRow(const Row& row, RowPosition pos) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  const Status st = RunAllocSafe(
      [&]() -> Status {
        if (sealed_) {
          return StatusError(StatusCode::kInvalidArgument,
                             "cannot append to sealed SpillableStore");
        }
        const size_t content_bytes = EstimateRowMemoryBytes(row);
        if (content_bytes >
            std::numeric_limits<size_t>::max() - sizeof(RowPosition)) {
          return StatusError(StatusCode::kTooBigData,
                             "row memory exceeds SpillableStore size range");
        }
        const size_t row_bytes = content_bytes + sizeof(RowPosition);
        if (row_bytes > std::numeric_limits<size_t>::max() - staging_bytes_) {
          RETURN_IF_FAIL(FlushStagingChunk());
        }
        size_t reserved_for_row = 0;
        if (grant_cache_.has_value()) {
          auto& grant_cache = grant_cache_.value();
          if (!grant_cache.Reserve(row_bytes)) {
            if (!staging_chunk_.Empty()) {
              RETURN_IF_FAIL(FlushStagingChunk());
            }
            if (!grant_cache.Reserve(row_bytes)) {
              if (!spilled_) {
                RETURN_IF_FAIL(TransitionToSpill());
              }
              // A row larger than the available grant must still be spillable.
              // Do not retain it uncharged in the staging buffer between calls.
              DataChunk single;
              single.Append(row, pos);
              RETURN_IF_FAIL(SpillChunk(single));
              ++total_rows_;
              return Status::kSuccess;
            }
          }
          reserved_for_row = row_bytes;
        }
        RETURN_IF_FAIL(RunAllocSafeWithRollback(
            [&]() -> Status {
              staging_chunk_.Append(row, pos);
              return Status::kSuccess;
            },
            [&]() noexcept {
              if (reserved_for_row > 0 && grant_cache_.has_value()) {
                grant_cache_->Release(reserved_for_row);
              }
            },
            "SpillableStore staging append out of memory"));
        staging_reserved_bytes_ += reserved_for_row;
        staging_bytes_ += row_bytes;
        const size_t budget = EffectiveBudgetBytes();
        const size_t staging_cap =
            budget > 0 ? std::max<size_t>(
                             4096, std::min<size_t>(budget / 4, 256ULL << 10))
                       : (256ULL << 10);
        if (staging_chunk_.Size() >= kDefaultVectorSize ||
            staging_bytes_ >= staging_cap ||
            (!spilled_ && budget > 0 &&
             staging_bytes_ >= budget - std::min(mem_bytes_, budget))) {
          RETURN_IF_FAIL(FlushStagingChunk());
        }
        return Status::kSuccess;
      },
      "SpillableStore AppendRow out of memory");
  if (st.GetCode() == StatusCode::kMemoryLimitExceeded) {
    failure_status_ = st;
  }
  return st;
}

Status SpillableStore::Seal() {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (sealed_) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(FlushStagingChunk());
  if (spilled_ && writer_ != nullptr) {
    ASSIGN_OR_RETURN(SpillSegmentId, id, writer_->Finish(true));
    segment_id_ = id;
    writer_.reset();
    ReleaseCodecScratch();
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  sealed_ = true;
  mem_cursor_idx_ = 0;
  active_read_chunk_.Reset();
  active_read_view_ = nullptr;
  active_read_row_ = 0;
  return Status::kSuccess;
}

Status SpillableStore::ResetCursor() {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (moved_consumed_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot rewind SpillableStore after NextChunkMove");
  }
  if (!sealed_) {
    RETURN_IF_FAIL(Seal());
  }
  mem_cursor_idx_ = 0;
  active_read_chunk_.Reset();
  active_read_view_ = nullptr;
  active_read_row_ = 0;
  reader_.reset();
  ReleaseCodecScratch();
  if (spilled_ && segment_id_ != kInvalidSpillSegmentId) {
    // The reader stores a raw SpillStore pointer. Check the liveness token
    // captured at construction before handing it that pointer, otherwise a
    // SpillStore destroyed ahead of this SpillableStore would be dereferenced.
    if (options_.spill_store == nullptr || spill_store_alive_.expired()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "SpillStore is no longer alive; cannot rewind SpillableStore");
    }
    auto next_reader = std::make_unique<SpillSegmentReader>(
        options_.spill_store, segment_id_, EffectiveIoBufferBytes());
    RETURN_IF_FAIL(next_reader->Open());
    reader_ = std::move(next_reader);
  }
  return Status::kSuccess;
}

StatusOr<bool> SpillableStore::NextChunk(DataChunk* chunk_out) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (chunk_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null chunk_out in SpillableStore::NextChunk");
  }
  return RunAllocSafe(
      [&]() -> StatusOr<bool> {
        if (!sealed_) {
          RETURN_IF_FAIL(ResetCursor());
        }
        if ((mem_cursor_idx_ & 15U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (!spilled_) {
          if (mem_cursor_idx_ >= mem_chunks_.size()) {
            chunk_out->Reset();
            return false;
          }
          // Copy, not move: ResetCursor() explicitly supports repeated
          // sequential scans over the in-memory chunks.
          *chunk_out = mem_chunks_[mem_cursor_idx_];
          ++mem_cursor_idx_;
          return true;
        }
        if (reader_ == nullptr) {
          RETURN_IF_FAIL(ResetCursor());
          if (reader_ == nullptr) {
            chunk_out->Reset();
            return false;
          }
        }
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        ASSIGN_OR_RETURN(
            bool, got,
            ReadDataChunk(reader_.get(), chunk_out, &scratch_codec_));
        TrimCodecScratch();
        return got;
      },
      "SpillableStore NextChunk out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> SpillableStore::NextChunkMove(DataChunk* chunk_out) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (chunk_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null chunk_out in SpillableStore::NextChunkMove");
  }
  return RunAllocSafe(
      [&]() -> StatusOr<bool> {
        if (!sealed_) {
          RETURN_IF_FAIL(Seal());
        }
        if (!spilled_) {
          if ((mem_cursor_idx_ & 15U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (mem_cursor_idx_ >= mem_chunks_.size()) {
            chunk_out->Reset();
            return false;
          }
          *chunk_out = std::move(mem_chunks_[mem_cursor_idx_]);
          mem_chunks_[mem_cursor_idx_] = DataChunk{};
          moved_consumed_ = true;
          ++mem_cursor_idx_;
          const size_t freed = EstimateChunkMemoryBytes(*chunk_out);
          const size_t drop = std::min(freed, mem_bytes_);
          mem_bytes_ -= drop;
          if (grant_cache_.has_value() && drop > 0) {
            grant_cache_->Release(drop);
          }
          if (mem_cursor_idx_ >= mem_chunks_.size()) {
            std::vector<DataChunk>().swap(mem_chunks_);
            if (grant_cache_.has_value() &&
                mem_chunks_cap_reserved_bytes_ > 0) {
              grant_cache_->Release(mem_chunks_cap_reserved_bytes_);
              grant_cache_->FlushUnusedCache();
            }
            mem_chunks_cap_reserved_bytes_ = 0;
          }
          return true;
        }
        return NextChunk(chunk_out);
      },
      "SpillableStore NextChunkMove out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> SpillableStore::NextChunkView(const DataChunk** chunk_out,
                                             DataChunk* spill_scratch) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (chunk_out == nullptr || spill_scratch == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null output in SpillableStore::NextChunkView");
  }
  if (!sealed_) {
    RETURN_IF_FAIL(ResetCursor());
  }
  if (!spilled_) {
    if ((mem_cursor_idx_ & 15U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    if (mem_cursor_idx_ >= mem_chunks_.size()) {
      *chunk_out = nullptr;
      return false;
    }
    *chunk_out = &mem_chunks_[mem_cursor_idx_];
    ++mem_cursor_idx_;
    return true;
  }
  ASSIGN_OR_RETURN(bool, got, NextChunk(spill_scratch));
  *chunk_out = got ? spill_scratch : nullptr;
  return got;
}

StatusOr<bool> SpillableStore::NextRow(Row* row_out, RowPosition* pos_out) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (row_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null row_out in SpillableStore::NextRow");
  }
  return RunAllocSafe(
      [&]() -> StatusOr<bool> {
        while (active_read_view_ == nullptr ||
               active_read_row_ >= active_read_view_->Size()) {
          ASSIGN_OR_RETURN(
              bool, has_chunk,
              NextChunkView(&active_read_view_, &active_read_chunk_));
          if (!has_chunk) {
            active_read_view_ = nullptr;
            return false;
          }
          active_read_row_ = 0;
        }
        if ((active_read_row_ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        *row_out = active_read_view_->RowAt(active_read_row_);
        if (pos_out != nullptr) {
          *pos_out = active_read_view_->PositionAt(active_read_row_);
        }
        ++active_read_row_;
        return true;
      },
      "SpillableStore NextRow out of memory", StatusCode::kTooBigData);
}

void SpillableStore::Reset() noexcept {
  reader_.reset();
  // Ownership of the spill segment lives in exactly one place: the in-flight
  // writer before Seal(), or segment_id_ afterwards (Seal() transfers the id
  // and resets writer_). Capture and clear the member id first so the release
  // below cannot target the same segment twice even if a Finish()-ed writer
  // is still around -- Abort() is a no-op once finished_ is set.
  const SpillSegmentId owned = segment_id_;
  segment_id_ = kInvalidSpillSegmentId;
  if (writer_ != nullptr) {
    writer_->Abort();
    writer_.reset();
  }
  SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                 owned);
  // clear() alone keeps the high-water capacity resident (and uncharged once
  // the grant is released below). Swap with an empty container so a later
  // reuse under a small budget starts from a genuinely small footprint.
  std::vector<DataChunk>().swap(mem_chunks_);
  staging_chunk_.Reset();
  active_read_chunk_.Reset();
  active_read_view_ = nullptr;
  staging_bytes_ = 0;
  staging_reserved_bytes_ = 0;
  mem_bytes_ = 0;
  mem_chunks_cap_reserved_bytes_ = 0;
  scratch_reserved_bytes_ = 0;
  peak_mem_bytes_ = 0;
  spilled_bytes_ = 0;
  total_rows_ = 0;
  mem_cursor_idx_ = 0;
  active_read_row_ = 0;
  spilled_ = false;
  sealed_ = false;
  moved_consumed_ = false;
  failure_status_ = Status::kSuccess;
  // Same high-water argument as mem_chunks_: a single oversized frame must not
  // leave scratch_codec_'s capacity pinned across Reset()/reuse cycles.
  std::string().swap(scratch_codec_);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
}

}  // namespace tinylamb
