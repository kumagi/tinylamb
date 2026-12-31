/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/spillable_store.hpp"

#include <algorithm>
#include <limits>
#include <utility>

#include "common/container_util.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

void ReleaseIfHeld(std::optional<QueryMemoryGrant::LocalBatchCache>* cache,
                   size_t bytes) noexcept {
  if (bytes > 0 && cache->has_value()) {
    (*cache)->Release(bytes);
  }
}

void SyncVecCapCharge(std::optional<QueryMemoryGrant::LocalBatchCache>* cache,
                      const std::vector<DataChunk>& chunks,
                      size_t* reserved) noexcept {
  if (!cache->has_value()) {
    return;
  }
  const size_t actual_cap = chunks.capacity() * sizeof(DataChunk);
  if (*reserved > actual_cap) {
    (*cache)->Release(*reserved - actual_cap);
    *reserved = actual_cap;
  }
}

}  // namespace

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

namespace {
bool TryGrowGrantForSpillableStore(const SpillableStore::Options& options,
                                   size_t budget, size_t mem_bytes,
                                   size_t incoming_bytes) noexcept {
  if (options.force_spill ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      options.grant == nullptr || options.grant->SpillRequested() ||
      !options.grant->AllowAutoGrow() || options.grant->Unlimited() ||
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() != 0) {
    return false;
  }
  // Only grow when the grant operator share is the binding limit.
  const size_t grant_op = options.grant->OperatorBudgetBytes();
  if (budget != grant_op || (options.memory_budget_bytes != 0 &&
                             options.memory_budget_bytes <= grant_op)) {
    return false;
  }
  const size_t avail = budget - std::min(mem_bytes, budget);
  const size_t deficit = incoming_bytes > avail ? (incoming_bytes - avail) : 0;
  if (deficit == 0) {
    return false;
  }
  auto sat_add = [](size_t a, size_t b) noexcept {
    return a > std::numeric_limits<size_t>::max() - b
               ? std::numeric_limits<size_t>::max()
               : a + b;
  };
  auto sat_mul = [](size_t a, size_t b) noexcept {
    return (b > 0 && a > std::numeric_limits<size_t>::max() / b)
               ? std::numeric_limits<size_t>::max()
               : a * b;
  };
  const size_t growing =
      std::max<size_t>(1, options.grant->GrowingConsumerCount());
  const size_t fixed = options.grant->FixedResidentBytes();
  const size_t needed_granted =
      sat_add(fixed, sat_mul(sat_add(budget, deficit), growing));
  const size_t cur_granted = options.grant->GrantedBytes();
  const size_t exact_delta = std::max(
      needed_granted > cur_granted ? (needed_granted - cur_granted) : size_t{0},
      deficit);
  const size_t chunk =
      std::max(exact_delta, std::min<size_t>(cur_granted, size_t{64} << 20));
  if (options.grant->TryGrow(chunk)) {
    return true;
  }
  return chunk > exact_delta && options.grant->TryGrow(exact_delta);
}
}  // namespace

size_t SpillableStore::EffectiveIoBufferBytes() const noexcept {
  const size_t budget = EffectiveBudgetBytes();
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
    ReleaseIfHeld(&grant_cache_, staging_reserved_bytes_);
    staging_reserved_bytes_ = 0;
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(
      AppendReadyChunk(std::move(staging_chunk_), staging_reserved_bytes_));
  staging_chunk_.Reset();
  staging_bytes_ = 0;
  staging_reserved_bytes_ = 0;
  return Status::kSuccess;
}

Status SpillableStore::FinishSpillWrite(uint64_t before, Status st) {
  if (st != Status::kSuccess) {
    ReleaseCodecScratch();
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

Status SpillableStore::SpillChunk(const DataChunk& chunk) {
  if (writer_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillableStore missing SpillSegmentWriter");
  }
  const uint64_t before = writer_->BytesWritten();
  const Status st = WriteDataChunk(writer_.get(), chunk, &scratch_codec_,
                                   StagingFlushBytes());
  return FinishSpillWrite(before, st);
}

Status SpillableStore::SpillTile(const TileView& tile) {
  if (writer_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillableStore missing SpillSegmentWriter");
  }
  const uint64_t before = writer_->BytesWritten();
  const Status st =
      WriteTile(writer_.get(), tile, &scratch_codec_, StagingFlushBytes());
  return FinishSpillWrite(before, st);
}

void SpillableStore::ReleaseCodecScratch() noexcept {
  std::string().swap(scratch_codec_);
  ReleaseIfHeld(&grant_cache_, scratch_reserved_bytes_);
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
      ReleaseCodecScratch();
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
  auto abort_writer = [&](Status st) {
    ReleaseCodecScratch();
    writer->Abort();
    return st;
  };
  if (Status st = writer->EnsureOpen(); !st.ok()) {
    writer->Abort();
    return st;
  }
  for (size_t i = 0; i < mem_chunks_.size(); ++i) {
    if ((i & 15U) == 0) {
      if (Status cancel = Transaction::CheckThreadStatementTimeout();
          !cancel.ok()) {
        return abort_writer(cancel);
      }
    }
    const Status st = WriteDataChunk(writer.get(), mem_chunks_[i],
                                     &scratch_codec_, StagingFlushBytes());
    if (!st.ok()) {
      return abort_writer(st);
    }
    TrimCodecScratch();
  }
  if (Status flush = writer->Flush(); !flush.ok()) {
    return abort_writer(flush);
  }
  spilled_bytes_ += writer->BytesWritten();
  writer_ = std::move(writer);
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
  if (!spilled_ && (!mem_chunks_.empty() || !staging_chunk_.Empty())) {
    RETURN_IF_FAIL(TransitionToSpill());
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
    ReleaseIfHeld(&grant_cache_, reserved);
    total_rows_ += chunk_rows;
    return Status::kSuccess;
  }

  const size_t chunk_bytes = EstimateChunkMemoryBytes(chunk);
  size_t budget = EffectiveBudgetBytes();
  const bool arbiter_spill = options_.grant != nullptr &&
                             options_.grant->SpillRequested() &&
                             options_.spill_store != nullptr;
  size_t resident_limit =
      budget == 0 ? std::numeric_limits<size_t>::max() : budget;
  bool need_spill =
      options_.force_spill ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() || arbiter_spill ||
      (chunk_bytes > resident_limit - std::min(mem_bytes_, resident_limit));
  if (need_spill && options_.spill_store != nullptr && !arbiter_spill &&
      TryGrowGrantForSpillableStore(options_, budget, mem_bytes_,
                                    chunk_bytes)) {
    budget = EffectiveBudgetBytes();
    resident_limit = budget == 0 ? std::numeric_limits<size_t>::max() : budget;
    need_spill =
        chunk_bytes > resident_limit - std::min(mem_bytes_, resident_limit);
  }

  size_t vec_cap_delta = 0;
  if (mem_chunks_.size() + 1 > mem_chunks_.capacity()) {
    const size_t doubled =
        mem_chunks_.capacity() > 0 ? mem_chunks_.capacity() * 2 : size_t{1};
    const size_t next_cap_bytes =
        std::max(mem_chunks_.size() + 1, doubled) * sizeof(DataChunk);
    if (next_cap_bytes > mem_chunks_cap_reserved_bytes_) {
      vec_cap_delta = next_cap_bytes - mem_chunks_cap_reserved_bytes_;
    }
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
    Status transition = TransitionToSpill();
    if (!transition.ok()) {
      ReleaseIfHeld(&grant_cache_, extra_reserved);
      return transition;
    }
    Status spilled = SpillChunk(chunk);
    if (!spilled.ok()) {
      ReleaseIfHeld(&grant_cache_, failure_status_ != Status::kSuccess
                                       ? (reserved + extra_reserved)
                                       : extra_reserved);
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

  Status push_st = RunAllocSafeWithRollback(
      [&]() -> Status {
        ReserveGeometric(mem_chunks_, 1);
        mem_chunks_.push_back(std::forward<ChunkRef>(chunk));
        return Status::kSuccess;
      },
      [&]() noexcept {
        ReleaseIfHeld(&grant_cache_, extra_reserved);
        SyncVecCapCharge(&grant_cache_, mem_chunks_,
                         &mem_chunks_cap_reserved_bytes_);
      },
      "spillable store chunk buffer allocation failed");
  if (!push_st.ok()) {
    return push_st;
  }
  SyncVecCapCharge(&grant_cache_, mem_chunks_, &mem_chunks_cap_reserved_bytes_);
  if (reserved > chunk_bytes) {
    ReleaseIfHeld(&grant_cache_, reserved - chunk_bytes);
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

Status SpillableStore::AppendTile(const TileView& tile) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (sealed_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot append to sealed SpillableStore");
  }
  if (tile.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(FlushStagingChunk());
  if (spilled_ && writer_ != nullptr) {
    const size_t tile_rows = tile.Size();
    RETURN_IF_FAIL(SpillTile(tile));
    total_rows_ += tile_rows;
    return Status::kSuccess;
  }
  if (options_.spill_store != nullptr) {
    const size_t tile_bytes = EstimateTileMemoryBytes(tile);
    size_t budget = EffectiveBudgetBytes();
    const bool arbiter_spill =
        options_.grant != nullptr && options_.grant->SpillRequested();
    size_t resident_limit =
        budget == 0 ? std::numeric_limits<size_t>::max() : budget;
    bool need_spill =
        options_.force_spill ||
        ProcessMemoryBudget::Global().AlwaysSpillEnabled() || arbiter_spill ||
        (tile_bytes > resident_limit - std::min(mem_bytes_, resident_limit));
    if (need_spill && !arbiter_spill &&
        TryGrowGrantForSpillableStore(options_, budget, mem_bytes_,
                                      tile_bytes)) {
      budget = EffectiveBudgetBytes();
      resident_limit =
          budget == 0 ? std::numeric_limits<size_t>::max() : budget;
      need_spill =
          tile_bytes > resident_limit - std::min(mem_bytes_, resident_limit);
    }
    if (need_spill) {
      RETURN_IF_FAIL(TransitionToSpill());
      const size_t tile_rows = tile.Size();
      RETURN_IF_FAIL(SpillTile(tile));
      if (grant_cache_.has_value()) {
        grant_cache_->FlushUnusedCache();
      }
      if (arbiter_spill) {
        (void)options_.grant->ReleaseUnusedGrantForReclaim();
      }
      total_rows_ += tile_rows;
      return Status::kSuccess;
    }
  }
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(tile, &chunk));
  return AppendReadyChunk(std::move(chunk), 0);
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
            [&]() noexcept { ReleaseIfHeld(&grant_cache_, reserved_for_row); },
            "SpillableStore staging append out of memory"));
        staging_reserved_bytes_ += reserved_for_row;
        staging_bytes_ += row_bytes;
        const size_t budget = EffectiveBudgetBytes();
        if (staging_chunk_.Size() >= kDefaultVectorSize ||
            staging_bytes_ >= StagingFlushBytes() ||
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
  return Status::kSuccess;
}

Status SpillableStore::ResetCursor() {
  if (draining_)
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot rewind a draining store");
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (!sealed_) {
    RETURN_IF_FAIL(Seal());
  }
  mem_cursor_idx_ = 0;
  reader_.reset();
  ReleaseCodecScratch();
  if (spilled_ && segment_id_ != kInvalidSpillSegmentId) {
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
  if (draining_)
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot read a draining store");
  return ReadNextChunk(chunk_out);
}

StatusOr<bool> SpillableStore::ReadNextChunk(DataChunk* chunk_out) {
  if (failure_status_ != Status::kSuccess || chunk_out == nullptr) {
    return failure_status_ != Status::kSuccess
               ? failure_status_
               : StatusError(StatusCode::kInvalidArgument,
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
          *chunk_out = mem_chunks_[mem_cursor_idx_++];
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
            ReadDataChunk(reader_.get(), chunk_out, &scratch_codec_,
                          ChunkDecodeOptions{.populate_zone_maps = false}));
        TrimCodecScratch();
        return got;
      },
      "SpillableStore NextChunk out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> SpillableStore::NextChunkView(const DataChunk** chunk_out,
                                             DataChunk* spill_scratch) {
  if (failure_status_ != Status::kSuccess) {
    return failure_status_;
  }
  if (draining_)
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot view a draining store");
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
    *chunk_out = &mem_chunks_[mem_cursor_idx_++];
    return true;
  }
  ASSIGN_OR_RETURN(bool, got, NextChunk(spill_scratch));
  *chunk_out = got ? spill_scratch : nullptr;
  return got;
}

StatusOr<bool> SpillableStore::NextTile(TileArena& arena, TileView* tile_out) {
  if (failure_status_ != Status::kSuccess) {
    if (tile_out != nullptr) tile_out->Reset();
    return failure_status_;
  }
  if (draining_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot read a draining store");
  }
  if (tile_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null tile_out in SpillableStore::NextTile");
  }
  if (!sealed_) {
    RETURN_IF_FAIL(ResetCursor());
  }
  if (spilled_) {
    if (reader_ == nullptr) {
      RETURN_IF_FAIL(ResetCursor());
      if (reader_ == nullptr) {
        tile_out->Reset();
        return false;
      }
    }
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const StatusOr<bool> got =
        ReadTile(reader_.get(), arena, tile_out, &scratch_codec_,
                 ChunkDecodeOptions{.populate_zone_maps = false});
    TrimCodecScratch();
    if (!got.HasValue()) {
      tile_out->Reset();
      failure_status_ = got.GetStatus();
      return got.GetStatus();
    }
    if (!got.Value()) {
      tile_out->Reset();
      return false;
    }
    return true;
  }
  const DataChunk* view = nullptr;
  DataChunk spill_scratch;
  ASSIGN_OR_RETURN(bool, got, NextChunkView(&view, &spill_scratch));
  if (!got || view == nullptr) {
    tile_out->Reset();
    return false;
  }
  TileFromChunkOptions opts;
  opts.copy_indirect_payloads = true;
  opts.preserve_positions = true;
  opts.preserve_zone_maps = true;
  opts.preserve_selection = false;
  const Status st = TileViewFromDataChunk(*view, arena, tile_out, opts);
  if (!st.ok()) {
    --mem_cursor_idx_;
    tile_out->Reset();
    return st;
  }
  return true;
}

Status SpillableStore::DrainBatch(DataChunk* out, size_t max_rows) {
  if (!out || !max_rows)
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid drain destination or capacity");
  if (!failure_status_.ok()) return failure_status_;
  out->Reset();
  if (Empty()) return Status::kSuccess;
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  return RunAllocSafe(
      [&]() -> Status {
        if (!draining_) {
          if (mem_cursor_idx_ || reader_)
            return StatusError(StatusCode::kInvalidArgument,
                               "cannot drain a partially read store");
          RETURN_IF_FAIL(ResetCursor());
          draining_ = true;
        }
        // Seal has flushed the append buffer. Reuse it for one decoded frame.
        if (spilled_ && staging_chunk_.Empty()) {
          ASSIGN_OR_RETURN(bool, got, ReadNextChunk(&staging_chunk_));
          if (!got)
            return StatusError(StatusCode::kCorrupt, "short spill stream");
        }
        if (!spilled_ && mem_cursor_idx_ >= mem_chunks_.size())
          return StatusError(StatusCode::kCorrupt, "short in-memory stream");
        auto& cur = spilled_ ? staging_chunk_ : mem_chunks_[mem_cursor_idx_];
        if (cur.Size() <= drain_offset_ ||
            cur.Size() - drain_offset_ > total_rows_)
          return StatusError(StatusCode::kCorrupt, "invalid drain frame size");
        const size_t n = std::min(max_rows, cur.Size() - drain_offset_);
        const bool last = drain_offset_ + n == cur.Size();
        const size_t charge =
            last && !spilled_
                ? std::min(mem_bytes_, EstimateChunkMemoryBytes(cur))
                : 0;
        if (last && drain_offset_ == 0 && !cur.HasSelection())
          std::swap(*out, cur);
        else
          out->AppendSlice(cur, drain_offset_, n);
        total_rows_ -= n;
        drain_offset_ += n;
        if (last) {
          cur = DataChunk{};
          drain_offset_ = 0;
          if (!spilled_) {
            ++mem_cursor_idx_;
            mem_bytes_ -= charge;
            ReleaseIfHeld(&grant_cache_, charge);
          }
        }
        if (Empty()) Reset();
        return Status::kSuccess;
      },
      "SpillableStore drain out of memory");
}

Status SpillableStore::DrainTile(TileArena& arena, TileView* out,
                                 size_t max_rows) {
  if (out == nullptr || max_rows == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid drain destination or capacity");
  }
  out->Reset();
  DataChunk chunk;
  RETURN_IF_FAIL(DrainBatch(&chunk, max_rows));
  if (chunk.Empty()) {
    return Status::kSuccess;
  }
  TileFromChunkOptions opts;
  opts.copy_indirect_payloads = true;
  opts.preserve_positions = true;
  opts.preserve_zone_maps = true;
  opts.preserve_selection = false;
  const Status st = TileViewFromDataChunk(chunk, arena, out, opts);
  if (!st.ok()) {
    out->Reset();
    // DrainBatch already consumed these rows; fail closed on subsequent reads.
    failure_status_ = st;
    return st;
  }
  return Status::kSuccess;
}

void SpillableStore::Reset() noexcept {
  draining_ = false;
  drain_offset_ = 0;
  reader_.reset();
  const SpillSegmentId owned = segment_id_;
  segment_id_ = kInvalidSpillSegmentId;
  if (writer_ != nullptr) {
    writer_->Abort();
    writer_.reset();
  }
  SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                 owned);
  std::vector<DataChunk>().swap(mem_chunks_);
  staging_chunk_.Reset();
  staging_bytes_ = 0;
  staging_reserved_bytes_ = 0;
  mem_bytes_ = 0;
  mem_chunks_cap_reserved_bytes_ = 0;
  scratch_reserved_bytes_ = 0;
  peak_mem_bytes_ = 0;
  spilled_bytes_ = 0;
  total_rows_ = 0;
  mem_cursor_idx_ = 0;
  spilled_ = false;
  sealed_ = false;
  failure_status_ = Status::kSuccess;
  std::string().swap(scratch_codec_);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
}

}  // namespace tinylamb
