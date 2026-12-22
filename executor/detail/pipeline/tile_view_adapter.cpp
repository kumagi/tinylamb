/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/tile_view_adapter.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

#include "executor/detail/pipeline/pipeline_ops.hpp"

namespace tinylamb {

namespace {

bool TileHasAnyZoneMap(const TileView& tile) noexcept {
  for (size_t c = 0; c < tile.ColumnCount(); ++c) {
    if (tile.ZoneMapAt(c) != nullptr) {
      return true;
    }
  }
  return false;
}

const Schema* MatchingSchemaOrNull(const TileView& tile,
                                   const Schema& schema) noexcept {
  return schema.ColumnCount() == tile.ColumnCount() ? &schema : nullptr;
}

}  // namespace

StatusOr<bool> PullExecutorIntoTile(const Executor& exec,
                                    PipelineContext* legacy_ctx,
                                    TileArena& arena, TileView* out,
                                    size_t max_rows, const char* null_err,
                                    ExecutorChunkScratch* scratch) {
  out->Reset();
  if (!exec) {
    return StatusError(StatusCode::kRuntimeError, null_err);
  }
  if (max_rows == 0) {
    return false;
  }
  DataChunk local_chunk;
  DataChunk& chunk = scratch != nullptr ? scratch->in : local_chunk;
  if (scratch == nullptr || !scratch->has_pending) {
    chunk.Reset();
    const auto t0 = legacy_ctx != nullptr
                        ? std::chrono::steady_clock::now()
                        : std::chrono::steady_clock::time_point{};
    const size_t n = exec->NextBatch(&chunk, max_rows);
    if (legacy_ctx != nullptr) {
      const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
      legacy_ctx->legacy_source_ns.fetch_add(
          static_cast<uint64_t>(std::max<int64_t>(1, dt)),
          std::memory_order_relaxed);
    }
    if (exec->GetStatus() != Status::kSuccess) {
      chunk.Reset();
      return exec->GetStatus();
    }
    if (n == 0) {
      chunk.Reset();
      return false;
    }
  }
  const Status st = TileViewFromDataChunk(chunk, arena, out);
  if (!st.ok()) {
    if (scratch != nullptr &&
        st.GetCode() == StatusCode::kMemoryLimitExceeded) {
      scratch->has_pending = true;
    } else {
      chunk.Reset();
      if (scratch != nullptr) scratch->has_pending = false;
    }
    out->Reset();
    return st;
  }
  chunk.Reset();
  if (scratch != nullptr) scratch->has_pending = false;
  return true;
}

StatusOr<std::span<const uint32_t>> EvalSelectionOnTile(
    Selection& selection, const TileView& input, const Schema& input_schema,
    ExecutorChunkScratch* scratch) {
  DataChunk local_in;
  DataChunk& in_chunk = scratch != nullptr ? scratch->in : local_in;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(
      input, &in_chunk, MatchingSchemaOrNull(input, input_schema),
      TileHasAnyZoneMap(input)));
  return selection.SelectRows(in_chunk);
}

Status EvalProjectionOnTile(Projection& projection, const TileView& input,
                            const Schema& input_schema, TileArena& arena,
                            TileView* output, ExecutorChunkScratch* scratch) {
  output->Reset();
  DataChunk local_in;
  DataChunk local_out;
  DataChunk& in_chunk = scratch != nullptr ? scratch->in : local_in;
  DataChunk& out_chunk = scratch != nullptr ? scratch->out : local_out;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(
      input, &in_chunk, MatchingSchemaOrNull(input, input_schema),
      /*populate_zone_maps=*/false));
  out_chunk.Reset();
  out_chunk.Reserve(in_chunk.Size());
  projection.ProjectChunk(in_chunk, &out_chunk);
  if (!projection.GetStatus().ok()) {
    in_chunk.Reset();
    out_chunk.Reset();
    return projection.GetStatus();
  }
  const Status st = TileViewFromDataChunk(out_chunk, arena, output);
  in_chunk.Reset();
  out_chunk.Reset();
  if (!st.ok()) {
    output->Reset();
    return st;
  }
  return Status::kSuccess;
}

StatusOr<TileColumnView> TileColumnFromColumnVector(
    ColumnVector&& cv, TileArena& arena, std::vector<BufferPin>* pins) {
  const size_t n = cv.Size();
  std::vector<ColumnVector> cols;
  cols.reserve(1);
  cols.push_back(std::move(cv));
  DataChunk tmp;
  tmp.AdoptColumns(std::move(cols), n, nullptr, /*populate_zone_maps=*/false);
  TileFromChunkOptions opts;
  opts.preserve_positions = false;
  opts.preserve_zone_maps = false;
  opts.preserve_selection = false;
  TileView tv;
  RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, &tv, opts));
  if (pins != nullptr) {
    for (const BufferPin& pin : tv.Pins()) {
      pins->push_back(pin);
    }
  }
  return tv.Col(0);
}

StatusOr<Executor> StageInputAsDataChunk(
    const PipelineContext::SubqueryExecuteFn& fn, TransactionContext& ctx,
    const SelectStatement& stmt, const DataChunkBatchMap& map,
    Schema* input_schema) {
  if (!map) {
    return Status::kInvalidArgument;
  }
  return fn.StageInput(
      ctx, stmt,
      [&map](TileView& tile, TileArena& arena) -> Status {
        DataChunk chunk;
        RETURN_IF_FAIL(
            MaterializeTileToDataChunk(tile, &chunk, nullptr,
                                       /*populate_zone_maps=*/false));
        RETURN_IF_FAIL(map(chunk));
        TileView converted;
        RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &converted));
        tile = std::move(converted);
        return Status::kSuccess;
      },
      input_schema);
}

// ============================================================================
// Temporary C3..C8 default bridges between TileView and legacy DataChunk
// virtuals (deleted in C9 once all Pipeline{Source,Operator,Sink} subclasses
// and callers are migrated to TileView).
// ============================================================================

StatusOr<bool> PipelineSource::NextTile(PipelineContext* ctx, TileArena& arena,
                                        TileView* out, size_t max_rows) {
  out->Reset();
  if (IsTileNative()) {
    return StatusError(StatusCode::kNotImplemented,
                       "tile-native PipelineSource missing NextTile override");
  }
  DataChunk chunk;
  ASSIGN_OR_RETURN(bool, got, NextBatch(ctx, &chunk, max_rows));
  if (!got) {
    return false;
  }
  const Status st = TileViewFromDataChunk(chunk, arena, out);
  if (!st.ok()) {
    out->Reset();
    return st;
  }
  return true;
}

StatusOr<bool> PipelineSource::NextBatch(PipelineContext* ctx, DataChunk* out,
                                         size_t max_rows) {
  out->Reset();
  if (!IsTileNative()) {
    return StatusError(StatusCode::kNotImplemented,
                       "PipelineSource missing NextBatch override");
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(bool, got, NextTile(ctx, tmp_arena, &tile, max_rows));
  if (!got) {
    return false;
  }
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

StatusOr<bool> PipelineSource::NextTileParallel(PipelineContext* ctx,
                                                size_t worker_id,
                                                TileArena& arena, TileView* out,
                                                size_t max_rows) {
  if (IsTileNative()) {
    return NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  DataChunk chunk;
  ASSIGN_OR_RETURN(bool, got,
                   NextBatchParallel(ctx, worker_id, &chunk, max_rows));
  if (!got) {
    return false;
  }
  const Status st = TileViewFromDataChunk(chunk, arena, out);
  if (!st.ok()) {
    out->Reset();
    return st;
  }
  return true;
}

StatusOr<bool> PipelineSource::NextBatchParallel(PipelineContext* ctx,
                                                 size_t worker_id,
                                                 DataChunk* out,
                                                 size_t max_rows) {
  if (!IsTileNative()) {
    return NextBatch(ctx, out, max_rows);
  }
  out->Reset();
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(
      bool, got, NextTileParallel(ctx, worker_id, tmp_arena, &tile, max_rows));
  if (!got) {
    return false;
  }
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

StatusOr<bool> PipelineSource::PullTile(PipelineContext* ctx,
                                        std::optional<size_t> worker,
                                        TileArena& arena, TileView* out,
                                        size_t limit,
                                        PipelineWeights* weights) {
  if (IsTileNative()) {
    return worker ? NextTileParallel(ctx, *worker, arena, out, limit)
                  : NextTile(ctx, arena, out, limit);
  }
  out->Reset();
  DataChunk chunk;
  ASSIGN_OR_RETURN(bool, got, PullBatch(ctx, worker, &chunk, limit, weights));
  if (!got) {
    return false;
  }
  const Status st = TileViewFromDataChunk(chunk, arena, out);
  if (!st.ok()) {
    out->Reset();
    return st;
  }
  return true;
}

StatusOr<bool> PipelineSource::PullBatch(PipelineContext* ctx,
                                         std::optional<size_t> worker,
                                         DataChunk* out, size_t limit,
                                         PipelineWeights* weights) {
  if (!IsTileNative()) {
    return worker ? NextBatchParallel(ctx, *worker, out, limit)
                  : NextBatch(ctx, out, limit);
  }
  out->Reset();
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(bool, got,
                   PullTile(ctx, worker, tmp_arena, &tile, limit, weights));
  if (!got) {
    return false;
  }
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

Status PipelineOperator::ProcessTile(PipelineContext* ctx,
                                     const TileView& input, TileArena& arena,
                                     TileView* output, bool* exhausted) {
  output->Reset();
  if (IsTileNative()) {
    return StatusError(
        StatusCode::kNotImplemented,
        "tile-native PipelineOperator missing ProcessTile override");
  }
  DataChunk in_chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(input, &in_chunk, nullptr,
                                            TileHasAnyZoneMap(input)));
  DataChunk out_chunk;
  RETURN_IF_FAIL(Process(ctx, in_chunk, &out_chunk, exhausted));
  const Status st = TileViewFromDataChunk(out_chunk, arena, output);
  if (!st.ok()) {
    output->Reset();
  }
  return st;
}

Status PipelineOperator::ProcessTilePassThrough(
    PipelineContext* ctx, const TileView& input, TileArena& arena,
    TileView* output, bool* exhausted, bool* passed_through) {
  *passed_through = false;
  if (IsTileNative()) {
    return ProcessTile(ctx, input, arena, output, exhausted);
  }
  output->Reset();
  DataChunk in_chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(input, &in_chunk, nullptr,
                                            TileHasAnyZoneMap(input)));
  DataChunk out_chunk;
  RETURN_IF_FAIL(
      ProcessPassThrough(ctx, in_chunk, &out_chunk, exhausted, passed_through));
  if (*passed_through) {
    return Status::kSuccess;
  }
  const Status st = TileViewFromDataChunk(out_chunk, arena, output);
  if (!st.ok()) {
    output->Reset();
  }
  return st;
}

Status PipelineOperator::ProcessTileOwned(PipelineContext* ctx, TileView* input,
                                          TileArena& arena, TileView* output,
                                          bool* exhausted, bool* passed) {
  if (IsTileNative()) {
    return ProcessTilePassThrough(ctx, *input, arena, output, exhausted,
                                  passed);
  }
  *passed = false;
  output->Reset();
  DataChunk in_chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(*input, &in_chunk, nullptr,
                                            TileHasAnyZoneMap(*input)));
  DataChunk out_chunk;
  RETURN_IF_FAIL(ProcessOwned(ctx, &in_chunk, &out_chunk, exhausted, passed));
  if (*passed) {
    return Status::kSuccess;
  }
  const Status st = TileViewFromDataChunk(out_chunk, arena, output);
  if (!st.ok()) {
    output->Reset();
  }
  return st;
}

Status PipelineOperator::ProcessTileInPlaceSelection(PipelineContext* ctx,
                                                     TileArena& arena,
                                                     TileView* tile,
                                                     bool* exhausted,
                                                     bool* handled) {
  *handled = false;
  if (IsTileNative()) {
    return Status::kSuccess;
  }
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(*tile, &chunk, nullptr,
                                            TileHasAnyZoneMap(*tile)));
  RETURN_IF_FAIL(ProcessInPlaceSelection(ctx, &chunk, exhausted, handled));
  if (!*handled) {
    return Status::kSuccess;
  }
  TileView updated;
  RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &updated));
  *tile = std::move(updated);
  return Status::kSuccess;
}

Status PipelineOperator::Process(PipelineContext* ctx, const DataChunk& input,
                                 DataChunk* output, bool* exhausted) {
  output->Reset();
  if (!IsTileNative()) {
    return StatusError(StatusCode::kNotImplemented,
                       "PipelineOperator missing Process override");
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tmp_arena, &in_tile));
  TileView out_tile;
  RETURN_IF_FAIL(ProcessTile(ctx, in_tile, tmp_arena, &out_tile, exhausted));
  return MaterializeTileToDataChunk(out_tile, output, nullptr,
                                    TileHasAnyZoneMap(out_tile));
}

Status PipelineOperator::ProcessPassThrough(PipelineContext* ctx,
                                            const DataChunk& input,
                                            DataChunk* output, bool* exhausted,
                                            bool* passed_through) {
  *passed_through = false;
  if (!IsTileNative()) {
    return Process(ctx, input, output, exhausted);
  }
  output->Reset();
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tmp_arena, &in_tile));
  TileView out_tile;
  RETURN_IF_FAIL(ProcessTilePassThrough(ctx, in_tile, tmp_arena, &out_tile,
                                        exhausted, passed_through));
  if (*passed_through) {
    return Status::kSuccess;
  }
  return MaterializeTileToDataChunk(out_tile, output, nullptr,
                                    TileHasAnyZoneMap(out_tile));
}

Status PipelineOperator::ProcessOwned(PipelineContext* ctx, DataChunk* input,
                                      DataChunk* output, bool* exhausted,
                                      bool* passed) {
  return ProcessPassThrough(ctx, *input, output, exhausted, passed);
}

Status PipelineOperator::ProcessInPlaceSelection(PipelineContext* ctx,
                                                 DataChunk* chunk,
                                                 bool* exhausted,
                                                 bool* handled) {
  *handled = false;
  if (!IsTileNative()) {
    return Status::kSuccess;
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(*chunk, tmp_arena, &tile));
  RETURN_IF_FAIL(
      ProcessTileInPlaceSelection(ctx, tmp_arena, &tile, exhausted, handled));
  if (!*handled) {
    return Status::kSuccess;
  }
  return MaterializeTileToDataChunk(tile, chunk, nullptr,
                                    TileHasAnyZoneMap(tile));
}

Status PipelineSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                 const TileView& input) {
  if (IsTileNative()) {
    return StatusError(StatusCode::kNotImplemented,
                       "tile-native PipelineSink missing ConsumeTile override");
  }
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(input, &chunk, nullptr,
                                            TileHasAnyZoneMap(input)));
  return Consume(ctx, worker_id, chunk);
}

Status PipelineSink::Consume(PipelineContext* ctx, size_t worker_id,
                             const DataChunk& input) {
  if (!IsTileNative()) {
    return StatusError(StatusCode::kNotImplemented,
                       "PipelineSink missing Consume override");
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tmp_arena, &tile));
  return ConsumeTile(ctx, worker_id, tile);
}

StatusOr<bool> PipelineSink::TryConsumeWeightedTile(
    PipelineContext* ctx, size_t worker_id, const TileView& input,
    std::span<const uint32_t> weights) {
  if (IsTileNative()) {
    return false;
  }
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(input, &chunk, nullptr,
                                            TileHasAnyZoneMap(input)));
  return TryConsumeWeighted(ctx, worker_id, chunk, weights);
}

StatusOr<bool> PipelineSink::TryConsumeWeighted(
    PipelineContext* ctx, size_t worker_id, const DataChunk& input,
    std::span<const uint32_t> weights) {
  if (!IsTileNative()) {
    return false;
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tmp_arena, &tile));
  return TryConsumeWeightedTile(ctx, worker_id, tile, weights);
}

Status ApplyOperatorChain(
    PipelineContext* ctx,
    std::span<const std::shared_ptr<PipelineOperator>> ops, DataChunk* chunk,
    DataChunk* scratch, bool* exhausted, bool materialize_selection,
    std::optional<JitBatchKernel>* cached_kernel) {
  if (ops.empty() && (!materialize_selection || !chunk->HasSelection())) {
    return Status::kSuccess;
  }
  // Preserve in-place ColumnVector donation and lazy selection/dict encoding
  // for unmigrated DataChunk operator chains until C5/C9 migrates them and
  // removes this wrapper.
  const bool all_legacy = std::ranges::none_of(
      ops, [](const auto& op) { return op->IsTileNative(); });
  bool has_fusable = false;
  for (size_t i = 1; all_legacy && i < ops.size(); ++i) {
    const auto* f = dynamic_cast<const FilterOp*>(ops[i - 1].get());
    const auto* p = dynamic_cast<const ProjectOp*>(ops[i].get());
    if (f != nullptr && p != nullptr && p->CanFuseFilter(*f)) {
      has_fusable = true;
      break;
    }
  }
  if (all_legacy && !has_fusable && cached_kernel == nullptr &&
      scratch != nullptr) {
    for (const auto& op : ops) {
      if (chunk->Empty()) break;
      if (op->IsPassThrough()) continue;
      if (op->SupportsSelectionInput()) {
        bool handled = false;
        RETURN_IF_FAIL(
            op->ProcessInPlaceSelection(ctx, chunk, exhausted, &handled));
        if (handled) {
          if (*exhausted) break;
          continue;
        }
      }
      if (chunk->HasSelection()) chunk->MaterializeSelection(scratch);
      bool passed = false;
      scratch->Reset();
      RETURN_IF_FAIL(op->ProcessOwned(ctx, chunk, scratch, exhausted, &passed));
      if (!passed) {
        std::swap(*chunk, *scratch);
        scratch->Reset();
      }
      if (*exhausted) break;
    }
    if (chunk->Empty()) {
      if (chunk->HasSelection()) chunk->Reset();
    } else if (materialize_selection && chunk->HasSelection()) {
      chunk->MaterializeSelection(scratch);
    }
    return Status::kSuccess;
  }
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  TileView scratch_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(*chunk, tmp_arena, &tile));
  RETURN_IF_FAIL(ApplyOperatorChainTile(ctx, ops, tmp_arena, &tile,
                                        &scratch_tile, exhausted,
                                        materialize_selection, cached_kernel));
  return MaterializeTileToDataChunk(tile, chunk, nullptr,
                                    TileHasAnyZoneMap(tile));
}

PipelineExecutor::PipelineExecutor(
    TransactionContext* txn, PipelineGraph graph,
    std::optional<QueryMemoryGrant> pre_acquired_grant)
    : runner_(txn, std::move(graph), std::move(pre_acquired_grant)) {}

PipelineExecutor::PipelineExecutor(TransactionContext* txn,
                                   std::shared_ptr<const PipelineGraph> body,
                                   std::shared_ptr<const PipelineFrame> frame)
    : runner_(txn, std::move(body), std::move(frame)) {}

PipelineExecutor::~PipelineExecutor() = default;

size_t PipelineExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0 || GetStatus() != Status::kSuccess) {
    return 0;
  }
  TileView tile;
  const size_t n = runner_.PullTile(&tile, max_rows, /*release_grant=*/false);
  if (!runner_.GetStatus().ok()) {
    tile.Reset();
    runner_.ReleaseGrantIfExhausted();
    destination->Reset();
    FailWith(runner_.GetStatus());
    return 0;
  }
  if (n == 0) {
    tile.Reset();
    runner_.ReleaseGrantIfExhausted();
    return 0;
  }
  const Status mat_st = MaterializeTileToDataChunk(
      tile, destination, MatchingSchemaOrNull(tile, runner_.OutputSchema()),
      /*populate_zone_maps=*/false);
  tile.Reset();
  runner_.ReleaseGrantIfExhausted();
  if (!mat_st.ok()) {
    destination->Reset();
    if (runner_.ctx_ && !runner_.grant_released_) {
      runner_.completed_metrics_ = runner_.ctx_->Snapshot();
    }
    runner_.ReleaseExecutionState(/*release_grant=*/true,
                                  /*release_root_arena=*/true);
    FailWith(mat_st);
    return 0;
  }
  return destination->Size();
}

}  // namespace tinylamb
