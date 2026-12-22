/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/tile_view_adapter.hpp"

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
