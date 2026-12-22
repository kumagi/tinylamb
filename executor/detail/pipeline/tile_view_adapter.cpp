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
  const Status st = TileViewFromDataChunk(chunk, arena, out);
  chunk.Reset();
  if (!st.ok()) {
    out->Reset();
    return st;
  }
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

StatusOr<Executor> StageInputAsDataChunk(
    const PipelineContext::SubqueryExecuteFn& fn, TransactionContext& ctx,
    const SelectStatement& stmt, const DataChunkBatchMap& map,
    Schema* input_schema) {
  return fn.StageInput(ctx, stmt, map, input_schema);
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
  if (GetStatus() != Status::kSuccess) {
    destination->Reset();
    return 0;
  }
  const size_t n = runner_.NextBatch(destination, max_rows);
  if (!runner_.GetStatus().ok()) {
    destination->Reset();
    FailWith(runner_.GetStatus());
    return 0;
  }
  return n;
}

}  // namespace tinylamb
