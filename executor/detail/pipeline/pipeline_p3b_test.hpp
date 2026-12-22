/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once
#include <cmath>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/executor_base.hpp"
#include "expression/data_chunk.hpp"
#include "expression/tile_view.hpp"
#include "expression/window_function_expression.hpp"

namespace tinylamb::pipeline_p3b_test {

class TestKnobsGuard {
 public:
  TestKnobsGuard() = default;
  explicit TestKnobsGuard(size_t op_budget_bytes, bool always_spill = false,
                          size_t temp_limit_bytes = 0) {
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(op_budget_bytes);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    ProcessMemoryBudget::Global().SetTestTempLimitBytes(temp_limit_bytes);
  }
  TestKnobsGuard(const TestKnobsGuard&) = delete;
  TestKnobsGuard& operator=(const TestKnobsGuard&) = delete;
  TestKnobsGuard(TestKnobsGuard&&) = delete;
  TestKnobsGuard& operator=(TestKnobsGuard&&) = delete;
  ~TestKnobsGuard() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
};

inline std::vector<Row> DrainExecutor(ExecutorBase* exec) {
  std::vector<Row> out;
  DataChunk chunk;
  while (exec->NextBatch(&chunk, kDefaultVectorSize) > 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.push_back(chunk.RowAt(i));
    }
    chunk.Reset();
  }
  return out;
}

inline std::vector<Row> ExecuteSink(
    Schema out_schema, std::vector<Row> input_rows,
    std::shared_ptr<PipelineSink> sink, Status* status_out,
    PipelineExecutionMetrics* metrics_out = nullptr,
    TransactionContext* txn = nullptr) {
  auto binding = std::make_shared<DeferredPipelineSource>("SinkOut");
  PipelineGraph g;
  g.output_schema = std::move(out_schema);
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Stage0",
      .source = std::make_shared<RowVectorSource>(std::move(input_rows)),
      .operators = {},
      .sink = std::move(sink),
      .output_binding = binding,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Root",
      .source = binding,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(txn, std::move(g));
  std::vector<Row> out = DrainExecutor(&exec);
  if (status_out != nullptr) {
    *status_out = exec.GetStatus();
  }
  if (metrics_out != nullptr) {
    *metrics_out = exec.Metrics();
  }
  return out;
}

inline bool RowsApproxEqual(const Row& a, const Row& b) {
  if (a.Count() != b.Count()) {
    return false;
  }
  for (size_t i = 0; i < a.Count(); ++i) {
    if (a[i].IsNull() && b[i].IsNull()) {
      continue;
    }
    if (a[i].IsNull() || b[i].IsNull()) {
      return false;
    }
    if (a[i].type == ValueType::kDouble && b[i].type == ValueType::kDouble) {
      if (std::abs(a[i].AsDouble() - b[i].AsDouble()) > 1e-9) {
        return false;
      }
      continue;
    }
    if (!(a[i] == b[i])) {
      return false;
    }
  }
  return true;
}

inline Expression MakeWindowCall(
    std::string fn, std::vector<Expression> args,
    std::vector<WindowOrderTerm> order_by,
    WindowFrameUnit unit = WindowFrameUnit::kDefault,
    WindowFrameBound start = {.type = WindowFrameBoundType::kUnboundedPreceding,
                              .offset = nullptr},
    WindowFrameBound end = {.type = WindowFrameBoundType::kCurrentRow,
                            .offset = nullptr},
    bool has_frame = false) {
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = std::move(fn);
  call->args = std::move(args);
  call->order_by = std::move(order_by);
  call->frame_unit = unit;
  call->frame_start = std::move(start);
  call->frame_end = std::move(end);
  call->has_frame = has_frame;
  return call;
}

}  // namespace tinylamb::pipeline_p3b_test

namespace tinylamb::pipeline_tile_test {

inline bool TileHasAnyZoneMap(const TileView& tile) noexcept {
  for (size_t c = 0; c < tile.ColumnCount(); ++c) {
    if (tile.ZoneMapAt(c) != nullptr) return true;
  }
  return false;
}

inline StatusOr<bool> TestNextChunk(PipelineSource& src, PipelineContext* ctx,
                                    DataChunk* out,
                                    size_t max_rows = kDefaultVectorSize) {
  out->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(bool, got, src.NextTile(ctx, arena, &tile, max_rows));
  if (!got) return false;
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

inline StatusOr<bool> TestNextChunkParallel(
    PipelineSource& src, PipelineContext* ctx, size_t worker_id, DataChunk* out,
    size_t max_rows = kDefaultVectorSize) {
  out->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(
      bool, got, src.NextTileParallel(ctx, worker_id, arena, &tile, max_rows));
  if (!got) return false;
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

inline StatusOr<bool> TestPullChunk(PipelineSource& src, PipelineContext* ctx,
                                    std::optional<size_t> worker,
                                    DataChunk* out, size_t limit,
                                    PipelineWeights* weights) {
  out->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(bool, got,
                   src.PullTile(ctx, worker, arena, &tile, limit, weights));
  if (!got) return false;
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

inline Status TestConsumeChunk(PipelineSink& sink, PipelineContext* ctx,
                               size_t worker_id, const DataChunk& input) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &tile));
  return sink.ConsumeTile(ctx, worker_id, tile);
}

inline StatusOr<bool> TestTryConsumeWeightedChunk(
    PipelineSink& sink, PipelineContext* ctx, size_t worker_id,
    const DataChunk& input, std::span<const uint32_t> weights) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &tile));
  return sink.TryConsumeWeightedTile(ctx, worker_id, tile, weights);
}

inline Status TestProcessChunk(PipelineOperator& op, PipelineContext* ctx,
                               const DataChunk& input, DataChunk* output,
                               bool* exhausted) {
  output->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  TileView out_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &in_tile));
  RETURN_IF_FAIL(op.ProcessTile(ctx, in_tile, arena, &out_tile, exhausted));
  return MaterializeTileToDataChunk(out_tile, output, nullptr,
                                    TileHasAnyZoneMap(out_tile));
}

inline Status TestProcessPassThroughChunk(PipelineOperator& op,
                                          PipelineContext* ctx,
                                          const DataChunk& input,
                                          DataChunk* output, bool* exhausted,
                                          bool* passed_through) {
  output->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  TileView out_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &in_tile));
  RETURN_IF_FAIL(op.ProcessTilePassThrough(ctx, in_tile, arena, &out_tile,
                                           exhausted, passed_through));
  if (*passed_through) return Status::kSuccess;
  return MaterializeTileToDataChunk(out_tile, output, nullptr,
                                    TileHasAnyZoneMap(out_tile));
}

inline Status TestProcessOwnedChunk(PipelineOperator& op, PipelineContext* ctx,
                                    DataChunk* input, DataChunk* output,
                                    bool* exhausted, bool* passed) {
  output->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  TileView out_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(*input, arena, &in_tile));
  RETURN_IF_FAIL(
      op.ProcessTileOwned(ctx, &in_tile, arena, &out_tile, exhausted, passed));
  if (*passed) return Status::kSuccess;
  return MaterializeTileToDataChunk(out_tile, output, nullptr,
                                    TileHasAnyZoneMap(out_tile));
}

inline Status TestApplyOperatorChain(
    PipelineContext* ctx,
    std::span<const std::shared_ptr<PipelineOperator>> ops, DataChunk* chunk,
    DataChunk* /*scratch*/, bool* exhausted, bool materialize_selection = true,
    std::optional<JitBatchKernel>* cached_kernel = nullptr) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  TileView scratch_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(*chunk, arena, &tile));
  RETURN_IF_FAIL(ApplyOperatorChainTile(ctx, ops, arena, &tile, &scratch_tile,
                                        exhausted, materialize_selection,
                                        cached_kernel));
  return MaterializeTileToDataChunk(tile, chunk, nullptr,
                                    TileHasAnyZoneMap(tile));
}

inline StatusOr<bool> TestPullStreamChunk(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, DataChunk* out,
    size_t max_rows, bool* stream_eof,
    std::optional<size_t> parallel_worker_id = std::nullopt) {
  out->Reset();
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSIGN_OR_RETURN(bool, got,
                   PullStreamTile(ctx, src, ops, arena, &tile, max_rows,
                                  stream_eof, parallel_worker_id));
  if (!got) return false;
  RETURN_IF_FAIL(
      MaterializeTileToDataChunk(tile, out, nullptr, TileHasAnyZoneMap(tile)));
  return true;
}

inline std::vector<TileView> MakeTestTiles(
    const std::vector<DataChunk>& chunks) {
  std::vector<TileView> tiles;
  tiles.reserve(chunks.size());
  for (const DataChunk& c : chunks) {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    CHECK(TileViewFromDataChunk(c, arena, &tile).ok());
    auto pin = arena.FreezeToPin();
    CHECK(pin.HasValue());
    if (pin.Value()) tile.AddPin(pin.MoveValue());
    tiles.push_back(std::move(tile));
  }
  return tiles;
}

inline std::shared_ptr<TileVectorSource> MakeTestTileSource(
    const std::vector<DataChunk>& chunks, std::string label = "TileVector",
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache =
        std::nullopt) {
  return std::make_shared<TileVectorSource>(MakeTestTiles(chunks),
                                            std::move(label), std::move(guard),
                                            std::move(grant_cache));
}

struct TestTileBindPool {
  TileArena arena{nullptr, TileArenaBilling::kExternallyAccounted};
  std::vector<TileView> tiles;
  bool Bind(const DataChunk& input, const LambProjectionStage::Item& stage,
            std::vector<LambScalar::Input>& views,
            std::vector<LambScalar::DecimalInput>* decimals = nullptr) {
    TileView tile;
    if (!TileViewFromDataChunk(input, arena, &tile).ok()) return false;
    tiles.push_back(std::move(tile));
    return BindStageInputs(tiles.back(), stage, views, decimals);
  }
};

inline StatusOr<bool> TestSelectStageRows(
    PipelineContext* ctx, const DataChunk& input, const Schema& schema,
    const LambProjectionStage::Bound& filter, LambSelectionKernel& binding,
    size_t threshold, std::vector<uint32_t>& rows, bool require_names = true,
    const StageProgram* stage_program = nullptr) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &tile));
  if (require_names && !input.HasNamedLayout(schema)) {
    return SelectStageRows(ctx, tile, schema, filter, binding, SIZE_MAX, rows,
                           stage_program);
  }
  return SelectStageRows(ctx, tile, schema, filter, binding, threshold, rows,
                         stage_program);
}

inline Status TestInterpretNumericRoots(
    const DataChunk& input, const LambProjectionStage::Bound& dag,
    std::span<const LambScalar::Output> results,
    LambStageArena* arena = nullptr) {
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tile_arena, &tile));
  return InterpretNumericRoots(tile, dag, results, arena);
}

inline StatusOr<ColumnVector> TestEvalBound(
    const LambProjectionStage::Bound& bound, const DataChunk& input,
    const Schema& schema, bool* attempted, bool require_names = true,
    const JitInt64Kernels* override_kernel = nullptr,
    JitCompileSink jit_sink = {}) {
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, tile_arena, &tile));
  if (require_names && !input.HasNamedLayout(schema)) {
    LambProjectionStage::Bound interp{bound.stage, bound.literals,
                                      std::nullopt};
    return interp.Evaluate(tile, schema, attempted, nullptr, {});
  }
  return bound.Evaluate(tile, schema, attempted, override_kernel, jit_sink);
}

}  // namespace tinylamb::pipeline_tile_test
