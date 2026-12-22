/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_TILE_VIEW_ADAPTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_TILE_VIEW_ADAPTER_HPP

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <vector>

#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "expression/data_chunk.hpp"
#include "expression/tile_view.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class FilterOp;
class ProjectOp;
class Projection;
class Selection;

// Reusable DataChunk scratch held behind a forward-declared pointer by
// pipeline sources/operators so no other file in executor/detail/pipeline/
// references DataChunk (Q10=B boundary adapter 1/2).
struct ExecutorChunkScratch {
  DataChunk in;
  DataChunk out;
  // Set when PullExecutorIntoTile pulled `in` from `exec` but
  // TileViewFromDataChunk failed (e.g. kMemoryLimitExceeded on a grant-billed
  // caller arena), so a retry replays `in` without dropping rows.
  bool has_pending{false};

  void Reset() noexcept {
    in = DataChunk{};
    out = DataChunk{};
    has_pending = false;
  }
};

// Ingress boundary: pulls one batch from a streaming or legacy ExecutorBase
// into `scratch->in` (or a stack DataChunk when `scratch == nullptr`) and
// converts it into an L22-compliant `TileView` backed by `arena`. When
// `legacy_ctx != nullptr`, records pull wall-clock time in `legacy_source_ns`.
[[nodiscard]] StatusOr<bool> PullExecutorIntoTile(
    const Executor& exec, PipelineContext* legacy_ctx, TileArena& arena,
    TileView* out, size_t max_rows, const char* null_err,
    ExecutorChunkScratch* scratch = nullptr);

// Temporary unmatched-expression fallback bridges (until Phase 3 3-J removes
// BytecodeProgram). Returned selection indices are logical positions in
// `[0, input.Size())`, owned by `selection` until its next call.
[[nodiscard]] StatusOr<std::span<const uint32_t>> EvalSelectionOnTile(
    Selection& selection, const TileView& input, const Schema& input_schema,
    ExecutorChunkScratch* scratch = nullptr);

[[nodiscard]] Status EvalProjectionOnTile(
    Projection& projection, const TileView& input, const Schema& input_schema,
    TileArena& arena, TileView* output,
    ExecutorChunkScratch* scratch = nullptr);

// Temporary ColumnVector -> TileColumnView adapter for Bound::Evaluate and
// Bytecode::Evaluate outputs (until Phase 3 3-J retires BytecodeProgram).
// Appends any backing BufferPins (e.g. kDict8 string tables) to `pins`.
[[nodiscard]] StatusOr<TileColumnView> TileColumnFromColumnVector(
    ColumnVector&& cv, TileArena& arena, std::vector<BufferPin>* pins);

// DML staging boundary adapter for callers that inspect or transform staged
// batches as DataChunks (e.g. query/sql_engine_statements.cpp).
using DataChunkBatchMap = std::function<Status(DataChunk&)>;
[[nodiscard]] StatusOr<Executor> StageInputAsDataChunk(
    const PipelineContext::SubqueryExecuteFn& fn, TransactionContext& ctx,
    const SelectStatement& stmt, const DataChunkBatchMap& map,
    Schema* input_schema = nullptr);

// Egress boundary: wraps the TileView-native `PipelineRunner` as an
// `ExecutorBase` for `SqlEngine`, `PostgresServer`, and DML staging.
class PipelineExecutor final : public ExecutorBase {
 public:
  PipelineExecutor(
      TransactionContext* txn, PipelineGraph graph,
      std::optional<QueryMemoryGrant> pre_acquired_grant = std::nullopt);
  PipelineExecutor(TransactionContext* txn,
                   std::shared_ptr<const PipelineGraph> body,
                   std::shared_ptr<const PipelineFrame> frame);
  ~PipelineExecutor() override;

  static void SetThreadRuntimeProfiling(bool enabled) noexcept {
    PipelineRunner::SetThreadRuntimeProfiling(enabled);
  }
  static bool ThreadRuntimeProfiling() noexcept {
    return PipelineRunner::ThreadRuntimeProfiling();
  }

  PipelineExecutor(const PipelineExecutor&) = delete;
  PipelineExecutor& operator=(const PipelineExecutor&) = delete;
  PipelineExecutor(PipelineExecutor&&) = delete;
  PipelineExecutor& operator=(PipelineExecutor&&) = delete;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& output, int indent) const override {
    runner_.Dump(output, indent);
  }
  void Explain(std::ostream& output, int indent) const override {
    runner_.Explain(output, indent);
  }
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override {
    return runner_.AttachRuntimeFilter(group, column, type);
  }
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override {
    return runner_.AttachCompositeRuntimeFilter(group, columns, types,
                                                case_insensitive);
  }

  [[nodiscard]] std::string ExplainPipeline() const {
    return runner_.ExplainPipeline();
  }
  [[nodiscard]] std::string ExplainIr() const { return runner_.ExplainIr(); }
  [[nodiscard]] PipelineExecutionMetrics Metrics() const {
    return runner_.Metrics();
  }
  [[nodiscard]] std::vector<RuntimeFacts> CollectRuntimeFacts() const {
    return runner_.CollectRuntimeFacts();
  }
  [[nodiscard]] bool RootExternallyRuntimeFilterPruned() const noexcept {
    return runner_.RootExternallyRuntimeFilterPruned();
  }
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return runner_.OutputSchema();
  }

 private:
  friend struct PipelineContext::SubqueryExecuteFn;
  PipelineRunner runner_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_TILE_VIEW_ADAPTER_HPP
