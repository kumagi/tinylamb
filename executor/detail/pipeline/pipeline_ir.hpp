/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/ooc/join_memory_planner.hpp"
#include "executor/executor_base.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectStatement;
class TransactionContext;

namespace relational_detail {
struct Relation;
struct Scope;
}  // namespace relational_detail

struct PipelineExecutionMetrics {
  double legacy_source_ms{0.0};
  double grant_wait_ms{0.0};
  size_t granted_bytes{0};
  size_t operator_budget_bytes{0};
  // Worker count the blocking stages are actually driven with (see
  // PipelineContext::effective_dop), not the grant-permitted DOP.
  size_t effective_dop{1};
  size_t permitted_dop{1};
  OocTelemetrySnapshot ooc;
};

// Shared execution state for one compiled PipelineGraph execution (one
// SpillStore, one admitted QueryMemoryGrant, DOP, and per-query OOC telemetry).
class PipelineContext {
 public:
  using SubqueryExecuteFn = std::function<StatusOr<relational_detail::Relation>(
      TransactionContext&, const SelectStatement&,
      const relational_detail::Scope*,
      const std::unordered_map<std::string,
                               std::shared_ptr<relational_detail::Relation>>&)>;

  PipelineContext(TransactionContext* txn_in, QueryMemoryGrant grant_in,
                  size_t dop_in = 1, SpillStoreOptions spill_options = {});
  ~PipelineContext() = default;

  PipelineContext(const PipelineContext&) = delete;
  PipelineContext& operator=(const PipelineContext&) = delete;
  PipelineContext(PipelineContext&&) = delete;
  PipelineContext& operator=(PipelineContext&&) = delete;

  [[nodiscard]] size_t OperatorBudgetBytes(size_t b_min = 0) const noexcept;
  [[nodiscard]] Status CheckCancelled() const noexcept;
  [[nodiscard]] PipelineExecutionMetrics Snapshot() const noexcept;

  TransactionContext* txn{nullptr};
  SpillStore spill_store;
  QueryMemoryGrant grant;
  // Maximum worker count actually used by blocking stages in this execution
  // (starts at 1; updated by ExecuteBlockingStage when a parallel-capable
  // stage runs with dop > 1). EXPLAIN reports this value so `dop=` is honest.
  size_t effective_dop{1};
  // Upper bound the memory grant permits (ComputeEffectiveDop).
  size_t permitted_dop{1};
  OocQueryMetrics ooc_metrics;
  std::atomic<uint64_t> legacy_source_ns{0};
  // Optional subquery/recursive-CTE branch executor injected by upper layers
  // (e.g. SqlEngine). When unset, pipeline CTE/Apply sources fall back to
  // relational_detail::ExecuteQuery.
  SubqueryExecuteFn subquery_executor;
};

// Pull-based chunk producer starting a pipeline (scan, upstream sink output,
// values, or fallback LegacySource).
class PipelineSource {
 public:
  PipelineSource() = default;
  PipelineSource(const PipelineSource&) = delete;
  PipelineSource& operator=(const PipelineSource&) = delete;
  PipelineSource(PipelineSource&&) = delete;
  PipelineSource& operator=(PipelineSource&&) = delete;
  virtual ~PipelineSource() = default;

  [[nodiscard]] virtual Status Open(PipelineContext* ctx) {
    (void)ctx;
    return Status::kSuccess;
  }
  [[nodiscard]] virtual bool CanReset() const noexcept { return false; }
  [[nodiscard]] virtual Status Reset(PipelineContext* ctx) {
    (void)ctx;
    return StatusError(StatusCode::kNotImplemented,
                       "PipelineSource does not support Reset");
  }
  // The executor passes a positive max_rows, where false signals EOF.
  // A false result from a direct zero-row request does not imply EOF.
  [[nodiscard]] virtual StatusOr<bool> NextBatch(
      PipelineContext* ctx, DataChunk* out,
      size_t max_rows = kDefaultVectorSize) = 0;

  virtual bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) {
    (void)group;
    (void)column;
    (void)type;
    return false;
  }

  virtual bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) {
    (void)group;
    (void)columns;
    (void)types;
    (void)case_insensitive;
    return false;
  }

  [[nodiscard]] virtual bool SupportsParallelPull() const noexcept {
    return false;
  }
  [[nodiscard]] virtual Status OpenParallel(PipelineContext* ctx,
                                            size_t worker_count) {
    (void)worker_count;
    return Open(ctx);
  }
  [[nodiscard]] virtual StatusOr<bool> NextBatchParallel(
      PipelineContext* ctx, size_t worker_id, DataChunk* out,
      size_t max_rows = kDefaultVectorSize) {
    (void)worker_id;
    return NextBatch(ctx, out, max_rows);
  }
  // Optional exact or estimated input row count for small-input DOP scaling.
  [[nodiscard]] virtual std::optional<uint64_t> EstimatedRowCount()
      const noexcept {
    return std::nullopt;
  }
  // Optional upper bound on useful parallel pull workers (e.g. morsel count).
  [[nodiscard]] virtual std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) {
    (void)ctx;
    return std::nullopt;
  }
  [[nodiscard]] virtual bool IsLegacy() const noexcept { return false; }
  [[nodiscard]] virtual bool RequiresBufferMemoryGrant() const noexcept {
    return false;
  }
  [[nodiscard]] virtual std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* ctx) const {
    (void)ctx;
    return std::nullopt;
  }
  [[nodiscard]] virtual std::string Describe() const = 0;
  // Optional compatibility Dump/Explain delegation for EXPLAIN/test guards.
  virtual void DumpExplain(std::ostream& out, int indent) const {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
  virtual void Explain(std::ostream& out, int indent) const {
    DumpExplain(out, indent);
  }
};

// Stateless / pass-through chunk transform operator inside a pipeline.
class PipelineOperator {
 public:
  PipelineOperator() = default;
  PipelineOperator(const PipelineOperator&) = delete;
  PipelineOperator& operator=(const PipelineOperator&) = delete;
  PipelineOperator(PipelineOperator&&) = delete;
  PipelineOperator& operator=(PipelineOperator&&) = delete;
  virtual ~PipelineOperator() = default;

  // Prepares the operator for a fresh execution pass. Stateful operators must
  // reset their per-execution state here so re-opening starts cleanly.
  [[nodiscard]] virtual Status Open(PipelineContext* ctx) {
    (void)ctx;
    return Status::kSuccess;
  }
  // Transforms `input` into `output`. If `*exhausted` is set to true, the
  // pipeline stops pulling further batches from its source immediately (e.g.
  // LIMIT).
  [[nodiscard]] virtual Status Process(PipelineContext* ctx,
                                       const DataChunk& input,
                                       DataChunk* output, bool* exhausted) = 0;
  // Zero-copy pass-through fast path: when every input row survives unchanged,
  // an operator may set `*passed_through = true` and leave `*output` untouched
  // so the caller retains `input` without a deep copy.
  [[nodiscard]] virtual Status ProcessPassThrough(PipelineContext* ctx,
                                                  const DataChunk& input,
                                                  DataChunk* output,
                                                  bool* exhausted,
                                                  bool* passed_through) {
    *passed_through = false;
    return Process(ctx, input, output, exhausted);
  }
  // True when this operator can consume and preserve a DataChunk with a lazy
  // SelectionVector attached (zero-copy filtering / slicing).
  [[nodiscard]] virtual bool SupportsSelectionInput() const noexcept {
    return false;
  }
  // Optional zero-copy in-place transform via DataChunk's lazy SelectionVector.
  // When `*handled` is set to true, `*chunk` was updated in place without
  // materializing columns.
  [[nodiscard]] virtual Status ProcessInPlaceSelection(PipelineContext* ctx,
                                                       DataChunk* chunk,
                                                       bool* exhausted,
                                                       bool* handled) {
    (void)ctx;
    (void)chunk;
    (void)exhausted;
    *handled = false;
    return Status::kSuccess;
  }
  [[nodiscard]] virtual std::string Describe() const = 0;
  // True when this operator emits exactly one output row per input row
  // (e.g. ProjectionOp, RenameOp), allowing downstream LimitOp demand to bound
  // upstream source batch sizes directly.
  [[nodiscard]] virtual bool IsRowPreserving() const noexcept { return false; }
  // True when this operator is a metadata-only pass-through (e.g. RenameOp)
  // that leaves chunk contents unchanged and can be skipped without copying.
  [[nodiscard]] virtual bool IsPassThrough() const noexcept { return false; }
  // True when this operator can be executed concurrently across parallel
  // worker threads (either stateless or via per-worker CloneForWorker()).
  [[nodiscard]] virtual bool IsParallelSafe() const noexcept { return false; }
  // Fail-closed: returns true when pushing a downstream join runtime filter
  // below this operator would violate semantics (e.g. Projection /
  // FusedFilterProject remap slots, LimitOp changes row selection for LIMIT /
  // OFFSET, AdjacentDistinctOp is stateful). Only slot-preserving,
  // row-independent operators (FilterOp, RenameOp) override this to return
  // false.
  [[nodiscard]] virtual bool BlocksRuntimeFilterPushdown() const noexcept {
    return true;
  }
  // Optional per-worker clone for parallel-safe operators that hold mutable
  // scratch buffers (e.g. Selection/Projection evaluators). Returning nullptr
  // indicates the operator instance itself is re-entrant across threads.
  [[nodiscard]] virtual std::unique_ptr<PipelineOperator> CloneForWorker()
      const {
    return nullptr;
  }
  // Optional upper bound on remaining input rows needed by this operator.
  [[nodiscard]] virtual std::optional<size_t> MaxInputDemand() const noexcept {
    return std::nullopt;
  }
  virtual void DumpExplain(std::ostream& out, int indent) const {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
  virtual void Explain(std::ostream& out, int indent) const {
    DumpExplain(out, indent);
  }
};

// Pipeline-breaking sink interface: Init -> Consume* -> Combine -> Finalize ->
// pullable PipelineSource for downstream stages.
class PipelineSink {
 public:
  PipelineSink() = default;
  PipelineSink(const PipelineSink&) = delete;
  PipelineSink& operator=(const PipelineSink&) = delete;
  PipelineSink(PipelineSink&&) = delete;
  PipelineSink& operator=(PipelineSink&&) = delete;
  virtual ~PipelineSink() = default;

  // True when this sink accepts concurrent Consume(ctx, worker_id, input) calls
  // from `worker_count` distinct worker threads (each with its own `worker_id`
  // in `[0, worker_count)`).
  [[nodiscard]] virtual bool SupportsParallelConsume() const noexcept {
    return false;
  }
  [[nodiscard]] virtual Status Init(PipelineContext* ctx,
                                    size_t worker_count = 1) = 0;
  [[nodiscard]] virtual Status Consume(PipelineContext* ctx, size_t worker_id,
                                       const DataChunk& input) = 0;
  [[nodiscard]] virtual Status Combine(PipelineContext* ctx) {
    (void)ctx;
    return Status::kSuccess;
  }
  // Called at chunk boundaries when the global memory arbiter requests
  // spillable query operators (ReclaimStage::kSpillableQuery, ADR 0003/0004)
  // to spill buffered state and return unused grant headroom.
  [[nodiscard]] virtual Status OnSpillRequested(PipelineContext* ctx) {
    (void)ctx;
    return Status::kSuccess;
  }
  // Worker-aware cooperative spill hook called inside parallel worker loops so
  // each worker can flush its own thread-local state without cross-worker
  // locking.
  [[nodiscard]] virtual Status OnSpillRequested(PipelineContext* ctx,
                                                size_t worker_id) {
    if (worker_id == 0) {
      return OnSpillRequested(ctx);
    }
    return Status::kSuccess;
  }
  [[nodiscard]] virtual StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) = 0;
  [[nodiscard]] virtual StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactRowCount(PipelineContext* ctx, uint64_t row_count) {
    (void)ctx;
    (void)row_count;
    return std::shared_ptr<PipelineSource>{};
  }
  // Saving Private Hash Join (PVLDB 2025): optional demand hook for
  // concurrent hash joins sharing a pipeline's memory grant.
  [[nodiscard]] virtual std::optional<JoinMemoryDemand>
  ConcurrentJoinMemoryDemand() const noexcept {
    return std::nullopt;
  }
  virtual void SetPlannedMemoryBudget(size_t bytes) noexcept { (void)bytes; }
  // Preferred minimum memory budget per parallel worker before
  // ExecuteBlockingStage scales DOP down so workers do not thrash tiny I/O or
  // hash buffers.
  [[nodiscard]] virtual size_t MinWorkerBudgetBytes() const noexcept {
    return size_t{64} << 10;
  }
  [[nodiscard]] virtual std::string Describe() const = 0;
  virtual void DumpExplain(std::ostream& out, int indent) const {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
  virtual void Explain(std::ostream& out, int indent) const {
    DumpExplain(out, indent);
  }
};

// Late-bound source populated when an upstream dependency stage finishes
// `PipelineSink::Finalize()`.
class DeferredPipelineSource final : public PipelineSource {
 public:
  explicit DeferredPipelineSource(std::string label = "SinkOutput")
      : label_(std::move(label)) {}

  void Bind(std::shared_ptr<PipelineSource> bound) {
    bound_ = std::move(bound);
  }
  void SetUpstreamStageId(size_t stage_id) noexcept {
    upstream_stage_id_ = stage_id;
  }
  [[nodiscard]] std::optional<size_t> UpstreamStageId() const noexcept {
    return upstream_stage_id_;
  }
  [[nodiscard]] const std::shared_ptr<PipelineSource>& Bound() const noexcept {
    return bound_;
  }

  Status Open(PipelineContext* ctx) override {
    if (!bound_) {
      return StatusError(StatusCode::kRuntimeError,
                         "DeferredPipelineSource opened before Finalize");
    }
    return bound_->Open(ctx);
  }
  [[nodiscard]] bool CanReset() const noexcept override {
    return bound_ != nullptr && bound_->CanReset();
  }
  Status Reset(PipelineContext* ctx) override {
    if (!bound_) {
      return StatusError(StatusCode::kRuntimeError,
                         "DeferredPipelineSource reset before Finalize");
    }
    return bound_->Reset(ctx);
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    if (!bound_) {
      // Reading before Finalize is a lifecycle error, not a clean EOF.
      return StatusError(StatusCode::kRuntimeError,
                         "DeferredPipelineSource read before Finalize");
    }
    return bound_->NextBatch(ctx, out, max_rows);
  }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return bound_ != nullptr && bound_->SupportsParallelPull();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    if (!bound_) {
      return StatusError(StatusCode::kRuntimeError,
                         "DeferredPipelineSource opened before Finalize");
    }
    return bound_->OpenParallel(ctx, worker_count);
  }
  StatusOr<bool> NextBatchParallel(PipelineContext* ctx, size_t worker_id,
                                   DataChunk* out, size_t max_rows) override {
    if (!bound_) {
      return StatusError(StatusCode::kRuntimeError,
                         "DeferredPipelineSource read before Finalize");
    }
    return bound_->NextBatchParallel(ctx, worker_id, out, max_rows);
  }
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return bound_ ? bound_->EstimatedRowCount() : std::nullopt;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    return bound_ ? bound_->MaxParallelWorkers(ctx) : std::nullopt;
  }
  [[nodiscard]] std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* ctx) const override {
    return bound_ ? bound_->TryExactUnfilteredRowCount(ctx) : std::nullopt;
  }

  [[nodiscard]] std::string Describe() const override {
    return bound_ ? bound_->Describe() : label_;
  }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;

 private:
  std::string label_;
  std::optional<size_t> upstream_stage_id_;
  std::shared_ptr<PipelineSource> bound_;
};

// Wraps a genuinely O(1)-streaming leaf ExecutorBase (FullScan, IndexScan,
// IndexOnlyScan, Values, Empty). Does not record `legacy_source_ms`.
class StreamingExecutorSource final : public PipelineSource {
 public:
  using ResetFactory = std::function<Executor(PipelineContext*)>;

  StreamingExecutorSource(Executor exec, std::string label,
                          ResetFactory reset_factory = {},
                          std::optional<uint64_t> estimated_rows = std::nullopt)
      : exec_(std::move(exec)),
        label_(std::move(label)),
        reset_factory_(std::move(reset_factory)),
        estimated_rows_(estimated_rows) {}

  [[nodiscard]] bool CanReset() const noexcept override {
    return static_cast<bool>(reset_factory_);
  }
  Status Reset(PipelineContext* ctx) override;
  void DisableReset() noexcept {
    reset_factory_ = {};
    attached_runtime_filters_.clear();
    attached_composite_filters_.clear();
  }
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;
  [[nodiscard]] std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* ctx) const override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return estimated_rows_;
  }
  [[nodiscard]] std::string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;
  [[nodiscard]] const Executor& Underlying() const noexcept { return exec_; }

 private:
  struct AttachedRuntimeFilter {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t column{0};
    ValueType type{ValueType::kNull};
  };
  struct AttachedCompositeRuntimeFilter {
    std::shared_ptr<const RuntimeFilterGroup> group;
    std::vector<slot_t> columns;
    std::vector<ValueType> types;
    std::vector<bool> case_insensitive;
  };
  Executor exec_;
  std::string label_;
  ResetFactory reset_factory_;
  std::optional<uint64_t> estimated_rows_;
  std::vector<AttachedRuntimeFilter> attached_runtime_filters_;
  std::vector<AttachedCompositeRuntimeFilter> attached_composite_filters_;
};

// Explicit fallback adapter wrapping an unmigrated `Executor` tree into a
// `PipelineSource`. Wall-clock time spent pulling batches is tracked in
// `legacy_source_ms` so P3 parity/graduation gates can enforce 0 ms on migrated
// plans.
class LegacySource final : public PipelineSource {
 public:
  LegacySource(Executor exec, std::string label = "LegacySource")
      : exec_(std::move(exec)), label_(std::move(label)) {}

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] bool IsLegacy() const noexcept override { return true; }
  [[nodiscard]] std::string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;
  [[nodiscard]] const Executor& Underlying() const noexcept { return exec_; }

 private:
  Executor exec_;
  std::string label_;
};

struct PipelineStage {
  size_t id{0};
  std::string name;
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  std::shared_ptr<PipelineSink> sink;
  std::shared_ptr<DeferredPipelineSource> output_binding;
  std::optional<uint64_t> estimated_input_rows{std::nullopt};
};

struct PipelineGraph {
  // Stages sorted in topological execution order; the final stage feeds root
  // `PipelineExecutor::NextBatch()` (either directly from its streaming
  // source+operators or via its `sink->Finalize()` source).
  std::vector<PipelineStage> stages;
  Schema output_schema;
  // Optional optimizer/plan dump text rendered in Explain() (Dump() prints
  // only the runtime stage tree and Pipeline metrics line).
  std::string plan_explain_text;
  // Lazy producer for plan_explain_text: materialized on first Explain() so
  // Prepare does not serialize the plan for every grouped query.
  std::function<std::string()> plan_explain_producer;
  size_t estimated_grant_bytes{0};
  size_t min_grant_bytes{0};
  size_t requested_dop{1};
  // When true, blocking stages snapshot DumpExplain/stage descriptions before
  // StageCleanupGuard clears stage state. When false, blocking stages skip
  // explain string capture completely.
  bool capture_explain{true};
  // Optional fused execution after admission. A null source declines before
  // publishing any rows and leaves the ordinary stages ready to execute.
  std::function<StatusOr<std::shared_ptr<PipelineSource>>(PipelineContext&)>
      try_fused_root{};
  PipelineContext::SubqueryExecuteFn subquery_executor{};
};

// Preferred grant a lowering may request for one pipeline, clamped to
// [256 KiB, max(256 KiB, per-query grant ceiling)]. The 256 KiB floor applies
// to the request, and the coordinator enforces the configured ceiling. The
// ceiling is the coordinator's
// documented per-query bound (`TINYLAMB_QUERY_MEMORY_BYTES`, default 8 GiB,
// never above the effective query-pool max); the coordinator still caps the
// request to the pool and shrinks it toward min_grant_bytes under
// contention, so asking for the working-set estimate is safe.  The old fixed
// 64 MiB request cap made the configured query budget unreachable on the
// default lane: any stage set estimated above ~2.7M rows spilled on sight.
inline size_t PipelineGrantRequestBytes(size_t estimated_bytes) noexcept {
  const size_t floor = size_t{256} << 10;
  size_t ceiling = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  if (ceiling == 0) {  // 0 is the env knob's "unlimited" sentinel.
    ceiling = std::numeric_limits<size_t>::max();
  }
  return std::clamp<size_t>(estimated_bytes, floor, std::max(floor, ceiling));
}

// Tier 0 pull-driven S2 scheduler wrapped as an `ExecutorBase` for clean
// integration with `SqlEngine` and `PostgresServer`.
class PipelineExecutor final : public ExecutorBase {
 public:
  PipelineExecutor(
      TransactionContext* txn, PipelineGraph graph,
      std::optional<QueryMemoryGrant> pre_acquired_grant = std::nullopt);
  ~PipelineExecutor() override;

  PipelineExecutor(const PipelineExecutor&) = delete;
  PipelineExecutor& operator=(const PipelineExecutor&) = delete;
  PipelineExecutor(PipelineExecutor&&) = delete;
  PipelineExecutor& operator=(PipelineExecutor&&) = delete;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& output, int indent) const override;
  void Explain(std::ostream& output, int indent) const override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;

  [[nodiscard]] std::string ExplainPipeline() const;
  [[nodiscard]] PipelineExecutionMetrics Metrics() const;
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return graph_.output_schema;
  }

  // Observability counters for SIGMOD'25 adaptive data chunk compaction in
  // ExecuteBlockingStage (used by E2E tests).
  [[nodiscard]] static uint64_t CompactedFlushCountForTest() noexcept;
  static void ResetCompactedFlushCountForTest() noexcept;
  static void SetTrackCompactedFlushesForTest(bool enabled) noexcept;

 private:
  friend class DeferredPipelineSource;
  [[nodiscard]] Status Initialize();
  [[nodiscard]] Status ExecuteBlockingStage(PipelineStage* stage);
  [[nodiscard]] Status ApplyOperators(
      const std::vector<std::shared_ptr<PipelineOperator>>& ops,
      DataChunk* chunk, bool* exhausted);
  void EnsureStageDescriptions() const;
  void RenderStageTree(size_t stage_idx, std::ostream& out, int indent,
                       bool is_dump) const;
  [[nodiscard]] const std::string& PlanExplainText() const;

  TransactionContext* txn_{nullptr};
  PipelineGraph graph_;
  mutable std::once_flag plan_explain_once_;
  mutable std::string lazy_plan_explain_text_;
  std::optional<QueryMemoryGrant> pre_acquired_grant_;
  std::unique_ptr<PipelineContext> ctx_;

  std::shared_ptr<PipelineSource> root_source_;
  std::vector<std::shared_ptr<PipelineOperator>> root_ops_;
  bool initialized_{false};
  bool root_exhausted_{false};
  DataChunk root_batch_scratch_;
  DataChunk scratch_chunk_;
  mutable std::vector<std::string> stage_descriptions_;
  std::vector<std::string> stage_source_dumps_;
  mutable std::string pipeline_summary_cache_;
  mutable bool stage_descriptions_built_{false};
  mutable PipelineExecutionMetrics completed_metrics_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP
