/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_ir.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <sstream>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/vectorized_chunk_compactor.hpp"

namespace tinylamb {

PipelineContext::PipelineContext(TransactionContext* txn_in,
                                 QueryMemoryGrant grant_in, size_t dop_in,
                                 SpillStoreOptions spill_options)
    : txn(txn_in),
      spill_store(std::move(spill_options)),
      grant(std::move(grant_in)),

      permitted_dop(std::max<size_t>(1, dop_in)) {}

size_t PipelineContext::OperatorBudgetBytes(size_t b_min) const noexcept {
  const size_t override_bytes =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (override_bytes > 0) {
    return b_min > 0 ? std::max(override_bytes, b_min) : override_bytes;
  }
  if (!grant.Unlimited()) {
    return grant.OperatorBudgetBytes(b_min);
  }
  // An unlimited grant (e.g. a default/pre-acquired one) still has to respect
  // ADR 0004 #5: the query pool is shared among the operators that buffer
  // input concurrently *and* among concurrent queries. Handing each operator
  // the whole pool lets N OOC sinks each buffer up to the entire pool, which
  // blows past the planner's budget and can OOM. Keep the conservative
  // 1/(4 * active consumers) slice so the per-operator budget stays a slice of
  // the query-wide frame.
  // b_min is a caller's hard minimum, not a soft target: an unlimited grant
  // has no TryConsume ceiling, so honouring it here cannot advertise memory
  // the grant would refuse. A limited grant takes the branch above, where
  // QueryMemoryGrant::OperatorBudgetBytes() deliberately ignores b_min and
  // returns only the fair share actually available in the grant.
  const size_t pool_max = ProcessMemoryBudget::Global().EffectivePoolMaxBytes(
      MemoryPoolKind::kQuery);
  if (pool_max > 0) {
    const size_t active = std::max<size_t>(1, grant.ActiveConsumerCount());
    return std::max<size_t>(b_min, pool_max / (4 * active));
  }
  return std::max<size_t>(b_min, size_t{64} << 20);
}

Status PipelineContext::CheckCancelled() const noexcept {
  if (txn != nullptr) {
    const Status st = txn->txn_.CheckStatementTimeout();
    if (!st.ok()) {
      return st;
    }
  }
  return Transaction::CheckThreadStatementTimeout();
}

PipelineExecutionMetrics PipelineContext::Snapshot() const noexcept {
  PipelineExecutionMetrics m;
  m.legacy_source_ms =
      static_cast<double>(legacy_source_ns.load(std::memory_order_relaxed)) /
      1e6;
  m.grant_wait_ms = static_cast<double>(grant.WaitNs()) / 1e6;
  m.granted_bytes = grant.GrantedBytes();
  m.operator_budget_bytes = OperatorBudgetBytes();
  m.effective_dop = effective_dop;
  m.permitted_dop = permitted_dop;
  m.ooc = ooc_metrics.Snapshot();
  return m;
}

Status StreamingExecutorSource::Reset(PipelineContext* ctx) {
  if (!reset_factory_) {
    return StatusError(StatusCode::kNotImplemented,
                       "StreamingExecutorSource does not support Reset");
  }
  Executor rebuilt = reset_factory_(ctx);
  if (!rebuilt) {
    return StatusError(StatusCode::kRuntimeError,
                       "StreamingExecutorSource reset factory returned null");
  }
  for (const auto& rf : attached_runtime_filters_) {
    (void)rebuilt->AttachRuntimeFilter(rf.group, rf.column, rf.type);
  }
  for (const auto& cf : attached_composite_filters_) {
    (void)rebuilt->AttachCompositeRuntimeFilter(cf.group, cf.columns, cf.types,
                                                cf.case_insensitive);
  }
  exec_ = std::move(rebuilt);
  return Status::kSuccess;
}

StatusOr<bool> StreamingExecutorSource::NextBatch(PipelineContext* /*ctx*/,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  if (!exec_) {
    out->Reset();
    return StatusError(StatusCode::kRuntimeError,
                       "StreamingExecutorSource has null executor");
  }
  const size_t n = exec_->NextBatch(out, max_rows);
  if (exec_->GetStatus() != Status::kSuccess) {
    return exec_->GetStatus();
  }
  if (n == 0) {
    return false;
  }
  return true;
}

bool StreamingExecutorSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  const bool attached =
      exec_ && exec_->AttachRuntimeFilter(group, column, type);
  if (attached && reset_factory_) {
    attached_runtime_filters_.push_back(
        AttachedRuntimeFilter{.group = group, .column = column, .type = type});
  }
  return attached;
}

bool StreamingExecutorSource::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  const bool attached = exec_ && exec_->AttachCompositeRuntimeFilter(
                                     group, columns, types, case_insensitive);
  if (attached && reset_factory_) {
    attached_composite_filters_.push_back(
        AttachedCompositeRuntimeFilter{.group = group,
                                       .columns = columns,
                                       .types = types,
                                       .case_insensitive = case_insensitive});
  }
  return attached;
}

std::optional<uint64_t> StreamingExecutorSource::TryExactUnfilteredRowCount(
    PipelineContext* /*ctx*/) const {
  return exec_ ? exec_->TryExactUnfilteredRowCount() : std::nullopt;
}

namespace {

alignas(64) std::atomic<uint64_t> g_compacted_flushes{0};
alignas(64) std::atomic<bool> g_track_compacted_flushes{false};
thread_local const PipelineExecutor* tl_render_executor = nullptr;

std::string FormatStageDescription(const PipelineStage& s) {
  std::string out;
  out.reserve(96);
  out.append("Stage ");
  out.append(std::to_string(s.id));
  if (!s.name.empty()) {
    out.append(" (");
    out.append(s.name);
    out.push_back(')');
  }
  out.append(": ");
  if (s.source) {
    out.append(s.source->Describe());
  }
  for (const auto& op : s.operators) {
    if (op) {
      out.append(" -> ");
      out.append(op->Describe());
    }
  }
  if (s.sink) {
    out.append(" -> ");
    out.append(s.sink->Describe());
  } else {
    out.append(" -> Output");
  }
  return out;
}

class ScopedRenderExecutor {
 public:
  explicit ScopedRenderExecutor(const PipelineExecutor* exec)
      : prev_(tl_render_executor) {
    tl_render_executor = exec;
  }
  ScopedRenderExecutor(const ScopedRenderExecutor&) = delete;
  ScopedRenderExecutor& operator=(const ScopedRenderExecutor&) = delete;
  ScopedRenderExecutor(ScopedRenderExecutor&&) = delete;
  ScopedRenderExecutor& operator=(ScopedRenderExecutor&&) = delete;
  ~ScopedRenderExecutor() { tl_render_executor = prev_; }

 private:
  const PipelineExecutor* prev_{nullptr};
};

}  // namespace

void DeferredPipelineSource::DumpExplain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (tl_render_executor != nullptr && upstream_stage_id_.has_value()) {
    tl_render_executor->RenderStageTree(*upstream_stage_id_, out, indent,
                                        /*is_dump=*/true);
    return;
  }
  out << std::string(static_cast<size_t>(indent), ' ') << Describe() << "\n";
}

void DeferredPipelineSource::Explain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (tl_render_executor != nullptr && upstream_stage_id_.has_value()) {
    tl_render_executor->RenderStageTree(*upstream_stage_id_, out, indent,
                                        /*is_dump=*/false);
    return;
  }
  out << std::string(static_cast<size_t>(indent), ' ') << Describe() << "\n";
}

void StreamingExecutorSource::DumpExplain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (exec_) {
    exec_->Dump(out, indent);
  } else {
    out << std::string(static_cast<size_t>(indent), ' ') << label_ << "\n";
  }
}

void StreamingExecutorSource::Explain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (exec_) {
    exec_->Explain(out, indent);
  } else {
    out << std::string(static_cast<size_t>(indent), ' ') << label_ << "\n";
  }
}

StatusOr<bool> LegacySource::NextBatch(PipelineContext* ctx, DataChunk* out,
                                       size_t max_rows) {
  if (!exec_) {
    out->Reset();
    return StatusError(StatusCode::kRuntimeError,
                       "LegacySource has null executor");
  }
  const auto t0 = ctx != nullptr ? std::chrono::steady_clock::now()
                                 : std::chrono::steady_clock::time_point{};
  const size_t n = exec_->NextBatch(out, max_rows);
  if (ctx != nullptr) {
    const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - t0)
                        .count();
    ctx->legacy_source_ns.fetch_add(
        static_cast<uint64_t>(std::max<int64_t>(1, dt)),
        std::memory_order_relaxed);
  }
  if (exec_->GetStatus() != Status::kSuccess) {
    return exec_->GetStatus();
  }
  if (n == 0) {
    return false;
  }
  return true;
}

void LegacySource::DumpExplain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (exec_) {
    exec_->Dump(out, indent);
  } else {
    out << std::string(static_cast<size_t>(indent), ' ') << label_ << "\n";
  }
}

void LegacySource::Explain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (exec_) {
    exec_->Explain(out, indent);
  } else {
    out << std::string(static_cast<size_t>(indent), ' ') << label_ << "\n";
  }
}

PipelineExecutor::PipelineExecutor(
    TransactionContext* txn, PipelineGraph graph,
    std::optional<QueryMemoryGrant> pre_acquired_grant)
    : txn_(txn),
      graph_(std::move(graph)),
      pre_acquired_grant_(std::move(pre_acquired_grant)) {}

void PipelineExecutor::EnsureStageDescriptions() const {
  if (stage_descriptions_built_) {
    return;
  }
  const size_t n = graph_.stages.size();
  if (stage_descriptions_.size() < n) {
    stage_descriptions_.resize(n);
  }
  pipeline_summary_cache_.clear();
  for (size_t i = 0; i < n; ++i) {
    if (stage_descriptions_[i].empty()) {
      stage_descriptions_[i] = FormatStageDescription(graph_.stages[i]);
    }
    if (i > 0) {
      pipeline_summary_cache_.append(" | ");
    }
    pipeline_summary_cache_.append(stage_descriptions_[i]);
  }
  stage_descriptions_built_ = true;
}

PipelineExecutor::~PipelineExecutor() {
  root_source_.reset();
  root_ops_.clear();
  root_batch_scratch_ = DataChunk{};
  scratch_chunk_ = DataChunk{};
  graph_.stages.clear();
  ctx_.reset();
}

Status PipelineExecutor::ApplyOperators(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, DataChunk* chunk,
    bool* exhausted) {
  for (const auto& op : ops) {
    if (chunk->Empty()) {
      break;
    }
    if (op->IsPassThrough()) {
      continue;
    }
    if (op->SupportsSelectionInput()) {
      bool handled = false;
      RETURN_IF_FAIL(
          op->ProcessInPlaceSelection(ctx_.get(), chunk, exhausted, &handled));
      if (handled) {
        continue;
      }
    }
    if (chunk->HasSelection()) {
      chunk->MaterializeSelection(&scratch_chunk_);
    }
    bool passed_through = false;
    scratch_chunk_.Reset();
    RETURN_IF_FAIL(op->ProcessPassThrough(ctx_.get(), *chunk, &scratch_chunk_,
                                          exhausted, &passed_through));
    if (!passed_through) {
      // Swap rather than move so `scratch_chunk_` keeps the consumed chunk's
      // allocated column storage for the next operator's Reset() reuse path
      // (a move would leave it a capacity-0 husk and re-allocate every column).
      std::swap(*chunk, scratch_chunk_);
      scratch_chunk_.Reset();
    }
  }
  if (chunk->HasSelection()) {
    if (chunk->Empty()) {
      chunk->Reset();
    } else {
      chunk->MaterializeSelection(&scratch_chunk_);
    }
  }
  return Status::kSuccess;
}

Status PipelineExecutor::ExecuteBlockingStage(PipelineStage* stage) {
  if (!stage->source || !stage->sink) {
    return StatusError(StatusCode::kRuntimeError,
                       "blocking pipeline stage missing source or sink");
  }
  struct StageCleanupGuard {
    PipelineStage* stage{nullptr};
    explicit StageCleanupGuard(PipelineStage* s) : stage(s) {}
    StageCleanupGuard(const StageCleanupGuard&) = delete;
    StageCleanupGuard& operator=(const StageCleanupGuard&) = delete;
    StageCleanupGuard(StageCleanupGuard&&) = delete;
    StageCleanupGuard& operator=(StageCleanupGuard&&) = delete;
    ~StageCleanupGuard() {
      stage->operators.clear();
      stage->source.reset();
      stage->sink.reset();
    }
  } cleanup_guard(stage);
  if (stage->operators.empty()) {
    if (const std::optional<uint64_t> exact_rows =
            stage->source->TryExactUnfilteredRowCount(ctx_.get());
        exact_rows.has_value()) {
      ASSIGN_OR_RETURN(
          std::shared_ptr<PipelineSource>, fast_src,
          stage->sink->TryConsumeExactRowCount(ctx_.get(), *exact_rows));
      if (fast_src != nullptr) {
        if (stage->output_binding != nullptr) {
          stage->output_binding->Bind(std::move(fast_src));
        }
        if (graph_.capture_explain) {
          if (stage->id < stage_descriptions_.size() &&
              stage_descriptions_[stage->id].empty()) {
            stage_descriptions_[stage->id] = FormatStageDescription(*stage);
          }
          if (stage->id < stage_source_dumps_.size()) {
            ScopedRenderExecutor render_guard(this);
            std::ostringstream oss;
            RenderStageTree(stage->id, oss, /*indent=*/0, /*is_dump=*/true);
            stage_source_dumps_[stage->id] = oss.str();
          }
        }
        return Status::kSuccess;
      }
    }
  }
  const bool all_ops_parallel_safe = std::ranges::all_of(
      stage->operators,
      [](const auto& op) { return op != nullptr && op->IsParallelSafe(); });
  size_t stage_dop = 1;
  if (ctx_->permitted_dop > 1 && stage->sink->SupportsParallelConsume() &&
      all_ops_parallel_safe) {
    const size_t min_dop_bytes =
        std::max<size_t>(size_t{64} << 10, stage->sink->MinWorkerBudgetBytes());
    size_t stage_budget = ctx_->OperatorBudgetBytes();
    if (ctx_->grant.GrantedBytes() > 0) {
      const size_t rem =
          ctx_->grant.GrantedBytes() > ctx_->grant.UsedBytes()
              ? (ctx_->grant.GrantedBytes() - ctx_->grant.UsedBytes())
              : 0;
      stage_budget = std::min(stage_budget, rem);
    }
    if (stage->source != nullptr &&
        stage->source->RequiresBufferMemoryGrant()) {
      stage_budget /= 2;
    }
    stage_dop = QueryMemoryGrant::ComputeEffectiveDop(
        ctx_->permitted_dop, stage_budget, min_dop_bytes);
    if (stage_dop > 1) {
      const std::optional<size_t> max_w =
          stage->source->MaxParallelWorkers(ctx_.get());
      if (max_w.has_value()) {
        stage_dop = std::min(stage_dop, std::max<size_t>(1, *max_w));
      }
      if (stage_dop > 1) {
        const std::optional<uint64_t> est_rows =
            stage->source->EstimatedRowCount().has_value()
                ? stage->source->EstimatedRowCount()
                : (stage->estimated_input_rows.has_value()
                       ? stage->estimated_input_rows
                       : stage->source->TryExactUnfilteredRowCount(ctx_.get()));
        if (est_rows.has_value()) {
          // A `0`-row estimate on a parallel source with >1 morsels/chunks
          // reflects missing/stale stats, not an empty input; keep `stage_dop`
          // scaled by `max_w` rather than collapsing to `dop=1`.
          const bool zero_est_with_parallel_work =
              *est_rows == 0 && max_w.has_value() && *max_w > 1;
          if (!zero_est_with_parallel_work) {
            constexpr uint64_t kRowsPerParallelWorker = 1024;
            if (*est_rows <
                static_cast<uint64_t>(stage_dop) * kRowsPerParallelWorker) {
              stage_dop = std::max<size_t>(
                  1,
                  static_cast<size_t>((*est_rows + kRowsPerParallelWorker - 1) /
                                      kRowsPerParallelWorker));
            }
          }
        }
      }
    }
  }
  const size_t dop = stage_dop;
  ctx_->effective_dop = std::max(ctx_->effective_dop, dop);

  RETURN_IF_FAIL(stage->sink->Init(ctx_.get(), dop));
  const bool parallel_pull = dop > 1 && stage->source->SupportsParallelPull();
  RETURN_IF_FAIL(parallel_pull ? stage->source->OpenParallel(ctx_.get(), dop)
                               : stage->source->Open(ctx_.get()));
  // Compaction is opt-in (PAPER-06 / PIPE-08) and only applies when at least
  // one stage operator can actually reduce batch cardinality.
  const bool has_selective_operator = std::ranges::any_of(
      stage->operators,
      [](const auto& op) { return op != nullptr && !op->IsRowPreserving(); });
  const bool enable_compaction =
      has_selective_operator && ChunkCompactionEnabled();
  constexpr size_t kCompactionMaxPassThroughRows = kDefaultVectorSize / 2;
  constexpr size_t kCompactionMaxBufferedBytes = size_t{256} << 10;
  if (dop == 1) {
    for (const auto& op : stage->operators) {
      RETURN_IF_FAIL(op->Open(ctx_.get()));
    }

    DataChunk batch;
    DataChunk compact_buf;
    size_t compact_sources = 0;
    uint64_t pending_copy_ns = 0;
    AdaptiveCompactionController compactor_ctrl(kDefaultVectorSize);
    auto consume_and_spill = [&](const DataChunk& chunk, bool compacted,
                                 uint64_t copy_ns) -> Status {
      const auto t0 = enable_compaction
                          ? std::chrono::steady_clock::now()
                          : std::chrono::steady_clock::time_point{};
      RETURN_IF_FAIL(stage->sink->Consume(ctx_.get(), 0, chunk));
      if (enable_compaction) {
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        const uint64_t total_ns =
            static_cast<uint64_t>(std::max<int64_t>(1, dt)) + copy_ns;
        compactor_ctrl.ObserveWindow(total_ns, chunk.Size());
        if (compacted &&
            g_track_compacted_flushes.load(std::memory_order_relaxed)) {
          g_compacted_flushes.fetch_add(1, std::memory_order_relaxed);
        }
      }
      if (ctx_->grant.SpillRequested()) {
        RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get()));
        (void)ctx_->grant.ReleaseUnusedGrantForReclaim();
      }
      return Status::kSuccess;
    };
    bool exhausted = false;
    while (!exhausted) {
      RETURN_IF_FAIL(ctx_->CheckCancelled());
      batch.Reset();
      StatusOr<bool> next_or = stage->source->NextBatch(ctx_.get(), &batch);
      if (!next_or.HasValue() &&
          next_or.GetStatus().GetCode() == StatusCode::kMemoryLimitExceeded) {
        // Cooperative intra-stage reclaim: spill buffered downstream sink state
        // back into the shared grant so a memory-bearing upstream source (e.g.
        // a spilled Grace hash join probe) can allocate its next slice.
        if (!compact_buf.Empty()) {
          RETURN_IF_FAIL(consume_and_spill(compact_buf, compact_sources >= 2,
                                           pending_copy_ns));
          compact_buf.Reset();
          compact_sources = 0;
          pending_copy_ns = 0;
        }
        RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get()));
        (void)ctx_->grant.ReleaseUnusedGrantForReclaim();
        batch.Reset();
        next_or = stage->source->NextBatch(ctx_.get(), &batch);
      }
      if (!next_or.HasValue()) {
        return next_or.GetStatus();
      }
      if (!next_or.Value()) {
        break;
      }
      RETURN_IF_FAIL(ApplyOperators(stage->operators, &batch, &exhausted));
      if (batch.Empty()) {
        continue;
      }
      if (!enable_compaction) {
        RETURN_IF_FAIL(consume_and_spill(batch, false, 0));
        continue;
      }
      const size_t threshold = compactor_ctrl.CurrentThresholdRows();
      if (threshold == 0 || (compact_buf.Empty() &&
                             (batch.Size() >= threshold ||
                              batch.Size() > kCompactionMaxPassThroughRows))) {
        RETURN_IF_FAIL(consume_and_spill(batch, false, 0));
        continue;
      }
      if (!compact_buf.Empty() &&
          (compact_buf.Size() + batch.Size() > kDefaultVectorSize ||
           EstimateChunkMemoryBytes(compact_buf) >=
               kCompactionMaxBufferedBytes)) {
        RETURN_IF_FAIL(consume_and_spill(compact_buf, compact_sources >= 2,
                                         pending_copy_ns));
        compact_buf.Reset();
        compact_sources = 0;
        pending_copy_ns = 0;
      }
      if (compact_buf.Empty()) {
        if (batch.Size() >= threshold ||
            batch.Size() > kCompactionMaxPassThroughRows) {
          RETURN_IF_FAIL(consume_and_spill(batch, false, 0));
          continue;
        }
        // Stage the first sparse chunk by swap (zero copy).
        std::swap(compact_buf, batch);
        compact_sources = 1;
        pending_copy_ns = 0;
      } else {
        const auto ct0 = std::chrono::steady_clock::now();
        compact_buf.AppendChunk(batch);
        const auto cdt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                             std::chrono::steady_clock::now() - ct0)
                             .count();
        pending_copy_ns += static_cast<uint64_t>(std::max<int64_t>(0, cdt));
        ++compact_sources;
      }
      if (compact_buf.Size() >= threshold ||
          EstimateChunkMemoryBytes(compact_buf) >=
              kCompactionMaxBufferedBytes) {
        RETURN_IF_FAIL(consume_and_spill(compact_buf, compact_sources >= 2,
                                         pending_copy_ns));
        compact_buf.Reset();
        compact_sources = 0;
        pending_copy_ns = 0;
      }
    }
    if (!compact_buf.Empty()) {
      RETURN_IF_FAIL(consume_and_spill(compact_buf, compact_sources >= 2,
                                       pending_copy_ns));
      compact_buf.Reset();
    }
  } else {
    // Prepare per-worker operator chains deterministically before spawning
    // workers so any Open() failure surfaces cleanly and stateful scratch
    // buffers (e.g. Selection/Projection) are never shared across threads.
    std::vector<std::vector<std::shared_ptr<PipelineOperator>>> worker_ops(dop);
    for (const auto& op : stage->operators) {
      bool opened_shared = false;
      for (size_t w = 0; w < dop; ++w) {
        if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
            cloned != nullptr) {
          std::shared_ptr<PipelineOperator> shared_clone(std::move(cloned));
          RETURN_IF_FAIL(shared_clone->Open(ctx_.get()));
          worker_ops[w].push_back(std::move(shared_clone));
        } else {
          if (!opened_shared) {
            RETURN_IF_FAIL(op->Open(ctx_.get()));
            opened_shared = true;
          }
          worker_ops[w].push_back(op);
        }
      }
    }

    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    std::mutex source_mu;
    std::atomic<bool> stop{false};
    std::vector<Status> worker_statuses(dop, Status::kSuccess);

    const Status parallel_status = RunParallelTasks(dop, [&](size_t worker_id) {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      OocQueryScope worker_ooc_scope(&ctx_->ooc_metrics);
      DataChunk batch;
      DataChunk scratch;
      DataChunk compact_buf;
      size_t compact_sources = 0;
      uint64_t pending_copy_ns = 0;
      AdaptiveCompactionController compactor_ctrl(kDefaultVectorSize);
      auto consume_worker = [&](const DataChunk& chunk, bool compacted,
                                uint64_t copy_ns) -> Status {
        const auto t0 = enable_compaction
                            ? std::chrono::steady_clock::now()
                            : std::chrono::steady_clock::time_point{};
        const Status st = stage->sink->Consume(ctx_.get(), worker_id, chunk);
        if (st.ok() && enable_compaction) {
          const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              std::chrono::steady_clock::now() - t0)
                              .count();
          const uint64_t total_ns =
              static_cast<uint64_t>(std::max<int64_t>(1, dt)) + copy_ns;
          compactor_ctrl.ObserveWindow(total_ns, chunk.Size());
          if (compacted &&
              g_track_compacted_flushes.load(std::memory_order_relaxed)) {
            g_compacted_flushes.fetch_add(1, std::memory_order_relaxed);
          }
        }
        if (st.ok() && ctx_->grant.SpillRequested()) {
          RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get(), worker_id));
          (void)ctx_->grant.ReleaseUnusedGrantForReclaim();
        }
        return st;
      };
      auto apply_local_ops = [&](DataChunk* chunk, bool* exhausted) -> Status {
        for (const auto& op : worker_ops[worker_id]) {
          if (chunk->Empty()) {
            break;
          }
          if (op->IsPassThrough()) {
            continue;
          }
          if (op->SupportsSelectionInput()) {
            bool handled = false;
            RETURN_IF_FAIL(op->ProcessInPlaceSelection(ctx_.get(), chunk,
                                                       exhausted, &handled));
            if (handled) {
              continue;
            }
          }
          if (chunk->HasSelection()) {
            chunk->MaterializeSelection(&scratch);
          }
          bool passed_through = false;
          scratch.Reset();
          RETURN_IF_FAIL(op->ProcessPassThrough(ctx_.get(), *chunk, &scratch,
                                                exhausted, &passed_through));
          if (!passed_through) {
            std::swap(*chunk, scratch);
            scratch.Reset();
          }
        }
        if (chunk->HasSelection()) {
          if (chunk->Empty()) {
            chunk->Reset();
          } else {
            chunk->MaterializeSelection(&scratch);
          }
        }
        return Status::kSuccess;
      };
      const Status worker_run_st = RunExceptionSafe(
          [&]() -> Status {
            while (!stop.load(std::memory_order_acquire)) {
              if (const Status cancel_st = ctx_->CheckCancelled();
                  !cancel_st.ok()) {
                worker_statuses[worker_id] = cancel_st;
                stop.store(true, std::memory_order_release);
                break;
              }
              bool has_batch = false;
              if (parallel_pull) {
                batch.Reset();
                StatusOr<bool> next_or = stage->source->NextBatchParallel(
                    ctx_.get(), worker_id, &batch);
                if (!next_or.HasValue()) {
                  worker_statuses[worker_id] = next_or.GetStatus();
                  stop.store(true, std::memory_order_release);
                  break;
                }
                has_batch = next_or.Value();
                if (!has_batch) {
                  break;
                }
              } else {
                std::scoped_lock lock(source_mu);
                if (stop.load(std::memory_order_acquire)) {
                  break;
                }
                batch.Reset();
                StatusOr<bool> next_or =
                    stage->source->NextBatch(ctx_.get(), &batch);
                if (!next_or.HasValue()) {
                  worker_statuses[worker_id] = next_or.GetStatus();
                  stop.store(true, std::memory_order_release);
                  break;
                }
                has_batch = next_or.Value();
                if (!has_batch) {
                  stop.store(true, std::memory_order_release);
                  break;
                }
              }
              bool exhausted = false;
              const Status op_st = apply_local_ops(&batch, &exhausted);
              if (!op_st.ok()) {
                worker_statuses[worker_id] = op_st;
                stop.store(true, std::memory_order_release);
                break;
              }
              if (exhausted) {
                stop.store(true, std::memory_order_release);
              }
              if (batch.Empty()) {
                continue;
              }
              Status consume_st = Status::kSuccess;
              if (!enable_compaction) {
                consume_st = consume_worker(batch, false, 0);
              } else {
                const size_t threshold = compactor_ctrl.CurrentThresholdRows();
                if (threshold == 0 ||
                    (compact_buf.Empty() &&
                     (batch.Size() >= threshold ||
                      batch.Size() > kCompactionMaxPassThroughRows))) {
                  consume_st = consume_worker(batch, false, 0);
                } else {
                  if (!compact_buf.Empty() &&
                      (compact_buf.Size() + batch.Size() > kDefaultVectorSize ||
                       EstimateChunkMemoryBytes(compact_buf) >=
                           kCompactionMaxBufferedBytes)) {
                    consume_st = consume_worker(
                        compact_buf, compact_sources >= 2, pending_copy_ns);
                    compact_buf.Reset();
                    compact_sources = 0;
                    pending_copy_ns = 0;
                  }
                  if (consume_st.ok()) {
                    if (compact_buf.Empty()) {
                      if (batch.Size() >= threshold ||
                          batch.Size() > kCompactionMaxPassThroughRows) {
                        consume_st = consume_worker(batch, false, 0);
                      } else {
                        std::swap(compact_buf, batch);
                        compact_sources = 1;
                        pending_copy_ns = 0;
                      }
                    } else {
                      const auto ct0 = std::chrono::steady_clock::now();
                      compact_buf.AppendChunk(batch);
                      const auto cdt =
                          std::chrono::duration_cast<std::chrono::nanoseconds>(
                              std::chrono::steady_clock::now() - ct0)
                              .count();
                      pending_copy_ns +=
                          static_cast<uint64_t>(std::max<int64_t>(0, cdt));
                      ++compact_sources;
                    }
                    if (!compact_buf.Empty() &&
                        (compact_buf.Size() >= threshold ||
                         EstimateChunkMemoryBytes(compact_buf) >=
                             kCompactionMaxBufferedBytes)) {
                      consume_st = consume_worker(
                          compact_buf, compact_sources >= 2, pending_copy_ns);
                      compact_buf.Reset();
                      compact_sources = 0;
                      pending_copy_ns = 0;
                    }
                  }
                }
              }
              if (!consume_st.ok()) {
                worker_statuses[worker_id] = consume_st;
                stop.store(true, std::memory_order_release);
                break;
              }
            }
            if (worker_statuses[worker_id].ok() && !compact_buf.Empty()) {
              const Status flush_st = consume_worker(
                  compact_buf, compact_sources >= 2, pending_copy_ns);
              compact_buf.Reset();
              if (!flush_st.ok()) {
                worker_statuses[worker_id] = flush_st;
                stop.store(true, std::memory_order_release);
              }
            }
            return Status::kSuccess;
          },
          "pipeline stage worker out of memory");
      if (!worker_run_st.ok()) {
        worker_statuses[worker_id] = worker_run_st;
        stop.store(true, std::memory_order_release);
      }
    });
    RETURN_IF_FAIL(parallel_status);
    for (const Status& st : worker_statuses) {
      RETURN_IF_FAIL(st);
    }
    if (ctx_->grant.SpillRequested()) {
      RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get()));
      (void)ctx_->grant.ReleaseUnusedGrantForReclaim();
    }
  }

  RETURN_IF_FAIL(stage->sink->Combine(ctx_.get()));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, out_src,
                   stage->sink->Finalize(ctx_.get()));
  if (stage->output_binding != nullptr) {
    stage->output_binding->Bind(std::move(out_src));
  }
  if (graph_.capture_explain) {
    if (stage->id < stage_descriptions_.size() &&
        stage_descriptions_[stage->id].empty()) {
      stage_descriptions_[stage->id] = FormatStageDescription(*stage);
    }
    if (stage->id < stage_source_dumps_.size()) {
      ScopedRenderExecutor render_guard(this);
      std::ostringstream oss;
      RenderStageTree(stage->id, oss, /*indent=*/0, /*is_dump=*/true);
      stage_source_dumps_[stage->id] = oss.str();
    }
  }
  // Release upstream operators/source immediately so completed stage memory is
  // reclaimed before downstream stages begin.
  stage->operators.clear();
  stage->source.reset();
  stage->sink.reset();
  return Status::kSuccess;
}

Status PipelineExecutor::Initialize() {
  if (initialized_) {
    return Status::kSuccess;
  }
  // Publish initialization only after all stages open successfully.
  // NextBatch records any initialization failure as a sticky executor error.
  QueryMemoryGrant grant;
  if (pre_acquired_grant_.has_value()) {
    grant = std::move(*pre_acquired_grant_);
    pre_acquired_grant_.reset();
  } else if (graph_.estimated_grant_bytes > 0) {
    ASSIGN_OR_RETURN(QueryMemoryGrant, acquired,
                     QueryMemoryCoordinator::Global().AcquireGrant(
                         graph_.estimated_grant_bytes, graph_.min_grant_bytes));
    grant = std::move(acquired);
  }

  // Build the context first and derive the DOP from the very budget the
  // sinks will observe via ctx->OperatorBudgetBytes(). Using a separate
  // 64 MiB constant for an unlimited grant here made ComputeEffectiveDop
  // pick a worker count on a different scale from the real per-operator
  // budget (too many workers -> each requesting the whole pool -> OOM, or
  // too few -> lost parallelism).
  ctx_ = std::make_unique<PipelineContext>(txn_, std::move(grant));
  ctx_->subquery_executor = graph_.subquery_executor;

  const size_t min_dop_bytes = size_t{64} << 10;
  ctx_->permitted_dop = QueryMemoryGrant::ComputeEffectiveDop(
      graph_.requested_dop, ctx_->OperatorBudgetBytes(), min_dop_bytes);
  OocQueryScope ooc_scope(&ctx_->ooc_metrics);

  if (graph_.stages.empty()) {
    return StatusError(StatusCode::kRuntimeError,
                       "pipeline graph has no stages");
  }

  if (graph_.try_fused_root) {
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, source,
                     graph_.try_fused_root(*ctx_));
    graph_.try_fused_root = {};
    if (source) {
      stage_descriptions_.clear();
      pipeline_summary_cache_.clear();
      stage_descriptions_built_ = false;
      graph_.stages.clear();
      graph_.stages.emplace_back().source = std::move(source);
    }
  }

  const bool has_blocking_stage =
      graph_.stages.size() > 1 ||
      (!graph_.stages.empty() && graph_.stages.back().sink != nullptr);
  if (graph_.capture_explain && has_blocking_stage) {
    if (graph_.stages.size() > stage_source_dumps_.size()) {
      stage_source_dumps_.resize(graph_.stages.size());
    }
    if (graph_.stages.size() > stage_descriptions_.size()) {
      stage_descriptions_.resize(graph_.stages.size());
    }
  }

  // Saving Private Hash Join (PVLDB 2025, opt-in via
  // TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER=1): when 2+ concurrent hash joins share
  // a bounded pipeline grant (and no explicit per-op override is forced),
  // compute dynamic memory assignments A_1..A_N so smaller build sides stay
  // resident while preserving fair shares for non-join blocking sinks and
  // skipping static clamping if any join lacks a build-size estimate.
  if (ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
      !ctx_->grant.Unlimited() && JoinMemoryPlannerEnabled()) {
    std::vector<PipelineStage*> join_stages;
    std::vector<JoinMemoryDemand> demands;
    size_t other_blocking_sinks = 0;
    bool any_unknown_build_size = false;
    for (PipelineStage& stage : graph_.stages) {
      if (stage.sink == nullptr) {
        continue;
      }
      if (auto demand = stage.sink->ConcurrentJoinMemoryDemand();
          demand.has_value()) {
        if (demand->build_bytes == 0) {
          any_unknown_build_size = true;
        }
        join_stages.push_back(&stage);
        demands.push_back(*demand);
      } else {
        ++other_blocking_sinks;
      }
    }
    if (join_stages.size() >= 2 && !any_unknown_build_size) {
      const size_t granted = ctx_->grant.GrantedBytes();
      const size_t total_sinks = join_stages.size() + other_blocking_sinks;
      const size_t total_join_budget =
          other_blocking_sinks == 0
              ? granted
              : (granted / total_sinks) * join_stages.size();
      if (total_join_budget > 0) {
        const JoinMemoryAllocation alloc =
            AssignConcurrentJoinMemory(demands, total_join_budget);
        for (size_t k = 0;
             k < join_stages.size() && k < alloc.assigned_bytes.size(); ++k) {
          join_stages[k]->sink->SetPlannedMemoryBudget(alloc.assigned_bytes[k]);
        }
      }
    }
  }

  for (size_t i = 0; i + 1 < graph_.stages.size(); ++i) {
    RETURN_IF_FAIL(ExecuteBlockingStage(&graph_.stages[i]));
  }

  PipelineStage& root = graph_.stages.back();
  if (root.sink != nullptr) {
    auto binding = std::make_shared<DeferredPipelineSource>("RootSinkOutput");
    root.output_binding = binding;
    RETURN_IF_FAIL(ExecuteBlockingStage(&root));
    root_source_ = binding->Bound();
    root_ops_.clear();
  } else {
    root_source_ = root.source;
    root_ops_ = root.operators;
  }

  if (!root_source_) {
    return StatusError(StatusCode::kRuntimeError,
                       "pipeline root stage has null source");
  }
  RETURN_IF_FAIL(root_source_->Open(ctx_.get()));
  for (const auto& op : root_ops_) {
    RETURN_IF_FAIL(op->Open(ctx_.get()));
  }
  completed_metrics_ = ctx_->Snapshot();
  initialized_ = true;
  return Status::kSuccess;
}

size_t PipelineExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0 || GetStatus() != Status::kSuccess) {
    return 0;
  }
  size_t produced = 0;
  const Status batch_st = RunExceptionSafe(
      [&]() -> Status {
        if (!initialized_) {
          RETURN_IF_FAIL(Initialize());
        }
        if (root_exhausted_ || !root_source_) {
          return Status::kSuccess;
        }

        OocQueryScope ooc_scope(&ctx_->ooc_metrics);
        while (destination->Empty() && !root_exhausted_) {
          RETURN_IF_FAIL(ctx_->CheckCancelled());
          size_t fetch_rows = max_rows;
          for (const auto& op : root_ops_) {
            if (const auto demand = op->MaxInputDemand(); demand.has_value()) {
              fetch_rows = std::min(fetch_rows, *demand);
              break;
            }
            if (!op->IsRowPreserving()) {
              break;
            }
          }
          if (fetch_rows == 0) {
            root_exhausted_ = true;
            break;
          }
          root_batch_scratch_.Reset();
          ASSIGN_OR_RETURN(bool, has_next,
                           root_source_->NextBatch(
                               ctx_.get(), &root_batch_scratch_, fetch_rows));
          if (!has_next) {
            root_exhausted_ = true;
            break;
          }
          bool exhausted = false;
          RETURN_IF_FAIL(
              ApplyOperators(root_ops_, &root_batch_scratch_, &exhausted));
          if (exhausted) {
            root_exhausted_ = true;
          }
          if (!root_batch_scratch_.Empty()) {
            // Swap keeps destination's previous column storage in
            // `root_batch_scratch_` for the next `NextBatch` call.
            std::swap(*destination, root_batch_scratch_);
          }
        }
        if (root_exhausted_) {
          root_batch_scratch_ = DataChunk{};
          scratch_chunk_ = DataChunk{};
        }
        completed_metrics_ = ctx_->Snapshot();
        produced = destination->Size();
        return Status::kSuccess;
      },
      "pipeline NextBatch out of memory");
  if (!batch_st.ok()) {
    destination->Reset();
    root_batch_scratch_ = DataChunk{};
    scratch_chunk_ = DataChunk{};
    root_exhausted_ = true;
    if (ctx_ != nullptr) {
      completed_metrics_ = ctx_->Snapshot();
    }
    FailWith(batch_st);
    return 0;
  }
  return produced;
}

namespace {

bool OperatorsAllowRuntimeFilterPushdown(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) noexcept {
  return std::ranges::none_of(ops, [](const auto& op) {
    return op != nullptr && op->BlocksRuntimeFilterPushdown();
  });
}

}  // namespace

bool PipelineExecutor::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  if (root_source_ != nullptr) {
    return graph_.stages.size() <= 1 &&
           OperatorsAllowRuntimeFilterPushdown(root_ops_) &&
           root_source_->AttachRuntimeFilter(group, column, type);
  }
  if (graph_.stages.size() != 1) {
    return false;
  }
  PipelineStage& only = graph_.stages.front();
  if (only.sink != nullptr || !only.source ||
      !OperatorsAllowRuntimeFilterPushdown(only.operators)) {
    return false;
  }
  return only.source->AttachRuntimeFilter(group, column, type);
}

bool PipelineExecutor::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  if (root_source_ != nullptr) {
    return graph_.stages.size() <= 1 &&
           OperatorsAllowRuntimeFilterPushdown(root_ops_) &&
           root_source_->AttachCompositeRuntimeFilter(group, columns, types,
                                                      case_insensitive);
  }
  if (graph_.stages.size() != 1) {
    return false;
  }
  PipelineStage& only = graph_.stages.front();
  if (only.sink != nullptr || !only.source ||
      !OperatorsAllowRuntimeFilterPushdown(only.operators)) {
    return false;
  }
  return only.source->AttachCompositeRuntimeFilter(group, columns, types,
                                                   case_insensitive);
}

std::string PipelineExecutor::ExplainPipeline() const {
  EnsureStageDescriptions();
  const PipelineExecutionMetrics m = Metrics();
  std::ostringstream oss;
  for (const std::string& line : stage_descriptions_) {
    oss << line << "\n";
  }
  oss << "Pipeline: stages=" << stage_descriptions_.size()
      << " dop=" << m.effective_dop << " granted=" << m.granted_bytes
      << "B op_budget=" << m.operator_budget_bytes
      << "B grant_wait_ms=" << m.grant_wait_ms
      << " legacy_source_ms=" << m.legacy_source_ms;
  return oss.str();
}

PipelineExecutionMetrics PipelineExecutor::Metrics() const {
  if (ctx_ != nullptr) {
    return ctx_->Snapshot();
  }
  return completed_metrics_;
}

uint64_t PipelineExecutor::CompactedFlushCountForTest() noexcept {
  return g_compacted_flushes.load(std::memory_order_relaxed);
}

void PipelineExecutor::ResetCompactedFlushCountForTest() noexcept {
  g_track_compacted_flushes.store(true, std::memory_order_relaxed);
  g_compacted_flushes.store(0, std::memory_order_relaxed);
}

void PipelineExecutor::SetTrackCompactedFlushesForTest(bool enabled) noexcept {
  g_track_compacted_flushes.store(enabled, std::memory_order_relaxed);
}

void PipelineExecutor::RenderStageTree(size_t stage_idx, std::ostream& out,
                                       int indent, bool is_dump) const {
  if (stage_idx >= graph_.stages.size()) {
    return;
  }
  auto pad = [](int n) {
    return std::string(static_cast<size_t>(std::max(0, n)), ' ');
  };
  if (is_dump && stage_idx < stage_source_dumps_.size() &&
      !stage_source_dumps_[stage_idx].empty()) {
    const std::string& text = stage_source_dumps_[stage_idx];
    size_t pos = 0;
    while (pos < text.size()) {
      const size_t nl = text.find('\n', pos);
      const size_t len =
          (nl == std::string::npos) ? (text.size() - pos) : (nl - pos);
      out << pad(indent) << std::string_view(text.data() + pos, len) << '\n';
      if (nl != std::string::npos) {
        pos = nl + 1;
      } else {
        break;
      }
    }
    return;
  }
  const PipelineStage& stage = graph_.stages[stage_idx];
  int cur_indent = indent;
  if (stage.sink != nullptr) {
    if (is_dump) {
      stage.sink->DumpExplain(out, cur_indent);
    } else {
      stage.sink->Explain(out, cur_indent);
    }
    cur_indent += 2;
  }
  for (size_t i = stage.operators.size(); i > 0; --i) {
    if (is_dump) {
      stage.operators[i - 1]->DumpExplain(out, cur_indent);
    } else {
      stage.operators[i - 1]->Explain(out, cur_indent);
    }
    cur_indent += 2;
  }
  const std::shared_ptr<PipelineSource>& src =
      (stage_idx + 1 == graph_.stages.size() && root_source_) ? root_source_
                                                              : stage.source;
  if (const auto* deferred =
          dynamic_cast<const DeferredPipelineSource*>(src.get())) {
    if (deferred->UpstreamStageId().has_value()) {
      RenderStageTree(*deferred->UpstreamStageId(), out, cur_indent, is_dump);
      return;
    }
    if (is_dump) {
      deferred->DumpExplain(out, cur_indent);
    } else {
      deferred->Explain(out, cur_indent);
    }
    return;
  }
  if (src != nullptr) {
    std::ostringstream src_oss;
    if (is_dump) {
      src->DumpExplain(src_oss, 0);
    } else {
      src->Explain(src_oss, 0);
    }
    WriteIndentedLines(out, cur_indent, src_oss.str());
    return;
  }
  if (stage_idx < stage_source_dumps_.size() &&
      !stage_source_dumps_[stage_idx].empty()) {
    WriteIndentedLines(out, cur_indent, stage_source_dumps_[stage_idx]);
  }
}

const std::string& PipelineExecutor::PlanExplainText() const {
  if (!graph_.plan_explain_text.empty() || !graph_.plan_explain_producer) {
    return graph_.plan_explain_text;
  }
  std::call_once(plan_explain_once_, [this] {
    lazy_plan_explain_text_ = graph_.plan_explain_producer();
  });
  return lazy_plan_explain_text_;
}

void PipelineExecutor::Dump(std::ostream& output, int indent) const {
  EnsureStageDescriptions();
  ScopedRenderExecutor render_guard(this);
  indent = std::max(0, indent);
  const std::string pad(static_cast<size_t>(indent), ' ');
  if (!graph_.stages.empty()) {
    std::ostringstream tree;
    RenderStageTree(graph_.stages.size() - 1, tree, indent, /*is_dump=*/true);
    output << tree.str();
    if (!tree.str().empty() && tree.str().back() != '\n') {
      output << '\n';
    }
  }
  const PipelineExecutionMetrics m = Metrics();
  output << pad << "Pipeline: " << pipeline_summary_cache_
         << " dop=" << m.effective_dop << " granted=" << m.granted_bytes
         << "B op_budget=" << m.operator_budget_bytes
         << "B spill_bytes=" << m.ooc.spill_bytes
         << "B grant_wait_ms=" << m.grant_wait_ms
         << " legacy_source_ms=" << m.legacy_source_ms;
}

void PipelineExecutor::Explain(std::ostream& output, int indent) const {
  ScopedRenderExecutor render_guard(this);
  indent = std::max(0, indent);
  const std::string& plan_text = PlanExplainText();
  if (!plan_text.empty()) {
    output << plan_text;
    return;
  }
  if (!graph_.stages.empty()) {
    RenderStageTree(graph_.stages.size() - 1, output, indent,
                    /*is_dump=*/false);
    return;
  }
  Dump(output, indent);
}

void DropSpillSegments(SpillStore* store,
                       std::vector<SpillSegmentId>* segs) noexcept {
  if (store != nullptr && segs != nullptr) {
    for (SpillSegmentId seg : *segs) {
      if (seg != kInvalidSpillSegmentId) {
        store->DropSegment(seg);
      }
    }
    segs->clear();
  }
}

void WriteIndentedLines(std::ostream& out, int indent, std::string_view text) {
  if (text.empty()) {
    return;
  }
  const std::string prefix(static_cast<size_t>(std::max(0, indent)), ' ');
  size_t pos = 0;
  while (pos < text.size()) {
    const size_t nl = text.find('\n', pos);
    const size_t len =
        (nl == std::string::npos) ? (text.size() - pos) : (nl - pos);
    out << prefix << text.substr(pos, len) << '\n';
    if (nl == std::string::npos) {
      break;
    }
    pos = nl + 1;
  }
}

Status OpenStreamChain(
    PipelineContext* ctx, const std::shared_ptr<PipelineSource>& src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  if (src != nullptr) {
    RETURN_IF_FAIL(src->Open(ctx));
  }
  for (const auto& op : ops) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  return Status::kSuccess;
}

StatusOr<bool> PullStreamChunk(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, DataChunk* out,
    size_t max_rows, bool* stream_eof,
    std::optional<size_t> parallel_worker_id) {
  out->Reset();
  if (*stream_eof || src == nullptr) {
    *stream_eof = true;
    return false;
  }
  while (true) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    DataChunk cur;
    ASSIGN_OR_RETURN(
        bool, got,
        parallel_worker_id.has_value()
            ? src->NextBatchParallel(ctx, *parallel_worker_id, &cur, max_rows)
            : src->NextBatch(ctx, &cur, max_rows));
    if (!got || cur.Empty()) {
      *stream_eof = true;
      return false;
    }
    DataChunk next;
    for (const auto& op : ops) {
      if (cur.Empty()) {
        break;
      }
      if (op->IsPassThrough()) {
        continue;
      }
      next.Reset();
      bool op_exhausted = false;
      bool passed_through = false;
      RETURN_IF_FAIL(op->ProcessPassThrough(ctx, cur, &next, &op_exhausted,
                                            &passed_through));
      if (!passed_through) {
        std::swap(cur, next);
      }
      if (op_exhausted) {
        *stream_eof = true;
      }
    }
    if (!cur.Empty()) {
      *out = std::move(cur);
      return true;
    }
    if (*stream_eof) {
      return false;
    }
  }
}

void DumpStreamChain(
    std::ostream& out, int indent, bool is_dump,
    const std::shared_ptr<const PipelineSource>& src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  for (const auto& op : std::views::reverse(ops)) {
    if (is_dump) {
      op->DumpExplain(out, indent);
    } else {
      op->Explain(out, indent);
    }
  }
  if (src != nullptr) {
    if (is_dump) {
      src->DumpExplain(out, indent);
    } else {
      src->Explain(out, indent);
    }
  }
}

void CaptureSourceDumpSnapshot(const std::weak_ptr<PipelineSource>& weak_src,
                               std::string* snapshot_out) {
  if (snapshot_out == nullptr) {
    return;
  }
  if (const std::shared_ptr<PipelineSource> src = weak_src.lock()) {
    std::ostringstream oss;
    src->DumpExplain(oss, 0);
    *snapshot_out = oss.str();
  }
}

void RenderSourceOrSnapshot(std::ostream& out, int indent, bool is_dump,
                            const std::weak_ptr<PipelineSource>& weak_src,
                            std::string_view snapshot,
                            const std::shared_ptr<PipelineSource>& direct_src) {
  const std::shared_ptr<PipelineSource> src =
      direct_src != nullptr ? direct_src : weak_src.lock();
  if (src != nullptr) {
    std::ostringstream oss;
    if (is_dump) {
      src->DumpExplain(oss, 0);
    } else {
      src->Explain(oss, 0);
    }
    WriteIndentedLines(out, indent, oss.str());
    return;
  }
  WriteIndentedLines(out, indent, snapshot);
}

void RenderStreamTreeDirect(
    std::ostream& out, int indent, bool is_dump,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops,
    const std::weak_ptr<PipelineSource>& weak_src, std::string_view snapshot,
    const std::shared_ptr<PipelineSource>& direct_src) {
  int cur = indent;
  for (size_t i = ops.size(); i > 0; --i) {
    if (is_dump) {
      ops[i - 1]->DumpExplain(out, cur);
    } else {
      ops[i - 1]->Explain(out, cur);
    }
    cur += 2;
  }
  RenderSourceOrSnapshot(out, cur, is_dump, weak_src, snapshot, direct_src);
}

void AppendCombinedRowToChunk(DataChunk* out, const Row& left, const Row& right,
                              const RowPosition& pos) {
  const size_t left_cols = left.Count();
  const size_t right_cols = right.Count();
  const size_t total_cols = left_cols + right_cols;
  if (out->Empty() || out->ColumnCount() != total_cols) {
    out->Append(left + right, pos);
    return;
  }
  const size_t row_idx = out->Size();
  for (size_t i = 0; i < left_cols; ++i) {
    const Value& v = left[i];
    out->ColumnAt(i).Append(v);
    out->MutableZoneMapAt(i)->Add(v);
  }
  for (size_t i = 0; i < right_cols; ++i) {
    const Value& v = right[i];
    out->ColumnAt(left_cols + i).Append(v);
    out->MutableZoneMapAt(left_cols + i)->Add(v);
  }
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

void AppendNullPaddedRowToChunk(DataChunk* out, const Row& present,
                                size_t null_width, bool null_on_left,
                                const RowPosition& pos) {
  const size_t total_cols = present.Count() + null_width;
  if (out->Empty() || out->ColumnCount() != total_cols) {
    const Row nulls{std::vector<Value>(null_width)};
    out->Append(null_on_left ? (nulls + present) : (present + nulls), pos);
    return;
  }
  const size_t row_idx = out->Size();
  const Value null_val;
  const size_t present_offset = null_on_left ? null_width : 0;
  const size_t null_offset = null_on_left ? 0 : present.Count();
  for (size_t i = 0; i < null_width; ++i) {
    out->ColumnAt(null_offset + i).Append(null_val);
    out->MutableZoneMapAt(null_offset + i)->Add(null_val);
  }
  for (size_t i = 0; i < present.Count(); ++i) {
    const Value& v = present[i];
    out->ColumnAt(present_offset + i).Append(v);
    out->MutableZoneMapAt(present_offset + i)->Add(v);
  }
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

void PackRowSpanToDataChunk(const Schema& output_schema, std::span<Row> slice,
                            DataChunk* out) {
  const size_t count = slice.size();
  out->Initialize(output_schema, count);
  std::array<int64_t, kDefaultVectorSize> int_buf{};
  std::array<double, kDefaultVectorSize> dbl_buf{};
  std::array<uint8_t, kDefaultVectorSize> null_buf{};
  const size_t ncols = output_schema.ColumnCount();
  for (size_t c = 0; c < ncols; ++c) {
    ColumnVector& dst = out->ColumnAt(c);
    ZoneMap* zm = out->MutableZoneMapAt(c);
    const ValueType dst_t = dst.Type();
    if ((dst_t == ValueType::kInt64 && !dst.IsUnsigned()) ||
        dst_t == ValueType::kDate) {
      bool all_match = true;
      bool any_valid = false;
      bool any_null = false;
      for (size_t i = 0; i < count; ++i) {
        const Value& v = slice[i][c];
        if (v.IsNull()) {
          null_buf[i] = 1U;
          int_buf[i] = 0;
          any_null = true;
        } else if (v.type == dst_t && !v.IsUnsigned()) {
          null_buf[i] = 0U;
          int_buf[i] = v.value.int_value;
          any_valid = true;
        } else {
          all_match = false;
          break;
        }
      }
      if (all_match) {
        if (!any_valid) {
          dst.AppendNullBatch(count, zm);
        } else {
          dst.AppendIntBatch(dst_t, false, int_buf.data(),
                             any_null ? null_buf.data() : nullptr, count, zm);
        }
        continue;
      }
    } else if (dst_t == ValueType::kDouble) {
      bool all_match = true;
      bool any_valid = false;
      bool any_null = false;
      for (size_t i = 0; i < count; ++i) {
        const Value& v = slice[i][c];
        if (v.IsNull()) {
          null_buf[i] = 1U;
          dbl_buf[i] = 0.0;
          any_null = true;
        } else if (v.type == ValueType::kDouble) {
          null_buf[i] = 0U;
          dbl_buf[i] = v.value.double_value;
          any_valid = true;
        } else {
          all_match = false;
          break;
        }
      }
      if (all_match) {
        if (!any_valid) {
          dst.AppendNullBatch(count, zm);
        } else {
          dst.AppendDoubleBatch(
              dbl_buf.data(), any_null ? null_buf.data() : nullptr, count, zm);
        }
        continue;
      }
    }
    for (size_t i = 0; i < count; ++i) {
      const Value& v = slice[i][c];
      if (v.IsNull()) {
        zm->AddNull();
      } else {
        zm->Add(v);
      }
      dst.Append(std::move(slice[i].values_[c]));
    }
  }
  out->CommitBatchAppend(count);
}

}  // namespace tinylamb
