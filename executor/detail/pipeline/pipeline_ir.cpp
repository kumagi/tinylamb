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
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/statement.hpp"

namespace tinylamb {

PipelineContext::PipelineContext(TransactionContext* txn_in,
                                 QueryMemoryGrant grant_in, size_t dop_in,
                                 SpillStoreOptions spill_options)
    : spill_store(std::move(spill_options)),
      txn(txn_in),
      permitted_dop(std::max<size_t>(1, dop_in)),
      grant(std::move(grant_in)) {}

size_t PipelineContext::OperatorBudgetBytes(size_t b_min) const noexcept {
  const size_t override_bytes =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (override_bytes > 0) {
    return b_min > 0 ? std::max(override_bytes, b_min) : override_bytes;
  }
  if (!grant.Unlimited()) {
    return grant.OperatorBudgetBytes(b_min);
  }
  // Unlimited grants still take a 1/(4 * active) slice of the query pool
  // so concurrent OOC sinks cannot each buffer up to the entire pool.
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
  m.subquery_cache_hits = subquery_cache_hits.load(std::memory_order_relaxed);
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

bool StreamingExecutorSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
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
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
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

using SrcPtr = std::shared_ptr<PipelineSource>;
using OpPtr = std::shared_ptr<PipelineOperator>;
using OpVec = std::vector<OpPtr>;

thread_local const PipelineExecutor* tl_render_executor = nullptr;

std::string PadIndent(int indent) {
  std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  return pad;
}

template <typename Node>
void ExplainOrDump(const Node& node, std::ostream& out, int indent,
                   bool is_dump) {
  if (is_dump) {
    node.DumpExplain(out, indent);
  } else {
    node.Explain(out, indent);
  }
}

void RenderExecutorExplain(const Executor& exec, std::string_view label,
                           std::ostream& out, int indent, bool is_dump) {
  indent = std::max(0, indent);
  if (exec) {
    if (is_dump) {
      exec->Dump(out, indent);
    } else {
      exec->Explain(out, indent);
    }
  } else {
    out << PadIndent(indent) << label << "\n";
  }
}

StatusOr<bool> PullExecutorBatch(const Executor& exec,
                                 PipelineContext* legacy_ctx, DataChunk* out,
                                 size_t max_rows, const char* null_err) {
  if (!exec) {
    out->Reset();
    return StatusError(StatusCode::kRuntimeError, null_err);
  }
  const auto t0 = legacy_ctx != nullptr
                      ? std::chrono::steady_clock::now()
                      : std::chrono::steady_clock::time_point{};
  const size_t n = exec->NextBatch(out, max_rows);
  if (legacy_ctx != nullptr) {
    const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - t0)
                        .count();
    legacy_ctx->legacy_source_ns.fetch_add(
        static_cast<uint64_t>(std::max<int64_t>(1, dt)),
        std::memory_order_relaxed);
  }
  if (exec->GetStatus() != Status::kSuccess) {
    return exec->GetStatus();
  }
  return n != 0;
}

std::string FormatStageDescription(const PipelineStage& s) {
  std::string out;
  out.reserve(96);
  out.append("Stage ").append(std::to_string(s.id));
  if (!s.name.empty()) {
    out.append(" (").append(s.name).push_back(')');
  }
  out.append(": ");
  if (s.source) {
    out.append(s.source->Describe());
  }
  for (const auto& op : s.operators) {
    if (op) {
      out.append(" -> ").append(op->Describe());
    }
  }
  out.append(" -> ").append(s.sink ? s.sink->Describe() : "Output");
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

Status ApplyOperatorChain(PipelineContext* ctx, const OpVec& ops,
                          DataChunk* chunk, DataChunk* scratch, bool* exhausted,
                          bool materialize_selection = true) {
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
          op->ProcessInPlaceSelection(ctx, chunk, exhausted, &handled));
      if (handled) {
        continue;
      }
    }
    if (chunk->HasSelection()) {
      chunk->MaterializeSelection(scratch);
    }
    bool passed_through = false;
    scratch->Reset();
    RETURN_IF_FAIL(op->ProcessPassThrough(ctx, *chunk, scratch, exhausted,
                                          &passed_through));
    if (!passed_through) {
      // Swap so `scratch` retains allocated column storage across calls.
      std::swap(*chunk, *scratch);
      scratch->Reset();
    }
  }
  if (chunk->HasSelection()) {
    if (chunk->Empty()) {
      chunk->Reset();
    } else if (materialize_selection) {
      chunk->MaterializeSelection(scratch);
    }
  }
  return Status::kSuccess;
}

Status ConsumeStageBatch(PipelineContext* ctx, PipelineSink* sink,
                         size_t worker_id, bool single_worker,
                         const DataChunk& chunk) {
  RETURN_IF_FAIL(sink->Consume(ctx, worker_id, chunk));
  if (ctx->grant.SpillRequested()) {
    RETURN_IF_FAIL(single_worker ? sink->OnSpillRequested(ctx)
                                 : sink->OnSpillRequested(ctx, worker_id));
    const size_t min_retain =
        ctx->grant.GrantedBytes() >= (size_t{8} << 20)
            ? std::max<size_t>(size_t{2} << 20, sink->MinWorkerBudgetBytes())
            : std::max<size_t>(size_t{64} << 10, sink->MinWorkerBudgetBytes());
    (void)ctx->grant.ReleaseUnusedGrantForReclaim(min_retain);
  }
  return Status::kSuccess;
}

StatusOr<std::vector<OpVec>> BuildWorkerOpChains(PipelineContext* ctx,
                                                 const OpVec& ops, size_t dop) {
  std::vector<OpVec> worker_ops(dop);
  for (const auto& op : ops) {
    bool opened_shared = false;
    for (size_t w = 0; w < dop; ++w) {
      if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
          cloned != nullptr) {
        OpPtr shared_clone(std::move(cloned));
        RETURN_IF_FAIL(shared_clone->Open(ctx));
        worker_ops[w].push_back(std::move(shared_clone));
      } else {
        if (!opened_shared) {
          RETURN_IF_FAIL(op->Open(ctx));
          opened_shared = true;
        }
        worker_ops[w].push_back(op);
      }
    }
  }
  return worker_ops;
}

size_t ComputeStageDop(PipelineContext* ctx, const PipelineStage& stage) {
  const bool all_ops_parallel = std::ranges::all_of(
      stage.operators,
      [](const auto& op) { return op != nullptr && op->IsParallelSafe(); });
  if (ctx->permitted_dop <= 1 || !stage.sink->SupportsParallelConsume() ||
      !all_ops_parallel) {
    return 1;
  }
  const size_t min_dop_bytes =
      std::max<size_t>(size_t{64} << 10, stage.sink->MinWorkerBudgetBytes());
  size_t budget = ctx->OperatorBudgetBytes();
  if (ctx->grant.GrantedBytes() > 0) {
    const size_t rem =
        ctx->grant.GrantedBytes() > ctx->grant.UsedBytes()
            ? (ctx->grant.GrantedBytes() - ctx->grant.UsedBytes())
            : 0;
    budget = std::min(budget, rem);
  }
  if (stage.source != nullptr && stage.source->RequiresBufferMemoryGrant()) {
    budget /= 2;
  }
  size_t dop = QueryMemoryGrant::ComputeEffectiveDop(ctx->permitted_dop, budget,
                                                     min_dop_bytes);
  if (dop <= 1) {
    return dop;
  }
  const std::optional<size_t> max_w = stage.source->MaxParallelWorkers(ctx);
  if (max_w.has_value()) {
    dop = std::min(dop, std::max<size_t>(1, *max_w));
  }
  if (dop <= 1) {
    return dop;
  }
  const std::optional<uint64_t> est_rows =
      stage.source->EstimatedRowCount().has_value()
          ? stage.source->EstimatedRowCount()
          : (stage.estimated_input_rows.has_value()
                 ? stage.estimated_input_rows
                 : stage.source->TryExactUnfilteredRowCount(ctx));
  if (est_rows.has_value()) {
    // 0-row estimate with >1 morsels means missing stats, not an empty input.
    const bool zero_est_with_parallel_work =
        *est_rows == 0 && max_w.has_value() && *max_w > 1;
    constexpr uint64_t kRowsPerWorker = 1024;
    if (!zero_est_with_parallel_work &&
        *est_rows < static_cast<uint64_t>(dop) * kRowsPerWorker) {
      dop = std::max<size_t>(
          1, static_cast<size_t>((*est_rows + kRowsPerWorker - 1) /
                                 kRowsPerWorker));
    }
  }
  return dop;
}

bool OperatorsAllowRuntimeFilterPushdown(const OpVec& ops) noexcept {
  return std::ranges::none_of(ops, [](const auto& op) {
    return op != nullptr && op->BlocksRuntimeFilterPushdown();
  });
}

PipelineSource* RuntimeFilterTarget(const PipelineGraph& graph,
                                    const SrcPtr& root_source,
                                    const OpVec& root_ops) noexcept {
  if (root_source != nullptr) {
    return (graph.stages.size() <= 1 &&
            OperatorsAllowRuntimeFilterPushdown(root_ops))
               ? root_source.get()
               : nullptr;
  }
  if (graph.stages.size() != 1) {
    return nullptr;
  }
  const PipelineStage& only = graph.stages.front();
  if (only.sink != nullptr || !only.source ||
      !OperatorsAllowRuntimeFilterPushdown(only.operators)) {
    return nullptr;
  }
  return only.source.get();
}

}  // namespace

Status DeferredPipelineSource::RequireBound(const char* action) const {
  if (!bound_) {
    return StatusError(
        StatusCode::kRuntimeError,
        std::string("DeferredPipelineSource ") + action + " before Finalize");
  }
  return Status::kSuccess;
}

Status DeferredPipelineSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(RequireBound("opened"));
  return bound_->Open(ctx);
}

Status DeferredPipelineSource::Reset(PipelineContext* ctx) {
  RETURN_IF_FAIL(RequireBound("reset"));
  return bound_->Reset(ctx);
}

StatusOr<bool> DeferredPipelineSource::NextBatch(PipelineContext* ctx,
                                                 DataChunk* out,
                                                 size_t max_rows) {
  RETURN_IF_FAIL(RequireBound("read"));
  return bound_->NextBatch(ctx, out, max_rows);
}

Status DeferredPipelineSource::OpenParallel(PipelineContext* ctx,
                                            size_t worker_count) {
  RETURN_IF_FAIL(RequireBound("opened"));
  return bound_->OpenParallel(ctx, worker_count);
}

StatusOr<bool> DeferredPipelineSource::NextBatchParallel(PipelineContext* ctx,
                                                         size_t worker_id,
                                                         DataChunk* out,
                                                         size_t max_rows) {
  RETURN_IF_FAIL(RequireBound("read"));
  return bound_->NextBatchParallel(ctx, worker_id, out, max_rows);
}

void DeferredPipelineSource::DumpExplain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (tl_render_executor != nullptr && upstream_stage_id_.has_value()) {
    tl_render_executor->RenderStageTree(*upstream_stage_id_, out, indent, true);
    return;
  }
  out << PadIndent(indent) << Describe() << "\n";
}

void DeferredPipelineSource::Explain(std::ostream& out, int indent) const {
  indent = std::max(0, indent);
  if (tl_render_executor != nullptr && upstream_stage_id_.has_value()) {
    tl_render_executor->RenderStageTree(*upstream_stage_id_, out, indent,
                                        false);
    return;
  }
  out << PadIndent(indent) << Describe() << "\n";
}

StatusOr<bool> StreamingExecutorSource::NextBatch(PipelineContext* /*ctx*/,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  return PullExecutorBatch(exec_, nullptr, out, max_rows,
                           "StreamingExecutorSource has null executor");
}

void StreamingExecutorSource::DumpExplain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, true);
}

void StreamingExecutorSource::Explain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, false);
}

StatusOr<bool> LegacySource::NextBatch(PipelineContext* ctx, DataChunk* out,
                                       size_t max_rows) {
  return PullExecutorBatch(exec_, ctx, out, max_rows,
                           "LegacySource has null executor");
}

void LegacySource::DumpExplain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, true);
}

void LegacySource::Explain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, false);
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
  root_worker_ops_.clear();
  root_prefetch_chunks_.clear();
  root_batch_scratch_ = DataChunk{};
  scratch_chunk_ = DataChunk{};
  graph_.stages.clear();
  graph_.shared_cte_states.clear();
  ctx_.reset();
}

Status PipelineExecutor::ApplyOperators(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, DataChunk* chunk,
    bool* exhausted) {
  return ApplyOperatorChain(ctx_.get(), ops, chunk, &scratch_chunk_, exhausted);
}

class PipelineEvaluationContext final : public EvaluationContext {
 public:
  explicit PipelineEvaluationContext(PipelineContext* ctx) noexcept
      : ctx_(ctx) {}
  ~PipelineEvaluationContext() override { FlushHits(); }

  void FlushHits() noexcept {
    if (ctx_ != nullptr && local_cache_hits_ > 0) {
      ctx_->subquery_cache_hits.fetch_add(local_cache_hits_,
                                          std::memory_order_relaxed);
      local_cache_hits_ = 0;
    }
  }

  StatusOr<std::vector<Value>> RunSubquery(const SelectStatement& statement,
                                           const Row* outer_row) override {
    ASSIGN_OR_RETURN(SubqueryResult, res,
                     RunSubqueryWithSchema(statement, outer_row, nullptr));
    return std::move(res.values);
  }

  StatusOr<SubqueryResult> RunSubqueryWithSchema(
      const SelectStatement& statement, const Row* outer_row,
      const Schema* outer_schema) override {
    if (ctx_ == nullptr || !ctx_->subquery_executor || ctx_->txn == nullptr) {
      return StatusError(StatusCode::kRuntimeError,
                         "query expression requires subquery executor");
    }
    relational_detail::Scope outer_scope;
    const relational_detail::Scope* outer_ptr = nullptr;
    if (outer_row != nullptr && outer_schema != nullptr) {
      outer_scope.row = outer_row;
      outer_scope.schema = outer_schema;
      outer_ptr = &outer_scope;
    }
    std::string cache_key;
    bool can_cache = false;
    if (!relational_detail::StatementContainsVolatileFunction(statement)) {
      const auto make_key = [&]() -> std::optional<std::string> {
        std::string key;
        const auto ptr_val = reinterpret_cast<uintptr_t>(&statement);
        key.append(reinterpret_cast<const char*>(&ptr_val), sizeof(ptr_val));
        if (outer_row == nullptr || outer_schema == nullptr) {
          return key;
        }
        std::unordered_set<std::string> inner_rels;
        std::unordered_set<std::string> inner_cols;
        for (const auto& s : statement.Sources()) {
          if (!s.alias.empty()) {
            inner_rels.insert(AsciiToLower(s.alias));
          }
          if (!s.table.empty()) {
            inner_rels.insert(AsciiToLower(s.table));
            if (auto tbl = ctx_->txn->GetTable(s.table);
                tbl.HasValue() && tbl.Value()) {
              const Schema& sc = tbl.Value()->GetSchema();
              for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
                inner_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
              }
            }
          }
          if (s.query) {
            for (const auto& ne : s.query->SelectList()) {
              if (!ne.name.empty()) {
                inner_cols.insert(AsciiToLower(ne.name));
              }
            }
          }
          if (!s.offset_alias.empty()) {
            inner_rels.insert(AsciiToLower(s.offset_alias));
            inner_cols.insert(AsciiToLower(s.offset_alias));
          }
        }
        std::vector<slot_t> outer_slots;
        auto add_outer_match = [&](const ColumnName& cn) {
          auto find_slot = [&](const ColumnName& probe) -> int {
            const int exact = outer_schema->Offset(probe);
            if (exact >= 0 && static_cast<size_t>(exact) < outer_row->Count()) {
              return exact;
            }
            for (slot_t i = 0; i < outer_schema->ColumnCount(); ++i) {
              if (i >= outer_row->Count()) {
                break;
              }
              const ColumnName& sc = outer_schema->GetColumn(i).Name();
              if (AsciiToLower(sc.name) != AsciiToLower(probe.name)) {
                continue;
              }
              if (probe.schema.empty() ||
                  AsciiToLower(sc.schema) == AsciiToLower(probe.schema) ||
                  AsciiToLower(outer_schema->Name()) ==
                      AsciiToLower(probe.schema)) {
                return static_cast<int>(i);
              }
            }
            return -1;
          };
          int off = find_slot(cn);
          if (off < 0) {
            if (const size_t dot = cn.name.find('.');
                dot != std::string::npos) {
              off = find_slot(ColumnName(cn.schema, cn.name.substr(0, dot)));
            }
          }
          if (off < 0 && !cn.schema.empty()) {
            off = find_slot(ColumnName("", cn.schema));
          }
          if (off >= 0) {
            outer_slots.push_back(static_cast<slot_t>(off));
          } else if (cn.schema.empty() && !cn.name.empty()) {
            const std::string low = AsciiToLower(cn.name);
            for (slot_t i = 0; i < outer_schema->ColumnCount(); ++i) {
              const ColumnName& sc = outer_schema->GetColumn(i).Name();
              if (AsciiToLower(sc.schema) == low ||
                  AsciiToLower(outer_schema->Name()) == low) {
                outer_slots.push_back(i);
              }
            }
          }
        };
        auto scan_stmt = [&](auto&& self_s, const SelectStatement& st) -> void {
          auto scan_expr = [&](auto&& self_e, const Expression& e) -> void {
            if (!e) {
              return;
            }
            if (e->Type() == TypeTag::kColumnValue) {
              const ColumnName& cn = e->AsColumnValue().GetColumnName();
              if (!cn.schema.empty() &&
                  inner_rels.contains(AsciiToLower(cn.schema))) {
                return;
              }
              if (cn.schema.empty() &&
                  inner_cols.contains(AsciiToLower(cn.name))) {
                return;
              }
              add_outer_match(cn);
              return;
            }
            if (e->Type() == TypeTag::kQueryExp) {
              const auto& qe = e->AsQueryExpression();
              self_e(self_e, qe.Test());
              if (qe.Query()) {
                self_s(self_s, *qe.Query());
              }
              return;
            }
            for (const auto& c : ExpressionChildren(e)) {
              self_e(self_e, c);
            }
          };
          for (const auto& it : st.SelectList()) {
            scan_expr(scan_expr, it.expression);
          }
          scan_expr(scan_expr, st.WhereClause());
          scan_expr(scan_expr, st.Having());
          scan_expr(scan_expr, st.Qualify());
          for (const auto& g : st.GroupBy()) {
            scan_expr(scan_expr, g);
          }
          for (const auto& o : st.OrderBy()) {
            scan_expr(scan_expr, o.expression);
          }
          for (const auto& s : st.Sources()) {
            if (!s.unnest && !s.query && !s.table.empty()) {
              if (const size_t dot = s.table.find('.');
                  dot != std::string::npos) {
                const std::string head = s.table.substr(0, dot);
                const std::string rest = s.table.substr(dot + 1);
                const size_t dot2 = rest.find('.');
                const std::string seg1 =
                    dot2 == std::string::npos ? rest : rest.substr(0, dot2);
                add_outer_match(ColumnName(head, seg1));
                add_outer_match(ColumnName("", head));
              }
            }
            scan_expr(scan_expr, s.join_condition);
            scan_expr(scan_expr, s.unnest);
            if (s.query) {
              self_s(self_s, *s.query);
            }
          }
          for (const auto& br : st.UnionAll()) {
            if (br) {
              self_s(self_s, *br);
            }
          }
          for (const auto& [cte_n, cte_b] : st.WithQueries()) {
            (void)cte_n;
            if (cte_b) {
              self_s(self_s, *cte_b);
            }
          }
        };
        scan_stmt(scan_stmt, statement);
        std::sort(outer_slots.begin(), outer_slots.end());
        outer_slots.erase(std::unique(outer_slots.begin(), outer_slots.end()),
                          outer_slots.end());
        Encoder enc(key);
        for (slot_t off : outer_slots) {
          enc << off << (*outer_row)[static_cast<size_t>(off)];
        }
        return key;
      };
      if (auto k = make_key()) {
        cache_key = std::move(*k);
        can_cache = true;
        if (const auto it = subquery_cache_.find(cache_key);
            it != subquery_cache_.end()) {
          ++local_cache_hits_;
          if (local_cache_hits_ >= 64) {
            FlushHits();
          }
          return it->second;
        }
      }
    }
    ASSIGN_OR_RETURN(
        relational_detail::Relation, rel,
        ctx_->subquery_executor(*ctx_->txn, statement, outer_ptr, {}));
    SubqueryResult out;
    out.column_count = rel.schema.ColumnCount();
    const bool as_struct = statement.AsStruct();
    if (!as_struct && rel.schema.ColumnCount() == 1) {
      const ValueType t = rel.schema.GetColumn(0).Type();
      if (t == ValueType::kInt64) {
        out.element_type_hint = "INT64";
      } else if (t == ValueType::kDouble) {
        out.element_type_hint = "FLOAT64";
      } else if (t == ValueType::kVarChar) {
        out.element_type_hint = "STRING";
      } else if (t == ValueType::kDate) {
        out.element_type_hint = "DATE";
      }
    }
    RETURN_IF_FAIL(rel.ForEachRow([&](const Row& r) {
      const bool already_packed_struct =
          as_struct && r.Count() == 1 && r[0].IsStruct();
      if (r.Count() > 1 || (as_struct && !already_packed_struct)) {
        std::vector<std::pair<std::string, Value>> fields;
        fields.reserve(r.Count());
        for (size_t c = 0; c < r.Count(); ++c) {
          std::string fname = c < rel.schema.ColumnCount()
                                  ? rel.schema.GetColumn(c).Name().name
                                  : "";
          fields.emplace_back(std::move(fname), r[c]);
        }
        out.values.push_back(Value::Struct(std::move(fields)));
      } else if (r.Count() == 1) {
        out.values.push_back(r[0]);
      } else {
        out.values.emplace_back();
      }
    }));
    if (can_cache && subquery_cache_.size() < 4096 &&
        out.values.size() <= 16384) {
      subquery_cache_.emplace(std::move(cache_key), out);
    }
    return out;
  }

  const AggregateResultMap* CurrentAggregates() const override {
    return nullptr;
  }

  Status GetOrAddFunction(std::string_view /*function_name*/,
                          int /*argument_count*/) override {
    return Status::kSuccess;
  }

 private:
  PipelineContext* ctx_{nullptr};
  uint64_t local_cache_hits_{0};
  std::unordered_map<std::string, SubqueryResult> subquery_cache_;
};

Status PipelineExecutor::ExecuteBlockingStage(PipelineStage* stage) {
  if (!stage->source || !stage->sink) {
    return StatusError(StatusCode::kRuntimeError,
                       "blocking pipeline stage missing source or sink");
  }
  PipelineEvaluationContext stage_eval_ctx(ctx_.get());
  ScopedThreadEvaluationContext stage_eval_guard(
      ctx_->subquery_executor ? &stage_eval_ctx : nullptr);
  struct StageCleanupGuard {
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
    PipelineStage* stage{nullptr};
  } cleanup_guard(stage);
  auto capture_stage_explain = [&]() {
    if (!graph_.capture_explain) {
      return;
    }
    std::scoped_lock lock(stage_meta_mu_);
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
  };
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
        capture_stage_explain();
        return Status::kSuccess;
      }
    }
  }
  const size_t dop = ComputeStageDop(ctx_.get(), *stage);
  {
    std::scoped_lock lock(stage_meta_mu_);
    ctx_->effective_dop = std::max(ctx_->effective_dop, dop);
  }

  RETURN_IF_FAIL(stage->sink->Init(ctx_.get(), dop));
  const bool parallel_pull = dop > 1 && stage->source->SupportsParallelPull();
  RETURN_IF_FAIL(parallel_pull ? stage->source->OpenParallel(ctx_.get(), dop)
                               : stage->source->Open(ctx_.get()));
  if (dop == 1) {
    for (const auto& op : stage->operators) {
      RETURN_IF_FAIL(op->Open(ctx_.get()));
    }
    DataChunk batch;
    DataChunk local_scratch;
    bool exhausted = false;
    while (!exhausted) {
      RETURN_IF_FAIL(ctx_->CheckCancelled());
      batch.Reset();
      StatusOr<bool> next_or = stage->source->NextBatch(ctx_.get(), &batch);
      if (!next_or.HasValue() &&
          next_or.GetStatus().GetCode() == StatusCode::kMemoryLimitExceeded) {
        // Cooperative intra-stage reclaim so a memory-bearing source can
        // allocate its next slice.
        RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get()));
        const size_t min_retain =
            ctx_->grant.GrantedBytes() >= (size_t{8} << 20)
                ? std::max<size_t>(size_t{2} << 20,
                                   stage->sink->MinWorkerBudgetBytes())
                : std::max<size_t>(size_t{64} << 10,
                                   stage->sink->MinWorkerBudgetBytes());
        (void)ctx_->grant.ReleaseUnusedGrantForReclaim(min_retain);
        batch.Reset();
        next_or = stage->source->NextBatch(ctx_.get(), &batch);
      }
      if (!next_or.HasValue()) {
        return next_or.GetStatus();
      }
      if (!next_or.Value()) {
        break;
      }
      RETURN_IF_FAIL(ApplyOperatorChain(
          ctx_.get(), stage->operators, &batch, &local_scratch, &exhausted,
          !stage->sink->SupportsSelectionInput()));
      if (!batch.Empty()) {
        RETURN_IF_FAIL(ConsumeStageBatch(ctx_.get(), stage->sink.get(), 0,
                                         /*single_worker=*/true, batch));
      }
    }
  } else {
    ASSIGN_OR_RETURN(std::vector<OpVec>, worker_ops,
                     BuildWorkerOpChains(ctx_.get(), stage->operators, dop));
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    std::mutex source_mu;
    std::atomic<bool> stop{false};
    std::vector<Status> worker_statuses(dop, Status::kSuccess);

    const Status parallel_status = RunParallelTasks(dop, [&](size_t worker_id) {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      OocQueryScope worker_ooc_scope(&ctx_->ooc_metrics);
      PipelineEvaluationContext worker_eval_ctx(ctx_.get());
      ScopedThreadEvaluationContext worker_eval_guard(
          ctx_->subquery_executor ? &worker_eval_ctx : nullptr);
      DataChunk batch;
      DataChunk scratch;
      auto fail_worker = [&](const Status& st) {
        worker_statuses[worker_id] = st;
        stop.store(true, std::memory_order_release);
      };
      const Status worker_run_st = RunExceptionSafe(
          [&]() -> Status {
            while (!stop.load(std::memory_order_acquire)) {
              if (const Status st = ctx_->CheckCancelled(); !st.ok()) {
                fail_worker(st);
                break;
              }
              StatusOr<bool> next_or = false;
              if (parallel_pull) {
                batch.Reset();
                next_or = stage->source->NextBatchParallel(ctx_.get(),
                                                           worker_id, &batch);
              } else {
                std::scoped_lock lock(source_mu);
                if (stop.load(std::memory_order_acquire)) {
                  break;
                }
                batch.Reset();
                next_or = stage->source->NextBatch(ctx_.get(), &batch);
              }
              if (!next_or.HasValue()) {
                fail_worker(next_or.GetStatus());
                break;
              }
              if (!next_or.Value()) {
                if (!parallel_pull) {
                  stop.store(true, std::memory_order_release);
                }
                break;
              }
              bool exhausted = false;
              if (const Status st = ApplyOperatorChain(
                      ctx_.get(), worker_ops[worker_id], &batch, &scratch,
                      &exhausted, !stage->sink->SupportsSelectionInput());
                  !st.ok()) {
                fail_worker(st);
                break;
              }
              if (exhausted) {
                stop.store(true, std::memory_order_release);
              }
              if (!batch.Empty()) {
                if (const Status st = ConsumeStageBatch(
                        ctx_.get(), stage->sink.get(), worker_id,
                        /*single_worker=*/false, batch);
                    !st.ok()) {
                  fail_worker(st);
                  break;
                }
              }
            }
            return Status::kSuccess;
          },
          "pipeline stage worker out of memory");
      if (!worker_run_st.ok()) {
        fail_worker(worker_run_st);
      }
    });
    RETURN_IF_FAIL(parallel_status);
    for (const Status& st : worker_statuses) {
      RETURN_IF_FAIL(st);
    }
    if (ctx_->grant.SpillRequested()) {
      RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx_.get()));
      const size_t min_retain =
          ctx_->grant.GrantedBytes() >= (size_t{8} << 20)
              ? std::max<size_t>(size_t{2} << 20,
                                 stage->sink->MinWorkerBudgetBytes())
              : std::max<size_t>(size_t{64} << 10,
                                 stage->sink->MinWorkerBudgetBytes());
      (void)ctx_->grant.ReleaseUnusedGrantForReclaim(min_retain);
    }
  }

  RETURN_IF_FAIL(stage->sink->Combine(ctx_.get()));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, out_src,
                   stage->sink->Finalize(ctx_.get()));
  if (stage->output_binding != nullptr) {
    stage->output_binding->Bind(std::move(out_src));
  }
  capture_stage_explain();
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

  // Derive DOP from OperatorBudgetBytes() so DOP matches sink budgets.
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

  auto is_independent_wave_stage = [&](size_t idx) -> bool {
    const PipelineStage& st = graph_.stages[idx];
    return st.independent_build && st.source != nullptr &&
           !st.source->HasRuntimeFilterDependency() &&
           st.output_binding == nullptr;
  };
  for (size_t i = 0; i + 1 < graph_.stages.size();) {
    size_t wave_end = i;
    if (ctx_->permitted_dop > 1 && is_independent_wave_stage(i)) {
      while (wave_end + 1 < graph_.stages.size() &&
             is_independent_wave_stage(wave_end)) {
        ++wave_end;
      }
    }
    if (wave_end > i + 1) {
      const size_t wave_len = wave_end - i;
      std::vector<Status> wave_statuses(wave_len, Status::kSuccess);
      const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
      const Status wave_st = RunParallelTasks(wave_len, [&](size_t offset) {
        Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
        OocQueryScope worker_ooc_scope(&ctx_->ooc_metrics);
        wave_statuses[offset] =
            ExecuteBlockingStage(&graph_.stages[i + offset]);
      });
      RETURN_IF_FAIL(wave_st);
      for (const Status& st : wave_statuses) {
        RETURN_IF_FAIL(st);
      }
      i = wave_end;
    } else {
      RETURN_IF_FAIL(ExecuteBlockingStage(&graph_.stages[i]));
      ++i;
    }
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
  size_t root_dop = 1;
  if (root.sink == nullptr && ctx_->permitted_dop > 1 &&
      root_source_->SupportsParallelRoot() &&
      root_source_->SupportsParallelPull()) {
    const bool all_root_ops_parallel =
        std::ranges::all_of(root_ops_, [](const auto& op) {
          return op != nullptr && op->IsParallelSafe() &&
                 !op->MaxInputDemand().has_value();
        });
    if (all_root_ops_parallel) {
      root_dop = ctx_->permitted_dop;
      if (const std::optional<size_t> max_w =
              root_source_->MaxParallelWorkers(ctx_.get());
          max_w.has_value()) {
        root_dop = std::min(root_dop, std::max<size_t>(1, *max_w));
      }
      const std::optional<uint64_t> est_rows =
          root_source_->EstimatedRowCount().has_value()
              ? root_source_->EstimatedRowCount()
              : root.estimated_input_rows;
      if (est_rows.has_value() && *est_rows > 0) {
        constexpr uint64_t kRootRowsPerWorker = 2048;
        if (*est_rows < kRootRowsPerWorker * 2) {
          root_dop = 1;
        } else {
          root_dop = std::min(
              root_dop,
              std::max<size_t>(
                  1, static_cast<size_t>((*est_rows + kRootRowsPerWorker - 1) /
                                         kRootRowsPerWorker)));
        }
      }
    }
  }
  if (root_dop > 1) {
    RETURN_IF_FAIL(root_source_->OpenParallel(ctx_.get(), root_dop));
    ASSIGN_OR_RETURN(std::vector<OpVec>, wops,
                     BuildWorkerOpChains(ctx_.get(), root_ops_, root_dop));
    root_worker_ops_ = std::move(wops);
    root_worker_eof_.assign(root_dop, 0);
    root_parallel_dop_ = root_dop;
    ctx_->effective_dop = std::max(ctx_->effective_dop, root_dop);
  } else {
    RETURN_IF_FAIL(root_source_->Open(ctx_.get()));
    for (const auto& op : root_ops_) {
      RETURN_IF_FAIL(op->Open(ctx_.get()));
    }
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
        if ((root_exhausted_ &&
             root_prefetch_idx_ >= root_prefetch_chunks_.size()) ||
            !root_source_) {
          return Status::kSuccess;
        }

        OocQueryScope ooc_scope(&ctx_->ooc_metrics);
        if (ctx_->subquery_executor && !root_eval_ctx_) {
          root_eval_ctx_ =
              std::make_unique<PipelineEvaluationContext>(ctx_.get());
        }
        ScopedThreadEvaluationContext root_eval_guard(root_eval_ctx_.get());
        if (root_parallel_dop_ > 1) {
          while (destination->Empty()) {
            while (root_prefetch_idx_ < root_prefetch_chunks_.size()) {
              DataChunk& cur = root_prefetch_chunks_[root_prefetch_idx_];
              if (cur.Empty() || root_prefetch_row_ >= cur.Size()) {
                cur.Reset();
                ++root_prefetch_idx_;
                root_prefetch_row_ = 0;
                continue;
              }
              if (root_prefetch_row_ == 0 && cur.Size() <= max_rows) {
                std::swap(*destination, cur);
                cur.Reset();
                ++root_prefetch_idx_;
              } else {
                const size_t end =
                    root_prefetch_row_ +
                    std::min(cur.Size() - root_prefetch_row_, max_rows);
                for (size_t r = root_prefetch_row_; r < end; ++r) {
                  destination->AppendFrom(cur, r);
                }
                root_prefetch_row_ = end;
                if (root_prefetch_row_ >= cur.Size()) {
                  cur.Reset();
                  ++root_prefetch_idx_;
                  root_prefetch_row_ = 0;
                }
              }
              break;
            }
            if (!destination->Empty() || root_exhausted_) {
              break;
            }
            RETURN_IF_FAIL(ctx_->CheckCancelled());
            root_prefetch_chunks_.clear();
            root_prefetch_idx_ = 0;
            root_prefetch_row_ = 0;
            constexpr size_t kBatchesPerWorkerWave = 4;
            const int64_t deadline_ns =
                Transaction::ThreadStatementDeadlineNs();
            std::vector<std::vector<DataChunk>> worker_chunks(
                root_parallel_dop_);
            std::vector<Status> worker_statuses(root_parallel_dop_,
                                                Status::kSuccess);
            std::atomic<bool> stop_wave{false};
            const Status wave_st =
                RunParallelTasks(root_parallel_dop_, [&](size_t worker_id) {
                  if (root_worker_eof_[worker_id] != 0) {
                    return;
                  }
                  Transaction::ScopedThreadStatementDeadline deadline_guard(
                      deadline_ns);
                  OocQueryScope worker_ooc_scope(&ctx_->ooc_metrics);
                  DataChunk batch;
                  DataChunk scratch;
                  const Status run_st = RunExceptionSafe(
                      [&]() -> Status {
                        for (size_t b = 0; b < kBatchesPerWorkerWave; ++b) {
                          if (stop_wave.load(std::memory_order_acquire)) {
                            break;
                          }
                          RETURN_IF_FAIL(ctx_->CheckCancelled());
                          batch.Reset();
                          ASSIGN_OR_RETURN(bool, has_next,
                                           root_source_->NextBatchParallel(
                                               ctx_.get(), worker_id, &batch));
                          if (!has_next) {
                            root_worker_eof_[worker_id] = 1;
                            break;
                          }
                          bool exhausted = false;
                          RETURN_IF_FAIL(ApplyOperatorChain(
                              ctx_.get(), root_worker_ops_[worker_id], &batch,
                              &scratch, &exhausted));
                          if (!batch.Empty()) {
                            worker_chunks[worker_id].push_back(
                                std::move(batch));
                            batch = DataChunk{};
                          }
                          if (exhausted) {
                            root_worker_eof_[worker_id] = 1;
                            break;
                          }
                        }
                        return Status::kSuccess;
                      },
                      "pipeline parallel root wave out of memory");
                  if (!run_st.ok()) {
                    worker_statuses[worker_id] = run_st;
                    stop_wave.store(true, std::memory_order_release);
                  }
                });
            RETURN_IF_FAIL(wave_st);
            for (const Status& st : worker_statuses) {
              RETURN_IF_FAIL(st);
            }
            for (auto& vec : worker_chunks) {
              for (auto& ch : vec) {
                if (!ch.Empty()) {
                  root_prefetch_chunks_.push_back(std::move(ch));
                }
              }
            }
            const bool all_eof = std::ranges::all_of(
                root_worker_eof_, [](uint8_t f) { return f != 0; });
            if (all_eof) {
              root_exhausted_ = true;
            }
          }
          if (root_exhausted_ &&
              root_prefetch_idx_ >= root_prefetch_chunks_.size()) {
            root_prefetch_chunks_.clear();
            root_worker_ops_.clear();
            root_batch_scratch_ = DataChunk{};
            scratch_chunk_ = DataChunk{};
          }
        } else {
          while (destination->Empty() && !root_exhausted_) {
            RETURN_IF_FAIL(ctx_->CheckCancelled());
            size_t fetch_rows = max_rows;
            for (const auto& op : root_ops_) {
              if (const auto demand = op->MaxInputDemand();
                  demand.has_value()) {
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
        }
        if (root_eval_ctx_ != nullptr) {
          static_cast<PipelineEvaluationContext*>(root_eval_ctx_.get())
              ->FlushHits();
          if (root_exhausted_) {
            root_eval_ctx_.reset();
          }
        }
        completed_metrics_ = ctx_->Snapshot();
        if (root_exhausted_ &&
            root_prefetch_idx_ >= root_prefetch_chunks_.size() &&
            !grant_released_) {
          ctx_->grant.ReleaseGrant();
          grant_released_ = true;
        }
        produced = destination->Size();
        return Status::kSuccess;
      },
      "pipeline NextBatch out of memory");
  if (!batch_st.ok()) {
    destination->Reset();
    root_prefetch_chunks_.clear();
    root_prefetch_idx_ = 0;
    root_prefetch_row_ = 0;
    root_batch_scratch_ = DataChunk{};
    scratch_chunk_ = DataChunk{};
    root_exhausted_ = true;
    if (ctx_ != nullptr) {
      completed_metrics_ = ctx_->Snapshot();
      if (!grant_released_) {
        ctx_->grant.ReleaseGrant();
        grant_released_ = true;
      }
    }
    FailWith(batch_st);
    return 0;
  }
  return produced;
}

bool PipelineExecutor::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  PipelineSource* target = RuntimeFilterTarget(graph_, root_source_, root_ops_);
  return target != nullptr && target->AttachRuntimeFilter(group, column, type);
}

bool PipelineExecutor::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  PipelineSource* target = RuntimeFilterTarget(graph_, root_source_, root_ops_);
  return target != nullptr && target->AttachCompositeRuntimeFilter(
                                  group, columns, types, case_insensitive);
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
  if (ctx_ != nullptr && !grant_released_) {
    return ctx_->Snapshot();
  }
  return completed_metrics_;
}

void PipelineExecutor::RenderStageTree(size_t stage_idx, std::ostream& out,
                                       int indent, bool is_dump) const {
  if (stage_idx >= graph_.stages.size()) {
    return;
  }
  if (is_dump && stage_idx < stage_source_dumps_.size() &&
      !stage_source_dumps_[stage_idx].empty()) {
    WriteIndentedLines(out, indent, stage_source_dumps_[stage_idx]);
    return;
  }
  const PipelineStage& stage = graph_.stages[stage_idx];
  int cur_indent = indent;
  if (stage.sink != nullptr) {
    ExplainOrDump(*stage.sink, out, cur_indent, is_dump);
    cur_indent += 2;
  }
  for (size_t i = stage.operators.size(); i > 0; --i) {
    ExplainOrDump(*stage.operators[i - 1], out, cur_indent, is_dump);
    cur_indent += 2;
  }
  const std::shared_ptr<PipelineSource>& src =
      (stage_idx + 1 == graph_.stages.size() && root_source_) ? root_source_
                                                              : stage.source;
  if (const auto* deferred =
          dynamic_cast<const DeferredPipelineSource*>(src.get())) {
    if (deferred->UpstreamStageId().has_value()) {
      RenderStageTree(*deferred->UpstreamStageId(), out, cur_indent, is_dump);
    } else {
      ExplainOrDump(*deferred, out, cur_indent, is_dump);
    }
    return;
  }
  if (src != nullptr) {
    std::ostringstream src_oss;
    ExplainOrDump(*src, src_oss, 0, is_dump);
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
  if (m.subquery_cache_hits > 0) {
    output << " correlated_result_cache_hits=" << m.subquery_cache_hits;
  }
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
  DataChunk scratch;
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
    bool op_exhausted = false;
    RETURN_IF_FAIL(ApplyOperatorChain(ctx, ops, &cur, &scratch, &op_exhausted));
    if (op_exhausted) {
      *stream_eof = true;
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
    ExplainOrDump(*op, out, indent, is_dump);
  }
  if (src != nullptr) {
    ExplainOrDump(*src, out, indent, is_dump);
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
    ExplainOrDump(*src, oss, 0, is_dump);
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
    ExplainOrDump(*ops[i - 1], out, cur, is_dump);
    cur += 2;
  }
  RenderSourceOrSnapshot(out, cur, is_dump, weak_src, snapshot, direct_src);
}

namespace {

void AppendRowValuesAt(DataChunk* out, size_t col_offset, const Row& row) {
  for (size_t i = 0; i < row.Count(); ++i) {
    const Value& v = row[i];
    out->ColumnAt(col_offset + i).Append(v);
    out->MutableZoneMapAt(col_offset + i)->Add(v);
  }
}

bool TryPackTypedColumn(ColumnVector& dst, ZoneMap* zm, std::span<Row> slice,
                        size_t col, int64_t* ibuf, double* dbuf,
                        uint8_t* nbuf) {
  const ValueType t = dst.Type();
  const bool is_int =
      (t == ValueType::kInt64 && !dst.IsUnsigned()) || t == ValueType::kDate;
  if (!is_int && t != ValueType::kDouble) {
    return false;
  }
  const size_t n = slice.size();
  bool any_valid = false;
  bool any_null = false;
  for (size_t i = 0; i < n; ++i) {
    const Value& v = slice[i][col];
    if (v.IsNull()) {
      nbuf[i] = 1U;
      if (is_int) {
        ibuf[i] = 0;
      } else {
        dbuf[i] = 0.0;
      }
      any_null = true;
    } else if (v.type == t && (!is_int || !v.IsUnsigned())) {
      nbuf[i] = 0U;
      if (is_int) {
        ibuf[i] = v.value.int_value;
      } else {
        dbuf[i] = v.value.double_value;
      }
      any_valid = true;
    } else {
      return false;
    }
  }
  const uint8_t* null_ptr = any_null ? nbuf : nullptr;
  if (!any_valid) {
    dst.AppendNullBatch(n, zm);
  } else if (is_int) {
    dst.AppendIntBatch(t, false, ibuf, null_ptr, n, zm);
  } else {
    dst.AppendDoubleBatch(dbuf, null_ptr, n, zm);
  }
  return true;
}

}  // namespace

void AppendCombinedRowToChunk(DataChunk* out, const Row& left, const Row& right,
                              const RowPosition& pos) {
  if (out->Empty() || out->ColumnCount() != left.Count() + right.Count()) {
    out->Append(left + right, pos);
    return;
  }
  const size_t row_idx = out->Size();
  AppendRowValuesAt(out, 0, left);
  AppendRowValuesAt(out, left.Count(), right);
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

void AppendNullPaddedRowToChunk(DataChunk* out, const Row& present,
                                size_t null_width, bool null_on_left,
                                const RowPosition& pos) {
  if (out->Empty() || out->ColumnCount() != present.Count() + null_width) {
    const Row nulls{std::vector<Value>(null_width)};
    out->Append(null_on_left ? (nulls + present) : (present + nulls), pos);
    return;
  }
  const size_t row_idx = out->Size();
  const Value null_val;
  const size_t null_offset = null_on_left ? 0 : present.Count();
  for (size_t i = 0; i < null_width; ++i) {
    out->ColumnAt(null_offset + i).Append(null_val);
    out->MutableZoneMapAt(null_offset + i)->Add(null_val);
  }
  AppendRowValuesAt(out, null_on_left ? null_width : 0, present);
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

void PackRowSpanToDataChunk(const Schema& output_schema, std::span<Row> slice,
                            DataChunk* out) {
  const size_t count = slice.size();
  out->Initialize(output_schema, count);
  std::array<int64_t, kDefaultVectorSize> ibuf{};
  std::array<double, kDefaultVectorSize> dbuf{};
  std::array<uint8_t, kDefaultVectorSize> nbuf{};
  for (size_t c = 0; c < output_schema.ColumnCount(); ++c) {
    ColumnVector& dst = out->ColumnAt(c);
    ZoneMap* zm = out->MutableZoneMapAt(c);
    if (TryPackTypedColumn(dst, zm, slice, c, ibuf.data(), dbuf.data(),
                           nbuf.data())) {
      continue;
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
