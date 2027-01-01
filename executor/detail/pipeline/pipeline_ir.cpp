/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_ir.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <deque>
#include <list>
#include <mutex>
#include <new>
#include <numeric>
#include <sstream>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/statement_deadline.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_state.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/stage_opt.hpp"
#include "expression/statement.hpp"

namespace tinylamb {

Expression PipelineSlots::Bind(const Expression& e) {
  if (!e) return {};
  if (const auto* param = dynamic_cast<const ParameterSlot*>(e.get());
      param && param->UsesPreparedValues()) {
    if (param->Index() >= frame->captures.size()) {
      status = StatusError(StatusCode::kInvalidArgument, "unbound outer slot");
      return e;
    }
    return BoundColumnExp(frame->captures[param->Index()]);
  }
  auto kids = ExpressionChildren(e);
  bool changed = false;
  for (auto& k : kids) {
    auto next = Bind(k);
    changed |= next != k;
    k = std::move(next);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

void PipelineStatePlan::BindStage(const PipelineStage& stage) {
  auto& binding = bindings.emplace_back();
  binding.source = Index(stage.source);
  binding.sink = Index(stage.sink);
  binding.output = Index(stage.output_binding);
  binding.producer = current_producer;
  binding.operators.reserve(stage.operators.size());
  for (const auto& op : stage.operators) binding.operators.push_back(Index(op));
}

Status PipelineGraph::Activate(
    TransactionContext& txn, const std::shared_ptr<const PipelineFrame>& frame,
    std::vector<PipelineStageState>& states, SharedCteStates& shared) const {
  if (!state_plan || batches.size() != stages.size() ||
      state_plan->bindings.size() != stages.size())
    return Status::kInvalidArgument;
  PipelineSlots slots{txn, frame, *state_plan, {}};
  slots.values.resize(state_plan->symbols.size() + 1);
  for (const auto& [key, state] : shared_cte_states) {
    std::shared_ptr<OocSharedCteState> relation;
    if (auto found = frame->publications.find(key);
        found != frame->publications.end())
      relation = found->second.lock();
    // A concurrent call must never wait on its own worker team. If the
    // first producer is still running, use the ordinary private state.
    if (relation && relation->owner &&
        (!frame->captures.empty() || !frame->deltas.empty() ||
         relation->schema != state->schema))
      relation.reset();
    if (!relation || (!relation->published.load(std::memory_order_acquire) &&
                      (!relation->owner || relation->claimed.test_and_set())))
      relation = std::make_shared<OocSharedCteState>(state->schema);
    shared.emplace(key, relation);
    auto slot = state_plan->Index(state);
    if (!slot || slot >= slots.values.size()) return Status::kInvalidArgument;
    slots.values[slot] = std::move(relation);
  }
  auto published = [&](uint64_t key) {
    if (!key) return false;
    auto it = shared.find(key);
    return it != shared.end() &&
           it->second->published.load(std::memory_order_acquire);
  };
  for (const auto& init : state_plan->initialize) {
    if (published(init.producer)) continue;
    init.run(slots);
    RETURN_IF_FAIL(slots.status);
  }
  states.resize(stages.size());
  for (size_t i = 0; i < stages.size(); ++i) {
    const auto& binding = state_plan->bindings[i];
    auto& state = states[i];
    state.layout = &stages[i];
    state.ordinal = i;
    if (published(binding.producer)) {
      state.inherited = true;
      continue;
    }
    state.source = slots.Read<PipelineSource>(binding.source);
    state.operators.reserve(binding.operators.size());
    for (auto op : binding.operators)
      state.operators.push_back(slots.Read<PipelineOperator>(op));
    state.sink = slots.Read<PipelineSink>(binding.sink);
    state.output_binding = std::static_pointer_cast<DeferredPipelineSource>(
        slots.Read<PipelineSource>(binding.output));
  }
  return slots.status;
}

std::optional<size_t> PipelineCall::PhysicalSlot(size_t i,
                                                 const Schema& schema) const {
  if (i >= captures.size()) return std::nullopt;
  const auto& capture = captures[i];
  if (schema.ColumnCount() == outer_width) return capture.logical;
  int off = schema.Offset(capture.name);
  // DML aliases can differ from the compact storage projection's name.
  if (off < 0 && named_outer && !schema.Name().empty())
    off = schema.Offset(ColumnName("", capture.name.name));
  return off < 0 ? std::nullopt : std::optional<size_t>(off);
}

void PipelineCalls::Add(std::shared_ptr<const SelectStatement> site,
                        Entry entry) {
  index_.emplace(site.get(), entries.size());
  sites_.push_back(std::move(site));
  entries.push_back(std::move(entry));
}

const PipelineCalls::Entry* PipelineCalls::Find(
    const SelectStatement& stmt) const {
  auto it = index_.find(&stmt);
  return it == index_.end() ? nullptr : &entries[it->second];
}

void PipelineCalls::Explain(std::ostream& out) const {
  for (const auto& e : entries) {
    const auto& call = *e.binding;
    out << "PipelineIR %" << call.caller;
    if (!call.error.ok() || !e.target) {
      out << " deferred_error\n";
      continue;
    }
    out << (call.kind == PipelineCall::Kind::kAnchor ? " anchor=%"
            : call.kind == PipelineCall::Kind::kStep ? " step=%"
                                                     : " call=%")
        << call.root << " stages=" << e.target->stages.size()
        << " captures=" << call.captures.size();
    if (call.kind == PipelineCall::Kind::kStep)
      out << " feedback=%" << call.caller;
    out << "\n";
    if (const auto& nested = e.target->subquery_executor.calls)
      nested->Explain(out);
  }
}

const PipelineCall* PipelineContext::SubqueryExecuteFn::Lookup(
    const SelectStatement& stmt) const {
  const auto* entry = calls ? calls->Find(stmt) : nullptr;
  return entry ? entry->binding.get() : nullptr;
}

StatusOr<relational_detail::Relation>
PipelineContext::SubqueryExecuteFn::operator()(
    TransactionContext& ctx, const SelectStatement& stmt,
    const relational_detail::Scope* outer) const {
  if (execute) return execute(ctx, stmt, outer);
  std::shared_ptr<const SelectStatement> site;
  if (resolve) {
    const Schema schema = outer && outer->schema ? *outer->schema : Schema{};
    ASSIGN_OR_RETURN(std::shared_ptr<const SelectStatement>, body,
                     resolve(ctx, stmt, schema));
    site = std::move(body);
  }
  const auto* entry = calls ? calls->Find(site ? *site : stmt) : nullptr;
  if (!entry)
    return StatusError(StatusCode::kInvalidArgument,
                       "unbound Pipeline IR call");
  return entry->Invoke(ctx, frame, outer);
}

static StatusOr<std::shared_ptr<PipelineFrame>> BindActivation(
    const PipelineCalls::Entry& entry,
    const std::shared_ptr<const PipelineFrame>& frame,
    const relational_detail::Scope* outer,
    std::shared_ptr<const relational_detail::Relation> delta) {
  const auto& binding = entry.binding;
  const auto& target = entry.target;
  if (!binding) return Status::kInvalidArgument;
  const auto& call = *binding;
  RETURN_IF_FAIL(call.error);
  if (!target) return Status::kInvalidArgument;
  auto activation = std::make_shared<PipelineFrame>();
  if (frame) *activation = *frame;
  if (!call.cacheable) {
    std::erase_if(activation->publications, [](const auto& item) {
      auto state = item.second.lock();
      return state && state->owner;
    });
  }
  if (activation->captures.size() != call.capture_base)
    return StatusError(StatusCode::kInvalidArgument, "invalid capture depth");
  for (size_t i = 0; i < call.captures.size(); ++i) {
    if (!outer || !outer->schema || !outer->row)
      return Status::kInvalidArgument;
    const auto slot = call.PhysicalSlot(i, *outer->schema);
    if (!slot || *slot >= outer->row->Count()) return Status::kInvalidArgument;
    activation->captures.push_back((*outer->row)[*slot]);
  }
  if (call.kind == PipelineCall::Kind::kStep) {
    if (!delta)
      return StatusError(StatusCode::kInvalidArgument,
                         "recursive step requires a delta");
    activation->deltas[call.caller] = std::move(delta);
  }
  return activation;
}

StatusOr<Executor> PipelineContext::SubqueryExecuteFn::StageInput(
    TransactionContext& ctx, const SelectStatement& stmt, const BatchMap& map,
    Schema* input_schema) const {
  if (!resolve || !calls || !map) return Status::kInvalidArgument;
  ASSIGN_OR_RETURN(std::shared_ptr<const SelectStatement>, site,
                   resolve(ctx, stmt, {}));
  const auto* entry = calls->Find(*site);
  if (!entry) return Status::kInvalidArgument;
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineFrame>, activation,
                   BindActivation(*entry, frame, nullptr, {}));
  auto exec = std::make_shared<PipelineExecutor>(&ctx, entry->target,
                                                 std::move(activation));
  if (input_schema) *input_schema = exec->OutputSchema();
  RETURN_IF_FAIL(exec->runner_.StageBatches(map));
  return Executor(std::move(exec));
}

// The execution frame is shared by all consumers. Borrow each batch only
// until consume returns. Relation owners decide when to spill retained rows.
template <class Consumer>
static Status VisitCallBatches(
    const PipelineCalls::Entry& entry, TransactionContext& ctx,
    const std::shared_ptr<const PipelineFrame>& frame,
    const relational_detail::Scope* outer,
    std::shared_ptr<const relational_detail::Relation> delta,
    Consumer&& consume, bool* stop = nullptr) {
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineFrame>, activation,
                   BindActivation(entry, frame, outer, std::move(delta)));
  PipelineRunner exec(&ctx, entry.target, std::move(activation));
  TileView batch;
  while (exec.NextTile(&batch)) {
    RETURN_IF_FAIL(consume(std::as_const(batch)));
    batch.Reset();
    if (stop != nullptr && *stop) return exec.GetStatus();
  }
  return exec.GetStatus();
}

StatusOr<relational_detail::Relation> PipelineCalls::Entry::Invoke(
    TransactionContext& ctx, const std::shared_ptr<const PipelineFrame>& frame,
    const relational_detail::Scope* outer,
    std::shared_ptr<const relational_detail::Relation> delta) const {
  relational_detail::Relation rel;
  if (target) rel.schema = target->output_schema;
  RETURN_IF_FAIL(VisitCallBatches(
      *this, ctx, frame, outer, std::move(delta), [&](const TileView& batch) {
        for (uint32_t i = 0; i < batch.Size(); ++i) {
          rel.AddRow(batch.RowAt(i));
        }
        return rel.GetStatus();
      }));
  RETURN_IF_FAIL(rel.FinishSpill());
  return rel;
}

PipelineContext::PipelineContext(TransactionContext* txn_in,
                                 QueryMemoryGrant grant_in, size_t dop_in,
                                 SpillStoreOptions spill_options)
    : spill_store(std::move(spill_options)),
      txn(txn_in),
      permitted_dop(std::max<size_t>(1, dop_in)),
      grant(std::move(grant_in)) {}

size_t PipelineContext::LiveWaveShare() const noexcept {
  if (wave_dop_budget_ > 0) {
    return wave_share_;
  }
  if (wave_stage_count_ == 0) {
    return 0;
  }
  if (!grant.Unlimited()) {
    const size_t granted = grant.GrantedBytes();
    const size_t cap =
        granted > wave_start_used_ ? (granted - wave_start_used_) : 0;
    return std::max<size_t>(1, cap / wave_stage_count_);
  }
  return wave_share_;
}

size_t PipelineContext::OperatorBudgetBytes(size_t b_min) const noexcept {
  const size_t override_bytes =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (override_bytes > 0) {
    return b_min > 0 ? std::max(override_bytes, b_min) : override_bytes;
  }
  const size_t ws = LiveWaveShare();
  auto share = [&](size_t budget) {
    return ws ? std::max(b_min, std::min(ws, budget)) : budget;
  };
  if (!grant.Unlimited()) {
    return share(grant.OperatorBudgetBytes(b_min));
  }
  // Unlimited grants still take a 1/(4 * active) slice of the query pool
  // so concurrent OOC sinks cannot each buffer up to the entire pool.
  const size_t pool_max = ProcessMemoryBudget::Global().EffectivePoolMaxBytes(
      MemoryPoolKind::kQuery);
  if (pool_max > 0) {
    const size_t active = std::max<size_t>(1, grant.ActiveConsumerCount());
    return share(std::max<size_t>(b_min, pool_max / (4 * active)));
  }
  return share(std::max<size_t>(b_min, size_t{64} << 20));
}

bool PipelineContext::TryGrowOperatorBudget(size_t needed_op_budget,
                                            size_t min_delta) noexcept {
  if (ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() != 0 ||
      grant.Unlimited() || !grant.AllowAutoGrow() || grant.SpillRequested() ||
      wave_dop_budget_ > 0) {
    return false;
  }
  const size_t live_op = OperatorBudgetBytes();
  if (needed_op_budget > 0 && live_op >= needed_op_budget && min_delta == 0) {
    return true;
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
  const size_t cur_granted = grant.GrantedBytes();
  const size_t fixed = grant.FixedResidentBytes();
  const size_t growing = std::max<size_t>(1, grant.GrowingConsumerCount());
  const size_t mult = std::max(growing, wave_stage_count_);
  const size_t base_used =
      wave_stage_count_ > 0 ? std::max(fixed, wave_start_used_) : fixed;
  const size_t needed_granted =
      sat_add(base_used, sat_mul(needed_op_budget, mult));
  const size_t exact_delta = std::max(
      needed_granted > cur_granted ? (needed_granted - cur_granted) : size_t{0},
      min_delta);
  if (exact_delta == 0) {
    return false;
  }
  const size_t chunk =
      std::max(exact_delta, std::min<size_t>(cur_granted, size_t{64} << 20));
  if (grant.TryGrow(chunk)) {
    return true;
  }
  return chunk > exact_delta && grant.TryGrow(exact_delta);
}

size_t PipelineContext::DopBudgetBytes() const noexcept {
  return wave_dop_budget_ > 0 ? wave_dop_budget_ : OperatorBudgetBytes();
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
  m.jit_compile_ms =
      static_cast<double>(jit_compile_ns.load(std::memory_order_relaxed)) / 1e6;
  m.jit_compiles = jit_compiles.load(std::memory_order_relaxed);
  m.async_tier_submits = async_tier_submits.load(std::memory_order_relaxed);
  m.granted_bytes = grant.GrantedBytes();
  m.operator_budget_bytes = OperatorBudgetBytes();
  m.native_stages = native_stages;
  m.interpreted_stages = interpreted_stages;
  m.jit_kernel_stages = jit_kernel_stages.load(std::memory_order_relaxed);
  m.fused_reduce_stages = fused_reduce_stages;
  m.multi_consumer_fanout_groups = multi_consumer_fanout_groups;
  m.multi_consumer_fanout_branches = multi_consumer_fanout_branches;
  m.morsel_refill_flushes =
      morsel_refill_flushes.load(std::memory_order_relaxed);
  m.morsel_refill_tiles_coalesced =
      morsel_refill_tiles_coalesced.load(std::memory_order_relaxed);
  m.partition_chains_wired = partition_chains_wired;
  m.partition_chain_partitions =
      partition_chain_partitions.load(std::memory_order_relaxed);
  m.lamb_dict_jit_batches =
      lamb_dict_jit_batches.load(std::memory_order_relaxed);
  m.lamb_rle_jit_batches = lamb_rle_jit_batches.load(std::memory_order_relaxed);
  m.lamb_encoded_jit_batches =
      lamb_encoded_jit_batches.load(std::memory_order_relaxed);
  m.lamb_for_jit_batches = lamb_for_jit_batches.load(std::memory_order_relaxed);
  m.lamb_select_jit_batches =
      lamb_select_jit_batches.load(std::memory_order_relaxed);
  m.lamb_project_jit_batches =
      lamb_project_jit_batches.load(std::memory_order_relaxed);
  m.lamb_fused_jit_batches =
      lamb_fused_jit_batches.load(std::memory_order_relaxed);
  m.lamb_agg_batches = lamb_agg_batches.load(std::memory_order_relaxed);
  m.lamb_agg_jit_attempts =
      lamb_agg_jit_attempts.load(std::memory_order_relaxed);
  m.lamb_agg_fused_batches =
      lamb_agg_fused_batches.load(std::memory_order_relaxed);
  m.lamb_group_jit_batches =
      lamb_group_jit_batches.load(std::memory_order_relaxed);
  m.fused_filter_reduce_batches =
      fused_filter_reduce_batches.load(std::memory_order_relaxed);
  m.fused_map_group_agg_batches =
      fused_map_group_agg_batches.load(std::memory_order_relaxed);
  m.fused_star_group_agg_batches =
      fused_star_group_agg_batches.load(std::memory_order_relaxed);
  m.c10_run_aligned_batches =
      c10_run_aligned_batches.load(std::memory_order_relaxed);
  m.c10_run_aligned_runs = c10_run_aligned_runs.load(std::memory_order_relaxed);
  m.c12_encoded_transfer_cols =
      c12_encoded_transfer_cols.load(std::memory_order_relaxed);
  m.r13_empty_bypasses = r13_empty_bypasses.load(std::memory_order_relaxed);
  m.r13_singleton_batches =
      r13_singleton_batches.load(std::memory_order_relaxed);
  m.r14_dedup_dropped_rows =
      r14_dedup_dropped_rows.load(std::memory_order_relaxed);
  m.r15_existence_filter_batches =
      r15_existence_filter_batches.load(std::memory_order_relaxed);
  m.r15_mark_mask_batches =
      r15_mark_mask_batches.load(std::memory_order_relaxed);
  m.s9_short_circuit_batches =
      s9_short_circuit_batches.load(std::memory_order_relaxed);
  m.s9_short_circuit_words_skipped =
      s9_short_circuit_words_skipped.load(std::memory_order_relaxed);
  m.s10_adaptive_reorders =
      s10_adaptive_reorders.load(std::memory_order_relaxed);
  m.s10_repr_switches = s10_repr_switches.load(std::memory_order_relaxed);
  m.l5a_tile_rows = l5a_tile_rows.load(std::memory_order_relaxed);
  m.l5a_clamped_stages = l5a_clamped_stages.load(std::memory_order_relaxed);
  m.effective_dop = effective_dop;
  // A published input may have received a higher local admission.
  m.permitted_dop = std::max(permitted_dop, effective_dop);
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
  if (scratch_) scratch_->Reset();
  exec_ = std::move(rebuilt);
  NoteObservedReset();
  return Status::kSuccess;
}

bool StreamingExecutorSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
  const bool attached =
      exec_ && exec_->AttachRuntimeFilter(group, column, type);
  if (attached) {
    NoteRuntimeFilterAttached();
    if (reset_factory_) {
      attached_runtime_filters_.push_back(AttachedRuntimeFilter{
          .group = group, .column = column, .type = type});
    }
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
  if (attached) {
    NoteRuntimeFilterAttached();
    if (reset_factory_) {
      attached_composite_filters_.push_back(
          AttachedCompositeRuntimeFilter{.group = group,
                                         .columns = columns,
                                         .types = types,
                                         .case_insensitive = case_insensitive});
    }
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

thread_local const PipelineRunner* tl_render_executor = nullptr;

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

Status CompactTileSelection(TileArena& arena, TileView* tile,
                            TileView* scratch) {
  if (!tile->HasSelection()) {
    return Status::kSuccess;
  }
  const uint32_t n = tile->Size();
  if (n == tile->PhysicalSize()) {
    const uint32_t* sel = tile->SelectionData();
    bool identity = true;
    for (uint32_t i = 0; i < n; ++i) {
      if (sel[i] != i) {
        identity = false;
        break;
      }
    }
    if (identity) {
      tile->ClearSelection();
      return Status::kSuccess;
    }
  }
  scratch->Reset();
  RETURN_IF_FAIL(tile->CompactInto(arena, scratch, /*copy_strings=*/false,
                                   /*preserve_dict=*/true));
  if (tile->ColumnCount() > 0 && n > 0) {
    OocQueryScope::RecordCompaction(n, scratch->EstimateBytes());
  }
  std::swap(*tile, *scratch);
  scratch->Reset();
  return Status::kSuccess;
}

std::string FormatStageDescription(const PipelineStageState& s) {
  std::string out;
  out.reserve(96);
  out.append("Stage ").append(std::to_string(s.layout->id));
  if (!s.layout->name.empty()) {
    out.append(" (").append(s.layout->name).push_back(')');
  }
  if (s.layout->ready_after && *s.layout->ready_after)
    out.append(" after=").append(std::to_string(*s.layout->ready_after - 1));
  for (const auto& edge : s.layout->publications)
    out.append(" waits=")
        .append(std::to_string(edge.writer))
        .append("/%")
        .append(std::to_string(edge.ready.producer))
        .append(".")
        .append(std::to_string(edge.ready.result));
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
  explicit ScopedRenderExecutor(const PipelineRunner* exec)
      : prev_(tl_render_executor) {
    tl_render_executor = exec;
  }
  ScopedRenderExecutor(const ScopedRenderExecutor&) = delete;
  ScopedRenderExecutor& operator=(const ScopedRenderExecutor&) = delete;
  ScopedRenderExecutor(ScopedRenderExecutor&&) = delete;
  ScopedRenderExecutor& operator=(ScopedRenderExecutor&&) = delete;
  ~ScopedRenderExecutor() { tl_render_executor = prev_; }

 private:
  const PipelineRunner* prev_{nullptr};
};

}  // namespace

namespace {
struct ParallelReclaimSignal {
  std::atomic<uint64_t> requested_epoch{0};
  std::mutex mu;
  std::condition_variable cv;
  uint64_t completed_epoch{0};

  uint64_t Request() noexcept {
    return requested_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
  }
  void NotifyCompleted() noexcept {
    {
      std::scoped_lock lock(mu);
      ++completed_epoch;
    }
    cv.notify_all();
  }
  uint64_t CompletedEpoch() noexcept {
    std::scoped_lock lock(mu);
    return completed_epoch;
  }
  void WaitForProgress(uint64_t prev_completed) {
    std::unique_lock lock(mu);
    if (completed_epoch == prev_completed) {
      cv.wait_for(lock, std::chrono::milliseconds(2),
                  [&] { return completed_epoch != prev_completed; });
    }
  }
};

// P1-2(a) Filter -> Reduce fusion: maps each input column of the sink fed by
// `ops` back to the input of the FilterOp at `slot` when every operator after
// it is a pass-through or a pure column projection, i.e. the filter's
// surviving rows reach the sink with unchanged values. Returns nullopt when
// the filter has no compiled LambIR predicate or anything after it computes.
std::optional<std::vector<size_t>> ReduceFilterColumnMap(
    std::span<const OpPtr> ops, size_t slot) {
  if (slot >= ops.size()) return std::nullopt;
  const auto* filter = dynamic_cast<const FilterOp*>(ops[slot].get());
  if (filter == nullptr || !filter->HasCompiledStage() ||
      !filter->IsParallelSafe() || ContainsVolatileCall(filter->Predicate())) {
    return std::nullopt;
  }
  // nullopt: identity over the output of the operator after the cursor.
  std::optional<std::vector<size_t>> map;
  for (size_t i = ops.size(); i-- > slot + 1;) {
    const PipelineOperator* op = ops[i].get();
    if (op == nullptr) return std::nullopt;
    if (op->IsPassThrough()) continue;
    const auto* project = dynamic_cast<const ProjectOp*>(op);
    if (project == nullptr) return std::nullopt;
    const auto& exprs = project->Expressions();
    const Schema& in = project->InputSchema();
    const size_t width = map ? map->size() : exprs.size();
    std::vector<size_t> next;
    next.reserve(width);
    for (size_t c = 0; c < width; ++c) {
      const size_t out_slot = map ? (*map)[c] : c;
      if (out_slot >= exprs.size()) return std::nullopt;
      const Expression& e = exprs[out_slot].expression;
      if (!e || e->Type() != TypeTag::kColumnValue ||
          ContainsParameterSlot(e)) {
        return std::nullopt;
      }
      const int off = in.Offset(e->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= in.ColumnCount()) {
        return std::nullopt;
      }
      next.push_back(static_cast<size_t>(off));
    }
    map = std::move(next);
  }
  if (!map) {
    map.emplace(filter->InputSchema().ColumnCount());
    std::iota(map->begin(), map->end(), size_t{0});
  }
  return map;
}

// P1-2(c) Star HtProbe -> Map -> GroupAgg fusion: returns identity (empty
// vector) or a pure column-projection map over `ops` when every operator is a
// pass-through or pure `kColumnValue` `ProjectOp`.
std::optional<std::vector<size_t>> StarProbeColumnMap(
    std::span<const OpPtr> ops) {
  std::optional<std::vector<size_t>> map;
  for (size_t i = ops.size(); i-- > 0;) {
    const PipelineOperator* op = ops[i].get();
    if (op == nullptr) return std::nullopt;
    if (op->IsPassThrough()) continue;
    const auto* project = dynamic_cast<const ProjectOp*>(op);
    if (project == nullptr) return std::nullopt;
    const auto& exprs = project->Expressions();
    const Schema& in = project->InputSchema();
    const size_t width = map ? map->size() : exprs.size();
    std::vector<size_t> next;
    next.reserve(width);
    for (size_t c = 0; c < width; ++c) {
      const size_t out_slot = map ? (*map)[c] : c;
      if (out_slot >= exprs.size()) return std::nullopt;
      const Expression& e = exprs[out_slot].expression;
      if (!e || e->Type() != TypeTag::kColumnValue ||
          ContainsParameterSlot(e)) {
        return std::nullopt;
      }
      const int off = in.Offset(e->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= in.ColumnCount()) {
        return std::nullopt;
      }
      next.push_back(static_cast<size_t>(off));
    }
    map = std::move(next);
  }
  return map ? std::move(*map) : std::vector<size_t>{};
}

// Index of the last FilterOp in `ops` eligible for Filter -> Reduce fusion.
std::optional<size_t> FusibleReduceFilterSlot(std::span<const OpPtr> ops) {
  for (size_t i = ops.size(); i-- > 0;) {
    if (dynamic_cast<const FilterOp*>(ops[i].get()) == nullptr) continue;
    if (!ReduceFilterColumnMap(ops, i)) return std::nullopt;
    return i;
  }
  return std::nullopt;
}

struct BatchFrame {
  PipelineContext* ctx;
  std::span<const OpPtr> ops;
  TileArena* arena;
  TileView* batch;
  TileView* scratch;
  bool* exhausted;
  PipelineSource* source{};
  PipelineSink* sink{};
  size_t worker{};
  bool parallel{};
  size_t demand{kDefaultVectorSize};
  std::mutex* source_mu{};
  std::atomic<bool>* stop{};
  bool pulled{};
  bool failed_pull{};
  bool source_eof{};
  Status status{Status::kSuccess};

  std::unique_ptr<SpillableStore>* output{};
  size_t budget{};
  size_t remaining{};
  size_t morsel_tile_idx{0};
  bool* retry_pull{};
  bool* grow_retried{};
  size_t* parallel_pull_retries{};
  ParallelReclaimSignal* reclaim_signal{};
  uint64_t* handled_spill_epoch{};
  PipelineWeights* weights{};
  // Fused Filter -> Reduce consumer when it is not `sink` itself (fanout
  // branches publish to their branch sink after the frame runs).
  OocGroupAggSink* reduce_sink{};
  // Lazily resolved ReduceFilterColumnMap for `reduce_filter_slot`.
  std::optional<std::optional<std::vector<size_t>>> reduce_filter_map{};
  uint32_t reduce_filter_slot{UINT32_MAX};
  // P1-2(c) Star HtProbe -> Map -> GroupAgg fusion state.
  bool star_consumed{false};
  const PipelineSource* star_col_map_source{};
  std::optional<std::optional<std::vector<size_t>>> star_col_map{};

  StatusOr<bool> Begin(uint32_t) {
    if (stop && stop->load(std::memory_order_acquire)) return false;
    // L20: amortize cooperative statement timeout checks across tiles in a
    // morsel while always checking tile 0 and every 4th tile.
    if ((morsel_tile_idx++ & 3U) == 0U) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    if (source != nullptr) {
      batch->Reset();
      scratch->Reset();
      arena->Reset();
    }
    *exhausted = false;
    return true;
  }
  StatusOr<bool> Pull(uint32_t) {
    star_consumed = false;
    size_t fetch = demand;
    if (!sink && !output) {
      for (const auto& op : ops) {
        if (auto n = op->MaxInputDemand()) {
          fetch = std::min(fetch, *n);
          break;
        }
        if (!op->IsRowPreserving()) break;
      }
      if (!fetch) {
        pulled = false;
        return false;
      }
    }
    bool skipped = false;
    bool consumed = false;
    size_t matched_rows = 0;
    auto read = [&]() -> StatusOr<bool> {
      if (weights) weights->size = 0;
      if (!weights && !output && reduce_sink == nullptr) {
        auto* agg = dynamic_cast<OocGroupAggSink*>(sink);
        auto* probe = dynamic_cast<OocAdaptiveHashProbeSource*>(source);
        if (agg != nullptr && probe != nullptr && probe->HasStarProbeChain()) {
          if (!star_col_map || star_col_map_source != source) {
            star_col_map.emplace(StarProbeColumnMap(ops));
            star_col_map_source = source;
          }
          if (*star_col_map) {
            const std::span<const size_t> cmap(**star_col_map);
            auto consumer = [&](const OocGroupAggSink::StarProbeLeafView& view,
                                std::span<uint64_t> hits,
                                std::span<uint64_t> nrej)
                -> StatusOr<std::optional<size_t>> {
              return agg->TryConsumeStarProbeLeaf(ctx, worker, view, cmap, hits,
                                                  nrej);
            };
            if (parallel || !source_mu) {
              return probe->TryPullStarProbeForConsumer(
                  ctx, parallel ? std::optional{worker} : std::nullopt, *arena,
                  batch, fetch, consumer, &consumed, &matched_rows);
            }
            std::scoped_lock lock(*source_mu);
            if (stop->load(std::memory_order_acquire)) {
              skipped = true;
              return false;
            }
            return probe->TryPullStarProbeForConsumer(ctx, std::nullopt, *arena,
                                                      batch, fetch, consumer,
                                                      &consumed, &matched_rows);
          }
        }
      }
      if (parallel || !source_mu)
        return source->PullTile(ctx,
                                parallel ? std::optional{worker} : std::nullopt,
                                *arena, batch, fetch, weights);
      std::scoped_lock lock(*source_mu);
      if (stop->load(std::memory_order_acquire)) {
        skipped = true;
        return false;
      }
      return source->PullTile(ctx, std::nullopt, *arena, batch, fetch, weights);
    };
    auto next = read();
    if (!next.HasValue()) {
      failed_pull = true;
      return next.GetStatus();
    }
    if (retry_pull) *retry_pull = false;
    if (grow_retried) *grow_retried = false;
    if (parallel_pull_retries) *parallel_pull_retries = 0;
    if (consumed) {
      star_consumed = true;
      pulled = true;
      source_eof = false;
      source->RecordObservedRows(matched_rows);
      for (const auto& op : ops) {
        if (op) op->RecordObservedRows(matched_rows);
      }
      return true;
    }
    pulled = next.Value();
    source_eof = !pulled && !skipped;
    if (pulled) {
      source->RecordObservedRows(ObservedRows());
    }
    return pulled;
  }
  [[nodiscard]] uint64_t ObservedRows() const noexcept {
    if (weights != nullptr && weights->size > 0) {
      uint64_t total = 0;
      for (size_t i = 0; i < weights->size; ++i) total += weights->values[i];
      return total;
    }
    return static_cast<uint64_t>(batch->Size());
  }
  // P1-2(a): offers the unfiltered batch to an ungrouped reduce sink, which
  // evaluates the predicate inside its reduce kernel. Zero means the sink
  // declined without consuming anything.
  StatusOr<int32_t> TryFilteredReduce(uint32_t slot, FilterOp& filter) {
    auto* agg = reduce_sink != nullptr ? reduce_sink
                                       : dynamic_cast<OocGroupAggSink*>(sink);
    if (agg == nullptr || batch->Empty()) return 0;
    if (!reduce_filter_map || reduce_filter_slot != slot) {
      reduce_filter_map.emplace(ReduceFilterColumnMap(ops, slot));
      reduce_filter_slot = slot;
    }
    if (!*reduce_filter_map) return 0;
    const size_t in_rows = batch->Size();
    ASSIGN_OR_RETURN(
        std::optional<size_t>, matched,
        agg->TryConsumeFilteredTile(ctx, worker, *batch, filter.Predicate(),
                                    filter.InputSchema(), **reduce_filter_map));
    if (!matched) return 0;
    filter.RecordFusedBatch(in_rows, *matched);
    for (size_t k = slot; k < ops.size(); ++k) {
      ops[k]->RecordObservedRows(*matched);
    }
    batch->Reset();
    return static_cast<int32_t>(ops.size() - slot);
  }
  StatusOr<int32_t> TryStage(uint32_t slot) {
    // A reusable frame can have different bindings from the prototype.
    if (weights || slot >= ops.size()) return 0;
    auto* filter = dynamic_cast<FilterOp*>(ops[slot].get());
    if (!filter) return 0;
    ASSIGN_OR_RETURN(int32_t, fused, TryFilteredReduce(slot, *filter));
    if (fused != 0 || slot + 1 >= ops.size()) return fused;
    size_t next = slot + 1;
    while (next < ops.size() && ops[next]->IsPassThrough()) ++next;
    if (next >= ops.size() || next - slot >= static_cast<size_t>(INT32_MAX))
      return 0;
    auto* project = dynamic_cast<ProjectOp*>(ops[next].get());
    if (!project) return 0;
    scratch->Reset();
    ASSIGN_OR_RETURN(
        bool, committed,
        project->TryRunFusedStage(ctx, *batch, *filter, *arena, scratch));
    if (!committed) return 0;
    std::swap(*batch, *scratch);
    scratch->Reset();
    const uint64_t n = static_cast<uint64_t>(batch->Size());
    for (size_t k = slot; k <= next; ++k) ops[k]->RecordObservedRows(n);
    return static_cast<int32_t>(next - slot + 1);
  }
  StatusOr<bool> Select(uint32_t slot) {
    bool handled = false;
    RETURN_IF_FAIL(ops[slot]->ProcessTileInPlaceSelection(ctx, *arena, batch,
                                                          exhausted, &handled));
    if (handled) ops[slot]->RecordObservedRows(ObservedRows());
    return !handled;
  }
  StatusOr<bool> Transform(uint32_t slot) {
    if (batch->HasSelection()) {
      RETURN_IF_FAIL(CompactTileSelection(*arena, batch, scratch));
    }
    bool passed = false;
    scratch->Reset();
    RETURN_IF_FAIL(ops[slot]->ProcessTileOwned(ctx, batch, *arena, scratch,
                                               exhausted, &passed));
    if (!passed) {
      std::swap(*batch, *scratch);
      scratch->Reset();
    }
    ops[slot]->RecordObservedRows(ObservedRows());
    return true;
  }
  Status PublishWeighted() {
    if (!sink || weights->size != batch->Size() ||
        weights->size > kDefaultVectorSize)
      return Status::kInvalidArgument;
    const auto counts = std::span(weights->values).first(weights->size);
    ASSIGN_OR_RETURN(bool, consumed,
                     sink->TryConsumeWeightedTile(ctx, worker, *batch, counts));
    if (consumed) return Status::kSuccess;
    // A runtime type change or a spill can invalidate a binding. Replay
    // only the untouched batch as bounded selections over the same values.
    std::array<uint32_t, kDefaultVectorSize> positions;
    alignas(64) std::array<uint32_t, kDefaultVectorSize> selection;
    for (size_t i = 0; i < counts.size(); ++i)
      positions[i] = batch->MapRow(static_cast<uint32_t>(i));
    size_t used = 0;
    auto drain = [&]() -> Status {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      TileView view = *batch;
      view.SetSelection(selection.data(), static_cast<uint32_t>(used));
      used = 0;
      return sink->ConsumeTile(ctx, worker, view);
    };
    for (size_t i = 0; i < counts.size(); ++i) {
      for (size_t n = counts[i]; n;) {
        const size_t take = std::min(n, selection.size() - used);
        std::fill_n(selection.data() + used, take, positions[i]);
        n -= take;
        used += take;
        if (used == selection.size()) RETURN_IF_FAIL(drain());
      }
    }
    if (used) RETURN_IF_FAIL(drain());
    return Status::kSuccess;
  }
  StatusOr<bool> Publish(uint32_t dense) {
    if (weights && weights->size) {
      RETURN_IF_FAIL(PublishWeighted());
      return true;
    }
    if (batch->Empty()) {
      if (batch->HasSelection()) batch->Reset();
      return false;
    }
    if (dense && !output && batch->HasSelection()) {
      RETURN_IF_FAIL(CompactTileSelection(*arena, batch, scratch));
    }
    if (sink) {
      RETURN_IF_FAIL(sink->ConsumeTile(ctx, worker, *batch));
      if (sink->EarlyStopRequested() && exhausted != nullptr) {
        *exhausted = true;
      }
    }
    if (output) {
      if (!*output)
        *output = std::make_unique<SpillableStore>(
            SpillableStore::Options{.spill_store = &ctx->spill_store,
                                    .memory_budget_bytes = budget,
                                    .grant = &ctx->grant,
                                    .register_consumer_guard = false});
      RETURN_IF_FAIL((*output)->AppendTile(*batch));
      batch->Reset();
    }
    return true;
  }
  StatusOr<bool> Yield(uint32_t) {
    if (sink) {
      if (*exhausted) stop->store(true, std::memory_order_release);
      const uint64_t req_epoch =
          reclaim_signal
              ? reclaim_signal->requested_epoch.load(std::memory_order_acquire)
              : 0;
      const bool peer_spill = reclaim_signal && handled_spill_epoch &&
                              req_epoch != *handled_spill_epoch;
      if (((!batch->Empty() || star_consumed) && ctx->grant.SpillRequested()) ||
          peer_spill) {
        batch->Reset();
        scratch->Reset();
        arena->ReleaseAll();
        for (const auto& op : ops) op->ReleaseScratch();
        RETURN_IF_FAIL(ctx->Reclaim(
            *sink, source_mu ? std::optional{worker} : std::nullopt));
        if (peer_spill) {
          *handled_spill_epoch = req_epoch;
          reclaim_signal->NotifyCompleted();
        }
      }
    }
    if (*exhausted) return true;
    if (!sink && !output) return !batch->Empty();
    return --remaining == 0;
  }
  static int32_t NonEmpty(void* ptr, uint32_t) noexcept {
    return !static_cast<BatchFrame*>(ptr)->batch->Empty();
  }
  template <auto Method>
  static int32_t Invoke(void* ptr, uint32_t slot) noexcept {
    auto& frame = *static_cast<BatchFrame*>(ptr);
    auto result = RunExceptionSafe([&] { return (frame.*Method)(slot); },
                                   "pipeline instruction failed");
    if (result.HasValue()) return result.Value();
    frame.status = result.GetStatus();
    return -1;
  }
};

constexpr JitBatchKernel::Calls kBatchCalls{
    BatchFrame::Invoke<&BatchFrame::Begin>,
    BatchFrame::Invoke<&BatchFrame::Pull>,
    BatchFrame::NonEmpty,
    BatchFrame::Invoke<&BatchFrame::Select>,
    BatchFrame::Invoke<&BatchFrame::Transform>,
    BatchFrame::Invoke<&BatchFrame::Publish>,
    BatchFrame::Invoke<&BatchFrame::Yield>,
    [](void* p, uint32_t slot) noexcept -> int32_t {
      auto& frame = *static_cast<BatchFrame*>(p);
      auto result = frame.TryStage(slot);
      if (result.HasValue()) return result.Value();
      frame.status = result.GetStatus();
      return -1;
    }};

JitBatchKernel LowerBatch(std::span<const OpPtr> ops, bool pull, bool dense,
                          bool reusable = false,
                          const PipelineSink* sink = nullptr,
                          size_t* fused_reduce_spans_out = nullptr) {
  using Input = JitBatchKernel::Input;
  std::vector<Input> inputs;
  inputs.reserve(ops.size());
  for (const auto& op : ops) {
    // Parameter substitution can change whether this transform is a no-op.
    if (!reusable && op->IsPassThrough())
      inputs.push_back(Input::kPassThrough);
    else
      inputs.push_back(op->SupportsSelectionInput() ? Input::kSelection
                                                    : Input::kDense);
  }
  const bool has_reduce_sink =
      sink != nullptr && sink->SupportsSelectionInput() &&
      dynamic_cast<const OocGroupAggSink*>(sink) != nullptr;
  size_t fused_reduce_spans = 0;
  if (ops.size() >= 2 || (has_reduce_sink && !ops.empty())) {
    std::vector<FusionNodeDesc> descs(ops.size() + (has_reduce_sink ? 1U : 0U));
    uint32_t prev = FusionNodeDesc::kNoProducer;
    const FilterOp* prev_filter = nullptr;
    for (size_t i = 0; i < ops.size(); ++i) {
      if (inputs[i] == Input::kPassThrough) continue;
      FusionNodeDesc& d = descs[i];
      d.producer = prev;
      d.user_count = 1U;
      const FilterOp* cur_filter = nullptr;
      if (inputs[i] == Input::kSelection) {
        cur_filter = dynamic_cast<const FilterOp*>(ops[i].get());
      }
      if (cur_filter != nullptr) {
        d.domain_kind = DomainKind::kSubset;
        d.scalar_eligible = true;
        d.covers_input = true;
      } else if (const auto* project =
                     dynamic_cast<const ProjectOp*>(ops[i].get())) {
        d.domain_kind = DomainKind::kBase;
        d.scalar_eligible = true;
        d.covers_input =
            prev_filter != nullptr && project->CanFuseFilter(*prev_filter);
      }
      prev = static_cast<uint32_t>(i);
      prev_filter = cur_filter;
    }
    if (has_reduce_sink && prev != FusionNodeDesc::kNoProducer) {
      FusionNodeDesc& sd = descs[ops.size()];
      sd.domain_kind = DomainKind::kGroup;
      sd.producer = prev;
      sd.user_count = 1U;
      sd.scalar_eligible = false;
      sd.covers_input = true;
      sd.terminal_reduce_sink = true;
    }
    // Plan maximal vertical fusion across FilterOp* -> [ProjectOp] ->
    // [OocGroupAggSink], wiring every fusible FilterOp -> ProjectOp edge into
    // a single fused StageProgram and passing selection-bearing tiles directly
    // into selection-capable OocGroupAggSink without intermediate compaction.
    for (const FusionSpan& span : PlanMaximalFusion(descs)) {
      if (span.node_count < 2U) continue;
      const size_t op_limit = std::min<size_t>(span.end_node + 1U, ops.size());
      uint32_t last_active = FusionNodeDesc::kNoProducer;
      for (size_t i = span.begin_node; i < op_limit; ++i) {
        if (inputs[i] == Input::kPassThrough) continue;
        if (last_active != FusionNodeDesc::kNoProducer &&
            descs[last_active].domain_kind == DomainKind::kSubset &&
            descs[i].domain_kind == DomainKind::kBase) {
          inputs[last_active] = Input::kStage;
        }
        last_active = static_cast<uint32_t>(i);
      }
      if (has_reduce_sink && span.end_node == ops.size()) {
        ++fused_reduce_spans;
        dense = false;
      }
    }
  }
  // P1-2(a): the last FilterOp feeding an ungrouped reduce sink through pure
  // column projections becomes a fusion point (`TryFilteredReduce`).
  if (has_reduce_sink) {
    if (const auto slot = FusibleReduceFilterSlot(ops);
        slot && inputs[*slot] != Input::kPassThrough) {
      inputs[*slot] = Input::kStage;
    }
  }
  if (fused_reduce_spans_out != nullptr) {
    *fused_reduce_spans_out = fused_reduce_spans;
  }
  return JitBatchKernel(inputs, pull, dense);
}
}  // namespace

Status ApplyOperatorChainTile(PipelineContext* ctx, std::span<const OpPtr> ops,
                              TileArena& arena, TileView* tile,
                              TileView* scratch, bool* exhausted,
                              bool materialize_selection,
                              std::optional<JitBatchKernel>* cached_kernel) {
  if (ops.empty() && (!materialize_selection || !tile->HasSelection())) {
    return Status::kSuccess;
  }
  BatchFrame frame{ctx, ops, &arena, tile, scratch, exhausted};
  if (cached_kernel != nullptr) {
    if (!cached_kernel->has_value()) {
      cached_kernel->emplace(LowerBatch(ops, false, materialize_selection));
    }
    (*cached_kernel)->Run(&frame, kBatchCalls);
  } else {
    LowerBatch(ops, false, materialize_selection).Run(&frame, kBatchCalls);
  }
  return frame.status;
}

namespace {
StatusOr<std::vector<OpVec>> BuildWorkerOpChains(PipelineContext* ctx,
                                                 const OpVec& ops, size_t dop);
Status RunScopedParallelBranches(PipelineContext* ctx, size_t count,
                                 const char* err_msg,
                                 const std::function<Status(size_t)>& fn);
}  // namespace

FanoutPipelineSink::FanoutPipelineSink(std::vector<Branch> branches) {
  branches_.reserve(branches.size());
  for (auto& b : branches) {
    BranchRuntime rt;
    rt.spec = std::move(b);
    branches_.push_back(std::move(rt));
  }
}

FanoutPipelineSink::~FanoutPipelineSink() = default;

bool FanoutPipelineSink::SupportsParallelConsume() const noexcept {
  if (branches_.empty()) return false;
  for (const auto& b : branches_) {
    if (!b.spec.sink || !b.spec.sink->SupportsParallelConsume()) return false;
    if (b.spec.prefix_filter && !b.spec.prefix_filter->IsParallelSafe())
      return false;
    for (const auto& op : b.spec.operators) {
      if (!op || !op->IsParallelSafe()) return false;
    }
  }
  return true;
}

size_t FanoutPipelineSink::PreferredGrantBytes(size_t workers) const {
  size_t total = 0;
  for (const auto& b : branches_) {
    if (!b.spec.sink) continue;
    const size_t pref = b.spec.sink->PreferredGrantBytes(workers);
    if (pref > std::numeric_limits<size_t>::max() - total) {
      return std::numeric_limits<size_t>::max();
    }
    total += pref;
  }
  return total;
}

size_t FanoutPipelineSink::MinWorkerBudgetBytes() const noexcept {
  size_t total = 0;
  for (const auto& b : branches_) {
    if (!b.spec.sink) continue;
    const size_t min_b = b.spec.sink->MinWorkerBudgetBytes();
    if (min_b > std::numeric_limits<size_t>::max() - total) {
      return std::numeric_limits<size_t>::max();
    }
    total += min_b;
  }
  return std::max<size_t>(size_t{64} << 10, total);
}

Status FanoutPipelineSink::Init(PipelineContext* ctx, size_t worker_count) {
  worker_count_ = std::max<size_t>(1, worker_count);
  workers_.clear();
  workers_.resize(worker_count_);
  for (auto& ws : workers_) {
    ws.arena = MakePipelineWireArena();
    ws.exhausted.assign(branches_.size(), 0);
  }
  for (auto& b : branches_) {
    if (!b.spec.sink) {
      return StatusError(StatusCode::kRuntimeError,
                         "fanout branch missing sink");
    }
    RETURN_IF_FAIL(b.spec.sink->Init(ctx, worker_count_));
    b.kernel.emplace(
        LowerBatch(b.spec.operators, /*pull=*/false,
                   /*dense=*/!b.spec.sink->SupportsSelectionInput(),
                   /*eager=*/false, b.spec.sink.get()));
    b.parallel_ops = worker_count_ > 1;
    if (worker_count_ == 1) {
      if (b.spec.prefix_filter) {
        RETURN_IF_FAIL(b.spec.prefix_filter->Open(ctx));
        b.spec.prefix_filter->MarkObservedStarted();
      }
      for (const auto& op : b.spec.operators) {
        if (op) {
          RETURN_IF_FAIL(op->Open(ctx));
          op->MarkObservedStarted();
        }
      }
    } else {
      if (b.spec.prefix_filter) {
        OpVec single_pf{b.spec.prefix_filter};
        ASSIGN_OR_RETURN(std::vector<OpVec>, pf_opened,
                         BuildWorkerOpChains(ctx, single_pf, worker_count_));
        b.worker_prefix_filters.reserve(worker_count_);
        for (size_t w = 0; w < worker_count_; ++w) {
          b.worker_prefix_filters.push_back(std::move(pf_opened[w][0]));
        }
        b.spec.prefix_filter->MarkObservedStarted();
      }
      ASSIGN_OR_RETURN(
          std::vector<OpVec>, opened,
          BuildWorkerOpChains(ctx, b.spec.operators, worker_count_));
      b.worker_ops = std::move(opened);
      for (const auto& op : b.spec.operators) {
        if (op) op->MarkObservedStarted();
      }
    }
    b.prefix_reduce_col_map.reset();
    b.prefix_reduce_sink = nullptr;
    if (auto* agg = dynamic_cast<OocGroupAggSink*>(b.spec.sink.get());
        agg != nullptr && b.spec.prefix_filter != nullptr) {
      const auto* fop =
          dynamic_cast<const FilterOp*>(b.spec.prefix_filter.get());
      if (fop != nullptr && fop->HasCompiledStage() && fop->IsParallelSafe() &&
          !ContainsVolatileCall(fop->Predicate())) {
        if (auto op_map = StarProbeColumnMap(b.spec.operators)) {
          const bool has_project =
              std::ranges::any_of(b.spec.operators, [](const OpPtr& op) {
                return dynamic_cast<const ProjectOp*>(op.get()) != nullptr;
              });
          const size_t in_cols = fop->InputSchema().ColumnCount();
          std::vector<size_t> col_map;
          bool ok = true;
          if (has_project) {
            col_map.reserve(op_map->size());
            for (const size_t s : *op_map) {
              size_t mapped = s;
              if (b.spec.post_filter_projection.has_value()) {
                if (s >= b.spec.post_filter_projection->size()) {
                  ok = false;
                  break;
                }
                mapped =
                    static_cast<size_t>((*b.spec.post_filter_projection)[s]);
              }
              if (mapped >= in_cols) {
                ok = false;
                break;
              }
              col_map.push_back(mapped);
            }
          } else if (b.spec.post_filter_projection.has_value()) {
            col_map.reserve(b.spec.post_filter_projection->size());
            for (const auto s : *b.spec.post_filter_projection) {
              if (static_cast<size_t>(s) >= in_cols) {
                ok = false;
                break;
              }
              col_map.push_back(static_cast<size_t>(s));
            }
          } else {
            col_map.resize(in_cols);
            std::iota(col_map.begin(), col_map.end(), size_t{0});
          }
          if (ok) {
            b.prefix_reduce_col_map = std::move(col_map);
            b.prefix_reduce_sink = agg;
          }
        }
      }
    }
  }
  return Status::kSuccess;
}

Status FanoutPipelineSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                       const TileView& input) {
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fanout worker_id out of range");
  }
  if (input.Empty()) return Status::kSuccess;
  WorkerScratch& ws = workers_[worker_id];
  for (size_t bi = 0; bi < branches_.size(); ++bi) {
    if (ws.exhausted[bi] != 0) continue;
    RETURN_IF_FAIL(ctx->CheckCancelled());
    auto& b = branches_[bi];
    ws.scratch.Reset();
    ws.arena.Reset();
    TileView branch_tile = input;
    if (b.spec.input_projection.has_value()) {
      branch_tile.ProjectSlotsInPlace(*b.spec.input_projection);
    }
    bool branch_exhausted = false;
    PipelineOperator* pf =
        b.parallel_ops && worker_id < b.worker_prefix_filters.size()
            ? b.worker_prefix_filters[worker_id].get()
            : b.spec.prefix_filter.get();
    if (pf != nullptr && !branch_tile.Empty() &&
        b.prefix_reduce_sink != nullptr &&
        b.prefix_reduce_col_map.has_value()) {
      if (auto* fop = dynamic_cast<FilterOp*>(pf)) {
        const size_t in_rows = branch_tile.Size();
        auto matched = b.prefix_reduce_sink->TryConsumeFilteredTile(
            ctx, worker_id, branch_tile, fop->Predicate(), fop->InputSchema(),
            *b.prefix_reduce_col_map);
        if (!matched.HasValue()) {
          branch_tile.Reset();
          ws.scratch.Reset();
          ws.arena.ReleaseAll();
          return matched.GetStatus();
        }
        if (matched.Value().has_value()) {
          const size_t kept = *matched.Value();
          fop->RecordFusedBatch(in_rows, kept);
          fop->RecordObservedRows(kept);
          const std::span<const OpPtr> ops =
              b.parallel_ops ? std::span<const OpPtr>(b.worker_ops[worker_id])
                             : std::span<const OpPtr>(b.spec.operators);
          for (const auto& op : ops) {
            if (op) op->RecordObservedRows(kept);
          }
          branch_tile.Reset();
          continue;
        }
      }
    }
    if (pf != nullptr && !branch_tile.Empty()) {
      bool handled = false;
      Status pf_st = pf->ProcessTileInPlaceSelection(
          ctx, ws.arena, &branch_tile, &branch_exhausted, &handled);
      if (pf_st.ok() && !handled) {
        if (branch_tile.HasSelection()) {
          pf_st = CompactTileSelection(ws.arena, &branch_tile, &ws.scratch);
        }
        if (pf_st.ok()) {
          ws.scratch.Reset();
          bool passed = false;
          pf_st = pf->ProcessTileOwned(ctx, &branch_tile, ws.arena, &ws.scratch,
                                       &branch_exhausted, &passed);
          if (pf_st.ok() && !passed) {
            std::swap(branch_tile, ws.scratch);
            ws.scratch.Reset();
          }
        }
      }
      if (!pf_st.ok()) {
        branch_tile.Reset();
        ws.scratch.Reset();
        ws.arena.ReleaseAll();
        return pf_st;
      }
      pf->RecordObservedRows(branch_tile.Size());
    }
    if (b.spec.post_filter_projection.has_value() && !branch_tile.Empty()) {
      branch_tile.ProjectSlotsInPlace(*b.spec.post_filter_projection);
    }
    const std::span<const OpPtr> ops =
        b.parallel_ops ? std::span<const OpPtr>(b.worker_ops[worker_id])
                       : std::span<const OpPtr>(b.spec.operators);
    if (!branch_tile.Empty() &&
        (!ops.empty() || (!b.spec.sink->SupportsSelectionInput() &&
                          branch_tile.HasSelection()))) {
      BatchFrame frame{ctx,          ops,         &ws.arena,
                       &branch_tile, &ws.scratch, &branch_exhausted};
      frame.worker = worker_id;
      frame.reduce_sink = dynamic_cast<OocGroupAggSink*>(b.spec.sink.get());
      b.kernel->Run(&frame, kBatchCalls);
      if (!frame.status.ok()) {
        branch_tile.Reset();
        ws.scratch.Reset();
        ws.arena.ReleaseAll();
        return frame.status;
      }
    }
    if (!branch_tile.Empty()) {
      const Status st = b.spec.sink->ConsumeTile(ctx, worker_id, branch_tile);
      if (!st.ok()) {
        branch_tile.Reset();
        ws.scratch.Reset();
        ws.arena.ReleaseAll();
        return st;
      }
    }
    if (branch_exhausted) {
      ws.exhausted[bi] = 1;
    }
    branch_tile.Reset();
    ws.scratch.Reset();
    ws.arena.Reset();
    if (ctx->grant.SpillRequested()) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, worker_id));
    }
  }
  return Status::kSuccess;
}

Status FanoutPipelineSink::OnSpillRequested(PipelineContext* ctx) {
  for (auto& b : branches_) {
    if (b.spec.sink) {
      RETURN_IF_FAIL(b.spec.sink->OnSpillRequested(ctx));
    }
  }
  return Status::kSuccess;
}

Status FanoutPipelineSink::OnSpillRequested(PipelineContext* ctx,
                                            size_t worker_id) {
  for (auto& b : branches_) {
    if (b.spec.sink) {
      RETURN_IF_FAIL(b.spec.sink->OnSpillRequested(ctx, worker_id));
    }
  }
  return Status::kSuccess;
}

Status FanoutPipelineSink::Combine(PipelineContext* ctx) {
  for (auto& ws : workers_) {
    ws.scratch.Reset();
    ws.arena.ReleaseAll();
  }
  for (size_t bi = 0; bi < branches_.size(); ++bi) {
    auto& b = branches_[bi];
    const bool any_early_stop =
        std::ranges::any_of(workers_, [bi](const WorkerScratch& ws) {
          return bi < ws.exhausted.size() && ws.exhausted[bi] != 0;
        });
    b.worker_prefix_filters.clear();
    b.worker_ops.clear();
    if (!b.parallel_ops) {
      if (b.spec.prefix_filter) b.spec.prefix_filter->ReleaseScratch();
      for (const auto& op : b.spec.operators) {
        if (op) op->ReleaseScratch();
      }
    }
    if (!any_early_stop) {
      if (b.spec.prefix_filter) {
        b.spec.prefix_filter->MarkObservedComplete();
        b.spec.prefix_filter->OnInputDrained();
      }
      for (const auto& op : b.spec.operators) {
        if (op) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
    }
  }
  workers_.clear();
  const bool run_parallel = ctx != nullptr && branches_.size() > 1 &&
                            (ctx->permitted_dop > 1 || worker_count_ > 1) &&
                            ParallelWorkerCount(branches_.size()) > 1;
  if (!run_parallel) {
    for (auto& b : branches_) {
      if (ctx != nullptr) RETURN_IF_FAIL(ctx->CheckCancelled());
      RETURN_IF_FAIL(b.spec.sink->Combine(ctx));
    }
    return Status::kSuccess;
  }
  return RunScopedParallelBranches(
      ctx, branches_.size(), "fanout branch combine failed",
      [&](size_t bi) -> Status {
        return branches_[bi].spec.sink->Combine(ctx);
      });
}

StatusOr<std::shared_ptr<PipelineSource>> FanoutPipelineSink::Finalize(
    PipelineContext* ctx) {
  auto publish_branch = [&](BranchRuntime& b,
                            std::shared_ptr<PipelineSource> out) -> Status {
    if (b.spec.output_binding) {
      RETURN_IF_FAIL(
          b.spec.output_binding->Bind(std::move(out), b.spec.completion));
    } else if (b.spec.completion.has_value()) {
      auto* build = dynamic_cast<OocHashBuildSink*>(b.spec.sink.get());
      if (!build) return Status::kInvalidArgument;
      RETURN_IF_FAIL(build->Publish(*b.spec.completion));
    }
    b.spec.output_binding.reset();
    b.spec.prefix_filter.reset();
    b.spec.operators.clear();
    b.spec.sink.reset();
    b.kernel.reset();
    return Status::kSuccess;
  };
  const bool run_parallel = ctx != nullptr && branches_.size() > 1 &&
                            (ctx->permitted_dop > 1 || worker_count_ > 1) &&
                            ParallelWorkerCount(branches_.size()) > 1;
  if (!run_parallel) {
    for (auto& b : branches_) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, out,
                       b.spec.sink->Finalize(ctx));
      RETURN_IF_FAIL(publish_branch(b, std::move(out)));
    }
    return std::make_shared<TileVectorSource>(std::vector<TileView>{},
                                              "FanoutComplete");
  }
  std::vector<std::shared_ptr<PipelineSource>> outputs(branches_.size());
  RETURN_IF_FAIL(RunScopedParallelBranches(
      ctx, branches_.size(), "fanout branch finalize failed",
      [&](size_t bi) -> Status {
        ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, out,
                         branches_[bi].spec.sink->Finalize(ctx));
        outputs[bi] = std::move(out);
        return Status::kSuccess;
      }));
  for (size_t bi = 0; bi < branches_.size(); ++bi) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    RETURN_IF_FAIL(publish_branch(branches_[bi], std::move(outputs[bi])));
  }
  return std::make_shared<TileVectorSource>(std::vector<TileView>{},
                                            "FanoutComplete");
}

std::string FanoutPipelineSink::Describe() const {
  return "Fanout(" + std::to_string(branches_.size()) + ")";
}

void FanoutPipelineSink::DumpExplain(std::ostream& out, int indent) const {
  out << PadIndent(indent) << Describe() << "\n";
  for (size_t i = 0; i < branches_.size(); ++i) {
    const auto& b = branches_[i].spec;
    out << PadIndent(indent + 2) << "Branch[" << i << "]: " << b.name << "\n";
    for (const auto& op : b.operators) {
      if (op) op->DumpExplain(out, indent + 4);
    }
    if (b.sink) b.sink->DumpExplain(out, indent + 4);
  }
}

StatusOr<Executor> PipelineGraph::ExecuteCommand(
    const HighCommand& request, TransactionContext& ctx,
    const CommandHandler& handler, PipelineContext::SubqueryExecuteFn* inputs) {
  LambOp effect;
  effect.op = HighOp::kCommand;
  effect.attrs = request;
  auto owner =
      std::make_shared<HighProgram>(HighProgram::Tail{std::move(effect)});
  const auto& program = *owner;
  RETURN_IF_FAIL(program.GetStatus());
  const auto command = *program.Instructions().front().Command();
  if (inputs && inputs->bind) inputs->BindCommand(owner);
  // DDL and DML can take effect during preparation or the first pull.
  // Never retry a handler and never eagerly pull its write cursor.
  RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
  ASSIGN_OR_RETURN(Executor, result, handler(command.opcode));
  if (!result || (command.opcode == StatementType::kSelect &&
                  command.mode != HighCommand::Mode::kExplain))
    return result;
  PipelineGraph graph;
  graph.column_flow = program.Explain();
  auto& output = graph.stages.emplace_back();
  output.id = 0;
  output.name = "Output";
  output.source = std::make_shared<StreamingExecutorSource>(
      std::move(result), StatementTypeName(command.opcode));
  return Executor(std::make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}

void PipelineGraph::SetAutoDop(const HighMemory& memory) {
  auto_dop_minimum = memory.minimum;
  requested_dop = memory.input.RequestedDop(memory.minimum);
}

namespace {
[[nodiscard]] bool IsPartitionChainSource(
    const PipelineSource* source) noexcept;
}  // namespace

size_t AutoStageRowsPerWorker(
    const PipelineSource* source,
    std::span<const std::shared_ptr<PipelineOperator>> operators,
    const PipelineSink* sink) noexcept {
  constexpr size_t kHeavyRowsPerWorker = 16384;
  constexpr size_t kLightRowsPerWorker = 32768;
  if (sink != nullptr &&
      (dynamic_cast<const OocSortSink*>(sink) != nullptr ||
       dynamic_cast<const OocWindowSink*>(sink) != nullptr ||
       dynamic_cast<const OocCrossJoinBuildSink*>(sink) != nullptr ||
       dynamic_cast<const FanoutPipelineSink*>(sink) != nullptr)) {
    return kHeavyRowsPerWorker;
  }
  if (source != nullptr &&
      (dynamic_cast<const OocAdaptiveHashProbeSource*>(source) != nullptr ||
       dynamic_cast<const OocLazyCrossJoinSource*>(source) != nullptr ||
       IsPartitionChainSource(source))) {
    return kHeavyRowsPerWorker;
  }
  size_t compute_ops = 0;
  for (const auto& op : operators) {
    if (op != nullptr && !op->IsPassThrough() && ++compute_ops >= 2) {
      return kHeavyRowsPerWorker;
    }
  }
  return kLightRowsPerWorker;
}

size_t PipelineContext::StageDopLimit(const PipelineStageState& stage) const {
  size_t limit = permitted_dop;
  if (auto_dop_minimum && single_stage_ == &stage) {
    if (const auto* cte =
            dynamic_cast<const OocSharedCteSource*>(stage.source.get())) {
      if (const auto rows = cte->EstimatedRowCount();
          rows && std::in_range<size_t>(*rows)) {
        LambCardinality exact;
        exact.rows = *rows;
        // Raise only the estimate-derived ceiling. The stage still has to fit
        // its current grant, physical partitions and the operators' parallel
        // contracts.
        limit = std::max(limit, exact.RequestedDop(*auto_dop_minimum));
      }
    }
  }
  if (plan_version != nullptr) {
    if (const L1aStageOverride* ov = plan_version->FindOverride(stage.ordinal);
        ov != nullptr && ov->dop_limit.has_value()) {
      limit = std::clamp<size_t>(*ov->dop_limit, 1, std::max<size_t>(1, limit));
    }
  }
  return limit;
}

void PipelineContext::BeginWave(
    std::span<const PipelineStageState> stages) noexcept {
  single_stage_ = stages.size() == 1 ? &stages.front() : nullptr;
  wave_share_ = wave_floor_ = wave_dop_budget_ = 0;
  wave_stage_count_ = wave_start_used_ = 0;
  if (stages.empty()) return;
  wave_stage_count_ = stages.size();
  for (const auto& stage : stages) {
    if (stage.sink) wave_floor_ += stage.sink->MinWorkerBudgetBytes();
  }
  // Budget before Init registers consumers. Otherwise the first independent
  // build can plan against the entire grant while its siblings are opening.
  const size_t granted = grant.GrantedBytes();
  size_t cap = 0;
  if (granted) {
    wave_start_used_ = std::min(grant.UsedBytes(), granted);
    cap = granted - wave_start_used_;
    wave_share_ = std::max<size_t>(1, cap / stages.size());
  } else if (stages.size() > 1 && grant.Unlimited()) {
    cap = OperatorBudgetBytes();
    wave_share_ = std::max<size_t>(1, cap / stages.size());
  } else {
    cap = OperatorBudgetBytes();
  }
  if (plan_version != nullptr) {
    if (stages.size() == 1) {
      if (const L1aStageOverride* ov =
              plan_version->FindOverride(stages.front().ordinal);
          ov != nullptr && ov->memory_budget_bytes.has_value() && cap > 0) {
        wave_dop_budget_ = wave_share_ > 0 ? wave_share_ : cap;
        const size_t floor = std::max<size_t>(1, wave_floor_);
        wave_share_ = std::clamp<size_t>(*ov->memory_budget_bytes, floor,
                                         std::max(floor, cap));
      }
    } else {
      for (const auto& stage : stages) {
        if (const L1aStageOverride* ov =
                plan_version->FindOverride(stage.ordinal);
            ov != nullptr && ov->memory_budget_bytes.has_value()) {
          LOG(INFO) << "L1a memory_budget_bytes override skipped on "
                       "multi-stage wave (stage="
                    << stage.ordinal << ", wave_size=" << stages.size() << ")";
        }
      }
    }
  }
}

void PipelineContext::ReturnUnusedGrant(size_t minimum) noexcept {
  const size_t floor = grant.GrantedBytes() >= (size_t{8} << 20)
                           ? size_t{2} << 20
                           : size_t{64} << 10;
  (void)grant.ReleaseUnusedGrantForReclaim(
      std::max({floor, wave_floor_, minimum}));
}

Status PipelineContext::Reclaim(PipelineSink& sink,
                                std::optional<size_t> worker,
                                ReclaimCause cause) {
  const size_t minimum = sink.MinWorkerBudgetBytes();
  if (cause == ReclaimCause::kFailedPull && grant.AllowAutoGrow() &&
      !grant.Unlimited() && !grant.SpillRequested() &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0) {
    // MB-3: grow an underestimated grant from idle pool headroom before
    // spilling on a failed pull.
    const size_t cur = grant.GrantedBytes();
    const size_t grow =
        std::max(minimum, std::min<size_t>(cur, size_t{64} << 20));
    // Only skip spilling when the full target grow succeeds; partial grows or
    // non-grant failures fall through to spill so the retry cannot fail 53200.
    if (grow > 0 && grant.TryGrow(grow)) {
      return Status::kSuccess;
    }
  }
  if (cause == ReclaimCause::kPressure) {
    // Releasing unused credit need not invalidate any resident state.
    // Always recheck after the release, even if a peer claimed all bytes.
    ReturnUnusedGrant(minimum);
    if (!grant.SpillRequested()) return Status::kSuccess;
  }
  RETURN_IF_FAIL(worker ? sink.OnSpillRequested(this, *worker)
                        : sink.OnSpillRequested(this));
  ReturnUnusedGrant(minimum);
  return Status::kSuccess;
}

namespace {
StatusOr<std::vector<OpVec>> BuildWorkerOpChains(PipelineContext* ctx,
                                                 const OpVec& ops, size_t dop) {
  std::vector<OpVec> worker_ops(dop);
  for (const auto& op : ops) {
    bool opened_shared = false;
    for (size_t w = 0; w < dop; ++w) {
      if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
          cloned != nullptr) {
        cloned->SetRuntimeFactCounter(op->RuntimeFactCounterPtr());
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

size_t ComputeStageDop(PipelineContext* ctx, const PipelineStageState& stage) {
  const bool output = !stage.sink;
  const size_t limit = ctx->StageDopLimit(stage);
  if (limit <= 1 || !stage.source ||
      (output ? !stage.source->SupportsParallelRoot() ||
                    !stage.source->SupportsParallelPull()
              : !stage.sink->SupportsParallelConsume()))
    return 1;
  for (const auto& op : stage.operators)
    if (!op || !op->IsParallelSafe() || (output && op->MaxInputDemand()))
      return 1;
  const bool can_grow =
      !ctx->grant.Unlimited() && ctx->grant.AllowAutoGrow() &&
      !ctx->grant.SpillRequested() && !ctx->HasWaveMemoryOverride() &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0;
  size_t granted = ctx->grant.GrantedBytes();
  if (granted > 0 && !can_grow && ctx->grant.UsedBytes() >= granted) {
    return 1;
  }
  // The stage row cap needs no memory: check it before growing the grant
  // (which may evict kColumnar caches) so a small stage that clamps to one
  // worker never grows, and larger ones only grow for workers they can use.
  // Explicit requested_dop callers keep the legacy 1024/2048 floor so
  // small-table unit tests remain parallel when requested. MaxParallelWorkers
  // stays after growth because grace-probe and leaf sources size it from
  // post-growth headroom.
  auto rows = stage.source->EstimatedRowCount();
  if (!rows && !output) rows = stage.source->TryExactUnfilteredRowCount(ctx);
  const size_t rows_per_worker =
      ctx->auto_dop_sizing
          ? AutoStageRowsPerWorker(stage.source.get(), stage.operators,
                                   stage.sink.get())
          : (output ? size_t{2048} : size_t{1024});
  size_t row_cap = limit;
  if (rows && *rows > 0) {
    if (output && *rows < 2 * rows_per_worker) return 1;
    const uint64_t row_workers =
        *rows / rows_per_worker + (*rows % rows_per_worker != 0);
    if (row_workers <= 1) return 1;
    row_cap = static_cast<size_t>(std::min<uint64_t>(row_cap, row_workers));
  }
  const size_t min_dop_bytes = std::max<size_t>(
      size_t{64} << 10, output ? 0 : stage.sink->MinWorkerBudgetBytes());
  const bool half_for_buffer = stage.source->RequiresBufferMemoryGrant();
  size_t budget = ctx->DopBudgetBytes();
  granted = ctx->grant.GrantedBytes();
  if (granted > 0) {
    size_t used = ctx->grant.UsedBytes();
    size_t headroom = granted > used ? (granted - used) : 0;
    const size_t max_sz = std::numeric_limits<size_t>::max();
    if (can_grow) {
      const size_t wave_stages = ctx->WaveStageCount();
      const size_t mult = std::max<size_t>(
          {size_t{1}, ctx->grant.GrowingConsumerCount(), wave_stages});
      const size_t fixed = ctx->grant.FixedResidentBytes();
      const size_t base_used =
          wave_stages > 0 ? std::max(fixed, ctx->WaveStartUsedBytes()) : fixed;
      // Ask for the full row-capped DOP first, then step down: a grant that
      // cannot grow for every worker may still grow for fewer of them.
      for (size_t target_dop = row_cap; target_dop > 1; target_dop /= 2) {
        if (target_dop > max_sz / min_dop_bytes) continue;
        size_t target_budget = target_dop * min_dop_bytes;
        if (half_for_buffer) {
          if (target_budget > max_sz / 2) continue;
          target_budget *= 2;
        }
        if (std::min(budget, headroom) >= target_budget) break;
        if (used > max_sz - target_budget || target_budget > max_sz / mult ||
            base_used > max_sz - (target_budget * mult)) {
          continue;
        }
        const size_t needed_granted =
            std::max(used + target_budget, base_used + (target_budget * mult));
        if (needed_granted <= granted) break;
        if (ctx->grant.TryGrow(needed_granted - granted)) {
          granted = ctx->grant.GrantedBytes();
          used = ctx->grant.UsedBytes();
          headroom = granted > used ? (granted - used) : 0;
          budget = ctx->DopBudgetBytes();
          break;
        }
      }
    }
    // ComputeEffectiveDop interprets zero as unlimited.
    if (headroom == 0) return 1;
    budget = std::min(budget, headroom);
  }
  if (half_for_buffer) budget /= 2;
  if (!budget && !ctx->grant.Unlimited()) return 1;
  size_t dop =
      QueryMemoryGrant::ComputeEffectiveDop(row_cap, budget, min_dop_bytes);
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
  // A zero estimate only caps sinks fed by single-worker sources.
  if (rows && *rows == 0 && !output && !(max_w && *max_w > 1)) return 1;
  return dop;
}

bool OperatorsAllowRuntimeFilterPushdown(const OpVec& ops) noexcept {
  return std::ranges::none_of(ops, [](const auto& op) {
    return op != nullptr && op->BlocksRuntimeFilterPushdown();
  });
}

PipelineSource* RuntimeFilterTarget(std::span<const PipelineStageState> stages,
                                    const SrcPtr& root_source,
                                    const OpVec& root_ops) noexcept {
  if (root_source != nullptr) {
    return (stages.size() <= 1 && OperatorsAllowRuntimeFilterPushdown(root_ops))
               ? root_source.get()
               : nullptr;
  }
  if (stages.size() != 1) {
    return nullptr;
  }
  const PipelineStageState& only = stages.front();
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
  if (!bound_ && on_demand_ && ctx && ctx->publish_stage && upstream_stage_id_)
    RETURN_IF_FAIL(ctx->publish_stage(*upstream_stage_id_));
  RETURN_IF_FAIL(RequireBound("opened"));
  return bound_->Open(ctx);
}

Status DeferredPipelineSource::Reset(PipelineContext* ctx) {
  RETURN_IF_FAIL(RequireBound("reset"));
  RETURN_IF_FAIL(bound_->Reset(ctx));
  NoteObservedReset();
  return Status::kSuccess;
}

StatusOr<bool> DeferredPipelineSource::NextTile(PipelineContext* ctx,
                                                TileArena& arena, TileView* out,
                                                size_t max_rows) {
  RETURN_IF_FAIL(RequireBound("read"));
  return bound_->NextTile(ctx, arena, out, max_rows);
}

Status DeferredPipelineSource::OpenParallel(PipelineContext* ctx,
                                            size_t worker_count) {
  RETURN_IF_FAIL(RequireBound("opened"));
  return bound_->OpenParallel(ctx, worker_count);
}

StatusOr<bool> DeferredPipelineSource::NextTileParallel(PipelineContext* ctx,
                                                        size_t worker_id,
                                                        TileArena& arena,
                                                        TileView* out,
                                                        size_t max_rows) {
  RETURN_IF_FAIL(RequireBound("read"));
  return bound_->NextTileParallel(ctx, worker_id, arena, out, max_rows);
}

StatusOr<bool> DeferredPipelineSource::PullTile(PipelineContext* ctx,
                                                std::optional<size_t> worker,
                                                TileArena& arena, TileView* out,
                                                size_t limit,
                                                PipelineWeights* weights) {
  RETURN_IF_FAIL(RequireBound("read"));
  return bound_->PullTile(ctx, worker, arena, out, limit, weights);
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

StreamingExecutorSource::StreamingExecutorSource(
    Executor exec, std::string label, ResetFactory reset_factory,
    std::optional<uint64_t> estimated_rows)
    : exec_(std::move(exec)),
      label_(std::move(label)),
      reset_factory_(std::move(reset_factory)),
      estimated_rows_(estimated_rows) {}

StreamingExecutorSource::~StreamingExecutorSource() = default;

StatusOr<bool> StreamingExecutorSource::NextTile(PipelineContext* /*ctx*/,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  if (!scratch_) {
    scratch_ = std::make_unique<ExecutorChunkScratch>();
  }
  return PullExecutorIntoTile(exec_, nullptr, arena, out, max_rows,
                              "StreamingExecutorSource has null executor",
                              scratch_.get());
}

void StreamingExecutorSource::DumpExplain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, true);
}

void StreamingExecutorSource::Explain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, false);
}

LegacySource::LegacySource(Executor exec, std::string label)
    : exec_(std::move(exec)), label_(std::move(label)) {}

LegacySource::~LegacySource() = default;

StatusOr<bool> LegacySource::NextTile(PipelineContext* ctx, TileArena& arena,
                                      TileView* out, size_t max_rows) {
  if (!scratch_) {
    scratch_ = std::make_unique<ExecutorChunkScratch>();
  }
  return PullExecutorIntoTile(exec_, ctx, arena, out, max_rows,
                              "LegacySource has null executor", scratch_.get());
}

void LegacySource::DumpExplain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, true);
}

void LegacySource::Explain(std::ostream& out, int indent) const {
  RenderExecutorExplain(exec_, label_, out, indent, false);
}

PipelineRunner::PipelineRunner(
    TransactionContext* txn, PipelineGraph graph,
    std::optional<QueryMemoryGrant> pre_acquired_grant)
    : txn_(txn),
      owned_graph_(std::make_unique<PipelineGraph>(std::move(graph))),
      graph_(*owned_graph_),
      pre_acquired_grant_(std::move(pre_acquired_grant)) {
  // A single-use root transfers ownership into its activation. Verify before
  // taking its bindings, retaining the stage layout for the scheduler.
  verification_ = graph_.Verify();
  auto& root = owned_graph_;
  runtime_facts_ = std::move(root->runtime_facts);
  shared_cte_states_ = std::move(root->shared_cte_states);
  stages_.reserve(root->stages.size());
  for (auto& stage : root->stages) {
    const size_t ordinal = stages_.size();
    stages_.push_back({&stage, false, std::move(stage.source),
                       std::move(stage.operators), std::move(stage.sink),
                       std::move(stage.output_binding), ordinal});
  }
}

PipelineRunner::PipelineRunner(TransactionContext* txn,
                               std::shared_ptr<const PipelineGraph> body,
                               std::shared_ptr<const PipelineFrame> frame)
    : txn_(txn),
      target_(std::move(body)),
      graph_(*target_),
      frame_(std::move(frame)) {
  // Bind cursors on entry, like a single-use root. EXPLAIN can inspect
  // the selected access method even before the executor pulls a batch.
  verification_ = txn_ && frame_ ? graph_.Activate(*txn_, frame_, stages_,
                                                   shared_cte_states_)
                                 : Status::kInvalidArgument;
}

void PipelineRunner::EnsureStageDescriptions() const {
  if (stage_descriptions_built_) {
    return;
  }
  const size_t n = stages_.size();
  if (stage_descriptions_.size() < n) {
    stage_descriptions_.resize(n);
  }
  pipeline_summary_cache_.clear();
  for (size_t i = 0; i < n; ++i) {
    if (stage_descriptions_[i].empty()) {
      stage_descriptions_[i] = FormatStageDescription(stages_[i]);
    }
    if (i > 0) {
      pipeline_summary_cache_.append(" | ");
    }
    pipeline_summary_cache_.append(stage_descriptions_[i]);
  }
  stage_descriptions_built_ = true;
}

PipelineRunner::~PipelineRunner() {
  ReleaseExecutionState();
  ctx_.reset();
}

void PipelineRunner::ReleaseGrantIfExhausted() noexcept {
  if (root_exhausted_ && root_prefetch_idx_ >= root_outputs_.size() &&
      !grant_released_) {
    ReleaseExecutionState(/*release_grant=*/true, /*release_root_arena=*/true);
  }
}

void PipelineRunner::ReleaseExecutionState(bool release_grant,
                                           bool release_root_arena) noexcept {
  root_eval_ctx_.reset();
  root_code_ = nullptr;
  local_root_code_.reset();
  root_jit_batches_before_ = 0;
  root_nested_jit_batches_ = 0;
  root_jit_stage_counted_ = false;
  root_source_.reset();
  root_ops_.clear();
  fused_root_filter_.reset();
  root_worker_ops_.clear();
  root_outputs_.clear();
  root_batch_scratch_.Reset();
  scratch_tile_.Reset();
  if (release_root_arena) {
    root_arena_.ReleaseAll();
  }
  for (auto& stage : stages_) {
    stage.operators.clear();
    stage.source.reset();
    stage.sink.reset();
    stage.output_binding.reset();
  }
  shared_cte_states_.clear();
  if (ctx_ && !grant_released_) {
    ctx_->shared_cte_states.clear();
    if (!release_grant) return;
    ctx_->grant.ReleaseGrant();
    grant_released_ = true;
  }
}

class PipelineEvaluationContext final : public EvaluationContext {
 public:
  // Indexed by bound call site, with the lifetime of one parallel stage.
  // Each worker still uses its local cache after its first lookup.
  struct SharedScalar {
    std::once_flag once;
    std::optional<SubqueryResult> result;
  };
  struct SharedScalarPool {
    std::unique_ptr<SharedScalar[]> slots;
    std::mutex mu;
    QueryMemoryGrant::LocalBatchCache charge;
    size_t charged_bytes{0};

    [[nodiscard]] bool Reserve(size_t bytes) noexcept {
      if (bytes == 0) return true;
      std::scoped_lock lock(mu);
      if (!charge.Reserve(bytes)) return false;
      charged_bytes += bytes;
      return true;
    }
    void Release(size_t bytes) noexcept {
      if (bytes == 0) return;
      std::scoped_lock lock(mu);
      const size_t drop = std::min(charged_bytes, bytes);
      charged_bytes -= drop;
      charge.Release(drop);
    }
  };

  explicit PipelineEvaluationContext(
      PipelineContext* ctx, SharedScalarPool* shared = nullptr) noexcept
      : ctx_(ctx),
        shared_(shared),
        cache_charge_(ctx != nullptr ? &ctx->grant : nullptr, 0) {}
  ~PipelineEvaluationContext() override {
    ClearCache();
    FlushHits();
  }

  void ClearCache() noexcept {
    // Erase string_view keys before destroying the owning list nodes.
    subquery_cache_.clear();
    subquery_lru_.clear();
    cached_bytes_ = 0;
    cache_charge_.ReleaseAll();
  }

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
    auto cache_key = CacheKey(statement, outer_row, outer_schema);
    if (cache_key) {
      if (const auto it = subquery_cache_.find(*cache_key);
          it != subquery_cache_.end() && it->second->value.result) {
        RecordHit();
        SubqueryResult hit = *it->second->value.result;
        if (ctx_->grant.SpillRequested()) {
          ClearCache();
        } else {
          subquery_lru_.splice(subquery_lru_.begin(), subquery_lru_,
                               it->second);
        }
        return hit;
      }
    }
    if (ctx_->grant.SpillRequested() && !subquery_cache_.empty()) {
      ClearCache();
    }
    ASSIGN_OR_RETURN(SubqueryResult, out,
                     EvaluateCall(statement, outer_ptr, cache_key.has_value()));
    if (cache_key) {
      TryCacheResult(std::move(*cache_key), out);
    }
    return out;
  }

  std::optional<Value> ProbeCachedIn(const SelectStatement& stmt,
                                     const Row& row, const Schema& schema,
                                     const Value& probe) override {
    if (subquery_cache_.empty() || InExpression::FastInDisabled() ||
        (!probe.IsNull() &&
         (probe.type != ValueType::kInt64 || probe.IsUnsigned())))
      return {};
    if (ctx_->grant.SpillRequested()) {
      ClearCache();
      return {};
    }
    auto key = CacheKey(stmt, &row, &schema);
    if (!key) return {};
    auto it = subquery_cache_.find(*key);
    if (it == subquery_cache_.end()) return {};
    subquery_lru_.splice(subquery_lru_.begin(), subquery_lru_, it->second);
    auto& entry = it->second->value;
    if (!entry.attempted && entry.result)
      entry.BuildIndex(*entry.result, ctx_->grant);
    if (!entry.index) return {};
    auto result = entry.index->Probe(probe);
    if (result) RecordHit();
    return result;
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
  SharedScalarPool* shared_;
  StatusOr<SubqueryResult> EvaluateCall(
      const SelectStatement& statement,
      const relational_detail::Scope* outer_ptr, bool cacheable) {
    const auto& fn = ctx_->subquery_executor;
    const auto* site = shared_ && shared_->slots && cacheable
                           ? fn.calls->Find(statement)
                           : nullptr;
    if (!site || !site->binding->captures.empty())
      return ExecuteCall(statement, outer_ptr);

    auto& slot = shared_->slots[site - fn.calls->entries.data()];
    std::optional<StatusOr<SubqueryResult>> first;
    std::call_once(slot.once, [&] {
      first.emplace(ExecuteCall(statement, outer_ptr));
      if (!first->HasValue()) return;
      const auto& result = first->Value();
      if (result.column_count != 1 || result.values.size() != 1) return;
      const Value& val = result.values.front();
      const auto type = val.type;
      if (type != ValueType::kNull && type != ValueType::kInt64 &&
          type != ValueType::kDouble && type != ValueType::kDate &&
          type != ValueType::kTime && type != ValueType::kTimestamp &&
          type != ValueType::kDatetime && type != ValueType::kInterval &&
          type != ValueType::kNumeric && type != ValueType::kVarChar &&
          type != ValueType::kBytes) {
        return;
      }
      size_t val_extra = 0;
      if (type == ValueType::kVarChar || type == ValueType::kBytes) {
        val_extra = val.value.varchar_value.size();
      } else {
        const size_t est = EstimateValueBytes(val);
        val_extra = est > sizeof(Value) ? est - sizeof(Value) : 0;
      }
      const size_t extra_bytes =
          SaturatingAdd(val_extra, result.element_type_hint.size());
      if (extra_bytes > kMaxSharedScalarBytes || ctx_->grant.SpillRequested() ||
          !shared_->Reserve(extra_bytes)) {
        return;
      }
      try {
        slot.result = result;
      } catch (const std::bad_alloc&) {
        shared_->Release(extra_bytes);
      }
    });
    if (first) return std::move(*first);
    if (!slot.result) return ExecuteCall(statement, outer_ptr);
    RecordHit();
    return *slot.result;
  }

  StatusOr<SubqueryResult> ExecuteCall(
      const SelectStatement& statement,
      const relational_detail::Scope* outer_ptr) {
    SubqueryResult out;
    const auto& fn = ctx_->subquery_executor;
    const PipelineCall* call = fn.Lookup(statement);
    const PipelineCall::ResultShape shape =
        call ? call->result_shape : PipelineCall::ResultShape::kAll;
    const bool as_struct = statement.AsStruct();
    QueryMemoryGrant::LocalBatchCache out_charge(&ctx_->grant, 0);
    constexpr size_t kValuePad = sizeof(Value) > 32 ? sizeof(Value) - 32 : 0;
    auto charge_bytes = [&](size_t bytes) -> Status {
      while (!out_charge.Reserve(bytes)) {
        if (!subquery_lru_.empty()) {
          EvictOne();
          continue;
        }
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "subquery result exceeded query memory grant");
      }
      return Status::kSuccess;
    };
    auto describe = [&](const Schema& schema) -> Status {
      out.column_count = schema.ColumnCount();
      if (!as_struct && schema.ColumnCount() == 1) {
        const ValueType t = schema.GetColumn(0).Type();
        if (t == ValueType::kInt64) {
          out.element_type_hint = "INT64";
        } else if (t == ValueType::kDouble) {
          out.element_type_hint = "FLOAT64";
        } else if (t == ValueType::kVarChar) {
          out.element_type_hint = "STRING";
        } else if (t == ValueType::kDate) {
          out.element_type_hint = "DATE";
        } else if (t == ValueType::kTimestamp || t == ValueType::kDatetime ||
                   t == ValueType::kTime || t == ValueType::kInterval) {
          out.element_type_hint = std::string(ElementSqlTypeName(t));
        }
        RETURN_IF_FAIL(charge_bytes(out.element_type_hint.size()));
      }
      return Status::kSuccess;
    };
    bool stop = false;
    auto append = [&](const Schema& schema, size_t width, auto cell) -> Status {
      if (shape == PipelineCall::ResultShape::kSingle && !out.values.empty()) {
        stop = true;
        return StatusError(StatusCode::kInvalidArgument,
                           "Scalar subquery produced more than one row");
      }
      Value built;
      if (width > 0) {
        Value first = cell(0);
        if (width == 1 && (!as_struct || first.IsStruct())) {
          built = std::move(first);
        } else {
          std::vector<std::pair<std::string, Value>> fields;
          fields.reserve(width);
          for (size_t c = 0; c < width; ++c) {
            fields.emplace_back(
                c < schema.ColumnCount() ? schema.GetColumn(c).Name().name : "",
                c == 0 ? std::move(first) : cell(c));
          }
          built = Value::Struct(std::move(fields));
        }
      }
      RETURN_IF_FAIL(
          charge_bytes(SaturatingAdd(EstimateValueBytes(built), kValuePad)));
      out.values.push_back(std::move(built));
      if (shape == PipelineCall::ResultShape::kExists) stop = true;
      return Status::kSuccess;
    };
    if (fn.execute || fn.resolve) {
      ASSIGN_OR_RETURN(relational_detail::Relation, rel,
                       fn(*ctx_->txn, statement, outer_ptr));
      RETURN_IF_FAIL(describe(rel.schema));
      const size_t max_rows = shape == PipelineCall::ResultShape::kExists ? 1
                              : shape == PipelineCall::ResultShape::kSingle
                                  ? 2
                                  : std::numeric_limits<size_t>::max();
      Status append_status = Status::kSuccess;
      RETURN_IF_FAIL(rel.ForEachRowBounded(max_rows, [&](const Row& r) -> bool {
        append_status =
            append(rel.schema, r.Count(), [&](size_t c) { return r[c]; });
        return append_status.ok() && !stop;
      }));
      RETURN_IF_FAIL(append_status);
    } else {
      const auto* entry = fn.calls ? fn.calls->Find(statement) : nullptr;
      if (!entry)
        return StatusError(StatusCode::kInvalidArgument,
                           "unbound Pipeline IR call");
      RETURN_IF_FAIL(VisitCallBatches(
          *entry, *ctx_->txn, fn.frame, outer_ptr, {},
          [&](const TileView& batch) -> Status {
            for (uint32_t i = 0; i < batch.Size(); ++i) {
              RETURN_IF_FAIL(
                  append(entry->target->output_schema, batch.ColumnCount(),
                         [&](size_t c) { return batch.ValueAt(c, i); }));
              if (stop) return Status::kSuccess;
            }
            return Status::kSuccess;
          },
          &stop));
      RETURN_IF_FAIL(describe(entry->target->output_schema));
    }
    return out;
  }

  static constexpr size_t kMaxSubqueryCacheEntries = 4096;
  static constexpr size_t kMaxSubqueryCacheValues = 16384;
  static constexpr size_t kMaxSubqueryCacheBytes = size_t{16} << 20;
  static constexpr size_t kMaxSharedScalarBytes = size_t{64} << 10;

  struct CachedResult {
    std::optional<SubqueryResult> result;
    std::shared_ptr<const CompiledInConstantSet> index;
    size_t charged_bytes{0};
    bool attempted{false};

    void BuildIndex(const SubqueryResult& source, QueryMemoryGrant& grant) {
      attempted = true;
      if (source.column_count == 1 && !InExpression::FastInDisabled())
        index = CompiledInConstantSet::CompileIntegers(source.values, &grant);
    }
  };
  struct CacheEntry {
    std::string key;
    CachedResult value;
  };
  using CacheList = std::list<CacheEntry>;

  QueryMemoryGrant::LocalBatchCache cache_charge_;
  size_t cached_bytes_{0};
  // Declared before subquery_cache_ so string_view keys are destroyed first.
  CacheList subquery_lru_;
  std::unordered_map<std::string_view, CacheList::iterator> subquery_cache_;

  [[nodiscard]] size_t MaxSubqueryCacheBytes() const noexcept {
    if (ctx_ == nullptr || ctx_->grant.Unlimited()) {
      return kMaxSubqueryCacheBytes;
    }
    const size_t granted = ctx_->grant.GrantedBytes();
    const size_t floor = std::min<size_t>(granted, size_t{64} << 10);
    return std::min(kMaxSubqueryCacheBytes, std::max(granted / 4, floor));
  }

  static size_t SaturatingAdd(size_t a, size_t b) noexcept {
    return b > SIZE_MAX - a ? SIZE_MAX : a + b;
  }

  static size_t EstimateBaseBytes(size_t key_size) noexcept {
    return SaturatingAdd(sizeof(CacheEntry) + 64, key_size);
  }

  static size_t EstimateResultBytes(size_t base_bytes,
                                    const SubqueryResult& out,
                                    size_t cap) noexcept {
    constexpr size_t kValuePad = sizeof(Value) > 32 ? sizeof(Value) - 32 : 0;
    size_t bytes = SaturatingAdd(base_bytes, out.element_type_hint.size());
    for (const Value& v : out.values) {
      if (bytes > cap) return bytes;
      bytes =
          SaturatingAdd(bytes, SaturatingAdd(EstimateValueBytes(v), kValuePad));
    }
    return bytes;
  }

  void EvictOne() noexcept {
    if (subquery_lru_.empty()) return;
    CacheEntry& victim = subquery_lru_.back();
    const size_t freed = victim.value.charged_bytes;
    subquery_cache_.erase(victim.key);
    subquery_lru_.pop_back();
    cached_bytes_ -= std::min(cached_bytes_, freed);
    if (freed > 0) cache_charge_.Release(freed);
  }

  [[nodiscard]] bool ReserveCacheBytes(size_t bytes, size_t cap) noexcept {
    if (bytes > cap) return false;
    while (!subquery_lru_.empty() &&
           (subquery_cache_.size() >= kMaxSubqueryCacheEntries ||
            cached_bytes_ > cap - bytes)) {
      EvictOne();
    }
    while (!cache_charge_.Reserve(bytes)) {
      if (ctx_->grant.SpillRequested()) {
        ClearCache();
        return false;
      }
      if (subquery_lru_.empty()) return false;
      EvictOne();
    }
    return true;
  }

  void TryCacheResult(std::string key, const SubqueryResult& out) noexcept {
    if (ctx_->grant.SpillRequested()) {
      ClearCache();
      return;
    }
    if (subquery_cache_.contains(key)) return;
    const size_t cap = MaxSubqueryCacheBytes();
    if (cap == 0) return;
    const size_t base_bytes = EstimateBaseBytes(key.size());
    const bool store_result = out.values.size() <= kMaxSubqueryCacheValues;
    const size_t bytes =
        store_result ? EstimateResultBytes(base_bytes, out, cap) : base_bytes;
    if (!store_result &&
        (out.column_count != 1 || InExpression::FastInDisabled())) {
      return;
    }
    if (!ReserveCacheBytes(bytes, cap)) return;
    bool pushed = false;
    try {
      CachedResult entry;
      entry.charged_bytes = bytes;
      if (store_result) {
        entry.result = out;
      } else {
        // Large results can still provide a compact membership index (which
        // accounts for its own storage against ctx_->grant). Other consumers
        // must execute normally, never see an empty list.
        entry.BuildIndex(out, ctx_->grant);
        if (!entry.index) {
          cache_charge_.Release(bytes);
          return;
        }
      }
      subquery_lru_.push_front(CacheEntry{std::move(key), std::move(entry)});
      pushed = true;
      auto it = subquery_lru_.begin();
      subquery_cache_.emplace(it->key, it);
      cached_bytes_ += bytes;
    } catch (const std::bad_alloc&) {
      if (pushed) subquery_lru_.pop_front();
      cache_charge_.Release(bytes);
    }
  }

  void RecordHit() {
    if (++local_cache_hits_ >= 64) FlushHits();
  }

  std::optional<std::string> CacheKey(const SelectStatement& statement,
                                      const Row* outer_row,
                                      const Schema* outer_schema) const {
    const auto* call = ctx_->subquery_executor.Lookup(statement);
    if (!call || !call->cacheable || !call->error.ok()) return {};
    std::string key;
    Encoder enc(key);
    enc << static_cast<uint64_t>(call->root)
        << static_cast<uint8_t>(call->result_shape);
    if (call->capture_base > 0) {
      const auto& frame = ctx_->subquery_executor.frame;
      if (!frame || frame->captures.size() != call->capture_base) return {};
      for (const Value& ancestor : frame->captures) {
        enc << ancestor;
      }
    }
    for (size_t i = 0; i < call->captures.size(); ++i) {
      if (!outer_row || !outer_schema) return {};
      auto off = call->PhysicalSlot(i, *outer_schema);
      if (!off || *off >= outer_row->Count()) return {};
      enc << (*outer_row)[*off];
    }
    return key;
  }
};

namespace {
Status RunScopedParallelBranches(PipelineContext* ctx, size_t count,
                                 const char* err_msg,
                                 const std::function<Status(size_t)>& fn) {
  RETURN_IF_FAIL(ctx->CheckCancelled());
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(count, Status::kSuccess);
  std::atomic<bool> failed{false};
  const Status par_st = RunParallelTasks(count, [&](size_t bi) {
    if (failed.load(std::memory_order_acquire)) return;
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    ScopedStatementAsyncTierSubmits submits_guard(&ctx->async_tier_submits);
    jit_detail::ScopedThreadJitCompileSink jit_guard(&ctx->jit_compile_ns,
                                                     &ctx->jit_compiles);
    OocQueryScope ooc_scope(&ctx->ooc_metrics, &ctx->grant);
    std::optional<PipelineEvaluationContext> eval;
    if (ctx->subquery_executor) eval.emplace(ctx);
    ScopedThreadEvaluationContext eval_guard(eval ? &*eval : nullptr);
    Status st = RunExceptionSafe(
        [&]() -> Status {
          RETURN_IF_FAIL(ctx->CheckCancelled());
          return fn(bi);
        },
        err_msg);
    if (!st.ok()) {
      failed.store(true, std::memory_order_release);
      statuses[bi] = std::move(st);
    }
  });
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  RETURN_IF_FAIL(par_st);
  return ctx->CheckCancelled();
}

// F5: Fuses a leading QUALIFY/FilterOp and/or ProjectOp column pruning into a
// uniquely-owned `TupleCollectionSource` (typically produced by
// `OocWindowSink::TryFinalizeTupleWindow` or `OocSortSink`), so rejected rows
// skip wide tuple/window gathers and dead columns stay zero-cost placeholders.
void TryFuseTupleSourceOperators(
    PipelineSource* raw_source, OpVec& active_ops,
    std::shared_ptr<PipelineOperator>* absorbed_filter, bool* ops_rewritten) {
  *ops_rewritten = false;
  if (raw_source == nullptr || active_ops.empty()) return;
  PipelineSource* observed_src = raw_source;
  PipelineSource* target_src = raw_source;
  if (auto* def = dynamic_cast<DeferredPipelineSource*>(raw_source);
      def != nullptr && def->Bound() != nullptr) {
    target_src = def->Bound().get();
  }
  auto* tcs = dynamic_cast<TupleCollectionSource*>(target_src);
  if (tcs == nullptr) return;
  if (auto* flt = dynamic_cast<FilterOp*>(active_ops[0].get());
      flt != nullptr &&
      tcs->TryAttachFusedQualifyFilter(
          std::static_pointer_cast<FilterOp>(active_ops[0]), observed_src)) {
    if (absorbed_filter != nullptr) {
      *absorbed_filter = active_ops[0];
    }
    active_ops.erase(active_ops.begin());
    *ops_rewritten = true;
  }
  if (!active_ops.empty()) {
    if (auto* proj = dynamic_cast<ProjectOp*>(active_ops[0].get());
        proj != nullptr) {
      std::vector<size_t> live_cols;
      if (proj->CollectReferencedInputColumns(&live_cols) &&
          live_cols.size() < tcs->TotalColumnCount()) {
        tcs->SetLiveOutputColumns(std::move(live_cols));
      }
    }
  }
}

// Work links live inside a stable frame or logical slot. Enqueue and
// retirement never allocate and never transfer a running slot.
struct StageWork {
  size_t stage{}, lane{};
  StageWork* next{};
};

struct StageTask {
  StageWork work;
  std::unique_ptr<PipelineEvaluationContext> eval;
  TileArena arena{nullptr};
  TileView batch;
  TileView scratch;
  TileRefillBuffer refill;
  TileArena refill_out_arena{nullptr};
  TileView refill_out_tile;
  Status status{Status::kSuccess};
  bool retry_pull{false};
  bool grow_retried{false};
  size_t parallel_pull_retries{0};
  uint64_t handled_spill_epoch{0};
  bool source_eof{}, early_stop{};
};

struct StageFrame {
  static constexpr size_t kMorselTileQuantum = 64;
  static constexpr size_t kCancelCheckStride = 4;

  std::chrono::steady_clock::time_point started;
  PipelineContext* ctx{};
  PipelineStageState* stage{};
  std::optional<JitBatchKernel> local;
  std::optional<JitBatchKernel> refill_prefix_code;
  std::optional<JitBatchKernel> refill_suffix_code;
  const JitBatchKernel* code{};
  OpVec active_ops;
  std::vector<OpVec> chains;
  std::vector<StageTask> tasks;
  std::mutex source_mu;
  std::atomic<bool> stop{};
  std::atomic<bool> failed{};
  ParallelReclaimSignal reclaim_signal;
  using SharedScalar = PipelineEvaluationContext::SharedScalar;
  using SharedScalarPool = PipelineEvaluationContext::SharedScalarPool;
  std::unique_ptr<SharedScalarPool> shared;
  size_t dop{1};
  size_t stage_tile_rows{kDefaultVectorSize};
  size_t refill_split_op{0};
  uint32_t refill_threshold{TileRefillBuffer::kDefaultRefillThreshold};
  bool refill_enabled{false};
  bool parallel_pull{}, weighted{}, drained{};
  bool track_jit_batches{false};
  uint64_t jit_batches_before{0};
  // The queue mutex protects pending, remaining and all work links.
  StageWork open;
  size_t pending{}, remaining{};
  std::vector<size_t> readers;
  Status status{Status::kSuccess};

  ~StageFrame() {
    if (dop == 1 && stage != nullptr) {
      for (const auto& op : stage->operators) {
        if (op) op->ReleaseScratch();
      }
    }
  }

  Status Open(const JitBatchKernel* compiled, bool unique_source = false) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (!stage->source || !stage->sink)
      return StatusError(StatusCode::kRuntimeError,
                         "blocking pipeline stage missing source or sink");
    active_ops = stage->operators;
    bool ops_rewritten = false;
    if (unique_source) {
      TryFuseTupleSourceOperators(stage->source.get(), active_ops, nullptr,
                                  &ops_rewritten);
    }
    size_t fused_reduce_spans = 0;
    const bool is_fanout =
        dynamic_cast<const FanoutPipelineSink*>(stage->sink.get()) != nullptr;
    code = (compiled && !ops_rewritten && !is_fanout)
               ? compiled
               : &local.emplace(LowerBatch(
                     active_ops, true, !stage->sink->SupportsSelectionInput(),
                     false, stage->sink.get(), &fused_reduce_spans));
    const bool has_filter_op =
        std::ranges::any_of(stage->operators, [](const OpPtr& op) {
          return dynamic_cast<const FilterOp*>(op.get()) != nullptr;
        });
    if (const auto* agg_sink =
            dynamic_cast<const OocGroupAggSink*>(stage->sink.get());
        agg_sink != nullptr &&
        (fused_reduce_spans > 0 || (compiled != nullptr && has_filter_op) ||
         (stage->operators.empty() &&
          dynamic_cast<const ParallelTableScanSource*>(stage->source.get()) !=
              nullptr &&
          static_cast<const ParallelTableScanSource*>(stage->source.get())
              ->HasRowFilter()))) {
      ++ctx->fused_reduce_stages;
    }
    if (stage->operators.empty()) {
      if (auto rows = stage->source->TryExactUnfilteredRowCount(ctx)) {
        ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, exact,
                         stage->sink->TryConsumeExactRowCount(ctx, *rows));
        if (exact) {
          RETURN_IF_FAIL(Publish(std::move(exact), stage->layout->completion));
          stage->source->RecordObservedExact(*rows);
          return Status::kSuccess;
        }
      }
      uint64_t summary_rows = 0;
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, summary_exact,
                       stage->sink->TryConsumeExactSourceSummary(
                           ctx, *stage->source, &summary_rows));
      if (summary_exact) {
        RETURN_IF_FAIL(
            Publish(std::move(summary_exact), stage->layout->completion));
        stage->source->RecordObservedExact(summary_rows);
        return Status::kSuccess;
      }
    }
    if (ctx->plan_version != nullptr) {
      if (const L1aStageOverride* ov =
              ctx->plan_version->FindOverride(stage->ordinal);
          ov != nullptr) {
        if (ov->partition_count.has_value()) {
          stage->sink->ApplyPartitionCountHint(*ov->partition_count);
        }
        if (ov->bypass_optional_rf) {
          stage->sink->SetBypassOptionalFilter(true);
        }
      }
    }
    dop = ComputeStageDop(ctx, *stage);
    RETURN_IF_FAIL(stage->sink->Init(ctx, dop));
    if (!is_fanout) {
      auto* agg = dynamic_cast<OocGroupAggSink*>(stage->sink.get());
      auto* probe =
          dynamic_cast<OocAdaptiveHashProbeSource*>(stage->source.get());
      if (agg != nullptr && probe != nullptr &&
          agg->CanConsumeStarProbeLeaf() &&
          StarProbeColumnMap(active_ops).has_value()) {
        probe->EnableSingleStepStarChain();
      }
    }
    parallel_pull = dop > 1 && stage->source->SupportsParallelPull();
    RETURN_IF_FAIL(parallel_pull ? stage->source->OpenParallel(ctx, dop)
                                 : stage->source->Open(ctx));
    stage->source->MarkObservedStarted();
    if (dop == 1) {
      for (const auto& op : active_ops) {
        RETURN_IF_FAIL(op->Open(ctx));
      }
    } else {
      ASSIGN_OR_RETURN(std::vector<OpVec>, opened,
                       BuildWorkerOpChains(ctx, active_ops, dop));
      chains = std::move(opened);
    }
    for (const auto& op : stage->operators) {
      op->MarkObservedStarted();
    }
    const bool requested =
        stage->sink && stage->sink->SupportsSelectionInput() &&
        stage->sink->AcceptsMultiplicity() &&
        std::ranges::all_of(stage->operators, [](const auto& op) {
          return op->PreservesMultiplicity();
        });

    if (requested) {
      ASSIGN_OR_RETURN(bool, ready_weights,
                       stage->source->PrepareMultiplicity(ctx));
      weighted = ready_weights;
    }

    // D3 (L20): Enable outer morsel loop + sparse-filter tile refill on
    // non-weighted, non-fanout blocking stages without row-count limits or
    // order-sensitive adjacent dedup.
    refill_enabled = false;
    refill_prefix_code.reset();
    refill_suffix_code.reset();
    if (!weighted && !is_fanout && stage->sink != nullptr) {
      const bool has_blocking_op =
          std::ranges::any_of(active_ops, [](const OpPtr& op) {
            return op == nullptr || op->MaxInputDemand().has_value() ||
                   dynamic_cast<const LimitOp*>(op.get()) != nullptr ||
                   dynamic_cast<const AdjacentDistinctOp*>(op.get()) != nullptr;
          });
      if (!has_blocking_op) {
        std::optional<size_t> last_filter;
        for (size_t i = 0; i < active_ops.size(); ++i) {
          if (dynamic_cast<const FilterOp*>(active_ops[i].get()) != nullptr) {
            last_filter = i;
          }
        }
        size_t split = 0;
        if (last_filter.has_value()) {
          auto* flt = static_cast<FilterOp*>(active_ops[*last_filter].get());
          split = *last_filter + 1;
          size_t next = split;
          while (next < active_ops.size() &&
                 active_ops[next]->IsPassThrough()) {
            ++next;
          }
          if (next < active_ops.size()) {
            if (auto* proj = dynamic_cast<ProjectOp*>(active_ops[next].get());
                proj != nullptr && proj->CanFuseFilter(*flt)) {
              split = next + 1;
            }
          }
        }
        const bool has_filter_prefix = last_filter.has_value();
        const bool has_sparse_source = [&]() {
          const PipelineSource* src = stage->source.get();
          if (const auto* ptss =
                  dynamic_cast<const ParallelTableScanSource*>(src);
              ptss != nullptr) {
            return ptss->HasRowFilter() || ptss->HasRuntimeFilterDependency();
          }
          return false;
        }();
        if (has_filter_prefix || has_sparse_source) {
          refill_enabled = true;
          refill_split_op = split;
          const bool dense_downstream = split < active_ops.size() ||
                                        !stage->sink->SupportsSelectionInput();
          refill_threshold = dense_downstream
                                 ? TileRefillBuffer::kDefaultRefillThreshold
                                 : TileRefillBuffer::kSparseSelectionThreshold;
          if (split > 0) {
            refill_prefix_code.emplace(
                LowerBatch(std::span<const OpPtr>(active_ops).first(split),
                           /*pull=*/false, /*dense=*/false));
          }
          if (split < active_ops.size()) {
            refill_suffix_code.emplace(LowerBatch(
                std::span<const OpPtr>(active_ops).subspan(split),
                /*pull=*/false, !stage->sink->SupportsSelectionInput(),
                /*reusable=*/false, stage->sink.get()));
          }
        }
      }
    }

    // L5a tile sizing stays strictly internal to `StageProgram` /
    // `EmitTiledLoopRegion`. Shrinking `stage_tile_rows` here back-propagates
    // into upstream `PullTile`, fracturing non-JIT operators, filtered streams,
    // and `HashJoin` probe/residual stages into micro-batches.
    stage_tile_rows = kDefaultVectorSize;

    tasks.resize(dop);
    for (auto& t : tasks) {
      t.arena = MakePipelineWireArena();
      if (refill_enabled) {
        t.refill_out_arena = MakePipelineWireArena();
      }
    }
    shared.reset();
    const auto& fn = ctx->subquery_executor;
    if (dop > 1 && fn.calls && !fn.execute && !fn.resolve &&
        !ctx->grant.SpillRequested()) {
      const size_t n = fn.calls->entries.size();
      // One fixed-width value per slot and its allocation overhead.
      if (n && n <= 4096) {
        auto pool = std::make_unique<SharedScalarPool>();
        pool->charge = QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0);
        if (pool->Reserve(n * (sizeof(SharedScalar) + sizeof(Value) + 64))) {
          pool->slots = std::make_unique<SharedScalar[]>(n);
          shared = std::move(pool);
        }
      }
    }

    return Status::kSuccess;
  }
  StatusOr<bool> HandleFailedPullOom(size_t id, StageTask& task, OpVec& ops,
                                     const Status& pull_status) {
    if (dop > 1) {
      constexpr size_t kMaxParallelPullRetries = 64;
      if (task.parallel_pull_retries >= kMaxParallelPullRetries) {
        return pull_status;
      }
      task.batch.Reset();
      task.scratch.Reset();
      task.arena.ReleaseAll();
      if (task.eval) task.eval->ClearCache();
      for (const auto& op : ops) op->ReleaseScratch();
      const uint64_t prev_done = reclaim_signal.CompletedEpoch();
      const uint64_t cur_req =
          reclaim_signal.requested_epoch.load(std::memory_order_acquire);
      const uint64_t target_req = (task.parallel_pull_retries == 0 ||
                                   task.handled_spill_epoch == cur_req)
                                      ? reclaim_signal.Request()
                                      : cur_req;
      RETURN_IF_FAIL(ctx->Reclaim(*stage->sink, id,
                                  PipelineContext::ReclaimCause::kFailedPull));
      task.handled_spill_epoch = target_req;
      reclaim_signal.NotifyCompleted();
      ++task.parallel_pull_retries;
      if (task.parallel_pull_retries > 1) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        reclaim_signal.WaitForProgress(prev_done);
      }
      return !stop.load(std::memory_order_acquire);
    }
    const bool can_grow =
        !task.grow_retried && !task.retry_pull && ctx->grant.AllowAutoGrow() &&
        !ctx->grant.Unlimited() && !ctx->grant.SpillRequested() &&
        !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
        ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0;
    if (can_grow) {
      const size_t minimum = stage->sink->MinWorkerBudgetBytes();
      const size_t cur = ctx->grant.GrantedBytes();
      const size_t grow =
          std::max(minimum, std::min<size_t>(cur, size_t{64} << 20));
      if (grow > 0 && ctx->grant.TryGrow(grow)) {
        task.grow_retried = true;
        task.batch.Reset();
        task.scratch.Reset();
        task.arena.ReleaseAll();
        if (task.eval) task.eval->ClearCache();
        for (const auto& op : ops) op->ReleaseScratch();
        return true;
      }
    }
    if (task.retry_pull) return pull_status;
    task.retry_pull = true;
    task.batch.Reset();
    task.scratch.Reset();
    task.arena.ReleaseAll();
    if (task.eval) task.eval->ClearCache();
    for (const auto& op : ops) op->ReleaseScratch();
    if (task.grow_retried) {
      RETURN_IF_FAIL(stage->sink->OnSpillRequested(ctx));
      ctx->ReturnUnusedGrant(stage->sink->MinWorkerBudgetBytes());
    } else {
      RETURN_IF_FAIL(ctx->Reclaim(*stage->sink, std::nullopt,
                                  PipelineContext::ReclaimCause::kFailedPull));
    }
    return true;
  }

  Status DispatchRefillSuffix(size_t id, std::span<const OpPtr> suffix_ops,
                              TileArena& arena, TileView& tile,
                              TileView& scratch, bool* exhausted) {
    if (tile.Empty()) return Status::kSuccess;
    if (refill_suffix_code.has_value()) {
      BatchFrame suffix_frame{ctx,      suffix_ops, &arena,  &tile,
                              &scratch, exhausted,  nullptr, stage->sink.get(),
                              id,       false};
      refill_suffix_code->Run(&suffix_frame, kBatchCalls);
      return suffix_frame.status;
    }
    if (!stage->sink->SupportsSelectionInput() && tile.HasSelection()) {
      RETURN_IF_FAIL(CompactTileSelection(arena, &tile, &scratch));
    }
    RETURN_IF_FAIL(stage->sink->ConsumeTile(ctx, id, tile));
    if (stage->sink->EarlyStopRequested() && exhausted != nullptr) {
      *exhausted = true;
    }
    return Status::kSuccess;
  }

  Status FlushWorkerRefill(size_t id, StageTask& task,
                           std::span<const OpPtr> suffix_ops, bool* exhausted) {
    if (task.refill.Empty()) return Status::kSuccess;
    RETURN_IF_FAIL(ctx->CheckCancelled());
    task.refill_out_tile.Reset();
    task.refill_out_arena.Reset();
    uint64_t coalesced = 0;
    const Status fl_st = task.refill.Flush(task.refill_out_arena,
                                           &task.refill_out_tile, &coalesced);
    if (!fl_st.ok()) {
      task.refill_out_tile.Reset();
      task.refill_out_arena.ReleaseAll();
      return fl_st;
    }
    if (coalesced > 0) {
      ctx->morsel_refill_flushes.fetch_add(1, std::memory_order_relaxed);
      ctx->morsel_refill_tiles_coalesced.fetch_add(coalesced,
                                                   std::memory_order_relaxed);
    }
    const Status st =
        DispatchRefillSuffix(id, suffix_ops, task.refill_out_arena,
                             task.refill_out_tile, task.scratch, exhausted);
    task.refill_out_tile.Reset();
    task.refill_out_arena.Reset();
    return st;
  }

  StatusOr<bool> ResumeMorselRefill(size_t id, StageTask& task, OpVec& ops) {
    const std::span<const OpPtr> all_ops(ops);
    const std::span<const OpPtr> prefix_ops = all_ops.first(refill_split_op);
    const std::span<const OpPtr> suffix_ops = all_ops.subspan(refill_split_op);
    bool exhausted = false;
    auto abort_worker = [&](const Status& st) -> Status {
      failed.store(true, std::memory_order_release);
      stop.store(true, std::memory_order_release);
      task.refill.ReleaseAll();
      task.refill_out_tile.Reset();
      task.refill_out_arena.ReleaseAll();
      return st;
    };
    auto finish_worker = [&]() -> StatusOr<bool> {
      if (!failed.load(std::memory_order_acquire) && !task.refill.Empty()) {
        const Status fl = FlushWorkerRefill(id, task, suffix_ops, &exhausted);
        if (!fl.ok()) return abort_worker(fl);
      }
      task.refill.ReleaseAll();
      task.refill_out_tile.Reset();
      task.refill_out_arena.ReleaseAll();
      task.batch.Reset();
      task.scratch.Reset();
      task.arena.ReleaseAll();
      if (exhausted) {
        task.early_stop = true;
        stop.store(true, std::memory_order_release);
      }
      return false;
    };

    if (stop.load(std::memory_order_acquire)) {
      return finish_worker();
    }

    for (size_t tile_idx = 0; tile_idx < kMorselTileQuantum; ++tile_idx) {
      if (stop.load(std::memory_order_acquire)) {
        return finish_worker();
      }
      if ((tile_idx & (kCancelCheckStride - 1U)) == 0U) {
        if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
          return abort_worker(cst);
        }
      }
      task.batch.Reset();
      task.scratch.Reset();
      task.arena.Reset();
      exhausted = false;

      bool skipped = false;
      auto read_tile = [&]() -> StatusOr<bool> {
        if (parallel_pull || dop <= 1) {
          return stage->source->PullTile(
              ctx, parallel_pull ? std::optional{id} : std::nullopt, task.arena,
              &task.batch, stage_tile_rows, nullptr);
        }
        std::scoped_lock lock(source_mu);
        if (stop.load(std::memory_order_acquire)) {
          skipped = true;
          return false;
        }
        return stage->source->PullTile(ctx, std::nullopt, task.arena,
                                       &task.batch, stage_tile_rows, nullptr);
      };
      StatusOr<bool> pulled_or =
          RunExceptionSafe(read_tile, "pipeline morsel pull failed");
      if (!pulled_or.HasValue()) {
        if (pulled_or.GetStatus().GetCode() ==
            StatusCode::kMemoryLimitExceeded) {
          auto retry_or =
              HandleFailedPullOom(id, task, ops, pulled_or.GetStatus());
          if (!retry_or.HasValue()) {
            return abort_worker(retry_or.GetStatus());
          }
          if (!retry_or.Value()) {
            return finish_worker();
          }
          if (!task.refill.Empty()) {
            const Status fl =
                FlushWorkerRefill(id, task, suffix_ops, &exhausted);
            if (!fl.ok()) return abort_worker(fl);
            task.refill.ReleaseAll();
            task.refill_out_tile.Reset();
            task.refill_out_arena.ReleaseAll();
          }
          return !stop.load(std::memory_order_acquire);
        }
        return abort_worker(pulled_or.GetStatus());
      }
      task.retry_pull = false;
      task.grow_retried = false;
      task.parallel_pull_retries = 0;
      if (!pulled_or.Value()) {
        task.source_eof = !skipped;
        if (!parallel_pull) stop.store(true, std::memory_order_release);
        return finish_worker();
      }
      stage->source->RecordObservedRows(
          static_cast<uint64_t>(task.batch.Size()));

      if (!task.batch.Empty() && refill_prefix_code.has_value()) {
        BatchFrame prefix_frame{ctx,         prefix_ops,    &task.arena,
                                &task.batch, &task.scratch, &exhausted};
        refill_prefix_code->Run(&prefix_frame, kBatchCalls);
        if (!prefix_frame.status.ok()) {
          return abort_worker(prefix_frame.status);
        }
      }

      bool dispatched_to_sink = false;
      if (!task.batch.Empty()) {
        if (task.refill.Empty() && task.batch.Size() >= refill_threshold) {
          const Status st = DispatchRefillSuffix(
              id, suffix_ops, task.arena, task.batch, task.scratch, &exhausted);
          if (!st.ok()) return abort_worker(st);
          dispatched_to_sink = true;
        } else {
          auto buf_or = task.refill.AppendOrNeedsFlush(task.batch);
          if (!buf_or.HasValue()) return abort_worker(buf_or.GetStatus());
          if (buf_or.Value()) {
            if (task.refill.BufferedRows() >= refill_threshold) {
              const Status fl =
                  FlushWorkerRefill(id, task, suffix_ops, &exhausted);
              if (!fl.ok()) return abort_worker(fl);
              dispatched_to_sink = true;
            }
          } else {
            if (!task.refill.Empty()) {
              const Status fl =
                  FlushWorkerRefill(id, task, suffix_ops, &exhausted);
              if (!fl.ok()) return abort_worker(fl);
              dispatched_to_sink = true;
            }
            bool rebuffered = false;
            if (!exhausted && task.batch.Size() < refill_threshold &&
                TileRefillBuffer::CanBufferTile(task.batch)) {
              auto retry_buf = task.refill.AppendOrNeedsFlush(task.batch);
              if (!retry_buf.HasValue()) {
                return abort_worker(retry_buf.GetStatus());
              }
              rebuffered = retry_buf.Value();
            }
            if (!exhausted && !rebuffered) {
              const Status st =
                  DispatchRefillSuffix(id, suffix_ops, task.arena, task.batch,
                                       task.scratch, &exhausted);
              if (!st.ok()) return abort_worker(st);
              dispatched_to_sink = true;
            }
          }
        }
      }

      if (exhausted) {
        task.early_stop = true;
        stop.store(true, std::memory_order_release);
        return finish_worker();
      }

      // Amortized spill / peer-reclaim safe point.
      if (dispatched_to_sink || ((tile_idx & (kCancelCheckStride - 1U)) ==
                                 (kCancelCheckStride - 1U))) {
        const uint64_t req_epoch =
            dop > 1
                ? reclaim_signal.requested_epoch.load(std::memory_order_acquire)
                : 0;
        const bool peer_spill =
            dop > 1 && req_epoch != task.handled_spill_epoch;
        if (ctx->grant.SpillRequested() || peer_spill) {
          if (!task.refill.Empty()) {
            const Status fl =
                FlushWorkerRefill(id, task, suffix_ops, &exhausted);
            if (!fl.ok()) return abort_worker(fl);
          }
          task.batch.Reset();
          task.scratch.Reset();
          task.arena.ReleaseAll();
          task.refill.ReleaseAll();
          task.refill_out_tile.Reset();
          task.refill_out_arena.ReleaseAll();
          for (const auto& op : ops) op->ReleaseScratch();
          const Status rec_st = ctx->Reclaim(
              *stage->sink, dop > 1 ? std::optional{id} : std::nullopt);
          if (!rec_st.ok()) return abort_worker(rec_st);
          if (peer_spill) {
            task.handled_spill_epoch = req_epoch;
            reclaim_signal.NotifyCompleted();
          }
          if (exhausted) {
            task.early_stop = true;
            stop.store(true, std::memory_order_release);
            return finish_worker();
          }
        }
      }
    }

    if (stop.load(std::memory_order_acquire)) {
      return finish_worker();
    }
    return true;
  }

  StatusOr<bool> Resume(size_t id) {
    StageTask& task = tasks[id];
    if (ctx->subquery_executor && !task.eval)
      task.eval =
          std::make_unique<PipelineEvaluationContext>(ctx, shared.get());
    ScopedThreadEvaluationContext eval_guard(task.eval.get());
    auto& ops = dop == 1 ? active_ops : chains[id];
    if (refill_enabled) {
      return ResumeMorselRefill(id, task, ops);
    }
    if (stop.load(std::memory_order_acquire)) return false;
    bool exhausted = false;
    BatchFrame frame{ctx,
                     ops,
                     &task.arena,
                     &task.batch,
                     &task.scratch,
                     &exhausted,
                     stage->source.get(),
                     stage->sink.get(),
                     id,
                     parallel_pull,
                     stage_tile_rows,
                     dop > 1 ? &source_mu : nullptr,
                     &stop};
    PipelineWeights weights;
    if (weighted) frame.weights = &weights;
    frame.remaining = kMorselTileQuantum;
    frame.retry_pull = &task.retry_pull;
    frame.grow_retried = &task.grow_retried;
    if (dop > 1) {
      frame.parallel_pull_retries = &task.parallel_pull_retries;
      frame.reclaim_signal = &reclaim_signal;
      frame.handled_spill_epoch = &task.handled_spill_epoch;
    }
    code->Run(&frame, kBatchCalls);
    if (!frame.status.ok()) {
      // Retry only an uncommitted pull on OOM. Never replay a consumer.
      if (!frame.failed_pull ||
          frame.status.GetCode() != StatusCode::kMemoryLimitExceeded)
        return frame.status;
      return HandleFailedPullOom(id, task, ops, frame.status);
    }
    task.early_stop = exhausted;
    task.source_eof = frame.source_eof;
    if (!frame.pulled) {
      if (!parallel_pull) stop.store(true, std::memory_order_release);
      return false;
    }
    return !stop.load(std::memory_order_acquire);
  }

  Status Finish() {
    if (tasks.empty())
      return Status::kSuccess;  // exact cardinality published by Open
    for (const auto& task : tasks) {
      RETURN_IF_FAIL(task.status);
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (dop > 1 && ctx->grant.SpillRequested())
      RETURN_IF_FAIL(ctx->Reclaim(*stage->sink));
    // A single locked cursor needs one real EOF. Independent readers must
    // each reach EOF. A worker stopped by LIMIT cannot prove completeness.
    drained =
        std::ranges::none_of(tasks, &StageTask::early_stop) &&
        (parallel_pull ? std::ranges::all_of(tasks, &StageTask::source_eof)
                       : std::ranges::any_of(tasks, &StageTask::source_eof));

    std::vector<StageTask>().swap(tasks);
    std::vector<OpVec>().swap(chains);
    if (dop == 1) {
      for (const auto& op : stage->operators) op->ReleaseScratch();
    }
    shared.reset();
    const auto done = stage->layout->completion;
    RETURN_IF_FAIL(stage->sink->Combine(ctx));
    RETURN_IF_FAIL(ctx->CheckCancelled());
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, output,
                     stage->sink->Finalize(ctx));
    return Publish(std::move(output), done);
  }

 private:
  Status Publish(std::shared_ptr<PipelineSource> output,
                 std::optional<LambValue> done) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (dynamic_cast<const FanoutPipelineSink*>(stage->sink.get()) != nullptr) {
      return Status::kSuccess;
    }
    if (stage->output_binding)
      return stage->output_binding->Bind(std::move(output), done);
    if (done) {
      auto* build = dynamic_cast<OocHashBuildSink*>(stage->sink.get());
      if (!build) return Status::kInvalidArgument;
      return build->Publish(*done);
    }
    return Status::kSuccess;
  }
};
}  // namespace

void PipelineGraph::CompileRegionControl() {
  batches.reserve(stages.size());
  for (const auto& stage : stages) {
    batches.push_back(
        LowerBatch(stage.operators, true,
                   !stage.sink || !stage.sink->SupportsSelectionInput(), true,
                   stage.sink.get()));
  }
}

namespace {
thread_local bool runtime_profiling = false;
}
void PipelineRunner::SetThreadRuntimeProfiling(bool enabled) noexcept {
  runtime_profiling = enabled;
}
bool PipelineRunner::ThreadRuntimeProfiling() noexcept {
  return runtime_profiling;
}

void PipelineRunner::EnterStage(std::optional<OocQueryScope>& scope,
                                size_t ordinal) const {
  if (stage_metrics_)
    scope.emplace(&stage_metrics_[ordinal].movement, &ctx_->grant);
}

Status PipelineRunner::ExecuteBlockingStages(
    std::span<PipelineStageState> group) {
  const bool single = group.size() == 1;
  // Publication edges use graph ordinals. A directly constructed graph
  // need not have assigned diagnostic IDs to its stages.
  const auto first = static_cast<size_t>(group.data() - stages_.data());
  std::vector<StageFrame> frames(group.size());
  using Clock = std::chrono::steady_clock;
  auto open = [&](StageFrame& frame) {
    if (stage_metrics_) frame.started = Clock::now();
    if (single) {
      frame.track_jit_batches = true;
      frame.jit_batches_before = ctx_->TotalLambJitBatches();
    }
    PipelineEvaluationContext eval(ctx_.get());
    ScopedThreadEvaluationContext guard(ctx_->subquery_executor ? &eval
                                                                : nullptr);
    return RunExceptionSafe(
        [&] {
          const PipelineSource* src = frame.stage->source.get();
          size_t ref_cnt = 0;
          for (const auto& st : stages_) {
            if (st.source.get() == src) ++ref_cnt;
          }
          return frame.Open(
              frame_ ? &graph_.batches[frame.stage->layout->id] : nullptr,
              /*unique_source=*/ref_cnt == 1);
        },
        "opening pipeline stage");
  };
  auto finish = [&](StageFrame& frame) -> Status {
    auto* stage = frame.stage;
    PipelineEvaluationContext eval(ctx_.get());
    ScopedThreadEvaluationContext guard(ctx_->subquery_executor ? &eval
                                                                : nullptr);
    const auto before = stage_metrics_ ? Clock::now() : Clock::time_point{};
    const Status status = frame.Finish();
    if (stage_metrics_) {
      // The last lane owns Finish. Include scheduling gaps once, even when
      // a continuation migrated between workers.
      const auto end = Clock::now();
      auto& metrics = stage_metrics_[first + frame.open.stage];
      using namespace std::chrono;
      metrics.finish_ns.store(duration_cast<nanoseconds>(end - before).count(),
                              std::memory_order_relaxed);
      metrics.elapsed_ns.store(
          duration_cast<nanoseconds>(end - frame.started).count(),
          std::memory_order_release);
    }
    RETURN_IF_FAIL(status);
    {
      std::scoped_lock lock(stage_meta_mu_);
      ctx_->effective_dop = std::max(ctx_->effective_dop, frame.dop);
      const bool is_native = frame.code->Native();
      ++(is_native ? ctx_->native_stages : ctx_->interpreted_stages);
      if (frame.track_jit_batches) {
        const uint64_t after = ctx_->TotalLambJitBatches();
        const uint64_t delta = after >= frame.jit_batches_before
                                   ? after - frame.jit_batches_before
                                   : 0;
        if (root_code_ != nullptr && delta > 0) {
          root_nested_jit_batches_ += delta;
        }
        if (!is_native && delta > 0) {
          ctx_->jit_kernel_stages.fetch_add(1, std::memory_order_relaxed);
        }
      }
    }
    if (frame.drained) {
      if (stage->source) stage->source->MarkObservedComplete();
      for (const auto& op : stage->operators) {
        op->MarkObservedComplete();
        op->OnInputDrained();
      }
    }
    if (graph_.capture_explain) {
      std::scoped_lock lock(stage_meta_mu_);
      if (stage->layout->id < stage_descriptions_.size() &&
          stage_descriptions_[stage->layout->id].empty()) {
        stage_descriptions_[stage->layout->id] = FormatStageDescription(*stage);
      }
      if (stage->layout->id < stage_source_dumps_.size()) {
        ScopedRenderExecutor render_guard(this);
        std::ostringstream oss;
        RenderStageTree(stage->layout->id, oss, /*indent=*/0, /*is_dump=*/true);
        stage_source_dumps_[stage->layout->id] = oss.str();
      }
    }
    frame.code = nullptr;
    frame.local.reset();
    // Bindings keep the published output alive. Drop producer ownership
    // before releasing readers to the pool.
    stage->output_binding.reset();
    stage->operators.clear();
    stage->source.reset();
    stage->sink.reset();
    return Status::kSuccess;
  };
  std::mutex mu;
  std::condition_variable changed;
  StageWork *head = nullptr, *tail = nullptr;
  size_t running = 0, completed = 0, unopened = single ? 0 : group.size();
  auto enqueue = [&](StageWork& job) {
    job.next = nullptr;
    if (tail)
      tail->next = &job;
    else
      head = &job;
    tail = &job;
  };
  auto schedule = [&](StageFrame& frame) {
    frame.remaining = frame.tasks.size();
    for (size_t i = 0; i < frame.remaining; ++i) {
      auto& work = frame.tasks[i].work;
      work = {frame.open.stage, i};
      enqueue(work);
    }
  };
  for (size_t i = 0; i < group.size(); ++i) {
    auto& frame = frames[i];
    frame.stage = &group[i];
    frame.ctx = ctx_.get();
    frame.open.stage = i;
    for (const auto& edge : group[i].layout->publications) {
      if (edge.writer < first) continue;
      if (edge.writer >= first + i) return Status::kInvalidArgument;
      frames[edge.writer - first].readers.push_back(i);
      ++frame.pending;
    }
    if (!single && !frame.pending) enqueue(frame.open);
  }
  ScopedStatementAsyncTierSubmits submits_scope(&ctx_->async_tier_submits);
  jit_detail::ScopedThreadJitCompileSink jit_compile_scope(
      &ctx_->jit_compile_ns, &ctx_->jit_compiles);
  std::optional<OocQueryScope> single_scope;
  if (single) EnterStage(single_scope, first);
  // Single-stage finalize may itself use the worker pool. Keep it outside
  // the dispatch so that partition merges retain their full parallelism.
  if (single) {
    RETURN_IF_FAIL(open(frames.front()));
    schedule(frames.front());
  }
  const auto deadline = Transaction::ThreadStatementDeadlineNs();
  auto dispatch = [&](size_t) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline);
    ScopedStatementAsyncTierSubmits worker_submits_guard(
        &ctx_->async_tier_submits);
    jit_detail::ScopedThreadJitCompileSink worker_jit_compile_guard(
        &ctx_->jit_compile_ns, &ctx_->jit_compiles);
    OocQueryScope scope(&ctx_->ooc_metrics, &ctx_->grant);
    for (;;) {
      StageWork* job;
      {
        std::unique_lock lock(mu);
        // Only jobs actually removed from the queue count as running.
        // Nested or quota-limited pools need no fixed number of entrants.
        if (!head && running && unopened) {
          const auto start = std::chrono::steady_clock::now();
          changed.wait(lock, [&] { return head || !running || !unopened; });
          OocQueryScope::RecordBarrierWaitNs(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - start)
                  .count());
        }
        if (!head) return;
        ++running;
        job = head;
        head = job->next;
        if (!head) tail = nullptr;
      }
      std::optional<OocQueryScope> stage_scope;
      if (!single) EnterStage(stage_scope, first + job->stage);
      auto& frame = frames[job->stage];
      bool complete = false;
      const bool opening = job == &frame.open;
      if (opening) {
        frame.status = open(frame);
        complete = !frame.status.ok() || frame.tasks.empty();
        if (!complete) {
          std::scoped_lock lock(mu);
          --unopened;
          schedule(frame);
          --running;
          changed.notify_all();
        }
      } else {
        auto& slot = frame.tasks[job->lane];
        bool again = false;
        slot.status = RunExceptionSafe(
            [&]() -> Status {
              ASSIGN_OR_RETURN(bool, reschedule, frame.Resume(job->lane));
              again = reschedule;
              return Status::kSuccess;
            },
            "pipeline stage task out of memory");
        if (!slot.status.ok()) {
          frame.failed.store(true, std::memory_order_release);
          frame.stop.store(true, std::memory_order_release);
        }
        if (!again) {
          if (frame.parallel_pull && frame.stage->source) {
            frame.stage->source->ReleaseParallelWorker(job->lane);
          }
          if (frame.dop > 1 && frame.reclaim_signal.requested_epoch.load(
                                   std::memory_order_relaxed) > 0) {
            frame.reclaim_signal.NotifyCompleted();
          }
          slot.batch.Reset();
          slot.scratch.Reset();
          slot.arena.ReleaseAll();
          slot.refill.ReleaseAll();
          slot.refill_out_tile.Reset();
          slot.refill_out_arena.ReleaseAll();
          slot.eval.reset();
          if (frame.dop > 1) frame.chains[job->lane].clear();
        }
        std::scoped_lock lock(mu);
        if (again)
          enqueue(*job);
        else
          complete = --frame.remaining == 0;
        if (!complete) {
          --running;
          changed.notify_one();
        }
      }
      if (!complete) continue;
      if (single) return;
      if (frame.status.ok())
        frame.status = RunExceptionSafe([&] { return finish(frame); },
                                        "finishing pipeline stage");
      {
        std::scoped_lock lock(mu);
        if (opening) --unopened;
        ++completed;
        --running;
        // Publication happens before opening any of its readers.
        if (frame.status.ok())
          for (auto id : frame.readers)
            if (--frames[id].pending == 0) enqueue(frames[id].open);
        changed.notify_all();
      }
    }
  };
  const auto workers =
      ParallelWorkerCount(single ? frames.front().dop : ctx_->permitted_dop);
  if (workers == 1)
    dispatch(0);
  else
    RETURN_IF_FAIL(RunParallelTasks(workers, dispatch));
  if (single)
    return RunExceptionSafe([&] { return finish(frames.front()); },
                            "finishing pipeline stage");
  for (const auto& frame : frames) RETURN_IF_FAIL(frame.status);
  return completed == frames.size() ? Status::kSuccess
                                    : Status::kInvalidArgument;
}

static bool HasExactPublications(const PipelineStage& stage) {
  size_t prefix = 0;
  for (const auto& edge : stage.publications)
    prefix = std::max(prefix, edge.writer + 1);
  return stage.ready_after == prefix;
}

// Record every producer, including multiple filters targeting one scan.
// Consumers behind an opaque binding keep their serial fence.
void PipelineGraph::RequirePublication(size_t writer,
                                       const PipelineSource* reader) {
  if (!reader) return;
  for (auto& stage : stages) {
    if (stage.source.get() != reader || !stage.ready_after) continue;
    if (writer >= stages.size()) {
      stage.ready_after = stages.size();  // Verify rejects invalid ordinals.
      continue;
    }
    const auto ready = LambValue::ReadyAfter(stages[writer].completion);
    // A manually supplied prefix may include unnamed predecessors, even if
    // this next writer has a higher ordinal. Never replace it by a subset.
    const bool exact = ready && HasExactPublications(stage);
    stage.ready_after = std::max(*stage.ready_after, writer + 1);
    if (!exact) {
      stage.publications.clear();
      continue;
    }
    if (std::ranges::find(stage.publications, writer,
                          &PipelineStage::Publication::writer) ==
        stage.publications.end())
      stage.publications.push_back({writer, *ready});
  }
}

namespace {

[[nodiscard]] uint64_t HashStringPartitionKey(std::string_view sv,
                                              Collation key_coll,
                                              Collation val_coll,
                                              bool is_json) {
  const bool ci = !is_json && (key_coll == Collation::kCaseInsensitive ||
                               val_coll == Collation::kCaseInsensitive);
  return ci ? HashBytes64AsciiCi(sv) : HashBytes64(sv);
}

[[nodiscard]] uint64_t HashCanonicalPartitionValue(const Value& v,
                                                   Collation key_coll) {
  if (v.IsNull()) {
    return HashNull64();
  }
  uint64_t h = 0;
  switch (v.type) {
    case ValueType::kNull:
      return HashNull64();
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      h = HashInt64(v.value.int_value);
      break;
    case ValueType::kDouble:
      h = HashDouble64(v.value.double_value);
      break;
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const TimestampValue ts = v.AsTimestamp();
      h = HashCombine64(HashInt64(ts.seconds), HashInt64(ts.nanos));
      break;
    }
    case ValueType::kInterval: {
      const IntervalValue iv = v.AsInterval();
      h = HashCombine64(HashCombine64(HashInt64(iv.months), HashInt64(iv.days)),
                        HashInt64(iv.nanos));
      break;
    }
    case ValueType::kNumeric:
      h = v.value.numeric_value.Hash();
      break;
    case ValueType::kVarChar:
      h = HashStringPartitionKey(v.RawBytesView(), key_coll, CollationOf(v),
                                 v.IsJson());
      break;
    case ValueType::kBytes:
      h = HashBytes64(v.RawBytesView());
      break;
    default:
      h = static_cast<uint64_t>(relational_detail::DistinctValueHash{}(v));
      break;
  }
  return HashCombine64(static_cast<uint64_t>(v.type), h);
}

void HashPartitionKeyTile(const TileView& tile,
                          std::span<const PartitionKeyColumn> spec,
                          uint64_t* out_hashes) {
  const uint32_t n = tile.Size();
  std::fill_n(out_hashes, n, uint64_t{0x9e3779b97f4a7c15ULL});
  const uint32_t* sel = tile.SelectionData();
  auto mix = [&](uint32_t r, uint64_t ch) noexcept {
    const uint64_t h = out_hashes[r];
    out_hashes[r] = SplitMix64Finalizer(
        h ^ (ch + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2)));
  };
  for (const auto& key : spec) {
    const TileColumnView& col = tile.Col(key.slot);
    // A tile whose cells disagree on type or collation is boxed and reports
    // logical type kNull; its rows are not NULL. Treating them as such would
    // send a key to another partition than the same key in a uniform tile.
    const bool all_null =
        (col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
        col.phys_type.kind == PhysTypeKind::kNull ||
        (col.encoding == TileEncoding::kConst && col.const_is_null);
    const bool has_nulls = col.HasNulls();
    auto hash_col = [&](auto per_row) {
      for (uint32_t r = 0; r < n; ++r) {
        const uint32_t pr = sel != nullptr ? sel[r] : r;
        const bool is_null = all_null || pr == kNullRowIndex ||
                             (has_nulls && col.IsNullPhysical(pr));
        mix(r, is_null ? HashNull64() : per_row(pr));
      }
    };
    if (all_null) {
      const uint64_t nh = HashNull64();
      for (uint32_t r = 0; r < n; ++r) mix(r, nh);
      continue;
    }
    if (col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
        col.phys_type.kind == PhysTypeKind::kBoxedValue) {
      hash_col([&](uint32_t pr) {
        return HashCanonicalPartitionValue(col.ValueAtPhysical(pr),
                                           key.collation);
      });
      continue;
    }
    const auto tag = static_cast<uint64_t>(col.logical_type);
    switch (col.logical_type) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        hash_col([&](uint32_t pr) {
          return HashCombine64(
              tag, HashInt64(tile_detail::ReadIntPhysical(col, pr)));
        });
        break;
      case ValueType::kDouble:
        hash_col([&](uint32_t pr) {
          return HashCombine64(
              tag, HashDouble64(tile_detail::ReadDoublePhysical(col, pr)));
        });
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        hash_col([&](uint32_t pr) {
          const TimestampValue ts = tile_detail::ReadTimestampPhysical(col, pr);
          return HashCombine64(
              tag, HashCombine64(HashInt64(ts.seconds), HashInt64(ts.nanos)));
        });
        break;
      case ValueType::kInterval:
        hash_col([&](uint32_t pr) {
          const IntervalValue iv = tile_detail::ReadIntervalPhysical(col, pr);
          return HashCombine64(
              tag, HashCombine64(
                       HashCombine64(HashInt64(iv.months), HashInt64(iv.days)),
                       HashInt64(iv.nanos)));
        });
        break;
      case ValueType::kNumeric:
        hash_col([&](uint32_t pr) {
          return HashCombine64(
              tag, tile_detail::ReadNumericPhysical(col, pr).Hash());
        });
        break;
      case ValueType::kVarChar:
        hash_col([&](uint32_t pr) {
          return HashCombine64(
              tag, HashStringPartitionKey(
                       tile_detail::ReadSlicePhysical(col, pr).View(),
                       key.collation, col.collation, false));
        });
        break;
      case ValueType::kBytes:
        hash_col([&](uint32_t pr) {
          return HashCombine64(
              tag, HashBytes64(tile_detail::ReadSlicePhysical(col, pr).View()));
        });
        break;
      default:
        hash_col([&](uint32_t pr) {
          return HashCanonicalPartitionValue(col.ValueAtPhysical(pr),
                                             key.collation);
        });
        break;
    }
  }
}

[[nodiscard]] size_t EffectiveBudgetWithReclaimableColumnar(
    const PipelineContext& ctx) noexcept {
  const size_t op_budget = ctx.OperatorBudgetBytes();
  if (!ctx.grant.AllowAutoGrow() || ctx.grant.Unlimited() ||
      ctx.grant.SpillRequested() || ctx.HasWaveMemoryOverride() ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() != 0) {
    return op_budget;
  }
  const size_t reclaimable =
      ProcessMemoryBudget::Global().ReclaimableColumnarBytesEstimate();
  if (reclaimable == 0) {
    return op_budget;
  }
  const size_t granted = ctx.grant.GrantedBytes();
  const size_t grow_ceiling = ctx.grant.GrowCeilingBytes();
  const size_t grow_headroom =
      grow_ceiling > granted ? (grow_ceiling - granted) : 0;
  const size_t div = std::max<size_t>(
      1, std::max(ctx.grant.GrowingConsumerCount(), ctx.WaveStageCount()));
  const size_t borrowable = std::min(reclaimable, grow_headroom) / div;
  return op_budget > std::numeric_limits<size_t>::max() - borrowable
             ? std::numeric_limits<size_t>::max()
             : op_budget + borrowable;
}

}  // namespace

bool ShouldRunPartitionChain(const PipelinePartitionChain& chain,
                             const PipelineContext& ctx) noexcept {
  if (!chain.only_when_constrained || chain.force_spill ||
      chain.partition_budget_bytes > 0) {
    return true;
  }
  if (ctx.grant.SpillRequested() ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    return true;
  }
  const size_t budget = EffectiveBudgetWithReclaimableColumnar(ctx);
  return !ctx.grant.Unlimited() && budget > 0 &&
         chain.estimated_working_set_bytes > budget;
}

namespace {

[[nodiscard]] bool IsInActivePartitionChain(
    std::span<const std::shared_ptr<const PipelinePartitionChain>> chains,
    std::span<const uint8_t> active, size_t stage_id) noexcept {
  const size_t n = std::min(chains.size(), active.size());
  for (size_t idx = 0; idx < n; ++idx) {
    const auto& chain = chains[idx];
    if (active[idx] != 0 && chain && stage_id >= chain->stage_begin &&
        stage_id < chain->stage_end) {
      return true;
    }
  }
  return false;
}

[[nodiscard]] std::optional<size_t> FindActivePartitionChain(
    std::span<const std::shared_ptr<const PipelinePartitionChain>> chains,
    std::span<const uint8_t> active, size_t stage_begin) noexcept {
  const size_t n = std::min(chains.size(), active.size());
  for (size_t idx = 0; idx < n; ++idx) {
    if (active[idx] != 0 && chains[idx] &&
        chains[idx]->stage_begin == stage_begin) {
      return idx;
    }
  }
  return std::nullopt;
}

constexpr size_t kMinChainWorkerBudgetBytes = size_t{128} << 10;
constexpr size_t kMinPartitionWorkerBudgetBytes = size_t{256} << 10;
constexpr size_t kMinParallelPartitionRows = 4096;
constexpr size_t kMinJoinChainParts = 4;
constexpr size_t kMaxJoinChainParts = 256;
constexpr uint32_t kChainStageMaxRows =
    static_cast<uint32_t>(kDefaultVectorSize);
constexpr uint32_t kChainStageFlushMinRows = 512;
constexpr size_t kChainStageMaxChunks = 32;
constexpr size_t kChainStageMinWorkerBucketBytes = size_t{4} << 10;
constexpr size_t kChainStageMinSharedBucketBytes = size_t{2} << 10;
constexpr size_t kChainStageMaxBucketBytes = size_t{64} << 10;

[[nodiscard]] size_t ChainSatAdd(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

[[nodiscard]] size_t ChainSatMul(size_t a, size_t b) noexcept {
  if (a == 0 || b == 0) return 0;
  return a > std::numeric_limits<size_t>::max() / b
             ? std::numeric_limits<size_t>::max()
             : a * b;
}

[[nodiscard]] bool AllChainOpsParallelSafe(
    std::span<const std::shared_ptr<PipelineOperator>> ops) noexcept {
  return std::ranges::all_of(ops, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe() &&
           !op->MaxInputDemand().has_value();
  });
}

[[nodiscard]] bool ChainHasFilterOp(
    std::span<const std::shared_ptr<PipelineOperator>> ops) noexcept {
  return std::ranges::any_of(ops, [](const auto& op) {
    return dynamic_cast<const FilterOp*>(op.get()) != nullptr;
  });
}

[[nodiscard]] size_t ComputeChainStreamPartitionDop(
    PipelineContext* ctx, PipelineSource* src,
    std::span<const std::shared_ptr<PipelineOperator>> ops, size_t requested) {
  if (!ctx || !src || requested <= 1 || !src->SupportsParallelPull() ||
      !AllChainOpsParallelSafe(ops)) {
    return 1;
  }
  if (const auto srows = src->EstimatedRowCount();
      srows.has_value() && *srows < kMinParallelPartitionRows) {
    return 1;
  }
  size_t dop = ParallelWorkerCount(requested);
  if (const auto smax = src->MaxParallelWorkers(ctx); smax.has_value()) {
    dop = std::min(dop, std::max<size_t>(1, *smax));
  }
  const size_t op_budget = ctx->OperatorBudgetBytes();
  if (!ctx->grant.Unlimited() && op_budget > 0) {
    dop = std::min(dop, QueryMemoryGrant::ComputeEffectiveDop(
                            dop, op_budget, size_t{64} << 10));
  }
  return std::max<size_t>(1, dop);
}

[[nodiscard]] uint32_t ComputePartitionWiseFanoutBits(size_t budget,
                                                      size_t workers,
                                                      size_t est_ws) noexcept {
  constexpr uint32_t kMinBits = 2;
  constexpr uint32_t kMaxBits = 8;
  const size_t w = std::max<size_t>(1, workers);
  size_t max_fanout = size_t{1} << kMaxBits;
  if (budget > 0) {
    const size_t io_pool = budget / 2;
    const size_t denom = ChainSatMul(w, size_t{4} << 10);
    max_fanout =
        std::clamp<size_t>(std::bit_floor(std::max<size_t>(
                               size_t{1} << kMinBits, io_pool / denom)),
                           size_t{1} << kMinBits, size_t{1} << kMaxBits);
  }
  const size_t min_for_balance =
      std::min(max_fanout, std::bit_ceil(std::max<size_t>(4, w * 2)));
  size_t desired = min_for_balance;
  if (budget > 0 && est_ws > 0) {
    const size_t per_worker = std::max<size_t>(size_t{32} << 10, budget / w);
    const size_t target_part =
        std::max<size_t>(size_t{64} << 10, per_worker / 2);
    const size_t needed = 1 + (est_ws - 1) / target_part;
    desired = std::max(desired, needed);
  } else if (budget == 0 || budget >= (size_t{8} << 20)) {
    desired = std::max<size_t>(desired, 16);
  }
  const size_t clamped =
      std::clamp<size_t>(desired, size_t{1} << kMinBits, max_fanout);
  const uint32_t bits = static_cast<uint32_t>(std::bit_width(clamped - 1));
  return std::clamp(bits, kMinBits, kMaxBits);
}

void ComputeJoinChainPartitionLayout(size_t op_budget, size_t est_build_bytes,
                                     size_t est_ws_bytes, size_t exec_workers,
                                     size_t* num_parts_out,
                                     size_t* write_io_buf_out,
                                     size_t* read_io_buf_out) noexcept {
  const size_t w = std::clamp<size_t>(exec_workers, 1, kMaxJoinChainParts);
  const size_t target_ws = std::max(est_build_bytes, est_ws_bytes);
  constexpr size_t kBlock = SpillStore::kBlockSize;
  if (op_budget == 0) {
    size_t desired =
        std::max<size_t>(16, std::bit_ceil(std::max<size_t>(4, w * 2)));
    const size_t parts =
        std::clamp<size_t>(desired, kMinJoinChainParts, kMaxJoinChainParts);
    *num_parts_out = std::bit_ceil(parts);
    *write_io_buf_out = kBlock;
    *read_io_buf_out = kBlock;
    return;
  }
  if (op_budget < (size_t{64} << 10)) {
    *num_parts_out = kMinJoinChainParts;
    *write_io_buf_out = size_t{2} << 10;
    *read_io_buf_out = size_t{2} << 10;
    return;
  }
  const size_t min_io = (op_budget >= (size_t{4} << 20)) ? (size_t{16} << 10)
                        : (op_budget >= (size_t{512} << 10))
                            ? (size_t{8} << 10)
                            : (size_t{4} << 10);
  const size_t io_pool =
      (op_budget >= (size_t{4} << 20)) ? (op_budget / 2) : (op_budget / 4);
  const size_t max_parts = std::clamp<size_t>(
      std::bit_floor(std::max<size_t>(kMinJoinChainParts, io_pool / min_io)),
      kMinJoinChainParts, kMaxJoinChainParts);
  const size_t base_parts = (op_budget >= (size_t{4} << 20))     ? 16
                            : (op_budget >= (size_t{512} << 10)) ? 8
                                                                 : 4;
  size_t desired = std::max(
      base_parts, std::bit_ceil(std::max<size_t>(kMinJoinChainParts, w * 2)));
  if (target_ws > 0) {
    const size_t per_worker = std::max<size_t>(size_t{32} << 10, op_budget / w);
    const size_t target_part =
        std::max<size_t>(size_t{64} << 10, per_worker / 2);
    const size_t needed = 1 + (target_ws - 1) / target_part;
    desired = std::max(desired, std::bit_ceil(std::min(needed, max_parts)));
  }
  const size_t num_parts =
      std::clamp<size_t>(std::bit_floor(std::max(kMinJoinChainParts, desired)),
                         kMinJoinChainParts, max_parts);
  const size_t write_io = std::clamp<size_t>(
      std::bit_floor(std::max<size_t>(min_io, io_pool / num_parts)), min_io,
      kBlock);
  const size_t read_io = std::clamp<size_t>(
      std::bit_floor(std::max<size_t>(min_io, (op_budget / 4) / w)), min_io,
      kBlock);
  *num_parts_out = num_parts;
  *write_io_buf_out = write_io;
  *read_io_buf_out = read_io;
}

[[nodiscard]] bool AllowsJoinChainProbeRf(
    const OocHashJoinSpec& spec) noexcept {
  if (spec.bypass_optional_rf || !spec.dynamic_filter ||
      spec.left_cols.empty() ||
      spec.left_cols.size() != spec.right_cols.size()) {
    return false;
  }
  if (std::ranges::any_of(spec.key_null_safe,
                          [](bool ns) noexcept { return ns; })) {
    return false;
  }
  return spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
         (spec.kind == JoinKind::kAnti && spec.build_left) ||
         (spec.kind == JoinKind::kRightOuter && !spec.build_left) ||
         (spec.kind == JoinKind::kLeftOuter && spec.build_left);
}

[[nodiscard]] bool IsJoinChainIntRfType(ValueType vt) noexcept {
  return vt == ValueType::kInt64 || vt == ValueType::kDate ||
         vt == ValueType::kTime;
}

// Returns 0 if no NULL keys are possible, 2 if every row has a NULL key, or 1
// when a per-row NULL check is required.
[[nodiscard]] uint8_t ClassifyChainKeyNulls(
    const TileView& tile, std::span<const PartitionKeyColumn> spec) noexcept {
  bool per_row = tile.HasSelection();
  for (const auto& key : spec) {
    const TileColumnView& col = tile.Col(key.slot);
    if ((col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
        col.phys_type.kind == PhysTypeKind::kNull ||
        (col.encoding == TileEncoding::kConst && col.const_is_null)) {
      return 2;
    }
    if (col.HasNulls()) per_row = true;
  }
  return per_row ? 1 : 0;
}

[[nodiscard]] bool ChainRowHasNullKey(const TileView& tile,
                                      std::span<const PartitionKeyColumn> spec,
                                      uint32_t logical_row,
                                      const uint32_t* sel) noexcept {
  const uint32_t pr = sel != nullptr ? sel[logical_row] : logical_row;
  if (pr == kNullRowIndex) return true;
  for (const auto& key : spec) {
    const TileColumnView& col = tile.Col(key.slot);
    if (col.HasNulls() && col.IsNullPhysical(pr)) return true;
  }
  return false;
}

[[nodiscard]] Status EncodeFramedChainTile(const TileView& tile,
                                           std::string* buf) {
  if (buf == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null buffer in EncodeFramedChainTile");
  }
  if (!tile.Valid()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid TileView in EncodeFramedChainTile");
  }
  for (const TileColumnView& col : tile.Columns()) {
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kToken) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unresolved kRowRef/kToken column in "
                         "EncodeFramedChainTile");
    }
  }
  return RunAllocSafe(
      [&]() -> Status {
        buf->clear();
        buf->resize(sizeof(uint32_t));
        RETURN_IF_FAIL(EncodeTile(tile, buf));
        const size_t payload_bytes = buf->size() - sizeof(uint32_t);
        if (payload_bytes == 0 ||
            payload_bytes > std::numeric_limits<uint32_t>::max()) {
          return StatusError(StatusCode::kTooBigData,
                             "DataChunk spill frame exceeds uint32_t");
        }
        const auto frame_len = static_cast<uint32_t>(payload_bytes);
        std::memcpy(buf->data(), &frame_len, sizeof(uint32_t));
        return Status::kSuccess;
      },
      "EncodeFramedChainTile out of memory", StatusCode::kTooBigData);
}

struct ChainStagedSlice {
  TileView tile;
  size_t est_bytes{0};
};

// Grant-accounted per-bucket columnar staging buffer used to coalesce tiny
// scattered slices into 512..1024-row spill frames. `arena` is declared before
// `chunks` so TileViews are destroyed before their backing slabs.
struct ChainBucketStage {
  std::optional<TileArena> arena;
  std::vector<ChainStagedSlice> chunks;
  size_t col_count{0};
  uint32_t rows{0};
  size_t est_bytes{0};
  size_t charged_bytes{0};

  [[nodiscard]] bool Empty() const noexcept { return chunks.empty(); }
  [[nodiscard]] bool ShouldFlush(size_t per_bucket_cap) const noexcept {
    return rows >= kChainStageMaxRows ||
           (rows >= kChainStageFlushMinRows &&
            est_bytes >= per_bucket_cap / 2) ||
           est_bytes >= per_bucket_cap || chunks.size() >= kChainStageMaxChunks;
  }

  void Clear() noexcept {
    std::vector<ChainStagedSlice>().swap(chunks);
    if (arena.has_value()) {
      arena->ReleaseAll();
      arena.reset();
    }
    col_count = 0;
    rows = 0;
    est_bytes = 0;
    charged_bytes = 0;
  }

  void ResetForReuse(size_t retain_cap) noexcept {
    chunks.clear();
    rows = 0;
    est_bytes = 0;
    col_count = 0;
    if (!arena.has_value() || retain_cap == 0 ||
        arena->CapacityBytes() > retain_cap) {
      if (arena.has_value()) {
        arena->ReleaseAll();
        arena.reset();
      }
      charged_bytes = 0;
      return;
    }
    arena->Reset();
    charged_bytes = arena->CapacityBytes();
  }
};

[[nodiscard]] bool TryAppendChainSlice(ChainBucketStage* stage,
                                       QueryMemoryGrant* grant,
                                       const TileView& raw_tile,
                                       std::span<const uint32_t> phys_rows,
                                       size_t est_bytes,
                                       size_t per_bucket_cap) noexcept {
  if (!stage || per_bucket_cap == 0 || phys_rows.empty() ||
      (grant != nullptr && grant->SpillRequested())) {
    return false;
  }
  if (!stage->arena.has_value()) {
    const size_t init_slab = std::clamp<size_t>(
        std::max<size_t>(est_bytes, std::min<size_t>(4096, per_bucket_cap)),
        kTileAlignBytes, per_bucket_cap);
    stage->arena.emplace(grant, TileArenaBilling::kGrantOrGlobal, init_slab);
  }
  const TileArena::Watermark mark = stage->arena->Mark();
  TileBuilder tb;
  TileView chunk;
  const Status st = RunAllocSafe(
      [&]() -> Status {
        tb.ResetFromColumns(*stage->arena, raw_tile.Columns(),
                            static_cast<uint32_t>(phys_rows.size()),
                            /*keep_positions=*/raw_tile.HasPositions(),
                            /*exact_capacity=*/true);
        RETURN_IF_FAIL(tb.AppendGather(raw_tile, phys_rows, std::nullopt,
                                       /*copy_strings=*/true));
        RETURN_IF_FAIL(tb.Finish(&chunk));
        ReserveGeometric(stage->chunks, 1);
        stage->chunks.push_back(ChainStagedSlice{
            .tile = std::move(chunk),
            .est_bytes = est_bytes,
        });
        return Status::kSuccess;
      },
      "JoinPartitionChainSource tile stage append failed",
      StatusCode::kMemoryLimitExceeded);
  if (!st.ok()) {
    tb.Abort();
    stage->arena->Rewind(mark);
    if (stage->Empty()) {
      stage->Clear();
    } else {
      stage->charged_bytes = stage->arena->CapacityBytes();
    }
    return false;
  }
  stage->col_count = raw_tile.ColumnCount();
  stage->rows += static_cast<uint32_t>(phys_rows.size());
  stage->est_bytes += est_bytes;
  stage->charged_bytes = stage->arena->CapacityBytes();
  return true;
}

template <typename EmitFn>
[[nodiscard]] Status EmitCoalescedChainStage(ChainBucketStage* stage,
                                             QueryMemoryGrant* grant,
                                             size_t max_frame_bytes,
                                             EmitFn&& emit_tile) {
  if (!stage || stage->Empty()) return Status::kSuccess;
  if (stage->chunks.size() == 1) {
    return emit_tile(stage->chunks[0].tile, stage->chunks[0].est_bytes);
  }
  std::array<uint32_t, kDefaultVectorSize> identity{};
  for (uint32_t i = 0; i < stage->rows && i < kDefaultVectorSize; ++i) {
    identity[i] = i;
  }
  if (stage->rows <= kDefaultVectorSize) {
    const size_t init_slab = std::clamp<size_t>(
        std::max<size_t>(stage->est_bytes, kTileAlignBytes), kTileAlignBytes,
        std::min<size_t>(std::max<size_t>(max_frame_bytes, kTileAlignBytes),
                         TileArena::kMaxGrowthSlabBytes));
    bool keep_pos = false;
    for (const auto& c : stage->chunks) {
      if (c.tile.HasPositions()) {
        keep_pos = true;
        break;
      }
    }
    TileArena flush_arena(grant, TileArenaBilling::kGrantOrGlobal, init_slab);
    TileBuilder tb;
    TileView dense;
    const Status coalesce_st = RunAllocSafe(
        [&]() -> Status {
          tb.ResetFromColumns(flush_arena, stage->chunks[0].tile.Columns(),
                              stage->rows, keep_pos, /*exact_capacity=*/true);
          for (const auto& c : stage->chunks) {
            RETURN_IF_FAIL(tb.AppendGather(
                c.tile,
                std::span<const uint32_t>(identity.data(), c.tile.Size()),
                std::nullopt, /*copy_strings=*/false));
          }
          return tb.Finish(&dense);
        },
        "JoinPartitionChainSource tile stage coalesce failed",
        StatusCode::kMemoryLimitExceeded);
    if (coalesce_st.ok()) {
      const Status emit_st = emit_tile(dense, stage->est_bytes);
      dense.Reset();
      flush_arena.ReleaseAll();
      return emit_st;
    }
    tb.Abort();
    dense.Reset();
    flush_arena.ReleaseAll();
  }
  for (const auto& c : stage->chunks) {
    RETURN_IF_FAIL(emit_tile(c.tile, c.est_bytes));
  }
  return Status::kSuccess;
}

[[nodiscard]] bool IsAllowedChainStageOp(const PipelineOperator* op) noexcept {
  if (op == nullptr) return false;
  if (op->IsPassThrough()) return true;
  if (!op->IsRowPreserving() || !op->IsParallelSafe()) return false;
  return dynamic_cast<const ProjectOp*>(op) != nullptr ||
         dynamic_cast<const RenameOp*>(op) != nullptr;
}

[[nodiscard]] Status ApplyChainStageOps(
    PipelineContext* ctx,
    std::span<const std::shared_ptr<PipelineOperator>> ops, TileArena& arena,
    TileView* batch, TileView* scratch, const TileView** cur_out,
    bool* exhausted) {
  const TileView* cur = batch;
  for (size_t i = 0; i < ops.size(); ++i) {
    TileView* dst = (cur == batch) ? scratch : batch;
    bool passed = false;
    RETURN_IF_FAIL(ops[i]->ProcessTilePassThrough(ctx, *cur, arena, dst,
                                                  exhausted, &passed));
    if (!passed) cur = dst;
    ops[i]->RecordObservedRows(cur->Size());
    if (*exhausted || cur->Empty()) break;
  }
  *cur_out = cur;
  return Status::kSuccess;
}

// L12 PartitionWiseStageChain runtime source. Seals the partitioned input
// stream via RecursivePartitioner (with parallel per-worker partitioning,
// recursive skew splitting, and fallback) before running non-empty partitions
// concurrently across lanes via dynamic work-stealing and releasing each
// partition's state via R10 before claiming the next partition.
class PartitionWiseChainSource final : public PipelineSource {
 public:
  PartitionWiseChainSource(
      std::shared_ptr<const PipelinePartitionChain> chain,
      std::shared_ptr<PipelineSource> input_source,
      std::vector<std::shared_ptr<PipelineOperator>> ops,
      std::vector<std::vector<std::shared_ptr<PipelineOperator>>> stage_ops =
          {})
      : chain_(std::move(chain)),
        input_source_(std::move(input_source)),
        input_ops_(std::move(ops)),
        stage_ops_(std::move(stage_ops)),
        estimated_rows_(input_source_ ? input_source_->EstimatedRowCount()
                                      : std::nullopt) {
    stage_ops_parallel_safe_ = std::ranges::all_of(
        stage_ops_,
        [](const auto& sops) { return AllChainOpsParallelSafe(sops); });
  }

  ~PartitionWiseChainSource() override { ReleaseAll(); }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return chain_ != nullptr && !chain_->requires_global_order &&
           stage_ops_parallel_safe_;
  }

  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }

  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return estimated_rows_;
  }

  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    if (!SupportsParallelPull()) return size_t{1};
    if (opened_) return std::max<size_t>(1, groups_.size());
    if (chain_->partition_budget_bytes > 0 &&
        chain_->partition_budget_bytes < kMinPartitionWorkerBudgetBytes) {
      return size_t{1};
    }
    const size_t op_budget = ctx ? ctx->OperatorBudgetBytes() : 0;
    const size_t budget = chain_->partition_budget_bytes > 0
                              ? chain_->partition_budget_bytes
                              : op_budget;
    size_t cap = kMaxJoinChainParts;
    if (ctx && !ctx->grant.Unlimited() && budget > 0) {
      cap = std::min(cap,
                     std::max<size_t>(1, budget / kMinChainWorkerBudgetBytes));
    }
    return std::max<size_t>(1, ParallelWorkerCount(cap));
  }

  Status Open(PipelineContext* ctx) override {
    return OpenWithWorkers(ctx, 1, /*parallel=*/false);
  }

  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    if (!SupportsParallelPull()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "PartitionWiseChainSource cannot pull in parallel");
    }
    return OpenWithWorkers(ctx, std::max<size_t>(1, worker_count),
                           /*parallel=*/true);
  }

  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (worker_id >= lanes_.size() || !lanes_[worker_id]) return;
    WorkerLane& lane = *lanes_[worker_id];
    if (lane.released.exchange(1, std::memory_order_acq_rel) != 0) return;
    ReleaseLanePartition(lane);
    for (auto& ops : lane.stage_ops) {
      for (auto& op : ops) {
        if (op) op->ReleaseScratch();
      }
    }
    lane.stage_ops.clear();
  }

 private:
  struct PartitionGroup {
    size_t partition_id{0};
    std::vector<size_t> leaf_indices;
    uint64_t total_bytes{0};
    bool skew_fallback{false};
  };

  struct alignas(64) WorkerLane {
    std::shared_ptr<PipelineSource> active_source;
    std::vector<OpVec> stage_ops;
    bool has_live_partition{false};
    bool eof_counted{false};
    std::atomic<uint8_t> released{0};
  };

  Status OpenWithWorkers(PipelineContext* ctx, size_t worker_count,
                         bool parallel) {
    if (!fatal_error_.ok()) return fatal_error_;
    if (opened_) {
      if (parallel_opened_ == parallel) return Status::kSuccess;
      return StatusError(StatusCode::kInvalidArgument,
                         "PartitionWiseChainSource already opened in another "
                         "mode");
    }
    const Status st = OpenImpl(ctx, worker_count, parallel);
    if (!st.ok()) {
      fatal_error_ = st;
      ReleaseAll();
    }
    return st;
  }

  Status OpenImpl(PipelineContext* ctx, size_t worker_count, bool parallel) {
    if (!chain_ || !ctx || !input_source_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid PartitionWiseChainSource state");
    }
    if (!chain_->inputs_sealed) {
      return StatusError(StatusCode::kInvalidArgument,
                         "L12 partition chain inputs are not sealed (kReady)");
    }
    if (chain_->requires_global_order) {
      return StatusError(StatusCode::kInvalidArgument,
                         "L12 partition chain cannot satisfy global order");
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    for (const auto& ops : stage_ops_) {
      for (const auto& op : ops) {
        if (!IsAllowedChainStageOp(op.get())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "L12 partition chain disallowed stage operator");
        }
      }
    }

    const size_t op_budget = ctx->OperatorBudgetBytes();
    const size_t budget =
        chain_->partition_budget_bytes > 0
            ? chain_->partition_budget_bytes
            : (op_budget > 0 ? op_budget : (size_t{64} << 10));
    const size_t requested_part_dop =
        std::max<size_t>(worker_count, ctx->permitted_dop);
    size_t part_dop = 1;
    if (chain_->partition_budget_bytes == 0 ||
        chain_->partition_budget_bytes >= kMinPartitionWorkerBudgetBytes) {
      part_dop = ComputeChainStreamPartitionDop(ctx, input_source_.get(),
                                                input_ops_, requested_part_dop);
      if (budget > 0 && !ctx->grant.Unlimited()) {
        part_dop = std::min(
            part_dop,
            std::max<size_t>(1, budget / kMinPartitionWorkerBudgetBytes));
      }
    }

    const auto& key_spec = chain_->key_spec;
    auto validate_keys = [&](const TileView& tile) -> Status {
      for (const auto& key : key_spec) {
        if (key.slot >= tile.ColumnCount()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "L12 partition key slot out of range");
        }
      }
      return Status::kSuccess;
    };

    leaves_ = PartitionLeafSet(&ctx->spill_store);
    groups_.clear();
    uint64_t total_input_rows = 0;

    if (part_dop > 1) {
      const uint32_t fanout_bits = ComputePartitionWiseFanoutBits(
          budget, part_dop, chain_->estimated_working_set_bytes);
      const size_t fanout = size_t{1} << fanout_bits;
      const size_t worker_budget =
          budget > 0 ? std::max<size_t>(size_t{64} << 10, budget / part_dop)
                     : 0;
      RETURN_IF_FAIL(input_source_->OpenParallel(ctx, part_dop));
      const auto release_in_fn = [&]() noexcept {
        if (input_source_) {
          for (size_t w = 0; w < part_dop; ++w) {
            input_source_->ReleaseParallelWorker(w);
          }
        }
      };
      ScopeExit release_in(release_in_fn);
      ASSIGN_OR_RETURN(std::vector<OpVec>, worker_ops,
                       BuildWorkerOpChains(ctx, input_ops_, part_dop));
      const auto release_wops_fn = [&]() noexcept {
        for (auto& v : worker_ops) {
          for (auto& op : v) {
            if (op) op->ReleaseScratch();
          }
        }
      };
      ScopeExit release_wops(release_wops_fn);
      input_source_->MarkObservedStarted();
      for (const auto& op : input_ops_) op->MarkObservedStarted();

      std::vector<PartitionLeafSet> worker_leaves(part_dop);
      std::atomic<bool> any_exhausted{false};
      std::atomic<uint64_t> observed_rows{0};

      const Status par_st = RunScopedParallelBranches(
          ctx, part_dop, "PartitionWiseChainSource partition worker failed",
          [&](size_t w) -> Status {
            // Parallel workers merge leaves back by `root_bucket` below, so
            // disable per-worker recursive sub-splits (`max_depth = 0`) to
            // avoid wasted split I/O and propagate `skew_fallback` from the
            // merged bucket size.
            RecursivePartitioner::Options opts{
                .spill_store = &ctx->spill_store,
                .memory_budget_bytes = worker_budget,
                .grant = &ctx->grant,
                .max_depth = 0,
                .force_spill = true,
                .fixed_root_fanout_bits = fanout_bits,
                .initial_bit_offset = 0,
                .producer_id = static_cast<uint32_t>(w),
                .report_skew_fallback_telemetry = false,
            };
            RecursivePartitioner partitioner(
                opts,
                RecursivePartitioner::TileHashFn(
                    [&key_spec](const TileView& tile, uint64_t* out_hashes) {
                      HashPartitionKeyTile(tile, key_spec, out_hashes);
                    }));
            TileArena pull_arena = MakePipelineWireArena();
            TileView batch;
            TileView scratch;
            bool exhausted = false;
            Status st = Status::kSuccess;
            while (!exhausted) {
              st = ctx->CheckCancelled();
              if (!st.ok()) break;
              batch.Reset();
              scratch.Reset();
              pull_arena.Reset();
              StatusOr<bool> more = input_source_->NextTileParallel(
                  ctx, w, pull_arena, &batch, kDefaultVectorSize);
              if (!more.HasValue()) {
                st = more.GetStatus();
                break;
              }
              if (!more.Value()) break;
              input_source_->RecordObservedRows(batch.Size());
              if (batch.Empty()) continue;
              const TileView* cur = &batch;
              if (!worker_ops[w].empty()) {
                st = ApplyChainStageOps(ctx, worker_ops[w], pull_arena, &batch,
                                        &scratch, &cur, &exhausted);
                if (!st.ok()) break;
              }
              if (!cur->Empty()) {
                st = validate_keys(*cur);
                if (!st.ok()) break;
                observed_rows.fetch_add(cur->Size(), std::memory_order_relaxed);
                st = partitioner.AddTile(*cur);
                if (!st.ok()) break;
              }
            }
            if (exhausted) {
              any_exhausted.store(true, std::memory_order_relaxed);
            }
            batch.Reset();
            scratch.Reset();
            pull_arena.ReleaseAll();
            for (auto& op : worker_ops[w]) {
              if (op) op->ReleaseScratch();
            }
            RETURN_IF_FAIL(st);
            RETURN_IF_FAIL(partitioner.FlushStagedTiles());
            worker_leaves[w] = PartitionLeafSet(&ctx->spill_store);
            const Status fin_st = partitioner.Finalize(&worker_leaves[w]);
            if (!fin_st.ok()) {
              worker_leaves[w].DropAll();
              return fin_st;
            }
            return Status::kSuccess;
          });
      if (!par_st.ok()) {
        for (auto& wl : worker_leaves) wl.DropAll();
        return par_st;
      }
      if (!any_exhausted.load(std::memory_order_relaxed)) {
        input_source_->MarkObservedComplete();
        for (const auto& op : input_ops_) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
      release_wops.Release();
      release_wops_fn();
      release_in.Release();
      release_in_fn();
      for (const auto& op : input_ops_) op->ReleaseScratch();
      input_ops_.clear();
      input_source_.reset();
      total_input_rows = observed_rows.load(std::memory_order_relaxed);

      for (size_t w = 0; w < part_dop; ++w) {
        RETURN_IF_FAIL(leaves_.AdoptFrom(std::move(worker_leaves[w])));
      }
      std::vector<PartitionGroup> buckets(fanout);
      for (size_t b = 0; b < fanout; ++b) buckets[b].partition_id = b;
      for (size_t i = 0; i < leaves_.leaves.size(); ++i) {
        const auto& leaf = leaves_.leaves[i];
        if (leaf.row_count == 0) {
          leaves_.DropLeaf(i);
          continue;
        }
        if (!leaf.has_root_bucket || leaf.root_bucket >= fanout) {
          leaves_.DropAll();
          return StatusError(StatusCode::kRuntimeError,
                             "L12 parallel partition leaf missing root bucket");
        }
        PartitionGroup& g = buckets[leaf.root_bucket];
        g.leaf_indices.push_back(i);
        g.total_bytes += leaf.estimated_bytes;
      }
      uint64_t merged_skew_fallbacks = 0;
      for (size_t b = 0; b < fanout; ++b) {
        PartitionGroup& g = buckets[b];
        if (g.leaf_indices.empty()) continue;
        g.skew_fallback = (budget > 0 && g.total_bytes > budget);
        if (g.skew_fallback) {
          ProcessMemoryBudget::Global().RecordSkewFallback();
          ++merged_skew_fallbacks;
        }
        groups_.push_back(std::move(g));
      }
      if (chain_->telemetry && merged_skew_fallbacks > 0) {
        chain_->telemetry->skew_fallbacks.fetch_add(merged_skew_fallbacks,
                                                    std::memory_order_relaxed);
      }
      std::sort(groups_.begin(), groups_.end(),
                [](const PartitionGroup& a, const PartitionGroup& b) noexcept {
                  return a.total_bytes > b.total_bytes;
                });
    } else {
      uint32_t fixed_bits = 0;
      if (chain_->partition_budget_bytes == 0 && budget >= (size_t{16} << 20) &&
          chain_->estimated_working_set_bytes > ChainSatMul(budget / 2, 64)) {
        fixed_bits = ComputePartitionWiseFanoutBits(
            budget, 1, chain_->estimated_working_set_bytes);
      }
      RecursivePartitioner::Options opts{
          .spill_store = &ctx->spill_store,
          .memory_budget_bytes = budget,
          .grant = &ctx->grant,
          .max_depth = chain_->max_depth,
          .force_spill = chain_->force_spill,
          .fixed_root_fanout_bits = fixed_bits,
      };
      RecursivePartitioner partitioner(
          opts, RecursivePartitioner::TileHashFn(
                    [&key_spec](const TileView& tile, uint64_t* out_hashes) {
                      HashPartitionKeyTile(tile, key_spec, out_hashes);
                    }));

      RETURN_IF_FAIL(input_source_->Open(ctx));
      for (const auto& op : input_ops_) {
        RETURN_IF_FAIL(op->Open(ctx));
      }
      TileArena pull_arena = MakePipelineWireArena();
      TileView batch;
      TileView scratch;
      bool exhausted = false;
      input_source_->MarkObservedStarted();
      for (const auto& op : input_ops_) op->MarkObservedStarted();
      while (!exhausted) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        batch.Reset();
        scratch.Reset();
        pull_arena.Reset();
        ASSIGN_OR_RETURN(bool, more,
                         input_source_->NextTile(ctx, pull_arena, &batch,
                                                 kDefaultVectorSize));
        if (!more) break;
        input_source_->RecordObservedRows(batch.Size());
        if (batch.Empty()) continue;
        const TileView* cur = &batch;
        if (!input_ops_.empty()) {
          RETURN_IF_FAIL(ApplyChainStageOps(ctx, input_ops_, pull_arena, &batch,
                                            &scratch, &cur, &exhausted));
        }
        if (!cur->Empty()) {
          RETURN_IF_FAIL(validate_keys(*cur));
          total_input_rows += cur->Size();
          RETURN_IF_FAIL(partitioner.AddTile(*cur));
        }
      }
      if (!exhausted) {
        input_source_->MarkObservedComplete();
        for (const auto& op : input_ops_) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
      batch.Reset();
      scratch.Reset();
      pull_arena.ReleaseAll();
      for (const auto& op : input_ops_) op->ReleaseScratch();
      input_ops_.clear();
      input_source_.reset();

      const Status fin_st = partitioner.Finalize(&leaves_);
      if (!fin_st.ok()) {
        leaves_.DropAll();
        return fin_st;
      }
      if (chain_->telemetry) {
        uint64_t splits = 0;
        for (const auto& leaf : leaves_.leaves) {
          if (leaf.depth > 0) ++splits;
        }
        chain_->telemetry->skew_splits.fetch_add(splits,
                                                 std::memory_order_relaxed);
        chain_->telemetry->skew_fallbacks.fetch_add(
            partitioner.SkewFallbackCount(), std::memory_order_relaxed);
        UpdateMax(chain_->telemetry->max_depth_observed,
                  static_cast<uint64_t>(partitioner.MaxObservedDepth()));
      }
      groups_.reserve(leaves_.leaves.size());
      for (size_t i = 0; i < leaves_.leaves.size(); ++i) {
        const auto& leaf = leaves_.leaves[i];
        if (leaf.row_count == 0) {
          leaves_.DropLeaf(i);
          continue;
        }
        groups_.push_back(PartitionGroup{
            .partition_id = i,
            .leaf_indices = {i},
            .total_bytes = leaf.estimated_bytes,
            .skew_fallback = leaf.skew_fallback,
        });
      }
    }

    estimated_rows_ = total_input_rows;
    const size_t max_w = MaxParallelWorkers(ctx).value_or(worker_count);
    size_t lane_count =
        parallel
            ? std::clamp<size_t>(worker_count, 1, std::max<size_t>(1, max_w))
            : 1;
    lane_count = std::min(lane_count, std::max<size_t>(1, groups_.size()));
    lanes_.clear();
    lanes_.reserve(lane_count);
    for (size_t w = 0; w < lane_count; ++w) {
      auto lane = std::make_unique<WorkerLane>();
      lane->stage_ops.resize(stage_ops_.size());
      lanes_.push_back(std::move(lane));
    }
    if (lane_count == 1) {
      for (size_t s = 0; s < stage_ops_.size(); ++s) {
        for (const auto& op : stage_ops_[s]) {
          RETURN_IF_FAIL(op->Open(ctx));
          op->MarkObservedStarted();
        }
        lanes_[0]->stage_ops[s] = stage_ops_[s];
      }
    } else {
      for (size_t s = 0; s < stage_ops_.size(); ++s) {
        for (const auto& op : stage_ops_[s]) {
          op->MarkObservedStarted();
        }
        ASSIGN_OR_RETURN(std::vector<OpVec>, cloned,
                         BuildWorkerOpChains(ctx, stage_ops_[s], lane_count));
        for (size_t w = 0; w < lane_count; ++w) {
          lanes_[w]->stage_ops[s] = std::move(cloned[w]);
        }
      }
    }
    if (parallel) {
      retry_groups_.reserve(groups_.size());
    }
    next_group_.store(0, std::memory_order_release);
    active_lanes_.store(lane_count, std::memory_order_release);
    any_early_stop_.store(false, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lock(fatal_mu_);
      fatal_parallel_status_ = Status::kSuccess;
    }
    failed_.store(false, std::memory_order_release);
    opened_ = true;
    parallel_opened_ = parallel;
    return Status::kSuccess;
  }

 public:
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return NextTileForLane(ctx, 0, arena, out, max_rows, /*is_parallel=*/false);
  }

  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    if (!parallel_opened_) {
      out->Reset();
      return StatusError(StatusCode::kInvalidArgument,
                         "PartitionWiseChainSource parallel pull is not open");
    }
    return NextTileForLane(ctx, worker_id, arena, out, max_rows,
                           /*is_parallel=*/true);
  }

  [[nodiscard]] std::string Describe() const override {
    if (!chain_) return "PartitionWiseChain";
    std::ostringstream out;
    out << "PartitionWiseChain(stages=[" << chain_->stage_begin << ","
        << chain_->stage_end << "),keys=" << chain_->key_spec.size()
        << ",max_depth=" << chain_->max_depth;
    if (chain_->telemetry) {
      out << ",executed="
          << chain_->telemetry->partitions_executed.load(
                 std::memory_order_relaxed)
          << ",released="
          << chain_->telemetry->partitions_released.load(
                 std::memory_order_relaxed)
          << ",skew_fallbacks="
          << chain_->telemetry->skew_fallbacks.load(std::memory_order_relaxed);
    }
    out << ")";
    return out.str();
  }

 private:
  static void UpdateMax(std::atomic<uint64_t>& target,
                        uint64_t value) noexcept {
    uint64_t cur = target.load(std::memory_order_relaxed);
    while (cur < value &&
           !target.compare_exchange_weak(cur, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
  }

  void DropGroupLeaves(const PartitionGroup& group, bool is_parallel) noexcept {
    if (is_parallel) {
      std::lock_guard<std::mutex> lock(leaves_mu_);
      for (size_t idx : group.leaf_indices) {
        leaves_.DropLeaf(idx);
      }
    } else {
      for (size_t idx : group.leaf_indices) {
        leaves_.DropLeaf(idx);
      }
    }
  }

  std::optional<size_t> ClaimNextGroup(bool is_parallel) {
    if (is_parallel) {
      std::lock_guard<std::mutex> lock(retry_mu_);
      if (!retry_groups_.empty()) {
        const size_t g = retry_groups_.back();
        retry_groups_.pop_back();
        return g;
      }
    }
    const size_t g = next_group_.fetch_add(1, std::memory_order_acq_rel);
    if (g >= groups_.size()) return std::nullopt;
    return g;
  }

  void RecordParallelFatal(const Status& st) noexcept {
    {
      std::lock_guard<std::mutex> lock(fatal_mu_);
      if (fatal_parallel_status_.ok()) {
        fatal_parallel_status_ = st;
      }
    }
    failed_.store(true, std::memory_order_release);
  }

  [[nodiscard]] Status ParallelFatalStatus() noexcept {
    std::lock_guard<std::mutex> lock(fatal_mu_);
    return fatal_parallel_status_.ok()
               ? StatusError(StatusCode::kRuntimeError,
                             "PartitionWiseChainSource parallel pull failed")
               : fatal_parallel_status_;
  }

  void RequeueGroup(size_t g_idx) noexcept {
    try {
      std::lock_guard<std::mutex> lock(retry_mu_);
      retry_groups_.push_back(g_idx);
    } catch (...) {
      RecordParallelFatal(
          StatusError(StatusCode::kMemoryLimitExceeded,
                      "PartitionWiseChainSource failed to requeue partition"));
    }
  }

  void ReleaseLanePartition(WorkerLane& lane) noexcept {
    lane.active_source.reset();
    if (!lane.has_live_partition) return;
    lane.has_live_partition = false;
    live_partitions_.fetch_sub(1, std::memory_order_relaxed);
    if (chain_ && chain_->telemetry) {
      chain_->telemetry->partitions_released.fetch_add(
          1, std::memory_order_relaxed);
    }
  }

  void ReleaseAll() noexcept {
    for (size_t w = 0; w < lanes_.size(); ++w) {
      ReleaseParallelWorker(w);
    }
    lanes_.clear();
    live_partitions_.store(0, std::memory_order_relaxed);
    groups_.clear();
    retry_groups_.clear();
    leaves_.DropAll();
    input_ops_.clear();
    for (auto& ops : stage_ops_) {
      for (auto& op : ops) {
        if (op) op->ReleaseScratch();
      }
    }
    stage_ops_.clear();
    input_source_.reset();
  }

  StatusOr<bool> NextTileForLane(PipelineContext* ctx, size_t worker_id,
                                 TileArena& arena, TileView* out,
                                 size_t max_rows, bool is_parallel) {
    out->Reset();
    if (!opened_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "PartitionWiseChainSource used before Open");
    }
    if (!is_parallel && !fatal_error_.ok()) {
      return fatal_error_;
    }
    if (worker_id >= lanes_.size() || !lanes_[worker_id]) {
      return false;
    }
    if (is_parallel && failed_.load(std::memory_order_acquire)) {
      ReleaseParallelWorker(worker_id);
      return ParallelFatalStatus();
    }
    WorkerLane& lane = *lanes_[worker_id];
    if (lane.released.load(std::memory_order_acquire) != 0) {
      return false;
    }
    std::optional<PipelineEvaluationContext> eval_ctx;
    std::optional<ScopedThreadEvaluationContext> eval_guard;
    if (is_parallel && ctx != nullptr && ctx->subquery_executor &&
        ActiveThreadEvaluationContext() == nullptr) {
      eval_ctx.emplace(ctx);
      eval_guard.emplace(&*eval_ctx);
    }
    auto handle_error = [&](const Status& st,
                            bool replayable) -> StatusOr<bool> {
      out->Reset();
      if (is_parallel) {
        if (!replayable || st.GetCode() != StatusCode::kMemoryLimitExceeded) {
          RecordParallelFatal(st);
          ReleaseParallelWorker(worker_id);
        }
        return st;
      }
      fatal_error_ = st;
      ReleaseAll();
      return st;
    };
    for (;;) {
      if (!lane.active_source) {
        if (is_parallel && failed_.load(std::memory_order_acquire)) {
          ReleaseParallelWorker(worker_id);
          return ParallelFatalStatus();
        }
        const Status open_st = OpenNextPartition(ctx, lane, is_parallel);
        if (!open_st.ok()) {
          return handle_error(open_st, /*replayable=*/true);
        }
        if (!lane.active_source) {
          if (is_parallel && max_rows > 0) ReleaseParallelWorker(worker_id);
          return false;
        }
      }
      if (const Status cancel_st = ctx->CheckCancelled(); !cancel_st.ok()) {
        return handle_error(cancel_st, /*replayable=*/false);
      }
      StatusOr<bool> more = RunExceptionSafe(
          [&]() -> StatusOr<bool> {
            return lane.active_source->NextTile(ctx, arena, out, max_rows);
          },
          "PartitionWiseChainSource pull failed");
      if (!more.HasValue()) {
        // Post-open partition sources cannot safely be replayed after cursor
        // advance (and their input leaves were already released on Open), so
        // record a sticky fatal status rather than letting retries turn into
        // silent truncation.
        return handle_error(more.GetStatus(), /*replayable=*/false);
      }
      if (!more.Value()) {
        ReleaseLanePartition(lane);
        continue;
      }
      if (!out->Empty()) return true;
    }
  }

  Status OpenNextPartition(PipelineContext* ctx, WorkerLane& lane,
                           bool is_parallel) {
    while (const std::optional<size_t> g_opt = ClaimNextGroup(is_parallel)) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      const size_t g_idx = *g_opt;
      const PartitionGroup& group = groups_[g_idx];
      if (group.leaf_indices.empty()) continue;
      const uint64_t live =
          live_partitions_.fetch_add(1, std::memory_order_relaxed) + 1;
      if (chain_->telemetry) {
        chain_->telemetry->partitions_executed.fetch_add(
            1, std::memory_order_relaxed);
        UpdateMax(chain_->telemetry->peak_live_partitions, live);
        UpdateMax(chain_->telemetry->peak_partition_bytes, group.total_bytes);
      }
      lane.has_live_partition = true;
      ctx->partition_chain_partitions.fetch_add(1, std::memory_order_relaxed);

      const size_t num_stages = chain_->stage_sinks.size();
      std::shared_ptr<PipelineSource> stage_src;
      const Status part_st = RunExceptionSafe(
          [&]() -> Status {
            for (size_t s = 0; s < num_stages; ++s) {
              StatusOr<std::shared_ptr<PipelineSink>> sink_or(nullptr);
              if (is_parallel) {
                std::lock_guard<std::mutex> lock(factory_mu_);
                sink_or = chain_->stage_sinks[s](ctx, group.partition_id,
                                                 group.skew_fallback);
              } else {
                sink_or = chain_->stage_sinks[s](ctx, group.partition_id,
                                                 group.skew_fallback);
              }
              if (!sink_or.HasValue()) return sink_or.GetStatus();
              std::shared_ptr<PipelineSink> sink = std::move(sink_or.Value());
              if (!sink) {
                return StatusError(StatusCode::kInvalidArgument,
                                   "L12 stage sink factory returned null");
              }
              RETURN_IF_FAIL(sink->Init(ctx, 1));
              if (group.skew_fallback) {
                RETURN_IF_FAIL(sink->OnSpillRequested(ctx));
              }
              if (s == 0) {
                for (size_t leaf_idx : group.leaf_indices) {
                  const Status leaf_st = RecursivePartitioner::ReadLeafTiles(
                      &ctx->spill_store, leaves_.leaves[leaf_idx],
                      [&](TileView&& tile) -> Status {
                        RETURN_IF_FAIL(ctx->CheckCancelled());
                        if (tile.Empty()) return Status::kSuccess;
                        RETURN_IF_FAIL(sink->ConsumeTile(ctx, 0, tile));
                        if (ctx->grant.SpillRequested()) {
                          tile.Reset();
                          RETURN_IF_FAIL(sink->OnSpillRequested(ctx));
                        }
                        return Status::kSuccess;
                      },
                      SpillStore::kBlockSize, &ctx->grant);
                  if (!is_parallel) {
                    // R10: drop input leaf p immediately after stage 0 consumes
                    // it.
                    leaves_.DropLeaf(leaf_idx);
                  }
                  RETURN_IF_FAIL(leaf_st);
                }
              } else {
                TileArena feed_arena = MakePipelineWireArena();
                TileView batch;
                TileView scratch;
                std::span<const std::shared_ptr<PipelineOperator>> ops;
                if (s < lane.stage_ops.size()) ops = lane.stage_ops[s];
                ScopeExit release_feed([&]() noexcept {
                  batch.Reset();
                  scratch.Reset();
                  feed_arena.ReleaseAll();
                  for (const auto& op : ops) {
                    if (op) op->ReleaseScratch();
                  }
                  // R10: release stage s - 1's finalized source before
                  // combining s.
                  stage_src.reset();
                });
                bool exhausted = false;
                while (!exhausted) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                  batch.Reset();
                  scratch.Reset();
                  feed_arena.Reset();
                  ASSIGN_OR_RETURN(bool, more,
                                   stage_src->NextTile(ctx, feed_arena, &batch,
                                                       kDefaultVectorSize));
                  if (!more) break;
                  if (batch.Empty()) continue;
                  const TileView* cur = &batch;
                  if (!ops.empty()) {
                    RETURN_IF_FAIL(ApplyChainStageOps(ctx, ops, feed_arena,
                                                      &batch, &scratch, &cur,
                                                      &exhausted));
                    if (exhausted) {
                      any_early_stop_.store(true, std::memory_order_release);
                    }
                  }
                  if (!cur->Empty()) {
                    RETURN_IF_FAIL(sink->ConsumeTile(ctx, 0, *cur));
                  }
                  if (ctx->grant.SpillRequested()) {
                    batch.Reset();
                    scratch.Reset();
                    feed_arena.ReleaseAll();
                    RETURN_IF_FAIL(sink->OnSpillRequested(ctx));
                  }
                }
              }
              RETURN_IF_FAIL(sink->Combine(ctx));
              StatusOr<std::shared_ptr<PipelineSource>> next_src_or =
                  sink->Finalize(ctx);
              // R10: destroy sink immediately once Finalize returns its source.
              sink.reset();
              if (!next_src_or.HasValue()) return next_src_or.GetStatus();
              std::shared_ptr<PipelineSource> next_src =
                  std::move(next_src_or.Value());
              if (!next_src) {
                return StatusError(StatusCode::kRuntimeError,
                                   "L12 chained stage Finalize returned null "
                                   "source");
              }
              RETURN_IF_FAIL(next_src->Open(ctx));
              if (s + 1 < num_stages) {
                stage_src = std::move(next_src);
              } else {
                if (is_parallel) {
                  DropGroupLeaves(group, /*is_parallel=*/true);
                }
                lane.active_source = std::move(next_src);
                return Status::kSuccess;
              }
            }
            return StatusError(StatusCode::kRuntimeError,
                               "L12 partition chain had no stage sinks");
          },
          "PartitionWiseChainSource open partition failed");
      if (part_st.ok() && lane.active_source) {
        return Status::kSuccess;
      }
      stage_src.reset();
      ReleaseLanePartition(lane);
      if (is_parallel &&
          part_st.GetCode() == StatusCode::kMemoryLimitExceeded) {
        // Keep spilled leaves intact so a post-reclaim retry can re-run
        // `g_idx`.
        RequeueGroup(g_idx);
      } else {
        DropGroupLeaves(group, is_parallel);
      }
      return part_st;
    }
    if (!lane.eof_counted) {
      lane.eof_counted = true;
      if (active_lanes_.fetch_sub(1, std::memory_order_acq_rel) == 1 &&
          !failed_.load(std::memory_order_acquire) &&
          !any_early_stop_.load(std::memory_order_acquire)) {
        for (const auto& ops : stage_ops_) {
          for (const auto& op : ops) {
            if (op) {
              op->MarkObservedComplete();
              op->OnInputDrained();
            }
          }
        }
      }
    }
    return Status::kSuccess;
  }

  std::shared_ptr<const PipelinePartitionChain> chain_;
  std::shared_ptr<PipelineSource> input_source_;
  std::vector<std::shared_ptr<PipelineOperator>> input_ops_;
  std::vector<std::vector<std::shared_ptr<PipelineOperator>>> stage_ops_;
  bool stage_ops_parallel_safe_{true};
  std::optional<uint64_t> estimated_rows_;
  PartitionLeafSet leaves_;
  std::vector<PartitionGroup> groups_;
  std::mutex leaves_mu_;
  std::mutex factory_mu_;
  std::mutex retry_mu_;
  std::vector<size_t> retry_groups_;
  std::atomic<size_t> next_group_{0};
  std::atomic<size_t> active_lanes_{0};
  std::atomic<bool> any_early_stop_{false};
  std::atomic<uint64_t> live_partitions_{0};
  std::mutex fatal_mu_;
  Status fatal_parallel_status_{Status::kSuccess};
  std::atomic<bool> failed_{false};
  bool opened_{false};
  bool parallel_opened_{false};
  Status fatal_error_{Status::kSuccess};
  std::vector<std::unique_ptr<WorkerLane>> lanes_;
};

// Reads a single columnar spill segment (L23) tile-by-tile, honoring arbitrary
// `max_rows` and releasing its read buffer immediately on EOF/destruction.
class TileSegmentReaderSource final : public PipelineSource {
 public:
  TileSegmentReaderSource(SpillStore* store, SpillSegmentId seg_id,
                          uint64_t row_count, uint64_t est_bytes, size_t io_buf)
      : store_(store),
        seg_id_(seg_id),
        row_count_(row_count),
        est_bytes_(est_bytes),
        io_buf_(io_buf) {}

  ~TileSegmentReaderSource() override {
    reader_.reset();
    leftover_.Reset();
    leftover_pos_ = 0;
    has_pending_frame_ = false;
    std::string().swap(scratch_);
  }

  [[nodiscard]] bool CanReset() const noexcept override {
    return store_ != nullptr && seg_id_ != kInvalidSpillSegmentId;
  }

  Status Reset(PipelineContext* ctx) override {
    reader_.reset();
    leftover_.Reset();
    leftover_pos_ = 0;
    has_pending_frame_ = false;
    std::string().swap(scratch_);
    eof_ = false;
    opened_ = false;
    return Open(ctx);
  }

  Status Open(PipelineContext* /*ctx*/) override {
    if (opened_) return Status::kSuccess;
    if (!store_ || seg_id_ == kInvalidSpillSegmentId) {
      opened_ = true;
      eof_ = true;
      return Status::kSuccess;
    }
    std::unique_ptr<SpillSegmentReader> rdr;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          rdr = std::make_unique<SpillSegmentReader>(store_, seg_id_, io_buf_);
          return Status::kSuccess;
        },
        "TileSegmentReaderSource reader allocation failed"));
    RETURN_IF_FAIL(rdr->Open());
    reader_ = std::move(rdr);
    opened_ = true;
    return Status::kSuccess;
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) return false;
    if (!leftover_.Empty()) {
      const uint32_t take = static_cast<uint32_t>(
          std::min<size_t>(max_rows, leftover_.Size() - leftover_pos_));
      const TileArena::Watermark mark = arena.Mark();
      const Status slice_st = RunAllocSafe(
          [&]() -> Status {
            *out = leftover_;
            return out->SliceInPlace(leftover_pos_, take, arena);
          },
          "TileSegmentReaderSource leftover slice out of memory");
      if (!slice_st.ok()) {
        out->Reset();
        arena.Rewind(mark);
        return slice_st;
      }
      leftover_pos_ += take;
      if (leftover_pos_ >= leftover_.Size()) {
        leftover_.Reset();
        leftover_pos_ = 0;
      }
      return true;
    }
    if (!has_pending_frame_ && (eof_ || !reader_)) return false;
    for (;;) {
      if (ctx != nullptr) RETURN_IF_FAIL(ctx->CheckCancelled());
      ASSIGN_OR_RETURN(bool, has_frame, EnsurePendingFrame());
      if (!has_frame) {
        out->Reset();
        return false;
      }
      if (max_rows >= kDefaultVectorSize) {
        const TileArena::Watermark mark = arena.Mark();
        std::string_view sv(scratch_);
        const Status dec_st =
            DecodeTile(&sv, arena, out, {.populate_zone_maps = false});
        if (!dec_st.ok()) {
          out->Reset();
          arena.Rewind(mark);
          return dec_st;
        }
        if (!sv.empty()) {
          out->Reset();
          arena.Rewind(mark);
          return StatusError(StatusCode::kCorrupt,
                             "trailing unconsumed bytes in DataChunk spill "
                             "frame");
        }
        if (out->Empty()) {
          has_pending_frame_ = false;
          continue;
        }
        if (out->Size() <= max_rows) {
          has_pending_frame_ = false;
          return true;
        }
        TileView cloned;
        const Status pin_st =
            CloneTileToPinned(*out, &cloned, ctx ? &ctx->grant : nullptr);
        if (!pin_st.ok()) {
          out->Reset();
          arena.Rewind(mark);
          return pin_st;
        }
        const uint32_t take = static_cast<uint32_t>(max_rows);
        const Status slice_st = RunAllocSafe(
            [&]() -> Status {
              *out = cloned;
              return out->SliceInPlace(0, take, arena);
            },
            "TileSegmentReaderSource slice out of memory");
        if (!slice_st.ok()) {
          out->Reset();
          arena.Rewind(mark);
          return slice_st;
        }
        leftover_ = std::move(cloned);
        leftover_pos_ = take;
        has_pending_frame_ = false;
        return true;
      }
      TileArena tmp = MakePipelineWireArena();
      TileView decoded;
      std::string_view sv(scratch_);
      const Status dec_st =
          DecodeTile(&sv, tmp, &decoded, {.populate_zone_maps = false});
      if (!dec_st.ok()) {
        decoded.Reset();
        tmp.ReleaseAll();
        return dec_st;
      }
      if (!sv.empty()) {
        decoded.Reset();
        tmp.ReleaseAll();
        return StatusError(StatusCode::kCorrupt,
                           "trailing unconsumed bytes in DataChunk spill "
                           "frame");
      }
      if (decoded.Empty()) {
        decoded.Reset();
        tmp.ReleaseAll();
        has_pending_frame_ = false;
        continue;
      }
      StatusOr<BufferPin> pin_or = tmp.FreezeToPin();
      if (!pin_or.HasValue()) {
        decoded.Reset();
        tmp.ReleaseAll();
        return pin_or.GetStatus();
      }
      if (pin_or.Value()) {
        const Status add_pin_st = RunAllocSafe(
            [&]() -> Status {
              decoded.AddPin(std::move(pin_or.Value()));
              return Status::kSuccess;
            },
            "TileSegmentReaderSource attach pin out of memory");
        if (!add_pin_st.ok()) {
          decoded.Reset();
          pin_or.Value().Reset();
          tmp.ReleaseAll();
          return add_pin_st;
        }
      }
      if (decoded.Size() <= max_rows) {
        *out = std::move(decoded);
        has_pending_frame_ = false;
        return true;
      }
      const uint32_t take = static_cast<uint32_t>(max_rows);
      const TileArena::Watermark mark = arena.Mark();
      const Status slice_st = RunAllocSafe(
          [&]() -> Status {
            *out = decoded;
            return out->SliceInPlace(0, take, arena);
          },
          "TileSegmentReaderSource slice out of memory");
      if (!slice_st.ok()) {
        out->Reset();
        arena.Rewind(mark);
        return slice_st;
      }
      leftover_ = std::move(decoded);
      leftover_pos_ = take;
      has_pending_frame_ = false;
      return true;
    }
  }

  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return row_count_;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    return est_bytes_;
  }
  [[nodiscard]] std::string Describe() const override {
    return "TileSegmentReader";
  }

 private:
  StatusOr<bool> EnsurePendingFrame() {
    if (has_pending_frame_) return true;
    if (eof_ || !reader_) return false;
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    RETURN_IF_FAIL(reader_->Open());
    if (reader_->Eof()) {
      eof_ = true;
      reader_.reset();
      std::string().swap(scratch_);
      return false;
    }
    const uint64_t frame_start = reader_->Offset();
    ScopeExit rewind_on_error([&]() noexcept {
      if (reader_) {
        (void)reader_->Seek(frame_start);
      }
      std::string().swap(scratch_);
    });
    uint32_t frame_bytes = 0;
    RETURN_IF_FAIL(reader_->ReadPod(&frame_bytes));
    if (frame_bytes == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid zero-length DataChunk spill frame");
    }
    if (frame_bytes > reader_->Remaining()) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated DataChunk spill frame");
    }
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          scratch_.resize(frame_bytes);
          return Status::kSuccess;
        },
        "TileSegmentReaderSource out of memory", StatusCode::kTooBigData));
    RETURN_IF_FAIL(reader_->ReadExact(scratch_.data(), frame_bytes));
    rewind_on_error.Release();
    has_pending_frame_ = true;
    return true;
  }

  SpillStore* store_{nullptr};
  SpillSegmentId seg_id_{kInvalidSpillSegmentId};
  uint64_t row_count_{0};
  uint64_t est_bytes_{0};
  size_t io_buf_{4096};
  std::unique_ptr<SpillSegmentReader> reader_;
  std::string scratch_;
  bool has_pending_frame_{false};
  TileView leftover_;
  uint32_t leftover_pos_{0};
  bool opened_{false};
  bool eof_{false};
};

// A4 (L12): Co-partitioned HashJoin -> ... -> HashJoin ->
// [GroupAgg/Distinct/Window] chain source (or root HashJoin -> ... -> HashJoin
// when `sink_factory` is null). Partitions every build stream and the leaf
// probe stream in parallel via SWC radix scatter with grant-accounted
// per-bucket tile staging into dynamically sized L23 columnar spill segments,
// preserves dynamic/runtime filter pushdown (and partition-hash bloom pruning)
// before scanning/spilling the probe stream, and executes partitions across
// parallel work-stealing lanes while releasing each partition's segments and
// state (R10) before claiming the next.
class JoinPartitionChainSource final : public PipelineSource {
 public:
  struct JoinStep {
    OocHashJoinSpec orig_spec;
    JoinOutputLayout orig_output_layout;
    bool orig_probe_may_promote_ci{false};
    std::shared_ptr<PipelineSource> build_source;
    std::vector<std::shared_ptr<PipelineOperator>> build_ops;
    // Step 0: ops applied while partitioning the leaf probe stream.
    // Step i > 0: ops applied between local_probe[i - 1] and local_probe[i].
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
    std::vector<PartitionKeyColumn> build_key_spec;
    size_t build_stage_id{0};
    bool has_throwing_build_ops{false};
    bool has_throwing_probe_ops{false};
    bool has_throwing_residual{false};
    std::vector<SpillSegmentId> build_segs;
    std::vector<uint64_t> build_counts;
    std::vector<uint64_t> build_bytes;
  };

  JoinPartitionChainSource(
      std::vector<JoinStep> steps, std::shared_ptr<PipelineSource> probe_source,
      std::vector<std::shared_ptr<PipelineOperator>> post_join_ops,
      std::vector<PartitionKeyColumn> probe_key_spec,
      PipelinePartitionChain::SinkFactory sink_factory, size_t probe_stage_id,
      std::shared_ptr<PipelinePartitionChain::Telemetry> telemetry,
      size_t estimated_build_bytes = 0, size_t estimated_ws_bytes = 0)
      : steps_(std::move(steps)),
        probe_source_(std::move(probe_source)),
        post_join_ops_(std::move(post_join_ops)),
        probe_key_spec_(std::move(probe_key_spec)),
        sink_factory_(std::move(sink_factory)),
        probe_stage_id_(probe_stage_id),
        telemetry_(std::move(telemetry)),
        estimated_build_bytes_(estimated_build_bytes),
        estimated_ws_bytes_(estimated_ws_bytes) {
    exec_ops_parallel_safe_ = AllChainOpsParallelSafe(post_join_ops_);
    for (size_t i = 1; i < steps_.size(); ++i) {
      exec_ops_parallel_safe_ = exec_ops_parallel_safe_ &&
                                AllChainOpsParallelSafe(steps_[i].probe_ops);
    }
    std::optional<uint64_t> max_rows =
        probe_source_ ? probe_source_->EstimatedRowCount() : std::nullopt;
    for (const auto& step : steps_) {
      if (step.build_source) {
        if (const auto br = step.build_source->EstimatedRowCount();
            br.has_value()) {
          max_rows = max_rows.has_value() ? std::max(*max_rows, *br) : *br;
        }
      }
    }
    estimated_rows_ = max_rows;
  }

  ~JoinPartitionChainSource() override { ReleaseAll(); }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return !steps_.empty() && exec_ops_parallel_safe_;
  }

  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }

  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return estimated_rows_;
  }

  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    if (!SupportsParallelPull()) return size_t{1};
    size_t cap = opened_ ? std::max<size_t>(1, num_parts_) : kMaxJoinChainParts;
    const size_t op_budget = ctx ? ctx->OperatorBudgetBytes() : 0;
    if (ctx && !ctx->grant.Unlimited() && op_budget > 0) {
      const size_t per_worker_min = (steps_.size() > 1 || sink_factory_)
                                        ? kMinChainWorkerBudgetBytes
                                        : (size_t{64} << 10);
      cap = std::min(cap, std::max<size_t>(1, op_budget / per_worker_min));
    }
    return std::max<size_t>(1, ParallelWorkerCount(cap));
  }

  Status Open(PipelineContext* ctx) override {
    return OpenWithWorkers(ctx, 1, /*parallel=*/false);
  }

  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    if (!SupportsParallelPull()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "JoinPartitionChainSource cannot pull in parallel");
    }
    return OpenWithWorkers(ctx, std::max<size_t>(1, worker_count),
                           /*parallel=*/true);
  }

  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (worker_id >= lanes_.size() || !lanes_[worker_id]) return;
    WorkerLane& lane = *lanes_[worker_id];
    if (lane.released.exchange(1, std::memory_order_acq_rel) != 0) return;
    ReleaseLanePartition(lane);
    for (auto& ops : lane.step_probe_ops) {
      for (auto& op : ops) {
        if (op) op->ReleaseScratch();
      }
    }
    lane.step_probe_ops.clear();
    for (auto& op : lane.post_join_ops) {
      if (op) op->ReleaseScratch();
    }
    lane.post_join_ops.clear();
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return NextTileForLane(ctx, 0, arena, out, max_rows, /*is_parallel=*/false);
  }

  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    if (!parallel_opened_) {
      out->Reset();
      return StatusError(StatusCode::kInvalidArgument,
                         "JoinPartitionChainSource parallel pull is not open");
    }
    return NextTileForLane(ctx, worker_id, arena, out, max_rows,
                           /*is_parallel=*/true);
  }

  [[nodiscard]] std::string Describe() const override {
    std::ostringstream out;
    out << "JoinPartitionChain(stages=[";
    for (const auto& step : steps_) {
      out << step.build_stage_id << ",";
    }
    out << probe_stage_id_ << "],parts=" << num_parts_
        << ",keys=" << probe_key_spec_.size();
    if (telemetry_) {
      out << ",executed="
          << telemetry_->partitions_executed.load(std::memory_order_relaxed)
          << ",released="
          << telemetry_->partitions_released.load(std::memory_order_relaxed);
    }
    out << ")";
    return out.str();
  }

 private:
  struct alignas(64) WorkerLane {
    std::shared_ptr<PipelineSource> active_source;
    std::vector<std::shared_ptr<OocHashJoinContext>> active_local_jcs;
    std::optional<size_t> active_probe_part;
    // Pinned tile retained across retryable post-join operator OOMs so a
    // parallel retry replays it without losing rows.
    TileView pending_post_batch;
    // Indexed by step i (only i >= 1 populated).
    std::vector<OpVec> step_probe_ops;
    OpVec post_join_ops;
    bool has_live_partition{false};
    bool eof_counted{false};
    std::atomic<uint8_t> released{0};
  };

  struct KeyRfTarget {
    std::shared_ptr<PipelineSource> target;
    slot_t probe_col{0};
    ValueType probe_type{ValueType::kNull};
    bool is_primary{false};
    bool allow_attach{true};
  };

  struct KeyRfSpec {
    size_t key_index{0};
    slot_t build_col{0};
    ValueType type{ValueType::kNull};
    bool is_unsigned{false};
    size_t small_key_cap{0};
    size_t bloom_expected_keys{0};
    size_t bloom_per_worker_bytes{0};
    std::vector<KeyRfTarget> targets;
  };

  struct WorkerKeyRfState {
    bool has_minmax{false};
    int64_t lo{0};
    int64_t hi{0};
    uint64_t non_null_count{0};
    bool saw_null{false};
    bool overflowed{false};
    bool bloom_failed{false};
    bool incompatible{false};
    std::vector<int64_t> small_keys;
    std::unique_ptr<BlockedBloomRuntimeFilter> bloom;
  };

  struct StepRfCollector {
    std::vector<KeyRfSpec> keys;
    bool collect_partition_bloom{false};
    size_t part_bloom_expected_keys{0};
    size_t part_bloom_per_worker_bytes{0};
    uint64_t join_resource_id{0};
    std::vector<std::vector<WorkerKeyRfState>> worker_keys;
    std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>> worker_part_blooms;
    std::vector<uint8_t> worker_part_bloom_failed;
    std::vector<uint64_t> worker_non_null_part_rows;

    void InitWorkers(size_t dop) {
      worker_keys.clear();
      worker_keys.resize(dop);
      for (size_t w = 0; w < dop; ++w) {
        worker_keys[w].resize(keys.size());
      }
      worker_part_blooms.clear();
      worker_part_blooms.resize(dop);
      worker_part_bloom_failed.assign(dop, 0);
      worker_non_null_part_rows.assign(dop, 0);
    }

    void ReleaseAll() noexcept {
      for (auto& wk : worker_keys) {
        for (auto& ks : wk) {
          std::vector<int64_t>().swap(ks.small_keys);
          ks.bloom.reset();
        }
      }
      worker_keys.clear();
      worker_part_blooms.clear();
      worker_part_bloom_failed.clear();
      worker_non_null_part_rows.clear();
    }
  };

  struct alignas(64) BucketOutput {
    std::mutex mu;
    std::unique_ptr<SpillSegmentWriter> writer;
    std::unique_ptr<ChainBucketStage> stage;
    uint64_t rows{0};
    uint64_t bytes{0};
    bool unreserved{false};
  };

  static void UpdateMax(std::atomic<uint64_t>& target,
                        uint64_t value) noexcept {
    uint64_t cur = target.load(std::memory_order_relaxed);
    while (cur < value &&
           !target.compare_exchange_weak(cur, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
  }

  Status OpenWithWorkers(PipelineContext* ctx, size_t worker_count,
                         bool parallel) {
    if (!fatal_error_.ok()) return fatal_error_;
    if (opened_) {
      if (parallel_opened_ == parallel) return Status::kSuccess;
      return StatusError(StatusCode::kInvalidArgument,
                         "JoinPartitionChainSource already opened in another "
                         "mode");
    }
    const Status st = OpenImpl(ctx, worker_count, parallel);
    if (!st.ok()) {
      fatal_error_ = st;
      ReleaseAll();
    }
    return st;
  }

  static void ObserveStepRfTile(PipelineContext* ctx, size_t worker_id,
                                const TileView& tile,
                                std::span<const PartitionKeyColumn> key_spec,
                                std::span<const uint64_t> hashes,
                                const uint32_t* base_sel, uint8_t null_class,
                                StepRfCollector* collector) noexcept {
    const uint32_t n = tile.Size();
    if (n == 0 || collector == nullptr) return;
    if (collector->collect_partition_bloom && null_class != 2) {
      auto& pb = collector->worker_part_blooms[worker_id];
      auto& failed = collector->worker_part_bloom_failed[worker_id];
      auto ensure_pb = [&]() noexcept -> bool {
        if (pb != nullptr) return true;
        if (failed != 0 || collector->part_bloom_per_worker_bytes < 64) {
          failed = 1;
          return false;
        }
        pb = BlockedBloomRuntimeFilter::CreateBudgeted(
            collector->part_bloom_expected_keys,
            collector->part_bloom_per_worker_bytes,
            ctx != nullptr ? &ctx->grant : nullptr, /*split_block=*/false);
        if (!pb) {
          failed = 1;
          return false;
        }
        return true;
      };
      if (null_class == 0) {
        collector->worker_non_null_part_rows[worker_id] += n;
        if (ensure_pb()) {
          for (uint32_t r = 0; r < n; ++r) {
            pb->InsertHash(hashes[r]);
          }
        }
      } else {
        uint64_t kept = 0;
        for (uint32_t r = 0; r < n; ++r) {
          if (ChainRowHasNullKey(tile, key_spec, r, base_sel)) continue;
          ++kept;
          if (ensure_pb()) pb->InsertHash(hashes[r]);
        }
        collector->worker_non_null_part_rows[worker_id] += kept;
      }
    }
    for (size_t ki = 0; ki < collector->keys.size(); ++ki) {
      const KeyRfSpec& ks = collector->keys[ki];
      WorkerKeyRfState& ws = collector->worker_keys[worker_id][ki];
      if (ws.incompatible) continue;
      if (ks.build_col >= tile.ColumnCount()) {
        ws.incompatible = true;
        continue;
      }
      const TileColumnView& col = tile.Col(ks.build_col);
      const bool all_null =
          (col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
          col.phys_type.kind == PhysTypeKind::kNull ||
          (col.encoding == TileEncoding::kConst && col.const_is_null);
      if (all_null) {
        ws.saw_null = true;
        continue;
      }
      const bool has_nulls = col.HasNulls();
      const bool boxed = col.is_heterogeneous || col.has_mixed_collation ||
                         col.is_json ||
                         col.phys_type.kind == PhysTypeKind::kBoxedValue;
      if (IsJoinChainIntRfType(ks.type)) {
        auto observe_int = [&](int64_t v) noexcept {
          ++ws.non_null_count;
          if (!ws.has_minmax) {
            ws.has_minmax = true;
            ws.lo = v;
            ws.hi = v;
          } else {
            ws.lo = std::min(ws.lo, v);
            ws.hi = std::max(ws.hi, v);
          }
          if (!ks.is_unsigned && !ws.overflowed) {
            if (ws.small_keys.size() < ks.small_key_cap) {
              try {
                ws.small_keys.push_back(v);
                return;
              } catch (...) {
              }
            }
            ws.overflowed = true;
            if (ks.bloom_per_worker_bytes >= 64) {
              ws.bloom = BlockedBloomRuntimeFilter::CreateBudgeted(
                  ks.bloom_expected_keys, ks.bloom_per_worker_bytes,
                  ctx != nullptr ? &ctx->grant : nullptr,
                  /*split_block=*/false);
              if (!ws.bloom) {
                ws.bloom_failed = true;
              } else {
                for (int64_t prev : ws.small_keys) ws.bloom->Insert(prev);
                ws.bloom->Insert(v);
              }
            } else {
              ws.bloom_failed = true;
            }
            std::vector<int64_t>().swap(ws.small_keys);
            return;
          }
          if (ks.is_unsigned && !ws.overflowed) {
            ws.overflowed = true;
            if (ks.bloom_per_worker_bytes >= 64) {
              ws.bloom = BlockedBloomRuntimeFilter::CreateBudgeted(
                  ks.bloom_expected_keys, ks.bloom_per_worker_bytes,
                  ctx != nullptr ? &ctx->grant : nullptr,
                  /*split_block=*/false);
              if (!ws.bloom) ws.bloom_failed = true;
            } else {
              ws.bloom_failed = true;
            }
          }
          if (ws.bloom && !ws.bloom_failed) {
            ws.bloom->Insert(v);
          }
        };
        if (boxed) {
          for (uint32_t r = 0; r < n; ++r) {
            const uint32_t pr = base_sel != nullptr ? base_sel[r] : r;
            if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
              ws.saw_null = true;
              continue;
            }
            const Value val = col.ValueAtPhysical(pr);
            if (val.IsNull()) {
              ws.saw_null = true;
              continue;
            }
            if (val.type != ks.type || (ks.type == ValueType::kInt64 &&
                                        val.IsUnsigned() != ks.is_unsigned)) {
              ws.incompatible = true;
              break;
            }
            observe_int(val.value.int_value);
          }
        } else if (col.logical_type != ks.type ||
                   (ks.type == ValueType::kInt64 &&
                    col.IsUnsigned() != ks.is_unsigned)) {
          ws.incompatible = true;
        } else {
          for (uint32_t r = 0; r < n; ++r) {
            const uint32_t pr = base_sel != nullptr ? base_sel[r] : r;
            if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
              ws.saw_null = true;
              continue;
            }
            observe_int(tile_detail::ReadIntPhysical(col, pr));
          }
        }
      } else if (ks.type == ValueType::kVarChar) {
        auto observe_str = [&](std::string_view sv) noexcept {
          ++ws.non_null_count;
          if (!ws.bloom && !ws.bloom_failed) {
            if (ks.bloom_per_worker_bytes >=
                BlockedBloomRuntimeFilter::kSplitBlockBytes) {
              ws.bloom = BlockedBloomRuntimeFilter::CreateBudgeted(
                  ks.bloom_expected_keys, ks.bloom_per_worker_bytes,
                  ctx != nullptr ? &ctx->grant : nullptr,
                  /*split_block=*/true);
            }
            if (!ws.bloom) ws.bloom_failed = true;
          }
          if (ws.bloom && !ws.bloom_failed) {
            ws.bloom->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
                sv, /*case_insensitive=*/true));
          }
        };
        if (boxed) {
          for (uint32_t r = 0; r < n; ++r) {
            const uint32_t pr = base_sel != nullptr ? base_sel[r] : r;
            if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
              ws.saw_null = true;
              continue;
            }
            const Value val = col.ValueAtPhysical(pr);
            if (val.IsNull()) {
              ws.saw_null = true;
              continue;
            }
            if (val.type != ValueType::kVarChar) {
              ws.incompatible = true;
              break;
            }
            observe_str(val.AsStringView());
          }
        } else if (col.logical_type != ValueType::kVarChar) {
          ws.incompatible = true;
        } else {
          for (uint32_t r = 0; r < n; ++r) {
            const uint32_t pr = base_sel != nullptr ? base_sel[r] : r;
            if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
              ws.saw_null = true;
              continue;
            }
            observe_str(tile_detail::ReadSlicePhysical(col, pr).View());
          }
        }
      }
    }
  }

  void FinalizeAndPublishStepRf(PipelineContext* ctx,
                                StepRfCollector* collector,
                                bool* reject_all_probe_out) noexcept {
    if (collector == nullptr) return;
    ScopeExit cleanup([&]() noexcept { collector->ReleaseAll(); });
    const size_t dop = collector->worker_part_blooms.size();
    if (collector->collect_partition_bloom) {
      uint64_t total_nn = 0;
      bool any_failed = false;
      std::unique_ptr<BlockedBloomRuntimeFilter> merged;
      for (size_t w = 0; w < dop; ++w) {
        total_nn += collector->worker_non_null_part_rows[w];
        if (collector->worker_part_bloom_failed[w] != 0) any_failed = true;
        if (collector->worker_part_blooms[w] != nullptr) {
          if (!any_failed) {
            if (!merged) {
              merged = std::move(collector->worker_part_blooms[w]);
            } else if (!merged->MergeOr(*collector->worker_part_blooms[w])) {
              any_failed = true;
              merged.reset();
            }
          }
          collector->worker_part_blooms[w].reset();
        }
      }
      if (total_nn == 0) {
        merged.reset();
        if (reject_all_probe_out != nullptr) *reject_all_probe_out = true;
      } else if (!any_failed && merged != nullptr &&
                 merged->FinalizeOrDisable(
                     BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
        try {
          probe_blooms_.push_back(std::move(merged));
        } catch (...) {
          merged.reset();
        }
      }
    }

    const bool enable_dynamic_bypass =
        !platform::EnvTruthy("TINYLAMB_DISABLE_RPT_DYNAMIC");
    for (size_t ki = 0; ki < collector->keys.size(); ++ki) {
      const KeyRfSpec& ks = collector->keys[ki];
      bool incompatible = false;
      bool has_minmax = false;
      int64_t lo = 0;
      int64_t hi = 0;
      uint64_t total_nn = 0;
      bool any_overflow = false;
      bool any_bloom_failed = false;
      size_t total_small = 0;
      std::unique_ptr<BlockedBloomRuntimeFilter> merged_bloom;
      for (size_t w = 0; w < collector->worker_keys.size(); ++w) {
        WorkerKeyRfState& ws = collector->worker_keys[w][ki];
        incompatible = incompatible || ws.incompatible;
        total_nn += ws.non_null_count;
        any_overflow = any_overflow || ws.overflowed;
        any_bloom_failed = any_bloom_failed || ws.bloom_failed;
        total_small = ChainSatAdd(total_small, ws.small_keys.size());
        if (ws.has_minmax) {
          if (!has_minmax) {
            has_minmax = true;
            lo = ws.lo;
            hi = ws.hi;
          } else {
            lo = std::min(lo, ws.lo);
            hi = std::max(hi, ws.hi);
          }
        }
        if (ws.bloom != nullptr) {
          if (!incompatible && !any_bloom_failed) {
            if (!merged_bloom) {
              merged_bloom = std::move(ws.bloom);
            } else if (!merged_bloom->MergeOr(*ws.bloom)) {
              any_bloom_failed = true;
              merged_bloom.reset();
            }
          }
          ws.bloom.reset();
        }
      }
      if (incompatible) continue;

      std::shared_ptr<const RuntimeFilterGroup> rf;
      try {
        if (total_nn == 0) {
          std::vector<std::unique_ptr<RuntimeFilter>> parts;
          parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
          rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
        } else if (IsJoinChainIntRfType(ks.type)) {
          if (!ks.is_unsigned && !any_overflow &&
              total_small <= RuntimeFilterBuilder::kMaxExactKeys) {
            RuntimeFilterBuilder builder(RuntimeFilterBuilder::kMaxExactKeys);
            builder.Reserve(total_small);
            for (size_t w = 0; w < collector->worker_keys.size(); ++w) {
              const auto& sk = collector->worker_keys[w][ki].small_keys;
              if (!sk.empty()) builder.Observe(sk);
            }
            rf = builder.Build(/*allow_reject_all=*/false);
          } else {
            if (!any_bloom_failed && merged_bloom == nullptr && !any_overflow &&
                ks.bloom_per_worker_bytes >= 64) {
              merged_bloom = BlockedBloomRuntimeFilter::CreateBudgeted(
                  total_small, ks.bloom_per_worker_bytes,
                  ctx != nullptr ? &ctx->grant : nullptr,
                  /*split_block=*/false);
            }
            if (!any_bloom_failed && merged_bloom != nullptr) {
              for (size_t w = 0; w < collector->worker_keys.size(); ++w) {
                for (int64_t v : collector->worker_keys[w][ki].small_keys) {
                  merged_bloom->Insert(v);
                }
              }
            }
            std::vector<std::unique_ptr<RuntimeFilter>> parts;
            if (!ks.is_unsigned && has_minmax) {
              parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
                  lo, hi, static_cast<size_t>(total_nn)));
            }
            if (!any_bloom_failed && merged_bloom != nullptr &&
                merged_bloom->FinalizeOrDisable(
                    BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
              parts.push_back(std::move(merged_bloom));
            }
            if (!parts.empty()) {
              rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
            }
          }
        } else if (ks.type == ValueType::kVarChar) {
          if (!any_bloom_failed && merged_bloom != nullptr &&
              merged_bloom->FinalizeOrDisable(
                  BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
            rf = RuntimeFilterGroup::FromBlockedBloomString(
                std::move(merged_bloom), /*case_insensitive=*/true,
                static_cast<size_t>(total_nn));
          }
        }
      } catch (...) {
        rf.reset();
      }
      if (!rf || rf->empty()) continue;
      if (IsJoinChainIntRfType(ks.type) && !rf->RejectsAll() &&
          enable_dynamic_bypass) {
        rf->EnableDynamicBypass();
      }
      for (const KeyRfTarget& t : ks.targets) {
        if (!t.allow_attach || !t.target) continue;
        if (!t.is_primary && !rf->RejectsAll() && t.probe_type != ks.type) {
          continue;
        }
        if (t.target->AttachRuntimeFilter(rf, t.probe_col, ks.type)) {
          t.target->AttributeRuntimeFilterWriter(collector->join_resource_id);
        }
      }
    }
  }

  Status PartitionStreamToSegments(
      PipelineContext* ctx, std::shared_ptr<PipelineSource>& src,
      std::vector<std::shared_ptr<PipelineOperator>>& ops,
      std::span<const PartitionKeyColumn> key_spec, size_t requested_part_dop,
      StepRfCollector* rf_collector,
      std::span<const std::unique_ptr<BlockedBloomRuntimeFilter>> probe_blooms,
      bool drop_null_probe, std::vector<SpillSegmentId>* segs_out,
      std::vector<uint64_t>* counts_out, std::vector<uint64_t>* bytes_out,
      uint64_t* total_rows_out) {
    segs_out->assign(num_parts_, kInvalidSpillSegmentId);
    counts_out->assign(num_parts_, 0);
    bytes_out->assign(num_parts_, 0);
    *total_rows_out = 0;

    const size_t op_budget = ctx->OperatorBudgetBytes();
    const bool pressure_or_forced =
        ctx->grant.SpillRequested() ||
        ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    const size_t part_dop = ComputeChainStreamPartitionDop(
        ctx, src.get(), ops, std::max<size_t>(1, requested_part_dop));

    if (rf_collector != nullptr) {
      rf_collector->InitWorkers(part_dop);
    }

    // Determine staging budget: prefer lock-free per-worker staging when the
    // budget holds >= 4 KiB per (worker, bucket), otherwise fall back to
    // shared per-bucket staging (>= 2 KiB per bucket) to coalesce tiny slices
    // without multiplying memory by `part_dop`.
    const size_t total_stage_budget =
        pressure_or_forced
            ? 0
            : (op_budget > 0 ? (op_budget / 4) : (size_t{16} << 20));
    const size_t worker_stage_denom = ChainSatMul(part_dop, num_parts_);
    const size_t worker_bucket_cap =
        (total_stage_budget > 0 && worker_stage_denom > 0)
            ? std::min(kChainStageMaxBucketBytes,
                       total_stage_budget / worker_stage_denom)
            : 0;
    const bool use_worker_stage =
        worker_bucket_cap >= kChainStageMinWorkerBucketBytes;
    const size_t shared_bucket_cap =
        (!use_worker_stage && total_stage_budget > 0)
            ? std::min(kChainStageMaxBucketBytes,
                       total_stage_budget / num_parts_)
            : 0;
    const bool use_shared_stage =
        !use_worker_stage &&
        shared_bucket_cap >= kChainStageMinSharedBucketBytes;
    const size_t worker_total_stage_cap =
        use_worker_stage ? ChainSatMul(num_parts_, worker_bucket_cap) : 0;
    const size_t max_frame_bytes =
        std::max<size_t>(write_io_buf_, size_t{4} << 10);

    // Declared before `buckets` so SpillSegmentWriters free heap buffers
    // before `writer_cache` releases its grant reservation.
    std::optional<QueryMemoryGrant::LocalBatchCache> writer_cache;
    if (!ctx->grant.Unlimited() && op_budget > 0) {
      writer_cache.emplace(&ctx->grant, /*refill_bytes=*/0);
    }
    std::mutex writer_cache_mu;
    std::unique_ptr<BucketOutput[]> buckets;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          buckets = std::make_unique<BucketOutput[]>(num_parts_);
          return Status::kSuccess;
        },
        "JoinPartitionChainSource bucket allocation failed"));
    std::atomic<size_t> shared_staged_bytes{0};
    const bool use_locks = part_dop > 1;
    const uint64_t mask = num_parts_ - 1;
    const size_t scratch_trim_cap =
        std::max<size_t>(size_t{256} << 10, ChainSatMul(write_io_buf_, 4));

    auto ensure_writer_locked = [&](BucketOutput& bucket) -> Status {
      if (bucket.writer != nullptr) return Status::kSuccess;
      bool reserved = false;
      if (writer_cache.has_value()) {
        std::lock_guard<std::mutex> clock(writer_cache_mu);
        reserved = writer_cache->Reserve(write_io_buf_);
      }
      auto w = std::make_unique<SpillSegmentWriter>(&ctx->spill_store,
                                                    write_io_buf_);
      const Status open_st = w->EnsureOpen();
      if (!open_st.ok()) {
        w.reset();
        if (reserved && writer_cache.has_value()) {
          std::lock_guard<std::mutex> clock(writer_cache_mu);
          writer_cache->Release(write_io_buf_);
        }
        return open_st;
      }
      bucket.unreserved = writer_cache.has_value() && !reserved;
      bucket.writer = std::move(w);
      return Status::kSuccess;
    };

    auto trim_scratch = [&](std::string* scratch) noexcept {
      scratch->clear();
      if (scratch->capacity() > scratch_trim_cap) {
        std::string().swap(*scratch);
      }
    };

    auto write_tile_to_bucket = [&](size_t b, const TileView& tile,
                                    uint64_t est_bytes,
                                    std::string* scratch) -> Status {
      if (tile.Empty()) return Status::kSuccess;
      BucketOutput& bucket = buckets[b];
      if (!use_locks || tile.Size() > kDefaultVectorSize) {
        std::unique_lock<std::mutex> lock(bucket.mu, std::defer_lock);
        if (use_locks) lock.lock();
        RETURN_IF_FAIL(ensure_writer_locked(bucket));
        const Status wt = WriteTile(bucket.writer.get(), tile, scratch);
        trim_scratch(scratch);
        RETURN_IF_FAIL(wt);
        if (bucket.unreserved) RETURN_IF_FAIL(bucket.writer->Flush());
        bucket.rows += tile.Size();
        bucket.bytes += est_bytes;
        return Status::kSuccess;
      }
      // Encode lock-free into the worker's scratch buffer, then acquire
      // `bucket.mu` solely for the sequential writer append.
      const Status enc_st = EncodeFramedChainTile(tile, scratch);
      if (!enc_st.ok()) {
        trim_scratch(scratch);
        return enc_st;
      }
      Status wst = Status::kSuccess;
      {
        std::lock_guard<std::mutex> lock(bucket.mu);
        wst = ensure_writer_locked(bucket);
        if (wst.ok()) {
          wst = bucket.writer->Write(scratch->data(), scratch->size());
        }
        if (wst.ok() && bucket.unreserved) {
          wst = bucket.writer->Flush();
        }
        if (wst.ok()) {
          bucket.rows += tile.Size();
          bucket.bytes += est_bytes;
        }
      }
      trim_scratch(scratch);
      return wst;
    };

    auto flush_stage_to_bucket = [&](size_t b, ChainBucketStage* stage,
                                     std::string* scratch) -> Status {
      return EmitCoalescedChainStage(
          stage, &ctx->grant, max_frame_bytes,
          [&](const TileView& t, size_t est) -> Status {
            return write_tile_to_bucket(b, t, static_cast<uint64_t>(est),
                                        scratch);
          });
    };

    auto sync_shared_delta = [&](size_t before, size_t after) noexcept {
      if (after > before) {
        shared_staged_bytes.fetch_add(after - before,
                                      std::memory_order_relaxed);
      } else if (before > after) {
        shared_staged_bytes.fetch_sub(before - after,
                                      std::memory_order_relaxed);
      }
    };

    const bool has_probe_blooms = !probe_blooms.empty();

    auto run_worker =
        [&](size_t w, std::span<const std::shared_ptr<PipelineOperator>> w_ops,
            bool parallel_pull, bool* exhausted_out) -> Status {
      std::vector<uint64_t> hashes;
      std::vector<uint32_t> bucket_ids;
      std::vector<uint32_t> phys_rows;
      std::vector<uint32_t> scattered;
      std::vector<size_t> counts(num_parts_ + 1, 0);
      std::vector<size_t> cursors(num_parts_ + 1, 0);
      std::string write_scratch;
      std::vector<std::unique_ptr<ChainBucketStage>> worker_stages;
      if (use_worker_stage) {
        worker_stages.resize(num_parts_);
      }
      size_t worker_staged_bytes = 0;

      auto sync_worker_stage = [&](size_t b, size_t before) noexcept {
        const size_t after =
            worker_stages[b] ? worker_stages[b]->charged_bytes : 0;
        if (after > before) {
          worker_staged_bytes += (after - before);
        } else if (before > after) {
          worker_staged_bytes = worker_staged_bytes > (before - after)
                                    ? (worker_staged_bytes - (before - after))
                                    : 0;
        }
      };

      auto flush_worker_bucket = [&](size_t b, bool retain_arena) -> Status {
        if (!worker_stages[b] || worker_stages[b]->Empty()) {
          if (!retain_arena && worker_stages[b]) {
            const size_t before = worker_stages[b]->charged_bytes;
            worker_stages[b]->Clear();
            worker_stages[b].reset();
            sync_worker_stage(b, before);
          }
          return Status::kSuccess;
        }
        const size_t before = worker_stages[b]->charged_bytes;
        const Status fst =
            flush_stage_to_bucket(b, worker_stages[b].get(), &write_scratch);
        if (retain_arena && fst.ok() && !ctx->grant.SpillRequested()) {
          worker_stages[b]->ResetForReuse(worker_bucket_cap);
        } else {
          worker_stages[b]->Clear();
          worker_stages[b].reset();
        }
        sync_worker_stage(b, before);
        return fst;
      };

      auto flush_all_worker_buckets = [&]() -> Status {
        for (size_t b = 0; b < num_parts_; ++b) {
          RETURN_IF_FAIL(flush_worker_bucket(b, /*retain_arena=*/false));
        }
        return Status::kSuccess;
      };

      auto flush_all_shared_buckets = [&]() -> Status {
        if (shared_staged_bytes.load(std::memory_order_relaxed) == 0) {
          return Status::kSuccess;
        }
        for (size_t b = 0; b < num_parts_; ++b) {
          std::unique_ptr<ChainBucketStage> drained;
          {
            std::unique_lock<std::mutex> lock(buckets[b].mu, std::defer_lock);
            if (use_locks) lock.lock();
            if (buckets[b].stage) drained = std::move(buckets[b].stage);
          }
          if (!drained) continue;
          const size_t before = drained->charged_bytes;
          const Status fst =
              flush_stage_to_bucket(b, drained.get(), &write_scratch);
          drained->Clear();
          sync_shared_delta(before, 0);
          drained.reset();
          RETURN_IF_FAIL(fst);
        }
        return Status::kSuccess;
      };

      auto flush_staged_on_pressure = [&]() -> Status {
        if (use_worker_stage && worker_staged_bytes > 0) {
          return flush_all_worker_buckets();
        }
        if (use_shared_stage &&
            shared_staged_bytes.load(std::memory_order_relaxed) > 0) {
          return flush_all_shared_buckets();
        }
        return Status::kSuccess;
      };

      ScopeExit clear_worker_stages([&]() noexcept {
        for (auto& st : worker_stages) {
          if (st) st->Clear();
        }
        worker_stages.clear();
      });

      TileArena pull_arena = MakePipelineWireArena();
      TileView batch;
      TileView scratch;
      bool exhausted = false;
      Status st = Status::kSuccess;
      while (!exhausted) {
        st = ctx->CheckCancelled();
        if (!st.ok()) break;
        if (ctx->grant.SpillRequested() ||
            ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
          st = flush_staged_on_pressure();
          if (!st.ok()) break;
        }
        batch.Reset();
        scratch.Reset();
        pull_arena.Reset();
        StatusOr<bool> more =
            parallel_pull
                ? src->NextTileParallel(ctx, w, pull_arena, &batch,
                                        kDefaultVectorSize)
                : src->NextTile(ctx, pull_arena, &batch, kDefaultVectorSize);
        if (!more.HasValue()) {
          st = more.GetStatus();
          break;
        }
        if (!more.Value()) break;
        src->RecordObservedRows(batch.Size());
        if (batch.Empty()) continue;
        const TileView* cur = &batch;
        if (!w_ops.empty()) {
          st = ApplyChainStageOps(ctx, w_ops, pull_arena, &batch, &scratch,
                                  &cur, &exhausted);
          if (!st.ok()) break;
        }
        if (cur->Empty()) continue;
        const uint32_t n = cur->Size();
        for (const auto& key : key_spec) {
          if (key.slot >= cur->ColumnCount()) {
            st = StatusError(StatusCode::kInvalidArgument,
                             "L12 join partition key slot out of range");
            break;
          }
        }
        if (!st.ok()) break;
        const uint8_t null_class = (rf_collector != nullptr || drop_null_probe)
                                       ? ClassifyChainKeyNulls(*cur, key_spec)
                                       : uint8_t{0};
        if (drop_null_probe && null_class == 2) continue;

        hashes.resize(n);
        bucket_ids.resize(n);
        phys_rows.resize(n);
        scattered.resize(n);
        HashPartitionKeyTile(*cur, key_spec, hashes.data());
        const uint32_t* base_sel = cur->SelectionData();

        if (rf_collector != nullptr) {
          ObserveStepRfTile(ctx, w, *cur, key_spec, hashes, base_sel,
                            null_class, rf_collector);
        }

        if (drop_null_probe || has_probe_blooms) {
          for (uint32_t r = 0; r < n; ++r) {
            if (drop_null_probe && null_class == 1 &&
                ChainRowHasNullKey(*cur, key_spec, r, base_sel)) {
              bucket_ids[r] = ooc::kSwcSkipBucket;
              continue;
            }
            bool rejected = false;
            if (has_probe_blooms) {
              const uint64_t h = hashes[r];
              for (const auto& pb : probe_blooms) {
                if (pb->RejectHash(h)) {
                  rejected = true;
                  break;
                }
              }
            }
            if (rejected) {
              bucket_ids[r] = ooc::kSwcSkipBucket;
              continue;
            }
            bucket_ids[r] = static_cast<uint32_t>(hashes[r] & mask);
            phys_rows[r] = base_sel != nullptr ? base_sel[r] : r;
          }
        } else {
          for (uint32_t r = 0; r < n; ++r) {
            bucket_ids[r] = static_cast<uint32_t>(hashes[r] & mask);
            phys_rows[r] = base_sel != nullptr ? base_sel[r] : r;
          }
        }
        const size_t kept = ooc::ScatterRowIndicesWithSwc(
            num_parts_, bucket_ids, phys_rows, &ctx->grant, counts.data(),
            cursors.data(), scattered.data());
        if (kept == 0) continue;

        const uint64_t tile_bytes = std::max<uint64_t>(
            EstimateTileMemoryBytes(*cur), uint64_t{n} * 16U);
        TileView raw_cur = *cur;
        raw_cur.ClearSelection();
        const bool spill_now =
            ctx->grant.SpillRequested() ||
            ProcessMemoryBudget::Global().AlwaysSpillEnabled();
        if (spill_now) {
          st = flush_staged_on_pressure();
          if (!st.ok()) break;
        }

        for (size_t b = 0; b < num_parts_; ++b) {
          const size_t start = counts[b];
          const size_t len = counts[b + 1] - start;
          if (len == 0) continue;
          const uint64_t est = std::max<uint64_t>(1, (tile_bytes * len) / n);
          const std::span<const uint32_t> slice_rows(scattered.data() + start,
                                                     len);
          auto write_direct = [&]() -> Status {
            if (len == n) {
              return write_tile_to_bucket(b, *cur, est, &write_scratch);
            }
            TileView sub = *cur;
            sub.SetSelection(slice_rows.data(), static_cast<uint32_t>(len));
            return write_tile_to_bucket(b, sub, est, &write_scratch);
          };

          if (spill_now || len >= kChainStageMaxRows ||
              (!use_worker_stage && !use_shared_stage)) {
            if (use_worker_stage && worker_stages[b] &&
                !worker_stages[b]->Empty()) {
              st = flush_worker_bucket(b, /*retain_arena=*/!spill_now);
              if (!st.ok()) break;
            } else if (spill_now && use_shared_stage) {
              std::unique_ptr<ChainBucketStage> drained;
              {
                std::unique_lock<std::mutex> lock(buckets[b].mu,
                                                  std::defer_lock);
                if (use_locks) lock.lock();
                if (buckets[b].stage) drained = std::move(buckets[b].stage);
              }
              if (drained) {
                const size_t before = drained->charged_bytes;
                st = flush_stage_to_bucket(b, drained.get(), &write_scratch);
                drained->Clear();
                sync_shared_delta(before, 0);
                drained.reset();
                if (!st.ok()) break;
              }
            }
            st = write_direct();
            if (!st.ok()) break;
            continue;
          }

          if (use_worker_stage) {
            if (est >= worker_bucket_cap) {
              st = flush_worker_bucket(b, /*retain_arena=*/true);
              if (st.ok()) st = write_direct();
              if (!st.ok()) break;
              continue;
            }
            if (worker_stages[b] && !worker_stages[b]->Empty() &&
                (worker_stages[b]->rows + len > kChainStageMaxRows ||
                 worker_stages[b]->col_count != cur->ColumnCount())) {
              st = flush_worker_bucket(b, /*retain_arena=*/true);
              if (!st.ok()) break;
            }
            while (worker_staged_bytes + est > worker_total_stage_cap) {
              size_t victim = num_parts_;
              size_t victim_bytes = 0;
              for (size_t v = 0; v < num_parts_; ++v) {
                const size_t cb =
                    worker_stages[v] ? worker_stages[v]->charged_bytes : 0;
                if (cb > victim_bytes) {
                  victim_bytes = cb;
                  victim = v;
                }
              }
              if (victim == num_parts_) break;
              st = flush_worker_bucket(victim, /*retain_arena=*/false);
              if (!st.ok()) break;
            }
            if (!st.ok()) break;
            if (!worker_stages[b]) {
              worker_stages[b] = std::make_unique<ChainBucketStage>();
            }
            const size_t before = worker_stages[b]->charged_bytes;
            if (!TryAppendChainSlice(
                    worker_stages[b].get(), &ctx->grant, raw_cur, slice_rows,
                    static_cast<size_t>(est), worker_bucket_cap)) {
              sync_worker_stage(b, before);
              st = flush_all_worker_buckets();
              if (st.ok()) st = write_direct();
              if (!st.ok()) break;
              continue;
            }
            sync_worker_stage(b, before);
            if (worker_stages[b]->ShouldFlush(worker_bucket_cap)) {
              st = flush_worker_bucket(b, /*retain_arena=*/true);
              if (!st.ok()) break;
            }
            continue;
          }

          // Shared per-bucket staging: lock briefly to append, move out when
          // ready, and encode/write outside `bucket.mu`.
          if (est >= shared_bucket_cap || len >= kChainStageFlushMinRows) {
            st = write_direct();
            if (!st.ok()) break;
            continue;
          }
          std::unique_ptr<ChainBucketStage> to_flush;
          bool direct_now = false;
          {
            std::unique_lock<std::mutex> lock(buckets[b].mu, std::defer_lock);
            if (use_locks) lock.lock();
            if (buckets[b].stage && !buckets[b].stage->Empty() &&
                (buckets[b].stage->rows + len > kChainStageMaxRows ||
                 buckets[b].stage->col_count != cur->ColumnCount())) {
              to_flush = std::move(buckets[b].stage);
            }
            if (shared_staged_bytes.load(std::memory_order_relaxed) +
                    static_cast<size_t>(est) >
                total_stage_budget) {
              if (!to_flush && buckets[b].stage && !buckets[b].stage->Empty()) {
                to_flush = std::move(buckets[b].stage);
              }
              direct_now = true;
            } else {
              if (!buckets[b].stage) {
                buckets[b].stage = std::make_unique<ChainBucketStage>();
              }
              const size_t before = buckets[b].stage->charged_bytes;
              if (!TryAppendChainSlice(
                      buckets[b].stage.get(), &ctx->grant, raw_cur, slice_rows,
                      static_cast<size_t>(est), shared_bucket_cap)) {
                sync_shared_delta(before, buckets[b].stage->charged_bytes);
                if (buckets[b].stage->Empty()) {
                  buckets[b].stage.reset();
                } else if (!to_flush) {
                  to_flush = std::move(buckets[b].stage);
                }
                direct_now = true;
              } else {
                sync_shared_delta(before, buckets[b].stage->charged_bytes);
                if (buckets[b].stage->ShouldFlush(shared_bucket_cap) &&
                    !to_flush) {
                  to_flush = std::move(buckets[b].stage);
                }
              }
            }
          }
          if (to_flush) {
            const size_t before = to_flush->charged_bytes;
            st = flush_stage_to_bucket(b, to_flush.get(), &write_scratch);
            to_flush->Clear();
            sync_shared_delta(before, 0);
            to_flush.reset();
            if (!st.ok()) break;
          }
          if (direct_now) {
            st = write_direct();
            if (!st.ok()) break;
          }
        }
        if (!st.ok()) break;
      }

      batch.Reset();
      scratch.Reset();
      pull_arena.ReleaseAll();
      if (exhausted_out != nullptr && exhausted) *exhausted_out = true;
      if (st.ok() && use_worker_stage) {
        st = flush_all_worker_buckets();
      }
      for (auto& op : w_ops) {
        if (op) op->ReleaseScratch();
      }
      return st;
    };

    Status st = Status::kSuccess;
    std::atomic<bool> any_exhausted{false};
    if (part_dop > 1) {
      RETURN_IF_FAIL(src->OpenParallel(ctx, part_dop));
      const auto release_src_fn = [&]() noexcept {
        if (src) {
          for (size_t w = 0; w < part_dop; ++w) {
            src->ReleaseParallelWorker(w);
          }
        }
      };
      ScopeExit release_src(release_src_fn);
      ASSIGN_OR_RETURN(std::vector<OpVec>, worker_ops,
                       BuildWorkerOpChains(ctx, ops, part_dop));
      const auto release_wops_fn = [&]() noexcept {
        for (auto& v : worker_ops) {
          for (auto& op : v) {
            if (op) op->ReleaseScratch();
          }
        }
      };
      ScopeExit release_wops(release_wops_fn);
      src->MarkObservedStarted();
      for (const auto& op : ops) op->MarkObservedStarted();
      st = RunScopedParallelBranches(
          ctx, part_dop, "JoinPartitionChainSource partition worker failed",
          [&](size_t w) -> Status {
            bool ex = false;
            const Status wst =
                run_worker(w, worker_ops[w], /*parallel_pull=*/true, &ex);
            if (ex) any_exhausted.store(true, std::memory_order_relaxed);
            return wst;
          });
      if (st.ok() && !any_exhausted.load(std::memory_order_relaxed)) {
        src->MarkObservedComplete();
        for (const auto& op : ops) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
      release_wops.Release();
      release_wops_fn();
      release_src.Release();
      release_src_fn();
    } else {
      RETURN_IF_FAIL(src->Open(ctx));
      for (const auto& op : ops) {
        RETURN_IF_FAIL(op->Open(ctx));
      }
      src->MarkObservedStarted();
      for (const auto& op : ops) op->MarkObservedStarted();
      bool ex = false;
      st = run_worker(0, ops, /*parallel_pull=*/false, &ex);
      if (st.ok() && !ex) {
        src->MarkObservedComplete();
        for (const auto& op : ops) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
    }
    for (const auto& op : ops) op->ReleaseScratch();
    ops.clear();
    src.reset();

    // Flush any remaining shared staged tiles (single-threaded, all workers
    // have joined), then finish and release every bucket writer.
    std::string tail_scratch;
    uint64_t total_rows = 0;
    for (size_t b = 0; b < num_parts_; ++b) {
      BucketOutput& bucket = buckets[b];
      if (bucket.stage) {
        if (st.ok() && !bucket.stage->Empty()) {
          st = flush_stage_to_bucket(b, bucket.stage.get(), &tail_scratch);
        }
        bucket.stage->Clear();
        bucket.stage.reset();
      }
      if (bucket.writer != nullptr) {
        const bool was_reserved =
            writer_cache.has_value() && !bucket.unreserved;
        if (st.ok()) {
          StatusOr<SpillSegmentId> seg = bucket.writer->Finish();
          if (!seg.HasValue()) {
            st = seg.GetStatus();
          } else {
            (*segs_out)[b] = seg.Value();
          }
        }
        bucket.writer.reset();
        if (was_reserved) {
          writer_cache->Release(write_io_buf_);
        }
      }
      (*counts_out)[b] = bucket.rows;
      (*bytes_out)[b] = bucket.bytes;
      total_rows += bucket.rows;
    }
    *total_rows_out = total_rows;
    return st;
  }

  static bool IsSafeToSkipEval(const Expression& expr,
                               const Schema& schema) noexcept {
    if (!expr) return true;
    try {
      for (const ColumnName& col : expr->TouchedColumns()) {
        if (schema.Offset(col) < 0) return false;
      }
      return SafeToReduceEvaluationCountWithSchema(expr, schema);
    } catch (...) {
      return false;
    }
  }

  static bool HasPotentiallyThrowingOp(
      const std::vector<std::shared_ptr<PipelineOperator>>& ops) noexcept {
    for (const auto& op : ops) {
      if (op == nullptr) continue;
      if (const auto* f = dynamic_cast<const FilterOp*>(op.get())) {
        if (f->Predicate() &&
            !IsSafeToSkipEval(f->Predicate(), f->InputSchema())) {
          return true;
        }
      } else if (const auto* p = dynamic_cast<const ProjectOp*>(op.get())) {
        for (const auto& ne : p->Expressions()) {
          if (ne.expression &&
              !IsSafeToSkipEval(ne.expression, p->InputSchema())) {
            return true;
          }
        }
      } else if (!op->IsPassThrough() &&
                 dynamic_cast<const RenameOp*>(op.get()) == nullptr) {
        return true;
      }
    }
    return false;
  }

  static bool HasPotentiallyThrowingSource(const PipelineSource* src,
                                           size_t depth = 0) noexcept {
    if (src == nullptr) return true;
    if (depth > 16) return true;
    if (const auto* deferred =
            dynamic_cast<const DeferredPipelineSource*>(src)) {
      if (deferred->OnDemand() || !deferred->Bound()) return true;
      return HasPotentiallyThrowingSource(deferred->Bound().get(), depth + 1);
    }
    if (dynamic_cast<const EmptyPipelineSource*>(src) != nullptr ||
        dynamic_cast<const TileVectorSource*>(src) != nullptr ||
        dynamic_cast<const RowVectorSource*>(src) != nullptr ||
        dynamic_cast<const SpillableStoreSource*>(src) != nullptr ||
        dynamic_cast<const TileSegmentReaderSource*>(src) != nullptr ||
        dynamic_cast<const OocSharedCteSource*>(src) != nullptr) {
      return false;
    }
    if (const auto* tc = dynamic_cast<const TupleCollectionSource*>(src)) {
      return tc->HasFusedQualifyFilter();
    }
    if (const auto* scan = dynamic_cast<const ParallelTableScanSource*>(src)) {
      const auto& conjuncts = scan->RowFilterConjuncts();
      if (!scan->HasRowFilter() && conjuncts.empty()) {
        return false;
      }
      if (conjuncts.empty()) {
        // Row filter attached without inspectable conjuncts: fail closed.
        return true;
      }
      const Schema& out_schema = scan->OutputSchema();
      const Schema* eval_schema =
          out_schema.ColumnCount() > 0
              ? &out_schema
              : (scan->TablePtr() != nullptr ? &scan->TablePtr()->GetSchema()
                                             : nullptr);
      if (eval_schema == nullptr || eval_schema->ColumnCount() == 0) {
        return true;
      }
      for (const Expression& conj : conjuncts) {
        if (!conj || !IsSafeToSkipEval(conj, *eval_schema)) {
          return true;
        }
      }
      return false;
    }
    return true;
  }

  Status OpenImpl(PipelineContext* ctx, size_t worker_count, bool parallel) {
    if (!ctx || steps_.empty() || !probe_source_ ||
        (!sink_factory_ && steps_.size() < 2)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid JoinPartitionChainSource state");
    }
    for (const auto& step : steps_) {
      if (!step.build_source) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid JoinPartitionChainSource build source");
      }
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    spill_store_ = &ctx->spill_store;
    spill_store_alive_ = ctx->spill_store.LifetimeToken();

    const bool probe_source_may_throw =
        HasPotentiallyThrowingSource(probe_source_.get());
    for (size_t i = 0; i < steps_.size(); ++i) {
      auto& step = steps_[i];
      step.has_throwing_build_ops =
          HasPotentiallyThrowingOp(step.build_ops) ||
          HasPotentiallyThrowingSource(step.build_source.get());
      step.has_throwing_probe_ops = HasPotentiallyThrowingOp(step.probe_ops) ||
                                    (i == 0 && probe_source_may_throw);
      step.has_throwing_residual =
          step.orig_spec.residual_predicate &&
          !IsSafeToSkipEval(step.orig_spec.residual_predicate,
                            step.orig_spec.residual_schema);
    }

    const size_t op_budget = ctx->OperatorBudgetBytes();
    const size_t layout_budget =
        ctx->grant.Unlimited() ? 0 : std::max<size_t>(1, op_budget);
    const size_t max_w = MaxParallelWorkers(ctx).value_or(worker_count);
    const size_t exec_workers =
        parallel
            ? std::clamp<size_t>(worker_count, 1, std::max<size_t>(1, max_w))
            : 1;
    const size_t requested_part_dop =
        std::max<size_t>(exec_workers, ctx->permitted_dop);
    ComputeJoinChainPartitionLayout(layout_budget, estimated_build_bytes_,
                                    estimated_ws_bytes_, exec_workers,
                                    &num_parts_, &write_io_buf_, &read_io_buf_);

    // Partition build sides in topological `build_stage_id` order so dynamic
    // filters published by earlier builds reach later builds before they open.
    std::vector<size_t> build_order(steps_.size());
    std::iota(build_order.begin(), build_order.end(), size_t{0});
    std::stable_sort(build_order.begin(), build_order.end(),
                     [&](size_t a, size_t b) noexcept {
                       return steps_[a].build_stage_id <
                              steps_[b].build_stage_id;
                     });

    auto has_throwing_probe_range =
        [&](size_t first, size_t last_inclusive) noexcept -> bool {
      for (size_t j = first; j <= last_inclusive && j < steps_.size(); ++j) {
        if (steps_[j].has_throwing_probe_ops) return true;
      }
      return false;
    };
    auto has_throwing_residual_range =
        [&](size_t first, size_t last_exclusive) noexcept -> bool {
      for (size_t j = first; j < last_exclusive && j < steps_.size(); ++j) {
        if (steps_[j].has_throwing_residual) return true;
      }
      return false;
    };

    bool reject_all_probe = false;
    bool drop_null_probe = false;
    const size_t total_bloom_budget =
        op_budget > 0 ? std::min<size_t>(op_budget / 64, size_t{16} << 20)
                      : (size_t{1} << 20);

    for (size_t ord = 0; ord < build_order.size(); ++ord) {
      const size_t i = build_order[ord];
      JoinStep& step = steps_[i];
      const OocHashJoinSpec& spec = step.orig_spec;
      std::optional<StepRfCollector> rf_collector;
      if (AllowsJoinChainProbeRf(spec)) {
        const auto& build_cols =
            spec.build_left ? spec.left_cols : spec.right_cols;
        const Schema& build_schema =
            spec.build_left ? spec.left_schema : spec.right_schema;
        const size_t est_part_dop = ComputeChainStreamPartitionDop(
            ctx, step.build_source.get(), step.build_ops, requested_part_dop);
        const size_t est_keys = std::max<size_t>(
            1, step.build_source->EstimatedRowCount().value_or(
                   std::max<size_t>(1, spec.estimated_build_bytes / 64)));
        const bool can_prune_probe =
            !has_throwing_probe_range(/*first=*/1, /*last_inclusive=*/i) &&
            !has_throwing_residual_range(/*first=*/0, /*last_exclusive=*/i);
        const bool has_throwing_remaining_build = [&]() noexcept {
          for (size_t k = ord + 1; k < build_order.size(); ++k) {
            if (steps_[build_order[k]].has_throwing_build_ops) return true;
          }
          return false;
        }();
        auto can_attach_target =
            [&](const std::shared_ptr<PipelineSource>& target) noexcept
            -> bool {
          if (!target) return false;
          if (target.get() == probe_source_.get()) {
            return !has_throwing_probe_range(0, i) &&
                   !has_throwing_residual_range(0, i);
          }
          for (size_t j = 0; j < steps_.size(); ++j) {
            if (steps_[j].build_source &&
                target.get() == steps_[j].build_source.get()) {
              return !steps_[j].has_throwing_build_ops &&
                     (j >= i || (!has_throwing_probe_range(j + 1, i) &&
                                 !has_throwing_residual_range(j, i)));
            }
          }
          return !has_throwing_probe_range(0, i) &&
                 !has_throwing_residual_range(0, i) &&
                 !has_throwing_remaining_build;
        };

        StepRfCollector collector;
        collector.join_resource_id = spec.join_resource_id;
        auto add_target =
            [&](size_t key_index, const std::shared_ptr<PipelineSource>& target,
                slot_t probe_col, ValueType probe_type, bool is_primary) {
              if (!target || key_index >= build_cols.size()) return;
              const slot_t bcol = build_cols[key_index];
              if (bcol >= build_schema.ColumnCount()) return;
              const Column& col = build_schema.GetColumn(bcol);
              if (!IsJoinChainIntRfType(col.Type()) &&
                  col.Type() != ValueType::kVarChar) {
                return;
              }
              KeyRfSpec* existing = nullptr;
              for (auto& ks : collector.keys) {
                if (ks.key_index == key_index) {
                  existing = &ks;
                  break;
                }
              }
              if (existing == nullptr) {
                collector.keys.push_back(KeyRfSpec{
                    .key_index = key_index,
                    .build_col = bcol,
                    .type = col.Type(),
                    .is_unsigned = col.IsUnsigned(),
                    .small_key_cap = 0,
                    .bloom_expected_keys = 0,
                    .bloom_per_worker_bytes = 0,
                    .targets = {},
                });
                existing = &collector.keys.back();
              }
              for (const auto& t : existing->targets) {
                if (t.target == target && t.probe_col == probe_col) return;
              }
              existing->targets.push_back(KeyRfTarget{
                  .target = target,
                  .probe_col = probe_col,
                  .probe_type = probe_type,
                  .is_primary = is_primary,
                  .allow_attach = can_attach_target(target),
              });
            };
        if (spec.runtime_filter_probe_target &&
            spec.runtime_filter_probe_col.has_value()) {
          add_target(0, spec.runtime_filter_probe_target,
                     *spec.runtime_filter_probe_col,
                     spec.runtime_filter_probe_type, /*is_primary=*/true);
        }
        for (const auto& b : spec.runtime_filter_bindings) {
          const auto target = b.probe_target ? b.probe_target
                                             : spec.runtime_filter_probe_target;
          add_target(b.key_index, target, b.probe_leaf_col, b.probe_type,
                     /*is_primary=*/false);
        }
        if (can_prune_probe) {
          drop_null_probe = true;
          collector.collect_partition_bloom = true;
        }
        const size_t total_blooms =
            collector.keys.size() +
            (collector.collect_partition_bloom ? size_t{1} : size_t{0});
        const size_t per_worker_bloom =
            total_blooms > 0
                ? std::bit_floor(total_bloom_budget /
                                 ChainSatMul(total_blooms, est_part_dop))
                : 0;
        const size_t small_cap =
            op_budget > 0
                ? std::min<size_t>(
                      RuntimeFilterBuilder::kMaxExactKeys,
                      std::max<size_t>(
                          64, (op_budget / 64) /
                                  ChainSatMul(est_part_dop, sizeof(int64_t))))
                : RuntimeFilterBuilder::kMaxExactKeys;
        collector.part_bloom_expected_keys = est_keys;
        collector.part_bloom_per_worker_bytes = per_worker_bloom;
        for (auto& ks : collector.keys) {
          ks.small_key_cap = small_cap;
          ks.bloom_expected_keys = est_keys;
          ks.bloom_per_worker_bytes = per_worker_bloom;
        }
        if (collector.collect_partition_bloom || !collector.keys.empty()) {
          rf_collector.emplace(std::move(collector));
        }
      }

      uint64_t total_build_rows = 0;
      const Status part_st = PartitionStreamToSegments(
          ctx, step.build_source, step.build_ops, step.build_key_spec,
          requested_part_dop, rf_collector ? &*rf_collector : nullptr,
          /*probe_blooms=*/{}, /*drop_null_probe=*/false, &step.build_segs,
          &step.build_counts, &step.build_bytes, &total_build_rows);
      if (!part_st.ok()) {
        if (rf_collector) rf_collector->ReleaseAll();
        return part_st;
      }
      if (total_build_rows == 0 && (step.orig_spec.kind == JoinKind::kInner ||
                                    step.orig_spec.kind == JoinKind::kSemi)) {
        bool has_throwing_op =
            has_throwing_probe_range(0, i) || has_throwing_residual_range(0, i);
        for (size_t k = ord + 1; !has_throwing_op && k < build_order.size();
             ++k) {
          has_throwing_op = steps_[build_order[k]].has_throwing_build_ops;
        }
        if (!has_throwing_op) {
          if (rf_collector) rf_collector->ReleaseAll();
          probe_blooms_.clear();
          for (size_t j = 0; j < steps_.size(); ++j) {
            for (size_t p = 0; p < steps_[j].build_segs.size(); ++p) {
              SpillStore::DropSegmentIfAlive(spill_store_, spill_store_alive_,
                                             steps_[j].build_segs[p]);
              steps_[j].build_segs[p] = kInvalidSpillSegmentId;
            }
            steps_[j].build_counts.assign(num_parts_, 0);
            steps_[j].build_bytes.assign(num_parts_, 0);
            steps_[j].build_ops.clear();
            steps_[j].build_source.reset();
            steps_[j].probe_ops.clear();
          }
          probe_source_.reset();
          post_join_ops_.clear();
          probe_segs_.assign(num_parts_, kInvalidSpillSegmentId);
          probe_counts_.assign(num_parts_, 0);
          probe_bytes_.assign(num_parts_, 0);
          part_order_.clear();
          lanes_.clear();
          next_part_.store(num_parts_, std::memory_order_release);
          opened_ = true;
          parallel_opened_ = parallel;
          return Status::kSuccess;
        }
      }
      if (rf_collector) {
        FinalizeAndPublishStepRf(ctx, &*rf_collector, &reject_all_probe);
      }
    }

    if (reject_all_probe && !steps_[0].has_throwing_probe_ops) {
      probe_segs_.assign(num_parts_, kInvalidSpillSegmentId);
      probe_counts_.assign(num_parts_, 0);
      probe_bytes_.assign(num_parts_, 0);
      steps_[0].probe_ops.clear();
      probe_source_.reset();
    } else if (reject_all_probe) {
      // Throwing ops or pushed scan filters on step 0's probe input must still
      // execute on every row even though no non-NULL build key can match.
      probe_segs_.assign(num_parts_, kInvalidSpillSegmentId);
      probe_counts_.assign(num_parts_, 0);
      probe_bytes_.assign(num_parts_, 0);
      RETURN_IF_FAIL(probe_source_->Open(ctx));
      for (const auto& op : steps_[0].probe_ops) {
        RETURN_IF_FAIL(op->Open(ctx));
      }
      probe_source_->MarkObservedStarted();
      for (const auto& op : steps_[0].probe_ops) op->MarkObservedStarted();
      TileArena pull_arena = MakePipelineWireArena();
      TileView batch;
      TileView scratch;
      bool exhausted = false;
      while (!exhausted) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        batch.Reset();
        scratch.Reset();
        pull_arena.Reset();
        ASSIGN_OR_RETURN(bool, more,
                         probe_source_->NextTile(ctx, pull_arena, &batch,
                                                 kDefaultVectorSize));
        if (!more) break;
        probe_source_->RecordObservedRows(batch.Size());
        if (batch.Empty()) continue;
        const TileView* cur = &batch;
        if (!steps_[0].probe_ops.empty()) {
          RETURN_IF_FAIL(ApplyChainStageOps(ctx, steps_[0].probe_ops,
                                            pull_arena, &batch, &scratch, &cur,
                                            &exhausted));
        }
      }
      if (!exhausted) {
        probe_source_->MarkObservedComplete();
        for (const auto& op : steps_[0].probe_ops) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
      batch.Reset();
      scratch.Reset();
      pull_arena.ReleaseAll();
      for (const auto& op : steps_[0].probe_ops) op->ReleaseScratch();
      steps_[0].probe_ops.clear();
      probe_source_.reset();
    } else {
      uint64_t total_probe_rows = 0;
      const Status probe_part_st = PartitionStreamToSegments(
          ctx, probe_source_, steps_[0].probe_ops, probe_key_spec_,
          requested_part_dop, /*rf_collector=*/nullptr, probe_blooms_,
          drop_null_probe, &probe_segs_, &probe_counts_, &probe_bytes_,
          &total_probe_rows);
      probe_blooms_.clear();
      RETURN_IF_FAIL(probe_part_st);
    }
    probe_blooms_.clear();

    part_order_.resize(num_parts_);
    std::iota(part_order_.begin(), part_order_.end(), size_t{0});
    if (parallel && num_parts_ > 1) {
      std::vector<uint64_t> part_weight(num_parts_, 0);
      for (size_t p = 0; p < num_parts_; ++p) {
        uint64_t w = probe_bytes_[p];
        for (const auto& step : steps_) {
          if (p < step.build_bytes.size()) w += step.build_bytes[p];
        }
        part_weight[p] = w;
      }
      std::stable_sort(part_order_.begin(), part_order_.end(),
                       [&](size_t a, size_t b) noexcept {
                         return part_weight[a] > part_weight[b];
                       });
    }

    const size_t lane_count = std::min(exec_workers, num_parts_);
    lanes_.clear();
    lanes_.reserve(lane_count);
    for (size_t w = 0; w < lane_count; ++w) {
      auto lane = std::make_unique<WorkerLane>();
      lane->step_probe_ops.resize(steps_.size());
      lanes_.push_back(std::move(lane));
    }
    if (lane_count == 1) {
      for (size_t i = 1; i < steps_.size(); ++i) {
        for (const auto& op : steps_[i].probe_ops) {
          RETURN_IF_FAIL(op->Open(ctx));
          op->MarkObservedStarted();
        }
        lanes_[0]->step_probe_ops[i] = steps_[i].probe_ops;
      }
      for (const auto& op : post_join_ops_) {
        RETURN_IF_FAIL(op->Open(ctx));
        op->MarkObservedStarted();
      }
      lanes_[0]->post_join_ops = post_join_ops_;
    } else {
      for (size_t i = 1; i < steps_.size(); ++i) {
        for (const auto& op : steps_[i].probe_ops) {
          op->MarkObservedStarted();
        }
        ASSIGN_OR_RETURN(
            std::vector<OpVec>, cloned,
            BuildWorkerOpChains(ctx, steps_[i].probe_ops, lane_count));
        for (size_t w = 0; w < lane_count; ++w) {
          lanes_[w]->step_probe_ops[i] = std::move(cloned[w]);
        }
      }
      for (const auto& op : post_join_ops_) {
        op->MarkObservedStarted();
      }
      ASSIGN_OR_RETURN(std::vector<OpVec>, cloned_post,
                       BuildWorkerOpChains(ctx, post_join_ops_, lane_count));
      for (size_t w = 0; w < lane_count; ++w) {
        lanes_[w]->post_join_ops = std::move(cloned_post[w]);
      }
    }

    if (parallel) {
      retry_parts_.reserve(num_parts_);
    }
    next_part_.store(0, std::memory_order_release);
    active_lanes_.store(lane_count, std::memory_order_release);
    any_early_stop_.store(false, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lock(fatal_mu_);
      fatal_parallel_status_ = Status::kSuccess;
    }
    failed_.store(false, std::memory_order_release);
    opened_ = true;
    parallel_opened_ = parallel;
    return Status::kSuccess;
  }

  void DropBuildSegments(size_t p) noexcept {
    for (auto& step : steps_) {
      if (p < step.build_segs.size() &&
          step.build_segs[p] != kInvalidSpillSegmentId) {
        SpillStore::DropSegmentIfAlive(spill_store_, spill_store_alive_,
                                       step.build_segs[p]);
        step.build_segs[p] = kInvalidSpillSegmentId;
      }
    }
  }

  void DropProbeSegment(size_t p) noexcept {
    if (p < probe_segs_.size() && probe_segs_[p] != kInvalidSpillSegmentId) {
      SpillStore::DropSegmentIfAlive(spill_store_, spill_store_alive_,
                                     probe_segs_[p]);
      probe_segs_[p] = kInvalidSpillSegmentId;
    }
  }

  void DropPartitionSegments(size_t p) noexcept {
    DropBuildSegments(p);
    DropProbeSegment(p);
  }

  std::optional<size_t> ClaimNextPartition(bool is_parallel) {
    if (is_parallel) {
      std::lock_guard<std::mutex> lock(retry_mu_);
      if (!retry_parts_.empty()) {
        const size_t p = retry_parts_.back();
        retry_parts_.pop_back();
        return p;
      }
    }
    const size_t pos = next_part_.fetch_add(1, std::memory_order_acq_rel);
    if (pos >= part_order_.size()) return std::nullopt;
    return part_order_[pos];
  }

  void RecordParallelFatal(const Status& st) noexcept {
    {
      std::lock_guard<std::mutex> lock(fatal_mu_);
      if (fatal_parallel_status_.ok()) {
        fatal_parallel_status_ = st;
      }
    }
    failed_.store(true, std::memory_order_release);
  }

  [[nodiscard]] Status ParallelFatalStatus() noexcept {
    std::lock_guard<std::mutex> lock(fatal_mu_);
    return fatal_parallel_status_.ok()
               ? StatusError(StatusCode::kRuntimeError,
                             "JoinPartitionChainSource parallel pull failed")
               : fatal_parallel_status_;
  }

  void RequeuePartition(size_t p) noexcept {
    try {
      std::lock_guard<std::mutex> lock(retry_mu_);
      retry_parts_.push_back(p);
    } catch (...) {
      RecordParallelFatal(
          StatusError(StatusCode::kMemoryLimitExceeded,
                      "JoinPartitionChainSource failed to requeue partition"));
    }
  }

  void ReleaseLanePartition(WorkerLane& lane) noexcept {
    if (lane.pending_post_batch.Empty() && !lane.active_source &&
        lane.active_local_jcs.empty() && !lane.active_probe_part.has_value() &&
        !lane.has_live_partition) {
      return;
    }
    lane.pending_post_batch.Reset();
    lane.active_source.reset();
    ReleaseLocalJcs(lane.active_local_jcs);
    if (lane.active_probe_part.has_value()) {
      DropProbeSegment(*lane.active_probe_part);
      lane.active_probe_part.reset();
    }
    if (!sink_factory_) {
      for (size_t i = 1; i < lane.step_probe_ops.size(); ++i) {
        for (auto& op : lane.step_probe_ops[i]) {
          if (op) op->ReleaseScratch();
        }
      }
      for (auto& op : lane.post_join_ops) {
        if (op) op->ReleaseScratch();
      }
    }
    if (lane.has_live_partition) {
      lane.has_live_partition = false;
      live_partitions_.fetch_sub(1, std::memory_order_relaxed);
      if (telemetry_) {
        telemetry_->partitions_released.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  void ReleaseAll() noexcept {
    for (size_t w = 0; w < lanes_.size(); ++w) {
      ReleaseParallelWorker(w);
    }
    lanes_.clear();
    live_partitions_.store(0, std::memory_order_relaxed);
    probe_blooms_.clear();
    retry_parts_.clear();
    part_order_.clear();
    for (size_t p = 0; p < num_parts_; ++p) {
      DropPartitionSegments(p);
    }
    for (auto& step : steps_) {
      step.build_segs.clear();
      for (auto& op : step.build_ops) {
        if (op) op->ReleaseScratch();
      }
      for (auto& op : step.probe_ops) {
        if (op) op->ReleaseScratch();
      }
      step.build_ops.clear();
      step.probe_ops.clear();
      step.build_source.reset();
    }
    probe_segs_.clear();
    for (auto& op : post_join_ops_) {
      if (op) op->ReleaseScratch();
    }
    post_join_ops_.clear();
    probe_source_.reset();
  }

  static void ReleaseLocalJcs(
      std::vector<std::shared_ptr<OocHashJoinContext>>& jcs) noexcept {
    for (auto& jc : jcs) {
      if (jc) jc->ReleaseResidentMemory();
    }
    jcs.clear();
  }

  StatusOr<bool> NextTileForLane(PipelineContext* ctx, size_t worker_id,
                                 TileArena& arena, TileView* out,
                                 size_t max_rows, bool is_parallel) {
    out->Reset();
    if (!opened_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "JoinPartitionChainSource used before Open");
    }
    if (!is_parallel && !fatal_error_.ok()) {
      return fatal_error_;
    }
    if (worker_id >= lanes_.size() || !lanes_[worker_id]) {
      return false;
    }
    if (is_parallel && failed_.load(std::memory_order_acquire)) {
      ReleaseParallelWorker(worker_id);
      return ParallelFatalStatus();
    }
    WorkerLane& lane = *lanes_[worker_id];
    if (lane.released.load(std::memory_order_acquire) != 0) {
      return false;
    }
    std::optional<PipelineEvaluationContext> eval_ctx;
    std::optional<ScopedThreadEvaluationContext> eval_guard;
    if (is_parallel && ctx != nullptr && ctx->subquery_executor &&
        ActiveThreadEvaluationContext() == nullptr) {
      eval_ctx.emplace(ctx);
      eval_guard.emplace(&*eval_ctx);
    }
    auto handle_error = [&](const Status& st,
                            bool replayable) -> StatusOr<bool> {
      out->Reset();
      if (is_parallel) {
        if (!replayable || st.GetCode() != StatusCode::kMemoryLimitExceeded) {
          RecordParallelFatal(st);
          ReleaseParallelWorker(worker_id);
        }
        return st;
      }
      fatal_error_ = st;
      ReleaseAll();
      return st;
    };
    for (;;) {
      if (!lane.active_source) {
        if (is_parallel && failed_.load(std::memory_order_acquire)) {
          ReleaseParallelWorker(worker_id);
          return ParallelFatalStatus();
        }
        const Status open_st = OpenNextPartition(ctx, lane, is_parallel);
        if (!open_st.ok()) {
          return handle_error(open_st, /*replayable=*/true);
        }
        if (!lane.active_source) {
          if (is_parallel && max_rows > 0) ReleaseParallelWorker(worker_id);
          return false;
        }
      }
      if (const Status cancel_st = ctx->CheckCancelled(); !cancel_st.ok()) {
        return handle_error(cancel_st, /*replayable=*/false);
      }
      if (!sink_factory_ && !lane.post_join_ops.empty()) {
        TileView batch;
        TileView scratch;
        if (!lane.pending_post_batch.Empty()) {
          const Status copy_st = RunAllocSafe(
              [&]() -> Status {
                batch = lane.pending_post_batch;
                return Status::kSuccess;
              },
              "JoinPartitionChainSource copy pending post-join batch failed");
          if (!copy_st.ok()) {
            batch.Reset();
            return handle_error(copy_st, /*replayable=*/is_parallel);
          }
        } else if (is_parallel) {
          TileArena pull_arena = MakePipelineWireArena();
          StatusOr<bool> more = RunExceptionSafe(
              [&]() -> StatusOr<bool> {
                return lane.active_source->NextTile(ctx, pull_arena, &batch,
                                                    max_rows);
              },
              "JoinPartitionChainSource pull failed");
          if (!more.HasValue()) {
            batch.Reset();
            pull_arena.ReleaseAll();
            return handle_error(more.GetStatus(), /*replayable=*/false);
          }
          if (!more.Value()) {
            batch.Reset();
            pull_arena.ReleaseAll();
            ReleaseLanePartition(lane);
            continue;
          }
          if (batch.Empty()) {
            batch.Reset();
            pull_arena.ReleaseAll();
            continue;
          }
          StatusOr<BufferPin> pin_or = pull_arena.FreezeToPin();
          if (!pin_or.HasValue()) {
            batch.Reset();
            pull_arena.ReleaseAll();
            return handle_error(pin_or.GetStatus(), /*replayable=*/false);
          }
          const Status stash_st = RunAllocSafe(
              [&]() -> Status {
                if (pin_or.Value()) batch.AddPin(std::move(pin_or.Value()));
                lane.pending_post_batch = batch;
                return Status::kSuccess;
              },
              "JoinPartitionChainSource stash post-join batch failed");
          if (!stash_st.ok()) {
            lane.pending_post_batch.Reset();
            batch.Reset();
            pin_or.Value().Reset();
            pull_arena.ReleaseAll();
            return handle_error(stash_st, /*replayable=*/false);
          }
        } else {
          StatusOr<bool> more = RunExceptionSafe(
              [&]() -> StatusOr<bool> {
                return lane.active_source->NextTile(ctx, arena, &batch,
                                                    max_rows);
              },
              "JoinPartitionChainSource pull failed");
          if (!more.HasValue()) {
            return handle_error(more.GetStatus(), /*replayable=*/false);
          }
          if (!more.Value()) {
            ReleaseLanePartition(lane);
            continue;
          }
          if (batch.Empty()) continue;
        }
        const TileView* cur = &batch;
        bool exhausted = false;
        const Status op_st = RunExceptionSafe(
            [&]() -> Status {
              return ApplyChainStageOps(ctx, lane.post_join_ops, arena, &batch,
                                        &scratch, &cur, &exhausted);
            },
            "JoinPartitionChainSource post-join op failed");
        if (!op_st.ok()) {
          if (is_parallel &&
              op_st.GetCode() == StatusCode::kMemoryLimitExceeded) {
            for (auto& op : lane.post_join_ops) {
              if (op) op->ReleaseScratch();
            }
            return handle_error(op_st, /*replayable=*/true);
          }
          lane.pending_post_batch.Reset();
          return handle_error(op_st, /*replayable=*/false);
        }
        if (!cur->Empty()) {
          const Status emit_st = RunAllocSafe(
              [&]() -> Status {
                *out = *cur;
                if (is_parallel) {
                  for (const BufferPin& pin : lane.pending_post_batch.Pins()) {
                    out->AddPin(pin);
                  }
                }
                return Status::kSuccess;
              },
              "JoinPartitionChainSource post-join output failed");
          if (!emit_st.ok()) {
            return handle_error(emit_st, /*replayable=*/is_parallel);
          }
          RecordObservedRows(out->Size());
        }
        lane.pending_post_batch.Reset();
        if (exhausted) {
          any_early_stop_.store(true, std::memory_order_release);
          ReleaseLanePartition(lane);
          if (out->Empty()) continue;
        }
        if (!out->Empty()) return true;
        continue;
      }
      StatusOr<bool> more = RunExceptionSafe(
          [&]() -> StatusOr<bool> {
            return lane.active_source->NextTile(ctx, arena, out, max_rows);
          },
          "JoinPartitionChainSource pull failed");
      if (!more.HasValue()) {
        return handle_error(more.GetStatus(), /*replayable=*/false);
      }
      if (!more.Value()) {
        ReleaseLanePartition(lane);
        continue;
      }
      if (!out->Empty()) {
        RecordObservedRows(out->Size());
        return true;
      }
    }
  }

  Status OpenNextPartition(PipelineContext* ctx, WorkerLane& lane,
                           bool is_parallel) {
    while (const std::optional<size_t> p_opt =
               ClaimNextPartition(is_parallel)) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      const size_t p = *p_opt;
      const uint64_t p_cnt = probe_counts_[p];
      bool all_empty = (p_cnt == 0);
      std::optional<size_t> first_empty_inner_semi;
      bool has_throwing_step_probe = false;
      bool skip_empty_probe = (p_cnt == 0);
      uint64_t total_build_bytes = 0;
      for (size_t i = 0; i < steps_.size(); ++i) {
        const auto& step = steps_[i];
        if (p >= step.build_counts.size()) {
          DropPartitionSegments(p);
          return StatusError(StatusCode::kRuntimeError,
                             "L12 join chain missing build partition counts");
        }
        const uint64_t b_cnt = step.build_counts[p];
        if (b_cnt > 0) all_empty = false;
        total_build_bytes += step.build_bytes[p];
        if (b_cnt == 0 && (step.orig_spec.kind == JoinKind::kInner ||
                           step.orig_spec.kind == JoinKind::kSemi)) {
          if (!first_empty_inner_semi.has_value()) {
            first_empty_inner_semi = i;
            for (size_t j = 1; j <= i; ++j) {
              if (steps_[j].has_throwing_probe_ops) {
                has_throwing_step_probe = true;
                break;
              }
            }
            for (size_t j = 0; !has_throwing_step_probe && j < i; ++j) {
              if (steps_[j].has_throwing_residual) {
                has_throwing_step_probe = true;
                break;
              }
            }
          }
        }
        if (!(step.orig_spec.kind == JoinKind::kInner ||
              step.orig_spec.kind == JoinKind::kSemi ||
              (!step.orig_spec.build_left &&
               (step.orig_spec.kind == JoinKind::kLeftOuter ||
                step.orig_spec.kind == JoinKind::kAnti)))) {
          skip_empty_probe = false;
        }
      }
      const bool skip_empty_build =
          first_empty_inner_semi.has_value() && !has_throwing_step_probe;
      if (all_empty || skip_empty_build || skip_empty_probe) {
        DropPartitionSegments(p);
        continue;
      }

      const uint64_t live =
          live_partitions_.fetch_add(1, std::memory_order_relaxed) + 1;
      ctx->partition_chain_partitions.fetch_add(1, std::memory_order_relaxed);
      if (telemetry_) {
        telemetry_->partitions_executed.fetch_add(1, std::memory_order_relaxed);
        UpdateMax(telemetry_->peak_live_partitions, live);
        UpdateMax(telemetry_->peak_partition_bytes,
                  total_build_bytes + probe_bytes_[p]);
      }
      lane.has_live_partition = true;

      auto fail_partition = [&](Status st) -> Status {
        ReleaseLanePartition(lane);
        if (is_parallel && st.GetCode() == StatusCode::kMemoryLimitExceeded) {
          // Retain partition spill segments so a post-reclaim retry can rerun
          // `p` without losing rows.
          RequeuePartition(p);
        } else {
          DropPartitionSegments(p);
        }
        return st;
      };

      const size_t active_steps =
          first_empty_inner_semi.value_or(steps_.size());
      bool drained_empty_step = false;
      const Status open_part_st = RunExceptionSafe(
          [&]() -> Status {
            std::vector<std::shared_ptr<OocHashJoinContext>> local_jcs;
            ScopeExit release_jcs(
                [&]() noexcept { ReleaseLocalJcs(local_jcs); });
            ScopeExit release_ops([&]() noexcept {
              for (auto& op : lane.post_join_ops) {
                if (op) op->ReleaseScratch();
              }
              for (size_t i = 1; i < lane.step_probe_ops.size(); ++i) {
                for (auto& op : lane.step_probe_ops[i]) {
                  if (op) op->ReleaseScratch();
                }
              }
            });
            local_jcs.reserve(active_steps);
            for (size_t i = 0; i < active_steps; ++i) {
              JoinStep& step = steps_[i];
              OocHashJoinSpec local_spec = step.orig_spec;
              // Full-build dynamic filters were already published to scan
              // targets and applied via `probe_blooms_` before partitioning the
              // probe stream; per-partition builds read already-spilled
              // partition segments.
              local_spec.dynamic_filter = false;
              local_spec.runtime_filter_probe_target.reset();
              local_spec.runtime_filter_probe_col.reset();
              local_spec.runtime_filter_bindings.clear();
              local_spec.semi_reduction = false;
              local_spec.semi_build_rf_target.reset();
              local_spec.surrogate_dim_spec.reset();
              local_spec.allow_build_side_flip = false;
              local_spec.repeat.reset();
              local_spec.estimated_build_bytes =
                  static_cast<size_t>(step.build_bytes[p]);
              local_spec.estimated_probe_rows =
                  static_cast<size_t>(std::max<uint64_t>(1, p_cnt));

              auto local_jc =
                  std::make_shared<OocHashJoinContext>(std::move(local_spec));
              ScopeExit release_cur_jc([&]() noexcept {
                if (local_jc) local_jc->ReleaseResidentMemory();
              });
              local_jc->output_layout = step.orig_output_layout;
              local_jc->probe_may_promote_ci = step.orig_probe_may_promote_ci;
              if (local_jc->spec.residual_predicate) {
                (void)local_jc->TryBindTupleResidual(
                    local_jc->spec.residual_predicate,
                    local_jc->spec.residual_schema);
              }

              Status build_st = Status::kSuccess;
              {
                OocHashBuildSink local_build(local_jc, "JoinChainBuild");
                build_st = local_build.Init(ctx, 1);
                if (build_st.ok() &&
                    step.build_segs[p] != kInvalidSpillSegmentId) {
                  auto brdr = std::make_unique<SpillSegmentReader>(
                      &ctx->spill_store, step.build_segs[p], read_io_buf_);
                  build_st = brdr->Open();
                  if (build_st.ok()) {
                    TileArena build_arena = MakePipelineWireArena();
                    TileView tile;
                    std::string rscratch;
                    for (;;) {
                      build_st = ctx->CheckCancelled();
                      if (!build_st.ok()) break;
                      tile.Reset();
                      build_arena.Reset();
                      StatusOr<bool> ok =
                          ReadTile(brdr.get(), build_arena, &tile, &rscratch);
                      if (!ok.HasValue()) {
                        build_st = ok.GetStatus();
                        break;
                      }
                      if (!ok.Value()) break;
                      if (tile.Empty()) continue;
                      build_st = local_build.ConsumeTile(ctx, 0, tile);
                      if (!build_st.ok()) break;
                      if (ctx->grant.SpillRequested()) {
                        tile.Reset();
                        build_arena.ReleaseAll();
                        build_st = local_build.OnSpillRequested(ctx);
                        if (!build_st.ok()) break;
                      }
                    }
                    tile.Reset();
                    build_arena.ReleaseAll();
                  }
                  brdr.reset();
                  if (!is_parallel) {
                    // R10: drop build segment p immediately after feeding local
                    // build.
                    SpillStore::DropSegmentIfAlive(
                        spill_store_, spill_store_alive_, step.build_segs[p]);
                    step.build_segs[p] = kInvalidSpillSegmentId;
                  }
                }
                if (build_st.ok()) {
                  build_st = local_build.Combine(ctx);
                }
                if (build_st.ok()) {
                  StatusOr<std::shared_ptr<PipelineSource>> build_done =
                      local_build.Finalize(ctx);
                  if (!build_done.HasValue()) {
                    build_st = build_done.GetStatus();
                  }
                }
              }
              RETURN_IF_FAIL(build_st);
              local_jcs.push_back(std::move(local_jc));
              release_cur_jc.Release();
            }

            std::shared_ptr<PipelineSource> probe_cur =
                probe_segs_[p] != kInvalidSpillSegmentId
                    ? std::shared_ptr<PipelineSource>(
                          std::make_shared<TileSegmentReaderSource>(
                              &ctx->spill_store, probe_segs_[p], p_cnt,
                              probe_bytes_[p], read_io_buf_))
                    : std::shared_ptr<PipelineSource>(
                          std::make_shared<EmptyPipelineSource>());
            for (size_t i = 0; i < active_steps; ++i) {
              probe_cur = std::make_shared<OocAdaptiveHashProbeSource>(
                  local_jcs[i], std::move(probe_cur),
                  i == 0 ? std::vector<std::shared_ptr<PipelineOperator>>{}
                         : lane.step_probe_ops[i],
                  "JoinChainProbe");
            }

            if (first_empty_inner_semi.has_value()) {
              // `steps_[stop_step]` is an empty INNER/SEMI build, so this
              // partition emits zero rows unless an earlier step throws. Drain
              // steps before it and apply `steps_[stop_step].probe_ops`
              // directly instead of wrapping in `OocAdaptiveHashProbeSource`,
              // whose R13 empty-build short-circuit only checks its own
              // `probe_ops_` and would skip throwing residuals in earlier join
              // steps.
              const size_t stop_step = *first_empty_inner_semi;
              RETURN_IF_FAIL(probe_cur->Open(ctx));
              TileArena feed_arena = MakePipelineWireArena();
              TileView batch;
              TileView scratch;
              ScopeExit release_feed([&]() noexcept {
                batch.Reset();
                scratch.Reset();
                feed_arena.ReleaseAll();
                probe_cur.reset();
              });
              bool exhausted = false;
              while (!exhausted) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                batch.Reset();
                scratch.Reset();
                feed_arena.Reset();
                ASSIGN_OR_RETURN(bool, more,
                                 probe_cur->NextTile(ctx, feed_arena, &batch,
                                                     kDefaultVectorSize));
                if (!more) break;
                if (batch.Empty()) continue;
                if (stop_step < lane.step_probe_ops.size() &&
                    !lane.step_probe_ops[stop_step].empty()) {
                  const TileView* cur = &batch;
                  RETURN_IF_FAIL(ApplyChainStageOps(
                      ctx, lane.step_probe_ops[stop_step], feed_arena, &batch,
                      &scratch, &cur, &exhausted));
                  if (exhausted) {
                    any_early_stop_.store(true, std::memory_order_release);
                  }
                }
                if (ctx->grant.SpillRequested()) {
                  batch.Reset();
                  scratch.Reset();
                  feed_arena.ReleaseAll();
                }
              }
              drained_empty_step = true;
              return Status::kSuccess;
            }

            if (!sink_factory_) {
              RETURN_IF_FAIL(probe_cur->Open(ctx));
              if (is_parallel) DropBuildSegments(p);
              lane.active_local_jcs = std::move(local_jcs);
              lane.active_probe_part = p;
              lane.active_source = std::move(probe_cur);
              release_jcs.Release();
              release_ops.Release();
              return Status::kSuccess;
            }

            StatusOr<std::shared_ptr<PipelineSink>> sink_or(nullptr);
            if (is_parallel) {
              std::lock_guard<std::mutex> lock(factory_mu_);
              sink_or = sink_factory_(ctx, p, /*skew_fallback=*/false);
            } else {
              sink_or = sink_factory_(ctx, p, /*skew_fallback=*/false);
            }
            if (!sink_or.HasValue()) return sink_or.GetStatus();
            std::shared_ptr<PipelineSink> sink = std::move(sink_or.Value());
            if (!sink) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "L12 join chain sink factory returned null");
            }
            RETURN_IF_FAIL(sink->Init(ctx, 1));
            {
              ScopeExit release_probe([&]() noexcept {
                // R10: release local probes and hash tables before finalizing
                // the downstream sink.
                probe_cur.reset();
                ReleaseLocalJcs(local_jcs);
                if (!is_parallel) DropProbeSegment(p);
              });
              RETURN_IF_FAIL(probe_cur->Open(ctx));
              TileArena feed_arena = MakePipelineWireArena();
              TileView batch;
              TileView scratch;
              ScopeExit release_feed([&]() noexcept {
                batch.Reset();
                scratch.Reset();
                feed_arena.ReleaseAll();
              });
              bool exhausted = false;
              while (!exhausted) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                batch.Reset();
                scratch.Reset();
                feed_arena.Reset();
                ASSIGN_OR_RETURN(bool, more,
                                 probe_cur->NextTile(ctx, feed_arena, &batch,
                                                     kDefaultVectorSize));
                if (!more) break;
                if (batch.Empty()) continue;
                const TileView* cur = &batch;
                if (!lane.post_join_ops.empty()) {
                  RETURN_IF_FAIL(
                      ApplyChainStageOps(ctx, lane.post_join_ops, feed_arena,
                                         &batch, &scratch, &cur, &exhausted));
                  if (exhausted) {
                    any_early_stop_.store(true, std::memory_order_release);
                  }
                }
                if (!cur->Empty()) {
                  RETURN_IF_FAIL(sink->ConsumeTile(ctx, 0, *cur));
                }
                if (ctx->grant.SpillRequested()) {
                  batch.Reset();
                  scratch.Reset();
                  feed_arena.ReleaseAll();
                  RETURN_IF_FAIL(sink->OnSpillRequested(ctx));
                }
              }
            }

            RETURN_IF_FAIL(sink->Combine(ctx));
            StatusOr<std::shared_ptr<PipelineSource>> out_src_or =
                sink->Finalize(ctx);
            sink.reset();
            if (!out_src_or.HasValue()) return out_src_or.GetStatus();
            std::shared_ptr<PipelineSource> out_src =
                std::move(out_src_or.Value());
            if (!out_src) {
              return StatusError(StatusCode::kRuntimeError,
                                 "L12 join chain Finalize returned null "
                                 "source");
            }
            RETURN_IF_FAIL(out_src->Open(ctx));
            if (is_parallel) DropPartitionSegments(p);
            lane.active_source = std::move(out_src);
            return Status::kSuccess;
          },
          "JoinPartitionChainSource open partition failed");
      if (!open_part_st.ok()) {
        return fail_partition(open_part_st);
      }
      if (drained_empty_step) {
        ReleaseLanePartition(lane);
        DropPartitionSegments(p);
        continue;
      }
      return Status::kSuccess;
    }
    if (!lane.eof_counted) {
      lane.eof_counted = true;
      if (active_lanes_.fetch_sub(1, std::memory_order_acq_rel) == 1 &&
          !failed_.load(std::memory_order_acquire) &&
          !any_early_stop_.load(std::memory_order_acquire)) {
        for (size_t i = 1; i < steps_.size(); ++i) {
          for (const auto& op : steps_[i].probe_ops) {
            if (op) {
              op->MarkObservedComplete();
              op->OnInputDrained();
            }
          }
        }
        for (const auto& op : post_join_ops_) {
          if (op) {
            op->MarkObservedComplete();
            op->OnInputDrained();
          }
        }
      }
    }
    return Status::kSuccess;
  }

  std::vector<JoinStep> steps_;
  std::shared_ptr<PipelineSource> probe_source_;
  std::vector<std::shared_ptr<PipelineOperator>> post_join_ops_;
  std::vector<PartitionKeyColumn> probe_key_spec_;
  PipelinePartitionChain::SinkFactory sink_factory_;
  size_t probe_stage_id_{0};
  std::shared_ptr<PipelinePartitionChain::Telemetry> telemetry_;
  size_t estimated_build_bytes_{0};
  size_t estimated_ws_bytes_{0};
  bool exec_ops_parallel_safe_{true};
  std::optional<uint64_t> estimated_rows_;
  SpillStore* spill_store_{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  size_t num_parts_{0};
  size_t write_io_buf_{4096};
  size_t read_io_buf_{4096};
  std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>> probe_blooms_;
  std::vector<SpillSegmentId> probe_segs_;
  std::vector<uint64_t> probe_counts_;
  std::vector<uint64_t> probe_bytes_;
  std::vector<size_t> part_order_;
  std::mutex factory_mu_;
  std::mutex retry_mu_;
  std::vector<size_t> retry_parts_;
  std::atomic<size_t> next_part_{0};
  std::atomic<size_t> active_lanes_{0};
  std::atomic<bool> any_early_stop_{false};
  std::atomic<uint64_t> live_partitions_{0};
  std::mutex fatal_mu_;
  Status fatal_parallel_status_{Status::kSuccess};
  std::atomic<bool> failed_{false};
  bool opened_{false};
  bool parallel_opened_{false};
  Status fatal_error_{Status::kSuccess};
  std::vector<std::unique_ptr<WorkerLane>> lanes_;
};

bool IsPartitionChainSource(const PipelineSource* source) noexcept {
  if (const auto* deferred =
          dynamic_cast<const DeferredPipelineSource*>(source)) {
    source = deferred->Bound().get();
  }
  return dynamic_cast<const PartitionWiseChainSource*>(source) != nullptr ||
         dynamic_cast<const JoinPartitionChainSource*>(source) != nullptr;
}

[[nodiscard]] bool MapPartitionKeysBackwardThroughOps(
    std::span<const std::shared_ptr<PipelineOperator>> ops,
    std::span<const PartitionKeyColumn> in_keys,
    std::vector<PartitionKeyColumn>* mapped_out, bool allow_filter) {
  mapped_out->assign(in_keys.begin(), in_keys.end());
  for (size_t i = ops.size(); i > 0; --i) {
    const PipelineOperator* op = ops[i - 1].get();
    if (op == nullptr) return false;
    if (op->IsPassThrough()) continue;
    if (const auto* f = dynamic_cast<const FilterOp*>(op); f != nullptr) {
      if (!allow_filter || !f->IsParallelSafe() ||
          ContainsVolatileCall(f->Predicate())) {
        return false;
      }
      continue;
    }
    if (const auto* p = dynamic_cast<const ProjectOp*>(op); p != nullptr) {
      if (!p->IsParallelSafe()) return false;
      const auto& exprs = p->Expressions();
      for (const auto& ne : exprs) {
        if (ne.expression && ContainsVolatileCall(ne.expression)) return false;
      }
      const Schema& in_schema = p->InputSchema();
      for (PartitionKeyColumn& key : *mapped_out) {
        if (key.slot >= exprs.size()) return false;
        const Expression& e = exprs[key.slot].expression;
        if (!e || e->Type() != TypeTag::kColumnValue ||
            ContainsParameterSlot(e)) {
          return false;
        }
        const int off = in_schema.Offset(e->AsColumnValue().GetColumnName());
        if (off < 0 || static_cast<size_t>(off) >= in_schema.ColumnCount()) {
          return false;
        }
        const Column& sc = in_schema.GetColumn(static_cast<size_t>(off));
        if (sc.Type() != key.type || sc.IsUnsigned() != key.is_unsigned) {
          return false;
        }
        const Collation sc_coll = static_cast<Collation>(sc.GetCollation());
        const Collation expr_coll = CollationOfExpression(e);
        if ((expr_coll == Collation::kCaseInsensitive &&
             sc_coll == Collation::kBinary) ||
            (expr_coll == Collation::kBinary &&
             sc_coll == Collation::kCaseInsensitive)) {
          return false;
        }
        const Collation ec =
            (expr_coll == Collation::kCaseInsensitive ||
             sc_coll == Collation::kCaseInsensitive)
                ? Collation::kCaseInsensitive
                : (expr_coll == Collation::kBinary ? Collation::kBinary
                                                   : sc_coll);
        if (ec != key.collation) return false;
        key.slot = static_cast<slot_t>(off);
      }
      continue;
    }
    return false;
  }
  return true;
}

}  // namespace

std::shared_ptr<PipelineSource> MakeTileSegmentReaderSourceForTest(
    SpillStore* store, SpillSegmentId seg_id, uint64_t row_count,
    uint64_t est_bytes, size_t io_buf) {
  return std::make_shared<TileSegmentReaderSource>(store, seg_id, row_count,
                                                   est_bytes, io_buf);
}

Status WriteFramedChainTileForTest(SpillSegmentWriter* writer,
                                   const TileView& tile,
                                   uint32_t* framed_bytes_out) {
  std::string scratch;
  RETURN_IF_FAIL(EncodeFramedChainTile(tile, &scratch));
  RETURN_IF_FAIL(writer->Write(scratch.data(), scratch.size()));
  if (framed_bytes_out != nullptr) {
    *framed_bytes_out = static_cast<uint32_t>(scratch.size());
  }
  return Status::kSuccess;
}

std::optional<PartitionChainParticipant>
PipelineSink::DescribePartitionChainParticipant(
    const OocHashJoinContext* /*absorbed_join_ctx*/) const {
  return std::nullopt;
}

Status PipelineGraph::Verify() const {
  if (state_plan) {
    if (state_plan->bindings.size() != stages.size())
      return Status::kInvalidArgument;
    auto invalid = [&](size_t id) { return id > state_plan->symbols.size(); };
    for (size_t i = 0; i < stages.size(); ++i) {
      const auto& b = state_plan->bindings[i];
      if (stages[i].id != i || !b.source || invalid(b.source) ||
          invalid(b.sink) || invalid(b.output) ||
          std::ranges::any_of(b.operators, invalid))
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid Pipeline IR stage slot");
    }
  }

  if (!partition_chains.empty()) {
    std::vector<std::pair<size_t, size_t>> ranges;
    ranges.reserve(partition_chains.size());
    for (const auto& chain : partition_chains) {
      if (!chain) {
        return StatusError(StatusCode::kInvalidArgument,
                           "null L12 partition chain entry");
      }
      if (chain->stage_begin >= chain->stage_end ||
          chain->stage_end > stages.size() ||
          chain->stage_end - chain->stage_begin < 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid L12 partition chain stage range");
      }
      if (chain->key_spec.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "L12 partition chain requires non-empty key_spec");
      }
      if (chain->input_schema.ColumnCount() == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "L12 partition chain requires input_schema");
      }
      for (const auto& key : chain->key_spec) {
        if (key.slot >= chain->input_schema.ColumnCount()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "L12 partition chain key slot out of range");
        }
      }
      if (chain->requires_global_order) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "L12 partition chain forbidden when global order is required");
      }
      if (!chain->inputs_sealed) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "L12 partition chain requires all inputs sealed (kReady)");
      }
      if (chain->stage_sinks.size() != chain->stage_end - chain->stage_begin) {
        return StatusError(StatusCode::kInvalidArgument,
                           "L12 partition chain sink factory count mismatch");
      }
      for (const auto& factory : chain->stage_sinks) {
        if (!factory) {
          return StatusError(StatusCode::kInvalidArgument,
                             "L12 partition chain has null sink factory");
        }
      }
      if (chain->stage_end < stages.size() &&
          !stages[chain->stage_end - 1].output_binding) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "non-root L12 partition chain requires output_binding");
      }
      for (size_t k = chain->stage_begin; k < chain->stage_end; ++k) {
        if (k > chain->stage_begin) {
          for (const auto& op : stages[k].operators) {
            if (!IsAllowedChainStageOp(op.get())) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "L12 partition chain intermediate/final stage carries "
                  "unsupported operator");
            }
          }
        }
        const size_t max_ready =
            (k == chain->stage_begin) ? chain->stage_begin : k;
        if (stages[k].ready_after && *stages[k].ready_after > max_ready)
          return StatusError(
              StatusCode::kInvalidArgument,
              "L12 partition chain stage depends on unsealed stage");
        if (k > chain->stage_begin) {
          if (!stages[k - 1].output_binding ||
              stages[k].source != stages[k - 1].output_binding) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "L12 partition chain stage source must match predecessor");
          }
          for (const auto& pub : stages[k].publications) {
            if (pub.writer >= chain->stage_begin && pub.writer != k - 1) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "L12 partition chain stage depends on unsealed stage");
            }
          }
        }
        if (k + 1 < chain->stage_end && stages[k].output_binding) {
          for (size_t j = 0; j < stages.size(); ++j) {
            if (j >= chain->stage_begin && j < chain->stage_end) continue;
            if (stages[j].source == stages[k].output_binding) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "L12 partition chain internal output_binding referenced "
                  "externally");
            }
          }
        }
      }
      ranges.emplace_back(chain->stage_begin, chain->stage_end);
    }
    std::sort(ranges.begin(), ranges.end());
    for (size_t i = 1; i < ranges.size(); ++i) {
      if (ranges[i].first < ranges[i - 1].second) {
        return StatusError(StatusCode::kInvalidArgument,
                           "overlapping L12 partition chains");
      }
    }
  }

  for (size_t i = 0; i < stages.size(); ++i) {
    const auto& st = stages[i];
    auto invalid = [&](const std::string& why) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Pipeline stage " + std::to_string(i) + ": " + why);
    };
    if (st.ready_after && *st.ready_after > i)
      return invalid("reader precedes publication");
    for (const auto& edge : st.publications) {
      if (!st.ready_after || edge.writer >= *st.ready_after ||
          edge.ready != LambValue::ReadyAfter(stages[edge.writer].completion))
        return invalid("invalid filter publication");
      const auto* writer =
          dynamic_cast<const OocHashBuildSink*>(stages[edge.writer].sink.get());
      if (!writer || !writer->State() || !writer->State()->publication)
        return invalid("filter publication without hash writer");
    }
    const auto* hash = dynamic_cast<const OocHashBuildSink*>(st.sink.get());
    if (hash && hash->State() && hash->State()->publication) {
      const auto& publication = *hash->State()->publication;
      if (st.output_binding || publication.writer != i ||
          st.completion != publication.build.Done())
        return invalid("hash completion belongs to a different writer");
    } else if (st.completion &&
               (!st.sink || !st.output_binding || !st.completion->result)) {
      return invalid("completion without a writer");
    }
    // A chain of probes can be embedded in a single consuming stage.
    const PipelineSource* input = st.source.get();
    while (auto* probe =
               dynamic_cast<const OocAdaptiveHashProbeSource*>(input)) {
      auto* state = probe->State();
      if (!state) return invalid("missing hash state");
      if (state->publication) {
        const auto& pub = *state->publication;
        if (pub.writer >= i ||
            (st.ready_after && *st.ready_after <= pub.writer) ||
            probe->RequiredReady() != pub.build.Ready())
          return invalid(
              "probe precedes hash publication or reads a different result");
        auto* writer = dynamic_cast<const OocHashBuildSink*>(
            stages[pub.writer].sink.get());
        if (!writer || writer->State() != state)
          return invalid("probe and writer do not share the same hash state");
      } else if (probe->RequiredReady()) {
        return invalid("missing hash publication");
      }
      input = probe->ProbeInput();
    }
    if (st.output_binding) {
      if (!st.output_binding->CanPublish(st.completion))
        return invalid("mismatched completion before publication");
      auto owner = st.output_binding->UpstreamStageId();
      if (owner && *owner != i)
        return invalid("output belongs to a different writer");
    }
    auto* source = dynamic_cast<const DeferredPipelineSource*>(input);
    if (!source) continue;
    auto owner = source->UpstreamStageId();
    if (!owner) continue;
    if (*owner >= i || stages[*owner].output_binding.get() != source ||
        !stages[*owner].sink)
      return invalid("invalid deferred input writer");
    if (st.ready_after && *st.ready_after <= *owner)
      return invalid("missing deferred input dependency");
  }
  return Status::kSuccess;
}

static size_t StageWaveEnd(std::span<const PipelineStage> stages, size_t begin,
                           std::span<const PipelineStageState> active = {}) {
  size_t end = begin;
  while (end + 1 < stages.size()) {
    const auto& st = stages[end];
    const auto& source = active.empty() ? st.source : active[end].source;
    const auto& binding =
        active.empty() ? st.output_binding : active[end].output_binding;
    if (!st.ready_after || *st.ready_after > begin || !source ||
        source->HasRuntimeFilterDependency() || binding ||
        (!active.empty() && active[end].completed))
      break;
    ++end;
  }
  return std::max(begin + 1, end);
}

size_t PipelineGraph::WaveEnd(size_t begin) const {
  return StageWaveEnd(stages, begin);
}

namespace {
// Admit only directly bound hash builds, with enough budget for all of the
// admitted sinks. The caller preserves the prefix fence at both boundaries.
size_t ExtendBuildGroup(std::span<const PipelineStageState> active,
                        size_t begin, size_t end, const PipelineContext& ctx) {
  if (end + 1 >= active.size() || active[end].layout->publications.empty() ||
      ctx.grant.SpillRequested())
    return end;
  // Look past one blocked build for a second ready task. Do not repeatedly
  // scan the entire suffix of a serial dependency chain.
  const bool singleton = end == begin + 1;
  if (singleton &&
      (end + 2 >= active.size() || active[end + 1].layout->ready_after != 0))
    return end;
  const size_t granted = ctx.grant.GrantedBytes();
  const size_t available =
      ctx.grant.Unlimited()
          ? ctx.OperatorBudgetBytes()
          : granted - std::min(granted, ctx.grant.UsedBytes());
  size_t floor = 0;
  for (size_t i = begin; i + 1 < active.size(); ++i) {
    const auto& st = active[i];
    const auto& layout = *st.layout;
    const auto* sink = dynamic_cast<const OocHashBuildSink*>(st.sink.get());
    if (!sink || !sink->State() || !sink->State()->publication ||
        !layout.ready_after || st.inherited || st.completed ||
        st.output_binding || !st.source ||
        st.source->HasRuntimeFilterDependency())
      break;
    floor = std::max(floor, sink->MinWorkerBudgetBytes());
    if (available / (i + 1 - begin) < floor) break;
    if (i < end) continue;
    // A later independent build (explicit prefix zero) is ready even if
    // its immediate predecessor is waiting for a publication. A nonzero
    // prefix still needs the complete set of named writers.
    if (!HasExactPublications(layout)) break;
    ++end;
  }
  // If the independent build did not pass admission, keep the original
  // serial budget and allow the next wave to form after its writer commits.
  return singleton && end < begin + 3 ? begin + 1 : end;
}

}  // namespace

Status PipelineRunner::Initialize() {
  if (initialized_) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(verification_);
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
    acquired.EnableAutoGrow(true);
    grant = std::move(acquired);
  }

  // Derive DOP from OperatorBudgetBytes() so DOP matches sink budgets.
  ctx_ = std::make_unique<PipelineContext>(txn_, std::move(grant));
  root_arena_ = MakePipelineWireArena();
  ctx_->subquery_executor = graph_.subquery_executor;
  ctx_->shared_cte_states = std::move(shared_cte_states_);
  // A CTE used only inside independent calls has no producer in the
  // parent graph. Reserve a publication slot, but leave execution lazy
  // so unreachable branches cannot raise errors.
  const auto& calls = ctx_->subquery_executor.calls;
  if (calls && calls->entries.size() > 1 &&
      (!frame_ || (frame_->captures.empty() && frame_->deltas.empty()))) {
    std::map<uint64_t, const Schema*> seen;
    for (const auto& entry : calls->entries) {
      if (!entry.target || !entry.binding || !entry.binding->cacheable ||
          !entry.binding->captures.empty())
        continue;
      for (const auto& [id, state] : entry.target->shared_cte_states) {
        if (ctx_->shared_cte_states.contains(id) ||
            (frame_ && frame_->publications.contains(id)))
          continue;
        auto [it, inserted] = seen.emplace(id, &state->schema);
        if (inserted || *it->second != state->schema) continue;
        auto slot = std::make_shared<OocSharedCteState>(state->schema);
        slot->owner = ctx_.get();
        ctx_->shared_cte_states.emplace(id, std::move(slot));
      }
    }
  }
  if (ctx_->subquery_executor.calls && !ctx_->shared_cte_states.empty()) {
    auto scope = std::make_shared<PipelineFrame>();
    if (frame_) *scope = *frame_;
    for (const auto& [id, state] : ctx_->shared_cte_states) {
      state->PinForCalls();
      scope->publications[id] = state;
    }
    ctx_->subquery_executor.frame = std::move(scope);
  } else if (frame_) {
    ctx_->subquery_executor.frame = frame_;
  }
  // R10: Enable kDone ref-counted release only for internal shared CTE states
  // produced in this executor and not pinned for sibling/nested calls or
  // frames.
  if (!ctx_->shared_cte_states.empty()) {
    std::unordered_set<const OocSharedCteState*> local_producers;
    for (const auto& stage : stages_) {
      if (const auto* cte_sink =
              dynamic_cast<const OocSharedCteSink*>(stage.sink.get());
          cte_sink != nullptr && cte_sink->State() != nullptr) {
        local_producers.insert(cte_sink->State());
      }
    }
    for (const auto& [id, state] : ctx_->shared_cte_states) {
      if (!state) continue;
      const bool in_frame = frame_ && frame_->publications.contains(id);
      if (state->owner != nullptr || in_frame ||
          !local_producers.contains(state.get())) {
        state->PinForCalls();
      } else if (state->remaining_readers.load(std::memory_order_acquire) > 0) {
        state->EnableEagerRelease();
      }
    }
  }

  // Snapshot L12 activation once before SharedSnapshotScanHub wiring and wave
  // execution so grant pressure rising during earlier waves cannot flip a
  // chain mid-Initialize and break the hub's shared-reader contract or wave
  // capping.
  std::vector<uint8_t> chain_active(graph_.partition_chains.size(), 0);
  for (size_t ci = 0; ci < graph_.partition_chains.size(); ++ci) {
    if (graph_.partition_chains[ci] &&
        ShouldRunPartitionChain(*graph_.partition_chains[ci], *ctx_)) {
      chain_active[ci] = 1;
    }
  }

  std::shared_ptr<PipelineSource> auto_root_chain_source;
  // R8d: Share any duplicate top-level PipelineSource across sibling stages
  // via a bounded QueryMemoryGrant-billed SharedSnapshotScanHub with solo-scan
  // fallback so concurrent/sequential readers never race or buffer unboundedly.
  // Skip sources that are runtime-filter targets (to prevent one stage's join
  // filter from dropping rows needed by another stage), parallel-pull sources,
  // non-resettable sources, or self-managing sources.
  {
    bool has_opaque_transfer_filter_sink = false;
    std::unordered_set<const PipelineSource*> rf_targets;
    std::unordered_set<const PipelineSource*> transfer_targets;
    std::unordered_set<size_t> transfer_stages;
    for (size_t i = 0; i < stages_.size(); ++i) {
      const auto& st = stages_[i];
      if (dynamic_cast<const OocTransferFilterBuildSink*>(st.sink.get()) !=
          nullptr) {
        transfer_stages.insert(i);
        if (st.source != nullptr) {
          // Guard against wrapping a hand-built source shared with a transfer
          // sink; lowered transfer stages always allocate distinct scans.
          rf_targets.insert(st.source.get());
        }
        if (frame_ != nullptr || st.layout == nullptr ||
            !st.layout->has_explicit_transfer_targets) {
          has_opaque_transfer_filter_sink = true;
        } else {
          for (const auto& weak_tgt : st.layout->transfer_filter_targets) {
            if (auto tgt = weak_tgt.lock()) {
              rf_targets.insert(tgt.get());
              transfer_targets.insert(tgt.get());
            } else {
              has_opaque_transfer_filter_sink = true;
            }
          }
        }
      }
      if (const auto* hb = dynamic_cast<const OocHashBuildSink*>(st.sink.get());
          hb != nullptr && hb->State() != nullptr) {
        const auto& sp = hb->State()->spec;
        if (sp.runtime_filter_probe_target != nullptr) {
          rf_targets.insert(sp.runtime_filter_probe_target.get());
        }
        if (sp.semi_build_rf_target != nullptr) {
          rf_targets.insert(sp.semi_build_rf_target.get());
        }
        for (const auto& b : sp.runtime_filter_bindings) {
          if (b.probe_target != nullptr) {
            rf_targets.insert(b.probe_target.get());
          }
        }
      }
    }
    if (!has_opaque_transfer_filter_sink && !transfer_targets.empty()) {
      auto source_uses_transfer = [&](auto&& self, const PipelineSource* src,
                                      size_t depth) -> bool {
        if (src == nullptr) return false;
        if (transfer_targets.contains(src)) return true;
        if (depth >= 64) return true;  // Fail closed on unexpectedly deep DAG.
        if (const auto* probe =
                dynamic_cast<const OocAdaptiveHashProbeSource*>(src)) {
          return self(self, probe->ProbeSourcePtr().get(), depth + 1);
        }
        if (const auto* concat = dynamic_cast<const OocConcatSource*>(src)) {
          return std::ranges::any_of(concat->Inputs(), [&](const auto& in) {
            return self(self, in.source.get(), depth + 1);
          });
        }
        if (const auto* def =
                dynamic_cast<const DeferredPipelineSource*>(src)) {
          return self(self, def->Bound().get(), depth + 1);
        }
        return false;
      };
      for (size_t i = 0; i < stages_.size(); ++i) {
        if (source_uses_transfer(source_uses_transfer, stages_[i].source.get(),
                                 0)) {
          transfer_stages.insert(i);
        }
      }
    }
    // Pre-size explain capture buffers before A5 fan-out wiring absorbs
    // consumer stages so RenderStageTree preserves every branch's full explain.
    if (graph_.capture_explain && stages_.size() > 1) {
      if (stages_.size() > stage_source_dumps_.size()) {
        stage_source_dumps_.resize(stages_.size());
      }
      if (stages_.size() > stage_descriptions_.size()) {
        stage_descriptions_.resize(stages_.size());
      }
    }
    // A5 (L2): Co-execute multi-consumer blocking branches sharing a CTE,
    // materialized source, or base table scan in a single fan-out pass.
    if (!has_opaque_transfer_filter_sink) {
      WireMultiConsumerFanout(chain_active, rf_targets, transfer_stages);
    }
    // A4 (L12): Auto-wire co-partitioned HashJoin -> GroupAgg/Distinct and
    // consecutive same-HashSpec blocking chains under memory pressure.
    if (!has_opaque_transfer_filter_sink) {
      RETURN_IF_FAIL(AutoWirePartitionChains(
          chain_active, &auto_root_chain_source, transfer_stages));
    }
    if (!has_opaque_transfer_filter_sink) {
      std::map<PipelineSource*, std::vector<size_t>> shared_sources;
      for (size_t i = 0; i < stages_.size(); ++i) {
        if (stages_[i].completed || transfer_stages.contains(i)) continue;
        auto* src = stages_[i].source.get();
        if (src == nullptr || rf_targets.contains(src) ||
            IsInActivePartitionChain(graph_.partition_chains, chain_active,
                                     i) ||
            src->HasRuntimeFilterDependency() ||
            (stages_[i].layout != nullptr &&
             !stages_[i].layout->publications.empty()) ||
            src->SupportsParallelPull() || !src->CanReset() ||
            dynamic_cast<OocSharedCteSource*>(src) != nullptr ||
            dynamic_cast<DeferredPipelineSource*>(src) != nullptr ||
            dynamic_cast<OocAdaptiveHashProbeSource*>(src) != nullptr) {
          continue;
        }
        shared_sources[src].push_back(i);
      }
      for (const auto& [raw_src, stage_ids] : shared_sources) {
        if (stage_ids.size() < 2) continue;
        constexpr size_t kMaxSharedScanQueueBytes = size_t{256} << 10;
        const size_t op_budget = ctx_->OperatorBudgetBytes();
        const size_t max_queue_bytes =
            op_budget > 0
                ? std::min(kMaxSharedScanQueueBytes,
                           std::max<size_t>(size_t{4} << 10, op_budget / 4))
                : kMaxSharedScanQueueBytes;
        auto hub = std::make_shared<SharedSnapshotScanHub>(
            stages_[stage_ids[0]].source, stage_ids.size(), max_queue_bytes,
            &ctx_->grant);
        for (size_t r = 0; r < stage_ids.size(); ++r) {
          stages_[stage_ids[r]].source = hub->CreateReader(r);
        }
      }
    }
  }

  active_plan_version_ = std::make_shared<ExecutionPlanVersion>();
  ctx_->plan_version = active_plan_version_;
  l1a_records_.clear();
  l1a_reopt_attempts_ = 0;
  l1a_reopt_total_ns_ = 0;
  last_l1a_signature_ = 0;
  const size_t min_dop_bytes = size_t{64} << 10;
  ctx_->permitted_dop = QueryMemoryGrant::ComputeEffectiveDop(
      graph_.requested_dop, ctx_->OperatorBudgetBytes(), min_dop_bytes);
  ctx_->auto_dop_sizing = graph_.auto_dop_minimum.has_value();
  if (!frame_ && ctx_->permitted_dop == graph_.requested_dop)
    ctx_->auto_dop_minimum = graph_.auto_dop_minimum;
  ScopedStatementAsyncTierSubmits submits_scope(&ctx_->async_tier_submits);
  jit_detail::ScopedThreadJitCompileSink jit_compile_scope(
      &ctx_->jit_compile_ns, &ctx_->jit_compiles);
  OocQueryScope ooc_scope(&ctx_->ooc_metrics, &ctx_->grant);

  if (stages_.empty()) {
    return StatusError(StatusCode::kRuntimeError,
                       "pipeline graph has no stages");
  }

  if (graph_.capture_explain || ThreadRuntimeProfiling())
    stage_metrics_ = std::make_unique<StageMetrics[]>(stages_.size());
  const bool has_blocking_stage =
      stages_.size() > 1 ||
      (!stages_.empty() && stages_.back().sink != nullptr);
  if (graph_.capture_explain && has_blocking_stage) {
    if (stages_.size() > stage_source_dumps_.size()) {
      stage_source_dumps_.resize(stages_.size());
    }
    if (stages_.size() > stage_descriptions_.size()) {
      stage_descriptions_.resize(stages_.size());
    }
  }

  ctx_->publish_stage = [this](size_t id) -> Status {
    if (id >= stages_.size()) return Status::kInvalidArgument;
    auto& stage = stages_[id];
    if (!stage.output_binding || !stage.output_binding->OnDemand())
      return Status::kInvalidArgument;
    RETURN_IF_FAIL(ctx_->CheckCancelled());
    return ExecuteBlockingStages({&stage, 1});
  };
  bool handled_root_by_chain = false;
  if (auto_root_chain_source != nullptr) {
    root_source_ = std::move(auto_root_chain_source);
    root_ops_.clear();
    handled_root_by_chain = true;
  }
  for (size_t i = 0; i + 1 < stages_.size();) {
    if (const std::optional<size_t> chain_idx =
            FindActivePartitionChain(graph_.partition_chains, chain_active, i);
        chain_idx.has_value()) {
      const auto& chain_sp = graph_.partition_chains[*chain_idx];
      const PipelinePartitionChain* chain = chain_sp.get();
      ++ctx_->partition_chains_wired;
      std::vector<std::vector<std::shared_ptr<PipelineOperator>>> stage_ops;
      const size_t chain_len = chain->stage_end - chain->stage_begin;
      stage_ops.resize(chain_len);
      for (size_t s = 1; s < chain_len; ++s) {
        stage_ops[s] = stages_[i + s].operators;
      }
      std::shared_ptr<PipelineSource> chain_src =
          std::make_shared<PartitionWiseChainSource>(
              chain_sp, stages_[i].source, stages_[i].operators,
              std::move(stage_ops));
      if (chain->stage_end < stages_.size()) {
        auto& out_stage = stages_[chain->stage_end - 1];
        if (!out_stage.output_binding || !out_stage.layout) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "non-root L12 partition chain missing output_binding or layout");
        }
        RETURN_IF_FAIL(out_stage.output_binding->Bind(
            std::move(chain_src), out_stage.layout->completion));
        i = chain->stage_end;
        continue;
      }
      if (chain->stage_end > 0) {
        auto& out_stage = stages_[chain->stage_end - 1];
        out_stage.source = chain_src;
        if (out_stage.output_binding != nullptr) {
          chain_src->SetRuntimeFactCounter(
              out_stage.output_binding->RuntimeFactCounterPtr());
        }
      }
      root_source_ = std::move(chain_src);
      root_ops_.clear();
      handled_root_by_chain = true;
      break;
    }
    const auto& binding = stages_[i].output_binding;
    if (stages_[i].inherited || stages_[i].completed ||
        (binding && binding->OnDemand())) {
      ++i;
      continue;
    }
    const bool cur_is_fanout = dynamic_cast<const FanoutPipelineSink*>(
                                   stages_[i].sink.get()) != nullptr;
    const size_t initial_end = (!cur_is_fanout && ctx_->permitted_dop > 1)
                                   ? StageWaveEnd(graph_.stages, i, stages_)
                                   : i + 1;
    size_t end = (!cur_is_fanout && ctx_->permitted_dop > 1 && !frame_)
                     ? ExtendBuildGroup(stages_, i, initial_end, *ctx_)
                     : initial_end;
    for (size_t k = i + 1; k < end; ++k) {
      if (stages_[k].completed || dynamic_cast<const FanoutPipelineSink*>(
                                      stages_[k].sink.get()) != nullptr) {
        end = k;
        break;
      }
    }
    for (size_t ci = 0; ci < graph_.partition_chains.size(); ++ci) {
      const auto& chain = graph_.partition_chains[ci];
      if (chain_active[ci] != 0 && chain && chain->stage_begin > i &&
          chain->stage_begin < end) {
        end = chain->stage_begin;
      }
    }
    ctx_->BeginWave(std::span(stages_).subspan(i, end - i));
    RETURN_IF_FAIL(
        ExecuteBlockingStages(std::span(stages_).subspan(i, end - i)));
    RETURN_IF_FAIL(EvaluateL1aWaveBoundary(end, chain_active));
    i = end;
  }

  std::optional<OocQueryScope> root_scope;
  EnterStage(root_scope, stages_.size() - 1);
  PipelineStageState& root = stages_.back();
  ctx_->BeginWave(std::span(stages_).last(1));
  if (handled_root_by_chain) {
    // root_source_ already bound to PartitionWiseChainSource.
  } else if (root.sink != nullptr) {
    auto binding = std::make_shared<DeferredPipelineSource>("RootSinkOutput");
    root.output_binding = binding;
    RETURN_IF_FAIL(ExecuteBlockingStages({&root, 1}));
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
  bool root_ops_rewritten = false;
  fused_root_filter_.reset();
  if (!handled_root_by_chain && root.sink == nullptr && root_source_) {
    size_t ref_cnt = 0;
    for (const auto& st : stages_) {
      if (st.source.get() == root_source_.get()) ++ref_cnt;
    }
    if (ref_cnt <= 1) {
      TryFuseTupleSourceOperators(root_source_.get(), root_ops_,
                                  &fused_root_filter_, &root_ops_rewritten);
    }
  }
  size_t root_dop = 1;
  if (handled_root_by_chain && root_source_->SupportsParallelPull() &&
      root_source_->SupportsParallelRoot()) {
    PipelineStageState chain_root;
    chain_root.layout = root.layout;
    chain_root.ordinal = root.ordinal;
    chain_root.source = root_source_;
    root_dop = ComputeStageDop(ctx_.get(), chain_root);
  } else if (!handled_root_by_chain && !root.sink) {
    root_dop = ComputeStageDop(ctx_.get(), root);
  }
  if (root_dop > 1) {
    RETURN_IF_FAIL(root_source_->OpenParallel(ctx_.get(), root_dop));
    ASSIGN_OR_RETURN(std::vector<OpVec>, wops,
                     BuildWorkerOpChains(ctx_.get(), root_ops_, root_dop));
    root_worker_ops_ = std::move(wops);
    root_workers_.assign(root_dop, PullState::kReading);
    root_parallel_dop_ = root_dop;
    ctx_->effective_dop = std::max(ctx_->effective_dop, root_dop);
  } else {
    RETURN_IF_FAIL(root_source_->Open(ctx_.get()));
    for (const auto& op : root_ops_) {
      RETURN_IF_FAIL(op->Open(ctx_.get()));
    }
  }
  root_source_->MarkObservedStarted();
  if (fused_root_filter_) fused_root_filter_->MarkObservedStarted();
  for (const auto& op : root_ops_) {
    op->MarkObservedStarted();
  }
  root_code_ = (frame_ && !root_ops_rewritten && !handled_root_by_chain &&
                root.sink == nullptr)
                   ? &graph_.batches.back()
                   : &local_root_code_.emplace(
                         LowerBatch(root_ops_, true, root_dop == 1));
  root_jit_batches_before_ = ctx_->TotalLambJitBatches();
  root_nested_jit_batches_ = 0;
  root_jit_stage_counted_ = false;
  ++(root_code_->Native() ? ctx_->native_stages : ctx_->interpreted_stages);
  completed_metrics_ = SnapshotMetrics();
  initialized_ = true;
  return Status::kSuccess;
}

PipelineExecutionMetrics PipelineRunner::SnapshotMetrics() const {
  PipelineExecutionMetrics m = ctx_ ? ctx_->Snapshot() : completed_metrics_;
  m.l1a_plan_generation =
      active_plan_version_ ? active_plan_version_->generation : 1;
  m.l1a_records = l1a_records_;
  return m;
}

void PipelineRunner::WireMultiConsumerFanout(
    std::span<const uint8_t> chain_active,
    const std::unordered_set<const PipelineSource*>& rf_targets,
    const std::unordered_set<size_t>& excluded_stages) {
  if (stages_.size() < 3 || !ctx_) return;
  const size_t blocking_end = stages_.size() - 1;  // exclude root stage
  auto capture_absorbed_explain = [&](size_t idx) {
    if (!graph_.capture_explain || idx >= stages_.size()) return;
    if (idx < stage_descriptions_.size() && stage_descriptions_[idx].empty()) {
      stage_descriptions_[idx] = FormatStageDescription(stages_[idx]);
    }
    if (idx < stage_source_dumps_.size() && stage_source_dumps_[idx].empty()) {
      ScopedRenderExecutor render_guard(this);
      std::ostringstream oss;
      RenderStageTree(idx, oss, /*indent=*/0, /*is_dump=*/true);
      stage_source_dumps_[idx] = oss.str();
    }
  };

  // Promoting UNION ALL `OnDemand` branch sinks into eager fanout is sound
  // when we are not inside a sub-frame (e.g. EXISTS) that may stop pulling
  // before opening later branches, no stage has a `LimitOp`, and the branch
  // feeds directly into the root streaming `OocConcatSource` rather than a
  // downstream blocking stage (whose `QueryMemoryGrant::OperatorBudgetBytes()`
  // share would otherwise be divided across all K eagerly materialized branch
  // outputs' live `ActiveConsumerGuard`s simultaneously, e.g. ROLLUP ->
  // Window).
  const bool graph_has_limit_op =
      std::ranges::any_of(stages_, [](const PipelineStageState& st) {
        return std::ranges::any_of(st.operators, [](const OpPtr& op) {
          return dynamic_cast<const LimitOp*>(op.get()) != nullptr;
        });
      });
  std::unordered_set<const DeferredPipelineSource*> root_concat_deferred;
  if (!frame_ && !graph_has_limit_op && stages_.back().sink == nullptr) {
    auto collect_concat_deferred = [&](auto&& self,
                                       const PipelineSource* src) -> void {
      if (const auto* concat = dynamic_cast<const OocConcatSource*>(src)) {
        for (const auto& input : concat->Inputs()) {
          if (const auto* def = dynamic_cast<const DeferredPipelineSource*>(
                  input.source.get())) {
            root_concat_deferred.insert(def);
          } else {
            self(self, input.source.get());
          }
        }
      }
    };
    collect_concat_deferred(collect_concat_deferred,
                            stages_.back().source.get());
  }

  auto is_consumer_eligible = [&](size_t idx) -> bool {
    if (idx >= blocking_end || excluded_stages.contains(idx)) return false;
    const auto& st = stages_[idx];
    if (st.inherited || st.completed || st.sink == nullptr ||
        (st.output_binding && st.output_binding->OnDemand() &&
         !root_concat_deferred.contains(st.output_binding.get()))) {
      return false;
    }
    if (IsInActivePartitionChain(graph_.partition_chains, chain_active, idx)) {
      return false;
    }
    if (dynamic_cast<const OocSharedCteSink*>(st.sink.get()) != nullptr ||
        dynamic_cast<const OocTransferFilterBuildSink*>(st.sink.get()) !=
            nullptr ||
        dynamic_cast<const OocSetOpInputSink*>(st.sink.get()) != nullptr ||
        dynamic_cast<const FanoutPipelineSink*>(st.sink.get()) != nullptr) {
      return false;
    }
    if (const auto* hb = dynamic_cast<const OocHashBuildSink*>(st.sink.get());
        hb != nullptr && hb->State() != nullptr) {
      const auto& sp = hb->State()->spec;
      if (sp.semi_reduction || sp.allow_build_side_flip ||
          sp.surrogate_dim_spec.has_value()) {
        return false;
      }
    }
    return true;
  };

  auto deps_satisfied_at = [&](size_t consumer_idx, size_t target_idx,
                               bool allow_target_as_writer) -> bool {
    const PipelineStage* layout = stages_[consumer_idx].layout;
    if (layout != nullptr) {
      for (const auto& pub : layout->publications) {
        const bool writer_on_demand =
            pub.writer < stages_.size() &&
            stages_[pub.writer].output_binding != nullptr &&
            stages_[pub.writer].output_binding->OnDemand();
        const bool ok_writer =
            (pub.writer < target_idx && !writer_on_demand) ||
            (allow_target_as_writer && pub.writer == target_idx) ||
            (pub.writer < stages_.size() && stages_[pub.writer].completed);
        if (!ok_writer) return false;
      }
      if (layout->ready_after.has_value()) {
        const size_t ra = *layout->ready_after;
        const size_t start_check =
            allow_target_as_writer ? (target_idx + 1) : target_idx;
        for (size_t s = start_check; s < ra && s < stages_.size(); ++s) {
          if (!stages_[s].completed && !stages_[s].inherited) {
            return false;
          }
        }
      }
    }
    // Never hoist a consumer across an intermediate unmaterialized CTE (which a
    // scalar/correlated subquery inside the consumer's operators could read) or
    // across an uncompleted transfer-filter build stage.
    for (size_t s = target_idx + 1; s < consumer_idx; ++s) {
      if (!stages_[s].completed && !stages_[s].inherited &&
          (dynamic_cast<const OocSharedCteSink*>(stages_[s].sink.get()) !=
               nullptr ||
           dynamic_cast<const OocTransferFilterBuildSink*>(
               stages_[s].sink.get()) != nullptr)) {
        return false;
      }
    }
    return true;
  };

  // Pass 1 (Pattern A): Bypass OocSharedCteSink when ALL live readers are
  // co-executable blocking stages, eliminating CTE materialization and reading
  // the upstream source exactly once.
  for (size_t p = 0; p < blocking_end; ++p) {
    auto& prod = stages_[p];
    if (prod.inherited || prod.completed || prod.source == nullptr ||
        excluded_stages.contains(p) ||
        (prod.output_binding && prod.output_binding->OnDemand()) ||
        IsInActivePartitionChain(graph_.partition_chains, chain_active, p) ||
        rf_targets.contains(prod.source.get())) {
      continue;
    }
    auto* cte_sink = dynamic_cast<OocSharedCteSink*>(prod.sink.get());
    if (cte_sink == nullptr) continue;
    const OocSharedCteState* cte = cte_sink->State();
    if (cte == nullptr || cte->owner != nullptr ||
        cte->pinned_for_calls.load(std::memory_order_acquire)) {
      continue;
    }
    const size_t total_readers =
        cte->remaining_readers.load(std::memory_order_acquire);
    if (total_readers < 2) continue;

    // Ensure root stage does not read this CTE directly.
    if (const auto* root_cte = dynamic_cast<const OocSharedCteSource*>(
            stages_.back().source.get());
        root_cte != nullptr && root_cte->State() == cte) {
      continue;
    }

    std::vector<size_t> consumers;
    bool abort_cte = false;
    for (size_t c = p + 1; c < blocking_end; ++c) {
      auto* cte_src =
          dynamic_cast<OocSharedCteSource*>(stages_[c].source.get());
      if (cte_src == nullptr || cte_src->State() != cte) continue;
      if (!is_consumer_eligible(c) ||
          !deps_satisfied_at(c, p, /*allow_target_as_writer=*/true)) {
        abort_cte = true;
        break;
      }
      consumers.push_back(c);
    }
    if (abort_cte || consumers.size() != total_readers) continue;

    std::vector<FanoutPipelineSink::Branch> branches;
    branches.reserve(consumers.size());
    for (const size_t c : consumers) {
      capture_absorbed_explain(c);
      auto& cst = stages_[c];
      if (cst.output_binding) cst.output_binding->ClearOnDemand();
      if (auto* cte_src = dynamic_cast<OocSharedCteSource*>(cst.source.get())) {
        cte_src->MarkDone();
      }
      branches.push_back(FanoutPipelineSink::Branch{
          .name = cst.layout ? cst.layout->name : std::string("FanoutBranch"),
          .prefix_filter = nullptr,
          .post_filter_projection = std::nullopt,
          .operators = std::move(cst.operators),
          .sink = std::move(cst.sink),
          .output_binding = std::move(cst.output_binding),
          .completion = cst.layout ? cst.layout->completion : std::nullopt,
          .input_projection = std::nullopt,
      });
      cst.source.reset();
      cst.completed = true;
    }
    const size_t k = branches.size();
    prod.sink = std::make_shared<FanoutPipelineSink>(std::move(branches));
    prod.output_binding.reset();
    ++ctx_->multi_consumer_fanout_groups;
    ctx_->multi_consumer_fanout_branches += k;
  }

  // Pass 2 (Pattern B1/B2): Co-execute >= 2 eligible blocking stages sharing
  // the same OocSharedCteState, DeferredPipelineSource, or PipelineSource*.
  {
    std::map<std::pair<uint8_t, const void*>, std::vector<size_t>> by_key;
    for (size_t c = 0; c < blocking_end; ++c) {
      if (!is_consumer_eligible(c)) continue;
      PipelineSource* src = stages_[c].source.get();
      if (src == nullptr || rf_targets.contains(src) ||
          src->HasRuntimeFilterDependency()) {
        continue;
      }
      if (const auto* cte_src = dynamic_cast<const OocSharedCteSource*>(src);
          cte_src != nullptr && cte_src->State() != nullptr) {
        by_key[{1, cte_src->State()}].push_back(c);
      } else if (const auto* def_src =
                     dynamic_cast<const DeferredPipelineSource*>(src);
                 def_src != nullptr && !def_src->OnDemand()) {
        by_key[{2, def_src}].push_back(c);
      } else if (dynamic_cast<const OocAdaptiveHashProbeSource*>(src) ==
                 nullptr) {
        by_key[{3, src}].push_back(c);
      }
    }
    for (const auto& [key, group] : by_key) {
      if (group.size() < 2) continue;
      const size_t leader = group.front();
      std::vector<size_t> selected{leader};
      for (size_t idx = 1; idx < group.size(); ++idx) {
        const size_t c = group[idx];
        if (deps_satisfied_at(c, leader, /*allow_target_as_writer=*/false)) {
          selected.push_back(c);
        }
      }
      if (selected.size() < 2) continue;
      std::vector<FanoutPipelineSink::Branch> branches;
      branches.reserve(selected.size());
      for (size_t m = 0; m < selected.size(); ++m) {
        const size_t c = selected[m];
        capture_absorbed_explain(c);
        auto& cst = stages_[c];
        if (cst.output_binding) cst.output_binding->ClearOnDemand();
        branches.push_back(FanoutPipelineSink::Branch{
            .name = cst.layout ? cst.layout->name : std::string("FanoutBranch"),
            .prefix_filter = nullptr,
            .post_filter_projection = std::nullopt,
            .operators = std::move(cst.operators),
            .sink = std::move(cst.sink),
            .output_binding = std::move(cst.output_binding),
            .completion = cst.layout ? cst.layout->completion : std::nullopt,
            .input_projection = std::nullopt,
        });
        if (m > 0) {
          if (auto* cte_src =
                  dynamic_cast<OocSharedCteSource*>(cst.source.get())) {
            cte_src->MarkDone();
          }
          cst.source.reset();
          cst.completed = true;
        }
      }
      const size_t k = branches.size();
      stages_[leader].operators.clear();
      stages_[leader].sink =
          std::make_shared<FanoutPipelineSink>(std::move(branches));
      stages_[leader].output_binding.reset();
      ++ctx_->multi_consumer_fanout_groups;
      ctx_->multi_consumer_fanout_branches += k;
    }
  }

  // Pass 3 (Pattern B3): Co-execute >= 2 eligible blocking stages scanning the
  // same base Table* via ParallelTableScanSource in a single shared scan pass.
  {
    std::map<const Table*, std::vector<size_t>> by_table;
    for (size_t c = 0; c < blocking_end; ++c) {
      if (!is_consumer_eligible(c)) continue;
      auto* ptss =
          dynamic_cast<ParallelTableScanSource*>(stages_[c].source.get());
      if (ptss == nullptr || !ptss->CanCoExecuteBaseScan() ||
          rf_targets.contains(ptss)) {
        continue;
      }
      // Fail closed if peek_compares exist without an explicit FilterOp or
      // pushed RowFilterConjuncts covering them.
      if (!ptss->HasRowFilter() && !ptss->PeekCompares().empty()) {
        const bool has_filter =
            std::ranges::any_of(stages_[c].operators, [](const OpPtr& op) {
              return dynamic_cast<const FilterOp*>(op.get()) != nullptr;
            });
        if (!has_filter) continue;
      }
      by_table[ptss->TablePtr()].push_back(c);
    }
    for (const auto& [table, group] : by_table) {
      if (table == nullptr || group.size() < 2) continue;
      const size_t leader = group.front();
      std::vector<size_t> selected{leader};
      for (size_t idx = 1; idx < group.size(); ++idx) {
        const size_t c = group[idx];
        if (deps_satisfied_at(c, leader, /*allow_target_as_writer=*/false)) {
          selected.push_back(c);
        }
      }
      if (selected.size() < 2) continue;

      const Schema& full_schema = table->GetSchema();
      bool need_all_cols = false;
      bool any_capture_pos = false;
      bool any_parallel_explain = false;
      std::optional<uint64_t> est_rows;
      std::vector<slot_t> union_slots;
      for (const size_t c : selected) {
        const auto* ptss = static_cast<const ParallelTableScanSource*>(
            stages_[c].source.get());
        any_capture_pos |= ptss->CapturesPositions();
        any_parallel_explain |= ptss->ExplainAsParallel();
        if (const auto er = ptss->EstimatedRowCount(); er.has_value()) {
          est_rows = est_rows ? std::max(*est_rows, *er) : *er;
        }
        if (!ptss->ProjectionSlots().has_value()) {
          need_all_cols = true;
        } else if (!need_all_cols) {
          for (const slot_t s : *ptss->ProjectionSlots()) {
            union_slots.push_back(s);
          }
        }
      }
      std::optional<std::vector<slot_t>> shared_proj;
      Schema shared_schema = full_schema;
      if (!need_all_cols) {
        std::sort(union_slots.begin(), union_slots.end());
        union_slots.erase(std::unique(union_slots.begin(), union_slots.end()),
                          union_slots.end());
        std::vector<Column> cols;
        cols.reserve(union_slots.size());
        for (const slot_t s : union_slots) {
          if (s >= full_schema.ColumnCount()) {
            need_all_cols = true;
            break;
          }
          cols.push_back(full_schema.GetColumn(s));
        }
        if (!need_all_cols) {
          shared_schema = Schema(full_schema.Name(), std::move(cols));
          shared_proj = union_slots;
        }
      }
      auto shared_scan = std::make_shared<ParallelTableScanSource>(
          table, shared_schema, shared_proj, std::vector<IntegerPeekCompare>{},
          /*pages_per_morsel=*/8, any_parallel_explain, est_rows,
          "SharedFanoutScan");
      shared_scan->SetCapturePositions(any_capture_pos);

      std::vector<FanoutPipelineSink::Branch> branches;
      branches.reserve(selected.size());
      for (size_t m = 0; m < selected.size(); ++m) {
        const size_t c = selected[m];
        capture_absorbed_explain(c);
        auto& cst = stages_[c];
        const auto* ptss =
            static_cast<const ParallelTableScanSource*>(cst.source.get());
        std::optional<std::vector<size_t>> proj_map;
        const size_t branch_cols = ptss->OutputSchema().ColumnCount();
        std::vector<size_t> slots;
        slots.reserve(branch_cols);
        bool is_identity = (branch_cols == shared_schema.ColumnCount());
        for (size_t bi = 0; bi < branch_cols; ++bi) {
          const slot_t phys = ptss->OutputToTableSlot(bi);
          size_t mapped = phys;
          if (shared_proj.has_value()) {
            const auto it = std::lower_bound(shared_proj->begin(),
                                             shared_proj->end(), phys);
            mapped = static_cast<size_t>(it - shared_proj->begin());
          }
          if (mapped != bi) is_identity = false;
          slots.push_back(mapped);
        }
        if (!is_identity) {
          proj_map = std::move(slots);
        }
        std::shared_ptr<PipelineOperator> prefix_filter;
        if (ptss->HasRowFilter() && !ptss->RowFilterConjuncts().empty()) {
          const auto& conj = ptss->RowFilterConjuncts();
          Expression pred = conj.front();
          for (size_t ci = 1; ci < conj.size(); ++ci) {
            pred = BinaryExpressionExp(std::move(pred), BinaryOperation::kAnd,
                                       conj[ci]);
          }
          auto stage_match = LambFilterStage::Match(pred, ptss->OutputSchema());
          prefix_filter = std::make_shared<FilterOp>(
              std::move(pred), ptss->OutputSchema(), std::move(stage_match));
        }
        std::optional<std::vector<size_t>> post_proj;
        if (!ptss->EmitSlots().empty()) {
          post_proj = ptss->EmitSlots();
        }
        if (cst.output_binding) cst.output_binding->ClearOnDemand();
        branches.push_back(FanoutPipelineSink::Branch{
            .name = cst.layout ? cst.layout->name : std::string("FanoutBranch"),
            .prefix_filter = std::move(prefix_filter),
            .post_filter_projection = std::move(post_proj),
            .operators = std::move(cst.operators),
            .sink = std::move(cst.sink),
            .output_binding = std::move(cst.output_binding),
            .completion = cst.layout ? cst.layout->completion : std::nullopt,
            .input_projection = std::move(proj_map),
        });
        if (m > 0) {
          cst.source.reset();
          cst.completed = true;
        }
      }
      const size_t k = branches.size();
      stages_[leader].source = std::move(shared_scan);
      stages_[leader].operators.clear();
      stages_[leader].sink =
          std::make_shared<FanoutPipelineSink>(std::move(branches));
      stages_[leader].output_binding.reset();
      ++ctx_->multi_consumer_fanout_groups;
      ctx_->multi_consumer_fanout_branches += k;
    }
  }
}

Status PipelineRunner::AutoWirePartitionChains(
    std::span<const uint8_t> chain_active,
    std::shared_ptr<PipelineSource>* root_chain_source,
    const std::unordered_set<size_t>& excluded_stages) {
  // Operates only on per-activation `stages_` (already instantiated and
  // parameter-bound by `Activate` when `frame_` is set), skips `inherited`
  // stages, and never mutates the shared `PipelineGraph`.
  if (stages_.size() < 2 || !ctx_ || !root_chain_source) {
    return Status::kSuccess;
  }
  auto capture_absorbed_explain = [&](size_t idx) {
    if (!graph_.capture_explain || idx >= stages_.size()) return;
    if (idx < stage_descriptions_.size() && stage_descriptions_[idx].empty()) {
      stage_descriptions_[idx] = FormatStageDescription(stages_[idx]);
    }
    if (idx < stage_source_dumps_.size() && stage_source_dumps_[idx].empty()) {
      ScopedRenderExecutor render_guard(this);
      std::ostringstream oss;
      RenderStageTree(idx, oss, /*indent=*/0, /*is_dump=*/true);
      stage_source_dumps_[idx] = oss.str();
    }
  };
  auto sat_add_bytes = [](size_t a, size_t b) noexcept -> size_t {
    return a > std::numeric_limits<size_t>::max() - b
               ? std::numeric_limits<size_t>::max()
               : a + b;
  };
  auto is_constrained = [&](size_t est_ws) noexcept -> bool {
    if (ctx_->grant.SpillRequested() ||
        ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
      return true;
    }
    const size_t op_budget = EffectiveBudgetWithReclaimableColumnar(*ctx_);
    return !ctx_->grant.Unlimited() && op_budget > 0 && est_ws > op_budget;
  };
  auto count_source_uses = [&](const PipelineSource* target) -> size_t {
    if (!target) return 0;
    size_t n = 0;
    for (const auto& st : stages_) {
      if (st.completed) continue;
      const PipelineSource* cur = st.source.get();
      while (cur != nullptr) {
        if (cur == target) ++n;
        const auto* pr = dynamic_cast<const OocAdaptiveHashProbeSource*>(cur);
        cur = pr != nullptr ? pr->ProbeInput() : nullptr;
      }
    }
    return n;
  };
  auto is_on_demand_deferred = [](const PipelineSource* src) noexcept -> bool {
    const auto* d = dynamic_cast<const DeferredPipelineSource*>(src);
    return d != nullptr && d->OnDemand();
  };
  auto is_safe_join_ctx = [](const OocHashJoinContext& jc,
                             bool require_probe_side_build) noexcept -> bool {
    const OocHashJoinSpec& spec = jc.spec;
    if (jc.finalized || jc.spilled || jc.probe_opened || jc.any_null_safe ||
        spec.semi_reduction || spec.surrogate_dim_spec.has_value() ||
        spec.left_cols.empty() ||
        spec.left_cols.size() != spec.right_cols.size()) {
      return false;
    }
    if (spec.kind != JoinKind::kInner && spec.kind != JoinKind::kLeftOuter &&
        spec.kind != JoinKind::kSemi && spec.kind != JoinKind::kAnti) {
      return false;
    }
    if (require_probe_side_build &&
        (spec.build_left || spec.preserve_probe_order)) {
      return false;
    }
    return true;
  };
  auto find_unique_build_stage =
      [&](const OocHashJoinContext& jc,
          size_t probe_stage) -> std::optional<size_t> {
    std::optional<size_t> build_stage;
    size_t probe_refs = 0;
    for (size_t s = 0; s < stages_.size(); ++s) {
      if (const auto* hb =
              dynamic_cast<const OocHashBuildSink*>(stages_[s].sink.get());
          hb != nullptr && hb->State() == &jc) {
        if (build_stage.has_value() || s >= probe_stage) return std::nullopt;
        build_stage = s;
      }
      const PipelineSource* cur = stages_[s].source.get();
      while (cur != nullptr) {
        const auto* pr = dynamic_cast<const OocAdaptiveHashProbeSource*>(cur);
        if (pr == nullptr) break;
        if (pr->State() == &jc) {
          if (s != probe_stage || ++probe_refs > 1) return std::nullopt;
        }
        cur = pr->ProbeInput();
      }
    }
    if (!build_stage.has_value() || probe_refs != 1) return std::nullopt;
    const size_t b = *build_stage;
    if (stages_[b].completed || stages_[b].inherited ||
        stages_[b].output_binding != nullptr || stages_[b].source == nullptr ||
        is_on_demand_deferred(stages_[b].source.get()) ||
        IsInActivePartitionChain(graph_.partition_chains, chain_active, b)) {
      return std::nullopt;
    }
    return build_stage;
  };
  auto is_ci_binary_conflict = [](Collation a, Collation b) noexcept -> bool {
    return (a == Collation::kCaseInsensitive && b == Collation::kBinary) ||
           (a == Collation::kBinary && b == Collation::kCaseInsensitive);
  };
  // Maps one key column at the output of `cand[from_join]` (or after
  // `tail_ops` for a downstream sink) backward into a left-side key slot of
  // `cand[0]` (allowing right-side keys only through `kInner` joins).
  auto map_key_to_j0_left =
      [&](std::span<OocAdaptiveHashProbeSource* const> cand, size_t from_join,
          std::span<const std::shared_ptr<PipelineOperator>> tail_ops,
          PartitionKeyColumn key) -> std::optional<PartitionKeyColumn> {
    if (!tail_ops.empty()) {
      std::vector<PartitionKeyColumn> tmp;
      if (!MapPartitionKeysBackwardThroughOps(tail_ops, {&key, 1}, &tmp,
                                              /*allow_filter=*/true) ||
          tmp.size() != 1) {
        return std::nullopt;
      }
      key = tmp[0];
    }
    for (size_t m = from_join + 1; m-- > 0;) {
      const OocHashJoinContext& jc_m = *cand[m]->State();
      const OocHashJoinSpec& sp_m = jc_m.spec;
      if (!jc_m.output_layout.slots.empty()) {
        if (key.slot >= jc_m.output_layout.slots.size()) return std::nullopt;
        key.slot = static_cast<slot_t>(jc_m.output_layout.slots[key.slot]);
      }
      const size_t lw_m = sp_m.left_schema.ColumnCount();
      if (m == 0) {
        if (key.slot < lw_m) return key;
        if (sp_m.kind != JoinKind::kInner) return std::nullopt;
        for (size_t j = 0; j < sp_m.left_cols.size(); ++j) {
          if (key.slot == lw_m + sp_m.right_cols[j]) {
            key.slot = sp_m.left_cols[j];
            return key;
          }
        }
        return std::nullopt;
      }
      if (key.slot >= lw_m) {
        if (sp_m.kind != JoinKind::kInner) return std::nullopt;
        bool found = false;
        for (size_t j = 0; j < sp_m.left_cols.size(); ++j) {
          if (key.slot == lw_m + sp_m.right_cols[j]) {
            key.slot = sp_m.left_cols[j];
            found = true;
            break;
          }
        }
        if (!found) return std::nullopt;
      }
      std::vector<PartitionKeyColumn> tmp;
      if (!MapPartitionKeysBackwardThroughOps(cand[m]->ProbeOps(), {&key, 1},
                                              &tmp, /*allow_filter=*/true) ||
          tmp.size() != 1) {
        return std::nullopt;
      }
      key = tmp[0];
    }
    return std::nullopt;
  };

  struct JoinChainPlan {
    std::vector<OocAdaptiveHashProbeSource*> probes;
    std::vector<size_t> build_stages;
    std::vector<std::vector<PartitionKeyColumn>> build_keys;
    std::vector<PartitionKeyColumn> probe_keys;
    std::optional<PartitionChainParticipant> down_part;
    size_t est_build_bytes{0};
    size_t est_ws{0};
  };
  auto try_build_join_chain_plan =
      [&](size_t p, std::span<OocAdaptiveHashProbeSource* const> cand,
          const std::optional<PartitionChainParticipant>& down_part)
      -> std::optional<JoinChainPlan> {
    const size_t len = cand.size();
    if (len == 0 || (len == 1 && !down_part.has_value())) return std::nullopt;
    const bool multi = len >= 2;

    std::vector<size_t> build_stages;
    build_stages.reserve(len);
    std::unordered_set<size_t> build_set;
    std::unordered_set<const PipelineSource*> build_src_set;
    for (size_t i = 0; i < len; ++i) {
      if (!cand[i] ||
          ((multi || !down_part.has_value()) && cand[i]->HasIdEmission()) ||
          cand[i]->State() == nullptr) {
        return std::nullopt;
      }
      const OocHashJoinContext& jc_i = *cand[i]->State();
      if (!is_safe_join_ctx(jc_i, multi)) return std::nullopt;
      const auto b_opt = find_unique_build_stage(jc_i, p);
      if (!b_opt.has_value() || excluded_stages.contains(*b_opt) ||
          !build_set.insert(*b_opt).second) {
        return std::nullopt;
      }
      const PipelineSource* b_src = stages_[*b_opt].source.get();
      if (count_source_uses(b_src) != 1 ||
          !build_src_set.insert(b_src).second) {
        return std::nullopt;
      }
      build_stages.push_back(*b_opt);
    }
    const bool forced_spill =
        ctx_->grant.SpillRequested() ||
        ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    // Fail closed if any stage outside this chain waits on an absorbed build
    // stage's publication. Intra-chain waits between absorbed OocHashBuildSinks
    // are optional dynamic-filter dependencies disabled inside the chain; only
    // drop them when spill is forced/requested so resident runs keep scan RF
    // pushdown.
    for (size_t b_i : build_stages) {
      for (size_t s = b_i + 1; s < p; ++s) {
        if (!stages_[s].completed && !stages_[s].inherited &&
            dynamic_cast<const OocTransferFilterBuildSink*>(
                stages_[s].sink.get()) != nullptr) {
          return std::nullopt;
        }
      }
      for (size_t r = 0; r < stages_.size(); ++r) {
        if (r == p || stages_[r].layout == nullptr) continue;
        if (forced_spill && build_set.contains(r)) continue;
        for (const auto& pub : stages_[r].layout->publications) {
          if (pub.writer == b_i) return std::nullopt;
        }
      }
    }
    const std::shared_ptr<PipelineSource> leaf_probe =
        cand[0]->ProbeSourcePtr();
    if (!leaf_probe || is_on_demand_deferred(leaf_probe.get()) ||
        build_src_set.contains(leaf_probe.get()) ||
        count_source_uses(leaf_probe.get()) != 1) {
      return std::nullopt;
    }

    const OocHashJoinContext& jc0 = *cand[0]->State();
    const OocHashJoinSpec& spec0 = jc0.spec;
    const size_t left_cols0 = spec0.left_schema.ColumnCount();
    const size_t right_cols0 = spec0.right_schema.ColumnCount();
    const size_t num_keys = spec0.left_cols.size();

    std::vector<PartitionKeyColumn> j0_raw_left_keys;
    j0_raw_left_keys.reserve(num_keys);
    std::vector<PartitionKeyColumn> build0_keys;
    std::vector<PartitionKeyColumn> probe_keys;
    build0_keys.reserve(num_keys);
    probe_keys.reserve(num_keys);
    bool has_varchar_key = false;
    for (size_t q = 0; q < num_keys; ++q) {
      const slot_t lk = spec0.left_cols[q];
      const slot_t rk = spec0.right_cols[q];
      if (lk >= left_cols0 || rk >= right_cols0) return std::nullopt;
      const Column& lc = spec0.left_schema.GetColumn(lk);
      const Column& rc = spec0.right_schema.GetColumn(rk);
      const Collation lc_coll = static_cast<Collation>(lc.GetCollation());
      const Collation rc_coll = static_cast<Collation>(rc.GetCollation());
      if (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
          lc_coll != rc_coll || is_ci_binary_conflict(lc_coll, rc_coll)) {
        return std::nullopt;
      }
      if (lc.Type() == ValueType::kVarChar) {
        has_varchar_key = true;
        if (multi && jc0.probe_may_promote_ci &&
            lc_coll == Collation::kBinary) {
          return std::nullopt;
        }
      }
      j0_raw_left_keys.push_back(PartitionKeyColumn{
          .slot = lk,
          .type = lc.Type(),
          .is_unsigned = lc.IsUnsigned(),
          .collation = lc_coll,
      });
      const Collation hash_coll = lc.Type() == ValueType::kVarChar
                                      ? Collation::kCaseInsensitive
                                      : lc_coll;
      const PartitionKeyColumn left_pk{
          .slot = lk,
          .type = lc.Type(),
          .is_unsigned = lc.IsUnsigned(),
          .collation = hash_coll,
      };
      const PartitionKeyColumn right_pk{
          .slot = rk,
          .type = rc.Type(),
          .is_unsigned = rc.IsUnsigned(),
          .collation = hash_coll,
      };
      if (spec0.build_left) {
        build0_keys.push_back(left_pk);
        probe_keys.push_back(right_pk);
      } else {
        build0_keys.push_back(right_pk);
        probe_keys.push_back(left_pk);
      }
    }

    std::vector<std::vector<PartitionKeyColumn>> build_keys(len);
    build_keys[0] = std::move(build0_keys);
    for (size_t i = 1; i < len; ++i) {
      const OocHashJoinContext& jc_i = *cand[i]->State();
      const OocHashJoinSpec& spec_i = jc_i.spec;
      if (has_varchar_key &&
          jc_i.probe_may_promote_ci != jc0.probe_may_promote_ci) {
        return std::nullopt;
      }
      const size_t lw_i = spec_i.left_schema.ColumnCount();
      const size_t rw_i = spec_i.right_schema.ColumnCount();
      std::vector<std::optional<PartitionKeyColumn>> mapped_probe_keys(
          spec_i.left_cols.size());
      for (size_t j = 0; j < spec_i.left_cols.size(); ++j) {
        const slot_t lk = spec_i.left_cols[j];
        const slot_t rk = spec_i.right_cols[j];
        if (lk >= lw_i || rk >= rw_i) return std::nullopt;
        const Column& lc = spec_i.left_schema.GetColumn(lk);
        const Column& rc = spec_i.right_schema.GetColumn(rk);
        const Collation lc_coll = static_cast<Collation>(lc.GetCollation());
        const Collation rc_coll = static_cast<Collation>(rc.GetCollation());
        if (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
            lc_coll != rc_coll || is_ci_binary_conflict(lc_coll, rc_coll)) {
          return std::nullopt;
        }
        if (lc.Type() == ValueType::kVarChar && jc_i.probe_may_promote_ci &&
            lc_coll == Collation::kBinary) {
          return std::nullopt;
        }
        const PartitionKeyColumn pk{
            .slot = lk,
            .type = lc.Type(),
            .is_unsigned = lc.IsUnsigned(),
            .collation = lc_coll,
        };
        mapped_probe_keys[j] =
            map_key_to_j0_left(cand, i - 1, cand[i]->ProbeOps(), pk);
      }
      build_keys[i].reserve(num_keys);
      for (const PartitionKeyColumn& req : j0_raw_left_keys) {
        std::optional<slot_t> matched_rk;
        for (size_t j = 0; j < mapped_probe_keys.size(); ++j) {
          if (mapped_probe_keys[j].has_value() &&
              *mapped_probe_keys[j] == req) {
            matched_rk = spec_i.right_cols[j];
            break;
          }
        }
        if (!matched_rk.has_value()) return std::nullopt;
        const Collation hash_coll = req.type == ValueType::kVarChar
                                        ? Collation::kCaseInsensitive
                                        : req.collation;
        build_keys[i].push_back(PartitionKeyColumn{
            .slot = *matched_rk,
            .type = req.type,
            .is_unsigned = req.is_unsigned,
            .collation = hash_coll,
        });
      }
    }

    if (down_part.has_value()) {
      std::vector<std::optional<PartitionKeyColumn>> mapped_down;
      mapped_down.reserve(down_part->in_keys.size());
      for (const PartitionKeyColumn& dk : down_part->in_keys) {
        mapped_down.push_back(
            map_key_to_j0_left(cand, len - 1, stages_[p].operators, dk));
      }
      for (const PartitionKeyColumn& req : j0_raw_left_keys) {
        bool covered = false;
        for (const auto& md : mapped_down) {
          if (md.has_value() && *md == req) {
            covered = true;
            break;
          }
        }
        if (!covered) return std::nullopt;
      }
    } else {
      std::vector<PartitionKeyColumn> empty_mapped;
      if (!MapPartitionKeysBackwardThroughOps(stages_[p].operators, {},
                                              &empty_mapped,
                                              /*allow_filter=*/true)) {
        return std::nullopt;
      }
    }

    size_t est_build_bytes = 0;
    for (size_t i = 0; i < len; ++i) {
      const size_t b = build_stages[i];
      const auto* b_scan =
          dynamic_cast<const ParallelTableScanSource*>(stages_[b].source.get());
      const bool b_filtered = (b_scan != nullptr && b_scan->HasRowFilter()) ||
                              ChainHasFilterOp(stages_[b].operators);
      const size_t spec_b = cand[i]->State()->spec.estimated_build_bytes;
      size_t b_bytes = 0;
      if (b_filtered && spec_b > 0) {
        // Respect the optimizer's post-filter estimate instead of inflating it
        // with the unfiltered scan's raw row count.
        b_bytes = spec_b;
      } else if (const auto obs = stages_[b].source->ObservedStateBytes();
                 obs.has_value()) {
        b_bytes = std::max(spec_b, static_cast<size_t>(*obs));
      } else if (spec_b > 0) {
        b_bytes = spec_b;
      } else {
        b_bytes =
            ChainSatMul(static_cast<size_t>(
                            stages_[b].source->EstimatedRowCount().value_or(0)),
                        size_t{64});
      }
      est_build_bytes = sat_add_bytes(est_build_bytes, b_bytes);
    }
    // A root join chain streams its probe input rather than buffering it; only
    // count downstream working-set pressure when a blocking sink is absorbed.
    // For GroupAgg, prefer its group-cardinality working-set estimate when
    // available rather than charging every raw probe row.
    size_t p_bytes = 0;
    if (down_part.has_value()) {
      const bool is_group_agg = dynamic_cast<const OocGroupAggSink*>(
                                    stages_[p].sink.get()) != nullptr;
      if (is_group_agg && down_part->estimated_working_set_bytes > 0) {
        p_bytes = down_part->estimated_working_set_bytes;
      } else {
        const size_t outer_probe_est = ChainSatMul(
            cand.back()->State()->spec.estimated_probe_rows, size_t{32});
        p_bytes = std::max<size_t>(down_part->estimated_working_set_bytes,
                                   outer_probe_est);
      }
    }
    const size_t est_ws = sat_add_bytes(est_build_bytes, p_bytes);

    return JoinChainPlan{
        .probes =
            std::vector<OocAdaptiveHashProbeSource*>(cand.begin(), cand.end()),
        .build_stages = std::move(build_stages),
        .build_keys = std::move(build_keys),
        .probe_keys = std::move(probe_keys),
        .down_part = down_part,
        .est_build_bytes = est_build_bytes,
        .est_ws = est_ws,
    };
  };

  // Pass 1: Co-partitioned HashJoin -> ... -> HashJoin ->
  // [GroupAgg/Distinct/Window] (and root HashJoin -> ... -> HashJoin) when
  // keys are compatible (K_0 ⊆ K_i and K_0 ⊆ K_down).
  for (size_t p = 0; p < stages_.size(); ++p) {
    if (stages_[p].completed || stages_[p].inherited ||
        excluded_stages.contains(p) ||
        IsInActivePartitionChain(graph_.partition_chains, chain_active, p)) {
      continue;
    }
    auto* outer_probe =
        dynamic_cast<OocAdaptiveHashProbeSource*>(stages_[p].source.get());
    if (!outer_probe) continue;

    if (p + 1 < stages_.size()) {
      if (!stages_[p].output_binding || stages_[p].output_binding->OnDemand() ||
          count_source_uses(stages_[p].output_binding.get()) > 1) {
        continue;
      }
    } else if (*root_chain_source != nullptr) {
      continue;
    }

    std::vector<OocAdaptiveHashProbeSource*> stack;
    for (PipelineSource* cur = outer_probe; cur != nullptr;) {
      auto* pr = dynamic_cast<OocAdaptiveHashProbeSource*>(cur);
      if (!pr) break;
      stack.push_back(pr);
      cur = pr->ProbeSourcePtr().get();
    }
    std::reverse(stack.begin(), stack.end());

    std::optional<PartitionChainParticipant> down_part;
    if (stages_[p].sink != nullptr) {
      if (outer_probe->State() == nullptr) continue;
      down_part = stages_[p].sink->DescribePartitionChainParticipant(
          outer_probe->State());
      if (!down_part.has_value() || down_part->in_keys.empty() ||
          !down_part->factory) {
        continue;
      }
    } else if (stack.size() < 2 || p + 1 != stages_.size()) {
      continue;
    }

    std::optional<JoinChainPlan> best_plan;
    const size_t min_len = down_part.has_value() ? 1 : 2;
    for (size_t len = min_len; len <= stack.size(); ++len) {
      const std::span<OocAdaptiveHashProbeSource* const> cand(
          stack.data() + (stack.size() - len), len);
      std::optional<JoinChainPlan> plan =
          try_build_join_chain_plan(p, cand, down_part);
      if (!plan.has_value()) continue;
      best_plan = std::move(plan);
    }
    if (!best_plan.has_value() || !is_constrained(best_plan->est_ws)) continue;

    std::vector<JoinPartitionChainSource::JoinStep> steps;
    steps.reserve(best_plan->probes.size());
    for (size_t i = 0; i < best_plan->probes.size(); ++i) {
      const size_t b = best_plan->build_stages[i];
      capture_absorbed_explain(b);
      const OocHashJoinContext& jc_i = *best_plan->probes[i]->State();
      steps.push_back(JoinPartitionChainSource::JoinStep{
          .orig_spec = jc_i.spec,
          .orig_output_layout = jc_i.output_layout,
          .orig_probe_may_promote_ci = jc_i.probe_may_promote_ci,
          .build_source = stages_[b].source,
          .build_ops = stages_[b].operators,
          .probe_ops = best_plan->probes[i]->ProbeOps(),
          .build_key_spec = std::move(best_plan->build_keys[i]),
          .build_stage_id = b,
          .has_throwing_build_ops = false,
          .has_throwing_probe_ops = false,
          .has_throwing_residual = false,
          .build_segs = {},
          .build_counts = {},
          .build_bytes = {},
      });
    }
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    PipelinePartitionChain::SinkFactory sink_factory;
    if (best_plan->down_part.has_value()) {
      sink_factory = std::move(best_plan->down_part->factory);
    }
    auto chain_src = std::make_shared<JoinPartitionChainSource>(
        std::move(steps), best_plan->probes[0]->ProbeSourcePtr(),
        stages_[p].operators, std::move(best_plan->probe_keys),
        std::move(sink_factory), p, std::move(tel), best_plan->est_build_bytes,
        best_plan->est_ws);
    stages_[p].source = chain_src;
    if (p + 1 < stages_.size()) {
      RETURN_IF_FAIL(stages_[p].output_binding->Bind(
          std::move(chain_src),
          stages_[p].layout ? stages_[p].layout->completion : std::nullopt));
    } else {
      if (stages_[p].output_binding != nullptr) {
        chain_src->SetRuntimeFactCounter(
            stages_[p].output_binding->RuntimeFactCounterPtr());
      }
      *root_chain_source = std::move(chain_src);
    }
    for (size_t b : best_plan->build_stages) {
      stages_[b].completed = true;
    }
    stages_[p].completed = true;
    ++ctx_->partition_chains_wired;
  }

  // Pass 2: Consecutive same-HashSpec blocking stages (e.g. GroupAgg ->
  // Distinct or GroupAgg -> GroupAgg) not already covered by
  // graph_.partition_chains.
  for (size_t s = 0; s + 1 < stages_.size(); ++s) {
    if (stages_[s].completed || stages_[s].inherited ||
        stages_[s + 1].completed || stages_[s + 1].inherited ||
        excluded_stages.contains(s) || excluded_stages.contains(s + 1) ||
        stages_[s].sink == nullptr || stages_[s + 1].sink == nullptr ||
        stages_[s].source == nullptr || stages_[s].output_binding == nullptr ||
        stages_[s].output_binding->OnDemand() ||
        stages_[s + 1].source != stages_[s].output_binding ||
        is_on_demand_deferred(stages_[s].source.get()) ||
        IsInActivePartitionChain(graph_.partition_chains, chain_active, s) ||
        IsInActivePartitionChain(graph_.partition_chains, chain_active,
                                 s + 1) ||
        count_source_uses(stages_[s].output_binding.get()) != 1) {
      continue;
    }
    if (stages_[s + 1].layout != nullptr) {
      if (stages_[s + 1].layout->ready_after &&
          *stages_[s + 1].layout->ready_after > s + 1) {
        continue;
      }
      bool bad_pub = false;
      for (const auto& pub : stages_[s + 1].layout->publications) {
        if (pub.writer >= s && pub.writer != s) {
          bad_pub = true;
          break;
        }
      }
      if (bad_pub) continue;
    }
    if (s + 2 < stages_.size()) {
      if (!stages_[s + 1].output_binding ||
          stages_[s + 1].output_binding->OnDemand() ||
          count_source_uses(stages_[s + 1].output_binding.get()) > 1) {
        continue;
      }
    } else if (*root_chain_source != nullptr) {
      continue;
    }
    auto part0 = stages_[s].sink->DescribePartitionChainParticipant();
    auto part1 = stages_[s + 1].sink->DescribePartitionChainParticipant();
    if (!part0.has_value() || !part1.has_value() || part0->in_keys.empty() ||
        part0->out_keys.empty() || part1->in_keys.empty() || !part0->factory ||
        !part1->factory) {
      continue;
    }
    bool ops_ok = true;
    for (const auto& op : stages_[s + 1].operators) {
      if (!IsAllowedChainStageOp(op.get())) {
        ops_ok = false;
        break;
      }
    }
    if (!ops_ok) continue;
    std::vector<PartitionKeyColumn> mapped1;
    if (!MapPartitionKeysBackwardThroughOps(stages_[s + 1].operators,
                                            part1->in_keys, &mapped1,
                                            /*allow_filter=*/false)) {
      continue;
    }
    // Every output key of stage s must be covered by stage s+1's partition keys
    // (K_s ⊆ K_{s+1}) so groups/distinct tuples never split across partitions.
    bool covered_all = true;
    for (const PartitionKeyColumn& k0 : part0->out_keys) {
      if (std::ranges::find(mapped1, k0) == mapped1.end()) {
        covered_all = false;
        break;
      }
    }
    if (!covered_all) continue;
    const size_t est_ws = sat_add_bytes(part0->estimated_working_set_bytes,
                                        part1->estimated_working_set_bytes);
    if (!is_constrained(est_ws)) continue;

    capture_absorbed_explain(s);
    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = s;
    chain->stage_end = s + 2;
    chain->input_schema = std::move(part0->input_schema);
    chain->key_spec = std::move(part0->in_keys);
    chain->only_when_constrained = false;
    chain->estimated_working_set_bytes = est_ws;
    chain->telemetry = std::make_shared<PipelinePartitionChain::Telemetry>();
    chain->stage_sinks.push_back(std::move(part0->factory));
    chain->stage_sinks.push_back(std::move(part1->factory));

    std::vector<std::vector<std::shared_ptr<PipelineOperator>>> stage_ops(2);
    stage_ops[1] = stages_[s + 1].operators;
    auto chain_src = std::make_shared<PartitionWiseChainSource>(
        std::move(chain), stages_[s].source, stages_[s].operators,
        std::move(stage_ops));
    stages_[s + 1].source = chain_src;
    if (s + 2 < stages_.size()) {
      RETURN_IF_FAIL(stages_[s + 1].output_binding->Bind(
          std::move(chain_src), stages_[s + 1].layout
                                    ? stages_[s + 1].layout->completion
                                    : std::nullopt));
    } else {
      if (stages_[s + 1].output_binding != nullptr) {
        chain_src->SetRuntimeFactCounter(
            stages_[s + 1].output_binding->RuntimeFactCounterPtr());
      }
      *root_chain_source = std::move(chain_src);
    }
    stages_[s].completed = true;
    stages_[s + 1].completed = true;
    ++ctx_->partition_chains_wired;
  }
  return Status::kSuccess;
}

Status PipelineRunner::EvaluateL1aWaveBoundary(
    size_t wave_end, std::span<const uint8_t> chain_active) {
  constexpr size_t kMaxL1aReplans = 2;
  constexpr uint64_t kMaxL1aReoptTimeNs = 2'000'000ULL;
  constexpr uint64_t kEstReoptNs = 2'000ULL;
  if (!ctx_) return Status::kSuccess;
  RETURN_IF_FAIL(ctx_->CheckCancelled());
  if (frame_ || l1a_reopt_attempts_ >= kMaxL1aReplans ||
      l1a_reopt_total_ns_ >= kMaxL1aReoptTimeNs || wave_end >= stages_.size()) {
    return Status::kSuccess;
  }

  return RunAllocSafe(
      [&]() -> Status {
        const auto t0 = std::chrono::steady_clock::now();
        uint64_t prefetched_exec_ns = 0;
        auto elapsed_ns = [&]() noexcept -> uint64_t {
          const auto d = std::chrono::steady_clock::now() - t0;
          const uint64_t total = static_cast<uint64_t>(std::max<int64_t>(
              0,
              std::chrono::duration_cast<std::chrono::nanoseconds>(d).count()));
          return total > prefetched_exec_ns ? (total - prefetched_exec_ns) : 0;
        };
        const ScopeExit charge_time(
            [&]() noexcept { l1a_reopt_total_ns_ += elapsed_ns(); });
        auto sat_add = [](uint64_t a, uint64_t b) noexcept -> uint64_t {
          return a > std::numeric_limits<uint64_t>::max() - b
                     ? std::numeric_limits<uint64_t>::max()
                     : a + b;
        };
        auto sat_mul = [](uint64_t a, uint64_t b) noexcept -> uint64_t {
          if (a == 0 || b == 0) return 0;
          return a > std::numeric_limits<uint64_t>::max() / b
                     ? std::numeric_limits<uint64_t>::max()
                     : a * b;
        };
        auto mix = [](uint64_t h, uint64_t v) noexcept {
          h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
          return h;
        };
        auto all_row_preserving = [](const auto& ops) noexcept {
          return std::ranges::all_of(
              ops, [](const auto& op) { return op && op->IsRowPreserving(); });
        };
        auto round_pow2_parts = [](uint64_t bytes) noexcept -> size_t {
          const uint64_t target = std::max<uint64_t>(8, bytes / 65536ULL);
          size_t parts = 8;
          while (parts < 128 && parts < target) parts <<= 1;
          return parts;
        };

        uint64_t sig = 0;
        bool saw_observation = false;
        for (size_t j = wave_end; j < stages_.size(); ++j) {
          const auto& st = stages_[j];
          if (st.inherited || st.completed ||
              (st.output_binding && st.output_binding->OnDemand()) ||
              !st.layout ||
              IsInActivePartitionChain(graph_.partition_chains, chain_active,
                                       j)) {
            continue;
          }
          if (const auto* hb =
                  dynamic_cast<const OocHashBuildSink*>(st.sink.get());
              hb != nullptr && hb->State() != nullptr &&
              !hb->State()->finalized && !hb->State()->spilled &&
              !hb->State()->probe_opened) {
            const auto b_rows =
                st.source ? st.source->EstimatedRowCount() : std::nullopt;
            const auto b_bytes =
                st.source ? st.source->ObservedStateBytes() : std::nullopt;
            if (b_bytes.has_value()) {
              saw_observation = true;
              sig = mix(sig, st.ordinal);
              sig = mix(sig, b_rows.value_or(0));
              sig = mix(sig, *b_bytes);
            }
            for (size_t p = j + 1; p < stages_.size(); ++p) {
              if (IsInActivePartitionChain(graph_.partition_chains,
                                           chain_active, p)) {
                continue;
              }
              const auto* probe =
                  dynamic_cast<const OocAdaptiveHashProbeSource*>(
                      stages_[p].source.get());
              if (probe == nullptr || probe->State() != hb->State()) continue;
              const auto* p_in = probe->ProbeInput();
              const auto p_rows =
                  p_in ? p_in->EstimatedRowCount() : std::nullopt;
              const auto p_bytes =
                  p_in ? p_in->ObservedStateBytes() : std::nullopt;
              if (p_bytes.has_value()) {
                saw_observation = true;
                sig = mix(sig, p_rows.value_or(0));
                sig = mix(sig, *p_bytes);
              }
              break;
            }
            continue;
          }
          if (st.sink != nullptr &&
              st.layout->estimated_input_rows.has_value() &&
              st.source != nullptr) {
            const auto obs_rows = st.source->EstimatedRowCount();
            const auto obs_bytes = st.source->ObservedStateBytes();
            if (obs_bytes.has_value() && obs_rows.has_value()) {
              saw_observation = true;
              sig = mix(sig, st.ordinal);
              sig = mix(sig, *obs_rows);
              sig = mix(sig, *obs_bytes);
            }
          }
        }
        if (!saw_observation || sig == 0 || sig == last_l1a_signature_) {
          return Status::kSuccess;
        }

        const size_t remaining_stages = stages_.size() - wave_end;
        std::vector<L1aStageOverride> next_overrides =
            active_plan_version_ ? active_plan_version_->overrides
                                 : std::vector<L1aStageOverride>{};
        ReserveGeometric(next_overrides, remaining_stages);
        ReserveGeometric(l1a_records_, remaining_stages * 3);
        auto next_ver = std::make_shared<ExecutionPlanVersion>();
        auto get_override = [&](size_t stage_ordinal) -> L1aStageOverride& {
          for (auto& ov : next_overrides) {
            if (ov.stage_ordinal == stage_ordinal) return ov;
          }
          next_overrides.push_back(L1aStageOverride{
              .stage_ordinal = stage_ordinal,
              .dop_limit = std::nullopt,
              .memory_budget_bytes = std::nullopt,
              .partition_count = std::nullopt,
              .bypass_optional_rf = false,
              .build_side_flipped = false,
          });
          return next_overrides.back();
        };
        const uint64_t next_gen =
            (active_plan_version_ ? active_plan_version_->generation : 1) + 1;
        bool any_adopted = false;
        bool evaluated_candidate = false;

        for (size_t j = wave_end; j < stages_.size(); ++j) {
          auto& st = stages_[j];
          if (st.inherited || st.completed ||
              (st.output_binding && st.output_binding->OnDemand()) ||
              !st.layout || st.sink == nullptr || st.source == nullptr ||
              IsInActivePartitionChain(graph_.partition_chains, chain_active,
                                       j)) {
            continue;
          }
          const size_t stage_ordinal = st.ordinal;
          const L1aStageOverride* cur_ov =
              active_plan_version_
                  ? active_plan_version_->FindOverride(stage_ordinal)
                  : nullptr;
          const auto b_rows_opt = st.source->EstimatedRowCount();
          const auto b_bytes_opt = st.source->ObservedStateBytes();
          const uint64_t b_rows = b_rows_opt.value_or(0);
          bool flipped = false;

          auto* hb = dynamic_cast<OocHashBuildSink*>(st.sink.get());
          if (hb != nullptr && hb->State() != nullptr &&
              !hb->State()->finalized && !hb->State()->spilled &&
              !hb->State()->probe_opened && !hb->State()->published_ready) {
            auto& jc = *hb->State();
            auto& spec = jc.spec;
            OocAdaptiveHashProbeSource* matched_probe = nullptr;
            for (size_t p = j + 1; p < stages_.size(); ++p) {
              if (IsInActivePartitionChain(graph_.partition_chains,
                                           chain_active, p)) {
                continue;
              }
              auto* probe = dynamic_cast<OocAdaptiveHashProbeSource*>(
                  stages_[p].source.get());
              if (probe != nullptr && probe->State() == hb->State()) {
                matched_probe = probe;
                break;
              }
            }
            std::optional<uint64_t> p_rows_opt;
            std::optional<uint64_t> p_bytes_opt;
            if (matched_probe != nullptr &&
                matched_probe->ProbeInput() != nullptr) {
              p_rows_opt = matched_probe->ProbeInput()->EstimatedRowCount();
              p_bytes_opt = matched_probe->ProbeInput()->ObservedStateBytes();
            }
            const bool rf_free = spec.runtime_filter_probe_target == nullptr &&
                                 !spec.runtime_filter_probe_col.has_value() &&
                                 spec.runtime_filter_bindings.empty() &&
                                 spec.semi_build_rf_target == nullptr;
            const bool already_flipped =
                cur_ov != nullptr && cur_ov->build_side_flipped;
            const bool can_flip_base =
                !already_flipped && matched_probe != nullptr &&
                !matched_probe->HasIdEmission() && spec.allow_build_side_flip &&
                spec.kind == JoinKind::kInner && !jc.any_null_safe &&
                !spec.repeat.has_value() && !spec.semi_reduction &&
                !spec.surrogate_dim_spec.has_value() &&
                !spec.residual_predicate && jc.tuple_residual == nullptr &&
                !jc.dynamic_filter_published && !jc.semi_intake_completed &&
                jc.semi_probe_domain == nullptr && !jc.semi_probe_rescan &&
                !jc.semi_reduction_active && b_bytes_opt.has_value() &&
                all_row_preserving(st.operators) &&
                all_row_preserving(matched_probe->ProbeOps());
            // When an L1a-flippable equi-inner build input turns out >= 2x
            // larger than estimated (or larger than estimated probe rows) and
            // its probe side is an independent unexecuted blocking stage, run
            // that probe stage first so both sides are sealed before deciding.
            if (can_flip_base && !p_bytes_opt.has_value() &&
                matched_probe->ProbeInput() != nullptr &&
                b_rows_opt.has_value() && *b_rows_opt >= 128ULL) {
              const uint64_t est_build =
                  st.layout->estimated_input_rows.value_or(0);
              const bool build_exceeds =
                  (est_build > 0 && *b_rows_opt >= sat_mul(est_build, 2ULL)) ||
                  *b_rows_opt > spec.estimated_probe_rows;
              if (build_exceeds) {
                if (const auto* probe_def =
                        dynamic_cast<const DeferredPipelineSource*>(
                            matched_probe->ProbeInput());
                    probe_def != nullptr &&
                    probe_def->UpstreamStageId().has_value() &&
                    probe_def->Bound() == nullptr) {
                  const size_t q = *probe_def->UpstreamStageId();
                  if (q > j && q + 1 < stages_.size()) {
                    auto& qs = stages_[q];
                    auto is_leaf_ready_source =
                        [](const PipelineSource* src) noexcept -> bool {
                      if (!src || src->HasRuntimeFilterDependency()) {
                        return false;
                      }
                      if (dynamic_cast<const ParallelTableScanSource*>(src) !=
                              nullptr ||
                          dynamic_cast<const StreamingExecutorSource*>(src) !=
                              nullptr ||
                          dynamic_cast<const RowVectorSource*>(src) !=
                              nullptr ||
                          dynamic_cast<const TileVectorSource*>(src) !=
                              nullptr) {
                        return true;
                      }
                      if (const auto* d =
                              dynamic_cast<const DeferredPipelineSource*>(
                                  src)) {
                        return d->Bound() != nullptr;
                      }
                      if (const auto* cte =
                              dynamic_cast<const OocSharedCteSource*>(src)) {
                        return cte->EstimatedRowCount().has_value();
                      }
                      return false;
                    };
                    bool no_pending_cte = true;
                    for (size_t k = wave_end; k < q; ++k) {
                      if (!stages_[k].inherited && !stages_[k].completed &&
                          dynamic_cast<const OocSharedCteSink*>(
                              stages_[k].sink.get()) != nullptr) {
                        no_pending_cte = false;
                        break;
                      }
                    }
                    const bool q_explicit_ready =
                        qs.layout != nullptr &&
                        qs.layout->ready_after.has_value() &&
                        *qs.layout->ready_after <= wave_end &&
                        qs.source != nullptr &&
                        !qs.source->HasRuntimeFilterDependency();
                    const bool q_src_ready =
                        q_explicit_ready ||
                        (is_leaf_ready_source(qs.source.get()) &&
                         no_pending_cte);
                    const bool q_pubs_ready =
                        qs.layout != nullptr &&
                        std::ranges::all_of(
                            qs.layout->publications, [&](const auto& pub) {
                              return pub.writer < wave_end ||
                                     (pub.writer < stages_.size() &&
                                      stages_[pub.writer].completed);
                            });
                    if (!qs.inherited && !qs.completed && qs.sink != nullptr &&
                        qs.output_binding.get() == probe_def &&
                        !qs.output_binding->OnDemand() &&
                        !IsInActivePartitionChain(graph_.partition_chains,
                                                  chain_active, q) &&
                        q_src_ready && q_pubs_ready) {
                      const auto q_t0 = std::chrono::steady_clock::now();
                      ctx_->BeginWave(std::span(stages_).subspan(q, 1));
                      const Status q_st = ExecuteBlockingStages(
                          std::span(stages_).subspan(q, 1));
                      ctx_->BeginWave({});
                      const auto q_d = std::chrono::steady_clock::now() - q_t0;
                      prefetched_exec_ns +=
                          static_cast<uint64_t>(std::max<int64_t>(
                              0, std::chrono::duration_cast<
                                     std::chrono::nanoseconds>(q_d)
                                     .count()));
                      RETURN_IF_FAIL(q_st);
                      qs.completed = true;
                      p_rows_opt =
                          matched_probe->ProbeInput()->EstimatedRowCount();
                      p_bytes_opt =
                          matched_probe->ProbeInput()->ObservedStateBytes();
                    }
                  }
                }
              }
            }
            const bool can_flip = can_flip_base && p_bytes_opt.has_value();
            if (can_flip) {
              const uint64_t bb = *b_bytes_opt;
              const uint64_t pb = *p_bytes_opt;
              const uint64_t pr = p_rows_opt.value_or(0);
              const uint64_t pb_5_4 = sat_mul(pb, 5ULL) / 4ULL;
              const bool bytes_trigger =
                  bb > pb_5_4 && bb >= pb && (bb - pb) >= 4096ULL;
              const bool rows_trigger =
                  !bytes_trigger && b_rows_opt.has_value() &&
                  p_rows_opt.has_value() && b_rows > sat_mul(pr, 2ULL) &&
                  b_rows >= pr && (b_rows - pr) >= 64ULL;
              if (bytes_trigger || rows_trigger) {
                evaluated_candidate = true;
                constexpr uint64_t kMinRowBytesU64 =
                    static_cast<uint64_t>(cost_model::kMinHashJoinRowBytes);
                const uint64_t br_cost =
                    b_rows_opt.has_value()
                        ? b_rows
                        : (bb > 0 ? std::max<uint64_t>(1, bb / kMinRowBytesU64)
                                  : 0ULL);
                const uint64_t pr_cost =
                    p_rows_opt.has_value()
                        ? pr
                        : (pb > 0 ? std::max<uint64_t>(1, pb / kMinRowBytesU64)
                                  : 0ULL);
                const double b_row_bytes =
                    br_cost > 0 ? std::max(cost_model::kMinHashJoinRowBytes,
                                           static_cast<double>(bb) /
                                               static_cast<double>(br_cost))
                                : cost_model::kMinHashJoinRowBytes;
                const double p_row_bytes =
                    pr_cost > 0 ? std::max(cost_model::kMinHashJoinRowBytes,
                                           static_cast<double>(pb) /
                                               static_cast<double>(pr_cost))
                                : cost_model::kMinHashJoinRowBytes;
                const auto& pb_budget = ProcessMemoryBudget::Global();
                const bool always_spill = pb_budget.AlwaysSpillEnabled();
                const bool has_ov_budget =
                    cur_ov != nullptr &&
                    cur_ov->memory_budget_bytes.has_value();
                size_t eff_budget = has_ov_budget ? *cur_ov->memory_budget_bytes
                                                  : ctx_->OperatorBudgetBytes();
                if (!has_ov_budget && pb_budget.OpMemoryOverrideBytes() == 0) {
                  if (const size_t qlim = QueryMemoryBudget::Global().Limit();
                      qlim > 0) {
                    const size_t q_op =
                        std::max<size_t>(size_t{256} << 10, qlim / 4);
                    eff_budget =
                        eff_budget > 0 ? std::min(eff_budget, q_op) : q_op;
                  }
                }
                if (always_spill) {
                  constexpr size_t kSpillCap = size_t{256} << 10;
                  eff_budget = eff_budget > 0 ? std::min(eff_budget, kSpillCap)
                                              : kSpillCap;
                }
                const size_t hj_dop =
                    (cur_ov != nullptr && cur_ov->dop_limit.has_value())
                        ? std::min(ctx_->permitted_dop,
                                   std::max<size_t>(1, *cur_ov->dop_limit))
                        : ctx_->permitted_dop;
                const double old_cost =
                    cost_model::EstimateHashJoinCost(
                        static_cast<double>(br_cost),
                        static_cast<double>(pr_cost), b_row_bytes, p_row_bytes,
                        static_cast<double>(eff_budget), always_spill, hj_dop)
                        .total;
                const double new_cost =
                    cost_model::EstimateHashJoinCost(
                        static_cast<double>(pr_cost),
                        static_cast<double>(br_cost), p_row_bytes, b_row_bytes,
                        static_cast<double>(eff_budget), always_spill, hj_dop)
                        .total;
                auto cost_to_ns = [](double cost) noexcept -> uint64_t {
                  constexpr double kNsPerCostUnit = 100.0;
                  constexpr double kTwoTo64 = 18446744073709551616.0;
                  if (std::isnan(cost) || cost <= 0.0) {
                    return 0ULL;
                  }
                  const double scaled = cost * kNsPerCostUnit;
                  if (!std::isfinite(scaled) || scaled >= kTwoTo64) {
                    return std::numeric_limits<uint64_t>::max();
                  }
                  return static_cast<uint64_t>(std::floor(scaled + 0.5));
                };
                const uint64_t old_ns = cost_to_ns(old_cost);
                const uint64_t new_ns = cost_to_ns(new_cost);
                const uint64_t sync_ns = 2000ULL;
                const uint64_t compile_ns = 0ULL;
                const uint64_t handover_ns = 1000ULL;
                const uint64_t rhs =
                    sat_add(sat_add(sat_add(new_ns, sync_ns),
                                    sat_add(kEstReoptNs, compile_ns)),
                            sat_add(handover_ns, new_ns / 10ULL));
                const bool win = old_ns > rhs;
                const uint64_t reopt_ns = elapsed_ns();
                if (win && matched_probe->FlipSealedEquiInnerBuildSide(
                               st.source, st.operators)) {
                  flipped = true;
                  any_adopted = true;
                  auto& mut_spec = matched_probe->MutableState()->spec;
                  mut_spec.estimated_build_bytes =
                      static_cast<size_t>(std::min<uint64_t>(
                          pb, std::numeric_limits<size_t>::max()));
                  mut_spec.estimated_probe_rows =
                      static_cast<size_t>(std::clamp<uint64_t>(
                          br_cost, 1, std::numeric_limits<size_t>::max()));
                  get_override(stage_ordinal).build_side_flipped = true;
                  l1a_records_.push_back(L1aReoptRecord{
                      .generation = next_gen,
                      .wave_end_stage = wave_end,
                      .target_stage_ordinal = stage_ordinal,
                      .action = "flip_build_side",
                      .decision = "adopted",
                      .reason = bytes_trigger ? "sealed_bytes_skew"
                                              : "sealed_rows_skew",
                      .observed_rows = br_cost,
                      .observed_bytes = bb,
                      .old_cost_ns = old_ns,
                      .new_cost_ns = new_ns,
                      .sync_ns = sync_ns,
                      .reopt_ns = reopt_ns,
                      .compile_ns = compile_ns,
                      .handover_ns = handover_ns,
                  });
                } else if (!win) {
                  l1a_records_.push_back(L1aReoptRecord{
                      .generation = next_gen - 1,
                      .wave_end_stage = wave_end,
                      .target_stage_ordinal = stage_ordinal,
                      .action = "flip_build_side",
                      .decision = "rejected",
                      .reason = "cost_ineq",
                      .observed_rows = br_cost,
                      .observed_bytes = bb,
                      .old_cost_ns = old_ns,
                      .new_cost_ns = new_ns,
                      .sync_ns = sync_ns,
                      .reopt_ns = reopt_ns,
                      .compile_ns = compile_ns,
                      .handover_ns = handover_ns,
                  });
                }
              }
            }

            const auto eff_b_rows =
                st.source ? st.source->EstimatedRowCount() : std::nullopt;
            const auto eff_b_bytes =
                st.source ? st.source->ObservedStateBytes() : std::nullopt;
            const auto eff_p_rows =
                (matched_probe && matched_probe->ProbeInput())
                    ? matched_probe->ProbeInput()->EstimatedRowCount()
                    : std::nullopt;
            const auto eff_p_bytes =
                (matched_probe && matched_probe->ProbeInput())
                    ? matched_probe->ProbeInput()->ObservedStateBytes()
                    : std::nullopt;
            const bool already_bypassed =
                cur_ov != nullptr && cur_ov->bypass_optional_rf;
            if (!already_bypassed && matched_probe != nullptr &&
                spec.dynamic_filter && !spec.bypass_optional_rf && rf_free &&
                !jc.dynamic_filter_published && eff_b_rows.has_value() &&
                eff_p_rows.has_value() && eff_b_bytes.has_value() &&
                eff_p_bytes.has_value() && all_row_preserving(st.operators) &&
                all_row_preserving(matched_probe->ProbeOps()) &&
                *eff_b_rows >= *eff_p_rows && *eff_b_rows >= 64ULL) {
              evaluated_candidate = true;
              const uint64_t old_ns = sat_mul(30ULL, *eff_b_rows);
              const uint64_t new_ns = sat_mul(5ULL, *eff_b_rows);
              const uint64_t handover_ns = 100ULL;
              const uint64_t rhs =
                  sat_add(sat_add(new_ns, kEstReoptNs),
                          sat_add(handover_ns, new_ns / 10ULL));
              const bool win = old_ns > rhs;
              const uint64_t reopt_ns = elapsed_ns();
              if (win) {
                any_adopted = true;
                get_override(stage_ordinal).bypass_optional_rf = true;
                l1a_records_.push_back(L1aReoptRecord{
                    .generation = next_gen,
                    .wave_end_stage = wave_end,
                    .target_stage_ordinal = stage_ordinal,
                    .action =
                        flipped ? "flip_build_side+bypass_rf" : "bypass_rf",
                    .decision = "adopted",
                    .reason = "build_ge_probe",
                    .observed_rows = *eff_b_rows,
                    .observed_bytes = *eff_b_bytes,
                    .old_cost_ns = old_ns,
                    .new_cost_ns = new_ns,
                    .sync_ns = 0,
                    .reopt_ns = reopt_ns,
                    .compile_ns = 0,
                    .handover_ns = handover_ns,
                });
              }
            }
          }

          const auto obs_rows_now =
              st.source ? st.source->EstimatedRowCount() : std::nullopt;
          const auto obs_bytes_now =
              st.source ? st.source->ObservedStateBytes() : std::nullopt;
          if (!flipped && st.layout->estimated_input_rows.has_value() &&
              obs_rows_now.has_value() && obs_bytes_now.has_value() &&
              all_row_preserving(st.operators)) {
            const uint64_t est =
                std::max<uint64_t>(1, *st.layout->estimated_input_rows);
            const uint64_t obs_r = *obs_rows_now;
            const uint64_t obs_b = *obs_bytes_now;
            const bool under_est =
                obs_r >= sat_mul(est, 2ULL) && obs_r >= 128ULL;
            const bool over_est = sat_mul(obs_r, 2ULL) <= est && est >= 128ULL;
            if (under_est || over_est) {
              const size_t min_b = st.sink->MinWorkerBudgetBytes();
              const size_t granted = ctx_->grant.GrantedBytes();
              const size_t cur_budget =
                  granted
                      ? (granted - std::min(ctx_->grant.UsedBytes(), granted))
                      : ctx_->OperatorBudgetBytes();
              std::optional<size_t> target_dop;
              if (ctx_->permitted_dop > 1) {
                const size_t computed_dop =
                    obs_r < 4096ULL ? size_t{1}
                                    : static_cast<size_t>(std::min<uint64_t>(
                                          ctx_->permitted_dop,
                                          sat_add(obs_r, 8191ULL) / 8192ULL));
                if (computed_dop < ctx_->permitted_dop) {
                  target_dop = computed_dop;
                }
              }
              std::optional<size_t> target_mem;
              if (over_est && cur_budget > 0) {
                const uint64_t scaled_u64 = sat_mul(obs_b, 4ULL);
                const size_t scaled_bytes =
                    scaled_u64 > std::numeric_limits<size_t>::max()
                        ? std::numeric_limits<size_t>::max()
                        : static_cast<size_t>(scaled_u64);
                const size_t tight = std::clamp<size_t>(
                    std::max<size_t>(size_t{256} << 10, scaled_bytes), min_b,
                    std::max(min_b, cur_budget));
                if (tight < cur_budget / 2) {
                  target_mem = tight;
                }
              }
              const std::optional<size_t> target_parts =
                  (under_est && obs_b > (size_t{256} << 10) &&
                   sat_mul(obs_b, 2ULL) > cur_budget)
                      ? std::optional<size_t>(round_pow2_parts(obs_b))
                      : std::nullopt;
              if (!target_dop.has_value() && !target_mem.has_value() &&
                  !target_parts.has_value()) {
                continue;
              }
              const bool same = cur_ov != nullptr &&
                                cur_ov->dop_limit == target_dop &&
                                cur_ov->memory_budget_bytes == target_mem &&
                                cur_ov->partition_count == target_parts;
              if (!same) {
                evaluated_candidate = true;
                const uint64_t ratio =
                    under_est ? std::min<uint64_t>(16, obs_r / est)
                              : std::min<uint64_t>(
                                    16, est / std::max<uint64_t>(1, obs_r));
                const uint64_t old_ns = sat_add(
                    sat_mul(obs_r, sat_add(120ULL, sat_mul(20ULL, ratio))),
                    over_est ? 20000ULL : 0ULL);
                const uint64_t new_ns = sat_mul(obs_r, 120ULL);
                const uint64_t sync_ns = 2000ULL;
                const uint64_t handover_ns = 1000ULL;
                const uint64_t rhs =
                    sat_add(sat_add(sat_add(new_ns, sync_ns), kEstReoptNs),
                            sat_add(handover_ns, new_ns / 10ULL));
                const bool win = old_ns > rhs;
                const uint64_t reopt_ns = elapsed_ns();
                if (win) {
                  any_adopted = true;
                  auto& ov = get_override(stage_ordinal);
                  ov.dop_limit = target_dop;
                  ov.memory_budget_bytes = target_mem;
                  ov.partition_count = target_parts;
                  l1a_records_.push_back(L1aReoptRecord{
                      .generation = next_gen,
                      .wave_end_stage = wave_end,
                      .target_stage_ordinal = stage_ordinal,
                      .action = "resize_stage",
                      .decision = "adopted",
                      .reason = under_est ? "card_under_est" : "card_over_est",
                      .observed_rows = obs_r,
                      .observed_bytes = obs_b,
                      .old_cost_ns = old_ns,
                      .new_cost_ns = new_ns,
                      .sync_ns = sync_ns,
                      .reopt_ns = reopt_ns,
                      .compile_ns = 0,
                      .handover_ns = handover_ns,
                  });
                } else {
                  l1a_records_.push_back(L1aReoptRecord{
                      .generation = next_gen - 1,
                      .wave_end_stage = wave_end,
                      .target_stage_ordinal = stage_ordinal,
                      .action = "resize_stage",
                      .decision = "rejected",
                      .reason = "cost_ineq",
                      .observed_rows = obs_r,
                      .observed_bytes = obs_b,
                      .old_cost_ns = old_ns,
                      .new_cost_ns = new_ns,
                      .sync_ns = sync_ns,
                      .reopt_ns = reopt_ns,
                      .compile_ns = 0,
                      .handover_ns = handover_ns,
                  });
                }
              }
            }
          }
        }

        if (evaluated_candidate) {
          last_l1a_signature_ = sig;
          ++l1a_reopt_attempts_;
        }
        if (any_adopted) {
          next_ver->generation = next_gen;
          next_ver->overrides = std::move(next_overrides);
          active_plan_version_ = std::move(next_ver);
          ctx_->plan_version = active_plan_version_;
        }
        return Status::kSuccess;
      },
      "L1a wave boundary out of memory");
}

void PipelineRunner::ExplainL1aRecords(
    std::ostream& out, const PipelineExecutionMetrics& metrics) const {
  if (metrics.l1a_records.empty()) return;
  size_t adopted = 0;
  for (const auto& r : metrics.l1a_records) {
    if (r.decision == "adopted") ++adopted;
  }
  out << " l1a_replans=" << adopted
      << " plan_version=" << metrics.l1a_plan_generation;
  for (const auto& r : metrics.l1a_records) {
    out << " l1a_reopt[gen=" << r.generation
        << "]{wave_end=" << r.wave_end_stage
        << " stage=" << r.target_stage_ordinal << " action=" << r.action
        << " decision=" << r.decision << " reason=" << r.reason
        << " obs_rows=" << r.observed_rows << " obs_bytes=" << r.observed_bytes
        << " old_ns=" << r.old_cost_ns << " new_ns=" << r.new_cost_ns
        << " sync_ns=" << r.sync_ns << " reopt_ns=" << r.reopt_ns
        << " compile_ns=" << r.compile_ns << " handover_ns=" << r.handover_ns
        << "}";
  }
}

// Complete the SELECT before the command can mutate its target. Keep one
// grant and spill store across the read and replay phases. Only sealed output
// reaches the normal root output cursor, in logical input order.
Status PipelineRunner::StageBatches(
    const PipelineContext::SubqueryExecuteFn::BatchMap& map) {
  return RunExceptionSafe(
      [&]() -> Status {
        std::unique_ptr<SpillableStore> ready;
        Status conversion = Status::kSuccess;
        TileView batch;
        while (PullTile(&batch, kDefaultVectorSize, false)) {
          OocQueryScope scope(&ctx_->ooc_metrics, &ctx_->grant);
          RETURN_IF_FAIL(ctx_->CheckCancelled());
          // As with materialized inputs, SELECT errors precede coercion errors.
          if (!conversion.ok()) {
            batch.Reset();
            continue;
          }
          conversion = map(batch, root_arena_);
          if (!conversion.ok()) {
            batch.Reset();
            ready.reset();
            continue;
          }
          if (!ready)
            ready = std::make_unique<SpillableStore>(SpillableStore::Options{
                .spill_store = &ctx_->spill_store,
                .memory_budget_bytes = ctx_->OperatorBudgetBytes(),
                .grant = &ctx_->grant});
          RETURN_IF_FAIL(ready->AppendTile(batch));
          batch.Reset();
        }
        batch.Reset();
        root_arena_.ReleaseAll();
        RETURN_IF_FAIL(GetStatus());
        RETURN_IF_FAIL(conversion);
        if (!ready) {
          ReleaseExecutionState();
          return Status::kSuccess;
        }
        OocQueryScope scope(&ctx_->ooc_metrics, &ctx_->grant);
        RETURN_IF_FAIL(ctx_->CheckCancelled());
        RETURN_IF_FAIL(ready->Seal());
        root_prefetch_idx_ = 0;
        root_outputs_.push_back(std::move(ready));
        return Status::kSuccess;
      },
      "pipeline command staging out of memory");
}

size_t PipelineRunner::NextTile(TileView* destination, size_t max_rows) {
  return PullTile(destination, max_rows, true);
}

size_t PipelineRunner::PullTile(TileView* destination, size_t max_rows,
                                bool release_grant) {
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
        if ((root_exhausted_ && root_prefetch_idx_ >= root_outputs_.size()) ||
            (!root_source_ && root_outputs_.empty())) {
          return Status::kSuccess;
        }

        ScopedStatementAsyncTierSubmits submits_scope(
            &ctx_->async_tier_submits);
        jit_detail::ScopedThreadJitCompileSink jit_compile_scope(
            &ctx_->jit_compile_ns, &ctx_->jit_compiles);
        OocQueryScope ooc_scope(&ctx_->ooc_metrics, &ctx_->grant);
        std::optional<OocQueryScope> root_scope;
        EnterStage(root_scope, stages_.size() - 1);
        if (ctx_->subquery_executor && !root_eval_ctx_) {
          root_eval_ctx_ =
              std::make_unique<PipelineEvaluationContext>(ctx_.get());
        }
        ScopedThreadEvaluationContext root_eval_guard(root_eval_ctx_.get());
        if (root_parallel_dop_ > 1 || root_exhausted_) {
          while (destination->Empty()) {
            while (root_prefetch_idx_ < root_outputs_.size()) {
              RETURN_IF_FAIL(ctx_->CheckCancelled());
              auto& output = root_outputs_[root_prefetch_idx_];
              if (output) {
                root_arena_.Reset();
                RETURN_IF_FAIL(
                    output->DrainTile(root_arena_, destination, max_rows));
              }
              if (!output || output->Empty()) {
                output.reset();
                ++root_prefetch_idx_;
              }
              if (destination->Empty()) continue;
              break;
            }
            if (!destination->Empty() || root_exhausted_) {
              break;
            }
            RETURN_IF_FAIL(ctx_->CheckCancelled());
            root_outputs_.clear();
            root_prefetch_idx_ = 0;
            root_outputs_.resize(root_parallel_dop_);
            // Divide the remaining wave budget before dispatch. Workers own
            // disjoint output stores until RunParallelTasks joins them.
            const auto budget = PipelineContext::WorkerBudgetBytes(
                ctx_->OperatorBudgetBytes(), root_parallel_dop_);
            constexpr size_t kBatchesPerWorkerWave = 4;
            const int64_t deadline_ns =
                Transaction::ThreadStatementDeadlineNs();
            std::vector<Status> worker_statuses(root_parallel_dop_,
                                                Status::kSuccess);
            std::vector<Status> deferred_oom(root_parallel_dop_,
                                             Status::kSuccess);
            std::atomic<bool> any_wave_progress{false};
            std::atomic<bool> stop_wave{false};
            const Status wave_st =
                RunParallelTasks(root_parallel_dop_, [&](size_t worker_id) {
                  if (root_workers_[worker_id] != PullState::kReading) {
                    return;
                  }
                  Transaction::ScopedThreadStatementDeadline deadline_guard(
                      deadline_ns);
                  ScopedStatementAsyncTierSubmits worker_submits_guard(
                      &ctx_->async_tier_submits);
                  jit_detail::ScopedThreadJitCompileSink
                      worker_jit_compile_guard(&ctx_->jit_compile_ns,
                                               &ctx_->jit_compiles);
                  OocQueryScope worker_ooc_scope(&ctx_->ooc_metrics,
                                                 &ctx_->grant);
                  TileArena worker_arena = MakePipelineWireArena();
                  TileView batch;
                  TileView scratch;
                  bool exhausted = false;
                  auto run_once = [&]() {
                    batch.Reset();
                    scratch.Reset();
                    worker_arena.Reset();
                    exhausted = false;
                    BatchFrame frame{
                        ctx_.get(),         root_worker_ops_[worker_id],
                        &worker_arena,      &batch,
                        &scratch,           &exhausted,
                        root_source_.get(), nullptr,
                        worker_id,          true};
                    frame.stop = &stop_wave;
                    frame.output = &root_outputs_[worker_id];
                    frame.budget = budget;
                    frame.remaining = kBatchesPerWorkerWave;
                    root_code_->Run(&frame, kBatchCalls);
                    return frame;
                  };
                  BatchFrame frame = run_once();
                  if (!frame.status.ok() && frame.failed_pull &&
                      frame.status.GetCode() ==
                          StatusCode::kMemoryLimitExceeded &&
                      root_outputs_[worker_id] != nullptr) {
                    worker_arena.ReleaseAll();
                    const Status sp = root_outputs_[worker_id]->ForceSpill();
                    if (sp.ok()) {
                      frame = run_once();
                    }
                  }
                  if (frame.status.ok()) {
                    if (frame.pulled ||
                        (root_outputs_[worker_id] != nullptr &&
                         root_outputs_[worker_id]->RowCount() > 0)) {
                      any_wave_progress.store(true, std::memory_order_relaxed);
                    }
                    if (!frame.pulled || exhausted) {
                      root_workers_[worker_id] = frame.source_eof && !exhausted
                                                     ? PullState::kEof
                                                     : PullState::kStopped;
                      if (root_source_) {
                        root_source_->ReleaseParallelWorker(worker_id);
                      }
                      any_wave_progress.store(true, std::memory_order_relaxed);
                    }
                  } else if (frame.failed_pull &&
                             frame.status.GetCode() ==
                                 StatusCode::kMemoryLimitExceeded) {
                    deferred_oom[worker_id] = frame.status;
                  } else {
                    worker_statuses[worker_id] = frame.status;
                    stop_wave.store(true, std::memory_order_release);
                  }
                });
            RETURN_IF_FAIL(wave_st);
            for (const Status& st : worker_statuses) {
              RETURN_IF_FAIL(st);
            }
            if (!any_wave_progress.load(std::memory_order_relaxed)) {
              for (const Status& st : deferred_oom) {
                RETURN_IF_FAIL(st);
              }
            }
            for (size_t id = 0; id < root_parallel_dop_; ++id) {
              if (root_workers_[id] != PullState::kReading)
                root_worker_ops_[id].clear();
              auto& store = root_outputs_[id];
              if (!store) continue;
              if (ctx_->grant.SpillRequested()) {
                ctx_->ReturnUnusedGrant(0);
                if (ctx_->grant.SpillRequested()) {
                  RETURN_IF_FAIL(store->ForceSpill());
                  ctx_->ReturnUnusedGrant(0);
                }
              }
              RETURN_IF_FAIL(store->Seal());
            }
            if (std::ranges::find(root_workers_, PullState::kReading) ==
                root_workers_.end()) {
              if (std::ranges::find(root_workers_, PullState::kStopped) ==
                  root_workers_.end()) {
                if (root_source_) root_source_->MarkObservedComplete();
                if (fused_root_filter_) {
                  fused_root_filter_->MarkObservedComplete();
                  fused_root_filter_->OnInputDrained();
                }
                for (const auto& op : root_ops_) {
                  op->MarkObservedComplete();
                  op->OnInputDrained();
                }
              }
              root_exhausted_ = true;
            }
          }
          if (root_exhausted_ && root_prefetch_idx_ >= root_outputs_.size()) {
            root_outputs_.clear();
            root_worker_ops_.clear();
            root_batch_scratch_.Reset();
            scratch_tile_.Reset();
          }
        } else {
          if (destination->Empty() && !root_exhausted_) {
            bool exhausted = false;
            BatchFrame frame{ctx_.get(),
                             root_ops_,
                             &root_arena_,
                             &root_batch_scratch_,
                             &scratch_tile_,
                             &exhausted,
                             root_source_.get(),
                             nullptr,
                             0,
                             false,
                             max_rows};
            root_code_->Run(&frame, kBatchCalls);
            RETURN_IF_FAIL(frame.status);
            if (!frame.pulled || exhausted) {
              if (frame.source_eof && !exhausted) {
                if (root_source_) root_source_->MarkObservedComplete();
                if (fused_root_filter_) {
                  fused_root_filter_->MarkObservedComplete();
                  fused_root_filter_->OnInputDrained();
                }
                for (const auto& op : root_ops_) {
                  op->MarkObservedComplete();
                  op->OnInputDrained();
                }
              }
              for (const auto& op : root_ops_) op->ReleaseScratch();
              root_exhausted_ = true;
            }
            if (!root_batch_scratch_.Empty()) {
              std::swap(*destination, root_batch_scratch_);
            }
          }
          if (root_exhausted_) {
            root_batch_scratch_.Reset();
            scratch_tile_.Reset();
          }
        }
        if (root_eval_ctx_ != nullptr) {
          static_cast<PipelineEvaluationContext*>(root_eval_ctx_.get())
              ->FlushHits();
          if (root_exhausted_) {
            root_eval_ctx_.reset();
          }
        }
        if (ctx_ && root_code_ && !root_code_->Native() &&
            !root_jit_stage_counted_ &&
            ctx_->TotalLambJitBatches() >
                root_jit_batches_before_ + root_nested_jit_batches_) {
          root_jit_stage_counted_ = true;
          ctx_->jit_kernel_stages.fetch_add(1, std::memory_order_relaxed);
        }
        completed_metrics_ = SnapshotMetrics();
        if (root_exhausted_ && root_prefetch_idx_ >= root_outputs_.size() &&
            !grant_released_) {
          if (graph_.capture_explain && root_source_) {
            EnsureStageDescriptions();
            ScopedRenderExecutor render_guard(this);
            stage_source_dumps_.resize(stages_.size());
            std::ostringstream tree;
            RenderStageTree(stages_.size() - 1, tree, 0, true);
            stage_source_dumps_.back() = tree.str();
          }
          // Release downstream owners before returning the query grant.
          if (release_grant && !destination->Empty()) {
            ASSIGN_OR_RETURN(BufferPin, pin, root_arena_.FreezeToPin());
            if (pin) destination->AddPin(std::move(pin));
          }
          ReleaseExecutionState(
              release_grant,
              /*release_root_arena=*/release_grant || destination->Empty());
        }
        produced = destination->Size();
        return Status::kSuccess;
      },
      "pipeline NextBatch out of memory");
  if (!batch_st.ok()) {
    destination->Reset();
    root_exhausted_ = true;
    if (ctx_) {
      if (root_code_ && !root_code_->Native() && !root_jit_stage_counted_ &&
          ctx_->TotalLambJitBatches() >
              root_jit_batches_before_ + root_nested_jit_batches_) {
        root_jit_stage_counted_ = true;
        ctx_->jit_kernel_stages.fetch_add(1, std::memory_order_relaxed);
      }
      completed_metrics_ = SnapshotMetrics();
    }
    if (graph_.capture_explain && !stages_.empty()) {
      (void)RunExceptionSafe(
          [&]() {
            if (!std::ranges::all_of(stages_,
                                     [](const PipelineStageState& s) noexcept {
                                       return s.layout != nullptr;
                                     })) {
              return Status::kSuccess;
            }
            EnsureStageDescriptions();
            ScopedRenderExecutor render_guard(this);
            stage_source_dumps_.resize(stages_.size());
            std::ostringstream tree;
            RenderStageTree(stages_.size() - 1, tree, 0, true);
            stage_source_dumps_.back() = tree.str();
            return Status::kSuccess;
          },
          "pipeline explain capture failed");
    }
    ReleaseExecutionState(release_grant);
    FailWith(batch_st);
    return 0;
  }
  return produced;
}

bool PipelineRunner::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  PipelineSource* target =
      RuntimeFilterTarget(stages_, root_source_, root_ops_);
  if (target != nullptr && target->AttachRuntimeFilter(group, column, type)) {
    root_externally_rf_pruned_ = true;
    return true;
  }
  return false;
}

bool PipelineRunner::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  PipelineSource* target =
      RuntimeFilterTarget(stages_, root_source_, root_ops_);
  if (target != nullptr && target->AttachCompositeRuntimeFilter(
                               group, columns, types, case_insensitive)) {
    root_externally_rf_pruned_ = true;
    return true;
  }
  return false;
}

std::vector<RuntimeFacts> RuntimeFactRegistry::Snapshot() const {
  bool any_rf = false;
  for (const auto& c : counters_) {
    if (c && c->rf_attach_count.load(std::memory_order_acquire) > 0) {
      any_rf = true;
      break;
    }
  }
  auto is_externally_pruned = [&](uint64_t root_rid) -> bool {
    if (!any_rf || root_rid == 0) return false;
    std::unordered_set<uint64_t> subtree;
    std::vector<uint64_t> stack{root_rid};
    subtree.insert(root_rid);
    while (!stack.empty()) {
      const uint64_t cur = stack.back();
      stack.pop_back();
      if (const auto it = children_.find(cur); it != children_.end()) {
        for (uint64_t ch : it->second) {
          if (subtree.insert(ch).second) stack.push_back(ch);
        }
      }
    }
    for (uint64_t rid : subtree) {
      const auto it = rf_sources_.find(rid);
      if (it == rf_sources_.end()) continue;
      for (const auto& c : it->second) {
        if (!c) continue;
        const uint32_t attached =
            c->rf_attach_count.load(std::memory_order_acquire);
        if (attached == 0) continue;
        const uint32_t attributed =
            c->rf_attributed_count.load(std::memory_order_acquire);
        if (attached > attributed) return true;
        std::lock_guard<std::mutex> lock(c->rf_mu);
        for (uint64_t writer : c->rf_writers) {
          if (!subtree.contains(writer)) return true;
        }
      }
    }
    return false;
  };
  std::unordered_map<uint64_t, RuntimeFacts> by_rid;
  for (const auto& c : counters_) {
    if (!c || !c->started.load(std::memory_order_acquire) ||
        c->resource_ids.empty()) {
      continue;
    }
    const bool done = c->complete.load(std::memory_order_acquire) &&
                      !c->reset_invalidated.load(std::memory_order_acquire);
    const feedback::ObservationKind kind =
        done ? feedback::ObservationKind::kComplete
             : feedback::ObservationKind::kPartial;
    const uint64_t rows = c->output_rows.load(std::memory_order_relaxed);
    for (uint64_t rid : c->resource_ids) {
      auto [it, inserted] = by_rid.try_emplace(
          rid, RuntimeFacts{
                   .plan_resource_id = rid,
                   .kind = kind,
                   .output_rows = rows,
                   .pruned_by_external_runtime_filter = false,
               });
      if (!inserted &&
          it->second.kind != feedback::ObservationKind::kComplete &&
          kind == feedback::ObservationKind::kComplete) {
        it->second.kind = kind;
        it->second.output_rows = rows;
      }
    }
  }
  std::vector<RuntimeFacts> out;
  out.reserve(by_rid.size());
  for (auto& [rid, fact] : by_rid) {
    fact.pruned_by_external_runtime_filter = is_externally_pruned(rid);
    out.push_back(fact);
  }
  std::ranges::sort(out, {}, &RuntimeFacts::plan_resource_id);
  return out;
}

std::vector<RuntimeFacts> PipelineRunner::CollectRuntimeFacts() const {
  if (!runtime_facts_) return {};
  return runtime_facts_->Snapshot();
}

static void ExplainCompaction(std::ostream& out,
                              const OocTelemetrySnapshot& m) {
  out << " selection_compactions=" << m.selection_compactions
      << " compacted_rows=" << m.compacted_rows
      << " compacted_bytes=" << m.compacted_bytes << "B";
  if (m.materialized_bytes)
    out << " materialized_bytes=" << m.materialized_bytes << "B";
  if (m.decoded_bytes) out << " decoded_bytes=" << m.decoded_bytes << "B";
  if (m.tlcs_requested_bytes || m.tlcs_pread_bytes)
    out << " tlcs_requested_bytes=" << m.tlcs_requested_bytes
        << "B tlcs_pread_bytes=" << m.tlcs_pread_bytes
        << "B tlcs_pread_calls=" << m.tlcs_pread_calls
        << " tlcs_mapped_bytes=" << m.tlcs_mapped_bytes << "B";
  if (m.copied_bytes > 0) {
    out << " copied_bytes=" << m.copied_bytes << "B";
  }
  if (m.row_conversions > 0) {
    out << " row_conversions=" << m.row_conversions;
  }
  if (m.serial_work_ns > 0) {
    out << " serial_work_ns=" << m.serial_work_ns;
  }
  if (m.barrier_wait_ns > 0) {
    out << " barrier_wait_ns=" << m.barrier_wait_ns;
  }
  if (m.spill_read_ops)
    out << " spill_read_bytes=" << m.spill_read_bytes
        << "B spill_read_ops=" << m.spill_read_ops
        << " spill_read_ns=" << m.spill_read_ns;
  if (m.spill_write_ns) out << " spill_write_ns=" << m.spill_write_ns;
  m.ExplainPressure(out);
  if (m.spill_repartition_bytes > 0) {
    out << " spill_repartition_bytes=" << m.spill_repartition_bytes << "B";
  }
}

void PipelineRunner::ExplainStageMovement(std::ostream& out) const {
  if (!stage_metrics_) return;
  for (size_t i = 0; i < stages_.size(); ++i) {
    const auto& metrics = stage_metrics_[i];
    const auto elapsed = metrics.elapsed_ns.load(std::memory_order_acquire);
    if (elapsed >= 0)
      out << " stage_time[" << i << "]{ elapsed_ns=" << elapsed
          << " finish_ns=" << metrics.finish_ns.load(std::memory_order_relaxed)
          << " }";
    const auto m = metrics.movement.Snapshot();
    if (!(m.grant_denials || m.spill_bytes || m.spill_read_ops ||
          m.row_conversions || m.decoded_bytes || m.tlcs_requested_bytes ||
          m.tlcs_pread_bytes || m.copied_bytes || m.spill_repartition_bytes ||
          m.partition_count || m.max_partition_depth || m.reclaim_calls))
      continue;
    out << " stage_io[" << i << "]{";
    if (m.row_conversions) out << " rows=" << m.row_conversions;
    if (m.decoded_bytes) out << " decoded=" << m.decoded_bytes;
    if (m.tlcs_requested_bytes || m.tlcs_pread_bytes)
      out << " tlcs_requested=" << m.tlcs_requested_bytes
          << " tlcs_pread=" << m.tlcs_pread_bytes
          << " tlcs_reads=" << m.tlcs_pread_calls
          << " tlcs_mapped=" << m.tlcs_mapped_bytes;
    if (m.copied_bytes) out << " copied=" << m.copied_bytes;
    if (m.spill_bytes) out << " spill=" << m.spill_bytes;
    if (m.spill_read_ops)
      out << " read=" << m.spill_read_bytes << " reads=" << m.spill_read_ops
          << " read_ns=" << m.spill_read_ns;
    if (m.spill_write_ns) out << " write_ns=" << m.spill_write_ns;
    if (m.spill_repartition_bytes)
      out << " repartition=" << m.spill_repartition_bytes;
    m.ExplainPressure(out);
    if (m.max_partition_depth) out << " depth=" << m.max_partition_depth;
    if (m.reclaim_calls)
      out << " reclaims=" << m.reclaim_calls
          << " reclaimed=" << m.reclaim_bytes;
    out << " }";
  }
}

std::string PipelineRunner::ExplainIr() const { return graph_.column_flow; }

std::string PipelineRunner::ExplainPipeline() const {
  EnsureStageDescriptions();
  const PipelineExecutionMetrics m = Metrics();
  std::ostringstream oss;
  for (const std::string& line : stage_descriptions_) {
    oss << line << "\n";
  }
  oss << "Pipeline: stages=" << stage_descriptions_.size();
  if (m.effective_dop > 0 || m.granted_bytes > 0 ||
      m.operator_budget_bytes > 0) {
    oss << " dop=" << m.effective_dop << " granted=" << m.granted_bytes
        << "B op_budget=" << m.operator_budget_bytes
        << "B grant_wait_ms=" << m.grant_wait_ms;
  }
  oss << " llvm_stages=" << m.native_stages
      << " lamb_select_jit_batches=" << m.lamb_select_jit_batches
      << " lamb_dict_jit_batches=" << m.lamb_dict_jit_batches
      << " lamb_rle_jit_batches=" << m.lamb_rle_jit_batches
      << " lamb_encoded_jit_batches=" << m.lamb_encoded_jit_batches
      << " lamb_for_jit_batches=" << m.lamb_for_jit_batches
      << " lamb_project_jit_batches=" << m.lamb_project_jit_batches
      << " lamb_fused_jit_batches=" << m.lamb_fused_jit_batches
      << " lamb_agg_batches=" << m.lamb_agg_batches
      << " lamb_agg_jit_attempts=" << m.lamb_agg_jit_attempts
      << " lamb_agg_fused_batches=" << m.lamb_agg_fused_batches
      << " lamb_group_jit_batches=" << m.lamb_group_jit_batches
      << " fused_reduce_stages=" << m.fused_reduce_stages
      << " interpreted_stages=" << m.interpreted_stages
      << " jit_kernel_stages=" << m.jit_kernel_stages;
  if (m.fused_filter_reduce_batches > 0) {
    oss << " fused_filter_reduce_batches=" << m.fused_filter_reduce_batches;
  }
  if (m.fused_map_group_agg_batches > 0) {
    oss << " fused_map_group_agg_batches=" << m.fused_map_group_agg_batches;
  }
  if (m.fused_star_group_agg_batches > 0) {
    oss << " fused_star_group_agg_batches=" << m.fused_star_group_agg_batches;
  }
  if (m.c10_run_aligned_batches > 0) {
    oss << " c10_run_aligned_batches=" << m.c10_run_aligned_batches << "/"
        << m.c10_run_aligned_runs;
  }
  if (m.c12_encoded_transfer_cols > 0) {
    oss << " c12_encoded_transfer_cols=" << m.c12_encoded_transfer_cols;
  }
  if (m.r13_empty_bypasses > 0 || m.r13_singleton_batches > 0) {
    oss << " r13_bypass=" << m.r13_empty_bypasses << "/"
        << m.r13_singleton_batches;
  }
  if (m.r14_dedup_dropped_rows > 0) {
    oss << " r14_dedup_dropped=" << m.r14_dedup_dropped_rows;
  }
  if (m.r15_existence_filter_batches > 0 || m.r15_mark_mask_batches > 0) {
    oss << " r15_mask=" << m.r15_existence_filter_batches << "/"
        << m.r15_mark_mask_batches;
  }
  if (m.s9_short_circuit_batches > 0) {
    oss << " s9_short_circuit=" << m.s9_short_circuit_batches << "/"
        << m.s9_short_circuit_words_skipped;
  }
  if (m.s10_adaptive_reorders > 0 || m.s10_repr_switches > 0) {
    oss << " s10_adaptive=" << m.s10_adaptive_reorders << "/"
        << m.s10_repr_switches;
  }
  if (m.l5a_clamped_stages > 0) {
    oss << " l5a_tile_rows=" << m.l5a_tile_rows << "/" << m.l5a_clamped_stages;
  }
  if (m.multi_consumer_fanout_groups > 0) {
    oss << " fanout_groups=" << m.multi_consumer_fanout_groups
        << " fanout_branches=" << m.multi_consumer_fanout_branches;
  }
  if (m.morsel_refill_flushes > 0) {
    oss << " morsel_refills=" << m.morsel_refill_flushes << "/"
        << m.morsel_refill_tiles_coalesced;
  }
  if (m.partition_chains_wired > 0) {
    oss << " partition_chains=" << m.partition_chains_wired << "/"
        << m.partition_chain_partitions;
  }
  oss << " legacy_source_ms=" << m.legacy_source_ms
      << " jit_compiles=" << m.jit_compiles
      << " jit_compile_ms=" << m.jit_compile_ms
      << " async_tier_submits=" << m.async_tier_submits;
  ExplainCompaction(oss, m.ooc);
  ExplainStageMovement(oss);
  ExplainL1aRecords(oss, m);
  if (m.c10_run_aligned_batches > 0 || m.c12_encoded_transfer_cols > 0) {
    oss << "\nRules fired: ";
    bool first = true;
    auto emit_rule = [&](const char* id, uint64_t cnt) {
      if (cnt == 0U) return;
      if (!first) oss << ',';
      oss << "lamb:" << id << '=' << cnt;
      first = false;
    };
    emit_rule("C10", m.c10_run_aligned_batches);
    emit_rule("C12", m.c12_encoded_transfer_cols);
  }
  return oss.str();
}

PipelineExecutionMetrics PipelineRunner::Metrics() const {
  if (ctx_ != nullptr && !grant_released_) {
    return SnapshotMetrics();
  }
  return completed_metrics_;
}

void PipelineRunner::RenderStageTree(size_t stage_idx, std::ostream& out,
                                     int indent, bool is_dump) const {
  if (stage_idx >= stages_.size()) {
    return;
  }
  if (is_dump && stage_idx < stage_source_dumps_.size() &&
      !stage_source_dumps_[stage_idx].empty()) {
    WriteIndentedLines(out, indent, stage_source_dumps_[stage_idx]);
    return;
  }
  const PipelineStageState& stage = stages_[stage_idx];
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
      (stage_idx + 1 == stages_.size() && root_source_) ? root_source_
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

const std::string& PipelineRunner::PlanExplainText() const {
  if (!graph_.plan_explain_text.empty() || !graph_.plan_explain_producer) {
    return graph_.plan_explain_text;
  }
  std::call_once(plan_explain_once_, [this] {
    lazy_plan_explain_text_ = graph_.plan_explain_producer();
  });
  return lazy_plan_explain_text_;
}

void PipelineRunner::Dump(std::ostream& output, int indent) const {
  EnsureStageDescriptions();
  ScopedRenderExecutor render_guard(this);
  indent = std::max(0, indent);
  const std::string pad(static_cast<size_t>(indent), ' ');
  if (!stages_.empty()) {
    std::ostringstream tree;
    RenderStageTree(stages_.size() - 1, tree, indent, /*is_dump=*/true);
    output << tree.str();
    if (!tree.str().empty() && tree.str().back() != '\n') {
      output << '\n';
    }
  }
  const PipelineExecutionMetrics m = Metrics();
  output << graph_.column_flow;
  output << pad << "Pipeline: " << pipeline_summary_cache_
         << " dop=" << m.effective_dop << " granted=" << m.granted_bytes
         << "B op_budget=" << m.operator_budget_bytes
         << "B spill_bytes=" << m.ooc.spill_bytes
         << "B grant_wait_ms=" << m.grant_wait_ms
         << " llvm_stages=" << m.native_stages
         << " lamb_select_jit_batches=" << m.lamb_select_jit_batches
         << " lamb_dict_jit_batches=" << m.lamb_dict_jit_batches
         << " lamb_rle_jit_batches=" << m.lamb_rle_jit_batches
         << " lamb_encoded_jit_batches=" << m.lamb_encoded_jit_batches
         << " lamb_for_jit_batches=" << m.lamb_for_jit_batches
         << " lamb_project_jit_batches=" << m.lamb_project_jit_batches
         << " lamb_fused_jit_batches=" << m.lamb_fused_jit_batches
         << " lamb_agg_batches=" << m.lamb_agg_batches
         << " lamb_agg_jit_attempts=" << m.lamb_agg_jit_attempts
         << " lamb_agg_fused_batches=" << m.lamb_agg_fused_batches
         << " lamb_group_jit_batches=" << m.lamb_group_jit_batches
         << " fused_reduce_stages=" << m.fused_reduce_stages
         << " interpreted_stages=" << m.interpreted_stages
         << " jit_kernel_stages=" << m.jit_kernel_stages;
  if (m.fused_filter_reduce_batches > 0) {
    output << " fused_filter_reduce_batches=" << m.fused_filter_reduce_batches;
  }
  if (m.fused_map_group_agg_batches > 0) {
    output << " fused_map_group_agg_batches=" << m.fused_map_group_agg_batches;
  }
  if (m.fused_star_group_agg_batches > 0) {
    output << " fused_star_group_agg_batches="
           << m.fused_star_group_agg_batches;
  }
  if (m.c10_run_aligned_batches > 0) {
    output << " c10_run_aligned_batches=" << m.c10_run_aligned_batches << "/"
           << m.c10_run_aligned_runs;
  }
  if (m.c12_encoded_transfer_cols > 0) {
    output << " c12_encoded_transfer_cols=" << m.c12_encoded_transfer_cols;
  }
  if (m.r13_empty_bypasses > 0 || m.r13_singleton_batches > 0) {
    output << " r13_bypass=" << m.r13_empty_bypasses << "/"
           << m.r13_singleton_batches;
  }
  if (m.r14_dedup_dropped_rows > 0) {
    output << " r14_dedup_dropped=" << m.r14_dedup_dropped_rows;
  }
  if (m.r15_existence_filter_batches > 0 || m.r15_mark_mask_batches > 0) {
    output << " r15_mask=" << m.r15_existence_filter_batches << "/"
           << m.r15_mark_mask_batches;
  }
  if (m.s9_short_circuit_batches > 0) {
    output << " s9_short_circuit=" << m.s9_short_circuit_batches << "/"
           << m.s9_short_circuit_words_skipped;
  }
  if (m.s10_adaptive_reorders > 0 || m.s10_repr_switches > 0) {
    output << " s10_adaptive=" << m.s10_adaptive_reorders << "/"
           << m.s10_repr_switches;
  }
  if (m.l5a_clamped_stages > 0) {
    output << " l5a_tile_rows=" << m.l5a_tile_rows << "/"
           << m.l5a_clamped_stages;
  }
  if (m.multi_consumer_fanout_groups > 0) {
    output << " fanout_groups=" << m.multi_consumer_fanout_groups
           << " fanout_branches=" << m.multi_consumer_fanout_branches;
  }
  if (m.morsel_refill_flushes > 0) {
    output << " morsel_refills=" << m.morsel_refill_flushes << "/"
           << m.morsel_refill_tiles_coalesced;
  }
  if (m.partition_chains_wired > 0) {
    output << " partition_chains=" << m.partition_chains_wired << "/"
           << m.partition_chain_partitions;
  }
  output << " legacy_source_ms=" << m.legacy_source_ms
         << " jit_compiles=" << m.jit_compiles
         << " jit_compile_ms=" << m.jit_compile_ms
         << " async_tier_submits=" << m.async_tier_submits;
  ExplainCompaction(output, m.ooc);
  ExplainStageMovement(output);
  ExplainL1aRecords(output, m);
  if (m.subquery_cache_hits > 0) {
    output << " correlated_result_cache_hits=" << m.subquery_cache_hits;
  }
  if (m.c10_run_aligned_batches > 0 || m.c12_encoded_transfer_cols > 0) {
    output << '\n' << pad << "Rules fired: ";
    bool first = true;
    auto emit_rule = [&](const char* id, uint64_t cnt) {
      if (cnt == 0U) return;
      if (!first) output << ',';
      output << "lamb:" << id << '=' << cnt;
      first = false;
    };
    emit_rule("C10", m.c10_run_aligned_batches);
    emit_rule("C12", m.c12_encoded_transfer_cols);
  }
}

void PipelineRunner::Explain(std::ostream& output, int indent) const {
  ScopedRenderExecutor render_guard(this);
  indent = std::max(0, indent);
  const std::string& plan_text = PlanExplainText();
  if (!plan_text.empty() || !stages_.empty()) output << graph_.column_flow;
  if (!plan_text.empty()) {
    output << plan_text;
    return;
  }
  if (!stages_.empty()) {
    RenderStageTree(stages_.size() - 1, output, indent,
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
    src->MarkObservedStarted();
  }
  for (const auto& op : ops) {
    RETURN_IF_FAIL(op->Open(ctx));
    op->MarkObservedStarted();
  }
  return Status::kSuccess;
}

StatusOr<bool> PullStreamTile(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, TileArena& arena,
    TileView* out, size_t max_rows, bool* stream_eof,
    std::optional<size_t> parallel_worker_id) {
  out->Reset();
  if (*stream_eof || src == nullptr) {
    *stream_eof = true;
    return false;
  }
  if (max_rows == 0) {
    return false;
  }
  constexpr size_t kDefaultWireCapBytes = size_t{4} << 20;
  const size_t op_b = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  const size_t wire_cap_bytes =
      op_b > 0 ? std::clamp<size_t>(op_b / 4, size_t{256} << 10,
                                    kDefaultWireCapBytes)
               : kDefaultWireCapBytes;
  size_t effective_max_rows =
      arena.SuggestedWireRowCap(max_rows, wire_cap_bytes);
  if (effective_max_rows == max_rows && max_rows > 64 &&
      wire_cap_bytes < (size_t{1} << 20) && arena.UsedBytes() == 0) {
    effective_max_rows = 64;
  }
  const TileArena::Watermark mark = arena.Mark();
  TileView scratch;
  std::optional<JitBatchKernel> chain_kernel;
  while (true) {
    const Status cancel_st = CheckOocCancel(ctx);
    if (!cancel_st.ok()) {
      arena.Rewind(mark);
      return cancel_st;
    }
    TileView cur;
    StatusOr<bool> got_or =
        parallel_worker_id.has_value()
            ? src->NextTileParallel(ctx, *parallel_worker_id, arena, &cur,
                                    effective_max_rows)
            : src->NextTile(ctx, arena, &cur, effective_max_rows);
    if (!got_or.HasValue()) {
      cur.Reset();
      arena.Rewind(mark);
      return got_or.GetStatus();
    }
    if (!got_or.Value() || cur.Empty()) {
      cur.Reset();
      arena.Rewind(mark);
      *stream_eof = true;
      if (!parallel_worker_id.has_value()) {
        src->MarkObservedComplete();
        for (const auto& op : ops) op->MarkObservedComplete();
      }
      for (const auto& op : ops) op->ReleaseScratch();
      return false;
    }
    src->RecordObservedRows(cur.Size());
    bool op_exhausted = false;
    const Status chain_st =
        ApplyOperatorChainTile(ctx, ops, arena, &cur, &scratch, &op_exhausted,
                               /*materialize_selection=*/true, &chain_kernel);
    if (!chain_st.ok()) {
      cur.Reset();
      scratch.Reset();
      arena.Rewind(mark);
      return chain_st;
    }
    if (op_exhausted) {
      *stream_eof = true;
      for (const auto& op : ops) op->ReleaseScratch();
    }
    if (!cur.Empty()) {
      arena.RecordWireBatch(cur.Size(), EstimateTileMemoryBytes(cur));
      *out = std::move(cur);
      return true;
    }
    cur.Reset();
    scratch.Reset();
    arena.Rewind(mark);
    if (*stream_eof) {
      return false;
    }
  }
}

Status CloneTileToPinned(const TileView& src, TileView* out,
                         QueryMemoryGrant* grant, TileArenaBilling billing,
                         size_t* allocated_bytes) {
  if (out == nullptr) {
    return Status::kInvalidArgument;
  }
  out->Reset();
  if (allocated_bytes != nullptr) {
    *allocated_bytes = 0;
  }
  const size_t est = EstimateTileMemoryBytes(src);
  const size_t init_slab =
      std::clamp<size_t>(est, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
  TileArena owned(grant, billing, init_slab);
  TileView copy;
  const Status compact_st = src.CompactInto(owned, &copy, /*copy_strings=*/true,
                                            /*preserve_dict=*/true);
  if (!compact_st.ok()) {
    copy.Reset();
    owned.ReleaseAll();
    return compact_st;
  }
  const size_t cap = owned.CapacityBytes();
  StatusOr<BufferPin> pin_or = owned.FreezeToPin();
  if (!pin_or.HasValue()) {
    copy.Reset();
    owned.ReleaseAll();
    return pin_or.GetStatus();
  }
  BufferPin pin = std::move(pin_or.Value());
  if (pin) {
    const Status pin_st = RunAllocSafe(
        [&]() -> Status {
          copy.AddPin(std::move(pin));
          return Status::kSuccess;
        },
        "CloneTileToPinned attach pin out of memory");
    if (!pin_st.ok()) {
      copy.Reset();
      pin.Reset();
      owned.ReleaseAll();
      return pin_st;
    }
  }
  if (allocated_bytes != nullptr) {
    *allocated_bytes = cap;
  }
  *out = std::move(copy);
  return Status::kSuccess;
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

class SharedSnapshotScanHub::ReaderSource final : public PipelineSource {
 public:
  ReaderSource(std::shared_ptr<SharedSnapshotScanHub> hub, size_t reader_id)
      : hub_(std::move(hub)), reader_id_(reader_id) {}
  ~ReaderSource() override {
    if (hub_ != nullptr) {
      hub_->DetachReader(reader_id_);
    }
  }

  [[nodiscard]] bool CanReset() const noexcept override {
    return hub_ != nullptr && hub_->CanReset();
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "SharedSnapshotScan\n";
    if (hub_ != nullptr) {
      hub_->DumpUpstreamExplain(out, indent + 2);
    }
  }
  Status Open(PipelineContext* ctx) override {
    leftover_.Reset();
    leftover_off_ = 0;
    return hub_ != nullptr ? hub_->OpenReader(reader_id_, ctx)
                           : Status::kSuccess;
  }
  Status Reset(PipelineContext* ctx) override { return Open(ctx); }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (max_rows == 0 || hub_ == nullptr) {
      return false;
    }
    if (leftover_off_ >= leftover_.Size()) {
      leftover_.Reset();
      leftover_off_ = 0;
      ASSIGN_OR_RETURN(bool, got, hub_->NextChunk(reader_id_, ctx, &leftover_));
      if (!got || leftover_.Empty()) {
        leftover_.Reset();
        return false;
      }
    }
    const size_t total = leftover_.Size();
    if (leftover_off_ == 0 && total <= max_rows) {
      *out = std::move(leftover_);
      leftover_.Reset();
      leftover_off_ = 0;
      return true;
    }
    const size_t end = std::min(total, leftover_off_ + max_rows);
    TileView slice = leftover_;
    RETURN_IF_FAIL(
        slice.SliceInPlace(static_cast<uint32_t>(leftover_off_),
                           static_cast<uint32_t>(end - leftover_off_), arena));
    *out = std::move(slice);
    if (end >= total) {
      leftover_.Reset();
      leftover_off_ = 0;
    } else {
      leftover_off_ = end;
    }
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "SharedSnapshotScan";
  }

 private:
  std::shared_ptr<SharedSnapshotScanHub> hub_;
  size_t reader_id_{0};
  TileView leftover_;
  size_t leftover_off_{0};
};

SharedSnapshotScanHub::SharedSnapshotScanHub(
    std::shared_ptr<PipelineSource> upstream, size_t reader_count,
    size_t max_queue_bytes, QueryMemoryGrant* grant, SoloFactory solo_factory)
    : upstream_(std::move(upstream)),
      solo_factory_(std::move(solo_factory)),
      max_queue_bytes_(max_queue_bytes),
      grant_cache_(grant, /*refill_bytes=*/0),
      readers_(reader_count) {}

SharedSnapshotScanHub::~SharedSnapshotScanHub() {
  std::scoped_lock lock(mu_);
  queue_.clear();
  queue_bytes_ = 0;
  grant_cache_.ReleaseAll();
}

std::shared_ptr<PipelineSource> SharedSnapshotScanHub::CreateReader(
    size_t reader_id) {
  return std::make_shared<ReaderSource>(shared_from_this(), reader_id);
}

bool SharedSnapshotScanHub::CanReset() const noexcept {
  return solo_factory_ != nullptr ||
         (upstream_ != nullptr && upstream_->CanReset());
}

void SharedSnapshotScanHub::DumpUpstreamExplain(std::ostream& out,
                                                int indent) const {
  if (upstream_ != nullptr) {
    upstream_->DumpExplain(out, indent);
  }
}

size_t SharedSnapshotScanHub::QueuedBytes() const noexcept {
  std::scoped_lock lock(mu_);
  return queue_bytes_;
}

size_t SharedSnapshotScanHub::SoloFallbackCount() const noexcept {
  std::scoped_lock lock(mu_);
  return solo_fallbacks_;
}

size_t SharedSnapshotScanHub::UpstreamPullCount() const noexcept {
  std::scoped_lock lock(mu_);
  return upstream_pulls_;
}

size_t SharedSnapshotScanHub::ActiveSharedCountLocked() const noexcept {
  size_t count = 0;
  for (const ReaderState& r : readers_) {
    if (!r.detached && !r.solo_pending && !r.solo_active) {
      ++count;
    }
  }
  return count;
}

size_t SharedSnapshotScanHub::OtherSharedCountLocked(
    size_t self_id) const noexcept {
  size_t count = 0;
  for (size_t i = 0; i < readers_.size(); ++i) {
    if (i == self_id) continue;
    const ReaderState& r = readers_[i];
    if (!r.detached && !r.solo_pending && !r.solo_active) {
      ++count;
    }
  }
  return count;
}

void SharedSnapshotScanHub::TrimQueueLocked() noexcept {
  bool any_shared = false;
  uint64_t min_seq = std::numeric_limits<uint64_t>::max();
  for (const ReaderState& r : readers_) {
    if (!r.detached && !r.solo_pending && !r.solo_active) {
      any_shared = true;
      min_seq = std::min(min_seq, r.next_seq);
    }
  }
  if (!any_shared) {
    while (!queue_.empty()) {
      const size_t bytes = queue_.front().bytes;
      queue_bytes_ -= std::min(queue_bytes_, bytes);
      grant_cache_.Release(bytes);
      queue_.pop_front();
    }
    base_seq_ = next_seq_;
    return;
  }
  while (!queue_.empty() && queue_.front().seq < min_seq) {
    const size_t bytes = queue_.front().bytes;
    queue_bytes_ -= std::min(queue_bytes_, bytes);
    grant_cache_.Release(bytes);
    queue_.pop_front();
  }
  base_seq_ = queue_.empty() ? next_seq_ : queue_.front().seq;
}

bool SharedSnapshotScanHub::EvictLaggingReaderLocked(
    size_t self_id, uint64_t min_seq_needed) noexcept {
  if (!solo_factory_ && (upstream_ == nullptr || !upstream_->CanReset())) {
    return false;
  }
  size_t victim = readers_.size();
  uint64_t oldest_seq = min_seq_needed;
  for (size_t i = 0; i < readers_.size(); ++i) {
    if (i == self_id) continue;
    const ReaderState& r = readers_[i];
    if (r.detached || r.solo_pending || r.solo_active) continue;
    if (r.next_seq < oldest_seq ||
        (victim == readers_.size() && r.next_seq == oldest_seq)) {
      victim = i;
      oldest_seq = r.next_seq;
    }
  }
  if (victim == readers_.size()) {
    return false;
  }
  readers_[victim].solo_pending = true;
  readers_[victim].detached = true;
  ++solo_fallbacks_;
  TrimQueueLocked();
  cv_.notify_all();
  return true;
}

Status SharedSnapshotScanHub::ActivateSoloLocked(
    size_t reader_id, PipelineContext* ctx,
    std::unique_lock<std::mutex>& lock) {
  ReaderState& r = readers_[reader_id];
  if (r.solo_active && r.solo_src != nullptr) {
    return Status::kSuccess;
  }
  std::shared_ptr<PipelineSource> solo;
  bool uses_upstream = false;
  if (solo_factory_) {
    const SoloFactory factory = solo_factory_;
    lock.unlock();
    solo = factory();
    if (solo != nullptr) {
      const Status st = solo->Open(ctx);
      lock.lock();
      if (!st.ok()) return st;
    } else {
      lock.lock();
      return StatusError(StatusCode::kRuntimeError,
                         "SharedSnapshotScan solo factory returned null");
    }
  } else if (upstream_ != nullptr && upstream_->CanReset()) {
    while (ActiveSharedCountLocked() > 0 || pulling_ || upstream_solo_busy_) {
      const Status cancel_st = CheckOocCancel(ctx);
      if (!cancel_st.ok()) {
        return cancel_st;
      }
      cv_.wait_for(lock, std::chrono::milliseconds(5));
    }
    upstream_solo_busy_ = true;
    uses_upstream = true;
    std::shared_ptr<PipelineSource> up = upstream_;
    lock.unlock();
    const Status st = up->Reset(ctx);
    lock.lock();
    if (!st.ok()) {
      upstream_solo_busy_ = false;
      cv_.notify_all();
      return st;
    }
    solo = std::move(up);
  } else {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "SharedSnapshotScan solo fallback unavailable for non-resettable "
        "upstream");
  }
  r.solo_pending = false;
  r.solo_active = true;
  r.detached = false;
  r.solo_uses_upstream = uses_upstream;
  r.solo_src = std::move(solo);
  return Status::kSuccess;
}

Status SharedSnapshotScanHub::OpenReader(size_t reader_id,
                                         PipelineContext* ctx) {
  if (reader_id >= readers_.size()) {
    return Status::kInvalidArgument;
  }
  std::unique_lock<std::mutex> lock(mu_);
  ReaderState& r = readers_[reader_id];
  if (r.solo_active && r.solo_src != nullptr) {
    std::shared_ptr<PipelineSource> solo = r.solo_src;
    lock.unlock();
    return solo->Reset(ctx);
  }
  if (r.solo_pending || base_seq_ > 0) {
    if (!r.solo_pending) {
      r.solo_pending = true;
      r.detached = true;
      ++solo_fallbacks_;
    }
    TrimQueueLocked();
    return ActivateSoloLocked(reader_id, ctx, lock);
  }
  r.opened = true;
  r.detached = false;
  r.next_seq = 0;
  return Status::kSuccess;
}

StatusOr<bool> SharedSnapshotScanHub::NextChunk(size_t reader_id,
                                                PipelineContext* ctx,
                                                TileView* out) {
  out->Reset();
  if (reader_id >= readers_.size()) {
    return Status::kInvalidArgument;
  }
  std::unique_lock<std::mutex> lock(mu_);
  for (;;) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    ReaderState& r = readers_[reader_id];
    if (r.solo_active && r.solo_src != nullptr) {
      std::shared_ptr<PipelineSource> solo = r.solo_src;
      lock.unlock();
      TileArena solo_arena(nullptr, TileArenaBilling::kExternallyAccounted,
                           1024);
      ASSIGN_OR_RETURN(
          bool, got, solo->NextTile(ctx, solo_arena, out, kDefaultVectorSize));
      if (!got || out->Empty()) {
        out->Reset();
        return false;
      }
      ASSIGN_OR_RETURN(BufferPin, pin, solo_arena.FreezeToPin());
      if (pin) out->AddPin(std::move(pin));
      return true;
    }
    if (r.solo_pending) {
      RETURN_IF_FAIL(ActivateSoloLocked(reader_id, ctx, lock));
      continue;
    }
    if (r.detached) {
      return false;
    }
    if (r.next_seq >= base_seq_ && r.next_seq < next_seq_) {
      *out = queue_[static_cast<size_t>(r.next_seq - base_seq_)].tile;
      ++r.next_seq;
      TrimQueueLocked();
      cv_.notify_all();
      return true;
    }
    if (!upstream_status_.ok()) {
      return upstream_status_;
    }
    if (upstream_eof_) {
      r.detached = true;
      TrimQueueLocked();
      cv_.notify_all();
      return false;
    }
    if (pulling_) {
      cv_.wait(lock);
      continue;
    }
    pulling_ = true;
    upstream_in_use_ = true;
    const bool need_open = !upstream_opened_;
    std::shared_ptr<PipelineSource> up = upstream_;
    lock.unlock();
    Status open_st = Status::kSuccess;
    // Queue residency is charged once via `grant_cache_` below.
    TileArena pull_arena(nullptr, TileArenaBilling::kExternallyAccounted, 1024);
    TileView pulled;
    size_t frozen_cap = 0;
    StatusOr<bool> got = false;
    if (up == nullptr) {
      got = false;
    } else {
      if (need_open) {
        open_st = up->Open(ctx);
        if (open_st.ok()) up->MarkObservedStarted();
      }
      if (open_st.ok()) {
        got = up->NextTile(ctx, pull_arena, &pulled, kDefaultVectorSize);
        if (got.HasValue() && got.Value() && !pulled.Empty()) {
          up->RecordObservedRows(pulled.Size());
          frozen_cap = pull_arena.CapacityBytes();
          StatusOr<BufferPin> pin_or = pull_arena.FreezeToPin();
          if (!pin_or.HasValue()) {
            pulled.Reset();
            got = pin_or.GetStatus();
          } else if (pin_or.Value()) {
            pulled.AddPin(pin_or.MoveValue());
          }
        } else if (got.HasValue() && !got.Value()) {
          up->MarkObservedComplete();
        }
      }
    }
    lock.lock();
    pulling_ = false;
    if (!open_st.ok()) {
      upstream_status_ = open_st;
      upstream_in_use_ = false;
      cv_.notify_all();
      return open_st;
    }
    if (need_open) {
      upstream_opened_ = true;
    }
    if (!got.HasValue()) {
      upstream_status_ = got.GetStatus();
      upstream_in_use_ = false;
      cv_.notify_all();
      return got.GetStatus();
    }
    if (!got.Value() || pulled.Empty()) {
      upstream_eof_ = true;
      upstream_in_use_ = false;
      readers_[reader_id].detached = true;
      TrimQueueLocked();
      cv_.notify_all();
      return false;
    }
    ++upstream_pulls_;
    const size_t bytes = std::max(EstimateTileMemoryBytes(pulled), frozen_cap);
    const uint64_t chunk_seq = next_seq_;
    while (OtherSharedCountLocked(reader_id) > 0) {
      const bool fits_cap =
          max_queue_bytes_ == 0 ||
          !WillAddExceed(queue_bytes_, bytes, max_queue_bytes_);
      if (fits_cap && grant_cache_.Reserve(bytes)) {
        queue_.push_back({chunk_seq, pulled, bytes});
        queue_bytes_ += bytes;
        next_seq_ = chunk_seq + 1;
        *out = std::move(pulled);
        readers_[reader_id].next_seq = chunk_seq + 1;
        TrimQueueLocked();
        cv_.notify_all();
        return true;
      }
      if (!EvictLaggingReaderLocked(reader_id, chunk_seq)) {
        const Status err =
            StatusError(StatusCode::kMemoryLimitExceeded,
                        "SharedSnapshotScan queue exceeded memory grant");
        upstream_status_ = err;
        upstream_in_use_ = false;
        readers_[reader_id].detached = true;
        TrimQueueLocked();
        cv_.notify_all();
        return err;
      }
    }
    // No other active shared reader needs buffering: hand chunk straight out.
    next_seq_ = chunk_seq + 1;
    base_seq_ = next_seq_;
    readers_[reader_id].next_seq = chunk_seq + 1;
    *out = std::move(pulled);
    cv_.notify_all();
    return true;
  }
}

void SharedSnapshotScanHub::DetachReader(size_t reader_id) noexcept {
  if (reader_id >= readers_.size()) {
    return;
  }
  std::scoped_lock lock(mu_);
  ReaderState& r = readers_[reader_id];
  if (r.solo_uses_upstream) {
    upstream_solo_busy_ = false;
    r.solo_uses_upstream = false;
  }
  r.solo_src.reset();
  r.solo_active = false;
  if (!r.solo_pending) {
    r.detached = true;
  }
  TrimQueueLocked();
  if (ActiveSharedCountLocked() == 0 && !pulling_) {
    upstream_in_use_ = false;
  }
  cv_.notify_all();
}

}  // namespace tinylamb
