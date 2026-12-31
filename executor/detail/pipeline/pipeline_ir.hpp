/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <concepts>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/detail/lamb_value.hpp"
#include "executor/detail/r4b_gate.hpp"
#include "executor/executor_base.hpp"
#include "expression/jit_batch.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/stage_opt.hpp"
#include "expression/tile_view.hpp"
#include "type/collation.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class EvaluationContext;
struct ExecutorChunkScratch;
class OocGroupAggSink;
class PipelineExecutor;
class SpillableStore;
class HighProgram;
struct HighRegion;
struct HighRegionScope;
struct HighCommand;
struct HighMemory;
struct HighInput;
enum class StatementType : uint8_t;
struct OocSharedCteState;
using SharedCteStates = std::map<uint64_t, std::shared_ptr<OocSharedCteState>>;

class SelectStatement;
class TransactionContext;

namespace relational_detail {
struct Relation;
struct Scope;
}  // namespace relational_detail

// L1a immutable per-stage override snapshot published only at blocking wave
// boundaries (L1b/L2 remain strictly frozen).
struct L1aStageOverride {
  size_t stage_ordinal{0};
  std::optional<size_t> dop_limit;
  std::optional<size_t> memory_budget_bytes;
  std::optional<size_t> partition_count;
  bool bypass_optional_rf{false};
  bool build_side_flipped{false};
};

struct L1aReoptRecord {
  uint64_t generation{0};
  size_t wave_end_stage{0};
  size_t target_stage_ordinal{0};
  std::string_view action;
  std::string_view decision;
  std::string_view reason;
  uint64_t observed_rows{0};
  uint64_t observed_bytes{0};
  uint64_t old_cost_ns{0};
  uint64_t new_cost_ns{0};
  uint64_t sync_ns{0};
  uint64_t reopt_ns{0};
  uint64_t compile_ns{0};
  uint64_t handover_ns{0};
};

struct ExecutionPlanVersion {
  uint64_t generation{1};
  std::vector<L1aStageOverride> overrides;

  [[nodiscard]] const L1aStageOverride* FindOverride(
      size_t stage_ordinal) const noexcept {
    for (const auto& ov : overrides) {
      if (ov.stage_ordinal == stage_ordinal) return &ov;
    }
    return nullptr;
  }
};

struct PipelineExecutionMetrics {
  double legacy_source_ms{0.0};
  double grant_wait_ms{0.0};
  double jit_compile_ms{0.0};
  uint64_t jit_compiles{0};
  uint64_t async_tier_submits{0};
  size_t granted_bytes{0};
  size_t operator_budget_bytes{0};
  // Actual worker count used by blocking stages (not permitted_dop).
  size_t effective_dop{1};
  size_t permitted_dop{1};
  uint64_t subquery_cache_hits{0};
  // Whole-stage native count (JitBatchKernel::Native()).
  size_t native_stages{0};
  // Non-Native() stage count (native_stages + interpreted_stages == stages).
  size_t interpreted_stages{0};
  // Subset of interpreted_stages that ran >= 1 per-operator/sink Lamb JIT batch
  // (exact for single-stage blocking waves and the root stage; concurrent
  // multi-stage waves are excluded because PipelineContext counters are
  // shared).
  size_t jit_kernel_stages{0};
  size_t fused_reduce_stages{0};
  size_t multi_consumer_fanout_groups{0};
  size_t multi_consumer_fanout_branches{0};
  uint64_t morsel_refill_flushes{0};
  uint64_t morsel_refill_tiles_coalesced{0};
  size_t partition_chains_wired{0};
  uint64_t partition_chain_partitions{0};
  uint64_t lamb_select_jit_batches{}, lamb_for_jit_batches{},
      lamb_dict_jit_batches{}, lamb_rle_jit_batches{},
      lamb_encoded_jit_batches{}, lamb_project_jit_batches{},
      lamb_fused_jit_batches{}, lamb_agg_batches{}, lamb_agg_jit_attempts{},
      lamb_agg_fused_batches{}, lamb_group_jit_batches{};
  // P1-2(a): batches whose FilterOp predicate ran inside the reduce kernel.
  uint64_t fused_filter_reduce_batches{};
  // P1-2(b): batches whose Map + KeyHash/DenseUpsert + AggUpdate ran fused.
  uint64_t fused_map_group_agg_batches{};
  // P1-2(c): batches whose StarProbe + Map + KeyHash/DenseUpsert + AggUpdate
  // ran fused without materializing JoinOutput.
  uint64_t fused_star_group_agg_batches{};
  // C10/C12: run-aligned intersection batches/runs and encoding-preserving
  // passthrough column transfers.
  uint64_t c10_run_aligned_batches{};
  uint64_t c10_run_aligned_runs{};
  uint64_t c12_encoded_transfer_cols{};
  // R13/R14/R15: runtime empty/singleton hash-join bypass, existence build
  // dedup dropped rows, zero-copy existence domain.filter and Word64 mark mask.
  uint64_t r13_empty_bypasses{};
  uint64_t r13_singleton_batches{};
  uint64_t r14_dedup_dropped_rows{};
  uint64_t r15_existence_filter_batches{};
  uint64_t r15_mark_mask_batches{};
  // S9/S10: two-level Word64 short-circuit batches/skipped words, and L0
  // adaptive predicate/RF cluster reorders and Bitmask<->RowList switches.
  uint64_t s9_short_circuit_batches{};
  uint64_t s9_short_circuit_words_skipped{};
  uint64_t s10_adaptive_reorders{};
  uint64_t s10_repr_switches{};
  // L5a: cache-aware tile sizing minimum clamped tile rows (0 = unclamped) and
  // count of blocking stages clamped below kDefaultVectorSize.
  uint64_t l5a_tile_rows{};
  uint64_t l5a_clamped_stages{};
  uint64_t l1a_plan_generation{1};
  std::vector<L1aReoptRecord> l1a_records;
  OocTelemetrySnapshot ooc;
};

struct RuntimeFacts {
  uint64_t plan_resource_id{0};
  feedback::ObservationKind kind{feedback::ObservationKind::kPartial};
  uint64_t output_rows{0};
  bool pruned_by_external_runtime_filter{false};
};

// Thread-safe per-operator/source counter scoped to a single PipelineRunner
// execution (docs/ir/74-lambir.md §4.12). `resource_ids` is populated during
// lowering before execution starts.
struct RuntimeFactCounter {
  std::atomic<uint64_t> output_rows{0};
  std::atomic<bool> started{false};
  std::atomic<bool> complete{false};
  std::atomic<bool> reset_invalidated{false};
  std::atomic<bool> allow_rescan_after_complete{false};
  std::atomic<uint32_t> rf_attach_count{0};
  std::atomic<uint32_t> rf_attributed_count{0};
  std::vector<uint64_t> resource_ids;
  mutable std::mutex rf_mu;
  std::vector<uint64_t> rf_writers;

  void MarkStarted() noexcept {
    started.store(true, std::memory_order_release);
  }
  void AddRows(uint64_t n) noexcept {
    if (n == 0 || complete.load(std::memory_order_relaxed)) return;
    started.store(true, std::memory_order_relaxed);
    output_rows.fetch_add(n, std::memory_order_relaxed);
  }
  void RecordExact(uint64_t n) noexcept {
    output_rows.store(n, std::memory_order_relaxed);
    MarkComplete();
  }
  void MarkComplete() noexcept {
    started.store(true, std::memory_order_release);
    if (!reset_invalidated.load(std::memory_order_acquire)) {
      complete.store(true, std::memory_order_release);
    }
  }
  void AllowRescanAfterComplete() noexcept {
    allow_rescan_after_complete.store(true, std::memory_order_release);
  }
  void OnReset() noexcept {
    if (complete.load(std::memory_order_acquire) &&
        allow_rescan_after_complete.load(std::memory_order_acquire)) {
      return;
    }
    reset_invalidated.store(true, std::memory_order_release);
    complete.store(false, std::memory_order_release);
  }
  void NoteRuntimeFilterAttached() noexcept {
    rf_attach_count.fetch_add(1, std::memory_order_release);
  }
  void AttributeRuntimeFilterWriter(uint64_t writer_resource_id) {
    if (writer_resource_id == 0) return;
    {
      std::lock_guard<std::mutex> lock(rf_mu);
      if (std::ranges::find(rf_writers, writer_resource_id) ==
          rf_writers.end()) {
        rf_writers.push_back(writer_resource_id);
      }
    }
    rf_attributed_count.fetch_add(1, std::memory_order_release);
  }
};

class PipelineSource;

// Execution-local registry collecting per-plan-node `RuntimeFacts` and
// resolving whether attached runtime filters originated outside a node's
// subtree. Allocated only when `capture_explain || collect_runtime_facts`.
class RuntimeFactRegistry {
 public:
  std::shared_ptr<RuntimeFactCounter> Ensure(
      std::shared_ptr<RuntimeFactCounter>* slot) {
    if (*slot == nullptr) {
      *slot = std::make_shared<RuntimeFactCounter>();
      counters_.push_back(*slot);
    }
    return *slot;
  }
  std::shared_ptr<RuntimeFactCounter> Attach(
      std::shared_ptr<RuntimeFactCounter>* slot, uint64_t resource_id) {
    auto counter = Ensure(slot);
    if (resource_id != 0 &&
        std::ranges::find(counter->resource_ids, resource_id) ==
            counter->resource_ids.end()) {
      counter->resource_ids.push_back(resource_id);
    }
    return counter;
  }
  void DetachResourceIds(std::shared_ptr<RuntimeFactCounter>* slot) noexcept {
    if (*slot != nullptr) {
      (*slot)->resource_ids.clear();
    }
  }
  void BindRfSource(uint64_t resource_id,
                    const std::shared_ptr<RuntimeFactCounter>& counter) {
    if (resource_id == 0 || counter == nullptr) return;
    auto& list = rf_sources_[resource_id];
    if (std::ranges::find(list, counter) == list.end()) {
      list.push_back(counter);
    }
  }
  void AddChildEdge(uint64_t parent_rid, uint64_t child_rid) {
    if (parent_rid == 0 || child_rid == 0 || parent_rid == child_rid) return;
    auto& list = children_[parent_rid];
    if (std::ranges::find(list, child_rid) == list.end()) {
      list.push_back(child_rid);
    }
  }
  void MarkPeekFiltered(const PipelineSource* src) {
    if (src != nullptr &&
        std::ranges::find(peek_filtered_, src) == peek_filtered_.end()) {
      peek_filtered_.push_back(src);
    }
  }
  [[nodiscard]] bool IsPeekFiltered(const PipelineSource* src) const noexcept {
    return src != nullptr &&
           std::ranges::find(peek_filtered_, src) != peek_filtered_.end();
  }
  void ClearPeekFiltered(const PipelineSource* src) noexcept {
    std::erase(peek_filtered_, src);
  }
  void FinishLowering() noexcept { peek_filtered_.clear(); }

  [[nodiscard]] std::vector<RuntimeFacts> Snapshot() const;

 private:
  std::vector<std::shared_ptr<RuntimeFactCounter>> counters_;
  std::unordered_map<uint64_t, std::vector<std::shared_ptr<RuntimeFactCounter>>>
      rf_sources_;
  std::unordered_map<uint64_t, std::vector<uint64_t>> children_;
  std::vector<const PipelineSource*> peek_filtered_;
};

// Shared execution state for one compiled PipelineGraph execution.
struct PipelineStage;
struct PipelineStageState;
struct PipelineGraph;
struct PipelineCall;
struct PipelineCalls;
struct PipelineLoop;
struct PipelineStatePlan;
struct PipelineFrame {
  // Forward publications through scopes that do not themselves read the CTE.
  // The publishing context owns the relation, grant and spill store.
  std::map<uint64_t, std::weak_ptr<OocSharedCteState>> publications;
  std::vector<Value> captures;
  std::unordered_map<size_t, std::shared_ptr<const relational_detail::Relation>>
      deltas;
};
class PipelineSink;
class PipelineContext {
 public:
  // Execution and dependency analysis share the lexical scope captured by
  // the SQL binder. A CTE may shadow an outer column of the same name.
  struct SubqueryExecuteFn {
    using Callback = std::function<StatusOr<relational_detail::Relation>(
        TransactionContext&, const SelectStatement&,
        const relational_detail::Scope*)>;
    Callback execute;
    // Compile a lexical body with typed capture and work-table inputs.
    using Binder = std::function<StatusOr<std::shared_ptr<HighProgram>>(
        TransactionContext&, const SelectStatement&, HighRegion&, const Schema&,
        HighRegionScope&)>;
    Binder bind;
    void BindCommand(std::shared_ptr<HighProgram> program);
    // Commands can bind further inputs synchronously as their schemas become
    // available. Both relation consumers and batch writers use the same site.
    std::function<StatusOr<std::shared_ptr<const SelectStatement>>(
        TransactionContext&, const SelectStatement&, const Schema&)>
        resolve;
    // Called once per logical batch, before ownership moves to the store.
    // A consumer can inspect the input or replace it in place using `arena`.
    using BatchMap = std::function<Status(TileView&, TileArena&)>;
    [[nodiscard]] StatusOr<Executor> StageInput(
        TransactionContext&, const SelectStatement&, const BatchMap&,
        Schema* input_schema = nullptr) const;
    std::shared_ptr<const PipelineCalls> calls;
    std::shared_ptr<const PipelineFrame> frame;
    const PipelineCall* Lookup(const SelectStatement&) const;
    std::optional<Schema> outer_alias;
    std::function<const Schema*(const SelectStatement&, const std::string&)>
        inherited_schema;
    SubqueryExecuteFn() = default;
    template <class F>
      requires(!std::same_as<std::remove_cvref_t<F>, SubqueryExecuteFn>)
    SubqueryExecuteFn(F&& fn) : execute(std::forward<F>(fn)) {}
    explicit operator bool() const noexcept {
      return calls != nullptr || static_cast<bool>(execute) ||
             static_cast<bool>(bind);
    }
    StatusOr<relational_detail::Relation> operator()(
        TransactionContext&, const SelectStatement&,
        const relational_detail::Scope*) const;
  };

  PipelineContext(TransactionContext* txn_in, QueryMemoryGrant grant_in,
                  size_t dop_in = 1, SpillStoreOptions spill_options = {});
  ~PipelineContext() = default;

  PipelineContext(const PipelineContext&) = delete;
  PipelineContext& operator=(const PipelineContext&) = delete;
  PipelineContext(PipelineContext&&) = delete;
  PipelineContext& operator=(PipelineContext&&) = delete;

  [[nodiscard]] size_t OperatorBudgetBytes(size_t b_min = 0) const noexcept;
  [[nodiscard]] size_t DopBudgetBytes() const noexcept;
  [[nodiscard]] size_t WaveStageCount() const noexcept {
    return wave_stage_count_;
  }
  [[nodiscard]] size_t WaveStartUsedBytes() const noexcept {
    return wave_start_used_;
  }
  [[nodiscard]] bool HasWaveMemoryOverride() const noexcept {
    return wave_dop_budget_ > 0;
  }
  // Attempts to grow the grant so this operator's share covers
  // `needed_op_budget` (or expands by at least `min_delta`), using
  // FixedResidentBytes() and GrowingConsumerCount() to avoid amplifying
  // across fixed resident builds.
  [[nodiscard]] bool TryGrowOperatorBudget(size_t needed_op_budget,
                                           size_t min_delta = 0) noexcept;
  // Divide a stage's authorized share once. The minimum covers staging
  // buffers only, actual reservations still go through the query grant.
  [[nodiscard]] static size_t WorkerBudgetBytes(size_t stage_budget,
                                                size_t workers) noexcept {
    return workers <= 1
               ? stage_budget
               : std::max<size_t>(size_t{16} << 10, stage_budget / workers);
  }
  // Published before dispatch. No stage mutates the wave while workers run.
  void BeginWave(std::span<const PipelineStageState> stages) noexcept;
  // At a pressure boundary a peer may have satisfied the request already.
  // A failed pull instead requires freeing resident state before retrying.
  enum class ReclaimCause { kPressure, kFailedPull };
  void ReturnUnusedGrant(size_t minimum) noexcept;
  [[nodiscard]] Status Reclaim(PipelineSink& sink,
                               std::optional<size_t> worker = {},
                               ReclaimCause cause = ReclaimCause::kPressure);
  [[nodiscard]] Status CheckCancelled() const noexcept;
  [[nodiscard]] PipelineExecutionMetrics Snapshot() const noexcept;

  OocQueryMetrics ooc_metrics;
  SpillStore spill_store;
  TransactionContext* txn{nullptr};
  size_t effective_dop{1};
  size_t permitted_dop{1};
  size_t native_stages{0};
  size_t interpreted_stages{0};
  std::atomic<size_t> jit_kernel_stages{0};
  size_t fused_reduce_stages{0};
  size_t multi_consumer_fanout_groups{0};
  size_t multi_consumer_fanout_branches{0};
  size_t partition_chains_wired{0};
  std::atomic<uint64_t> lamb_select_jit_batches{}, lamb_for_jit_batches{},
      lamb_dict_jit_batches{}, lamb_rle_jit_batches{},
      lamb_encoded_jit_batches{}, lamb_project_jit_batches{},
      lamb_fused_jit_batches{}, lamb_agg_batches{}, lamb_agg_jit_attempts{},
      lamb_agg_fused_batches{}, lamb_group_jit_batches{};
  std::atomic<uint64_t> fused_filter_reduce_batches{0};
  std::atomic<uint64_t> fused_map_group_agg_batches{0};
  std::atomic<uint64_t> fused_star_group_agg_batches{0};
  std::atomic<uint64_t> c10_run_aligned_batches{0};
  std::atomic<uint64_t> c10_run_aligned_runs{0};
  std::atomic<uint64_t> c12_encoded_transfer_cols{0};
  std::atomic<uint64_t> r13_empty_bypasses{0};
  std::atomic<uint64_t> r13_singleton_batches{0};
  std::atomic<uint64_t> r14_dedup_dropped_rows{0};
  std::atomic<uint64_t> r15_existence_filter_batches{0};
  std::atomic<uint64_t> r15_mark_mask_batches{0};
  std::atomic<uint64_t> s9_short_circuit_batches{0};
  std::atomic<uint64_t> s9_short_circuit_words_skipped{0};
  std::atomic<uint64_t> s10_adaptive_reorders{0};
  std::atomic<uint64_t> s10_repr_switches{0};
  std::atomic<uint64_t> l5a_tile_rows{0};
  std::atomic<uint64_t> l5a_clamped_stages{0};
  std::atomic<uint64_t> legacy_source_ns{0};
  std::atomic<uint64_t> jit_compile_ns{0};
  std::atomic<uint64_t> jit_compiles{0};
  std::atomic<uint64_t> async_tier_submits{0};
  std::atomic<uint64_t> subquery_cache_hits{0};
  std::atomic<uint64_t> morsel_refill_flushes{0};
  std::atomic<uint64_t> morsel_refill_tiles_coalesced{0};
  std::atomic<uint64_t> partition_chain_partitions{0};
  [[nodiscard]] JitCompileSink JitSink() noexcept {
    if (jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
      return {};
    }
    return {&jit_compile_ns, &jit_compiles};
  }
  // Sum of counters that represent actually executed Lamb JIT batches
  // (excludes lamb_agg_batches and lamb_agg_jit_attempts, which include
  // non-JIT fallbacks and failed attempts).
  [[nodiscard]] uint64_t TotalLambJitBatches() const noexcept {
    return lamb_select_jit_batches.load(std::memory_order_relaxed) +
           lamb_for_jit_batches.load(std::memory_order_relaxed) +
           lamb_dict_jit_batches.load(std::memory_order_relaxed) +
           lamb_rle_jit_batches.load(std::memory_order_relaxed) +
           lamb_encoded_jit_batches.load(std::memory_order_relaxed) +
           lamb_project_jit_batches.load(std::memory_order_relaxed) +
           lamb_fused_jit_batches.load(std::memory_order_relaxed) +
           lamb_agg_fused_batches.load(std::memory_order_relaxed) +
           lamb_group_jit_batches.load(std::memory_order_relaxed) +
           fused_filter_reduce_batches.load(std::memory_order_relaxed) +
           fused_map_group_agg_batches.load(std::memory_order_relaxed) +
           fused_star_group_agg_batches.load(std::memory_order_relaxed);
  }
  // Optional subquery/CTE executor injected by upper layers (e.g. SqlEngine).
  SubqueryExecuteFn subquery_executor;
  // Only valid during the owning graph's execution.
  std::function<Status(size_t)> publish_stage;
  QueryMemoryGrant grant;

 private:
  [[nodiscard]] size_t LiveWaveShare() const noexcept;
  size_t wave_share_{0};
  size_t wave_floor_{0};
  size_t wave_dop_budget_{0};
  size_t wave_stage_count_{0};
  size_t wave_start_used_{0};
  const PipelineStageState* single_stage_{nullptr};

 public:
  SharedCteStates shared_cte_states;
  std::optional<size_t> auto_dop_minimum{};
  // True when the enclosing graph was sized via PipelineGraph::SetAutoDop
  // (kAutoDop), even if permitted_dop was clamped or activated with a frame.
  bool auto_dop_sizing{false};
  std::shared_ptr<const ExecutionPlanVersion> plan_version;
  [[nodiscard]] size_t StageDopLimit(const PipelineStageState& stage) const;
};

struct PipelinePartitionChain;
[[nodiscard]] bool ShouldRunPartitionChain(const PipelinePartitionChain& chain,
                                           const PipelineContext& ctx) noexcept;

// Optional physical encoding for one pull. The frame owns the storage
// through publication, including when another worker resumes the source.
// A zero size denotes a plain chunk. Otherwise each representative has
// a positive weight and operators must preserve its ordinal.
struct PipelineWeights {
  std::array<uint32_t, kDefaultVectorSize> values;
  size_t size{};
};

// Pull-based chunk producer starting a pipeline.
class PipelineSource {
 public:
  PipelineSource() = default;
  PipelineSource(const PipelineSource&) = delete;
  PipelineSource& operator=(const PipelineSource&) = delete;
  PipelineSource(PipelineSource&&) = delete;
  PipelineSource& operator=(PipelineSource&&) = delete;
  virtual ~PipelineSource() = default;

  [[nodiscard]] virtual Status Open(PipelineContext* /*ctx*/) {
    return Status::kSuccess;
  }
  [[nodiscard]] virtual bool CanReset() const noexcept { return false; }
  [[nodiscard]] virtual Status Reset(PipelineContext* /*ctx*/) {
    return StatusError(StatusCode::kNotImplemented,
                       "PipelineSource does not support Reset");
  }
  // Positive max_rows: false signals EOF. Zero-row call: false is not EOF.
  // Output buffers live in `arena` (valid until its next Reset/Rewind/Release)
  // or are retained by `BufferPin`s attached to `*out`.
  [[nodiscard]] virtual StatusOr<bool> NextTile(
      PipelineContext* ctx, TileArena& arena, TileView* out,
      size_t max_rows = kDefaultVectorSize) = 0;

  // Called during lowering, before Open. On acceptance all output batches,
  // including spill replay, expose exactly these input slots in this order.
  virtual bool BindOutputColumns(const std::vector<size_t>& /*slots*/,
                                 size_t /*input_width*/) {
    return false;
  }

  // Stronger than the output schema: no value in this slot can carry a
  // runtime collation. Computed or mixed inputs must decline by default.
  [[nodiscard]] virtual bool EmitsUncollatedVarchar(
      slot_t /*slot*/) const noexcept {
    return false;
  }

  virtual bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& /*group*/,
      slot_t /*column*/, ValueType /*type*/) {
    return false;
  }
  virtual bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& /*group*/,
      const std::vector<slot_t>& /*columns*/,
      const std::vector<ValueType>& /*types*/,
      const std::vector<bool>& /*case_insensitive*/) {
    return false;
  }

  [[nodiscard]] virtual bool SupportsParallelPull() const noexcept {
    return false;
  }
  // True when unordered parallel pulls are safe even at the root stage
  // (e.g. ParallelTableScanSource, OocAdaptiveHashProbeSource).
  [[nodiscard]] virtual bool SupportsParallelRoot() const noexcept {
    return false;
  }
  [[nodiscard]] virtual Status OpenParallel(PipelineContext* ctx,
                                            size_t /*worker_count*/) {
    return Open(ctx);
  }
  [[nodiscard]] virtual StatusOr<bool> NextTileParallel(
      PipelineContext* ctx, size_t /*worker_id*/, TileArena& arena,
      TileView* out, size_t max_rows = kDefaultVectorSize) {
    return NextTile(ctx, arena, out, max_rows);
  }
  virtual void ReleaseParallelWorker(size_t /*worker_id*/) noexcept {}
  // Called once after Open and before dispatching any workers. A source
  // can decline without allocating auxiliary state for ordinary readers.
  virtual StatusOr<bool> PrepareMultiplicity(PipelineContext*) { return false; }
  [[nodiscard]] virtual StatusOr<bool> PullTile(PipelineContext* ctx,
                                                std::optional<size_t> worker,
                                                TileArena& arena, TileView* out,
                                                size_t limit,
                                                PipelineWeights* /*weights*/) {
    return worker ? NextTileParallel(ctx, *worker, arena, out, limit)
                  : NextTile(ctx, arena, out, limit);
  }
  [[nodiscard]] virtual std::optional<uint64_t> EstimatedRowCount()
      const noexcept {
    return std::nullopt;
  }
  [[nodiscard]] virtual std::optional<uint64_t> ObservedStateBytes()
      const noexcept {
    return std::nullopt;
  }
  [[nodiscard]] virtual std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) {
    return std::nullopt;
  }
  [[nodiscard]] virtual bool RequiresBufferMemoryGrant() const noexcept {
    return false;
  }
  [[nodiscard]] virtual bool HasRuntimeFilterDependency() const noexcept {
    return false;
  }
  // C5: AllVisible unfiltered column summary across TLCS block metadata or
  // resident PAX sub-regions (never substitutes integer SUM for DOUBLE/ALP).
  struct ExactColumnAggSummary {
    uint64_t row_count{0};
    uint64_t non_null_count{0};
    bool has_exact_non_null_count{false};
    bool has_int_min_max{false};
    int64_t int_min{0};
    int64_t int_max{0};
    bool has_exact_int_sum{false};
    platform::Int128 int_sum{0};
    bool has_dbl_min_max{false};
    double dbl_min{0.0};
    double dbl_max{0.0};
  };

  [[nodiscard]] virtual std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* /*ctx*/) const {
    return std::nullopt;
  }
  [[nodiscard]] virtual std::optional<ExactColumnAggSummary>
  TryExactUnfilteredColumnSummary(PipelineContext* /*ctx*/,
                                  slot_t /*output_col*/,
                                  CodecAggKind /*kind*/) const {
    return std::nullopt;
  }
  [[nodiscard]] virtual std::string Describe() const = 0;
  virtual void DumpExplain(std::ostream& out, int indent) const {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
  virtual void Explain(std::ostream& out, int indent) const {
    DumpExplain(out, indent);
  }

  void SetRuntimeFactCounter(
      std::shared_ptr<RuntimeFactCounter> counter) noexcept {
    runtime_fact_counter_ = std::move(counter);
  }
  [[nodiscard]] const std::shared_ptr<RuntimeFactCounter>&
  RuntimeFactCounterPtr() const noexcept {
    return runtime_fact_counter_;
  }
  [[nodiscard]] std::shared_ptr<RuntimeFactCounter>*
  MutableRuntimeFactCounter() noexcept {
    return &runtime_fact_counter_;
  }
  void MarkObservedStarted() const noexcept {
    if (runtime_fact_counter_ != nullptr) runtime_fact_counter_->MarkStarted();
  }
  void RecordObservedRows(uint64_t n) const noexcept {
    if (runtime_fact_counter_ != nullptr) runtime_fact_counter_->AddRows(n);
  }
  void RecordObservedExact(uint64_t n) const noexcept {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->RecordExact(n);
    }
  }
  void MarkObservedComplete() const noexcept {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->MarkComplete();
    }
  }
  void AllowObservedRescan() const noexcept {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->AllowRescanAfterComplete();
    }
  }
  void NoteObservedReset() const noexcept {
    if (runtime_fact_counter_ != nullptr) runtime_fact_counter_->OnReset();
  }
  void NoteRuntimeFilterAttached() const noexcept {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->NoteRuntimeFilterAttached();
    }
  }
  void AttributeRuntimeFilterWriter(uint64_t writer_resource_id) const {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->AttributeRuntimeFilterWriter(writer_resource_id);
    }
  }

 private:
  std::shared_ptr<RuntimeFactCounter> runtime_fact_counter_;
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

  [[nodiscard]] virtual Status Open(PipelineContext* /*ctx*/) {
    return Status::kSuccess;
  }
  // `input` may point into `arena`; operators may append to `arena` (and rewind
  // only to a watermark taken on entry) without invalidating `input`.
  [[nodiscard]] virtual Status ProcessTile(PipelineContext* ctx,
                                           const TileView& input,
                                           TileArena& arena, TileView* output,
                                           bool* exhausted) = 0;
  [[nodiscard]] virtual Status ProcessTilePassThrough(
      PipelineContext* ctx, const TileView& input, TileArena& arena,
      TileView* output, bool* exhausted, bool* passed_through) {
    *passed_through = false;
    return ProcessTile(ctx, input, arena, output, exhausted);
  }
  [[nodiscard]] virtual Status ProcessTileOwned(PipelineContext* ctx,
                                                TileView* input,
                                                TileArena& arena,
                                                TileView* output,
                                                bool* exhausted, bool* passed) {
    return ProcessTilePassThrough(ctx, *input, arena, output, exhausted,
                                  passed);
  }
  // Called once on the stage prototype after all workers have joined and
  // the physical input reached EOF without early termination.
  virtual void OnInputDrained() noexcept {}
  // Releases worker-resident, grant-accounted scratch buffers at stage end,
  // stream EOF, or memory-pressure reclaim. Safe to call repeatedly.
  virtual void ReleaseScratch() noexcept {}
  [[nodiscard]] virtual bool SupportsSelectionInput() const noexcept {
    return false;
  }
  [[nodiscard]] virtual bool EarlyStopRequested() const noexcept {
    return false;
  }
  [[nodiscard]] virtual Status ProcessTileInPlaceSelection(
      PipelineContext* /*ctx*/, TileArena& /*arena*/, TileView* /*tile*/,
      bool* /*exhausted*/, bool* handled) {
    *handled = false;
    return Status::kSuccess;
  }
  [[nodiscard]] virtual std::string Describe() const = 0;
  [[nodiscard]] virtual bool IsRowPreserving() const noexcept { return false; }
  [[nodiscard]] virtual bool IsPassThrough() const noexcept { return false; }
  [[nodiscard]] virtual bool PreservesMultiplicity() const noexcept {
    return IsPassThrough();
  }
  [[nodiscard]] virtual bool IsParallelSafe() const noexcept { return false; }
  // Fail-closed: only slot-preserving, row-independent ops return false.
  [[nodiscard]] virtual bool BlocksRuntimeFilterPushdown() const noexcept {
    return true;
  }
  [[nodiscard]] virtual std::unique_ptr<PipelineOperator> CloneForWorker()
      const {
    return nullptr;
  }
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

  void SetRuntimeFactCounter(
      std::shared_ptr<RuntimeFactCounter> counter) noexcept {
    runtime_fact_counter_ = std::move(counter);
  }
  [[nodiscard]] const std::shared_ptr<RuntimeFactCounter>&
  RuntimeFactCounterPtr() const noexcept {
    return runtime_fact_counter_;
  }
  [[nodiscard]] std::shared_ptr<RuntimeFactCounter>*
  MutableRuntimeFactCounter() noexcept {
    return &runtime_fact_counter_;
  }
  void MarkObservedStarted() const noexcept {
    if (runtime_fact_counter_ != nullptr) runtime_fact_counter_->MarkStarted();
  }
  void RecordObservedRows(uint64_t n) const noexcept {
    if (runtime_fact_counter_ != nullptr) runtime_fact_counter_->AddRows(n);
  }
  void MarkObservedComplete() const noexcept {
    if (runtime_fact_counter_ != nullptr) {
      runtime_fact_counter_->MarkComplete();
    }
  }

 private:
  std::shared_ptr<RuntimeFactCounter> runtime_fact_counter_;
};

// Pipeline-breaking sink: Init -> Consume* -> Combine -> Finalize -> source.
struct OocHashJoinContext;
struct PartitionChainParticipant;

class PipelineSink {
 public:
  PipelineSink() = default;
  PipelineSink(const PipelineSink&) = delete;
  PipelineSink& operator=(const PipelineSink&) = delete;
  PipelineSink(PipelineSink&&) = delete;
  PipelineSink& operator=(PipelineSink&&) = delete;
  virtual ~PipelineSink() = default;

  [[nodiscard]] virtual bool SupportsParallelConsume() const noexcept {
    return false;
  }
  [[nodiscard]] virtual bool SupportsSelectionInput() const noexcept {
    return false;
  }
  [[nodiscard]] virtual bool EarlyStopRequested() const noexcept {
    return false;
  }
  [[nodiscard]] virtual Status Init(PipelineContext* ctx,
                                    size_t worker_count = 1) = 0;
  // `input` is borrowed for the duration of the call; sinks retaining a tile
  // across calls must copy/freeze it (e.g. via CloneTileToPinned).
  [[nodiscard]] virtual Status ConsumeTile(PipelineContext* ctx,
                                           size_t worker_id,
                                           const TileView& input) = 0;
  [[nodiscard]] virtual bool AcceptsMultiplicity() const { return false; }
  // False is legal only before any input contribution has been committed.
  [[nodiscard]] virtual StatusOr<bool> TryConsumeWeightedTile(
      PipelineContext* /*ctx*/, size_t /*worker_id*/, const TileView& /*input*/,
      std::span<const uint32_t> /*weights*/) {
    return false;
  }
  [[nodiscard]] virtual Status Combine(PipelineContext* /*ctx*/) {
    return Status::kSuccess;
  }
  [[nodiscard]] virtual Status OnSpillRequested(PipelineContext* /*ctx*/) {
    return Status::kSuccess;
  }
  [[nodiscard]] virtual Status OnSpillRequested(PipelineContext* ctx,
                                                size_t worker_id) {
    return worker_id == 0 ? OnSpillRequested(ctx) : Status::kSuccess;
  }
  [[nodiscard]] virtual StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) = 0;
  [[nodiscard]] virtual StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactRowCount(PipelineContext* /*ctx*/, uint64_t /*row_count*/) {
    return std::shared_ptr<PipelineSource>{};
  }
  [[nodiscard]] virtual StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactSourceSummary(PipelineContext* /*ctx*/,
                               const PipelineSource& /*source*/,
                               uint64_t* /*observed_rows_out*/ = nullptr) {
    return std::shared_ptr<PipelineSource>{};
  }
  // Preferred residency is a hint for admission. The coordinator can grant
  // less, and consumers still account and spill against the actual grant.
  [[nodiscard]] virtual size_t PreferredGrantBytes(size_t /*workers*/) const {
    return 0;
  }
  [[nodiscard]] virtual size_t MinWorkerBudgetBytes() const noexcept {
    return size_t{64} << 10;
  }
  virtual void ApplyPartitionCountHint(size_t /*parts*/) noexcept {}
  virtual void SetBypassOptionalFilter(bool /*bypass*/) noexcept {}
  [[nodiscard]] virtual std::optional<PartitionChainParticipant>
  DescribePartitionChainParticipant(
      const OocHashJoinContext* absorbed_join_ctx = nullptr) const;
  [[nodiscard]] virtual std::string Describe() const = 0;
  virtual void DumpExplain(std::ostream& out, int indent) const {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
  virtual void Explain(std::ostream& out, int indent) const {
    DumpExplain(out, indent);
  }
};

class DeferredPipelineSource;

// A5 (L2): Multi-consumer fan-out sink that reads each upstream tile once and
// feeds N independent consumer branches (each with its own filter/project
// operator chain, selection mask, early-stop state, sink, and publication) in
// a single L1/L2-resident pass with shared OOC spill propagation.
class FanoutPipelineSink final : public PipelineSink {
 public:
  struct Branch {
    std::string name;
    std::shared_ptr<PipelineOperator> prefix_filter;
    std::optional<std::vector<size_t>> post_filter_projection;
    std::vector<std::shared_ptr<PipelineOperator>> operators;
    std::shared_ptr<PipelineSink> sink;
    std::shared_ptr<DeferredPipelineSource> output_binding;
    std::optional<LambValue> completion;
    std::optional<std::vector<size_t>> input_projection;
  };

  explicit FanoutPipelineSink(std::vector<Branch> branches);
  ~FanoutPipelineSink() override;

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t PreferredGrantBytes(size_t workers) const override;
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override;
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  Status Combine(PipelineContext* ctx) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct BranchRuntime {
    Branch spec;
    std::optional<JitBatchKernel> kernel;
    std::vector<std::shared_ptr<PipelineOperator>> worker_prefix_filters;
    std::vector<std::vector<std::shared_ptr<PipelineOperator>>> worker_ops;
    std::optional<std::vector<size_t>> prefix_reduce_col_map;
    OocGroupAggSink* prefix_reduce_sink{nullptr};
    bool parallel_ops{false};
  };
  struct alignas(64) WorkerScratch {
    TileArena arena{nullptr};
    TileView scratch;
    std::vector<uint8_t> exhausted;
  };

  std::vector<BranchRuntime> branches_;
  std::vector<WorkerScratch> workers_;
  size_t worker_count_{1};
};

// Late-bound source populated when an upstream stage finishes Finalize().
class DeferredPipelineSource final : public PipelineSource {
 public:
  explicit DeferredPipelineSource(std::string label = "SinkOutput")
      : label_(std::move(label)) {}

  void RequireReady(std::optional<LambValue> value) { required_ready_ = value; }
  [[nodiscard]] std::optional<LambValue> RequiredReady() const {
    return required_ready_;
  }
  [[nodiscard]] bool CanPublish(std::optional<LambValue> done) const {
    return (!done ||
            (done->result && required_ready_ && required_ready_->result)) &&
           LambValue::ReadyAfter(done) == required_ready_;
  }
  [[nodiscard]] Status Bind(std::shared_ptr<PipelineSource> bound,
                            std::optional<LambValue> done) {
    if (!CanPublish(done) || (done && (!bound || bound_)))
      return Status::kInvalidArgument;
    bound_ = std::move(bound);
    return Status::kSuccess;
  }
  void DeferUntilOpen() noexcept { on_demand_ = true; }
  void ClearOnDemand() noexcept { on_demand_ = false; }
  [[nodiscard]] bool OnDemand() const noexcept { return on_demand_; }
  void SetUpstreamStageId(size_t stage_id) noexcept {
    upstream_stage_id_ = stage_id;
  }
  [[nodiscard]] std::optional<size_t> UpstreamStageId() const noexcept {
    return upstream_stage_id_;
  }
  [[nodiscard]] const std::shared_ptr<PipelineSource>& Bound() const noexcept {
    return bound_;
  }

  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool CanReset() const noexcept override {
    return bound_ != nullptr && bound_->CanReset();
  }
  Status Reset(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool EmitsUncollatedVarchar(
      slot_t slot) const noexcept override {
    return bound_ != nullptr && bound_->EmitsUncollatedVarchar(slot);
  }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return bound_ != nullptr && bound_->SupportsParallelPull();
  }
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return bound_ != nullptr && bound_->SupportsParallelRoot();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (bound_ != nullptr) {
      bound_->ReleaseParallelWorker(worker_id);
    }
  }
  StatusOr<bool> PullTile(PipelineContext* ctx, std::optional<size_t> worker,
                          TileArena& arena, TileView* out, size_t limit,
                          PipelineWeights* weights) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return bound_ ? bound_->EstimatedRowCount() : std::nullopt;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    return bound_ ? bound_->ObservedStateBytes() : std::nullopt;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    return bound_ ? bound_->MaxParallelWorkers(ctx) : std::nullopt;
  }
  [[nodiscard]] bool HasRuntimeFilterDependency() const noexcept override {
    return bound_ != nullptr && bound_->HasRuntimeFilterDependency();
  }
  [[nodiscard]] std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* ctx) const override {
    return bound_ ? bound_->TryExactUnfilteredRowCount(ctx) : std::nullopt;
  }
  [[nodiscard]] std::optional<ExactColumnAggSummary>
  TryExactUnfilteredColumnSummary(PipelineContext* ctx, slot_t output_col,
                                  CodecAggKind kind) const override {
    return bound_
               ? bound_->TryExactUnfilteredColumnSummary(ctx, output_col, kind)
               : std::nullopt;
  }
  [[nodiscard]] std::string Describe() const override {
    return bound_ ? bound_->Describe() : label_;
  }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;

 private:
  [[nodiscard]] Status RequireBound(const char* action) const;

  std::string label_;
  bool on_demand_{};
  std::optional<size_t> upstream_stage_id_;
  std::optional<LambValue> required_ready_;
  std::shared_ptr<PipelineSource> bound_;
};

// Wraps a genuinely O(1)-streaming leaf ExecutorBase (FullScan, IndexScan,
// IndexOnlyScan, Values, Empty). Does not record `legacy_source_ms`.
class StreamingExecutorSource final : public PipelineSource {
 public:
  using ResetFactory = std::function<Executor(PipelineContext*)>;

  StreamingExecutorSource(
      Executor exec, std::string label, ResetFactory reset_factory = {},
      std::optional<uint64_t> estimated_rows = std::nullopt);
  ~StreamingExecutorSource() override;

  [[nodiscard]] bool CanReset() const noexcept override {
    return static_cast<bool>(reset_factory_);
  }
  Status Reset(PipelineContext* ctx) override;
  void DisableReset() noexcept {
    reset_factory_ = {};
    attached_runtime_filters_.clear();
    attached_composite_filters_.clear();
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;
  [[nodiscard]] bool HasRuntimeFilterDependency() const noexcept override {
    return !attached_runtime_filters_.empty() ||
           !attached_composite_filters_.empty();
  }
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
  std::mutex runtime_filter_mu_;
  std::vector<AttachedRuntimeFilter> attached_runtime_filters_;
  std::vector<AttachedCompositeRuntimeFilter> attached_composite_filters_;
  std::unique_ptr<ExecutorChunkScratch> scratch_;
};

// Explicit fallback adapter wrapping an unmigrated `Executor` tree into a
// `PipelineSource`. Wall-clock time spent pulling batches is tracked in
// `legacy_source_ms` so P3 parity/graduation gates can enforce 0 ms on migrated
// plans.
class LegacySource final : public PipelineSource {
 public:
  LegacySource(Executor exec, std::string label = "LegacySource");
  ~LegacySource() override;

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;
  [[nodiscard]] const Executor& Underlying() const noexcept { return exec_; }

 private:
  Executor exec_;
  std::string label_;
  std::unique_ptr<ExecutorChunkScratch> scratch_;
};

// All operator chains, including those nested in a probe, use this ownership
// boundary. Only a consumer that needs dense rows asks for materialization.
[[nodiscard]] Status ApplyOperatorChainTile(
    PipelineContext* ctx,
    std::span<const std::shared_ptr<PipelineOperator>> ops, TileArena& arena,
    TileView* tile, TileView* scratch, bool* exhausted,
    bool materialize_selection = true,
    std::optional<JitBatchKernel>* cached_kernel = nullptr);

// Cost-weighted minimum rows per worker for automatic DOP sizing (16K for heavy
// blocking/probe/multi-op stages, 32K for lighter stages and streaming
// outputs).
[[nodiscard]] size_t AutoStageRowsPerWorker(
    const PipelineSource* source,
    std::span<const std::shared_ptr<PipelineOperator>> operators,
    const PipelineSink* sink) noexcept;

// Borrowed state operands. Weights are relative to this window, whereas
// the selection and group map are indexed by absolute logical row. Windows
// end at every spill/reset boundary. No per-query storage or hash table.
struct PipelineStateBatch {
  static constexpr size_t kCapacity = kDefaultVectorSize;
  static constexpr size_t kSamplePairs = 8;
  const uint32_t* groups;
  size_t begin, end;
  uint32_t weights[kCapacity];

  // Cheaply probes up to kSamplePairs adjacent pairs with an odd stride (to
  // avoid aliasing power-of-two run lengths). Returns true when at least half
  // of the sampled pairs match (average run length >= 2), so non-repeated
  // batches skip the full adjacent-equality scan and run in a single call.
  template <class Equal>
  [[nodiscard]] static bool HasRepeatedSample(const uint32_t* groups,
                                              size_t begin, size_t end,
                                              Equal equal) {
    if (end <= begin + 1) return false;
    const size_t pairs = end - begin - 1;
    const size_t probes = std::min(pairs, kSamplePairs);
    size_t step = pairs / probes;
    if (step > 1 && (step & 1U) == 0) --step;
    const size_t needed = (probes + 1) / 2;
    size_t hits = 0;
    for (size_t p = 0; p < probes; ++p) {
      const size_t i = begin + p * step;
      if (groups[i] == groups[i + 1] && equal(i, i + 1)) {
        if (++hits >= needed) return true;
      } else if (hits + (probes - 1 - p) < needed) {
        return false;
      }
    }
    return hits >= needed;
  }

  template <class Equal>
  size_t BindMultiplicity(Equal equal) {
    size_t saved = 0;
    for (size_t i = begin; i < end;) {
      size_t next = i + 1;
      while (next < end && groups[next] == groups[i] && equal(i, next)) ++next;
      weights[i - begin] = static_cast<uint32_t>(next - i);
      saved += next - i - 1;
      i = next;
    }
    return saved;
  }
};

struct PipelineStage {
  size_t id{0};
  std::string name;
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  std::shared_ptr<PipelineSink> sink;
  std::shared_ptr<DeferredPipelineSource> output_binding;
  // Optimizer estimate used by L1a wave-boundary observation (not a hard dop
  // cap, since underestimated plans would serialize parallel scans/builds).
  std::optional<uint64_t> estimated_input_rows{std::nullopt};
  // Number of preceding stages that must have published before this task
  // can start. Unspecified dependencies make a serial boundary.
  std::optional<size_t> ready_after{};
  std::optional<LambValue> completion{};
  // Direct filter dependencies. ready_after remains a conservative prefix
  // fence for callers that cannot identify the individual publications.
  struct Publication {
    size_t writer;
    LambValue ready;
  };
  std::vector<Publication> publications{};
  // When this stage carries an OocTransferFilterBuildSink and all of its
  // targets are listed in `transfer_filter_targets` (non-state-plan graph),
  // cross-stage wiring (L2 fanout, L12 co-partitioning, R8d shared scan)
  // excludes only those participating sources/stages. False fails closed to
  // skipping all three passes query-wide (e.g. hand-built opaque graphs).
  bool has_explicit_transfer_targets{false};
  std::vector<std::weak_ptr<const PipelineSource>> transfer_filter_targets{};
};

// Per-execution storage. Dependencies, scheduling metadata and compiled
// control always belong to the immutable stage at the same ordinal.
struct PipelineStageState {
  const PipelineStage* layout{};
  bool inherited{};
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  std::shared_ptr<PipelineSink> sink;
  std::shared_ptr<DeferredPipelineSource> output_binding;
  size_t ordinal{0};
  bool completed{false};
};

struct LoweredStream {
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  Schema schema;

  // Each output slot can originate from several scans through UNION ALL.
  // Leaf slots follow the physical scan layout, independent of aliases.
  struct LeafRef {
    std::shared_ptr<PipelineSource> source;
    slot_t column;
    ValueType type;
  };
  using ScanOrigin = std::vector<std::vector<LeafRef>>;
  std::optional<ScanOrigin> scan_origin;
  // False when `scan_origin` omits any input branch (e.g. partial UNION ALL).
  // Predicate lifting (Parachute) must require completeness; downward RF
  // pushdown may still target the recorded branches.
  bool scan_origin_complete{true};
};

// R8d: Bounded-queue shared snapshot scan hub with QueryMemoryGrant accounting,
// early reader detach, and solo-scan fallback for slow/evicted readers.
class SharedSnapshotScanHub final
    : public std::enable_shared_from_this<SharedSnapshotScanHub> {
 public:
  using SoloFactory = std::function<std::shared_ptr<PipelineSource>()>;

  SharedSnapshotScanHub(std::shared_ptr<PipelineSource> upstream,
                        size_t reader_count, size_t max_queue_bytes,
                        QueryMemoryGrant* grant, SoloFactory solo_factory = {});
  SharedSnapshotScanHub(const SharedSnapshotScanHub&) = delete;
  SharedSnapshotScanHub& operator=(const SharedSnapshotScanHub&) = delete;
  SharedSnapshotScanHub(SharedSnapshotScanHub&&) = delete;
  SharedSnapshotScanHub& operator=(SharedSnapshotScanHub&&) = delete;
  ~SharedSnapshotScanHub();

  [[nodiscard]] std::shared_ptr<PipelineSource> CreateReader(size_t reader_id);
  [[nodiscard]] bool CanReset() const noexcept;
  void DumpUpstreamExplain(std::ostream& out, int indent) const;
  [[nodiscard]] size_t QueuedBytes() const noexcept;
  [[nodiscard]] size_t SoloFallbackCount() const noexcept;
  [[nodiscard]] size_t UpstreamPullCount() const noexcept;

 private:
  class ReaderSource;
  struct QueuedChunk {
    uint64_t seq{0};
    TileView tile;
    size_t bytes{0};
  };
  struct ReaderState {
    uint64_t next_seq{0};
    bool opened{false};
    bool detached{false};
    bool solo_pending{false};
    bool solo_active{false};
    bool solo_uses_upstream{false};
    std::shared_ptr<PipelineSource> solo_src;
  };

  void TrimQueueLocked() noexcept;
  [[nodiscard]] size_t ActiveSharedCountLocked() const noexcept;
  [[nodiscard]] size_t OtherSharedCountLocked(size_t self_id) const noexcept;
  [[nodiscard]] bool EvictLaggingReaderLocked(size_t self_id,
                                              uint64_t min_seq_needed) noexcept;
  [[nodiscard]] Status ActivateSoloLocked(size_t reader_id,
                                          PipelineContext* ctx,
                                          std::unique_lock<std::mutex>& lock);
  Status OpenReader(size_t reader_id, PipelineContext* ctx);
  StatusOr<bool> NextChunk(size_t reader_id, PipelineContext* ctx,
                           TileView* out);
  void DetachReader(size_t reader_id) noexcept;

  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::shared_ptr<PipelineSource> upstream_;
  SoloFactory solo_factory_;
  size_t max_queue_bytes_{0};
  QueryMemoryGrant::LocalBatchCache grant_cache_;
  std::deque<QueuedChunk> queue_;
  size_t queue_bytes_{0};
  uint64_t base_seq_{0};
  uint64_t next_seq_{0};
  bool upstream_opened_{false};
  bool upstream_in_use_{false};
  bool upstream_solo_busy_{false};
  bool upstream_eof_{false};
  bool pulling_{false};
  Status upstream_status_{Status::kSuccess};
  size_t upstream_pulls_{0};
  size_t solo_fallbacks_{0};
  std::vector<ReaderState> readers_;
};

// Canonical hash-key specification for L12 PartitionWiseStageChain.
struct PartitionKeyColumn {
  slot_t slot{};
  ValueType type{ValueType::kNull};
  bool is_unsigned{};
  Collation collation{Collation::kNone};
  bool operator==(const PartitionKeyColumn&) const = default;
};

// Describes a contiguous sequence of same-HashSpec blocking stages
// [stage_begin, stage_end) executed partition-by-partition so each partition
// stays L2/LLC-resident and releases its state via R10 before advancing to
// the next partition.
struct PipelinePartitionChain {
  size_t stage_begin{0};
  size_t stage_end{0};  // exclusive; stage_end - stage_begin >= 2
  Schema input_schema;
  std::vector<PartitionKeyColumn> key_spec;
  bool requires_global_order{false};
  bool inputs_sealed{true};
  size_t partition_budget_bytes{0};
  uint32_t max_depth{8};
  bool force_spill{false};
  // When true, execute partition-wise only under memory pressure (estimated
  // working set exceeds the operator budget, or spill is already requested),
  // avoiding extra partitioning/materialization on small or parallel in-memory
  // queries.
  bool only_when_constrained{false};
  size_t estimated_working_set_bytes{0};

  using SinkFactory = std::function<StatusOr<std::shared_ptr<PipelineSink>>(
      PipelineContext* ctx, size_t partition_id, bool skew_fallback)>;
  std::vector<SinkFactory> stage_sinks;

  struct Telemetry {
    std::atomic<uint64_t> partitions_executed{0};
    std::atomic<uint64_t> partitions_released{0};
    std::atomic<uint64_t> skew_splits{0};
    std::atomic<uint64_t> skew_fallbacks{0};
    std::atomic<uint64_t> peak_live_partitions{0};
    std::atomic<uint64_t> peak_partition_bytes{0};
    std::atomic<uint64_t> max_depth_observed{0};
  };
  std::shared_ptr<Telemetry> telemetry;
};

// Describes a blocking sink eligible for L12 partition-wise chaining
// (e.g. HashJoin -> GroupAgg/Distinct or GroupAgg -> Distinct).
struct PartitionChainParticipant {
  Schema input_schema;
  std::vector<PartitionKeyColumn> in_keys;
  std::vector<PartitionKeyColumn> out_keys;
  size_t estimated_working_set_bytes{0};
  PipelinePartitionChain::SinkFactory factory;
};

struct PipelineGraph {
  [[nodiscard]] Status Verify() const;
  [[nodiscard]] size_t WaveEnd(size_t begin) const;
  void RequirePublication(size_t writer, const PipelineSource* reader);

  // A synchronous command has one transaction-bound effect, no morsels.
  using CommandHandler = std::function<StatusOr<Executor>(StatementType)>;
  [[nodiscard]] static StatusOr<Executor> ExecuteCommand(
      const HighCommand& command, TransactionContext& ctx,
      const CommandHandler& handler,
      PipelineContext::SubqueryExecuteFn* inputs = nullptr);

  // Stages sorted in topological execution order; the final stage feeds root
  // `PipelineExecutor::NextBatch()` (either directly from its streaming
  // source+operators or via its `sink->Finalize()` source).
  std::vector<PipelineStage> stages;
  Schema output_schema;
  // Optional lazy plan dump text rendered in Explain().
  std::string plan_explain_text;
  std::string column_flow;
  std::function<std::string()> plan_explain_producer;
  size_t estimated_grant_bytes{0};
  size_t min_grant_bytes{0};
  size_t requested_dop{1};
  // Absent for explicit limits, including an explicit single worker.
  std::optional<size_t> auto_dop_minimum{};
  void SetAutoDop(const HighMemory& memory);
  bool capture_explain{true};
  bool collect_runtime_facts{false};
  std::shared_ptr<RuntimeFactRegistry> runtime_facts;
  PipelineContext::SubqueryExecuteFn subquery_executor{};
  // Only repeatable bodies have a state plan. Their stages are immutable
  // templates and never own an open cursor or a caller's data.
  std::shared_ptr<PipelineStatePlan> state_plan;
  std::vector<std::shared_ptr<const PipelineLoop>> loops;
  void CompileRegionControl();
  std::vector<JitBatchKernel> batches;
  Status Activate(TransactionContext&,
                  const std::shared_ptr<const PipelineFrame>&,
                  std::vector<PipelineStageState>&, SharedCteStates&) const;
  // Optional L12 partition-wise chains over consecutive same-HashSpec stages.
  std::vector<std::shared_ptr<const PipelinePartitionChain>> partition_chains;
  // Moved to the statement context when execution begins.
  SharedCteStates shared_cte_states;
};

// A statement is only an identity token for expression evaluation. Execution
// consumes physical operands and a compiled target, never a HighProgram.
struct PipelineCall {
  enum class Kind { kCall, kAnchor, kStep };
  enum class ResultShape : uint8_t { kAll = 0, kExists = 1, kSingle = 2 };
  struct Capture {
    size_t logical;
    ColumnName name;
  };
  Kind kind{Kind::kCall};
  ResultShape result_shape{ResultShape::kAll};
  size_t caller{}, root{}, capture_base{}, outer_width{};
  bool named_outer{}, cacheable{};
  std::vector<Capture> captures;
  Status error{Status::kSuccess};
  [[nodiscard]] std::optional<size_t> PhysicalSlot(size_t i,
                                                   const Schema& schema) const;
};

// Each entry names a call site. Entries can share a compiled target.
// Anchor and step entries belong to a loop identified by binding->caller.
struct PipelineCalls {
  struct Entry {
    std::shared_ptr<const PipelineCall> binding;
    std::shared_ptr<const PipelineGraph> target;
    [[nodiscard]] StatusOr<relational_detail::Relation> Invoke(
        TransactionContext& txn,
        const std::shared_ptr<const PipelineFrame>& parent,
        const relational_detail::Scope* outer = nullptr,
        std::shared_ptr<const relational_detail::Relation> delta = {}) const;
  };
  std::vector<Entry> entries;
  void Add(std::shared_ptr<const SelectStatement> site, Entry entry);
  void Explain(std::ostream& out) const;
  const Entry* Find(const SelectStatement& stmt) const;

 private:
  std::vector<std::shared_ptr<const SelectStatement>> sites_;
  std::unordered_map<const SelectStatement*, size_t> index_;
};

// Preferred grant clamped to [256 KiB, max(256 KiB, per-query ceiling)].
inline size_t PipelineGrantRequestBytes(size_t estimated_bytes) noexcept {
  const size_t floor = size_t{256} << 10;
  size_t ceiling = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  if (ceiling == 0) {  // 0 is the env knob's "unlimited" sentinel.
    ceiling = std::numeric_limits<size_t>::max();
  }
  return std::clamp<size_t>(estimated_bytes, floor, std::max(floor, ceiling));
}

// Tier 0 pull-driven S2 scheduler. `PipelineExecutor` (in
// `tile_view_adapter.hpp`) wraps it as an `ExecutorBase` at the DataChunk
// boundary for `SqlEngine` and `PostgresServer`.
class PipelineRunner final {
 public:
  PipelineRunner(
      TransactionContext* txn, PipelineGraph graph,
      std::optional<QueryMemoryGrant> pre_acquired_grant = std::nullopt);
  PipelineRunner(TransactionContext* txn,
                 std::shared_ptr<const PipelineGraph> body,
                 std::shared_ptr<const PipelineFrame> frame);
  ~PipelineRunner();
  static void SetThreadRuntimeProfiling(bool enabled) noexcept;
  static bool ThreadRuntimeProfiling() noexcept;

  PipelineRunner(const PipelineRunner&) = delete;
  PipelineRunner& operator=(const PipelineRunner&) = delete;
  PipelineRunner(PipelineRunner&&) = delete;
  PipelineRunner& operator=(PipelineRunner&&) = delete;

  // Returned tile is valid until the next `NextTile` call or destruction of
  // this runner (on the final exhausting batch, its backing slab is frozen into
  // a `BufferPin` before the query grant is released).
  size_t NextTile(TileView* destination, size_t max_rows = kDefaultVectorSize);
  void Dump(std::ostream& output, int indent) const;
  void Explain(std::ostream& output, int indent) const;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type);
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive);

  [[nodiscard]] const Status& GetStatus() const noexcept { return status_; }
  [[nodiscard]] std::string ExplainPipeline() const;
  [[nodiscard]] std::string ExplainIr() const;
  [[nodiscard]] PipelineExecutionMetrics Metrics() const;
  [[nodiscard]] std::vector<RuntimeFacts> CollectRuntimeFacts() const;
  [[nodiscard]] bool RootExternallyRuntimeFilterPruned() const noexcept {
    return root_externally_rf_pruned_;
  }
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return graph_.output_schema;
  }

 private:
  friend class DeferredPipelineSource;
  friend class PipelineExecutor;
  void FailWith(Status st) noexcept {
    if (status_.ok()) status_ = std::move(st);
  }
  [[nodiscard]] Status Initialize();
  void WireMultiConsumerFanout(
      std::span<const uint8_t> chain_active,
      const std::unordered_set<const PipelineSource*>& rf_targets,
      const std::unordered_set<size_t>& excluded_stages);
  [[nodiscard]] Status AutoWirePartitionChains(
      std::span<const uint8_t> chain_active,
      std::shared_ptr<PipelineSource>* root_chain_source,
      const std::unordered_set<size_t>& excluded_stages);
  [[nodiscard]] Status ExecuteBlockingStages(
      std::span<PipelineStageState> group);
  [[nodiscard]] Status EvaluateL1aWaveBoundary(
      size_t wave_end, std::span<const uint8_t> chain_active);
  [[nodiscard]] PipelineExecutionMetrics SnapshotMetrics() const;
  void ExplainL1aRecords(std::ostream& out,
                         const PipelineExecutionMetrics& metrics) const;
  std::optional<JitBatchKernel> local_root_code_;
  const JitBatchKernel* root_code_{};
  uint64_t root_jit_batches_before_{0};
  uint64_t root_nested_jit_batches_{0};
  bool root_jit_stage_counted_{false};
  friend struct PipelineContext::SubqueryExecuteFn;
  [[nodiscard]] Status StageBatches(
      const PipelineContext::SubqueryExecuteFn::BatchMap&);
  size_t PullTile(TileView* destination, size_t max_rows, bool release_grant);
  void ReleaseGrantIfExhausted() noexcept;
  void ReleaseExecutionState(bool release_grant = true,
                             bool release_root_arena = true) noexcept;
  void EnsureStageDescriptions() const;
  void RenderStageTree(size_t stage_idx, std::ostream& out, int indent,
                       bool is_dump) const;
  [[nodiscard]] const std::string& PlanExplainText() const;

  TransactionContext* txn_{nullptr};
  std::unique_ptr<PipelineGraph> owned_graph_;
  std::shared_ptr<const PipelineGraph> target_;
  Status verification_{Status::kSuccess};
  Status status_{Status::kSuccess};
  const PipelineGraph& graph_;
  std::shared_ptr<const PipelineFrame> frame_;
  std::vector<PipelineStageState> stages_;
  // Execution-local, indexed by ordinal even for graphs without diagnostic IDs.
  struct StageMetrics {
    OocQueryMetrics movement;
    std::atomic<int64_t> elapsed_ns{-1};
    std::atomic<int64_t> finish_ns{};
  };
  std::unique_ptr<StageMetrics[]> stage_metrics_;
  void ExplainStageMovement(std::ostream& out) const;
  void EnterStage(std::optional<OocQueryScope>& scope, size_t ordinal) const;
  SharedCteStates shared_cte_states_;
  mutable std::once_flag plan_explain_once_;
  mutable std::string lazy_plan_explain_text_;
  std::optional<QueryMemoryGrant> pre_acquired_grant_;
  std::unique_ptr<PipelineContext> ctx_;
  std::unique_ptr<EvaluationContext> root_eval_ctx_;

  std::shared_ptr<PipelineSource> root_source_;
  std::vector<std::shared_ptr<PipelineOperator>> root_ops_;
  std::shared_ptr<PipelineOperator> fused_root_filter_;
  size_t root_parallel_dop_{1};
  std::vector<std::vector<std::shared_ptr<PipelineOperator>>> root_worker_ops_;
  enum class PullState : uint8_t { kReading, kStopped, kEof };
  std::vector<PullState> root_workers_;
  std::vector<std::unique_ptr<SpillableStore>> root_outputs_;
  size_t root_prefetch_idx_{0};
  bool initialized_{false};
  bool root_exhausted_{false};
  bool grant_released_{false};
  TileArena root_arena_{nullptr};
  TileView root_batch_scratch_;
  TileView scratch_tile_;
  mutable std::mutex stage_meta_mu_;
  mutable std::vector<std::string> stage_descriptions_;
  std::vector<std::string> stage_source_dumps_;
  mutable std::string pipeline_summary_cache_;
  mutable bool stage_descriptions_built_{false};
  mutable PipelineExecutionMetrics completed_metrics_;
  std::shared_ptr<RuntimeFactRegistry> runtime_facts_;
  bool root_externally_rf_pruned_{false};
  std::shared_ptr<const ExecutionPlanVersion> active_plan_version_;
  std::vector<L1aReoptRecord> l1a_records_;
  size_t l1a_reopt_attempts_{0};
  uint64_t l1a_reopt_total_ns_{0};
  uint64_t last_l1a_signature_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_IR_HPP
