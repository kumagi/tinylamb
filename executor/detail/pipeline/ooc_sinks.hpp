/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/join_kind.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/set_operation.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/partition_memory.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/r4b_gate.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "expression/selection_vector.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Index;
class SelectStatement;
class Table;
struct RecursiveDepthSpec;

[[nodiscard]] StatusOr<Value> EvalRowExpression(const Expression& expr,
                                                const Schema& schema,
                                                const Row& row);

class OocSortSink final : public PipelineSink {
 public:
  struct KeySpec {
    Expression expression;
    bool ascending{true};
    std::optional<bool> nulls_first{std::nullopt};
    Collation collation{Collation::kNone};
    std::optional<size_t> column_slot{std::nullopt};
  };
  OocSortSink(std::vector<KeySpec> keys, Schema input_schema,
              std::optional<size_t> limit = std::nullopt, size_t offset = 0,
              std::string label = "Sort", bool with_ties = false);
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{256} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override;
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool Spilled() const noexcept {
    if (spilled_) {
      return true;
    }
    return std::ranges::any_of(workers_, [](const WorkerState& w) {
      return w.sorter != nullptr && w.sorter->Spilled();
    });
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  [[nodiscard]] size_t PreferredColumnarGrantBytes() const;
  [[nodiscard]] size_t PreferredGrantBytes(size_t) const override {
    return PreferredColumnarGrantBytes();
  }
  void SetOutputProjection(std::vector<slot_t> output_slots,
                           Schema output_schema);
  void SetSharedTopKFence(std::shared_ptr<SharedTopKFence> fence) {
    shared_fence_ = std::move(fence);
  }
  [[nodiscard]] bool HasOutputProjection() const noexcept {
    return output_projection_.has_value();
  }
  [[nodiscard]] const std::optional<std::vector<slot_t>>& OutputProjection()
      const noexcept {
    return output_projection_;
  }
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return output_schema_.has_value() ? *output_schema_ : input_schema_;
  }
  // L16: accept an already-ordered Top-N source produced directly inside
  // an upstream OocGroupAggSink::Finalize.
  void AcceptDirectFinalizedTopN(std::shared_ptr<PipelineSource> source,
                                 size_t input_rows, size_t output_rows,
                                 uint64_t fused_groups);
  [[nodiscard]] const std::vector<KeySpec>& Keys() const noexcept {
    return keys_;
  }
  [[nodiscard]] std::optional<size_t> Limit() const noexcept { return limit_; }
  [[nodiscard]] size_t Offset() const noexcept { return offset_; }
  [[nodiscard]] bool WithTies() const noexcept { return with_ties_; }
  [[nodiscard]] uint64_t L16DirectGroups() const noexcept {
    return l16_direct_groups_;
  }

 private:
  struct alignas(64) WorkerState {
    std::unique_ptr<ExternalSorter> sorter;
    std::vector<OocSortKey> sorter_keys;
    std::vector<uint32_t> surviving_rows;
    std::optional<ooc::TupleDataCollection> tuples;
    std::optional<QueryMemoryGrant::LocalBatchCache> tuple_cache;
    size_t tuple_bytes{0};
    size_t payload_cols{0};
    size_t input_rows{0};
  };
  [[nodiscard]] Status EnsureWorkerSorter(PipelineContext* ctx,
                                          size_t worker_id,
                                          size_t payload_cols);
  [[nodiscard]] Status DrainWorkerTuplesToSorter(PipelineContext* ctx,
                                                 size_t worker_id);
  [[nodiscard]] Status DrainAllTuplesToSorters(PipelineContext* ctx);
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>> TryFinalizeTupleSort(
      PipelineContext* ctx, bool* handled);
  std::vector<KeySpec> keys_;
  Schema input_schema_;
  std::optional<size_t> limit_;
  size_t offset_{0};
  std::string label_;
  bool with_ties_{false};
  std::optional<std::vector<slot_t>> output_projection_;
  std::optional<Schema> output_schema_;
  std::vector<std::optional<slot_t>> direct_slots_;
  std::vector<size_t> computed_key_indices_;
  size_t payload_cols_{0};
  size_t input_rows_{0};
  size_t output_rows_{0};
  size_t worker_count_{1};
  std::shared_ptr<std::atomic<size_t>> shared_tuple_bytes_;
  bool spilled_{false};
  bool combined_{false};
  bool finalized_{false};
  std::vector<WorkerState> workers_;
  std::atomic<int64_t> next_seq_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  bool tuple_sort_enabled_{false};
  std::atomic<bool> tuple_sort_aborted_{false};
  bool tuple_any_varchar_key_{false};
  ooc::TupleRowLayout tuple_layout_;
  std::vector<ooc::RadixSortKeySpec> tuple_key_specs_;
  std::vector<JitSortKeySpec> tuple_jit_keys_;
  SortKeyLayout tuple_sort_layout_{};
  std::shared_ptr<SharedTopKFence> shared_fence_;
  size_t sort_jit_threshold_{SIZE_MAX};
  size_t sort_jit_early_threshold_{SIZE_MAX};
  std::atomic<size_t> sort_jit_rows_{0};
  std::once_flag sort_jit_spec_once_;
  std::array<JitSortKeySpec, kMaxSortStageKeys> sort_jit_keys_{};
  std::atomic<size_t> sort_jit_key_count_{0};
  R4bSlot<JitInt64Kernels> sort_jit_slot_;
  std::atomic<uint64_t> batch_fence_skipped_rows_{0};
  std::shared_ptr<PipelineSource> direct_finalized_source_;
  size_t direct_input_rows_{0};
  size_t direct_output_rows_{0};
  uint64_t l16_direct_groups_{0};
};

class OocGroupAggSink;

class OocDistinctSink final : public PipelineSink {
 public:
  OocDistinctSink(Schema input_schema, std::vector<slot_t> key_cols = {},
                  std::string label = "Distinct",
                  std::vector<Expression> distinct_on_exprs = {},
                  bool preserve_input_order = false);
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  OocDistinctSink(const OocDistinctSink&) = delete;
  OocDistinctSink& operator=(const OocDistinctSink&) = delete;
  OocDistinctSink(OocDistinctSink&&) = delete;
  OocDistinctSink& operator=(OocDistinctSink&&) = delete;
  ~OocDistinctSink() override;
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return distinct_on_exprs_.empty() && !preserve_input_order_;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{256} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  [[nodiscard]] bool UsingGroupAgg() const noexcept {
    return group_agg_ != nullptr &&
           !group_agg_demoted_.load(std::memory_order_acquire);
  }
  void SetEarlyStopLimit(size_t limit);
  [[nodiscard]] bool EarlyStopRequested() const noexcept override {
    return early_stop_reached_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t PreferredGrantBytes(size_t workers) const override;
  void SetDirectTopNConsumer(
      std::shared_ptr<OocSortSink> consumer,
      std::vector<HighTopKHint::Key> hint_keys, size_t keep_count,
      std::shared_ptr<DeferredPipelineSource> output_binding = nullptr);
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  [[nodiscard]] std::optional<PartitionChainParticipant>
  DescribePartitionChainParticipant(
      const OocHashJoinContext* absorbed_join_ctx = nullptr) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  struct DistinctFlatIndex {
    static constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();
    std::vector<uint32_t> slots;
    std::vector<uint64_t> row_hashes;
    std::vector<Row> computed_keys;
    void Reset() noexcept {
      std::vector<uint32_t>().swap(slots);
      std::vector<uint64_t>().swap(row_hashes);
      std::vector<Row>().swap(computed_keys);
    }
  };

 private:
  struct alignas(64) WorkerState {
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
    DistinctFlatIndex index;
    std::vector<Row> unique_rows;
    FlatHashMap<int64_t, uint8_t> int_seen;
    size_t int_seen_bytes{0};
    ValueType int_seen_type{ValueType::kNull};
    bool int_null_seen{false};
    bool int_seen_disabled{false};
    size_t mem_bytes{0};
    size_t last_reported_peak_bytes{0};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    size_t op_refill_bytes{0};
    size_t op_credit_bytes{0};
    bool initialized{false};
    bool spilled{false};
    uint64_t next_seq{0};
    std::unique_ptr<RecursivePartitioner> partitioner;
    std::optional<PartitionLeafSet> combined_leaves;
    Status partition_key_status{Status::kSuccess};
  };
  [[nodiscard]] bool TileMatchesDelegatedSchema(
      const TileView& input) const noexcept;
  void InitNativeWorkers(PipelineContext* ctx);
  void EnsureNativeInitialized(PipelineContext* ctx);
  [[nodiscard]] Status DrainDemotedGroupAgg(PipelineContext* ctx);
  static void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
  [[nodiscard]] Status TransitionWorkerToSpill(PipelineContext* ctx,
                                               WorkerState* w);
  [[nodiscard]] StatusOr<Row> ExtractKey(const Row& row) const;
  Status SpillRow(RecursivePartitioner& partitioner, Row row, uint64_t seq);
  Schema input_schema_;
  std::vector<slot_t> key_cols_;
  std::string label_;
  std::vector<Expression> distinct_on_exprs_;
  bool preserve_input_order_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::atomic<size_t> budget_bytes_{0};
  size_t worker_count_{1};
  std::atomic<size_t> shared_mem_bytes_{0};
  bool combined_{false};
  std::vector<WorkerState> workers_;
  // R17: full-row unordered DISTINCT delegates to zero-aggregate
  // OocGroupAggSink (columnar/JIT hashing + OOC spill).
  std::unique_ptr<OocGroupAggSink> group_agg_;
  bool group_agg_finalized_{false};
  std::atomic<bool> group_agg_demoted_{false};
  std::atomic<bool> group_agg_has_rows_{false};
  std::optional<size_t> early_stop_limit_;
  std::atomic<bool> early_stop_reached_{false};
  std::atomic<bool> native_initialized_{false};
  std::mutex native_init_mu_;
};

class PipelineGroupTable {
 public:
  PipelineGroupTable(const Schema* input_schema,
                     const std::vector<const AggregateExpression*>* aggregates)
      : input_schema_(input_schema), aggregates_(aggregates) {}
  PipelineGroupTable(const PipelineGroupTable&) = delete;
  PipelineGroupTable& operator=(const PipelineGroupTable&) = delete;
  PipelineGroupTable(PipelineGroupTable&&) = delete;
  PipelineGroupTable& operator=(PipelineGroupTable&&) = delete;
  ~PipelineGroupTable() = default;
  // Compact buckets reserve UINT32_MAX for empty. Ordinary buckets store
  // gid + 1 with zero for empty. Both admit exactly UINT32_MAX groups.
  [[nodiscard]] static constexpr bool FitsGroupIds(uint64_t groups,
                                                   uint64_t additional) {
    constexpr uint64_t limit = std::numeric_limits<uint32_t>::max();
    return groups <= limit && additional <= limit - groups;
  }
  [[nodiscard]] StatusOr<size_t> FindOrCreate(
      const std::vector<Value>& canonical_key);
  [[nodiscard]] StatusOr<size_t> FindOrCreateWithDisplay(
      const std::vector<Value>& canonical_key,
      const std::vector<Value>* display_key);
  [[nodiscard]] StatusOr<size_t> FindOrCreate(Row key);
  [[nodiscard]] Status Accumulate(size_t group, const Row& row);
  [[nodiscard]] Status AccumulateExcludingMask(
      size_t group, const Row& row, const std::vector<uint8_t>& skip_mask);
  [[nodiscard]] StatusOr<Row> Finish(size_t group);
  [[nodiscard]] size_t size() const { return keys_.size(); }
  [[nodiscard]] bool empty() const { return keys_.empty(); }
  [[nodiscard]] const Row& Key(size_t group) const { return keys_.at(group); }
  [[nodiscard]] bool HasDisplayKey(size_t group) const noexcept {
    return !display_keys_.empty() &&
           display_keys_.find(static_cast<uint32_t>(group)) !=
               display_keys_.end();
  }
  [[nodiscard]] const Row& DisplayKey(size_t group) const {
    if (!display_keys_.empty()) {
      const auto it = display_keys_.find(static_cast<uint32_t>(group));
      if (it != display_keys_.end()) {
        return it->second;
      }
    }
    return keys_.at(group);
  }
  [[nodiscard]] size_t AggregateCount() const {
    return keys_.empty() ? aggregates_->size() : aggregate_count_;
  }
  [[nodiscard]] StatusOr<relational_detail::AggregateAccumulator*> StateFor(
      size_t group, size_t index);
  [[nodiscard]] StatusOr<const relational_detail::AggregateAccumulator*>
  StateFor(size_t group, size_t index) const;
  void Clear();

 private:
  [[nodiscard]] Status CheckAggregateList();
  void AppendGroupStates();
  [[nodiscard]] StatusOr<size_t> StateIndex(size_t group, size_t index) const;
  template <typename... Args>
  void EmplaceState(Args&&... args) {
    if (states_.empty() || states_.back()->size() == kStateBlockElements) {
      auto block = std::make_unique<
          std::vector<relational_detail::AggregateAccumulator>>();
      block->reserve(kStateBlockElements);
      states_.push_back(std::move(block));
    }
    states_.back()->emplace_back(std::forward<Args>(args)...);
  }
  struct KeySlot {
    uint32_t group_plus_1{0};
    uint32_t hash32{0};
  };
  void RehashTable(size_t min_capacity);
  const Schema* input_schema_;
  const std::vector<const AggregateExpression*>* aggregates_;
  size_t aggregate_count_{0};
  std::vector<KeySlot> table_;
  std::deque<Row> keys_;
  FlatHashMap<uint32_t, Row> display_keys_;
  static constexpr size_t kStateBlockElements = 512;
  std::vector<
      std::unique_ptr<std::vector<relational_detail::AggregateAccumulator>>>
      states_;
};

// Borrows either a physical column or one logical SSA output for the duration
// of Consume. SSA floating lanes are integer words. NUMERIC columns own
// Values, while SSA words point into the current ChildBatch arena.
struct AggregateInputView {
  ValueType col_type{ValueType::kNull};
  size_t size{};
  std::span<const uint64_t> nulls;
  const int64_t* i64{};
  const void* f64{};
  const Value* numeric{};
  const int64_t* numeric_words{};
  const StringSlice* slices{};
  bool is_unsigned{};
  bool heterogeneous{};
  // Packed kNumeric storage: kDec64 reuses `i64`; kDec128 borrows `dec128`.
  const Decimal128Bits* dec128{};
  DecimalLayout decimal_layout{DecimalLayout::kNone};
  uint8_t decimal_scale{kUnspecifiedDecimalScale};

  static AggregateInputView Borrow(const ColumnVector& column);
  bool IsNull(size_t i) const noexcept {
    return i / 64 < nulls.size() && ((nulls[i / 64] >> (i % 64)) & 1);
  }
  double DoubleAt(size_t i) const noexcept {
    double value;
    std::memcpy(&value, static_cast<const std::byte*>(f64) + i * sizeof(value),
                sizeof(value));
    return value;
  }
};

struct OocHashJoinContext;

class OocAdaptiveHashProbeSource;

class OocGroupAggSink final : public PipelineSink {
 public:
  OocGroupAggSink(Schema input_schema, std::vector<Expression> group_keys,
                  std::vector<const AggregateExpression*> aggregates,
                  Schema output_schema, std::string label = "GroupAgg");
  OocGroupAggSink(Schema input_schema, std::vector<Expression> group_keys,
                  std::vector<Expression> agg_expressions, Schema output_schema,
                  std::string label = "GroupAgg");
  OocGroupAggSink(const OocGroupAggSink&) = delete;
  OocGroupAggSink& operator=(const OocGroupAggSink&) = delete;
  OocGroupAggSink(OocGroupAggSink&&) = delete;
  OocGroupAggSink& operator=(OocGroupAggSink&&) = delete;
  ~OocGroupAggSink() override;
  bool AcceptsMultiplicity() const override;
  StatusOr<bool> TryConsumeWeightedTile(
      PipelineContext* ctx, size_t worker_id, const TileView& input,
      std::span<const uint32_t> weights) override;
  // P1-2(a) Filter -> Reduce fusion. `pre` is the tile *before* a trailing
  // `FilterOp` (`predicate` over `pre_schema`) whose output reaches this sink
  // only through pure column projections (`col_map[i]` is the `pre` column
  // feeding sink input column `i`). In ungrouped compact reduce mode the
  // predicate is evaluated inside the reduce kernel's Word64 mask loop over
  // contiguous rows (no selection vector, no masked gathers) and the number
  // of passing rows is returned. Returns nullopt without consuming anything
  // whenever the fused kernel cannot commit the whole batch (ineligible,
  // still compiling, SQL error, bailout); the caller then runs the filter and
  // `ConsumeTile` unchanged, preserving error order and every fallback path.
  [[nodiscard]] StatusOr<std::optional<size_t>> TryConsumeFilteredTile(
      PipelineContext* ctx, size_t worker_id, const TileView& pre,
      const Expression& predicate, const Schema& pre_schema,
      std::span<const size_t> col_map);
  // Batches consumed through `TryConsumeFilteredTile` (merged at Combine).
  [[nodiscard]] uint64_t FusedFilterBatches() const noexcept {
    return fused_filter_batches_;
  }
  void BindReduction(HighRows rows, HighMultiplicity multiplicity,
                     std::shared_ptr<const StateBindings> bindings,
                     std::span<const LambProjectionStage::Item> children = {},
                     std::span<const size_t> input_slots = {},
                     std::span<const LambProjectionStage::Item> keys = {});
  void SetGroupEstimate(size_t domain, size_t rows);
  // Expected distinct groups in one worker's ceil(input_rows / workers)
  // share of the input when keys are drawn uniformly from `domain`
  // (Cardenas: D * (1 - (1 - 1/D)^R_w), never above min(D, R_w)). Unknown
  // (zero) input rows keep the whole domain per worker.
  [[nodiscard]] static size_t ExpectedWorkerGroups(size_t domain,
                                                   size_t input_rows,
                                                   size_t workers) noexcept;
  [[nodiscard]] size_t PreferredGrantBytes(size_t workers) const override;
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  // True when a single aggregate holds O(1) state per worker (no DISTINCT,
  // inner GROUP BY, group-context modifiers, or collection/sketch state).
  [[nodiscard]] static bool IsBoundedAggregate(
      const AggregateExpression& agg, const Schema& input_schema) noexcept;
  // True for ungrouped scalar aggregates whose accumulators hold O(1) state
  // per worker (no DISTINCT, group-context modifiers, or collection state).
  [[nodiscard]] bool IsBoundedScalarAggregate() const noexcept;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactRowCount(PipelineContext* ctx, uint64_t row_count) override;
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactSourceSummary(PipelineContext* ctx,
                               const PipelineSource& source,
                               uint64_t* observed_rows_out = nullptr) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  [[nodiscard]] std::optional<PartitionChainParticipant>
  DescribePartitionChainParticipant(
      const OocHashJoinContext* absorbed_join_ctx = nullptr) const override;
  void SetExplainHeader(std::string header) {
    explain_header_ = std::move(header);
  }
  void SetHavingPredicate(Expression predicate);
  [[nodiscard]] const Expression& HavingPredicate() const noexcept {
    return having_predicate_;
  }
  void SetOutputLimit(size_t limit) noexcept { output_limit_ = limit; }
  [[nodiscard]] std::optional<size_t> OutputLimit() const noexcept {
    return output_limit_;
  }
  using TopKHintKey = HighTopKHint::Key;
  using TopKHint = HighTopKHint;
  void SetTopKHint(TopKHint hint) { topk_hint_ = std::move(hint); }
  void ClearTopKHint() noexcept { topk_hint_.reset(); }
  [[nodiscard]] const std::optional<TopKHint>& GetTopKHint() const noexcept {
    return topk_hint_;
  }
  // L16: wire an immediate downstream Top-N sink so compact Finalize feeds the
  // winning Top-N directly without intermediate TileView copies or RowAt calls.
  void SetDirectTopNConsumer(
      std::shared_ptr<OocSortSink> consumer,
      std::shared_ptr<DeferredPipelineSource> output_binding = nullptr) {
    direct_topn_consumer_ = std::move(consumer);
    direct_topn_output_binding_ = std::move(output_binding);
  }
  [[nodiscard]] uint64_t L16FusedTopNGroups() const noexcept {
    return l16_fused_topn_groups_;
  }
  [[nodiscard]] uint64_t R16PrunedGroups() const noexcept {
    return r16_pruned_groups_;
  }
  // Worker long-VARCHAR-key arenas the radix merge referenced zero-copy.
  [[nodiscard]] uint64_t RetainedKeyArenas() const noexcept {
    return retained_key_arenas_;
  }
  void SetSurrogateDimSource(
      std::shared_ptr<OocHashJoinContext> join_ctx,
      std::shared_ptr<OocAdaptiveHashProbeSource> probe_src);
  struct StarProbeLeafView {
    struct StepView {
      StageProgram::HtLayout layout{StageProgram::HtLayout::kFlatAoS16};
      bool key_from_leaf{true};
      size_t key_dim_idx{0};
      size_t key_col_idx{0};
      const void* table_ptr{nullptr};
      uint64_t param0{0};
      uint64_t param1{0};
      const LowProbe::Entry* entries_ptr{nullptr};
      const TileView* build_tile{nullptr};
      bool is_semi{false};
      bool is_anti{false};
    };
    struct ColOrigin {
      bool from_leaf{true};
      size_t dim_idx{0};
      size_t col_idx{0};
    };
    std::span<const StepView> steps;
    std::span<const ColOrigin> out_cols;
    const TileView* leaf{nullptr};
    const uint32_t* leaf_row_map{nullptr};
    size_t slice_n{0};
  };
  [[nodiscard]] bool CanConsumeStarProbeLeaf() const noexcept;
  // Dimension-side uncollated VARCHAR group keys are fused through per-column
  // surrogate codes (see `StarDimStringDict`): `compact_` stores the code
  // while the fused kernel runs and is decoded back to VARCHAR keys before
  // any other path reads it.
  [[nodiscard]] StatusOr<std::optional<size_t>> TryConsumeStarProbeLeaf(
      PipelineContext* ctx, size_t worker_id, const StarProbeLeafView& view,
      std::span<const size_t> col_map, std::span<uint64_t> out_step_hits,
      std::span<uint64_t> out_step_null_rej);
  // Fused star batches committed with dimension VARCHAR surrogate codes
  // (merged at Combine).
  [[nodiscard]] uint64_t StarDimSurrogateBatches() const noexcept {
    return star_dim_surrogate_batches_;
  }
  [[nodiscard]] static size_t StarDimDictMaxRowsForBudget(
      size_t budget_bytes) noexcept;
  [[nodiscard]] static size_t StarDimDictMaxDistinctForBudget(
      size_t budget_bytes, size_t rows, bool has_nulls) noexcept;
  [[nodiscard]] bool CompactCapableForTest() const noexcept {
    return compact_capable_;
  }
  struct SumTrimStats {
    uint64_t trims{0};
    uint64_t grant_returns{0};
  };
  // Summed over this sink and its live workers.
  [[nodiscard]] SumTrimStats SumTrimStatsForTest() const noexcept;
  [[nodiscard]] bool CompactDenseActiveForTest(
      size_t worker_id = 0) const noexcept;
  // Parallel radix merge fan-out for `workers` partial tables holding
  // `partial_groups` groups in total; `topk_keep` > 0 models a TopK hint.
  [[nodiscard]] static size_t RadixPartCountForTest(
      size_t workers, size_t partial_groups, size_t topk_keep = 0) noexcept;
  [[nodiscard]] uint64_t SurrogateFastRows() const noexcept {
    return surrogate_fast_rows_;
  }
  [[nodiscard]] size_t SurrogateGroupsCreated() const noexcept {
    return surrogate_groups_created_;
  }
  void SetGroupJoinSource(std::shared_ptr<OocHashJoinContext> join_ctx,
                          std::shared_ptr<OocAdaptiveHashProbeSource> probe_src,
                          std::vector<slot_t> build_key_cols, bool is_inner,
                          bool allow_null_pad);
  [[nodiscard]] uint64_t GroupJoinFastRows() const noexcept {
    return group_join_fast_rows_;
  }
  [[nodiscard]] size_t GroupJoinGroupsEmitted() const noexcept {
    return group_join_groups_emitted_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  [[nodiscard]] const std::vector<Expression>& GroupKeys() const noexcept {
    return group_keys_;
  }
  [[nodiscard]] const std::vector<const AggregateExpression*>& Aggregates()
      const noexcept {
    return aggregates_;
  }
  static constexpr size_t kDeferredGroupCount =
      std::numeric_limits<size_t>::max();
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return output_schema_;
  }
  [[nodiscard]] bool Finalized() const noexcept { return finalized_; }
  [[nodiscard]] size_t OutputGroupsSnapshot() const noexcept {
    return output_groups_ != nullptr
               ? output_groups_->load(std::memory_order_relaxed)
               : 0;
  }
  [[nodiscard]] bool HasDeferredGroupCount() const noexcept {
    return OutputGroupsSnapshot() == kDeferredGroupCount;
  }
  [[nodiscard]] uint64_t TotalInputRows() const noexcept {
    return total_input_rows_;
  }
  [[nodiscard]] uint64_t Int64FastKeyRows() const noexcept {
    return int64_fast_key_rows_;
  }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct DirectAggSlot {
    bool is_count_star{false};
    bool volatile_child{false};
    std::optional<slot_t> child_slot;
  };
  struct CompactAggInputView : AggregateInputView {
    size_t RowAt(RowMapping rows, size_t logical) const noexcept {
      return is_physical_col ? rows[logical] : logical;
    }
    AggregationType agg_type{AggregationType::kCount};
    bool is_count_star{false};
    bool is_physical_col{true};
    bool all_null{false};
    bool has_nulls{false};
    bool is_partial_bytes{false};
  };
  struct FlatInt64GroupMap {
    struct Entry {
      int64_t key{0};
      uint32_t gid{kEmpty};
    };
    static constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();
    [[nodiscard]] static uint64_t MixKey(int64_t k) noexcept {
      return SplitMix64Finalizer(static_cast<uint64_t>(k));
    }
    [[nodiscard]] size_t NextRehashDeltaBytes() const noexcept {
      if ((count + 1) * 10 < table.size() * 7) {
        return 0;
      }
      const size_t next_cap = table.empty() ? 16 : table.size() * 2;
      return (next_cap - table.size()) * sizeof(Entry);
    }
    [[nodiscard]] size_t TableMemoryBytes() const noexcept {
      return table.size() * sizeof(Entry);
    }
    void Reserve(size_t expected) {
      size_t cap = 16;
      const size_t target = ((expected * 10) / 7) + 8;
      while (cap < target) {
        cap <<= 1;
      }
      if (cap > table.size()) {
        Rehash(cap);
      }
    }
    [[nodiscard]] uint32_t Find(int64_t key) const noexcept {
      if (table.empty()) {
        return kEmpty;
      }
      const size_t mask = table.size() - 1;
      size_t idx = static_cast<size_t>(MixKey(key)) & mask;
      while (table[idx].gid != kEmpty) {
        if (table[idx].key == key) {
          return table[idx].gid;
        }
        idx = (idx + 1) & mask;
      }
      return kEmpty;
    }
    void Insert(int64_t key, uint32_t gid) {
      if ((count + 1) * 10 >= table.size() * 7) {
        Rehash(table.empty() ? 16 : table.size() * 2);
      }
      const size_t mask = table.size() - 1;
      size_t idx = static_cast<size_t>(MixKey(key)) & mask;
      while (table[idx].gid != kEmpty) {
        if (table[idx].key == key) {
          table[idx].gid = gid;
          return;
        }
        idx = (idx + 1) & mask;
      }
      table[idx] = Entry{.key = key, .gid = gid};
      ++count;
    }
    void Clear() noexcept {
      std::vector<Entry>().swap(table);
      count = 0;
    }
    void Rehash(size_t new_cap) {
      std::vector<Entry> next(new_cap);
      const size_t mask = new_cap - 1;
      for (const Entry& e : table) {
        if (e.gid == kEmpty) {
          continue;
        }
        size_t idx = static_cast<size_t>(MixKey(e.key)) & mask;
        while (next[idx].gid != kEmpty) {
          idx = (idx + 1) & mask;
        }
        next[idx] = e;
      }
      table.swap(next);
    }
    std::vector<Entry> table;
    size_t count{0};
  };
  using CompactLayout = StateBindings;
  void BuildLayout();
  std::optional<HighRows> row_operand_;
  std::optional<HighMultiplicity> weight_operand_;
  struct CompactState;
  friend class CompactLeafMergerImpl;
  friend struct CompactLeafAccess;
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeBufferedOutput(
      PipelineContext* ctx, size_t live_table_bytes, size_t total_groups,
      const std::function<StatusOr<std::optional<Row>>(size_t)>& build_row);
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeParallelOutRows(PipelineContext* ctx,
                          std::vector<std::vector<Row>>* part_out_rows);
  [[nodiscard]] Status ExtractCanonicalGroupKeys(
      const Row& input_row, Row* canonical_out, Row* display_out = nullptr,
      bool* has_display_diff_out = nullptr) const;
  [[nodiscard]] StatusOr<bool> KeepsGroupRow(const Row& group_row) const;
  void ResetInt64KeyIndex() noexcept;
  void ReleaseSurrogateState() noexcept;
  void ReleaseGroupJoinState() noexcept;
  [[nodiscard]] Status TryActivateGroupJoin(PipelineContext* ctx,
                                            bool always_spill);
  [[nodiscard]] Status DemoteGroupJoinToAggTable();
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>> FinalizeGroupJoin(
      PipelineContext* ctx);
  void ChargeMemBytes(size_t delta) noexcept;
  void ReleaseMemBytes(size_t delta) noexcept;
  void ResetAllMemBytes() noexcept;
  // Returns charged-but-unused `kSumStorageBytes` slots to `grant_cache_`.
  // `flush_cache` also hands the cache's headroom back to the shared grant;
  // callers under genuine pressure flush, while shared-pressure trims leave
  // the return to `LocalBatchCache::Release` so new groups do not round-trip
  // the grant.
  size_t TrimUnusedSumStorage(bool flush_cache = true) noexcept;
  bool SyncCompactSumStorage() noexcept;
  [[nodiscard]] bool HasPendingGroups() const noexcept;
  void ReleaseCompactMissBuf() noexcept;
  void ReleaseCompactKeyCache() noexcept;
  [[nodiscard]] Status DemoteCompactToAggTable();
  [[nodiscard]] Status FlushCompactInto(RecursivePartitioner* target);
  struct StarDimStringDict;
  [[nodiscard]] StatusOr<std::shared_ptr<const StarDimStringDict>>
  AcquireStarDimDict(PipelineContext* ctx, const TileView& build_tile,
                     size_t col_idx);
  [[nodiscard]] bool EncodeStarDimKeys(
      std::span<const std::shared_ptr<const StarDimStringDict>> dicts);
  [[nodiscard]] Status DecodeStarDimKeys();
  struct ChildBatch;
  std::unique_ptr<ChildBatch> child_batch_;
  struct CompactKeyCache;
  std::unique_ptr<CompactKeyCache> compact_key_cache_;
  struct AffineGuardCache;
  std::unique_ptr<AffineGuardCache> affine_guard_cache_;
  [[nodiscard]] Status ConsumeGroupJoinBatch(PipelineContext* ctx,
                                             const TileView& input,
                                             size_t active_rows,
                                             ChildBatch& children,
                                             bool* handled);
  [[nodiscard]] Status TryConsumeCompactChunk(
      PipelineContext* ctx, const TileView& input, size_t active_rows,
      bool always_spill, bool* handled, ChildBatch& children,
      std::span<const uint32_t> weights = {});
  [[nodiscard]] Status TryRunUngroupedFactoredAggs(PipelineContext* ctx,
                                                   const TileView& input,
                                                   bool* handled);
  // `filter`/`filter_inputs` (P1-2(a)) fuse a predicate over the same rows
  // into the reduce kernel; `matched_out` then counts the passing rows.
  [[nodiscard]] Status TryRunUngroupedReduceStage(
      PipelineContext* ctx, const TileView& input, bool* handled,
      size_t* matched_out, const LambProjectionStage::Bound* filter = nullptr,
      const LambScalar::Input* filter_inputs = nullptr,
      const TileView* filter_tile = nullptr);
  [[nodiscard]] Status TryRunFusedMapGroupAgg(PipelineContext* ctx,
                                              const TileView& input,
                                              bool always_spill, bool* handled);
  [[nodiscard]] Status FlushPartialTableToPartitioner();
  [[nodiscard]] Status FlushPartialTableInto(RecursivePartitioner* target);
  [[nodiscard]] Status TransitionNonCombinableToSpill(PipelineContext* ctx);
  [[nodiscard]] Status InitSingleWorker(PipelineContext* ctx,
                                        size_t budget_bytes,
                                        bool register_consumer_guard);
  [[nodiscard]] Status EnsureWorkerInitialized(PipelineContext* ctx,
                                               size_t worker_id);
  [[nodiscard]] Status EnsurePartitioner(PipelineContext* ctx);
  Schema input_schema_;
  std::vector<Expression> group_keys_;
  std::vector<Expression> aggregate_owners_;
  std::vector<const AggregateExpression*> aggregates_;
  Schema output_schema_;
  std::string label_;
  std::string explain_header_;
  Expression having_predicate_;
  std::vector<Expression> having_conjuncts_;
  std::vector<uint32_t> pred_stage_selected_;
  std::optional<size_t> output_limit_;
  std::optional<TopKHint> topk_hint_;
  std::shared_ptr<OocSortSink> direct_topn_consumer_;
  std::shared_ptr<DeferredPipelineSource> direct_topn_output_binding_;
  uint64_t l16_fused_topn_groups_{0};
  uint64_t r16_pruned_groups_{0};
  uint64_t retained_key_arenas_{0};
  std::vector<relational_detail::AggregateAccumulator::Shape> shapes_;
  std::vector<std::optional<slot_t>> group_key_slots_;
  std::vector<std::optional<BatchExpression>> group_key_programs_;
  size_t batch_threshold_{}, batch_early_threshold_{};
  size_t key_jit_batches_{}, child_jit_batches_{};
  void BindAggregateInputs();
  using Child = LambProjectionStage::Bound;
  struct ChildStages;
  std::shared_ptr<const ChildStages> child_stages_;
  const Child* ChildStage(size_t i) const;
  StatusOr<AggregateInputView> EvaluateChild(PipelineContext* ctx, size_t i,
                                             const TileView& input,
                                             ChildBatch& batch,
                                             ColumnVector& scratch);
  uint64_t lamb_agg_batches_{}, lamb_agg_jit_attempts_{},
      fused_child_batches_{}, shared_key_reads_{};
  uint64_t affine_sum_batches_{0};
  uint64_t cond_agg_batches_{0};
  size_t group_domain_{}, input_rows_estimate_{};
  std::vector<DirectAggSlot> agg_direct_slots_;
  std::vector<std::optional<BatchExpression>> agg_child_programs_;
  std::optional<JitInt64Kernels> group_agg_jit_;
  std::vector<JitGroupAggSpec> group_agg_jit_specs_;
  std::shared_ptr<std::atomic<size_t>> group_agg_jit_rows_;
  bool group_agg_jit_attempted_{false};
  bool group_agg_jit_lookup_done_{false};
  struct ReduceKernelSlot {
    std::optional<JitInt64Kernels> jit;
    std::vector<StageAggBinding> bindings;
    const LambScalar* filter{nullptr};  // fused predicate program identity
    bool attempted{false};
    bool lookup_done{false};
  };
  // [0]: selection-driven reduce kernel, [1]: P1-2(a) fused-filter kernel.
  std::array<ReduceKernelSlot, 2> reduce_slots_{};
  std::shared_ptr<std::atomic<size_t>> reduce_stage_rows_;
  bool reduce_stage_pending_{false};
  // P1-2(a) bound predicate of the upstream FilterOp absorbed by
  // `TryConsumeFilteredTile` (keyed by the shared predicate expression).
  struct FusedReduceFilter {
    Expression predicate;
    std::vector<size_t> col_map;
    std::optional<LambProjectionStage::Bound> bound;  // nullopt: not fusible
  };
  std::optional<FusedReduceFilter> fused_filter_;
  struct FusedMapPlan;
  void EnsureFusedMapPlan(FusedMapPlan& plan, size_t ng,
                          std::span<const size_t> updates,
                          const AggStateLayout& sl) const;
  std::shared_ptr<FusedMapPlan> fused_map_plan_;
  struct GuardedReduceCache;
  std::shared_ptr<GuardedReduceCache> guarded_reduce_cache_;
  uint64_t fused_filter_batches_{0};
  uint64_t fused_map_group_agg_batches_{0};
  uint64_t fused_star_group_agg_batches_{0};
  uint64_t star_dim_surrogate_batches_{0};
  // Per group key: the dictionary whose codes `compact_` currently stores in
  // place of that VARCHAR key. Empty while `compact_` holds VARCHAR keys.
  std::vector<std::shared_ptr<const StarDimStringDict>> star_dim_dicts_;
  uint8_t fused_map_consecutive_bailouts_{0};
  uint8_t fused_star_consecutive_bailouts_{0};
  bool in_fused_map_drain_{false};
  std::shared_ptr<std::atomic<size_t>> fused_map_rows_;
  std::array<K5bWindowHint, kMaxReduceStageAggs> reduce_window_hints_{};
  size_t folded_rows_{};
  uint64_t represented_rows_{}, representative_rows_{};
  uint64_t group_agg_jit_batches_{0};
  bool all_aggregates_direct_{false};
  bool stage_jit_enabled_{true};
  bool all_combinable_{false};
  bool compact_capable_{false};
  bool compact_active_{false};
  uint16_t compact_merge_width_{};
  enum class CompactWritePlan : uint8_t {
    kThreadLocal = 0,
    kPartitionOwned = 1,
    kReservedRange = 2,
  };
  CompactWritePlan compact_write_plan_{CompactWritePlan::kThreadLocal};
  uint16_t compact_partition_count_{0};
  uint64_t skew_hot_key_rows_absorbed_{0};
  bool has_collection_agg_{false};
  std::optional<slot_t> single_distinct_child_slot_;
  std::vector<size_t> shared_distinct_agg_indices_;
  std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  uint32_t shared_root_fanout_bits_{0};
  bool finalized_{false};
  uint64_t total_input_rows_{0};
  std::shared_ptr<std::atomic<size_t>> output_groups_;
  std::unique_ptr<PipelineGroupTable> agg_table_;
  std::shared_ptr<const CompactLayout> compact_layout_;
  std::unique_ptr<CompactState> compact_;
  std::vector<ColumnVector> compact_key_eval_cols_;
  std::vector<ColumnVector> compact_eval_cols_;
  std::vector<CompactAggInputView> compact_agg_views_;
  std::vector<uint32_t> compact_gids_;
  std::vector<uint16_t> compact_miss_buf_;
  size_t compact_miss_buf_charged_bytes_{0};
  size_t dict2_charged_bytes_{0};
  // Number of `kSumStorageBytes` promotion slots currently charged in
  // `mem_bytes_` / `grant_cache_` for `compact_`.
  size_t charged_sum_slots_{0};
  SumTrimStats sum_trim_stats_;
  std::vector<uint64_t> compact_hashes_;
  bool int64_key_index_active_{false};
  bool int64_key_is_unsigned_{false};
  ValueType int64_key_type_{ValueType::kNull};
  FlatInt64GroupMap int64_group_index_;
  std::optional<size_t> int64_null_group_id_;
  uint64_t int64_fast_key_rows_{0};
  std::shared_ptr<OocHashJoinContext> surrogate_join_ctx_;
  std::shared_ptr<OocAdaptiveHashProbeSource> surrogate_probe_src_;
  size_t surrogate_worker_id_{0};
  std::shared_ptr<const void> surrogate_dim_holder_;
  std::vector<uint32_t> surrogate_slot_to_gid_;
  size_t surrogate_slot_bytes_{0};
  bool surrogate_checked_{false};
  bool surrogate_active_{false};
  uint64_t surrogate_fast_rows_{0};
  size_t surrogate_groups_created_{0};
  StatusOr<std::shared_ptr<PipelineSource>> FinalizeSingleRowShortcut(
      std::vector<Value> row_vals, uint64_t input_rows);
  bool used_codec_agg_summary_{false};
  uint64_t dict_groupby_rows_{0};
  std::shared_ptr<OocHashJoinContext> group_join_ctx_;
  std::shared_ptr<OocAdaptiveHashProbeSource> group_join_probe_src_;
  size_t group_join_worker_id_{0};
  bool group_join_is_worker_{false};
  std::vector<slot_t> group_join_build_cols_;
  bool group_join_is_inner_{false};
  bool group_join_allow_null_pad_{false};
  bool group_join_checked_{false};
  bool group_join_active_{false};
  bool group_join_has_null_pad_{false};
  size_t group_join_build_count_{0};
  std::unique_ptr<CompactState> group_join_state_;
  std::vector<uint8_t> group_join_touched_;
  size_t group_join_bytes_{0};
  uint64_t group_join_fast_rows_{0};
  size_t group_join_groups_emitted_{0};
  std::mutex non_combinable_mu_;
  std::vector<Row> raw_rows_;
  size_t mem_bytes_{0};
  size_t int64_index_bytes_{0};
  ooc::PartitionBudget partition_budget_;
  ooc::PartitionAccount partition_;
  size_t last_reported_peak_bytes_{0};
  size_t flushed_groups_{0};
  std::unique_ptr<RecursivePartitioner> partitioner_;
  Status partition_key_status_{Status::kSuccess};
  size_t worker_count_{1};
  size_t per_worker_budget_{0};
  bool combined_{false};
  std::vector<std::unique_ptr<OocGroupAggSink>> workers_;
  std::vector<std::optional<PartitionLeafSet>> combined_worker_leaves_;
};

class OocStreamGroupAggSource final : public PipelineSource {
 public:
  OocStreamGroupAggSource(
      std::shared_ptr<PipelineSource> upstream_source,
      std::vector<std::shared_ptr<PipelineOperator>> upstream_ops,
      Schema input_schema, std::vector<Expression> group_keys,
      std::vector<Expression> agg_expressions, Expression having_predicate,
      Schema output_schema, std::string label = "StreamAggregate",
      std::string explain_header = "", bool require_ordered_input = false);
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] uint64_t OutputGroups() const noexcept {
    return output_groups_;
  }

 private:
  [[nodiscard]] Status ExtractCanonicalGroupKeys(
      const Row& input_row, Row* canonical_out, Row* display_out = nullptr,
      bool* has_display_diff_out = nullptr) const;
  [[nodiscard]] StatusOr<bool> PullNextUpstreamChunk(PipelineContext* ctx);
  std::shared_ptr<PipelineSource> upstream_source_;
  std::vector<std::shared_ptr<PipelineOperator>> upstream_ops_;
  Schema input_schema_;
  std::vector<Expression> group_keys_;
  std::vector<std::optional<slot_t>> group_key_slots_;
  std::vector<Expression> aggregate_owners_;
  std::vector<const AggregateExpression*> aggregates_;
  Expression having_predicate_;
  std::vector<Expression> having_conjuncts_;
  Schema output_schema_;
  std::string label_;
  std::string explain_header_;
  bool require_ordered_input_{false};
  std::unique_ptr<PipelineGroupTable> active_table_;
  Row active_key_;
  bool have_active_group_{false};
  TileArena in_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView in_tile_;
  uint32_t in_idx_{0};
  bool opened_{false};
  bool upstream_eof_{false};
  bool finished_{false};
  uint64_t input_rows_{0};
  uint64_t output_groups_{0};
  StagedRowTileBuffer pending_out_;
};

class PipelineJoinHashIndex {
 public:
  static constexpr size_t kNil = ~size_t{0};
  static constexpr uint32_t kDirectNil = UINT32_MAX;
  static constexpr size_t kMinDirectBuildRows = 64;
  static constexpr uint64_t kMaxDirectArraySpan = uint64_t{1} << 20;
  static constexpr uint64_t kMaxDirectBitsetSpan = uint64_t{1} << 20;
  static constexpr uint64_t kHardMaxDirectArraySpan = uint64_t{1} << 24;
  static constexpr uint64_t kHardMaxDirectBitsetSpan = uint64_t{1} << 27;
  // Shared (single-copy) direct-index span caps derived from operator budget.
  // Returns the legacy default when budget_bytes == 0 (unbounded/test callers).
  [[nodiscard]] static constexpr uint64_t DirectArraySpanCap(
      size_t budget_bytes, size_t used_bytes = 0) noexcept {
    if (budget_bytes == 0) return kMaxDirectArraySpan;
    if (used_bytes >= budget_bytes) return 0;
    const size_t avail = budget_bytes - used_bytes;
    const uint64_t slots = static_cast<uint64_t>(avail / 4U) / sizeof(uint32_t);
    return std::min<uint64_t>(kHardMaxDirectArraySpan, slots);
  }
  [[nodiscard]] static constexpr uint64_t DirectBitsetSpanCap(
      size_t budget_bytes, size_t used_bytes = 0) noexcept {
    if (budget_bytes == 0) return kMaxDirectBitsetSpan;
    if (used_bytes >= budget_bytes) return 0;
    const size_t avail = budget_bytes - used_bytes;
    const uint64_t words = static_cast<uint64_t>(avail / 4U) / sizeof(uint64_t);
    constexpr uint64_t kMaxWords = kHardMaxDirectBitsetSpan / 64U;
    return std::min<uint64_t>(words, kMaxWords) * 64U;
  }
  enum class KeyMode : uint8_t { kInt64, kBytes };
  enum class DirectMode : uint8_t { kNone = 0, kArray, kBitset };
  struct Int64Slots {
    const FlatAoS16Slot* slots;
    size_t mask;
    // Non-null when `Swiss16` 16-way H2 tag-match probing is active.
    const uint8_t* ctrl{nullptr};
  };
  struct DirectInt64View {
    DirectMode mode{DirectMode::kNone};
    int64_t min_key{0};
    uint64_t span_minus_1{0};
    const uint32_t* heads{nullptr};
    const uint64_t* bits{nullptr};
    [[nodiscard]] bool ContainsBit(int64_t k) const noexcept {
      const uint64_t off =
          static_cast<uint64_t>(k) - static_cast<uint64_t>(min_key);
      return off <= span_minus_1 &&
             ((bits[off >> 6] >> (off & 63U)) & uint64_t{1}) != 0;
    }
    [[nodiscard]] uint32_t LookupHead(int64_t k) const noexcept {
      const uint64_t off =
          static_cast<uint64_t>(k) - static_cast<uint64_t>(min_key);
      return off <= span_minus_1 ? heads[off] : kDirectNil;
    }
  };
  struct SingletonInt64 {
    int64_t key{0};
    size_t entry{kNil};
  };
  void Init(KeyMode mode, size_t expected_entries);
  void Insert(uint64_t hash, int64_t int_key, std::string_view byte_key,
              size_t row_index);
  Status BuildInt64Parallel(
      const std::vector<Row>& rows, slot_t key_col, size_t dop,
      RuntimeFilterBuilder* rf_builder, PipelineContext* ctx = nullptr,
      bool existence_only = false, bool* has_null_out = nullptr,
      size_t* distinct_out = nullptr, bool reverse_insert = false,
      size_t already_used_bytes = 0, size_t prepaid_index_bytes = 0);
  Status BuildInt64Parallel(
      const TileView& tile, slot_t key_col, size_t dop,
      RuntimeFilterBuilder* rf_builder, PipelineContext* ctx = nullptr,
      bool existence_only = false, bool* has_null_out = nullptr,
      size_t* distinct_out = nullptr, bool reverse_insert = false,
      size_t already_used_bytes = 0, size_t prepaid_index_bytes = 0);
  [[nodiscard]] size_t Find(uint64_t hash, int64_t int_key,
                            std::string_view byte_key) const;
  [[nodiscard]] size_t ChainNext(size_t entry) const;
  [[nodiscard]] size_t RowIndex(size_t entry) const;
  template <class Fn>
  void ForEachByteKey(Fn&& fn) const {
    if (mode_ != KeyMode::kBytes) return;
    for (size_t s = 0; s < slots_.size(); ++s) {
      if (slots_[s] == kNil) continue;
      const auto& span = slot_byte_keys_[s];
      fn(std::string_view(arena_.data() + span.offset, span.length));
    }
  }
  [[nodiscard]] bool HasUniqueKeys() const noexcept { return unique_keys_; }
  [[nodiscard]] Int64Slots ViewInt64Slots() const;
  // Chain entries addressed by `FlatAoS16Slot::head` (`RowIndex(e) ==
  // EntriesData()[e].row` whenever `ViewDirectInt64().mode == kNone`).
  [[nodiscard]] const LowProbe::Entry* EntriesData() const noexcept {
    return entries_.data();
  }
  [[nodiscard]] DirectInt64View ViewDirectInt64() const noexcept;
  [[nodiscard]] std::optional<SingletonInt64> ViewSingletonInt64()
      const noexcept;
  void PrefetchInt64(uint64_t hash) const;
  // Until the input has been inspected, keys may require the wider slice
  // layout. Variable key bytes in the arena are additional.
  [[nodiscard]] static size_t EstimateFixedBytes(
      uint64_t rows, KeyMode mode = KeyMode::kBytes) noexcept;
  [[nodiscard]] size_t AllocatedBytes() const;
  [[nodiscard]] static uint64_t HashInt64(int64_t key);
  [[nodiscard]] static uint64_t HashBytes(std::string_view key);

 private:
  using Entry = LowProbe::Entry;
  template <class T>
  class RawBuffer {
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(std::is_trivially_destructible_v<T>);

   public:
    RawBuffer() noexcept = default;
    ~RawBuffer() noexcept { reset(); }
    RawBuffer(const RawBuffer&) = delete;
    RawBuffer& operator=(const RawBuffer&) = delete;
    RawBuffer(RawBuffer&& other) noexcept
        : data_(std::exchange(other.data_, nullptr)),
          size_(std::exchange(other.size_, 0)),
          capacity_(std::exchange(other.capacity_, 0)) {}
    RawBuffer& operator=(RawBuffer&& other) noexcept {
      if (this != &other) {
        reset();
        data_ = std::exchange(other.data_, nullptr);
        size_ = std::exchange(other.size_, 0);
        capacity_ = std::exchange(other.capacity_, 0);
      }
      return *this;
    }

    void swap(RawBuffer& other) noexcept {
      std::swap(data_, other.data_);
      std::swap(size_, other.size_);
      std::swap(capacity_, other.capacity_);
    }
    void reset() noexcept {
      if (data_ != nullptr) {
        std::allocator<T>{}.deallocate(data_, capacity_);
        data_ = nullptr;
      }
      size_ = 0;
      capacity_ = 0;
    }
    void clear() noexcept { size_ = 0; }
    void reserve(size_t n) {
      if (n <= capacity_) return;
      T* next = std::allocator<T>{}.allocate(n);
      if (size_ > 0) {
        std::memcpy(next, data_, size_ * sizeof(T));
      }
      if (data_ != nullptr) {
        std::allocator<T>{}.deallocate(data_, capacity_);
      }
      data_ = next;
      capacity_ = n;
    }
    void ResizeForOverwrite(size_t n) {
      if (n > capacity_) {
        reserve(n);
      }
      size_ = n;
    }
    template <class... Args>
    void emplace_back(Args&&... args) {
      if (size_ == capacity_) {
        GrowOne();
      }
      new (data_ + size_) T(std::forward<Args>(args)...);
      ++size_;
    }
    void push_back(const T& value) { emplace_back(value); }
    [[nodiscard]] T* data() noexcept { return data_; }
    [[nodiscard]] const T* data() const noexcept { return data_; }
    [[nodiscard]] size_t size() const noexcept { return size_; }
    [[nodiscard]] size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] T& operator[](size_t i) noexcept { return data_[i]; }
    [[nodiscard]] const T& operator[](size_t i) const noexcept {
      return data_[i];
    }

   private:
    void GrowOne() {
      const size_t max_sz = std::allocator_traits<std::allocator<T>>::max_size(
          std::allocator<T>{});
      if (size_ == max_sz) {
        throw std::length_error("RawBuffer: capacity overflow");
      }
      const size_t needed = size_ + 1;
      const size_t doubled =
          capacity_ > max_sz / 2 ? max_sz : std::max<size_t>(1, capacity_ * 2);
      const size_t target = std::max(needed, doubled);
      if (target == needed) {
        reserve(needed);
        return;
      }
      try {
        reserve(target);
      } catch (const std::bad_alloc&) {
        reserve(needed);
      }
    }

    T* data_{nullptr};
    size_t size_{0};
    size_t capacity_{0};
  };
  Status InitInt64(size_t expected_entries, size_t dop,
                   const PipelineContext* ctx);
  template <class KeyAt>
  Status BuildIntegers(size_t n, size_t dop, RuntimeFilterBuilder* rf_builder,
                       PipelineContext* ctx, KeyAt key_at, bool existence_only,
                       bool* has_null_out, size_t* distinct_out,
                       bool reverse_insert, const int64_t* flat_keys = nullptr,
                       size_t already_used_bytes = 0,
                       size_t prepaid_index_bytes = 0);
  [[nodiscard]] bool SlotKeyEquals(size_t slot,
                                   std::string_view byte_key) const;
  void Grow();
  [[nodiscard]] size_t Bucket(uint64_t hash, std::string_view byte_key) const;
  KeyMode mode_{KeyMode::kBytes};
  DirectMode direct_mode_{DirectMode::kNone};
  int64_t direct_min_{0};
  uint64_t direct_span_minus_1_{0};
  uint32_t first_valid_row_{0};
  int64_t singleton_key_{0};
  size_t singleton_entry_{kNil};
  RawBuffer<uint32_t> direct_heads_;
  std::vector<uint64_t> direct_bits_;
  RawBuffer<FlatAoS16Slot> int_slots_;
  std::vector<size_t> slots_;
  std::vector<uint8_t> byte_ctrl_;
  size_t mask_{0};
  size_t occupied_slots_{0};
  bool unique_keys_{true};
  bool swiss16_int64_{false};
  RawBuffer<Entry> entries_;
  std::string arena_;
  std::vector<LowProbe::Slice> slot_byte_keys_;
};

struct JoinOutputLayout {
  std::vector<size_t> slots;
  std::vector<size_t> build;
  std::vector<size_t> probe;
};

struct OocHashJoinSpec {
  std::vector<slot_t> left_cols;
  std::vector<slot_t> right_cols;
  Schema left_schema;
  Schema right_schema;
  JoinKind kind{JoinKind::kInner};
  std::vector<bool> key_null_safe;
  Expression residual_predicate;
  Schema residual_schema;
  bool build_left{false};
  // kMark only: false is the two-valued EXISTS mark, true the three-valued
  // IN / = ANY mark. Supported key shapes: every key null-safe (the IN
  // comparison is the residual), or one non-null-safe key and no residual.
  bool mark_null_aware{false};
  bool semi_reduction{false};
  bool dynamic_filter{false};
  struct RuntimeFilterBinding {
    size_t key_index{0};
    slot_t probe_leaf_col{0};
    ValueType probe_type{ValueType::kNull};
    std::shared_ptr<PipelineSource> probe_target;
  };
  std::shared_ptr<PipelineSource> runtime_filter_probe_target;
  std::optional<slot_t> runtime_filter_probe_col;
  ValueType runtime_filter_probe_type{ValueType::kNull};
  std::vector<RuntimeFilterBinding> runtime_filter_bindings;
  std::shared_ptr<PipelineSource> semi_build_rf_target;
  slot_t semi_build_rf_col{0};
  ValueType semi_build_rf_type{ValueType::kNull};
  size_t estimated_build_bytes{0};
  size_t estimated_probe_rows{1};
  std::optional<size_t> semi_reduction_max_domain_keys;
  struct SurrogateDimSpec {
    std::vector<slot_t> build_cols;
    std::vector<Collation> collations;
    size_t max_distinct{65536};
    size_t l2_budget_bytes{size_t{256} << 10};
    bool allow_null_pad_slot{false};
  };
  std::optional<SurrogateDimSpec> surrogate_dim_spec;
  std::optional<HighRepeat> repeat{};
  uint64_t join_resource_id{0};
  bool bypass_optional_rf{false};
  bool allow_build_side_flip{false};
  // When true (`!build_left` and `kind ∈ {kInner, kLeftOuter, kSemi, kAnti}`),
  // the probe source must preserve exact probe-side arrival order: serial
  // probe in memory, and probe-arrival-ordinal OOC ExternalSorter restoration
  // whenever the build side spills via Grace partitioning.
  bool preserve_probe_order{false};
  size_t partition_count_hint{0};
  struct SafeKeyGuard {
    bool on_left{false};
    size_t key_index{0};
    slot_t safe_slot{0};
    std::vector<slot_t> src_slots;
    Expression orig_side_expr;
    bool check_residual_first{false};
  };
  std::vector<SafeKeyGuard> safe_key_guards;
};

struct OocBuildSpillBucket {
  std::vector<SpillSegmentId> segment_ids;
  uint64_t encoded_bytes{0};
  uint64_t row_count{0};
  uint64_t estimated_bytes{0};
};

// Each writer covers every root partition. The probe sees the OR only
// after all builders have finished, never a partially populated filter.
struct GraceBloom {
  std::optional<QueryMemoryGrant::LocalBatchCache> charge;
  std::unique_ptr<uint64_t[]> words;
  size_t count{};
};

struct GraceStagedTileChunk {
  TileView tile;
  size_t est_bytes{0};
};

// R19-2: Per-bucket grant-billed columnar staging buffer used by
// `GraceBucketRef::AppendTile` to coalesce small scattered slices into dense
// tiles before calling `WriteTile`.
struct GraceTileStage {
  std::optional<TileArena> arena;
  std::vector<GraceStagedTileChunk> chunks;
  uint32_t rows{0};
  size_t est_bytes{0};
  size_t charged_bytes{0};
  size_t col_count{0};
  size_t last_frame_cap{0};
  [[nodiscard]] bool Empty() const noexcept { return rows == 0; }
  void Clear() noexcept {
    chunks.clear();
    if (arena) arena->ReleaseAll();
    rows = 0;
    est_bytes = 0;
    charged_bytes = 0;
    col_count = 0;
    last_frame_cap = 0;
  }
};

struct OocHashProbeStats {
  size_t jit_probe_batches{0};
  // Probe keys answered by the compiled `JitHtProbeStage` (F1/L7).
  size_t ht_probe_llvm_rows{0};
  // Probe keys answered by C++ `ProbeFlatAoS16Batch` / `ProbeInt64Amac`
  // fallback (must be 0 on LLVM-ON star joins).
  size_t ht_probe_cpp_fallback_rows{0};
  // Number of star/snowflake hash-probe steps fused over an L1 u16[] ROF.
  size_t star_chain_fused_steps{0};
  size_t dict_code_probe_batches{0};
  size_t dict_code_direct_batches{0};
  size_t actual_probe_rows{0};
  size_t join_matches{0};
  size_t dynamic_filter_probe_rows{0};
  size_t dynamic_filter_rejected{0};
  size_t dynamic_filter_null_rejected{0};
};

struct OocHashJoinContext {
  explicit OocHashJoinContext(OocHashJoinSpec spec_in)
      : spec(std::move(spec_in)),
        any_null_safe(std::ranges::any_of(spec.key_null_safe,
                                          [](bool safe) { return safe; })) {}
  OocHashJoinContext(const OocHashJoinContext&) = delete;
  OocHashJoinContext& operator=(const OocHashJoinContext&) = delete;
  OocHashJoinContext(OocHashJoinContext&&) = delete;
  OocHashJoinContext& operator=(OocHashJoinContext&&) = delete;
  ~OocHashJoinContext();
  SpillStore* spill_store{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive;
  uint64_t build_total_rows{0};
  size_t semi_reduction_probe_keys{0};
  size_t semi_build_rows{0};
  size_t semi_build_rows_kept{0};
  size_t semi_duplicate_keys_pruned{0};
  std::unique_ptr<SpillableStore> reduced_probe_store;
  std::unique_ptr<PipelineJoinHashIndex> semi_probe_domain;
  size_t dynamic_filter_keys{0};
  size_t small_build_distinct_keys{0};
  OocHashProbeStats probe_stats;
  // R19-3 Grace payload separation: a root build bucket that must be
  // recursively re-partitioned keeps its spilled segments as the payload
  // side segment, while depth >= 1 partitions carry only the key/residual
  // columns plus a trailing row id. Counters are bumped per tile/partition.
  struct GracePayloadStats {
    std::atomic<uint64_t> side_segments{0};
    std::atomic<uint64_t> side_rows{0};
    std::atomic<uint64_t> side_chunks{0};
    std::atomic<uint64_t> gathered_rows{0};
    std::atomic<uint64_t> chunk_reads{0};
    std::atomic<uint32_t> max_depth{0};
  };
  GracePayloadStats grace_payload;
  size_t io_buf_bytes{16384};
  size_t serial_io_buf_bytes{16384};
  uint64_t total_build_bytes{0};
  size_t planned_budget_bytes{0};
  struct ExplainOperatorRef {
    std::weak_ptr<PipelineOperator> op;
    std::string explain_fallback;
    std::string dump_fallback;
  };
  void SetBuildOpsExplain(
      const std::vector<std::shared_ptr<PipelineOperator>>& ops);
  void SetProbeOpsExplain(
      const std::vector<std::shared_ptr<PipelineOperator>>& ops);
  std::weak_ptr<PipelineSource> build_source_weak;
  std::weak_ptr<PipelineSource> probe_source_weak;
  std::shared_ptr<const RuntimeFilterGroup> runtime_filter;
  std::shared_ptr<const RuntimeFilterGroup> semi_probe_runtime_filter;
  std::vector<ExplainOperatorRef> build_ops_explain;
  std::vector<ExplainOperatorRef> probe_ops_explain;
  bool probe_may_promote_ci{false};
  std::vector<uint8_t> semi_kept_ordinals;
  std::vector<Row> build_rows;
  std::vector<RowPosition> build_positions;
  std::vector<uint8_t> build_matched;
  std::vector<uint8_t> build_key_ci;
  GraceBloom grace_bloom;
  std::vector<OocBuildSpillBucket> build_buckets;
  std::string build_explain_snapshot;
  std::string probe_explain_snapshot;
  std::string semi_reduction_description;
  std::string dynamic_filter_description;
  PipelineJoinHashIndex hash_index;
  std::optional<TileView> build_tile;
  std::optional<ooc::TupleDataCollection> build_tuples;
  std::vector<const uint8_t*> build_tuple_ptrs;
  // K18a `ColocatedSaltedBlockTable` over `build_tuples`: tagged directory
  // plus a 64 B-aligned inline-key record slab indexed by build row (layout
  // in `JitHtProbeStage::TupleTable`). Both buffers are charged to
  // `resident_grant_cache` (`charged_bytes`); a denied reservation keeps the
  // tuple index unbuilt so the build falls back to the row/Grace paths.
  struct TupleHashTable {
    struct alignas(64) Line {
      unsigned char bytes[64];
    };
    using Jit = JitHtProbeStage;
    // P3-1a per-key inline slab form (`key_word[k]` is the record word index).
    enum class KeyKind : uint8_t { kNone = 0, kInt64 = 1, kSlice = 2 };
    std::unique_ptr<uint64_t[]> dir;
    std::unique_ptr<Line[]> slab;
    size_t buckets{0};
    size_t rows{0};
    uint32_t stride{0};
    // Total inline words: `int_words` leading INT64/DATE/TIME words, then
    // `2 * slice keys` zero-padded 16 B binary VARCHAR `StringSlice` words.
    // `stride == TupleRecordStride(key_words)`; pure-INT64 tables carry no
    // slice words.
    uint32_t key_words{0};
    uint32_t int_words{0};
    // Every key column is inline, so probes may compare the record alone.
    bool all_keys_inline{false};
    std::array<KeyKind, JitHtProbeStage::kMaxCompositeKeys> key_kind{};
    std::array<uint8_t, JitHtProbeStage::kMaxCompositeKeys> key_word{};
    size_t charged_bytes{0};
    [[nodiscard]] static size_t Bytes(size_t buckets, size_t rows,
                                      uint32_t stride) noexcept {
      return buckets * sizeof(uint64_t) +
             ((rows * stride + sizeof(Line) - 1) / sizeof(Line)) * sizeof(Line);
    }
    [[nodiscard]] bool Empty() const noexcept { return dir == nullptr; }
    [[nodiscard]] size_t Mask() const noexcept { return buckets - 1; }
    [[nodiscard]] uint8_t* Rec(uint32_t rid) const noexcept {
      return reinterpret_cast<uint8_t*>(slab.get()) +
             static_cast<size_t>(rid) * stride;
    }
    // Salt-filtered chain head for hash `h` (`kTupleNil` on a tag miss).
    [[nodiscard]] uint32_t Head(uint64_t h) const noexcept {
      return Jit::TupleDirHead(dir[HashSpec::Bucket(h, Mask())],
                               HashSpec::Salt16(h));
    }
    [[nodiscard]] uint32_t RawHead(size_t bucket) const noexcept {
      return static_cast<uint32_t>(dir[bucket]);
    }
    [[nodiscard]] uint32_t Next(uint32_t rid) const noexcept {
      return Jit::TupleRecNext(Rec(rid));
    }
    [[nodiscard]] uint16_t Salt(uint32_t rid) const noexcept {
      return Jit::TupleRecSalt(Rec(rid));
    }
    [[nodiscard]] uint32_t SliceWords() const noexcept {
      return key_words - int_words;
    }
    [[nodiscard]] Jit::TupleTable View() const noexcept {
      return {dir.get(), Rec(0), Mask(), stride, int_words, SliceWords()};
    }
  };
  TupleHashTable tuple_table;
  std::vector<size_t> tuple_build_keys;
  std::vector<size_t> tuple_probe_keys;
  bool tuple_index_ready{false};
  bool tuple_keys_unique{false};
  [[nodiscard]] bool HasUniqueBuildKeys() const noexcept;
  [[nodiscard]] bool ExtractBuildRowValues(size_t row_idx,
                                           std::span<const slot_t> build_cols,
                                           std::vector<Value>* out) const;
  OocHashJoinSpec spec;
  // Bound once before execution. Ordinary probes, fused consumers and
  // partition replay share the same output contract.
  JoinOutputLayout output_layout;
  bool TryBindTupleResidual(const Expression& predicate, const Schema& schema);
  struct TupleResidual;
  std::shared_ptr<const TupleResidual> tuple_residual;
  // C7: optional dictionary-code join index over resident single-key
  // VARCHAR/BYTES builds (<= 4096 distinct keys), enabling O(1) direct code
  // compare or BuildPaxDictCodeRemap on TileEncoding::kDict probes.
  struct DictCodeJoinIndex;
  struct DictJoinRemapCache;
  struct CompositeDictIndex;
  std::shared_ptr<const DictCodeJoinIndex> dict_join_index;
  std::shared_ptr<const CompositeDictIndex> composite_dict_index;
  // Indexed by chain head. Reserving the optional counts must never
  // displace the resident join itself.
  std::vector<uint32_t> match_counts;
  uint32_t root_fanout_bits{4};
  // Immutable writer identity is copied into each new activation. The
  // executor publishes the local table only after the worker barrier and
  // successful Finalize. A later wave observes it through the scheduler join.
  struct Publication {
    LambHashBuild build;
    size_t writer{};
  };
  std::optional<Publication> publication{};
  std::optional<LambValue> published_ready{};
  bool finalized{false};
  bool spilled{false};
  bool hybrid_p0_resident{false};
  bool used_hybrid_p0{false};
  bool any_null_safe{false};
  bool build_has_null_key{false};
  bool semi_intake_completed{false};
  bool semi_probe_rescan{false};
  bool semi_reduction_active{false};
  bool dynamic_filter_published{false};
  std::weak_ptr<const RuntimeFilterGroup> published_runtime_filter;
  bool small_build_runtime_filter{false};
  mutable bool probe_opened{false};
  PipelineJoinHashIndex::KeyMode key_mode{
      PipelineJoinHashIndex::KeyMode::kBytes};
  ValueType int_key_type{ValueType::kInt64};
  struct SurrogateDimTable {
    enum class Width : uint8_t { kU8 = 1, kU16 = 2, kU32 = 4 };
    SurrogateDimTable() = default;
    SurrogateDimTable(const SurrogateDimTable&) = delete;
    SurrogateDimTable& operator=(const SurrogateDimTable&) = delete;
    SurrogateDimTable(SurrogateDimTable&&) = delete;
    SurrogateDimTable& operator=(SurrogateDimTable&&) = delete;
    ~SurrogateDimTable();
    std::vector<Row> dict;
    size_t distinct_count{0};
    uint32_t null_pad_id{0};
    bool has_null_pad{false};
    Width width{Width::kU8};
    std::vector<uint8_t> ids_u8;
    std::vector<uint16_t> ids_u16;
    std::vector<uint32_t> ids_u32;
    size_t charged_bytes{0};
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
    [[nodiscard]] size_t DomainSize() const noexcept {
      return distinct_count + (has_null_pad ? 1U : 0U);
    }
    [[nodiscard]] uint32_t IdForBuildRow(size_t row_idx) const noexcept;
    [[nodiscard]] const Row& ValueForId(uint32_t id) const noexcept {
      return dict[id];
    }
  };
  std::shared_ptr<const SurrogateDimTable> surrogate_dim;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> resident_guard;
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> resident_grant_cache;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> semi_domain_guard;
  std::optional<QueryMemoryGrant::LocalBatchCache> semi_domain_grant_cache;
  mutable std::mutex materialize_mu;
  struct SafeKeyOverflowRecord {
    size_t guard_index{0};
    Row row;
    Status error{Status::kSuccess};
  };
  mutable std::mutex safe_key_overflow_mu;
  std::atomic<bool> build_safe_key_overflow_seen{false};
  std::vector<SafeKeyOverflowRecord> build_safe_key_overflows;
  // A gather row must never alias the NULL extension marker. The tuple
  // build also stages 32-bit bucket IDs for bit_ceil(2 * rows) buckets.
  static constexpr bool FitsGather(uint64_t rows) noexcept {
    return rows <= kNullRowIndex;
  }
  static constexpr bool FitsTupleIndex(uint64_t rows) noexcept {
    return rows <= (uint64_t{1} << 31);
  }
  [[nodiscard]] size_t BuildRowCount() const noexcept {
    if (!build_rows.empty()) {
      return build_rows.size();
    }
    if (build_tile.has_value()) {
      return build_tile->Size();
    }
    if (build_tuples.has_value()) {
      return build_tuples->RowCount();
    }
    return 0;
  }
  static constexpr size_t kMinColumnarBuildBudgetBytes = size_t{2} << 20;
  static constexpr size_t kDefaultColumnarBuildBytes = size_t{256} << 20;
  // Byte cap for materializing an optional columnar build tile from
  // `build_rows`, derived from the operator's live budget and already-charged
  // `used_bytes`. Returns `kDefaultColumnarBuildBytes` when `budget_bytes == 0`
  // (unbounded/test callers).
  [[nodiscard]] static constexpr size_t ColumnarBuildCapBytes(
      size_t budget_bytes, size_t used_bytes = 0) noexcept {
    if (budget_bytes == 0) {
      return kDefaultColumnarBuildBytes;
    }
    if (budget_bytes < kMinColumnarBuildBudgetBytes ||
        used_bytes >= budget_bytes) {
      return 0;
    }
    return std::min(budget_bytes / 4U, budget_bytes - used_bytes);
  }
  void ReleaseResidentMemory() noexcept;
};

class OocSemiProbeIntakeSink final : public PipelineSink {
 public:
  explicit OocSemiProbeIntakeSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                                  std::string label = "SemiProbeIntakeSink");
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  OocSemiProbeIntakeSink(const OocSemiProbeIntakeSink&) = delete;
  OocSemiProbeIntakeSink& operator=(const OocSemiProbeIntakeSink&) = delete;
  OocSemiProbeIntakeSink(OocSemiProbeIntakeSink&&) = delete;
  OocSemiProbeIntakeSink& operator=(OocSemiProbeIntakeSink&&) = delete;
  ~OocSemiProbeIntakeSink() override;
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerState {
    std::unique_ptr<PipelineJoinHashIndex> domain;
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
    size_t domain_bytes{0};
    size_t domain_keys{0};
    size_t op_credit_bytes{0};
    size_t last_reported_peak_bytes{0};
    bool domain_capped{false};
    bool semi_rf_ok{false};
    ValueType semi_rf_type{ValueType::kNull};
    std::vector<int64_t> semi_rf_keys;
    size_t semi_rf_reserved_bytes{0};
    bool semi_rf_overflow{false};
    std::string key_scratch;
  };
  void CapWorkerState(WorkerState& w) noexcept;
  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  size_t budget_bytes_{0};
  size_t domain_cap_bytes_{0};
  size_t max_domain_keys_{size_t{1} << 20};
  size_t worker_count_{1};
  std::atomic<bool> any_capped_{false};
  std::atomic<size_t> shared_domain_bytes_{0};
  std::vector<WorkerState> workers_;
  std::mutex consume_mu_;
};

class OocHashBuildSink final : public PipelineSink {
 public:
  explicit OocHashBuildSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                            std::string label = "HashBuildSink");
  OocHashBuildSink(const OocHashBuildSink&) = delete;
  OocHashBuildSink& operator=(const OocHashBuildSink&) = delete;
  OocHashBuildSink(OocHashBuildSink&&) = delete;
  OocHashBuildSink& operator=(OocHashBuildSink&&) = delete;
  ~OocHashBuildSink() override;
  [[nodiscard]] const OocHashJoinContext* State() const {
    return join_ctx_.get();
  }
  [[nodiscard]] std::shared_ptr<OocHashJoinContext> MutableState() const {
    return join_ctx_;
  }
  Status Publish(LambValue done);
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return join_ctx_ != nullptr && (!join_ctx_->semi_intake_completed ||
                                    join_ctx_->semi_probe_domain != nullptr);
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  void ApplyPartitionCountHint(size_t parts) noexcept override;
  void SetBypassOptionalFilter(bool bypass) noexcept override;
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override {
    if (join_ctx_ != nullptr &&
        (label_ == "HashBuild" || label_ == "HashBuildLeft")) {
      return join_ctx_->spec.build_left ? "HashBuildLeft" : "HashBuild";
    }
    return label_;
  }

 public:
  struct SwcJitCache;
  // Tracks whether all non-empty build tiles came from one single kDict
  // dictionary (enabling C7 kDirectCodeCompare on self/CTE joins).
  struct BuildDictSnapshot {
    enum class State : uint8_t { kEmpty = 0, kSingleDict = 1, kMixed = 2 };
    State state{State::kEmpty};
    uint64_t dict_id{0};
    uint64_t dict_gen{0};
    uint32_t dict_size{0};
    uint8_t code_bytes{0};
    Collation collation{Collation::kNone};
    ValueType value_type{ValueType::kNull};
    std::vector<std::string> entries;
    size_t entries_charged_bytes{0};
  };

 private:
  using BucketBatch = std::vector<std::pair<Row, RowPosition>>;
  struct alignas(64) WorkerState {
    GraceBloom grace_bloom;
    std::vector<Row> build_rows;
    std::vector<RowPosition> build_positions;
    std::vector<TileView> build_tiles;
    size_t build_tile_rows{0};
    std::optional<ooc::TupleDataCollection> build_tuples;
    BuildDictSnapshot build_dict;
    std::vector<uint8_t> build_key_ci;
    uint64_t build_total_rows{0};
    uint64_t total_build_bytes{0};
    uint64_t semi_build_rows{0};
    uint64_t semi_build_rows_kept{0};
    uint64_t semi_duplicate_keys_pruned{0};
    bool build_has_null_key{false};
    bool columnar_mode{false};
    bool tuple_mode{false};
    bool columnar_disabled{false};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    size_t mem_bytes{0};
    ooc::PartitionAccount partition;
    size_t last_reported_peak_bytes{0};
    bool initialized{false};
    std::unique_ptr<QueryMemoryGrant::LocalBatchCache> grant_cache;
    std::vector<std::unique_ptr<SpillSegmentWriter>> bucket_writers;
    std::vector<BucketBatch> bucket_batches;
    std::vector<size_t> bucket_batch_bytes;
    std::vector<GraceTileStage> bucket_tile_stages;
    std::vector<uint64_t> bucket_row_counts;
    std::vector<uint64_t> bucket_est_bytes;
    size_t bucket_total_batch_bytes{0};
    std::string key_scratch;
    std::string codec_scratch;
    std::unique_ptr<SwcJitCache> swc_jit;
  };
  void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
  [[nodiscard]] bool CanGrowBudget(const PipelineContext* ctx,
                                   size_t cur_budget) const noexcept;
  [[nodiscard]] size_t TryGrowBudget(PipelineContext* ctx, size_t needed_total,
                                     size_t alloc_bytes) noexcept;
  [[nodiscard]] bool EnsureWorkerBudget(PipelineContext* ctx, WorkerState* w,
                                        size_t cur_mem, size_t add_bytes,
                                        size_t idx_bytes, size_t alloc_bytes,
                                        size_t* effective_budget) noexcept;
  [[nodiscard]] Status TransitionToSpill(PipelineContext* ctx,
                                         bool allow_hybrid_p0 = true);
  [[nodiscard]] Status SpillHybridPartitionZero(PipelineContext* ctx);
  [[nodiscard]] Status TransitionWorkerToSpill(PipelineContext* ctx,
                                               WorkerState* w);
  [[nodiscard]] Status ConsumeSerial(PipelineContext* ctx,
                                     const TileView& input);
  [[nodiscard]] Status ConsumeWorker(PipelineContext* ctx, WorkerState* w,
                                     const TileView& input);
  [[nodiscard]] Status MergeWorkersIntoContext(PipelineContext* ctx);
  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::atomic<size_t> budget_bytes_{0};
  std::mutex budget_grow_mu_;
  size_t worker_count_{1};
  size_t mem_bytes_{0};
  ooc::PartitionBudget partition_budget_;
  size_t last_reported_peak_bytes_{0};
  ooc::PartitionState partition_;
  bool hybrid_p0_active_{false};
  size_t hybrid_p0_budget_bytes_{0};
  bool combined_{false};
  std::vector<WorkerState> workers_;
  std::vector<std::unique_ptr<SpillSegmentWriter>> bucket_writers_;
  std::vector<BucketBatch> bucket_batches_;
  std::vector<size_t> bucket_batch_bytes_;
  std::vector<GraceTileStage> bucket_tile_stages_;
  std::vector<uint64_t> bucket_row_counts_;
  std::vector<uint64_t> bucket_est_bytes_;
  size_t bucket_total_batch_bytes_{0};
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> spill_grant_cache_;
  std::string key_scratch_;
  std::string codec_scratch_;
  std::unique_ptr<SwcJitCache> swc_jit_;
  std::unique_ptr<PipelineJoinHashIndex> semi_seen_keys_;
  size_t semi_seen_bytes_{0};
  bool semi_seen_capped_{false};
  BuildDictSnapshot build_dict_;
};

class OocTransferFilterBuildSink final : public PipelineSink {
 public:
  OocTransferFilterBuildSink(std::vector<slot_t> src_key_slots,
                             std::vector<ValueType> key_types,
                             std::string label = "RptTransferBuild",
                             std::vector<size_t> key_est_ndv = {},
                             size_t src_est_rows = 0,
                             bool allow_dynamic_bypass = true);
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  OocTransferFilterBuildSink(const OocTransferFilterBuildSink&) = delete;
  OocTransferFilterBuildSink& operator=(const OocTransferFilterBuildSink&) =
      delete;
  OocTransferFilterBuildSink(OocTransferFilterBuildSink&&) = delete;
  OocTransferFilterBuildSink& operator=(OocTransferFilterBuildSink&&) = delete;
  ~OocTransferFilterBuildSink() override;
  void AddTarget(std::shared_ptr<PipelineSource> target,
                 std::vector<slot_t> slots);
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] uint64_t RowsConsumed() const noexcept {
    return rows_consumed_;
  }
  [[nodiscard]] size_t KeysPublished() const noexcept {
    return keys_published_;
  }
  [[nodiscard]] size_t TargetsAttached() const noexcept {
    return targets_attached_;
  }
  [[nodiscard]] const std::string& FilterDescription() const noexcept {
    return filter_description_;
  }
  [[nodiscard]] size_t BloomMaxBytes(size_t col) const noexcept {
    return col < column_metas_.size() ? column_metas_[col].bloom_max_bytes : 0;
  }
  [[nodiscard]] size_t TupleBloomMaxBytes() const noexcept {
    return tuple_bloom_max_bytes_;
  }

 private:
  struct ColumnMeta {
    slot_t src_slot{0};
    ValueType type{ValueType::kNull};
    bool initial_compatible{true};
    size_t est_ndv{0};
    size_t bloom_expected_keys{0};
    size_t bloom_max_bytes{0};
  };
  struct WorkerColumnState {
    bool compatible{true};
    bool saw_null{false};
    bool int_overflowed{false};
    bool str_overflowed{false};
    bool bloom_failed{false};
    bool has_minmax{false};
    int64_t lo{0};
    int64_t hi{0};
    std::vector<int64_t> int_keys;
    std::unordered_set<std::string> str_keys;
    std::unique_ptr<BlockedBloomRuntimeFilter> bloom;
    size_t int_key_cap{RuntimeFilterBuilder::kMaxTrackedKeys};
  };
  struct alignas(64) WorkerState {
    std::vector<WorkerColumnState> columns;
    bool tuple_compatible{false};
    bool tuple_saw_null{false};
    bool tuple_overflowed{false};
    bool tuple_bloom_failed{false};
    std::unordered_set<std::string> tuple_keys;
    std::unique_ptr<BlockedBloomRuntimeFilter> tuple_bloom;
    std::string tuple_scratch;
    uint64_t rows_consumed{0};
    size_t mem_bytes{0};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    bool initialized{false};
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
  };
  void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
  void ReleaseWorkerExactMem(WorkerState* w, size_t bytes) noexcept;
  void DemoteColumnIntToBloom(PipelineContext* ctx, WorkerState* w,
                              size_t col_idx, WorkerColumnState* col) noexcept;
  void DemoteColumnStrToBloom(PipelineContext* ctx, WorkerState* w,
                              size_t col_idx, WorkerColumnState* col) noexcept;
  void DemoteTupleToBloom(PipelineContext* ctx, WorkerState* w) noexcept;
  void SpillWorkerExactSets(PipelineContext* ctx, WorkerState* w) noexcept;
  static void ClearWorkerState(WorkerState* w) noexcept;
  [[nodiscard]] static bool ReserveWorkerBytes(WorkerState* w,
                                               size_t add_bytes);
  std::vector<slot_t> src_key_slots_;
  std::vector<ValueType> key_types_;
  std::string label_;
  std::vector<size_t> key_est_ndv_;
  size_t src_est_rows_{0};
  bool allow_dynamic_bypass_{true};
  struct Target {
    std::shared_ptr<PipelineSource> source;
    std::vector<slot_t> slots;
  };
  std::vector<Target> targets_;
  std::vector<ColumnMeta> column_metas_;
  std::vector<WorkerState> workers_;
  bool track_tuple_{false};
  bool combined_{false};
  size_t worker_count_{1};
  size_t budget_bytes_{0};
  size_t tuple_expected_keys_{0};
  size_t tuple_bloom_max_bytes_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  uint64_t rows_consumed_{0};
  size_t keys_published_{0};
  size_t targets_attached_{0};
  std::string filter_description_;
};

class OocDhjExpandSource;

class OocAdaptiveHashProbeSource final : public PipelineSource {
 public:
  struct ActiveProbeRowState {
    bool active{false};
    bool matched_any{false};
    bool has_non_safe_null{false};
    bool residual_unknown{false};
    uint64_t gidx{0};
    int64_t probe_ordinal{0};
    size_t next_entry{PipelineJoinHashIndex::kNil};
    Row row;
    RowPosition pos;
    void Reset() {
      active = false;
      matched_any = false;
      has_non_safe_null = false;
      residual_unknown = false;
      gidx = 0;
      probe_ordinal = 0;
      next_entry = PipelineJoinHashIndex::kNil;
      row = Row();
      pos = RowPosition();
    }
  };
  OocAdaptiveHashProbeSource(
      std::shared_ptr<OocHashJoinContext> join_ctx,
      std::shared_ptr<PipelineSource> probe_source,
      std::vector<std::shared_ptr<PipelineOperator>> probe_ops,
      std::string label = "HashJoin",
      std::optional<LambValue> required_ready = {});
  [[nodiscard]] const OocHashJoinContext* State() const {
    return join_ctx_.get();
  }
  [[nodiscard]] std::shared_ptr<OocHashJoinContext> MutableState() const {
    return join_ctx_;
  }
  [[nodiscard]] std::optional<LambValue> RequiredReady() const {
    return required_ready_;
  }
  [[nodiscard]] const PipelineSource* ProbeInput() const {
    return probe_source_.get();
  }
  [[nodiscard]] std::shared_ptr<PipelineSource> ProbeSourcePtr()
      const noexcept {
    return probe_source_;
  }
  [[nodiscard]] const std::vector<std::shared_ptr<PipelineOperator>>& ProbeOps()
      const noexcept {
    return probe_ops_;
  }
  [[nodiscard]] bool HasIdEmission() const noexcept {
    return emit_build_row_ids_ || emit_surrogate_ids_;
  }
  // L1a sealed equi-inner build-side flip (only before build/probe start and
  // before any runtime filter is published; detaches stale DF/RPT bindings on
  // flip while keeping GroupJoinFuse/SurrogateDim/residuals fail-closed).
  bool FlipSealedEquiInnerBuildSide(
      std::shared_ptr<PipelineSource>& build_src,
      std::vector<std::shared_ptr<PipelineOperator>>& build_ops);
  void EnableSurrogateIdEmission(bool enable) noexcept {
    emit_surrogate_ids_ = enable;
  }
  void EnableBuildRowIdEmission(bool enable) noexcept {
    emit_build_row_ids_ = enable;
  }
  [[nodiscard]] bool HasParallelWorkers() const noexcept {
    return !parallel_workers_.empty();
  }
  [[nodiscard]] std::span<const uint32_t> LastBatchSurrogateIds(
      size_t worker_id) const noexcept;
  OocAdaptiveHashProbeSource(const OocAdaptiveHashProbeSource&) = delete;
  OocAdaptiveHashProbeSource& operator=(const OocAdaptiveHashProbeSource&) =
      delete;
  OocAdaptiveHashProbeSource(OocAdaptiveHashProbeSource&&) = delete;
  OocAdaptiveHashProbeSource& operator=(OocAdaptiveHashProbeSource&&) = delete;
  ~OocAdaptiveHashProbeSource() override;
  StatusOr<bool> PrepareMultiplicity(PipelineContext* ctx) override;
  StatusOr<bool> PullTile(PipelineContext* ctx, std::optional<size_t> worker,
                          TileArena& arena, TileView* out, size_t limit,
                          PipelineWeights* weights) override;
  bool BindOutputColumns(const std::vector<size_t>& slots,
                         size_t input_width) override;
  [[nodiscard]] bool EmitsUncollatedVarchar(
      slot_t slot) const noexcept override {
    if (!join_ctx_ || emit_surrogate_ids_ || emit_build_row_ids_) return false;
    const auto& spec = join_ctx_->spec;
    size_t logical = slot;
    if (!join_ctx_->output_layout.slots.empty()) {
      if (slot >= join_ctx_->output_layout.slots.size()) return false;
      logical = join_ctx_->output_layout.slots[slot];
    }
    const bool pair_out =
        spec.kind == JoinKind::kInner || spec.kind == JoinKind::kLeftOuter ||
        spec.kind == JoinKind::kRightOuter || spec.kind == JoinKind::kFullOuter;
    const bool left_only =
        spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti ||
        spec.kind == JoinKind::kNullAwareAnti || spec.kind == JoinKind::kMark;
    if (!pair_out && !left_only) return false;
    const size_t lw = spec.left_schema.ColumnCount();
    const bool from_left = logical < lw;
    if (!from_left && !pair_out) return false;
    const size_t side_slot = from_left ? logical : (logical - lw);
    const Schema& side_schema =
        from_left ? spec.left_schema : spec.right_schema;
    if (side_slot >= side_schema.ColumnCount()) return false;
    const Column& col = side_schema.GetColumn(static_cast<slot_t>(side_slot));
    if (col.Type() != ValueType::kVarChar || col.GetCollation() != 0) {
      return false;
    }
    const bool from_probe = from_left ? !spec.build_left : spec.build_left;
    if (from_probe) {
      if (!probe_source_ || !probe_source_->EmitsUncollatedVarchar(
                                static_cast<slot_t>(side_slot))) {
        return false;
      }
      return std::ranges::all_of(probe_ops_, [](const auto& op) {
        return op != nullptr && !op->BlocksRuntimeFilterPushdown();
      });
    }
    if (join_ctx_->finalized && !join_ctx_->spilled) {
      if (join_ctx_->BuildRowCount() == 0) return true;
      if (join_ctx_->build_tuples.has_value() &&
          join_ctx_->build_rows.empty() && !join_ctx_->build_tile.has_value()) {
        const auto& layout = join_ctx_->build_tuples->Layout();
        return side_slot < layout.ColumnCount() &&
               (layout.TypeAt(side_slot) == ValueType::kVarChar ||
                layout.TypeAt(side_slot) == ValueType::kNull);
      }
      if (join_ctx_->build_tile.has_value() &&
          side_slot < join_ctx_->build_tile->ColumnCount()) {
        const TileColumnView& bc =
            join_ctx_->build_tile->Col(static_cast<slot_t>(side_slot));
        if (bc.IsAllNull() ||
            (bc.logical_type == ValueType::kNull && !bc.is_heterogeneous)) {
          return true;
        }
        return bc.logical_type == ValueType::kVarChar && !bc.is_json &&
               !bc.is_heterogeneous && !bc.has_mixed_collation &&
               bc.collation == Collation::kNone &&
               bc.encoding != TileEncoding::kRowRef &&
               bc.phys_type.kind == PhysTypeKind::kSlice16;
      }
    }
    if (auto bs = join_ctx_->build_source_weak.lock()) {
      return bs->EmitsUncollatedVarchar(static_cast<slot_t>(side_slot)) &&
             std::ranges::all_of(
                 join_ctx_->build_ops_explain, [](const auto& ref) {
                   auto op = ref.op.lock();
                   return op != nullptr && !op->BlocksRuntimeFilterPushdown();
                 });
    }
    return false;
  }
  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override;
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void EnableSingleStepStarChain() noexcept { allow_single_step_star_ = true; }
  [[nodiscard]] bool HasStarProbeChain() const noexcept {
    return star_chain_ != nullptr;
  }
  using StarLeafConsumer = std::function<StatusOr<std::optional<size_t>>(
      const OocGroupAggSink::StarProbeLeafView&, std::span<uint64_t>,
      std::span<uint64_t>)>;
  StatusOr<bool> TryPullStarProbeForConsumer(
      PipelineContext* ctx, std::optional<size_t> worker, TileArena& arena,
      TileView* out, size_t max_rows, const StarLeafConsumer& consumer,
      bool* consumed_out, size_t* matched_rows_out);
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;
  StatusOr<bool> ReadProbeTile(PipelineContext* ctx, TileArena& arena,
                               TileView* out, size_t max_rows,
                               PipelineWeights* weights = nullptr);
  StatusOr<bool> ReadProbeTileParallel(PipelineContext* ctx, size_t worker_id,
                                       TileArena& arena, TileView* out,
                                       size_t max_rows,
                                       PipelineWeights* weights);
  StatusOr<bool> FinishOutput(StatusOr<bool> result, TileView* out) const;
  void ClearSurrogateIds(std::optional<size_t> worker) noexcept;
  struct GraceSidePayload;
  struct PendingJoinPair {
    std::vector<SpillSegmentId> build_segs;
    uint64_t build_rows{0};
    uint64_t build_bytes{0};
    uint64_t build_parent_bytes{0};
    std::vector<SpillSegmentId> probe_segs;
    uint64_t probe_rows{0};
    uint64_t probe_bytes{0};
    uint32_t depth{0};
    uint32_t bit_offset{0};
    // R19-3: root bucket payload side segment shared by every descendant
    // partition (null when the pair carries full-width build rows).
    std::shared_ptr<GraceSidePayload> side;
  };
  struct GracePartitionCursor;
  // A sealed pair and its recursive descendants have one logical owner.
  // The cursor borrows the cache and must be destroyed first.
  struct GraceWork {
    std::optional<QueryMemoryGrant::LocalBatchCache> cache;
    std::vector<PendingJoinPair> pending;
    std::unique_ptr<GracePartitionCursor> cursor;
    size_t shares{1};
  };
  StatusOr<bool> PullGrace(PipelineContext* ctx, GraceWork& work,
                           TileArena& arena, TileView* out, size_t max_rows,
                           std::vector<int64_t>* out_ordinals = nullptr,
                           OocHashProbeStats* probe_stats = nullptr);

  struct HybridGraceProbeState;
  struct ParallelProbeWorkerState;
  struct StarProbeChain;
  bool TryBuildStarProbeChain(PipelineContext* ctx, bool parallel);
  bool TryBuildDhjChain(PipelineContext* ctx,
                        OocAdaptiveHashProbeSource** innermost_out = nullptr);
  StatusOr<bool> PullStarProbeTile(PipelineContext* ctx,
                                   std::optional<size_t> worker,
                                   TileArena& arena, TileView* out,
                                   size_t max_rows,
                                   const StarLeafConsumer* consumer = nullptr,
                                   bool* consumed_out = nullptr,
                                   size_t* matched_rows_out = nullptr);
  [[nodiscard]] Status PullNextProbeTile(PipelineContext* ctx, TileArena& arena,
                                         TileView* out);
  [[nodiscard]] size_t ComputeGracePartitionWorkers(
      PipelineContext* ctx, size_t max_workers, size_t active_buckets) const;
  [[nodiscard]] Status OpenProbeSourceParallelForGrace(PipelineContext* ctx,
                                                       size_t part_workers);
  [[nodiscard]] Status OpenHybridGraceProbe(PipelineContext* ctx);
  [[nodiscard]] Status OpenHybridGraceProbeParallel(PipelineContext* ctx,
                                                    size_t part_workers);
  [[nodiscard]] StatusOr<bool> ReadHybridGraceParallel(PipelineContext* ctx,
                                                       size_t worker_id,
                                                       TileArena& arena,
                                                       TileView* out,
                                                       size_t max_rows);
  [[nodiscard]] Status FinishHybridGracePartitioning(PipelineContext* ctx);
  [[nodiscard]] Status PrepareGracePartitions(PipelineContext* ctx);
  [[nodiscard]] Status PrepareGracePartitionsParallel(PipelineContext* ctx,
                                                      size_t part_workers);
  [[nodiscard]] Status PrepareOrderedGraceOutput(PipelineContext* ctx);
  [[nodiscard]] Status OpenNextPartitionPair(
      PipelineContext* ctx, GraceWork& work, PendingJoinPair pair,
      OocHashProbeStats* probe_stats = nullptr);
  void CleanupGracePairs(GraceWork& work) noexcept;
  void CleanupGraceQueue() noexcept;
  [[nodiscard]] bool ClaimNextGracePair(GraceWork& work) noexcept;
  bool Published() const noexcept;
  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::optional<LambValue> required_ready_;
  std::shared_ptr<PipelineSource> probe_source_;
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops_;
  std::optional<JitBatchKernel> probe_ops_kernel_;
  std::string label_;
  bool opened_{false};
  bool probe_stream_opened_{false};
  bool probe_eof_{false};
  bool drain_unmatched_build_{false};
  bool parallel_drain_unmatched_{false};
  // P3-1b: `JitHtProbeStage::kTupleSlice` tuple probes enabled, read once per
  // `Open()` / `OpenParallel()` (never per probe batch).
  bool tuple_slice_jit_{false};
  bool emit_surrogate_ids_{false};
  bool emit_build_row_ids_{false};
  std::atomic<size_t> parallel_remaining_probe_workers_{0};
  std::atomic<bool> parallel_probe_early_stop_{false};
  size_t unmatched_build_idx_{0};
  TileArena active_probe_arena_{nullptr,
                                TileArenaBilling::kExternallyAccounted};
  TileView active_probe_tile_;
  size_t active_probe_row_{0};
  size_t batch_chain_cursor_{PipelineJoinHashIndex::kNil};
  std::vector<uint32_t> probe_match_indices_;
  std::vector<uint32_t> build_match_indices_;
  std::vector<uint64_t> tuple_probe_hashes_;
  std::vector<uint8_t> tuple_probe_has_null_;
  std::vector<const uint8_t*> tuple_probe_bptrs_;
  bool tuple_probe_hashes_valid_{false};
  std::unique_ptr<OocHashJoinContext::DictJoinRemapCache> dict_remap_cache_;
  std::vector<uint32_t> serial_surrogate_ids_;
  ActiveProbeRowState active_probe_state_;
  std::string key_scratch_;
  struct GraceReloadGate {
    std::mutex mu;
    std::condition_variable cv;
    size_t active_slices{0};
    uint64_t release_epoch{0};

    [[nodiscard]] uint64_t Epoch() noexcept {
      std::scoped_lock lock(mu);
      return release_epoch;
    }
    void Acquire() noexcept {
      std::scoped_lock lock(mu);
      ++active_slices;
    }
    void Release() noexcept {
      {
        std::scoped_lock lock(mu);
        if (active_slices > 0) --active_slices;
        ++release_epoch;
      }
      cv.notify_all();
    }
    [[nodiscard]] bool WaitIfActive(uint64_t* observed_epoch) {
      std::unique_lock lock(mu);
      if (active_slices == 0) return false;
      const uint64_t target =
          observed_epoch != nullptr ? *observed_epoch : release_epoch;
      if (release_epoch == target) {
        cv.wait_for(lock, std::chrono::milliseconds(5), [&] {
          return release_epoch != target || active_slices == 0;
        });
      }
      if (observed_epoch != nullptr) *observed_epoch = release_epoch;
      return true;
    }
  };
  Status PublishGrace(PipelineContext* ctx);
  std::mutex grace_producer_mu_;
  std::atomic<bool> grace_published_{false};
  bool grace_hybrid_parallel_{false};
  Status grace_error_{Status::kSuccess};
  GraceReloadGate grace_reload_gate_;
  std::vector<PendingJoinPair> grace_shared_queue_;
  std::atomic<size_t> grace_shared_next_{0};
  GraceWork grace_;
  std::unique_ptr<ExternalSorter> probe_order_sorter_;
  bool ordered_grace_prepared_{false};
  std::unique_ptr<HybridGraceProbeState> hybrid_state_;
  std::unique_ptr<StarProbeChain> star_chain_;
  std::shared_ptr<OocDhjExpandSource> dhj_chain_;
  std::vector<size_t> dhj_output_slots_;
  bool allow_single_step_star_{false};
  std::vector<std::unique_ptr<ParallelProbeWorkerState>> parallel_workers_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
};

// Phase 5 (5-2a): Diamond Hardened Joins (DHJ).
// Splits an equi-inner hash join (probe ⋈ build) around a downstream inner
// LookupJoin (probe ⋈ lookup): OocDhjLookupSource probes the resident build
// index to drop non-matching probe rows and emits a single match-chain head
// reference (__dhj_ref) before LookupJoin runs, and OocDhjExpandSource replays
// the full match chain after LookupJoin to emit [probe, build, lookup].
// Non-resident / spilled / non-tuple / non-int64 rows pass kDhjFallbackRef
// (-1) and are joined through OocAdaptiveHashProbeSource at EOF.
inline constexpr int64_t kDhjFallbackRef = -1;
inline constexpr const char* kDhjRefColName = "__dhj_ref";

struct OocDhjState {
  OocDhjState(std::shared_ptr<OocHashJoinContext> ctx_in,
              std::optional<LambValue> ready_in, size_t probe_w, size_t build_w,
              size_t lookup_w);
  OocDhjState(const OocDhjState&) = delete;
  OocDhjState& operator=(const OocDhjState&) = delete;
  ~OocDhjState();

  [[nodiscard]] bool Published() const noexcept;

  std::shared_ptr<OocHashJoinContext> join_ctx;
  std::optional<LambValue> required_ready;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> resident_guard;
  size_t probe_width{0};
  size_t build_width{0};
  size_t lookup_width{0};
  std::vector<slot_t> probe_cols;
  std::vector<size_t> tuple_probe_keys;
  std::vector<size_t> inner_output_slots;
  Schema probe_schema;
  bool short_circuit_empty{false};
  bool use_resident_tuple{false};
  bool use_resident_int64{false};
  std::atomic<uint64_t> rows_after_lookup{0};
  std::atomic<uint64_t> rows_before_expand{0};
  std::atomic<uint64_t> rows_expanded{0};
};

class OocDhjLookupSource final : public PipelineSource {
 public:
  OocDhjLookupSource(std::shared_ptr<OocDhjState> state,
                     std::shared_ptr<PipelineSource> probe_source,
                     std::vector<std::shared_ptr<PipelineOperator>> probe_ops,
                     std::string label = "DhjLookup");

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool ProbeSourceOpenAttempted() const noexcept {
    return probe_source_open_attempted_;
  }
  [[nodiscard]] const std::shared_ptr<PipelineSource>& ProbeSource()
      const noexcept {
    return probe_source_;
  }

 private:
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;

  std::shared_ptr<OocDhjState> state_;
  std::shared_ptr<PipelineSource> probe_source_;
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops_;
  std::optional<JitBatchKernel> probe_ops_kernel_;
  std::optional<JitHtProbeStage> flat_heads_jit_;
  std::string label_;
  bool opened_{false};
  bool probe_source_open_attempted_{false};
  bool probe_eof_{false};
  TileArena probe_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView op_scratch_;
  std::vector<uint64_t> hashes_;
  std::vector<uint8_t> has_null_;
  std::vector<uint32_t> keep_sel_;
  std::vector<int64_t> refs_;
};

class OocDhjExpandSource final : public PipelineSource {
 public:
  OocDhjExpandSource(std::shared_ptr<OocDhjState> state,
                     std::shared_ptr<PipelineSource> upstream,
                     Schema probe_schema, Schema build_schema,
                     Schema lookup_schema, std::string label = "DhjExpand",
                     std::vector<size_t> inner_output_slots = {});
  ~OocDhjExpandSource() override;

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool IsOpened() const noexcept { return opened_; }
  [[nodiscard]] size_t InnerOutputWidth() const noexcept;
  [[nodiscard]] std::optional<slot_t> MapOutputSlotToUpstream(
      size_t out_slot) const noexcept;
  [[nodiscard]] std::shared_ptr<PipelineSource> UpstreamSource()
      const noexcept {
    return upstream_;
  }
  [[nodiscard]] const Schema& ProbeSchema() const noexcept {
    return probe_schema_;
  }
  [[nodiscard]] const Schema& LookupSchema() const noexcept {
    return lookup_schema_;
  }
  void ReplaceUpstream(std::shared_ptr<PipelineSource> new_upstream,
                       Schema new_lookup_schema);
  [[nodiscard]] bool InnermostProbeOpenAttempted() const noexcept;

 private:
  void RebuildSlotMaps();
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;
  Status AppendFallbackRow(PipelineContext* ctx, const TileView& up_tile,
                           uint32_t row_idx);
  StatusOr<bool> NextFallbackTile(PipelineContext* ctx, TileArena& arena,
                                  TileView* out, size_t max_rows);

  std::shared_ptr<OocDhjState> state_;
  std::shared_ptr<PipelineSource> upstream_;
  Schema probe_schema_;
  Schema build_schema_;
  Schema lookup_schema_;
  std::string label_;
  std::vector<size_t> inner_output_slots_;
  std::vector<size_t> probe_slot_ids_;
  std::vector<size_t> lookup_slot_ids_;
  std::vector<size_t> needed_build_cols_;
  std::vector<size_t> build_col_remap_;
  std::vector<size_t> fallback_reorder_slots_;
  std::optional<JitEncodedCodecStage> row_ref_gather_codec_;
  bool inner_output_slots_valid_{true};
  bool opened_{false};
  bool upstream_eof_{false};
  bool have_up_tile_{false};
  bool up_use_tuple_{false};
  bool up_use_int64_{false};
  bool draining_fallback_{false};
  TileArena up_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView up_tile_;
  size_t cur_row_{0};
  size_t cur_entry_{PipelineJoinHashIndex::kNil};
  std::vector<uint64_t> hashes_;
  std::vector<uint8_t> has_null_;
  std::vector<uint32_t> up_sel_;
  std::vector<uint32_t> build_sel_;
  std::vector<const uint8_t*> build_ptrs_;
  std::unique_ptr<SpillableStore> fallback_store_;
  std::shared_ptr<OocAdaptiveHashProbeSource> fallback_probe_;
};

class OocWindowSink final : public PipelineSink {
 public:
  explicit OocWindowSink(Schema input_schema, Schema output_schema,
                         std::vector<NamedExpression> outputs,
                         bool preserve_input_order = false,
                         bool spill_capable_plan = false,
                         size_t plan_memory_budget_bytes = 0,
                         bool input_partition_ordered = false);
  OocWindowSink(const OocWindowSink&) = delete;
  OocWindowSink& operator=(const OocWindowSink&) = delete;
  OocWindowSink(OocWindowSink&&) = delete;
  OocWindowSink& operator=(OocWindowSink&&) = delete;
  ~OocWindowSink() override;
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return output_schema_;
  }
  [[nodiscard]] const std::vector<NamedExpression>& Outputs() const noexcept {
    return outputs_;
  }
  [[nodiscard]] bool TryEnableRankingLimit(size_t win_idx, size_t limit);
  [[nodiscard]] std::optional<size_t> RankingLimit() const noexcept {
    return ranking_limit_;
  }
  void SetInputPartitionOrdered(bool ordered) noexcept {
    input_partition_ordered_ = ordered;
  }
  [[nodiscard]] bool InputPartitionOrdered() const noexcept {
    return input_partition_ordered_;
  }
  [[nodiscard]] uint64_t StreamedPartitionCount() const noexcept {
    return runtime_streamed_partitions_->load(std::memory_order_relaxed);
  }
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{256} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::optional<PartitionChainParticipant>
  DescribePartitionChainParticipant(
      const OocHashJoinContext* absorbed_join_ctx = nullptr) const override;
  [[nodiscard]] std::string Describe() const override;
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool Spilled() const noexcept;
  [[nodiscard]] uint64_t PartitionCount() const noexcept {
    return runtime_partitions_->load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t PeakResidentRows() const noexcept {
    return runtime_peak_resident_rows_->load(std::memory_order_relaxed);
  }
  // Spilled hash partitions finished on the tuple path by partition child
  // sinks, and sinks (this one or its partition children) that converted
  // buffered tuples to keyed rows.
  [[nodiscard]] uint64_t TuplePartitionCount() const noexcept {
    return runtime_tuple_partitions_->load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t RowFallbackCount() const noexcept {
    return runtime_row_fallbacks_->load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t ParallelBufferedBytesForTest() const noexcept {
    return parallel_buffered_bytes_.load(std::memory_order_relaxed);
  }
  struct CallSpec {
    size_t output_idx{0};
    // A spilled window source can outlive both the sink and the optimizer.
    std::shared_ptr<const WindowFunctionCallExpression> expr;
  };
  struct SpecGroup {
    std::vector<Expression> partition_by;
    std::vector<WindowOrderTerm> order_by;
    std::vector<slot_t> partition_slots;
    std::vector<slot_t> order_slots;
    std::vector<Expression> computed_keys;
    std::vector<CallSpec> calls;
  };

 private:
  struct RankingTopKState;
  struct RankingTopKWorker;
  struct WindowConsumeWorker;
  Status BuildGroups();
  // Live operator budget, capped by the plan budget.
  [[nodiscard]] size_t LiveBudgetBytes(
      const PipelineContext& ctx) const noexcept;
  // Whether `add` more buffered bytes (on top of `current`) fit the live
  // in-memory budget, growing the operator budget when allowed, and reserving
  // `add` from `cache` when given. Safe to call from consume workers.
  [[nodiscard]] bool TryReserveWindowBytes(
      PipelineContext* ctx, size_t current, size_t add,
      QueryMemoryGrant::LocalBatchCache* cache) const;
  [[nodiscard]] bool SupportsParallelPartitionConsume() const noexcept;
  Status ConsumeParallelWindowTile(PipelineContext* ctx, size_t worker_id,
                                   const TileView& input, bool always_spill);
  Status TransitionWindowWorkerToOoc(PipelineContext* ctx,
                                     WindowConsumeWorker* w,
                                     bool allow_partitions);
  Status CombineWindowWorkers(PipelineContext* ctx);
  [[nodiscard]] std::unique_ptr<RecursivePartitioner> MakeTuplePartitioner(
      PipelineContext* ctx, size_t budget_bytes) const;
  Status StartPartitionSpill(PipelineContext* ctx);
  // Splits all buffered tuples into hash partitions with parallel tasks.
  Status PartitionBufferedTuples(PipelineContext* ctx,
                                 PartitionLeafSet* leaves);
  Status SpillBufferedTuples(PipelineContext* ctx);
  Status AbandonPartitionSpill(PipelineContext* ctx);
  Status WorkerPartitionsToSorter(PipelineContext* ctx, WindowConsumeWorker* w);
  StatusOr<std::shared_ptr<PipelineSource>> MakePartitionSource(
      PipelineContext* ctx, PartitionLeafSet leaves);
  Status AppendKeyedRow(PipelineContext* ctx, Row&& base_row, uint64_t seq,
                        const SpecGroup& group, ExternalSorter* sorter) const;
  Status StartSorterFromBufferedRows(
      PipelineContext* ctx, size_t budget_bytes, bool force_spill,
      std::vector<Row>* rows, size_t* bytes_counter,
      std::unique_ptr<ExternalSorter>* sorter_out);
  Status TransitionStreamTuplesToSorter(PipelineContext* ctx, bool force_spill);
  [[nodiscard]] std::unique_ptr<RankingTopKState> MakeRankingTopKState() const;
  Status TransitionTopKToOoc(PipelineContext* ctx);
  static Status TransitionTopKWorkerToOoc(
      PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
      const SpecGroup& group, RankingTopKWorker* w,
      const std::shared_ptr<std::atomic<bool>>& runtime_spilled);
  static Status ConsumeRankingTopKState(
      PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
      const SpecGroup& grp, const TileView& input, bool always_spill,
      RankingTopKState* st, uint64_t* next_seq, uint64_t seq_step,
      size_t* buffered_bytes, size_t in_mem_budget,
      std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
      const std::function<Status()>& transition_to_ooc,
      const std::function<ExternalSorter*()>& get_sorter,
      const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
      bool* worker_spilled);
  Status ConsumeRankingTopK(PipelineContext* ctx, const TileView& input,
                            bool always_spill);
  StatusOr<std::shared_ptr<PipelineSource>> FinalizeRankingTopK(
      PipelineContext* ctx);
  Status TransitionToOoc(PipelineContext* ctx);
  Status FlushCurrentStreamPartition(PipelineContext* ctx);
  [[nodiscard]] Status MaterializeTuplesToRows();
  StatusOr<std::shared_ptr<PipelineSource>> TryFinalizeTupleWindow(
      PipelineContext* ctx, bool* handled);
  Schema input_schema_;
  Schema output_schema_;
  std::vector<NamedExpression> outputs_;
  bool preserve_input_order_{false};
  bool spill_capable_plan_{false};
  size_t plan_memory_budget_bytes_{0};
  bool input_partition_ordered_{false};
  std::optional<size_t> ranking_limit_;
  // Function of the output the ranking limit filters (it picks retention).
  std::string ranking_function_;
  bool partition_stream_mode_{false};
  bool ranking_topk_active_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  size_t in_mem_budget_{0};
  std::vector<SpecGroup> groups_;
  bool ooc_mode_{false};
  uint64_t next_seq_{0};
  uint64_t input_rows_{0};
  size_t buffered_bytes_{0};
  std::optional<ooc::TupleDataCollection> in_mem_tuples_;
  std::vector<Row> in_mem_rows_;
  std::unique_ptr<ExternalSorter> stage0_sorter_;
  std::unique_ptr<SpillableStore> passthrough_store_;
  bool have_cur_part_key_{false};
  std::vector<Value> cur_part_key_;
  std::vector<Row> cur_part_rows_;
  std::optional<ooc::TupleDataCollection> cur_part_tuples_;
  size_t cur_part_bytes_{0};
  std::unique_ptr<ExternalSorter> cur_part_sorter_;
  std::unique_ptr<SpillableStore> streamed_output_store_;
  Status stream_flush_failure_{Status::kSuccess};
  std::unique_ptr<RankingTopKState> topk_state_;
  std::vector<std::unique_ptr<RankingTopKWorker>> topk_workers_;
  // Disjoint partition shards produced by parallel RankingTopK Combine;
  // declared after `grant_cache_` for free-before-release destruction order.
  std::vector<std::unique_ptr<RankingTopKWorker>> topk_shards_;
  bool parallel_topk_mode_{false};
  // Per-worker tuple buffers of a parallel general window (partitioned or
  // unpartitioned); `parallel_buffered_bytes_` is their total, updated once
  // per tile.
  std::vector<std::unique_ptr<WindowConsumeWorker>> window_workers_;
  bool parallel_window_mode_{false};
  std::atomic<size_t> parallel_buffered_bytes_{0};
  // Hash partition spill of buffered tuples on the shared PARTITION BY
  // columns. Partition child sinks use the next `partition_fanout_bits_` hash
  // bits; `partition_spill_depth_` bounds re-partitioning.
  std::vector<size_t> partition_key_cols_;
  uint32_t partition_fanout_bits_{0};
  uint32_t partition_bit_offset_{0};
  uint32_t partition_spill_depth_{0};
  bool partition_spill_ok_{false};
  bool tuple_finalize_needs_memory_{false};
  // The plan budget is the planner's estimate; it stops capping the sink once
  // the grant grows past it.
  mutable std::atomic<bool> plan_cap_lifted_{false};
  std::unique_ptr<RecursivePartitioner> tuple_partitioner_;
  std::optional<PartitionLeafSet> partition_leaves_;
  bool combined_{false};
  size_t worker_count_{1};
  std::shared_ptr<std::atomic<bool>> runtime_spilled_{
      std::make_shared<std::atomic<bool>>(false)};
  std::shared_ptr<std::atomic<uint64_t>> runtime_partitions_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows_{
      std::make_shared<std::atomic<size_t>>(0)};
  std::shared_ptr<std::atomic<uint64_t>> runtime_streamed_partitions_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  std::shared_ptr<std::atomic<uint64_t>> runtime_tuple_partitions_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  std::shared_ptr<std::atomic<uint64_t>> runtime_row_fallbacks_{
      std::make_shared<std::atomic<uint64_t>>(0)};
  R4bSlot<JitInt64Kernels> sort_jit_slot_;
};

struct OocSetOpInputStream {
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  Schema schema;
  // Optional per-column flags (indexed by physical slot in `schema`): 1 when
  // the producer is statically proven to emit only NULL in that column.
  std::vector<uint8_t> provably_null_cols;
};

class OocConcatSource final : public PipelineSource {
 public:
  OocConcatSource(std::vector<OocSetOpInputStream> inputs, Schema output_schema,
                  const std::vector<ValueType>& common_types = {});
  ~OocConcatSource() override;
  [[nodiscard]] bool EmitsUncollatedVarchar(
      slot_t slot) const noexcept override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;
  [[nodiscard]] bool HasRuntimeFilterDependency() const noexcept override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext*) override;
  Status Open(PipelineContext* ctx) override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return stage_dynamic_;
  }
  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] const std::vector<OocSetOpInputStream>& Inputs()
      const noexcept {
    return inputs_;
  }

 private:
  struct ParallelBranchState;
  struct ParallelWorkerState;
  Status StageDynamicInputs(PipelineContext* ctx);
  [[nodiscard]] bool NeedsDynamicTypeCheck(
      const TileView& batch) const noexcept;
  void FinishWorkerBranch(ParallelWorkerState& pw, size_t worker_id, size_t bi,
                          bool reached_eof) noexcept;
  void ResetParallelState() noexcept;

  std::vector<OocSetOpInputStream> inputs_;
  Schema output_schema_;
  std::vector<ValueType> base_common_types_;
  std::vector<ValueType> common_types_;
  std::vector<uint8_t> seen_non_null_varchar_;
  std::unique_ptr<std::atomic<uint8_t>[]> seen_varchar_atomic_;
  size_t seen_varchar_count_{0};
  std::atomic<bool> common_types_mutated_{false};
  std::mutex type_mu_;
  std::mutex runtime_filter_mu_;
  std::mutex serial_fallback_mu_;
  std::atomic<bool> has_runtime_filter_{false};
  std::unique_ptr<SpillableStore> staged_store_;
  Status common_type_status_{Status::kSuccess};
  size_t active_idx_{0};
  std::atomic<bool> opened_{false};
  bool parallel_active_{false};
  bool cur_child_eof_{false};
  bool stage_dynamic_{false};
  bool staged_{false};
  std::vector<std::unique_ptr<ParallelBranchState>> parallel_branches_;
  std::vector<std::unique_ptr<ParallelWorkerState>> parallel_workers_;
};

class OocMergeAppendSource final : public PipelineSource {
 public:
  OocMergeAppendSource(
      std::vector<OocSetOpInputStream> inputs,
      std::vector<OocSortSink::KeySpec> order_keys, Schema output_schema,
      const std::vector<ValueType>& common_types = {},
      SetOperationKind operation = SetOperationKind::kUnionAll);
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override {
    return operation_ == SetOperationKind::kUnionAll ? "MergeAppend"
                                                     : "MergeSetOp";
  }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct Cursor {
    OocSetOpInputStream stream;
    TileArena arena{nullptr, TileArenaBilling::kExternallyAccounted};
    TileView tile;
    uint32_t row_idx{0};
    bool eof{false};
    std::vector<Value> cached_keys;
  };
  [[nodiscard]] int CompareKeyVecs(const std::vector<Value>& lk,
                                   const std::vector<Value>& rk) const;
  [[nodiscard]] int CompareHeads(size_t lhs_idx, size_t rhs_idx) const;
  std::vector<Cursor> cursors_;
  std::vector<size_t> heap_;
  std::vector<OocSortSink::KeySpec> order_keys_;
  std::vector<SortKeyOrder> key_orders_;
  Schema output_schema_;
  std::vector<ValueType> common_types_;
  SetOperationKind operation_{SetOperationKind::kUnionAll};
  bool collecting_group_{false};
  Row group_row_;
  std::vector<Value> group_keys_;
  std::vector<uint64_t> group_counts_;
  Row pending_emit_row_;
  uint64_t pending_emit_count_{0};
  Status common_type_status_{Status::kSuccess};
  std::optional<size_t> pending_refill_;
  Status fatal_error_{Status::kSuccess};
  StagedRowTileBuffer pending_out_;
};

struct OocSetOpExplainRef {
  std::weak_ptr<const PipelineSource> source;
  std::string fallback_explain;
};

class OocSetOpCoordinator {
 public:
  OocSetOpCoordinator(SetOperationKind operation, Schema output_schema,
                      std::vector<Schema> child_schemas);
  OocSetOpCoordinator(const OocSetOpCoordinator&) = delete;
  OocSetOpCoordinator& operator=(const OocSetOpCoordinator&) = delete;
  OocSetOpCoordinator(OocSetOpCoordinator&&) = delete;
  OocSetOpCoordinator& operator=(OocSetOpCoordinator&&) = delete;
  ~OocSetOpCoordinator();
  void RegisterExplainSource(const std::shared_ptr<PipelineSource>& src,
                             std::string fallback_explain = "");
  Status InitStage(PipelineContext* ctx, size_t worker_count, bool is_final);
  Status EndStage(PipelineContext* ctx);
  void AbandonStage() noexcept;
  Status ConsumeFromSource(PipelineContext* ctx, size_t source_idx,
                           const TileView& input);
  Status ConsumeFromSource(PipelineContext* ctx, size_t source_idx,
                           size_t worker_id, const TileView& input);
  Status OnSpillRequested(PipelineContext* ctx);
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id);
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(PipelineContext* ctx);
  void DumpExplain(std::ostream& out, int indent) const;

 private:
  Status TransitionToSpill(PipelineContext* ctx);
  [[nodiscard]] bool TileMatchesDelegatedSchema(
      const TileView& input) const noexcept;
  Status EnsureGroupAggInitializedLocked(PipelineContext* ctx, size_t workers);
  void ReleaseAugArenasLocked() noexcept;
  Status DrainDemotedGroupAggLocked(PipelineContext* ctx);
  Status ConsumeDelegatedIntoSlotLocked(PipelineContext* ctx, size_t source_idx,
                                        size_t slot, const TileView& input);
  Status ConsumeDelegatedLocked(PipelineContext* ctx, size_t source_idx,
                                const TileView& input);
  Status ConsumeNativeLocked(PipelineContext* ctx, size_t source_idx,
                             const TileView& input);
  struct ResidentGroups;
  struct WorkerSlot;
  // Lock order: `mu_` -> `worker_slots_[0].mu` -> ... ->
  // `worker_slots_[W-1].mu`. Never acquire `mu_` while holding any slot mutex.
  std::mutex mu_;
  SetOperationKind operation_;
  Schema output_schema_;
  size_t num_sources_{0};
  std::vector<ValueType> common_types_;
  std::vector<bool> col_has_ci_;
  Status common_type_status_{Status::kSuccess};
  std::optional<size_t> width_;
  bool native_initialized_{false};
  std::atomic<bool> group_agg_initialized_{false};
  std::atomic<bool> group_agg_demoted_{false};
  std::atomic<bool> group_agg_has_rows_{false};
  std::atomic<size_t> stage_workers_{0};
  size_t active_stages_{0};
  size_t group_agg_workers_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  size_t in_mem_budget_{0};
  size_t mem_bytes_{0};
  bool spilled_{false};
  bool type_widened_after_spill_{false};
  std::unique_ptr<ResidentGroups> groups_;
  std::unique_ptr<RecursivePartitioner> partitioner_;
  // R17 physical normalization: owned aggregate expressions MUST outlive
  // `group_agg_` and any returned output source (shared via shared_ptr).
  std::shared_ptr<std::vector<std::shared_ptr<AggregateExpression>>> agg_exprs_;
  std::unique_ptr<OocGroupAggSink> group_agg_;
  std::unique_ptr<WorkerSlot[]> worker_slots_;
  std::vector<OocSetOpExplainRef> explain_sources_;
};

class OocSetOpInputSink final : public PipelineSink {
 public:
  OocSetOpInputSink(std::shared_ptr<OocSetOpCoordinator> coord,
                    size_t source_idx, bool is_final,
                    const std::shared_ptr<PipelineSource>& explain_src);
  ~OocSetOpInputSink() override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  Status CloseStage(PipelineContext* ctx);
  std::shared_ptr<OocSetOpCoordinator> coord_;
  size_t source_idx_{0};
  bool is_final_{false};
  bool stage_open_{false};
  std::weak_ptr<PipelineSource> explain_src_;
  std::string explain_fallback_;
};

class IncrementalSortSource final : public PipelineSource {
 public:
  IncrementalSortSource(std::shared_ptr<PipelineSource> upstream_source,
                        std::vector<std::shared_ptr<PipelineOperator>> ops,
                        Schema schema,
                        std::vector<OocSortSink::KeySpec> prefix_keys,
                        std::vector<OocSortSink::KeySpec> suffix_keys);
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "IncrementalSort";
  }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  [[nodiscard]] StatusOr<Row> ExtractPrefix(const Row& row);
  [[nodiscard]] Status EnsureSuffixKeysResolved();
  Status FillNextGroup(PipelineContext* ctx);
  std::shared_ptr<PipelineSource> upstream_source_;
  std::vector<std::shared_ptr<PipelineOperator>> upstream_ops_;
  Schema schema_;
  std::vector<OocSortSink::KeySpec> prefix_keys_;
  std::vector<OocSortSink::KeySpec> suffix_keys_;
  std::vector<SortKeyOrder> prefix_orders_, suffix_orders_;
  std::vector<OocSortKey> cached_sort_keys_;
  std::vector<size_t> cached_computed_indices_;
  bool suffix_keys_resolved_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> group_cache_;
  size_t budget_bytes_{0};
  TileArena in_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView in_tile_;
  uint32_t in_idx_{0};
  bool upstream_eof_{false};
  bool has_lookahead_{false};
  Row lookahead_row_;
  Row lookahead_prefix_;
  std::vector<Row> in_mem_group_rows_;
  size_t in_mem_group_cursor_{0};
  std::unique_ptr<ExternalSorter> group_sorter_;
  std::optional<Row> singleton_row_;
  uint64_t singleton_runs_{0};
  TransactionContext* txn_{nullptr};
  Status fatal_error_{Status::kSuccess};
  StagedRowTileBuffer pending_out_;
};

class MinMaxIndexSource final : public PipelineSource {
 public:
  MinMaxIndexSource(std::shared_ptr<PipelineSource> child_source,
                    std::vector<std::shared_ptr<PipelineOperator>> ops,
                    Schema out_schema, size_t value_slot);
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return "MinMaxIndex"; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::shared_ptr<PipelineSource> child_source_;
  std::vector<std::shared_ptr<PipelineOperator>> ops_;
  Schema out_schema_;
  size_t value_slot_{0};
  bool emitted_{false};
  StagedRowTileBuffer pending_out_;
};

struct OocIndexRange {
  const Index* index{nullptr};
  std::vector<Value> begin_key;
  std::vector<Value> end_key;
};

using OocScanFallbackFactory =
    std::function<std::shared_ptr<PipelineSource>(PipelineContext*)>;

class OocBitmapScanSource final : public PipelineSource {
 public:
  OocBitmapScanSource(const Table* table, std::vector<OocIndexRange> ranges,
                      bool is_and, Expression where, Schema schema,
                      OocScanFallbackFactory fallback_factory = {});
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return is_and_ ? "BitmapAnd" : "BitmapOr";
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct SortedPosCursor {
    std::unique_ptr<ExternalSorter> sorter;
    RowPosition cur;
    bool valid{false};
  };
  static Status AdvanceCursor(SortedPosCursor* c);
  StatusOr<bool> NextPosition(RowPosition* out);
  const Table* table_{nullptr};
  std::vector<OocIndexRange> ranges_;
  bool is_and_{false};
  Expression where_;
  std::vector<Expression> where_conjuncts_;
  Schema schema_;
  OocScanFallbackFactory fallback_factory_;
  bool fallback_full_scan_{false};
  std::shared_ptr<PipelineSource> fallback_source_;
  std::vector<SortedPosCursor> cursors_;
  std::optional<RowPosition> last_emitted_pos_;
  TransactionContext* txn_{nullptr};
  size_t scanned_positions_{0};
  StagedRowTileBuffer pending_out_;
};

class OocMultiIndexCoveringSource final : public PipelineSource {
 public:
  OocMultiIndexCoveringSource(const Table* table,
                              std::vector<OocIndexRange> participants,
                              Expression where,
                              std::vector<slot_t> covered_slots,
                              Schema output_schema, bool force_fallback = false,
                              OocScanFallbackFactory fallback_factory = {});
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "MultiIndexCoveringScan";
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct ParticipantState {
    OocIndexRange range;
    std::vector<std::pair<size_t, size_t>> fills;
    std::unique_ptr<ExternalSorter> sorter;
    RowPosition cur_pos;
    Row cur_row;
    bool valid{false};
  };
  static Status AdvanceParticipant(ParticipantState* p);
  Status BuildFallbackScan(PipelineContext* ctx);
  const Table* table_{nullptr};
  std::vector<ParticipantState> participants_;
  Expression where_;
  std::vector<Expression> where_conjuncts_;
  std::vector<slot_t> covered_slots_;
  Schema output_schema_;
  bool force_fallback_{false};
  OocScanFallbackFactory fallback_factory_;
  std::shared_ptr<PipelineSource> fallback_source_;
  TransactionContext* txn_{nullptr};
  StagedRowTileBuffer pending_out_;
};

class OocMergeJoinSource final : public PipelineSource {
 public:
  OocMergeJoinSource(OocSetOpInputStream left, OocSetOpInputStream right,
                     std::vector<slot_t> left_cols,
                     std::vector<slot_t> right_cols, JoinKind kind,
                     size_t left_width, size_t right_width, Expression residual,
                     Schema residual_schema, Schema output_schema,
                     std::vector<bool> key_ascending = {},
                     std::vector<bool> key_null_safe = {});
  OocMergeJoinSource(const OocMergeJoinSource&) = delete;
  OocMergeJoinSource& operator=(const OocMergeJoinSource&) = delete;
  OocMergeJoinSource(OocMergeJoinSource&&) = delete;
  OocMergeJoinSource& operator=(OocMergeJoinSource&&) = delete;
  ~OocMergeJoinSource() override;
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "MergeJoin"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct RowCursor {
    OocSetOpInputStream stream;
    TileArena arena{nullptr, TileArenaBilling::kExternallyAccounted};
    TileView tile;
    size_t idx{0};
    bool eof{false};
    bool has_cur{false};
    Row cur;
    RowPosition cur_pos;
  };
  static Status AdvanceCursor(PipelineContext* ctx, RowCursor* c);
  [[nodiscard]] StatusOr<int> CompareKeys(const Row& l, const Row& r) const;
  [[nodiscard]] StatusOr<int> CompareLeftKeys(const Row& a, const Row& b) const;
  [[nodiscard]] static bool KeyCannotMatch(const Row& row,
                                           const std::vector<slot_t>& cols,
                                           const std::vector<bool>& null_safe);
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& l, const Row& r) const;
  RowCursor left_;
  RowCursor right_;
  std::vector<slot_t> left_cols_;
  std::vector<slot_t> right_cols_;
  std::vector<bool> key_ascending_;
  std::vector<bool> key_null_safe_;
  JoinKind kind_{JoinKind::kInner};
  size_t left_width_{0};
  size_t right_width_{0};
  Expression residual_;
  std::vector<Expression> residual_conjuncts_;
  Schema residual_schema_;
  Schema output_schema_;
  size_t budget_bytes_{0};
  bool in_run_{false};
  std::unique_ptr<SpillableStore> right_run_store_;
  std::vector<uint64_t> right_matched_bits_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t right_bits_charged_bytes_{0};
  Row active_left_row_;
  RowPosition active_left_pos_;
  bool active_left_matched_{false};
  bool scan_right_active_{false};
  TileArena active_right_arena_{nullptr,
                                TileArenaBilling::kExternallyAccounted};
  TileView active_right_tile_;
  size_t active_right_idx_{0};
  uint64_t active_right_global_idx_{0};
  bool draining_unmatched_right_{false};
  TileArena unmatched_right_arena_{nullptr,
                                   TileArenaBilling::kExternallyAccounted};
  TileView unmatched_right_tile_;
  size_t unmatched_right_idx_{0};
  uint64_t unmatched_right_global_idx_{0};
  StagedRowTileBuffer pending_out_;
};

struct OocAppendableChunkStore;

class OocBandJoinSource final : public PipelineSource {
 public:
  OocBandJoinSource(OocSetOpInputStream left, OocSetOpInputStream right,
                    slot_t left_col, slot_t right_col,
                    BinaryOperation comparison, Expression predicate,
                    Schema residual_schema, JoinKind kind, size_t left_width,
                    size_t right_width, Schema output_schema);
  ~OocBandJoinSource() override;
  OocBandJoinSource(const OocBandJoinSource&) = delete;
  OocBandJoinSource& operator=(const OocBandJoinSource&) = delete;
  OocBandJoinSource(OocBandJoinSource&&) = delete;
  OocBandJoinSource& operator=(OocBandJoinSource&&) = delete;
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "BandJoin"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  enum class RightScanPhase : uint8_t {
    kIdle = 0,
    kReplayCache = 1,
    kPullLazyRight = 2,
  };
  [[nodiscard]] StatusOr<std::optional<int64_t>> ReadKey(const Row& r,
                                                         slot_t col) const;
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& l, const Row& r) const;
  [[nodiscard]] Status EnsureRightOpened(PipelineContext* ctx);
  [[nodiscard]] Status PullNextLeftRow(PipelineContext* ctx);
  OocSetOpInputStream left_;
  OocSetOpInputStream right_;
  slot_t left_col_{0};
  slot_t right_col_{0};
  BinaryOperation comparison_{BinaryOperation::kLessThan};
  Expression predicate_;
  std::vector<Expression> predicate_conjuncts_;
  Schema residual_schema_;
  JoinKind kind_{JoinKind::kInner};
  size_t left_width_{0};
  size_t right_width_{0};
  Schema output_schema_;
  size_t budget_bytes_{0};
  bool lazy_right_{false};
  std::unique_ptr<OocAppendableChunkStore> right_cache_;
  std::optional<ValueType> key_type_;
  bool have_prev_left_key_{false};
  int64_t prev_left_key_{0};
  bool have_prev_right_key_{false};
  int64_t prev_right_key_{0};
  std::vector<uint64_t> right_matched_bits_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t right_bits_charged_bytes_{0};
  bool left_eof_{false};
  TileArena in_left_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView in_left_tile_;
  size_t in_left_idx_{0};
  bool has_cur_left_{false};
  Row cur_left_row_;
  RowPosition cur_left_pos_;
  std::optional<int64_t> cur_left_key_;
  bool cur_left_matched_{false};
  uint64_t cur_left_matches_{0};
  bool right_opened_{false};
  bool right_stream_eof_{false};
  TileArena right_lookahead_arena_{nullptr,
                                   TileArenaBilling::kExternallyAccounted};
  TileView right_lookahead_tile_;
  size_t right_lookahead_idx_{0};
  size_t right_lookahead_validated_idx_{0};
  RightScanPhase right_phase_{RightScanPhase::kIdle};
  TileArena cur_right_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView cur_right_tile_;
  size_t cur_right_idx_{0};
  uint64_t cur_right_chunk_start_gidx_{0};
  uint64_t cur_right_global_idx_{0};
  bool right_cursor_needs_reseek_{false};
  bool flushing_right_outer_{false};
  bool right_outer_done_{false};
  uint64_t right_outer_global_idx_{0};
  StagedRowTileBuffer pending_out_;
};

// Block-tiled, grant-accounted, OOC-safe 2-inequality IEJoin (VLDB 2015):
//   left_col1 <op1> right_col1 AND left_expr2 <op2> right_expr2
// (plus optional extra residual conjuncts in `predicate`).
// Uses a 2-level hierarchical bitset over R2-sorted right block entries so
// non-matching right rows are skipped in O(|R|/4096 + matches).
class OocIEJoinSource final : public PipelineSource {
 public:
  OocIEJoinSource(OocSetOpInputStream left, OocSetOpInputStream right,
                  slot_t left_col1, slot_t right_col1, BinaryOperation op1,
                  Expression left_expr2, Expression right_expr2,
                  BinaryOperation op2, Expression predicate, Schema left_schema,
                  Schema right_schema, Schema residual_schema, JoinKind kind,
                  size_t left_width, size_t right_width, Schema output_schema,
                  bool has_extra_residual);
  ~OocIEJoinSource() override;
  OocIEJoinSource(const OocIEJoinSource&) = delete;
  OocIEJoinSource& operator=(const OocIEJoinSource&) = delete;
  OocIEJoinSource(OocIEJoinSource&&) = delete;
  OocIEJoinSource& operator=(OocIEJoinSource&&) = delete;
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "IEJoin"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct RightEntry {
    int64_t k1{0};
    int64_t k2{0};
    uint32_t r2_pos{0};
    Row row;
    size_t charged_bytes{0};
  };
  enum class Phase : uint8_t {
    kDrainNullLeft = 0,
    kDrainNullRight = 1,
    kLoadRightBlock = 2,
    kSweepLeft = 3,
    kFlushBlockRightOuter = 4,
    kDrainUnmatchedLeft = 5,
    kDrainErrLeft = 6,
    kDrainErrRightUnmatched = 7,
    kDone = 8,
  };
  [[nodiscard]] StatusOr<std::optional<int64_t>> ReadKey1(const Row& r,
                                                          slot_t col);
  [[nodiscard]] StatusOr<std::optional<int64_t>> EvalKey2(
      const Expression& expr, const Schema& sc, const Row& r);
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& l, const Row& r) const;
  [[nodiscard]] Status EnsureLeftMatchedBit(uint64_t l_idx);
  [[nodiscard]] Status EnsureRightBlockBitset(size_t n);
  void ActivateBit(uint32_t p) noexcept;
  [[nodiscard]] size_t FindNextSetBit(size_t from) const noexcept;
  [[nodiscard]] size_t LowerBoundR2(int64_t l2) const noexcept;
  void ReleaseRightBlock() noexcept;
  [[nodiscard]] Status LoadNextRightBlock(PipelineContext* ctx);
  [[nodiscard]] Status PullNextLeftRow(PipelineContext* ctx);

  OocSetOpInputStream left_;
  OocSetOpInputStream right_;
  slot_t left_col1_{0};
  slot_t right_col1_{0};
  BinaryOperation op1_{BinaryOperation::kGreaterThanEquals};
  Expression left_expr2_;
  Expression right_expr2_;
  BinaryOperation op2_{BinaryOperation::kLessThanEquals};
  Expression predicate_;
  std::vector<Expression> predicate_conjuncts_;
  Schema left_schema_;
  Schema right_schema_;
  Schema residual_schema_;
  JoinKind kind_{JoinKind::kInner};
  size_t left_width_{0};
  size_t right_width_{0};
  Schema output_schema_;
  bool has_extra_residual_{false};
  bool k1_asc_{true};
  bool k2_asc_{true};
  bool needs_unmatched_left_{false};
  bool right_outer_{false};
  size_t budget_bytes_{0};
  size_t block_budget_bytes_{0};
  std::optional<ValueType> key1_type_;
  std::optional<ValueType> key2_type_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  std::unique_ptr<ExternalSorter> left_sorter_;
  std::unique_ptr<ExternalSorter> right_sorter_;
  std::unique_ptr<OocAppendableChunkStore> left_replay_store_;
  std::unique_ptr<OocAppendableChunkStore> null_left_store_;
  std::unique_ptr<OocAppendableChunkStore> null_right_store_;
  std::unique_ptr<OocAppendableChunkStore> err_left_store_;
  std::unique_ptr<OocAppendableChunkStore> err_right_store_;
  std::unique_ptr<OocAppendableChunkStore> right_replay_store_;
  std::vector<RightEntry> block_r_;
  std::vector<uint32_t> r2_order_;
  std::vector<int64_t> r2_keys_;
  std::vector<uint64_t> words_;
  std::vector<uint64_t> summary_;
  std::vector<uint64_t> right_matched_bits_;
  size_t block_charged_bytes_{0};
  size_t right_bits_charged_bytes_{0};
  std::vector<uint64_t> left_matched_bits_;
  size_t left_bits_charged_bytes_{0};
  bool right_sorter_eof_{false};
  bool left_sorter_eof_{false};
  bool multi_block_{false};
  bool has_pending_right_{false};
  Row pending_right_row_;
  int64_t pending_right_k1_{0};
  int64_t pending_right_k2_{0};
  uint64_t block_index_{0};
  size_t off1_{0};
  bool has_cur_left_{false};
  Row cur_left_row_;
  int64_t cur_left_k1_{0};
  int64_t cur_left_k2_{0};
  uint64_t cur_left_idx_{0};
  bool cur_left_matched_{false};
  size_t cur_left_matches_{0};
  size_t cur_r2_pos_{0};
  bool cur_checking_err_right_{false};
  bool cur_short_circuited_{false};
  uint64_t next_left_idx_{0};
  size_t flush_right_idx_{0};
  TileArena store_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView store_tile_;
  size_t store_tile_idx_{0};
  uint64_t store_global_idx_{0};
  bool store_cursor_open_{false};
  bool store_eof_{false};
  bool err_right_cursor_open_{false};
  bool err_right_eof_{false};
  TileArena err_right_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView err_right_tile_;
  size_t err_right_idx_{0};
  bool has_cur_null_left_{false};
  Row cur_null_left_row_;
  RowPosition cur_null_left_pos_;
  bool has_cur_err_left_{false};
  Row cur_err_left_row_;
  bool cur_err_left_matched_{false};
  size_t cur_err_left_matches_{0};
  uint8_t cur_err_left_src_{0};
  Phase phase_{Phase::kDone};
  StagedRowTileBuffer pending_out_;
};

struct OocCrossJoinContext {
  JoinKind kind{JoinKind::kInner};
  size_t left_width{0};
  size_t right_width{0};
  Schema left_schema;
  Schema right_schema;
  Schema combined_schema;
  Schema output_schema;
  Expression residual;
  std::vector<Expression> residual_conjuncts;
  std::unique_ptr<const BatchExpression> pair_predicate;
  // kMark only: the three-valued IN mark (OocHashJoinSpec::mark_null_aware).
  // With it, and for kNullAwareAnti, `residual` is the IN comparison and an
  // UNKNOWN pair compares as unknown, so every other conjunct must already
  // be two-valued. Set before BindResidual.
  bool mark_null_aware{false};
  [[nodiscard]] bool ThreeValued() const noexcept {
    return kind == JoinKind::kNullAwareAnti ||
           (kind == JoinKind::kMark && mark_null_aware);
  }
  void BindResidual(Expression predicate);
  [[nodiscard]] StatusOr<bool> PairPasses(
      const Row& left, const Row& right,
      BatchExpression::RowEvaluator& evaluator) const;
  bool prefer_bnl{false};
  size_t budget_bytes{0};
  size_t block_size_hint{1024};
  struct ExplainSourceRef {
    std::weak_ptr<const PipelineSource> source;
    std::string dump_snapshot;
  };
  struct ExplainOperatorRef {
    std::weak_ptr<const PipelineOperator> op;
    std::string dump_snapshot;
  };
  std::unique_ptr<SpillableStore> right_store;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> build_guard;
  ExplainSourceRef right_source_explain_ref;
  std::vector<ExplainOperatorRef> right_ops_explain_refs;
  void SetRightExplain(
      const std::shared_ptr<const PipelineSource>& source,
      const std::vector<std::shared_ptr<PipelineOperator>>& ops);
};

class OocCrossJoinBuildSink final : public PipelineSink {
 public:
  explicit OocCrossJoinBuildSink(std::shared_ptr<OocCrossJoinContext> ctx);
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* pctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* pctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* pctx) override;
  Status OnSpillRequested(PipelineContext* pctx) override;
  Status OnSpillRequested(PipelineContext* pctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* pctx) override;
  [[nodiscard]] std::string Describe() const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::shared_ptr<OocCrossJoinContext> cross_ctx_;
  size_t worker_count_{1};
  size_t per_worker_budget_{0};
  bool combined_{false};
  std::vector<std::unique_ptr<SpillableStore>> worker_stores_;
};

struct OocScalarCrossState;

class
    OocCrossJoinProbeSource final  // NOLINT(cppcoreguidelines-special-member-functions):
    : public PipelineSource {
 public:
  OocCrossJoinProbeSource(std::shared_ptr<OocCrossJoinContext> cross_ctx,
                          OocSetOpInputStream left_stream);
  ~OocCrossJoinProbeSource() override;
  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] uint64_t SpilledRightResetsForTest() const noexcept {
    return spilled_right_resets_;
  }
  [[nodiscard]] std::string Describe() const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct LeftEntry {
    Row row;
    RowPosition pos;
    bool matched{false};
    uint64_t matches{0};
  };
  void ResetProbeState(PipelineContext* ctx);
  [[nodiscard]] Status InitRightState(PipelineContext* ctx);
  Status FillNextLeftBlock(PipelineContext* ctx);
  std::shared_ptr<OocCrossJoinContext> cross_ctx_;
  OocSetOpInputStream left_;
  bool left_eof_{false};
  TileArena in_left_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView in_left_tile_;
  size_t in_left_idx_{0};
  std::vector<LeftEntry> left_block_;
  std::vector<uint64_t> right_matched_bits_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t left_block_charged_bytes_{0};
  size_t right_bits_charged_bytes_{0};
  std::vector<TileView> right_cache_;
  size_t right_cache_bytes_{0};
  bool right_cached_{false};
  size_t right_cache_chunk_idx_{0};
  bool scanning_right_{false};
  TileArena cur_right_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView cur_right_tile_;
  size_t cur_right_row_idx_{0};
  uint64_t cur_right_global_idx_{0};
  size_t left_scan_idx_{0};
  bool right_pass_at_start_{false};
  uint64_t spilled_right_resets_{0};
  bool flushing_left_unmatched_{false};
  size_t left_flush_idx_{0};
  bool flushing_right_unmatched_{false};
  bool right_outer_done_{false};
  uint64_t right_flush_global_idx_{0};
  struct ParallelWorkerState {
    TileArena left_arena{nullptr, TileArenaBilling::kExternallyAccounted};
    TileView left_tile;
    size_t left_idx{0};
    bool eof{false};
    bool has_cur_left{false};
    Row cur_left_row;
    RowPosition cur_left_pos;
    bool cur_left_matched{false};
    uint64_t cur_left_matches{0};
    size_t right_chunk_idx{0};
    size_t right_row_idx{0};
    std::vector<std::shared_ptr<PipelineOperator>> ops;
    StagedRowTileBuffer pending_out;
  };
  std::vector<std::unique_ptr<ParallelWorkerState>> parallel_workers_;
  std::mutex parallel_fallback_mu_;
  bool parallel_serial_fallback_{false};
  StagedRowTileBuffer pending_out_;
  std::unique_ptr<OocScalarCrossState> scalar_state_;
};

class OocLazyCrossJoinSource final : public PipelineSource {
 public:
  OocLazyCrossJoinSource(std::shared_ptr<OocCrossJoinContext> cross_ctx,
                         OocSetOpInputStream left_stream,
                         OocSetOpInputStream right_stream);
  ~OocLazyCrossJoinSource() override;
  OocLazyCrossJoinSource(const OocLazyCrossJoinSource&) = delete;
  OocLazyCrossJoinSource& operator=(const OocLazyCrossJoinSource&) = delete;
  OocLazyCrossJoinSource(OocLazyCrossJoinSource&&) = delete;
  OocLazyCrossJoinSource& operator=(OocLazyCrossJoinSource&&) = delete;
  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  enum class RightScanPhase : uint8_t {
    kIdle = 0,
    kReplayCache = 1,
    kStreamRight = 2,
  };
  enum class SingleBroadcastState : uint8_t {
    kUnchecked = 0,
    kReady = 1,
    kError = 2,
  };
  void ResetState(PipelineContext* ctx);
  [[nodiscard]] bool CanParallelLeftSingle() const noexcept;
  [[nodiscard]] Status EnsureSingleBroadcastRight(PipelineContext* ctx);
  [[nodiscard]] Status EnsureRightOpened(PipelineContext* ctx);
  [[nodiscard]] Status PullNextLeftRow(PipelineContext* ctx);
  std::shared_ptr<OocCrossJoinContext> cross_ctx_;
  OocSetOpInputStream left_;
  OocSetOpInputStream right_;
  size_t budget_bytes_{0};
  std::unique_ptr<OocAppendableChunkStore> right_cache_;
  bool left_eof_{false};
  TileArena in_left_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView in_left_tile_;
  size_t in_left_idx_{0};
  bool has_cur_left_{false};
  Row cur_left_row_;
  RowPosition cur_left_pos_;
  bool cur_left_matched_{false};
  bool cur_left_unknown_{false};
  uint64_t cur_left_matches_{0};
  bool right_opened_{false};
  bool right_stream_eof_{false};
  RightScanPhase right_phase_{RightScanPhase::kIdle};
  bool serial_single_broadcast_{false};
  bool parallel_left_single_{false};
  std::atomic<SingleBroadcastState> single_broadcast_state_{
      SingleBroadcastState::kUnchecked};
  std::mutex single_broadcast_mu_;
  Status single_broadcast_error_{Status::kSuccess};
  uint8_t single_right_rows_{0};
  Row single_right_row_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> single_grant_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> single_grant_cache_;
  size_t single_right_bytes_{0};
  struct ParallelRightWorker {
    std::vector<std::shared_ptr<PipelineOperator>> ops;
    std::optional<BatchExpression> residual;
    size_t next_pair{0};
    TileArena right_arena{nullptr, TileArenaBilling::kExternallyAccounted};
    TileView right_tile;
    std::vector<uint32_t> left_sel;
    std::vector<uint32_t> right_sel;
    bool eof{false};
  };
  bool parallel_serial_fallback_{false};
  std::mutex parallel_fallback_mu_;
  TileView parallel_left_tile_;
  size_t residual_threshold_{SIZE_MAX};
  size_t residual_early_threshold_{SIZE_MAX};
  std::atomic<size_t> residual_jit_batches_{};
  std::vector<TileView> left_prefetch_;
  size_t left_prefetch_idx_{0};
  std::vector<std::unique_ptr<ParallelRightWorker>> parallel_workers_;
  TileArena cur_right_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView cur_right_tile_;
  size_t cur_right_idx_{0};
  uint64_t cur_right_gidx_{0};
  bool right_cursor_needs_reseek_{false};
  StagedRowTileBuffer pending_out_;
  std::unique_ptr<OocScalarCrossState> scalar_state_;
};

struct RecursiveTerms {
  struct Branch {
    std::shared_ptr<const SelectStatement> stmt;
    SetOperationMatch match;
  };
  std::shared_ptr<const SelectStatement> anchor;
  std::vector<Branch> anchors, steps;
  bool distinct{}, by_name{}, single{};
  static StatusOr<std::shared_ptr<const RecursiveTerms>> Bind(
      const std::string& name, std::shared_ptr<const SelectStatement> body,
      bool track_depth);
};

// Direct Pipeline IR edges. No SELECT lookup or work-table name resolution
// is needed after lowering. Each branch retains its column correspondence.
struct PipelineLoop {
  struct Branch {
    PipelineCalls::Entry call;
    SetOperationMatch match;
  };
  PipelineCalls::Entry anchor;
  std::vector<Branch> anchors, steps;
  bool distinct{}, by_name{}, single{};
};

class OocRecursiveCteSource final : public PipelineSource {
 public:
  OocRecursiveCteSource(std::string cte_name,
                        std::shared_ptr<const PipelineLoop> terms,
                        std::optional<RecursiveDepthSpec> depth_spec,
                        Schema output_schema);
  OocRecursiveCteSource(const OocRecursiveCteSource&) = delete;
  OocRecursiveCteSource& operator=(const OocRecursiveCteSource&) = delete;
  OocRecursiveCteSource(OocRecursiveCteSource&&) = delete;
  OocRecursiveCteSource& operator=(OocRecursiveCteSource&&) = delete;
  ~OocRecursiveCteSource() override;
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "RecursiveUnion";
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::string cte_name_;
  std::shared_ptr<const PipelineLoop> terms_;
  std::optional<RecursiveDepthSpec> depth_spec_;
  Schema output_schema_;
  std::unique_ptr<SpillableStore> result_store_;
  TileView pending_tile_;
  size_t pending_offset_{0};
  bool initialized_{false};
};

class OocApplySource final : public PipelineSource {
 public:
  OocApplySource(OocSetOpInputStream outer,
                 std::optional<OocSetOpInputStream> inner_plan_stream,
                 Schema outer_schema,
                 std::shared_ptr<const SelectStatement> inner_query,
                 std::string inner_alias, Expression predicate, JoinKind kind,
                 Schema output_schema);
  OocApplySource(const OocApplySource&) = delete;
  OocApplySource& operator=(const OocApplySource&) = delete;
  OocApplySource(OocApplySource&&) = delete;
  OocApplySource& operator=(OocApplySource&&) = delete;
  ~OocApplySource() override;
  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "Apply"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct LruEntry {
    Row key;
    std::shared_ptr<const std::vector<Row>> rows;
    size_t bytes{0};
    size_t key_hash{0};
  };
  OocSetOpInputStream outer_;
  std::optional<OocSetOpInputStream> inner_plan_stream_;
  Schema outer_schema_;
  Schema inner_schema_;
  Schema combined_schema_;
  std::shared_ptr<const SelectStatement> inner_query_;
  std::string inner_alias_;
  Expression predicate_;
  JoinKind kind_{JoinKind::kInner};
  Schema output_schema_;
  TransactionContext* txn_{nullptr};
  size_t budget_bytes_{0};
  size_t cache_budget_bytes_{0};
  bool static_inner_ready_{false};
  std::unique_ptr<SpillableStore> static_inner_store_;
  bool allow_lru_cache_{true};
  std::list<LruEntry> lru_cache_;
  std::unordered_multimap<size_t, std::list<LruEntry>::iterator> lru_index_;
  size_t lru_bytes_{0};
  size_t active_inner_res_bytes_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> grant_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  TileArena outer_arena_{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView outer_tile_;
  size_t outer_idx_{0};
  bool outer_eof_{false};
  bool has_outer_row_{false};
  Row cur_outer_row_;
  RowPosition cur_outer_pos_;
  bool matched_any_{false};
  std::vector<Row> active_inner_rows_;
  std::shared_ptr<const std::vector<Row>> active_inner_view_;
  std::unique_ptr<SpillableStore> active_inner_spill_;
  bool reading_inner_spill_{false};
  TileArena active_inner_arena_{nullptr,
                                TileArenaBilling::kExternallyAccounted};
  TileView active_inner_tile_;
  size_t active_inner_chunk_idx_{0};
  size_t active_inner_idx_{0};
  StagedRowTileBuffer pending_out_;
};

// Shared immutable buffer populated once by OocSharedCteSink and read
// concurrently by any number of OocSharedCteSource consumers.
struct OocSharedCteState {
  explicit OocSharedCteState(Schema s) : schema(std::move(s)) {}
  ~OocSharedCteState();
  OocSharedCteState(const OocSharedCteState&) = delete;
  OocSharedCteState& operator=(const OocSharedCteState&) = delete;
  OocSharedCteState(OocSharedCteState&&) = delete;
  OocSharedCteState& operator=(OocSharedCteState&&) = delete;

  void EnableEagerRelease() const noexcept {
    if (!pinned_for_calls.load(std::memory_order_acquire)) {
      eager_release.store(true, std::memory_order_release);
    }
  }
  void PinForCalls() const noexcept {
    pinned_for_calls.store(true, std::memory_order_release);
    eager_release.store(false, std::memory_order_release);
  }
  // Releases chunks, spill segments, grant charges, and consumer guard at most
  // once while preserving metadata (schema, total_rows) for Explain.
  void ReleasePayload() noexcept;
  [[nodiscard]] size_t HeldMemoryBytes() const noexcept;
  // Spills in-memory tiles to `spill_store` and releases grant charges/guard
  // so a subsequent wave runner can acquire memory without waiting on this
  // parked producer grant.
  Status SpillInMemoryToDisk(TransactionContext* txn = nullptr);
  [[nodiscard]] bool IsPayloadReleased() const noexcept {
    return released.load(std::memory_order_acquire);
  }

  // Readers in nested pipelines may only attach after successful finalize.
  std::atomic<bool> published{false};
  // R10: live OocSharedCteSource count; payload is released strictly on kDone
  // (when the last reader finishes), never on producer kReady.
  mutable std::atomic<size_t> remaining_readers{0};
  mutable std::atomic<bool> eager_release{false};
  mutable std::atomic<bool> pinned_for_calls{false};
  mutable std::atomic<bool> released{false};
  // For a producer shared by sibling calls, the enclosing execution owns
  // both the grant and spill files until all calls have returned.
  PipelineContext* owner{nullptr};
  std::atomic_flag claimed{};
  Schema schema;
  std::vector<TileView> tiles;
  std::vector<SpillSegmentId> spill_segments;
  SpillStore* spill_store{nullptr};
  uint64_t total_rows{0};
  // Per-column proof (indexed by `schema` slot): 1 iff every consumed value in
  // the column is proven to be uncollated non-JSON VARCHAR (or NULL) and the
  // declared schema column is VARCHAR with collation 0. Populated in
  // OocSharedCteSink::Combine before `published` is release-stored.
  std::vector<uint8_t> uncollated_varchar_cols;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard;
  std::vector<QueryMemoryGrant::LocalBatchCache> charges;
};

// Lazy OOC-safe materialization sink for multi-reference CTEs.
class OocSharedCteSink final : public PipelineSink {
 public:
  explicit OocSharedCteSink(std::shared_ptr<OocSharedCteState> state,
                            std::string label = "SharedCteMaterialize");
  ~OocSharedCteSink() override;

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  Status Combine(PipelineContext* ctx) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  [[nodiscard]] const OocSharedCteState* State() const noexcept {
    return state_.get();
  }

 private:
  struct WorkerBuf {
    std::vector<TileView> tiles;
    std::unique_ptr<SpillSegmentWriter> active_writer;
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
    uint64_t rows{0};
    bool spilled{false};
    std::vector<uint8_t> uncollated_varchar;
  };

  Status SpillWorker(PipelineContext* ctx, WorkerBuf* w);

  std::shared_ptr<OocSharedCteState> state_;
  std::string label_;
  std::vector<WorkerBuf> workers_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
};

// Independent lock-free consumer cursor over an OocSharedCteState.
class OocSharedCteSource final : public PipelineSource {
 public:
  OocSharedCteSource(std::shared_ptr<const OocSharedCteState> state,
                     std::string label = "SharedCteScan");
  OocSharedCteSource(const OocSharedCteSource&) = delete;
  OocSharedCteSource& operator=(const OocSharedCteSource&) = delete;
  OocSharedCteSource(OocSharedCteSource&&) = delete;
  OocSharedCteSource& operator=(OocSharedCteSource&&) = delete;
  ~OocSharedCteSource() override;
  // Explicitly marks this reader kDone (idempotent with destruction).
  void MarkDone() noexcept;

  [[nodiscard]] bool EmitsUncollatedVarchar(
      slot_t slot) const noexcept override;
  [[nodiscard]] bool CanReset() const noexcept override { return true; }
  Status Open(PipelineContext* ctx) override;
  Status Reset(PipelineContext* ctx) override { return Open(ctx); }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    if (!state_ || !state_->published.load(std::memory_order_acquire))
      return std::nullopt;
    return state_->total_rows;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    if (!state_ || !state_->published.load(std::memory_order_acquire))
      return std::nullopt;
    if (state_->total_rows == 0) return uint64_t{0};
    if (state_->tiles.empty()) return std::nullopt;
    uint64_t bytes = 0;
    for (const auto& t : state_->tiles) {
      bytes += t.EstimateBytes();
    }
    return bytes;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  [[nodiscard]] const OocSharedCteState* State() const noexcept {
    return state_.get();
  }

 private:
  struct alignas(64) ChunkWorkerCursor {
    size_t chunk_idx{0};
    size_t chunk_end{0};
    size_t row_in_chunk{0};
    std::unique_ptr<SpillSegmentReader> reader;
    ProcessMemoryCharge charge{};
    TileView leftover;
  };

  std::shared_ptr<const OocSharedCteState> state_;
  bool reader_released_{false};
  std::string label_;
  StatusOr<bool> Read(PipelineContext* ctx, ChunkWorkerCursor& cursor,
                      TileArena& arena, TileView* out, size_t max_rows) const;
  StatusOr<bool> ReadResident(ChunkWorkerCursor& cursor, TileArena& arena,
                              TileView* out, size_t max_rows) const;
  ChunkWorkerCursor serial_;
  std::vector<ChunkWorkerCursor> chunk_cursors_;
};

// Phase 5 (5-2d): Multi-way cyclic Free Join (Wang, Willsey & Suciu,
// SIGMOD 2023). Builds one K14-hashed level-by-level CSR trie per atom under
// QueryMemoryGrant; small buckets (<= 8 rows) stay flat without hash tables.
// When any atom spills, exceeds grant budget, or carries unsupported encodings,
// seamlessly falls back to a connected OocHashBuildSink +
// OocAdaptiveHashProbeSource chain over grant-tracked SpillableStores.
struct OocFreeJoinSpec {
  struct Atom {
    Schema schema;
    std::vector<slot_t> key_slots;
    std::vector<size_t> key_vars;
  };
  struct Level {
    std::vector<size_t> vars;
    size_t cover_atom{0};
    std::vector<size_t> probe_atoms;
  };
  struct OutputRef {
    size_t atom{0};
    size_t col{0};
  };
  std::vector<Atom> atoms;
  std::vector<Level> levels;
  std::vector<OutputRef> output_map;
  size_t num_vars{0};
};

struct OocFreeJoinState {
  explicit OocFreeJoinState(OocFreeJoinSpec spec_in);
  OocFreeJoinState(const OocFreeJoinState&) = delete;
  OocFreeJoinState& operator=(const OocFreeJoinState&) = delete;
  ~OocFreeJoinState();

  void ReleaseAll() noexcept;

  struct AtomTrieGroup;
  struct AtomTrieTable;
  struct AtomData;

  OocFreeJoinSpec spec;
  std::vector<std::unique_ptr<AtomData>> atoms;
  std::mutex mu;
  std::atomic<bool> force_fallback{false};
  std::atomic<bool> used_fallback{false};
  std::atomic<uint64_t> output_rows{0};
  std::atomic<bool> released{false};
};

class OocFreeJoinAtomSink final : public PipelineSink {
 public:
  OocFreeJoinAtomSink(std::shared_ptr<OocFreeJoinState> state, size_t atom_idx,
                      std::string label = "FreeJoinBuild");
  ~OocFreeJoinAtomSink() override;

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status ConsumeTile(PipelineContext* ctx, size_t worker_id,
                     const TileView& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct WorkerState;

  Status EnsureWorkerSpillStore(PipelineContext* ctx, WorkerState& w,
                                bool force_spill) const;
  Status SpillWorkerTuples(const PipelineContext* ctx, WorkerState& w) const;

  std::shared_ptr<OocFreeJoinState> state_;
  size_t atom_idx_{0};
  std::string label_;
  bool initialized_{false};
  bool combined_{false};
  size_t worker_count_{0};
  std::unique_ptr<WorkerState[]> workers_;
};

class OocFreeJoinSource final : public PipelineSource {
 public:
  OocFreeJoinSource(std::shared_ptr<OocFreeJoinState> state,
                    std::string label = "FreeJoin");
  ~OocFreeJoinSource() override;

  [[nodiscard]] bool CanReset() const noexcept override { return false; }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return !opened_.load(std::memory_order_acquire) && !open_failed_;
  }
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return !opened_.load(std::memory_order_acquire) && !open_failed_;
  }
  Status Open(PipelineContext* ctx) override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(
      PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
      size_t max_rows = kDefaultVectorSize) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct ActiveSlice {
    static constexpr size_t kLinearThreshold = 8;
    static constexpr uint32_t kNoTable = UINT32_MAX;
    bool is_contiguous{true};
    uint32_t begin{0};
    uint32_t end{0};
    uint32_t node_id{kNoTable};
    uint8_t small_len{0};
    std::array<uint32_t, kLinearThreshold> small_rows{};
    [[nodiscard]] uint32_t Count() const noexcept {
      return is_contiguous ? (end - begin) : small_len;
    }
    [[nodiscard]] uint32_t RowAt(uint32_t i) const noexcept {
      return is_contiguous ? (begin + i) : small_rows[i];
    }
  };
  struct LevelFrame {
    bool initialized{false};
    bool use_table{false};
    size_t iter_atom{0};
    uint32_t iter_table{ActiveSlice::kNoTable};
    uint32_t cur_pos{0};
    uint32_t end_pos{0};
    std::vector<ActiveSlice> saved_ranges;
  };

  struct alignas(64) PullCursor {
    bool have_leaf{false};
    bool exhausted{false};
    uint32_t pending_emit_count{0};
    std::atomic<uint8_t> released{0};
    std::vector<LevelFrame> frames;
    std::vector<ActiveSlice> cur_ranges;
    std::vector<uint32_t> leaf_pos;
    std::vector<std::vector<const uint8_t*>> atom_out_ptrs;
  };

  Status BuildResidentTries(PipelineContext* ctx, size_t worker_count,
                            bool* ok);
  Status OpenFallbackChain(PipelineContext* ctx, size_t worker_count);
  StatusOr<bool> NextResidentTile(PipelineContext* ctx, PullCursor& cursor,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows);
  bool AdvanceToNextLeaf(PipelineContext* ctx, PullCursor& cursor, Status* err);
  Status EmitBufferedBatch(PullCursor& cursor, TileArena& arena, TileView* out,
                           uint32_t count);
  void ReleaseShared() noexcept;
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;

  std::shared_ptr<OocFreeJoinState> state_;
  std::string label_;
  std::atomic<bool> opened_{false};
  bool open_failed_{false};
  bool empty_short_circuit_{false};
  bool use_fallback_{false};
  std::vector<bool> atom_referenced_;
  std::vector<std::vector<size_t>> atom_proj_slots_;
  std::vector<std::pair<size_t, size_t>> output_atom_col_;
  size_t root_iter_atom_{0};
  bool root_use_table_{false};
  uint32_t root_iter_table_{ActiveSlice::kNoTable};
  uint32_t root_end_pos_{0};
  uint32_t root_chunk_size_{1};
  std::vector<ActiveSlice> root_init_ranges_;
  std::atomic<uint64_t> next_root_pos_{0};
  std::atomic<size_t> active_workers_{0};
  std::atomic<bool> failed_{false};
  size_t worker_count_{0};
  std::unique_ptr<PullCursor[]> workers_;
  std::mutex fallback_mu_;
  bool fallback_parallel_{false};
  bool fallback_serial_eof_{false};
  size_t fallback_workers_{1};
  std::shared_ptr<PipelineSource> fallback_root_;
  std::vector<size_t> fallback_output_slots_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP
