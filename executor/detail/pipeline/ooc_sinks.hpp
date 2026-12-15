/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/hash.hpp"
#include "common/join_kind.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/set_operation.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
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

// Evaluates `expr` on a single `row` resolved against `schema` cleanly without
// throwing exceptions across Status boundaries.
[[nodiscard]] StatusOr<Value> EvalRowExpression(const Expression& expr,
                                                const Schema& schema,
                                                const Row& row);

// --- 1. OOC Sort & TopN Sink (`ExternalSorter`) ---

class OocSortSink final : public PipelineSink {
 public:
  struct KeySpec {
    Expression expression;
    bool ascending{true};
    std::optional<bool> nulls_first{std::nullopt};
    Collation collation{Collation::kNone};
    // When the key is a direct input column, use this slot instead of
    // resolving expression->name against the schema (names can collide).
    std::optional<size_t> column_slot{std::nullopt};
  };

  OocSortSink(std::vector<KeySpec> keys, Schema input_schema,
              std::optional<size_t> limit = std::nullopt, size_t offset = 0,
              std::string label = "Sort", bool with_ties = false);

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{256} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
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

  void SetOutputProjection(std::vector<slot_t> output_slots,
                           Schema output_schema);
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

 private:
  struct alignas(64) WorkerState {
    std::unique_ptr<ExternalSorter> sorter;
    std::vector<OocSortKey> sorter_keys;
    size_t payload_cols{0};
    size_t input_rows{0};
  };

  [[nodiscard]] Status EnsureWorkerSorter(PipelineContext* ctx,
                                          size_t worker_id,
                                          size_t payload_cols);
  [[nodiscard]] std::optional<size_t> ColumnarKeySlot() const;
  [[nodiscard]] Status FallBackToRowSort(PipelineContext* ctx);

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
  size_t per_worker_budget_{0};
  bool spilled_{false};
  bool combined_{false};
  bool finalized_{false};
  std::vector<WorkerState> workers_;
  std::atomic<int64_t> next_seq_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::vector<DataChunk> columnar_batches_;
  std::optional<QueryMemoryGrant::LocalBatchCache> columnar_memory_;
};

// --- 2. OOC Distinct Sink (`RecursivePartitioner` + `ExternalSorter` skew) ---

class OocDistinctSink final : public PipelineSink {
 public:
  OocDistinctSink(Schema input_schema, std::vector<slot_t> key_cols = {},
                  std::string label = "Distinct",
                  std::vector<Expression> distinct_on_exprs = {},
                  bool preserve_input_order = false);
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
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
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
    size_t mem_bytes{0};
    size_t last_reported_peak_bytes{0};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    bool initialized{false};
    bool spilled{false};
    uint64_t next_seq{0};
    std::unique_ptr<RecursivePartitioner> partitioner;
    std::optional<PartitionLeafSet> combined_leaves;
    // Sticky error from the partitioner's hash functor: its uint64_t-only
    // signature cannot return Status, so ExtractKey failures are recorded here
    // and surfaced at Finalize instead of silently bucketing every row to 0.
    Status partition_key_status{Status::kSuccess};
  };

  void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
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
  size_t budget_bytes_{0};
  size_t worker_count_{1};
  bool combined_{false};
  std::vector<WorkerState> workers_;
};

// --- 3. OOC Grouped Aggregation Sink ---

// Pipeline-owned grouped-aggregation state table: maps canonicalized group keys
// to stable chunked accumulator blocks. Defined in ooc_group_agg_sink.cpp so
// executor/detail/pipeline never pulls Layer-10 executor/grouped_aggregate.hpp.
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

  [[nodiscard]] StatusOr<size_t> FindOrCreate(
      const std::vector<Value>& canonical_key);
  [[nodiscard]] StatusOr<size_t> FindOrCreate(Row key);
  [[nodiscard]] Status Accumulate(size_t group, const Row& row);
  [[nodiscard]] Status AccumulateExcluding(size_t group, const Row& row,
                                           size_t skip_index);
  [[nodiscard]] Status AccumulateExcludingMask(
      size_t group, const Row& row, const std::vector<uint8_t>& skip_mask);
  [[nodiscard]] StatusOr<Row> Finish(size_t group);
  [[nodiscard]] Status Merge(const PipelineGroupTable& other);

  [[nodiscard]] size_t size() const { return keys_.size(); }
  [[nodiscard]] bool empty() const { return keys_.empty(); }
  [[nodiscard]] const Row& Key(size_t group) const {
    const Row* key = keys_.at(group);
    assert(key != nullptr);
    return *key;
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

  const Schema* input_schema_;
  const std::vector<const AggregateExpression*>* aggregates_;
  size_t aggregate_count_{0};
  relational_detail::GroupKeyMap index_{};
  std::vector<const Row*> keys_;
  static constexpr size_t kStateBlockElements = 512;
  std::vector<
      std::unique_ptr<std::vector<relational_detail::AggregateAccumulator>>>
      states_;
};

class OocGroupAggSink final : public PipelineSink {
 public:
  // Outputs columns in exact order: [group_keys[0..G-1], aggregates[0..A-1]].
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

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactRowCount(PipelineContext* ctx, uint64_t row_count) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void SetExplainHeader(std::string header) {
    explain_header_ = std::move(header);
  }
  void SetHavingPredicate(Expression predicate);
  [[nodiscard]] const Expression& HavingPredicate() const noexcept {
    return having_predicate_;
  }
  void SetInputFilter(Expression predicate);
  [[nodiscard]] const Expression& InputFilter() const noexcept {
    return input_filter_;
  }
  [[nodiscard]] uint64_t FilteredInputRows() const noexcept {
    return filtered_input_rows_;
  }
  void SetOutputLimit(size_t limit) noexcept { output_limit_ = limit; }
  [[nodiscard]] std::optional<size_t> OutputLimit() const noexcept {
    return output_limit_;
  }
  struct TopKHintKey {
    size_t agg_output_slot{0};  // 0..ng-1 = group key, ng..ng+na-1 = aggregate
    bool ascending{true};
    bool nulls_first{true};
    Collation collation{Collation::kNone};
  };
  struct TopKHint {
    std::vector<TopKHintKey> keys;
    size_t keep_count{0};
  };
  void SetTopKHint(TopKHint hint) { topk_hint_ = std::move(hint); }
  [[nodiscard]] const std::optional<TopKHint>& GetTopKHint() const noexcept {
    return topk_hint_;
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
    std::optional<slot_t> child_slot;
  };
  struct CompactAggInputView {
    AggregationType agg_type{AggregationType::kCount};
    bool is_count_star{false};
    bool is_physical_col{true};
    bool all_null{false};
    bool has_nulls{false};
    ValueType col_type{ValueType::kNull};
    const ColumnVector* col{nullptr};
    const int64_t* i64{nullptr};
    const double* f64{nullptr};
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
      const size_t target = (expected * 10) / 7 + 8;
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
  struct CompactState;

  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeBufferedOutput(
      PipelineContext* ctx, size_t live_table_bytes, size_t total_groups,
      const std::function<StatusOr<std::optional<Row>>(size_t)>& build_row);
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeParallelOutRows(PipelineContext* ctx,
                          std::vector<std::vector<Row>>* part_out_rows);
  [[nodiscard]] Status ExtractCanonicalGroupKeys(const Row& input_row,
                                                 Row* canonical_out) const;
  [[nodiscard]] StatusOr<bool> KeepsGroupRow(const Row& group_row) const;
  void ResetInt64KeyIndex() noexcept;
  void ChargeMemBytes(size_t delta) noexcept;
  void ReleaseMemBytes(size_t delta) noexcept;
  void ResetAllMemBytes() noexcept;
  void FlushSharedMemDelta() noexcept;
  [[nodiscard]] size_t ReadSharedMemBytes() const noexcept;
  [[nodiscard]] bool HasPendingGroups() const noexcept;
  [[nodiscard]] Status DemoteCompactToAggTable();
  [[nodiscard]] Status FlushCompactInto(RecursivePartitioner* target);
  [[nodiscard]] Status TryConsumeCompactChunk(PipelineContext* ctx,
                                              const DataChunk& input,
                                              size_t active_rows,
                                              bool use_selection,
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
  Expression input_filter_;
  std::vector<Expression> input_filter_conjuncts_;
  bool input_filter_always_true_{false};
  bool input_filter_always_false_{false};
  std::optional<BytecodeProgram> input_filter_bytecode_;
  std::vector<uint32_t> input_filter_selected_;
  uint64_t filtered_input_rows_{0};
  std::optional<size_t> output_limit_;
  std::optional<TopKHint> topk_hint_;

  std::vector<relational_detail::AggregateAccumulator::Shape> shapes_;
  std::vector<std::optional<slot_t>> group_key_slots_;
  std::vector<DirectAggSlot> agg_direct_slots_;
  std::vector<std::optional<BytecodeProgram>> agg_child_bytecode_;
  bool all_aggregates_direct_{false};
  bool all_combinable_{false};
  bool compact_capable_{false};
  bool compact_active_{false};
  bool has_collection_agg_{false};
  std::optional<slot_t> single_distinct_child_slot_;
  std::vector<size_t> shared_distinct_agg_indices_;
  // Owned DISTINCT-stripped clones for the O(1) sorted skew fallback when
  // all DISTINCT aggregates in the list are plain COUNT/SUM/AVG(DISTINCT expr)
  // over the SAME child expression alongside non-distinct non-collection
  // siblings.
  std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates_;

  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  bool spilled_{false};
  bool finalized_{false};
  uint64_t total_input_rows_{0};
  std::shared_ptr<std::atomic<size_t>> output_groups_;

  std::unique_ptr<PipelineGroupTable> agg_table_;
  std::unique_ptr<CompactState> compact_;
  std::vector<ColumnVector> compact_eval_cols_;
  std::vector<CompactAggInputView> compact_agg_views_;
  std::vector<uint32_t> compact_phys_rows_;
  bool int64_key_index_active_{false};
  bool int64_key_is_unsigned_{false};
  ValueType int64_key_type_{ValueType::kNull};
  FlatInt64GroupMap int64_group_index_;
  std::optional<size_t> int64_null_group_id_;
  uint64_t int64_fast_key_rows_{0};
  std::vector<Row> raw_rows_;
  size_t mem_bytes_{0};
  size_t int64_index_bytes_{0};
  static constexpr size_t kSharedMemFlushStepBytes = size_t{64} << 10;
  std::atomic<size_t> shared_worker_mem_bytes_{0};
  std::atomic<size_t>* shared_mem_counter_{nullptr};
  int64_t pending_shared_mem_delta_{0};
  size_t parent_budget_bytes_{0};
  size_t last_reported_peak_bytes_{0};
  size_t flushed_groups_{0};
  std::unique_ptr<RecursivePartitioner> partitioner_;
  // Sticky error from the partitioner's hash functor (uint64_t-only signature):
  // ExtractCanonicalGroupKeys failures must reach Finalize instead of being
  // swallowed into bucket 0 and producing a wrong grouping.
  Status partition_key_status_{Status::kSuccess};
  size_t worker_count_{1};
  size_t per_worker_budget_{0};
  bool combined_{false};
  std::vector<std::unique_ptr<OocGroupAggSink>> workers_;
  std::vector<std::optional<PartitionLeafSet>> combined_worker_leaves_;
};

// Stage-wide fused LLVM ORC JIT sink for ungrouped scalar aggregates
// (`COUNT(*)`, `COUNT(expr)`, `SUM(expr)`, `MIN(expr)`, `MAX(expr)`) optionally
// preceded by `FilterOp` and/or `ProjectOp` / `FusedFilterProjectOp`.
// Supports parallel per-worker accumulation and checked cross-worker merging,
// with exact per-chunk fallback to the standard `Filter` + `Project` +
// `AggregateAccumulator` path on runtime mismatch or error/overflow.
class OocFusedFilterAggSink final : public PipelineSink {
 public:
  struct ColumnarAggInput {
    AggregationType type{AggregationType::kCount};
    bool is_count_star{false};
    std::optional<slot_t> direct_slot;
    std::optional<BytecodeProgram> eval_bytecode;
  };

  OocFusedFilterAggSink(JitStageProgram stage_jit,
                        std::vector<JitStageAggKind> agg_kinds,
                        std::shared_ptr<PipelineOperator> fallback_filter,
                        std::shared_ptr<PipelineOperator> fallback_project,
                        Schema raw_input_schema, Schema agg_input_schema,
                        std::vector<Expression> agg_expressions,
                        Expression having_predicate, Schema output_schema,
                        std::string label = "FusedFilterAgg",
                        std::string explain_header = "");
  OocFusedFilterAggSink(std::optional<BytecodeProgram> pred_bytecode,
                        std::vector<ColumnarAggInput> columnar_inputs,
                        std::shared_ptr<PipelineOperator> fallback_filter,
                        std::shared_ptr<PipelineOperator> fallback_project,
                        Schema raw_input_schema, Schema agg_input_schema,
                        std::vector<Expression> agg_expressions,
                        Expression having_predicate, Schema output_schema,
                        std::string label = "FusedFilterAgg",
                        std::string explain_header = "");

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  [[nodiscard]] uint64_t JitBatches() const noexcept { return jit_batches_; }
  [[nodiscard]] uint64_t FallbackBatches() const noexcept {
    return fallback_batches_;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  TryConsumeExactRowCount(PipelineContext* ctx, uint64_t row_count) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct alignas(64) WorkerState {
    std::vector<JitStageAggState> jit_states;
    std::vector<relational_detail::AggregateAccumulator> fallback_accs;
    bool has_fallback_data{false};
    bool has_columnar_data{false};
    std::shared_ptr<PipelineOperator> filter_op;
    std::shared_ptr<PipelineOperator> project_op;
    DataChunk selected_chunk;
    DataChunk projected_chunk;
    std::vector<JitColumnInput> col_inputs;
    std::vector<std::vector<uint8_t>> unpacked_nulls;
    std::vector<uint32_t> selected_rows;
    std::vector<ColumnVector> eval_cols;
    uint64_t jit_batches{0};
    uint64_t columnar_batches{0};
    uint64_t fallback_batches{0};
  };

  [[nodiscard]] bool TryConsumeJit(WorkerState* w, const DataChunk& input);
  [[nodiscard]] bool TryConsumeColumnar(PipelineContext* ctx, WorkerState* w,
                                        const DataChunk& input,
                                        Status* fatal_status);
  [[nodiscard]] Status ConsumeFallback(PipelineContext* ctx, WorkerState* w,
                                       const DataChunk& input);

  std::optional<JitStageProgram> stage_jit_;
  std::vector<JitStageAggKind> agg_kinds_;
  std::optional<BytecodeProgram> pred_bytecode_;
  std::vector<ColumnarAggInput> columnar_inputs_;
  std::shared_ptr<PipelineOperator> fallback_filter_;
  std::shared_ptr<PipelineOperator> fallback_project_;
  Schema raw_input_schema_;
  Schema agg_input_schema_;
  std::vector<Expression> aggregate_owners_;
  std::vector<const AggregateExpression*> aggregates_;
  Expression having_predicate_;
  std::vector<Expression> having_conjuncts_;
  Schema output_schema_;
  std::string label_;
  std::string explain_header_;
  size_t worker_count_{1};
  bool combined_{false};
  std::vector<WorkerState> workers_;
  std::vector<JitStageAggState> merged_jit_;
  std::vector<relational_detail::AggregateAccumulator> merged_accs_;
  uint64_t jit_batches_{0};
  uint64_t columnar_batches_{0};
  uint64_t fallback_batches_{0};
};

// Streaming ordered-input grouped aggregation source (`StreamAggregatePlan`):
// holds at most one active group in O(1) memory and emits completed groups on
// key boundaries without a full hash table or re-sort pass.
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
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

  [[nodiscard]] uint64_t OutputGroups() const noexcept {
    return output_groups_;
  }

 private:
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeBufferedOutput(
      PipelineContext* ctx, size_t live_table_bytes, size_t total_groups,
      const std::function<StatusOr<std::optional<Row>>(size_t)>& build_row);
  [[nodiscard]] StatusOr<std::shared_ptr<PipelineSource>>
  FinalizeParallelOutRows(PipelineContext* ctx,
                          std::vector<std::vector<Row>>* part_out_rows);
  [[nodiscard]] Status ExtractCanonicalGroupKeys(const Row& input_row,
                                                 Row* canonical_out) const;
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
  DataChunk in_chunk_;
  DataChunk scratch_chunk_;
  size_t in_idx_{0};
  bool opened_{false};
  bool upstream_eof_{false};
  bool finished_{false};
  uint64_t input_rows_{0};
  uint64_t output_groups_{0};
};

// --- 4. OOC Adaptive Grace Hash Join (`OocHashBuildSink` + the OOC hash-join
// probe source)
// ---

// Pipeline-owned open-addressing join hash index (multiplicative hash + linear
// probing, load factor <= 0.7) with per-key entry chains. Defined in
// ooc_hash_join_sink.cpp so executor/detail/pipeline does not depend on
// Layer-10 executor/hash_join.hpp.
class PipelineJoinHashIndex {
 public:
  static constexpr size_t kNil = ~size_t{0};
  enum class KeyMode : uint8_t { kInt64, kBytes };
  struct Int64Slots {
    const size_t* heads;
    const int64_t* keys;
    size_t mask;
  };

  void Init(KeyMode mode, size_t expected_entries);
  void Insert(uint64_t hash, int64_t int_key, std::string_view byte_key,
              size_t row_index);
  [[nodiscard]] size_t Find(uint64_t hash, int64_t int_key,
                            std::string_view byte_key) const;
  [[nodiscard]] size_t ChainNext(size_t entry) const;
  [[nodiscard]] size_t RowIndex(size_t entry) const;
  [[nodiscard]] Int64Slots ViewInt64Slots() const;
  void PrefetchInt64(uint64_t hash) const;
  [[nodiscard]] size_t AllocatedBytes() const;

  [[nodiscard]] static uint64_t HashInt64(int64_t key);
  [[nodiscard]] static uint64_t HashBytes(std::string_view key);

 private:
  struct Entry {
    size_t row;
    size_t next;
  };

  void StoreSlotKey(size_t slot, int64_t int_key, std::string_view byte_key);
  [[nodiscard]] bool SlotKeyEquals(size_t slot, int64_t int_key,
                                   std::string_view byte_key) const;
  void Grow();

  KeyMode mode_{KeyMode::kBytes};
  std::vector<size_t> slots_;
  size_t mask_{0};
  size_t occupied_slots_{0};
  std::vector<Entry> entries_;
  std::vector<int64_t> slot_int_keys_;
  std::string arena_;
  std::vector<std::pair<size_t, size_t>> slot_byte_keys_;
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
  bool semi_reduction{false};
  bool dynamic_filter{false};
  // Optional dynamic runtime filter target on the probe scan source.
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
  size_t estimated_build_bytes{0};
  size_t estimated_probe_rows{1};
  std::optional<size_t> semi_reduction_max_domain_keys;
};

struct OocBuildSpillBucket {
  std::vector<SpillSegmentId> segment_ids;
  uint64_t row_count{0};
  uint64_t estimated_bytes{0};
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

  // Semi-reduction runtime state (only used when spec.semi_reduction holds).
  size_t semi_reduction_probe_keys{0};
  size_t semi_build_rows{0};
  size_t semi_build_rows_kept{0};
  size_t semi_duplicate_keys_pruned{0};
  std::unique_ptr<SpillableStore> reduced_probe_store;
  std::unique_ptr<PipelineJoinHashIndex> semi_probe_domain;

  // Dynamic-filter runtime state.
  size_t dynamic_filter_keys{0};
  size_t small_build_distinct_keys{0};
  size_t actual_probe_rows{0};
  size_t join_matches{0};
  size_t dynamic_filter_probe_rows{0};
  size_t dynamic_filter_rejected{0};
  size_t dynamic_filter_null_rejected{0};

  // Spilled Grace Hash build buckets (`spilled`):
  // `io_buf_bytes` caps concurrent per-worker build writers
  // (`worker_count_ * fanout`); serial writers and the single active Grace
  // reader cursor (at most 2 readers) size from `serial_io_buf_bytes`.
  size_t io_buf_bytes{16384};
  size_t serial_io_buf_bytes{16384};
  uint64_t total_build_bytes{0};
  // Dynamic budget assigned by Saving Private Hash Join when 2+ joins share
  // a pipeline memory grant (0 = fall back to ctx->OperatorBudgetBytes()).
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

  // Explain snapshots / weak handles for child rendering (never pin memory).
  std::weak_ptr<PipelineSource> build_source_weak;
  std::weak_ptr<PipelineSource> probe_source_weak;
  std::shared_ptr<const RuntimeFilterGroup> runtime_filter;
  std::vector<ExplainOperatorRef> build_ops_explain;
  std::vector<ExplainOperatorRef> probe_ops_explain;
  std::vector<uint8_t> semi_kept_ordinals;
  std::vector<Row> build_rows;
  std::vector<RowPosition> build_positions;
  std::vector<uint8_t> build_matched;
  std::vector<uint8_t> build_key_ci;
  std::vector<OocBuildSpillBucket> build_buckets;
  std::string build_explain_snapshot;
  std::string probe_explain_snapshot;
  std::string semi_reduction_description;
  std::string dynamic_filter_description;

  // In-memory fast-path build state (`!spilled`):
  PipelineJoinHashIndex hash_index;
  std::optional<DataChunk> build_chunk;
  OocHashJoinSpec spec;
  uint32_t root_fanout_bits{4};
  bool finalized{false};
  bool spilled{false};
  // Hybrid Hash Join (`OOC-08`): when true alongside `spilled`, partition 0
  // stayed resident in `build_rows` / `hash_index` instead of spilling to disk
  // and is probed in-memory during the probe pass before Grace partitions
  // 1..fanout-1 are read.
  bool hybrid_p0_resident{false};
  bool used_hybrid_p0{false};
  bool any_null_safe{false};
  bool build_has_null_key{false};
  bool semi_intake_completed{false};
  bool semi_probe_rescan{false};
  bool semi_reduction_active{false};
  bool dynamic_filter_published{false};
  bool small_build_runtime_filter{false};
  mutable bool probe_opened{false};
  PipelineJoinHashIndex::KeyMode key_mode{
      PipelineJoinHashIndex::KeyMode::kBytes};
  ValueType int_key_type{ValueType::kInt64};
  // Held from Build through Probe EOF when build stays in memory so probe-side
  // operators see accurate ActiveConsumerCount and resident hash/row charges.
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> resident_guard;
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> resident_grant_cache;
  // Held from SemiProbeIntake Finalize until HashBuild Finalize frees
  // `semi_probe_domain` so the resident domain index stays accounted in the
  // query grant throughout the build stage.
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> semi_domain_guard;
  std::optional<QueryMemoryGrant::LocalBatchCache> semi_domain_grant_cache;

  void ReleaseResidentMemory() noexcept;
};

// Optional pre-build stage for Semi/Anti joins when SemiReduction is active:
// consumes & spills the probe stream into `join_ctx->reduced_probe_store`
// while collecting the bounded probe key domain in
// `join_ctx->semi_probe_domain`.
class OocSemiProbeIntakeSink final : public PipelineSink {
 public:
  explicit OocSemiProbeIntakeSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                                  std::string label = "SemiProbeIntakeSink");
  OocSemiProbeIntakeSink(const OocSemiProbeIntakeSink&) = delete;
  OocSemiProbeIntakeSink& operator=(const OocSemiProbeIntakeSink&) = delete;
  OocSemiProbeIntakeSink(OocSemiProbeIntakeSink&&) = delete;
  OocSemiProbeIntakeSink& operator=(OocSemiProbeIntakeSink&&) = delete;
  ~OocSemiProbeIntakeSink() override;

  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  size_t max_domain_keys_{size_t{1} << 20};
  size_t domain_bytes_{0};
  size_t last_reported_peak_bytes_{0};
  size_t domain_keys_{0};
  bool domain_capped_{false};
  std::unique_ptr<PipelineJoinHashIndex> domain_;
  std::string key_scratch_;
};

// Stage 0 sink: builds hash index in memory up to B_op or spills build rows
// into radix buckets using `RecursivePartitioner::RadixBucket`.
class OocHashBuildSink final : public PipelineSink {
 public:
  explicit OocHashBuildSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                            std::string label = "HashBuildSink");
  OocHashBuildSink(const OocHashBuildSink&) = delete;
  OocHashBuildSink& operator=(const OocHashBuildSink&) = delete;
  OocHashBuildSink(OocHashBuildSink&&) = delete;
  OocHashBuildSink& operator=(OocHashBuildSink&&) = delete;
  ~OocHashBuildSink() override;
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return join_ctx_ != nullptr && !join_ctx_->semi_intake_completed;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::optional<JoinMemoryDemand> ConcurrentJoinMemoryDemand()
      const noexcept override {
    if (join_ctx_ == nullptr) {
      return std::nullopt;
    }
    constexpr size_t kMinJoinBytes = size_t{64} << 10;
    return JoinMemoryDemand{
        .build_bytes = join_ctx_->spec.estimated_build_bytes,
        .min_bytes = kMinJoinBytes,
        .probe_weight =
            std::max<size_t>(1, join_ctx_->spec.estimated_probe_rows),
    };
  }
  void SetPlannedMemoryBudget(size_t bytes) noexcept override {
    if (join_ctx_ != nullptr) {
      join_ctx_->planned_budget_bytes = bytes;
    }
  }
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerState {
    std::vector<Row> build_rows;
    std::vector<RowPosition> build_positions;
    std::vector<uint8_t> build_key_ci;
    uint64_t build_total_rows{0};
    uint64_t total_build_bytes{0};
    bool build_has_null_key{false};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    size_t mem_bytes{0};
    size_t last_reported_peak_bytes{0};
    bool initialized{false};
    bool spilled{false};
    std::unique_ptr<QueryMemoryGrant::LocalBatchCache> grant_cache;
    std::vector<std::unique_ptr<SpillSegmentWriter>> bucket_writers;
    std::vector<DataChunk> bucket_chunks;
    std::vector<size_t> bucket_batch_bytes;
    std::vector<uint64_t> bucket_row_counts;
    std::vector<uint64_t> bucket_est_bytes;
    size_t bucket_total_batch_bytes{0};
    std::string key_scratch;
    std::string codec_scratch;
  };

  void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
  [[nodiscard]] Status TransitionToSpill(PipelineContext* ctx,
                                         bool allow_hybrid_p0 = true);
  [[nodiscard]] Status SpillHybridPartitionZero(PipelineContext* ctx);
  [[nodiscard]] Status TransitionWorkerToSpill(PipelineContext* ctx,
                                               WorkerState* w);
  [[nodiscard]] Status ConsumeWorker(PipelineContext* ctx, WorkerState* w,
                                     const DataChunk& input);
  [[nodiscard]] Status MergeWorkersIntoContext(PipelineContext* ctx);

  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  size_t budget_bytes_{0};
  size_t worker_count_{1};
  size_t mem_bytes_{0};
  size_t int64_index_bytes_{0};
  size_t last_reported_peak_bytes_{0};
  bool spilled_{false};
  bool hybrid_p0_active_{false};
  size_t hybrid_p0_budget_bytes_{0};
  bool combined_{false};
  std::vector<WorkerState> workers_;
  std::vector<std::unique_ptr<SpillSegmentWriter>> bucket_writers_;
  std::vector<DataChunk> bucket_chunks_;
  std::vector<size_t> bucket_batch_bytes_;
  std::vector<uint64_t> bucket_row_counts_;
  std::vector<uint64_t> bucket_est_bytes_;
  size_t bucket_total_batch_bytes_{0};
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> spill_grant_cache_;
  std::string key_scratch_;
  std::string codec_scratch_;
  std::unique_ptr<PipelineJoinHashIndex> semi_seen_keys_;
  size_t semi_seen_bytes_{0};
  bool semi_seen_capped_{false};
};

// Standalone Forward-pass RPT (Robust Predicate Transfer) sink: scans a small
// dimension subtree, builds a compact BlockedBloom / ExactSet / MinMax
// RuntimeFilterGroup (and optional composite tuple filter for multi-column
// keys), and attaches it to every downstream leaf PipelineSource registered
// via `AddTarget()`.
class OocTransferFilterBuildSink final : public PipelineSink {
 public:
  OocTransferFilterBuildSink(std::vector<slot_t> src_key_slots,
                             std::vector<slot_t> dst_key_slots,
                             std::vector<ValueType> key_types,
                             std::string label = "RptTransferBuild");
  ~OocTransferFilterBuildSink() override;

  void AddTarget(std::shared_ptr<PipelineSource> target);

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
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

 private:
  struct ColumnMeta {
    slot_t src_slot{0};
    slot_t dst_slot{0};
    ValueType type{ValueType::kNull};
    bool initial_compatible{true};
  };

  struct WorkerColumnState {
    bool compatible{true};
    bool saw_null{false};
    bool int_overflowed{false};
    bool str_overflowed{false};
    bool has_minmax{false};
    int64_t lo{0};
    int64_t hi{0};
    std::vector<int64_t> int_keys;
    std::unordered_set<std::string> str_keys;
    size_t int_key_cap{RuntimeFilterBuilder::kMaxTrackedKeys};
  };

  struct alignas(64) WorkerState {
    std::vector<WorkerColumnState> columns;
    bool tuple_compatible{false};
    bool tuple_saw_null{false};
    bool tuple_overflowed{false};
    std::unordered_set<std::string> tuple_keys;
    std::string tuple_scratch;
    uint64_t rows_consumed{0};
    size_t mem_bytes{0};
    size_t budget_bytes{0};
    size_t refill_bytes{0};
    bool initialized{false};
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
  };

  void EnsureWorkerInitialized(PipelineContext* ctx, WorkerState* w);
  void SpillWorkerExactSets(WorkerState* w) noexcept;
  [[nodiscard]] bool ReserveWorkerBytes(WorkerState* w, size_t add_bytes);

  std::vector<slot_t> src_key_slots_;
  std::vector<slot_t> dst_key_slots_;
  std::vector<ValueType> key_types_;
  std::string label_;
  std::vector<std::shared_ptr<PipelineSource>> targets_;
  std::vector<ColumnMeta> column_metas_;
  std::vector<WorkerState> workers_;
  bool track_tuple_{false};
  bool combined_{false};
  size_t worker_count_{1};
  size_t budget_bytes_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  uint64_t rows_consumed_{0};
  size_t keys_published_{0};
  size_t targets_attached_{0};
  std::string filter_description_;
};

class FilteredHashProbe {
 public:
  enum class Mode { kDirect, kCompact };

  [[nodiscard]] static Mode ChooseMode(const PipelineJoinHashIndex& index,
                                       const int64_t* filter, size_t count,
                                       BinaryOperation op, int64_t constant);
  // Both columns are contiguous, non-NULL signed INT64 vectors. Their
  // storage and the resident hash index must outlive the cursor.
  void Start(Mode mode, const JitInt64Kernels& kernel,
             const PipelineJoinHashIndex& index, const int64_t* filter,
             const int64_t* keys, size_t count, int64_t constant);
  [[nodiscard]] size_t Next(size_t* row, size_t* accepted);

 private:
  struct Candidate {
    size_t row;
    uint64_t hash;
  };
  const JitInt64Kernels* kernel_{nullptr};
  const PipelineJoinHashIndex* index_{nullptr};
  PipelineJoinHashIndex::Int64Slots slots_{};
  const int64_t* filter_{nullptr};
  const int64_t* keys_{nullptr};
  size_t count_{0};
  int64_t constant_{0};
  size_t next_{0};
  uint64_t direct_cursor_{0};
  Mode mode_{Mode::kDirect};
  std::vector<uint8_t> mask_;
  std::vector<Candidate> candidates_;
};

// Stage 1 adaptive probe source:
// - When `!join_ctx->spilled`, pulls probe subpipeline chunks streamingly and
//   probes `join_ctx->hash_index` in O(1) probe RAM (plus Right/Full outer
//   unmatched build emission at EOF).
// - When `join_ctx->spilled`, partitions probe chunks across identical radix
//   buckets and runs partition-by-partition Grace Hash Join (with recursive
//   splitting & Sort-Merge `ExternalSorter` fallback on skew).
class OocAdaptiveHashProbeSource final : public PipelineSource {
 public:
  struct ActiveProbeRowState {
    bool active{false};
    bool matched_any{false};
    bool has_non_safe_null{false};
    uint64_t gidx{0};
    size_t next_entry{PipelineJoinHashIndex::kNil};
    Row row;
    RowPosition pos;

    void Reset() {
      active = false;
      matched_any = false;
      has_non_safe_null = false;
      gidx = 0;
      next_entry = PipelineJoinHashIndex::kNil;
      row = Row();
      pos = RowPosition();
    }
  };

  OocAdaptiveHashProbeSource(
      std::shared_ptr<OocHashJoinContext> join_ctx,
      std::shared_ptr<PipelineSource> probe_source,
      std::vector<std::shared_ptr<PipelineOperator>> probe_ops,
      std::string label = "HashJoin");
  OocAdaptiveHashProbeSource(const OocAdaptiveHashProbeSource&) = delete;
  OocAdaptiveHashProbeSource& operator=(const OocAdaptiveHashProbeSource&) =
      delete;
  OocAdaptiveHashProbeSource(OocAdaptiveHashProbeSource&&) = delete;
  OocAdaptiveHashProbeSource& operator=(OocAdaptiveHashProbeSource&&) = delete;
  ~OocAdaptiveHashProbeSource() override;

  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  StatusOr<bool> NextBatchParallel(PipelineContext* ctx, size_t worker_id,
                                   DataChunk* out, size_t max_rows) override;
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;
  struct PendingJoinPair {
    std::vector<SpillSegmentId> build_segs;
    uint64_t build_rows{0};
    uint64_t build_bytes{0};
    uint64_t build_parent_bytes{0};
    SpillSegmentId probe_seg{kInvalidSpillSegmentId};
    uint64_t probe_rows{0};
    uint64_t probe_bytes{0};
    uint32_t depth{0};
    uint32_t bit_offset{0};
  };

  struct GracePartitionCursor;
  struct HybridGraceProbeState;
  struct ParallelProbeWorkerState;

  [[nodiscard]] Status PullNextProbeChunk(PipelineContext* ctx, DataChunk* out);
  void EnableFilteredProbe();
  [[nodiscard]] bool StartFilteredProbe(const DataChunk& batch);
  [[nodiscard]] Status OpenHybridGraceProbe(PipelineContext* ctx);
  [[nodiscard]] Status FinishHybridGracePartitioning(PipelineContext* ctx);
  [[nodiscard]] Status PrepareGracePartitions(PipelineContext* ctx);
  [[nodiscard]] Status AdvanceGraceCursor(PipelineContext* ctx);
  [[nodiscard]] Status OpenNextPartitionPair(PipelineContext* ctx,
                                             PendingJoinPair pair);
  void CleanupGracePairs() noexcept;

  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::shared_ptr<PipelineSource> probe_source_;
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops_;
  std::string label_;

  bool opened_{false};
  bool probe_stream_opened_{false};
  bool probe_eof_{false};
  bool drain_unmatched_build_{false};
  size_t unmatched_build_idx_{0};

  // Streaming in-memory probe state:
  DataChunk active_probe_chunk_;
  size_t active_probe_row_{0};
  size_t batch_chain_cursor_{PipelineJoinHashIndex::kNil};
  std::vector<uint32_t> probe_match_indices_;
  std::vector<uint32_t> build_match_indices_;
  ActiveProbeRowState active_probe_state_;
  std::string key_scratch_;
  struct FilteredProbePredicate {
    slot_t column;
    slot_t key;
    BinaryOperation operation;
    int64_t constant;
  };
  std::optional<FilteredProbePredicate> filtered_probe_predicate_;
  const Schema* filtered_probe_input_{nullptr};
  size_t filtered_probe_filter_idx_{0};
  std::vector<slot_t> filtered_probe_output_slots_;
  std::optional<FilteredHashProbe::Mode> forced_probe_mode_;
  std::optional<JitInt64Kernels> direct_probe_kernel_;
  std::optional<JitInt64Kernels> compact_probe_kernel_;
  FilteredHashProbe filtered_probe_;
  size_t filtered_probe_rows_seen_{0};
  size_t direct_probe_batches_{0};
  size_t compact_probe_batches_{0};
  bool filtered_probe_active_{false};
  bool filtered_probe_exact_runtime_filter_{false};

  // Spilled Grace Hash state:
  std::vector<PendingJoinPair> pending_pairs_;
  std::unique_ptr<GracePartitionCursor> active_pair_cursor_;
  std::unique_ptr<HybridGraceProbeState> hybrid_state_;
  std::vector<std::unique_ptr<ParallelProbeWorkerState>> parallel_workers_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  friend class OocFusedHashProbeAggSink;
};

// Stage 1 fused hash-join probe + group/scalar aggregation sink:
// - Consumes the probe stream directly after `OocHashBuildSink` completes.
// - When `!join_ctx->spilled`, probes `join_ctx->hash_index` directly (lock-
//   free across parallel workers for INT64 keys, shared-lock protected for
//   VARCHAR CI promotion), applies any post-join filter/projection operators,
//   and feeds per-worker scratch chunks straight into `OocGroupAggSink`.
// - When `join_ctx->spilled`, runs at dop=1, radix-partitions incoming probe
//   rows into Grace buckets during `Consume`, and in `Finalize` runs the exact
//   OOC Grace partition/skew cursor into `OocGroupAggSink`.
class OocFusedHashProbeAggSink final : public PipelineSink {
 public:
  OocFusedHashProbeAggSink(
      std::shared_ptr<OocHashJoinContext> join_ctx,
      std::vector<std::shared_ptr<PipelineOperator>> post_join_ops,
      std::shared_ptr<OocGroupAggSink> agg_sink,
      std::string label = "FusedHashProbeAgg");
  OocFusedHashProbeAggSink(const OocFusedHashProbeAggSink&) = delete;
  OocFusedHashProbeAggSink& operator=(const OocFusedHashProbeAggSink&) = delete;
  OocFusedHashProbeAggSink(OocFusedHashProbeAggSink&&) = delete;
  OocFusedHashProbeAggSink& operator=(OocFusedHashProbeAggSink&&) = delete;
  ~OocFusedHashProbeAggSink() override;

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override;
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{64} << 10;
  }
  [[nodiscard]] size_t WorkerCount() const noexcept { return worker_count_; }
  [[nodiscard]] OocGroupAggSink* AggSink() noexcept { return agg_sink_.get(); }
  [[nodiscard]] const OocGroupAggSink* AggSink() const noexcept {
    return agg_sink_.get();
  }

  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct FastScalarAggSpec {
    enum class Kind : uint8_t { kCountStar, kCountCol, kSumInt64 };
    Kind kind{Kind::kCountStar};
    slot_t probe_col{0};
  };

  struct FastScalarAggState {
    uint64_t count{0};
    int64_t int_sum{0};
  };

  struct alignas(64) WorkerState {
    DataChunk joined_scratch;
    DataChunk post_scratch;
    std::vector<std::shared_ptr<PipelineOperator>> post_ops;
    std::string key_scratch;
    OocAdaptiveHashProbeSource::ActiveProbeRowState probe_state;
    std::vector<uint32_t> probe_match_indices;
    std::vector<uint32_t> build_match_indices;
    std::vector<FastScalarAggState> fast_aggs;
    size_t actual_probe_rows{0};
    size_t join_matches{0};
    size_t dynamic_filter_probe_rows{0};
    size_t dynamic_filter_rejected{0};
    size_t dynamic_filter_null_rejected{0};
  };

  struct SpilledGraceState;

  [[nodiscard]] bool RebuildChainCounts(PipelineContext* ctx,
                                        std::string* key_scratch);
  void ReleaseChainCounts() noexcept;
  [[nodiscard]] Status ConsumeFastScalar(PipelineContext* ctx, WorkerState* w,
                                         const DataChunk& input);
  [[nodiscard]] Status FlushJoinedChunk(PipelineContext* ctx, size_t worker_id,
                                        WorkerState* w);
  [[nodiscard]] Status ConsumeInMemory(PipelineContext* ctx, size_t worker_id,
                                       const DataChunk& input);
  [[nodiscard]] Status ConsumeSpilled(PipelineContext* ctx,
                                      const DataChunk& input);
  void RenderTree(std::ostream& out, int indent, bool is_dump) const;

  std::shared_ptr<OocHashJoinContext> join_ctx_;
  std::vector<std::shared_ptr<PipelineOperator>> post_join_ops_;
  std::shared_ptr<OocGroupAggSink> agg_sink_;
  std::string label_;

  size_t worker_count_{1};
  bool spilled_build_{false};
  bool hybrid_p0_active_{false};
  bool skip_empty_build_{false};
  bool probe_only_scalar_fast_path_{false};
  bool has_possible_varchar_probe_key_{false};
  std::atomic<bool> all_varchar_keys_ci_{false};
  std::vector<FastScalarAggSpec> fast_agg_specs_;
  std::vector<uint32_t> chain_len_by_head_row_;
  size_t chain_len_bytes_{0};
  std::vector<WorkerState> workers_;
  std::shared_mutex ci_index_mu_;
  std::unique_ptr<SpilledGraceState> spilled_state_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
};

// Out-of-core Window function evaluation sink (`ooca-v2.md` §5.3 P3b).
//
// Buffers input rows up to max(kMinWindowMemBudget, budget_bytes_ / 2)
// on small inputs (zero spill
// overhead and native input-order preservation), then transitions to sorted
// `ExternalSorter` passes grouped by unique `(PARTITION BY, ORDER BY)` specs:
// - Normal partitions (`<= max(16 KiB, B_op / 2)`) evaluate via canonical
// `ComputeOneWindow`.
// - Overflowing single partitions (G4 skew: e.g. `no PARTITION BY` over 1M+
//   rows under tiny `B_op`) spill to a single `SpillStore` segment in exact
//   sorted order and evaluate stream-by-stream (`O(1)` ranking/lag/lead/prefix
//   accumulators + bounded-memory sliding frame cursors) within `B_op`.
class OocWindowSink final : public PipelineSink {
 public:
  explicit OocWindowSink(Schema input_schema, Schema output_schema,
                         std::vector<NamedExpression> outputs,
                         bool preserve_input_order = false,
                         bool spill_capable_plan = false,
                         size_t plan_memory_budget_bytes = 0,
                         bool input_partition_ordered = false);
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
  [[nodiscard]] bool TryEnableRowNumberLimit(size_t win_idx, size_t limit);
  [[nodiscard]] std::optional<size_t> RowNumberLimit() const noexcept {
    return row_number_limit_;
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
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{256} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status Combine(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  Status OnSpillRequested(PipelineContext* ctx, size_t worker_id) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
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

  struct CallSpec {
    size_t output_idx{0};
    const WindowFunctionCallExpression* expr{nullptr};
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
  struct RowNumberTopKState;
  struct RowNumberTopKWorker;

  Status BuildGroups();
  Status AppendKeyedRow(PipelineContext* ctx, Row&& base_row, uint64_t seq,
                        const SpecGroup& group, ExternalSorter* sorter) const;
  Status StartSorterFromBufferedRows(
      PipelineContext* ctx, size_t budget_bytes, bool force_spill,
      std::vector<Row>* rows, size_t* bytes_counter,
      std::unique_ptr<ExternalSorter>* sorter_out);
  Status TransitionTopKToOoc(PipelineContext* ctx);
  static Status TransitionTopKWorkerToOoc(
      PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
      const SpecGroup& group, RowNumberTopKWorker* w,
      const std::shared_ptr<std::atomic<bool>>& runtime_spilled);
  static Status ConsumeRowNumberTopKState(
      PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
      const SpecGroup& grp, const DataChunk& input, bool always_spill,
      RowNumberTopKState* st, uint64_t* next_seq, uint64_t seq_step,
      size_t* buffered_bytes, size_t in_mem_budget,
      std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
      const std::function<Status()>& transition_to_ooc,
      const std::function<ExternalSorter*()>& get_sorter,
      const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
      bool* worker_spilled);
  Status ConsumeRowNumberTopK(PipelineContext* ctx, const DataChunk& input,
                              bool always_spill);
  StatusOr<std::shared_ptr<PipelineSource>> FinalizeRowNumberTopK(
      PipelineContext* ctx);
  Status TransitionToOoc(PipelineContext* ctx);
  Status FlushCurrentStreamPartition(PipelineContext* ctx);

  Schema input_schema_;
  Schema output_schema_;
  std::vector<NamedExpression> outputs_;
  bool preserve_input_order_{false};
  bool spill_capable_plan_{false};
  size_t plan_memory_budget_bytes_{0};
  bool input_partition_ordered_{false};
  std::optional<size_t> row_number_limit_;
  bool partition_stream_mode_{false};
  bool row_number_topk_active_{false};

  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  size_t in_mem_budget_{0};
  std::vector<SpecGroup> groups_;

  bool ooc_mode_{false};
  uint64_t next_seq_{0};
  uint64_t input_rows_{0};
  size_t buffered_bytes_{0};
  std::vector<Row> in_mem_rows_;
  std::unique_ptr<ExternalSorter> stage0_sorter_;
  std::unique_ptr<SpillableStore> passthrough_store_;

  // Partition-at-a-time streaming state (active when `partition_stream_mode_`
  // is true: upstream guarantees rows sharing `PARTITION BY` arrive together).
  bool have_cur_part_key_{false};
  std::vector<Value> cur_part_key_;
  std::vector<Row> cur_part_rows_;
  size_t cur_part_bytes_{0};
  std::unique_ptr<ExternalSorter> cur_part_sorter_;
  std::unique_ptr<SpillableStore> streamed_output_store_;
  Status stream_flush_failure_{Status::kSuccess};
  std::unique_ptr<RowNumberTopKState> topk_state_;
  std::vector<std::unique_ptr<RowNumberTopKWorker>> topk_workers_;
  bool parallel_topk_mode_{false};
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
};

// --- 6. OOC SetOperations, IncrementalSort & Multi-Index/Scan Leaves (P3b) ---

struct OocSetOpInputStream {
  std::shared_ptr<PipelineSource> source;
  std::vector<std::shared_ptr<PipelineOperator>> operators;
  Schema schema;
};

// Streaming concatenation (`UNION ALL` without ORDER BY).
class OocConcatSource final : public PipelineSource {
 public:
  OocConcatSource(std::vector<OocSetOpInputStream> inputs, Schema output_schema,
                  const std::vector<ValueType>& common_types = {});

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::vector<OocSetOpInputStream> inputs_;
  Schema output_schema_;
  std::vector<ValueType> common_types_;
  Status common_type_status_{Status::kSuccess};
  size_t active_idx_{0};
  bool opened_{false};
  bool cur_child_eof_{false};
};

// Streaming K-way ordered merge (`UNION ALL` with pre-sorted children).
class OocMergeAppendSource final : public PipelineSource {
 public:
  OocMergeAppendSource(std::vector<OocSetOpInputStream> inputs,
                       std::vector<OocSortSink::KeySpec> order_keys,
                       Schema output_schema,
                       const std::vector<ValueType>& common_types = {});

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return "MergeAppend"; }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct Cursor {
    OocSetOpInputStream stream;
    DataChunk chunk;
    size_t row_idx{0};
    bool eof{false};
    std::vector<Value> cached_keys;
  };

  [[nodiscard]] int CompareHeads(size_t lhs_idx, size_t rhs_idx) const;

  std::vector<Cursor> cursors_;
  std::vector<size_t> heap_;
  std::vector<OocSortSink::KeySpec> order_keys_;
  std::vector<SortKeyOrder> key_orders_;
  Schema output_schema_;
  std::vector<ValueType> common_types_;
  Status common_type_status_{Status::kSuccess};
};

// Shared coordinator for OOC set operations (`UNION`, `INTERSECT [ALL]`,
// `EXCEPT [ALL]`). Receives chunks from all children via `OocSetOpInputSink`,
// spills into `RecursivePartitioner` whenever exceeding `B_op`, and yields
// `OocSetOpOutputSource` (which uses `ExternalSorter` skew fallback on any
// oversized partition).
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
  Status ConsumeFromSource(PipelineContext* ctx, size_t source_idx,
                           const DataChunk& input);
  Status OnSpillRequested(PipelineContext* ctx);
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(PipelineContext* ctx);

  void DumpExplain(std::ostream& out, int indent) const;

 private:
  Status TransitionToSpill(PipelineContext* ctx);
  Status CoerceRow(Row* row, size_t expected_cols) const;

  std::mutex mu_;
  SetOperationKind operation_;
  Schema output_schema_;
  size_t num_sources_{0};
  std::vector<ValueType> common_types_;
  std::vector<bool> col_has_ci_;
  Status common_type_status_{Status::kSuccess};
  std::optional<size_t> width_;

  bool initialized_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t budget_bytes_{0};
  size_t in_mem_budget_{0};
  size_t mem_bytes_{0};
  size_t int64_index_bytes_{0};
  bool spilled_{false};
  bool type_widened_after_spill_{false};
  std::vector<std::vector<Row>> in_mem_rows_;
  std::unique_ptr<RecursivePartitioner> partitioner_;
  std::vector<OocSetOpExplainRef> explain_sources_;
};

class OocSetOpInputSink final : public PipelineSink {
 public:
  OocSetOpInputSink(std::shared_ptr<OocSetOpCoordinator> coord,
                    size_t source_idx, bool is_final,
                    std::shared_ptr<PipelineSource> explain_src);

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* ctx, size_t worker_count) override;
  Status Consume(PipelineContext* ctx, size_t worker_id,
                 const DataChunk& input) override;
  Status OnSpillRequested(PipelineContext* ctx) override;
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::shared_ptr<OocSetOpCoordinator> coord_;
  size_t source_idx_{0};
  bool is_final_{false};
  std::weak_ptr<PipelineSource> explain_src_;
  std::string explain_fallback_;
};

// Streaming IncrementalSort (`IncrementalSortPlan`): groups runs sharing equal
// `prefix_keys`, sorts each run by `suffix_keys` in bounded `ExternalSorter`
// (`<= B_op`) and emits it before reading the next. There is no LIMIT
// early-stop here: a retained LimitOp downstream applies the cutoff.
class IncrementalSortSource final : public PipelineSource {
 public:
  IncrementalSortSource(std::shared_ptr<PipelineSource> upstream_source,
                        std::vector<std::shared_ptr<PipelineOperator>> ops,
                        Schema schema,
                        std::vector<OocSortSink::KeySpec> prefix_keys,
                        std::vector<OocSortSink::KeySpec> suffix_keys);

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
  DataChunk in_chunk_;
  size_t in_idx_{0};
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
};

// Passthrough explain wrapper for `IndexSkipScanPlan`.
class IndexSkipScanSource final : public PipelineSource {
 public:
  IndexSkipScanSource(std::shared_ptr<PipelineSource> inner_source,
                      std::vector<std::shared_ptr<PipelineOperator>> ops,
                      Schema schema);

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override {
    return "IndexSkipScan";
  }
  void Explain(std::ostream& out, int indent) const override;
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::shared_ptr<PipelineSource> inner_source_;
  std::vector<std::shared_ptr<PipelineOperator>> ops_;
  Schema schema_;
};

// Streaming 1-row MinMax index leaf source (`MinMaxIndexPlan`).
class MinMaxIndexSource final : public PipelineSource {
 public:
  MinMaxIndexSource(std::shared_ptr<PipelineSource> child_source,
                    std::vector<std::shared_ptr<PipelineOperator>> ops,
                    Schema out_schema, size_t value_slot);

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
};

struct OocIndexRange {
  const Index* index{nullptr};
  std::vector<Value> begin_key;
  std::vector<Value> end_key;
};

using OocScanFallbackFactory =
    std::function<std::shared_ptr<PipelineSource>(PipelineContext*)>;

// OOC Bitmap Index Scan (`BitmapScanPlan`): sorts & merges/intersects per-range
// `RowPosition` streams via `ExternalSorter` (strictly `<= B_op` RAM), then
// fetches heap rows + applies residual predicate.
class OocBitmapScanSource final : public PipelineSource {
 public:
  OocBitmapScanSource(const Table* table, std::vector<OocIndexRange> ranges,
                      bool is_and, Expression where, Schema schema,
                      OocScanFallbackFactory fallback_factory = {});

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
};

// OOC Multi-Index Covering Scan (`MultiIndexCoveringScanPlan`): sorts each
// participant index's `(RowPosition, heap_needed, covered_cols...)` via
// `ExternalSorter` (splitting `B_op` across participants with a 16 KiB
// per-participant floor) and streams K-way intersection.
class OocMultiIndexCoveringSource final : public PipelineSource {
 public:
  OocMultiIndexCoveringSource(const Table* table,
                              std::vector<OocIndexRange> participants,
                              Expression where,
                              std::vector<slot_t> covered_slots,
                              Schema output_schema, bool force_fallback = false,
                              OocScanFallbackFactory fallback_factory = {});

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
};

// --- 7. OOC MergeJoin, BandJoin, CrossJoin/BNL, RecursiveCte, Apply (P3b) ---

// Streaming two-cursor MergeJoin (`MergeJoinPlan`). Buffers at most one
// equal-key right run inside `SpillableStore` using a working budget floored
// at 16 KiB (`max(16 KiB, B_op)`; for tiny grants this floor can exceed the
// operator's requested budget) and tracks right-outer matches via a compact
// packed bitset.
class OocMergeJoinSource final : public PipelineSource {
 public:
  OocMergeJoinSource(OocSetOpInputStream left, OocSetOpInputStream right,
                     std::vector<slot_t> left_cols,
                     std::vector<slot_t> right_cols, JoinKind kind,
                     size_t left_width, size_t right_width, Expression residual,
                     Schema residual_schema, Schema output_schema);
  ~OocMergeJoinSource() override;

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "MergeJoin"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct RowCursor {
    OocSetOpInputStream stream;
    DataChunk chunk;
    size_t idx{0};
    bool eof{false};
    bool has_cur{false};
    Row cur;
    RowPosition cur_pos;
  };

  static Status AdvanceCursor(PipelineContext* ctx, RowCursor* c);
  [[nodiscard]] int CompareKeys(const Row& l, const Row& r) const;
  [[nodiscard]] int CompareLeftKeys(const Row& a, const Row& b) const;
  [[nodiscard]] static bool KeyCannotMatch(const Row& row,
                                           const std::vector<slot_t>& cols);
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& l, const Row& r) const;
  Status EmitNextMatchChunk(PipelineContext* ctx, DataChunk* out,
                            size_t max_rows);

  RowCursor left_;
  RowCursor right_;
  std::vector<slot_t> left_cols_;
  std::vector<slot_t> right_cols_;
  JoinKind kind_{JoinKind::kInner};
  size_t left_width_{0};
  size_t right_width_{0};
  Expression residual_;
  std::vector<Expression> residual_conjuncts_;
  Schema residual_schema_;
  Schema output_schema_;
  size_t budget_bytes_{0};

  // Active equal-key run cross-product state:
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
  DataChunk active_right_chunk_;
  size_t active_right_idx_{0};
  uint64_t active_right_global_idx_{0};
  bool draining_unmatched_right_{false};
  DataChunk unmatched_right_chunk_;
  size_t unmatched_right_idx_{0};
  uint64_t unmatched_right_global_idx_{0};
};

struct OocAppendableChunkStore;

// Streaming/spilling BandJoin (`BandJoinPlan`): emits directly in left-major
// order without any external pair sorter.
// - For monotonic `>` / `>=` without `kRightOuter`/`kFullOuter`: pulls right
//   chunks lazily on-demand only while `right_key <= current_left_key`, caching
//   pulled chunks in an OOC `OocAppendableChunkStore` (stopping immediately on
//   empty left or downstream LIMIT).
// - For `<` / `<=` or `kRightOuter`/`kFullOuter`: drains right into
//   `OocAppendableChunkStore` with chunk-level `[min_key, max_key]` bounds and
//   emits left-major directly per left row (skipping non-matching chunks).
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
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
  void EmitUnmatchedLeftRow(DataChunk* out) const;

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

  // Left row streaming state (O(1) memory):
  bool left_eof_{false};
  DataChunk in_left_chunk_;
  size_t in_left_idx_{0};
  bool has_cur_left_{false};
  Row cur_left_row_;
  RowPosition cur_left_pos_;
  std::optional<int64_t> cur_left_key_;
  bool cur_left_matched_{false};
  uint64_t cur_left_matches_{0};

  // Right scan state (replay cache + lazy right lookahead):
  bool right_opened_{false};
  bool right_stream_eof_{false};
  DataChunk right_lookahead_chunk_;
  size_t right_lookahead_idx_{0};
  size_t right_lookahead_validated_idx_{0};
  RightScanPhase right_phase_{RightScanPhase::kIdle};
  DataChunk cur_right_chunk_;
  size_t cur_right_idx_{0};
  uint64_t cur_right_chunk_start_gidx_{0};
  uint64_t cur_right_global_idx_{0};
  bool right_cursor_needs_reseek_{false};

  // Right-outer unmatched flush state:
  bool flushing_right_outer_{false};
  bool right_outer_done_{false};
  uint64_t right_outer_global_idx_{0};
};

// Shared build context for non-equi ProductPlan (`CrossJoin` / BNL).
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

  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return true;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return size_t{128} << 10;
  }
  Status Init(PipelineContext* pctx, size_t worker_count) override;
  Status Consume(PipelineContext* pctx, size_t worker_id,
                 const DataChunk& input) override;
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

class
    OocCrossJoinProbeSource final  // NOLINT(cppcoreguidelines-special-member-functions):
                                   // scope-owned cleanup.
    : public PipelineSource {
 public:
  OocCrossJoinProbeSource(std::shared_ptr<OocCrossJoinContext> cross_ctx,
                          OocSetOpInputStream left_stream);
  ~OocCrossJoinProbeSource() override;

  Status Open(PipelineContext* ctx) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  StatusOr<bool> NextBatchParallel(PipelineContext* ctx, size_t worker_id,
                                   DataChunk* out, size_t max_rows) override;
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

  struct DisjunctiveJoinIndex;

  [[nodiscard]] Status InitRightState(PipelineContext* ctx);
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& left_row,
                                          const Row& right_row) const;
  Status FillNextLeftBlock(PipelineContext* ctx);
  [[nodiscard]] StatusOr<bool> NextDisjunctiveBatch(PipelineContext* ctx,
                                                    DataChunk* out,
                                                    size_t max_rows);

  std::shared_ptr<OocCrossJoinContext> cross_ctx_;
  OocSetOpInputStream left_;
  std::unique_ptr<DisjunctiveJoinIndex> disj_index_;
  bool left_eof_{false};
  DataChunk in_left_chunk_;
  size_t in_left_idx_{0};
  std::vector<LeftEntry> left_block_;
  std::vector<uint64_t> right_matched_bits_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t left_block_charged_bytes_{0};
  size_t right_bits_charged_bytes_{0};
  std::vector<DataChunk> right_cache_;
  size_t right_cache_bytes_{0};
  bool right_cached_{false};
  size_t right_cache_chunk_idx_{0};

  bool scanning_right_{false};
  DataChunk cur_right_chunk_;
  size_t cur_right_row_idx_{0};
  uint64_t cur_right_global_idx_{0};
  size_t left_scan_idx_{0};
  // Left-major output for in-memory right_cache_; true Block Nested Loop
  // (outer left_block_ x single spilled right pass) when right_store spilled.
  bool right_pass_at_start_{false};
  uint64_t spilled_right_resets_{0};

  bool flushing_left_unmatched_{false};
  size_t left_flush_idx_{0};
  bool flushing_right_unmatched_{false};
  bool right_outer_done_{false};
  uint64_t right_flush_global_idx_{0};
  struct ParallelWorkerState {
    DataChunk left_chunk;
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
  };
  std::vector<std::unique_ptr<ParallelWorkerState>> parallel_workers_;
  std::mutex parallel_fallback_mu_;
  bool parallel_serial_fallback_{false};
};

// Lazy streaming Cross / BNL Join source for non-RightOuter/FullOuter shapes
// (`kInner`, `kLeftOuter`, `kSemi`, `kAnti`, `kSingle`, `kMark`):
// - Pulls the first left row BEFORE touching right (0 right rows on empty
//   left).
// - Streams right chunks on-demand for left row 0 while caching pulled chunks
//   in an OOC `OocAppendableChunkStore`, emitting matches immediately so
//   downstream LIMIT never drains right.
// - Replays cached right chunks on subsequent left rows, resuming streaming
//   from `right_` if an earlier left row exited early (e.g. `kSemi`/`kAnti`).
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
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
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

  [[nodiscard]] Status InitRightState(PipelineContext* ctx);
  [[nodiscard]] StatusOr<bool> PairPasses(const Row& left_row,
                                          const Row& right_row) const;
  [[nodiscard]] Status EnsureRightOpened(PipelineContext* ctx);
  [[nodiscard]] Status PullNextLeftRow(PipelineContext* ctx);
  void EmitUnmatchedLeftRow(DataChunk* out) const;

  std::shared_ptr<OocCrossJoinContext> cross_ctx_;
  OocSetOpInputStream left_;
  OocSetOpInputStream right_;
  size_t budget_bytes_{0};
  std::unique_ptr<OocAppendableChunkStore> right_cache_;

  bool left_eof_{false};
  DataChunk in_left_chunk_;
  size_t in_left_idx_{0};
  bool has_cur_left_{false};
  Row cur_left_row_;
  RowPosition cur_left_pos_;
  bool cur_left_matched_{false};
  uint64_t cur_left_matches_{0};

  bool right_opened_{false};
  bool right_stream_eof_{false};
  RightScanPhase right_phase_{RightScanPhase::kIdle};
  DataChunk cur_right_chunk_;
  size_t cur_right_idx_{0};
  uint64_t cur_right_gidx_{0};
  bool right_cursor_needs_reseek_{false};
};

// OOC Recursive CTE evaluator (`RecursiveCtePlan`): replaces unbounded memory
// accumulation with `SpillableStore` result/delta working sets + OOC sorted
// anti-join deduplication when `UNION` distinct exceeds `B_op`.
class OocRecursiveCteSource final : public PipelineSource {
 public:
  OocRecursiveCteSource(std::string cte_name,
                        std::shared_ptr<const SelectStatement> body,
                        std::optional<RecursiveDepthSpec> depth_spec,
                        Schema output_schema);
  ~OocRecursiveCteSource() override;

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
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
  std::shared_ptr<const SelectStatement> body_;
  std::optional<RecursiveDepthSpec> depth_spec_;
  Schema output_schema_;

  std::unique_ptr<SpillableStore> result_store_;
  DataChunk pending_chunk_;
  size_t pending_offset_{0};
  bool initialized_{false};
};

// OOC Correlated Apply / Lateral Join (`ApplyPlan`): streams outer batches,
// caches correlated inner results up to max(kMinJoinMemBudget, B_op / 2)
// LRU bytes, or spills
// uncorrelated/large inner subplans cleanly via `SpillableStore`.
class OocApplySource final : public PipelineSource {
 public:
  OocApplySource(OocSetOpInputStream outer,
                 std::optional<OocSetOpInputStream> inner_plan_stream,
                 Schema outer_schema,
                 std::shared_ptr<const SelectStatement> inner_query,
                 std::string inner_alias, Expression predicate, JoinKind kind,
                 Schema output_schema);
  ~OocApplySource() override;

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  [[nodiscard]] std::string Describe() const override { return "Apply"; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  struct LruEntry {
    Row key;
    // Shared immutable rows: the cache and the active consumer both hold a
    // reference instead of deep-copying the whole inner result on every hit.
    std::shared_ptr<const std::vector<Row>> rows;
    size_t bytes{0};
    // Cheap pre-filter for the bounded LRU probe: only rows hashing to the
    // same value need the (collation-aware) exact equality check.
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

  // Uncorrelated static inner child spilled/cached once via SpillableStore:
  bool static_inner_ready_{false};
  std::unique_ptr<SpillableStore> static_inner_store_;

  // Bounded LRU cache for correlated inner queries
  // (max(kMinJoinMemBudget, B_op / 2)):
  bool allow_lru_cache_{true};
  std::list<LruEntry> lru_cache_;
  std::unordered_multimap<size_t, std::list<LruEntry>::iterator> lru_index_;
  size_t lru_bytes_{0};
  size_t active_inner_res_bytes_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> grant_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;

  // Active outer row streaming state:
  DataChunk outer_chunk_;
  size_t outer_idx_{0};
  bool outer_eof_{false};
  bool has_outer_row_{false};
  Row cur_outer_row_;
  RowPosition cur_outer_pos_;
  bool matched_any_{false};
  // Mutable build buffer for a freshly evaluated inner result; once complete
  // it is moved into an immutable shared view used by the cache and reader.
  std::vector<Row> active_inner_rows_;
  std::shared_ptr<const std::vector<Row>> active_inner_view_;
  std::unique_ptr<SpillableStore> active_inner_spill_;
  bool reading_inner_spill_{false};
  DataChunk active_inner_chunk_;
  size_t active_inner_chunk_idx_{0};
  size_t active_inner_idx_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_SINKS_HPP
