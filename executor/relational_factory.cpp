/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
//
// Relational factory (the relational factory split): every
// PlanBase::EmitExecutor implementation lives here so the plan layer carries
// logical information only and never includes executor headers. Plans expose
// an opaque Executor handle (plan/plan.hpp forward declares ExecutorBase);
// this translation unit owns the concrete executors they build.

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/set_operation.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/apply.hpp"
#include "executor/band_join.hpp"
#include "executor/batch_nested_loop_join.hpp"
#include "executor/bitmap_scan.hpp"
#include "executor/constant_executor.hpp"
#include "executor/cross_join.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/distinct.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/grouped_aggregate.hpp"
#include "executor/hash_join.hpp"
#include "executor/incremental_sort.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/limit.hpp"
#include "executor/lookup_join.hpp"
#include "executor/merge_append.hpp"
#include "executor/merge_join.hpp"
#include "executor/minmax_index.hpp"
#include "executor/multi_index_covering_scan.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_hash_join.hpp"
#include "executor/parallel_index_scan.hpp"
#include "executor/parallel_merge_join.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/recursive_cte.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/set_operation.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/sort.hpp"
#include "executor/table_sample.hpp"
#include "executor/topn.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
#include "executor/window.hpp"
#include "executor/zigzag_join.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "page/row_position.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/parallel_thresholds.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/relational_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {
// EmitExecutor returns an opaque Executor, not StatusOr: carry a preparation
// failure as a sticky executor status so the caller sees it after exhaustion.
class FailedScanExecutor final : public ExecutorBase {
 public:
  explicit FailedScanExecutor(Status status) : status_(std::move(status)) {}
  size_t NextBatch(DataChunk* /*destination*/, size_t /*max_rows*/) override {
    return 0;
  }
  void Dump(std::ostream& o, int indent) const override {
    o << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "BitmapScan(failed)";
  }
  Status GetStatus() const override { return status_; }

 private:
  Status status_;
};
}  // namespace

Executor RelationalPlan::EmitExecutor(TransactionContext& context) const {
  return std::make_shared<RelationalExecutor>(context, statement_);
}

Executor GroupByPlan::EmitExecutor(TransactionContext& context) const {
  return EmitGroupedFinishExecutor(context, child_, statement_);
}

Executor UnnestPlan::EmitExecutor(TransactionContext& ctx) const {
  Schema child_schema = child_ ? child_->GetSchema() : Schema();
  Executor child_exec =
      child_ ? child_->EmitExecutor(ctx)
             : std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
  return std::make_shared<UnnestExecutor>(
      ctx, std::move(child_schema), std::move(child_exec), unnest_expr_, alias_,
      offset_alias_, false, UnnestSection());
}

Executor ApplyPlan::EmitExecutor(TransactionContext& ctx) const {
  Schema child_schema = child_ ? child_->GetSchema() : Schema();
  Executor child_exec =
      child_ ? child_->EmitExecutor(ctx)
             : std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
  Executor inner_exec =
      inner_child_ ? inner_child_->EmitExecutor(ctx) : nullptr;
  return std::make_shared<ApplyExecutor>(
      ctx, std::move(child_schema), std::move(child_exec), inner_query_, alias_,
      std::move(inner_exec), predicate_, kind_, schema_,
      inner_child_ ? inner_child_->GetSchema() : Schema());
}

Executor RecursiveCtePlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<RecursiveCteExecutor>(ctx, cte_name_, body_,
                                                depth_spec_, schema_);
}

Executor WindowPlan::EmitExecutor(TransactionContext& ctx) const {
  Executor child_exec =
      child_ ? child_->EmitExecutor(ctx)
             : std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
  return std::make_shared<WindowExecutor>(
      ctx, std::move(child_exec), GetSchema(), WindowOutputs(),
      WindowExecutor::Options{
          .memory_budget_bytes = Memory().memory_budget_bytes,
          .spill_partition_count = Memory().spill_partition_count});
}

// Streaming pass-through that surfaces a relation rename in EXPLAIN/Dump
// output; rows and row positions flow through untouched. It used to live in
// plan/relation_rename_plan.hpp and moved here with the rest of the factory.
class RelationRenameExecutor final : public ExecutorBase {
 public:
  RelationRenameExecutor(Executor src, std::string relation,
                         std::string physical)
      : src_(std::move(src)),
        relation_(std::move(relation)),
        physical_(std::move(physical)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    const size_t count = src_->NextBatch(destination, max_rows);
    if (count == 0) {
      FailWithChildOf(*src_);
    }
    return count;
  }
  void Dump(std::ostream& o, int indent) const override;
  // Renaming is layout-transparent (rows and positions pass through
  // untouched), so a dynamic join filter addressed by slot reaches the scan
  // below unchanged. This is what makes the filter reach the storage-level
  // pre-decode rejection instead of stopping at this decorator.
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override {
    return src_->AttachRuntimeFilter(group, column, type);
  }

 private:
  Executor src_;
  std::string relation_;
  std::string physical_;
};

void RelationRenameExecutor::Dump(std::ostream& o, int indent) const {
  o << "Rename: " << physical_ << " AS " << relation_ << "\n"
    << Indent(static_cast<size_t>(indent) + 2);
  src_->Dump(o, indent + 2);
}

Executor FullScanPlan::EmitExecutor(TransactionContext& txn) const {
  // A morsel-parallel scan with the morsel-ordered handoff still delivers
  // stored-chain order (D-9), so a clustered-order proof no longer forces the
  // single-threaded FullScan; the ordered parallel scan just refuses row
  // filter pushdown (deferred-row parking would reorder). IsOrderedBy
  // consults EmitsChainOrderedScan, so the two never disagree.
  //
  // DML source scans (lock_rows_) must resolve rows under a write intent; the
  // morsel-based ParallelScan has no such hook, so they stay on the
  // single-threaded FullScan.  TINYLAMB_DISABLE_PARALLEL_SCAN is an A/B hatch
  // (read per call, not cached) so tests can compare the serial and morsel
  // paths on one statement.
  const bool parallel_scan_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PARALLEL_SCAN") != nullptr;
  if (!lock_rows_ && !parallel_scan_disabled &&
      MaxRows() == std::numeric_limits<size_t>::max() &&
      stats_.Rows() >= kParallelScanMinRows) {
    constexpr size_t kMaxParallelScanWorkers = 16;
    const size_t workers =
        std::min(kMaxParallelScanWorkers,
                 std::max<size_t>(1, std::thread::hardware_concurrency()));
    return std::make_shared<ParallelScan>(txn.txn_, table_, workers, 8,
                                          projection_, peek_compares_,
                                          ReportsClusteredOrder());
  }
  const slot_t clustered = ClusteredColumn();
  std::optional<ColumnName> clustered_order;
  if (clustered != kNoClusteredColumn) {
    clustered_order = table_.GetSchema().GetColumn(clustered).Name();
  }
  return std::make_shared<FullScan>(txn.txn_, table_, MaxRows(), lock_rows_,
                                    wait_for_write_intent_,
                                    std::move(clustered_order), projection_);
}

Executor SelectionPlan::EmitExecutor(TransactionContext& ctx) const {
  if (!ChildAppliesPredicate() &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN") ==
          nullptr) {
    const PlanBase* scan_node = src_.get();
    if (const auto* rn = dynamic_cast<const RelationRenamePlan*>(scan_node);
        rn != nullptr && rn->GetSource() != nullptr) {
      scan_node = rn->GetSource().get();
    }
    if (const auto* fsp = dynamic_cast<const FullScanPlan*>(scan_node);
        fsp != nullptr && fsp->ScanSource() != nullptr && !fsp->LockRows()) {
      CosineRangeFilter vrf;
      if (TryExtractCosineRangeFilter(exp_, src_->GetSchema(), &vrf)) {
        slot_t table_col = vrf.schema_col;
        bool col_valid = true;
        if (fsp->Projection().has_value()) {
          if (vrf.schema_col < fsp->Projection()->size()) {
            table_col = (*fsp->Projection())[vrf.schema_col];
          } else {
            col_valid = false;
          }
        }
        if (col_valid) {
          const slot_t clustered = fsp->ClusteredColumn();
          std::optional<ColumnName> clustered_order;
          if (clustered != kNoClusteredColumn) {
            clustered_order =
                fsp->ScanSource()->GetSchema().GetColumn(clustered).Name();
          }
          auto full_scan = std::make_shared<FullScan>(
              ctx.txn_, *fsp->ScanSource(), fsp->MaxRows(),
              /*lock_rows=*/false, /*wait_for_write_intent=*/true,
              std::move(clustered_order), fsp->Projection());
          full_scan->SetVectorRangeFilter(table_col, std::move(vrf.query),
                                          vrf.threshold, vrf.strict_less);
          return std::make_shared<Selection>(exp_, src_->GetSchema(),
                                             std::move(full_scan));
        }
      }
    }
  }
  Executor src = src_->EmitExecutor(ctx);
  if (ChildAppliesPredicate()) {
    return src;
  }
  if (const auto* index_scan = dynamic_cast<IndexScan*>(src.get());
      (index_scan != nullptr) && index_scan->EnforcesIntegerPredicate(exp_)) {
    return src;
  }
  // A Selection directly above a morsel-parallel scan is the Cascades core's
  // big-table filter shape.  When the predicate lowers to context-free
  // bytecode, push it into the scan so the decode workers decide rows before
  // chunk append (the serial Selection evaluates on the single consumer
  // thread); rows a worker program cannot decide park for the same
  // context-free re-check the serial Selection would run.  Everything else
  // keeps the streaming serial Selection.
  auto* scan = dynamic_cast<ParallelScan*>(src.get());
  if (scan != nullptr && scan->CanTakeRowFilter() &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_WORKER_SCAN_FILTER") ==
          nullptr &&
      !relational_detail::ContainsQuery(exp_) && BytecodeEnabled()) {
    std::vector<Expression> conjuncts = SplitConjuncts(exp_);
    auto filter = std::make_unique<relational_detail::CompiledScanFilter>(
        relational_detail::CompileScanFilter(conjuncts, src_->GetSchema()));
    auto programs =
        std::make_unique<relational_detail::WorkerScanFilterPrograms>(
            relational_detail::CompileWorkerFilter(*filter, src_->GetSchema()));
    if (programs->complete) {
      scan->SetRowFilter(std::move(conjuncts), std::move(*filter),
                         std::move(*programs));
      return src;
    }
  }
  return std::make_shared<Selection>(exp_, src_->GetSchema(), std::move(src));
}

Executor ProjectionPlan::EmitExecutor(TransactionContext& ctx) const {
  Executor src = src_->EmitExecutor(ctx);
  if (auto* index_scan = dynamic_cast<IndexScan*>(src.get());
      index_scan != nullptr) {
    if (index_scan->TrySetProjection(columns_, GetSchema())) {
      return src;
    }
    (void)index_scan->TrySetSparseProjection(columns_);
  }
  return std::make_shared<Projection>(columns_, src_->GetSchema(),
                                      std::move(src));
}

Executor LimitPlan::EmitExecutor(TransactionContext& ctx) const {
  Executor src = src_->EmitExecutor(ctx);
  size_t effective_offset = limit_offset_;
  if (effective_offset > 0) {
    if (auto* inc_sort = dynamic_cast<IncrementalSortExecutor*>(src.get());
        inc_sort != nullptr && inc_sort->TryPushOffset(effective_offset)) {
      effective_offset = 0;
    }
  }
  return std::make_shared<LimitExecutor>(std::move(src), limit_count_,
                                         effective_offset);
}

Executor SamplePlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<TableSampleExecutor>(ctx, child_->EmitExecutor(ctx),
                                               child_->GetSchema(), spec_);
}

namespace {
// Translates a plan sort key list into the operator's key list; both shapes
// (BufferedSortPlan / ExternalMergeSortPlan) and the base node use it, so the
// ORDER BY contract reaches the operator identically in every case.
// The stale-index fallbacks below replace an ordered index walk with a heap
// scan.  The plan above may already have elided a sort on the index order
// (ORDER BY, merge / band joins rely on IsOrderedBy of the index plan), so the
// fallback restores that order explicitly.  Inside one transaction a DELETE +
// INSERT is enough to make the keys "stale" and the heap order arbitrary
// (`ORDER BY k` returned 0, 21, 2, 4 and BandJoin failed with "input is not
// ordered").
Executor SortedByIndexKey(Executor scan, const Schema& output_schema,
                          const Table& table, const Index& index,
                          bool ascending) {
  std::vector<SortExecutor::Key> keys;
  keys.reserve(index.sc_.key_.size());
  for (size_t i = 0; i < index.sc_.key_.size(); ++i) {
    const slot_t offset = index.sc_.key_[i];
    keys.push_back(SortExecutor::Key{
        .expression =
            ColumnValueExp(table.GetSchema().GetColumn(offset).Name()),
        .ascending = ascending,
        .collation = index.sc_.KeyCollation(i)});
  }
  if (keys.empty()) {
    return scan;
  }
  return std::make_shared<SortExecutor>(std::move(scan), output_schema,
                                        std::move(keys));
}

std::vector<SortExecutor::Key> ExecutorSortKeys(
    const std::vector<SortKey>& keys) {
  std::vector<SortExecutor::Key> out;
  out.reserve(keys.size());
  for (const SortKey& key : keys) {
    out.push_back(SortExecutor::Key{.expression = key.expression,
                                    .ascending = key.ascending,
                                    .nulls_first = key.nulls_first,
                                    .collation = key.collation});
  }
  return out;
}

// The physical options a plan's logical memory policy (SortMemoryPolicy)
// resolves to. The operator keeps its own spill selection as the last resort,
// so a mis-estimated shape still returns the right rows in the right order.
SortExecutor::Options SortExecutorOptions(const SortPlan& plan) {
  const SortMemoryPolicy& memory = plan.Memory();
  return SortExecutor::Options{
      .spill_mode = SortExecutor::SpillMode::kAuto,
      .memory_budget_bytes = memory.memory_budget_bytes,
      .merge_window_rows = memory.merge_window_rows,
      .spill_threshold_rows = 0};
}

// The physical options a plan's logical memory policy (AggregateMemoryPolicy)
// resolves to. Shared by the three grouped shapes so they cannot disagree about
// the memory contract they were planned with.
GroupedAggregateOptions GroupedAggregateOptionsFor(
    const AggregationPlan& plan) {
  const AggregateMemoryPolicy& memory = plan.Memory();
  GroupedAggregateOptions options;
  options.memory_budget_bytes = memory.memory_budget_bytes;
  options.spill_partition_count = AggregateSpillPartitionCount(memory);
  options.merge_window_rows = memory.merge_window_rows;
  return options;
}

// Workers the hash shape may use. Same threshold and worker cap as the scalar
// parallel aggregation, so one rule decides "is this big enough to fan out" for
// every aggregation shape.
size_t GroupedAggregateWorkers(size_t child_rows) {
  if (child_rows < kParallelAggregationMinRows) {
    return 1;
  }
  constexpr size_t kMaxParallelAggregationWorkers = 16;
  // Match EmitScalarAggregation: respect the per-query admission budget and
  // scale workers down for smaller inputs instead of always fanning out to
  // hardware_concurrency().
  return std::max<size_t>(
      1, std::min({kMaxParallelAggregationWorkers,
                   QueryParallelWorkerLimit(static_cast<size_t>(
                       std::thread::hardware_concurrency())),
                   child_rows / kParallelAggregationMinRows}));
}

// The no-GROUP-BY-KEYS path, shared by all three shapes: the historical serial
// accumulator with its typed batch fast path, promoted to the parallel
// accumulator above the threshold. A payload without keys has exactly one
// group, so every shape routes here and the no-key behavior cannot differ
// between them.
Executor EmitScalarAggregation(const AggregationPlan& plan,
                               TransactionContext& ctx) {
  std::vector<NamedExpression> aggregates = plan.Aggregates();
  for (auto& named : aggregates) {
    const auto& aggregate = named.expression->AsAggregateExpression();
    if (aggregate.GetType() != AggregationType::kAvg || aggregate.Distinct() ||
        aggregate.WhereFilter() || aggregate.NeedsGroupContext() ||
        aggregate.HasInnerGroupBy() || !aggregate.Child() ||
        aggregate.Child()->Type() != TypeTag::kCastExp) {
      continue;
    }
    const auto& cast = aggregate.Child()->AsCastExpression();
    if (cast.TargetValueType() != ValueType::kDouble ||
        cast.Child()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const int offset = plan.Child()->GetSchema().Offset(
        cast.Child()->AsColumnValue().GetColumnName());
    if (offset < 0) {
      continue;
    }
    const auto& column =
        plan.Child()->GetSchema().GetColumn(static_cast<size_t>(offset));
    // AVG's numeric column kernel already converts each input to FLOAT64.
    // DISTINCT must retain the cast because rounding can merge integer keys.
    if (!column.IsUnsigned() && (column.Type() == ValueType::kInt64 ||
                                 column.Type() == ValueType::kDouble)) {
      named.expression =
          AggregateExpressionExp(AggregationType::kAvg, cast.Child());
    }
  }
  // ParallelAggregationExecutor keeps only streaming scalar state
  // (PartialState has no per-aggregate row buffer), so aggregates that need
  // whole-group context — HAVING MIN/MAX, inner ORDER BY/LIMIT, a secondary
  // argument — or kinds with no parallel kernel (ARRAY_AGG, STRING_AGG,
  // ANY_VALUE, BIT_*, COUNTIF, approx sketches) must stay on the serial
  // AggregationExecutor, where AggregateAccumulator buffers and replays.
  const bool parallel_safe =
      std::ranges::all_of(aggregates, [](const NamedExpression& named) {
        if (!named.expression ||
            named.expression->Type() != TypeTag::kAggregateExp) {
          return false;
        }
        const auto& agg = named.expression->AsAggregateExpression();
        if (agg.Having() != AggregateHavingModifier::kNone ||
            !agg.InnerOrderBy().empty() || agg.InnerLimit().has_value() ||
            agg.SecondaryArg() || agg.HasInnerGroupBy()) {
          return false;
        }
        switch (agg.GetType()) {
          case AggregationType::kCount:
          case AggregationType::kSum:
          case AggregationType::kAvg:
          case AggregationType::kMin:
          case AggregationType::kMax:
          case AggregationType::kLogicalAnd:
          case AggregationType::kLogicalOr:
            return agg.TrailingArgs().empty();
          default:
            // Two-input DISTINCT statistics (CORR(DISTINCT x, y), ...) cannot
            // be merged from deduped leading values alone; keep them serial.
            if (agg.Distinct() && !agg.TrailingArgs().empty()) {
              return false;
            }
            return IsStatisticalAggregate(agg.GetType());
        }
      });
  Plan input = plan.Child();
  bool lstable_distinct_fold = false;
  {
    const auto* outer_proj = dynamic_cast<const ProjectionPlan*>(input.get());
    const Plan& after_proj =
        outer_proj != nullptr ? outer_proj->GetSource() : input;
    const auto* outer_sel =
        dynamic_cast<const SelectionPlan*>(after_proj.get());
    const Plan& leaf = outer_sel != nullptr ? outer_sel->Src() : after_proj;
    const auto* idx_only = dynamic_cast<const IndexOnlyScanPlan*>(leaf.get());
    const bool is_full_range = idx_only != nullptr &&
                               idx_only->BeginKey().empty() &&
                               idx_only->EndKey().empty();
    if (is_full_range && idx_only->ScanSource() != nullptr &&
        idx_only->EmitRowCount() >= kParallelScanMinRows &&
        (ctx.txn_.IsReadOnly() || ctx.txn_.WriteSetEmpty()) &&
        !ctx.txn_.HasAnyPageVersionChains()) {
      const auto lstable = idx_only->ScanSource()->GetLSTableStore();
      const Table& tbl = *idx_only->ScanSource();
      if (lstable != nullptr && !lstable->blocks.empty() &&
          lstable->uncommitted_owner_txn == 0 && !tbl.RowsRewrittenInPlace() &&
          lstable->layout_generation == tbl.LayoutGeneration() &&
          lstable->first_pid == tbl.FirstPageId()) {
        const Schema& tbl_schema = tbl.GetSchema();
        bool is_distinct_fold = false;
        const bool eligible_aggs =
            parallel_safe &&
            std::ranges::all_of(aggregates, [&](const NamedExpression& named) {
              const auto& agg = named.expression->AsAggregateExpression();
              if (agg.HasWhereFilter()) {
                return false;
              }
              if (!agg.Distinct()) {
                if (IsCountStar(agg)) {
                  return true;
                }
                if (!agg.Child() ||
                    agg.Child()->Type() != TypeTag::kColumnValue) {
                  return false;
                }
                const int off = tbl_schema.Offset(
                    agg.Child()->AsColumnValue().GetColumnName());
                return off >= 0 &&
                       tbl_schema.GetColumn(static_cast<size_t>(off)).Type() ==
                           ValueType::kInt64 &&
                       !tbl_schema.GetColumn(static_cast<size_t>(off))
                            .IsUnsigned() &&
                       (agg.GetType() == AggregationType::kCount ||
                        agg.GetType() == AggregationType::kSum ||
                        agg.GetType() == AggregationType::kMin ||
                        agg.GetType() == AggregationType::kMax);
              }
              if (aggregates.size() != 1 ||
                  agg.GetType() != AggregationType::kCount || !agg.Child() ||
                  agg.Child()->Type() != TypeTag::kColumnValue) {
                return false;
              }
              const int off = tbl_schema.Offset(
                  agg.Child()->AsColumnValue().GetColumnName());
              if (off < 0) {
                return false;
              }
              const auto& col_def =
                  tbl_schema.GetColumn(static_cast<size_t>(off));
              if ((col_def.Type() != ValueType::kInt64 &&
                   col_def.Type() != ValueType::kDate) ||
                  col_def.IsUnsigned()) {
                return false;
              }
              int64_t g_min = std::numeric_limits<int64_t>::max();
              int64_t g_max = std::numeric_limits<int64_t>::min();
              for (const LSTablePageBlock& blk : lstable->blocks) {
                if (blk.row_count == 0) {
                  continue;
                }
                if (static_cast<size_t>(off) >= blk.columns.size()) {
                  return false;
                }
                const LSTableColumnBlock& c =
                    blk.columns[static_cast<size_t>(off)];
                if (!c.has_min_max) {
                  return false;
                }
                g_min = std::min(g_min, c.min_int);
                g_max = std::max(g_max, c.max_int);
              }
              if (g_max >= g_min) {
                const platform::Int128 span128 =
                    static_cast<platform::Int128>(g_max) -
                    static_cast<platform::Int128>(g_min) + 1;
                if (span128 <= 0 || span128 > 1048576) {
                  return false;
                }
              }
              is_distinct_fold = true;
              return true;
            });
        if (eligible_aggs) {
          TableStatistics full_stats(tbl_schema);
          full_stats.Assign(idx_only->EmitRowCount(),
                            std::vector<ColumnStats>(tbl_schema.ColumnCount()),
                            tbl.LayoutGeneration());
          Plan rebuilt = std::make_shared<FullScanPlan>(tbl, full_stats);
          Expression pred = outer_sel != nullptr ? outer_sel->Predicate()
                                                 : idx_only->ScanPredicate();
          if (outer_sel != nullptr && outer_sel->Predicate() &&
              idx_only->ScanPredicate()) {
            pred = BinaryExpressionExp(outer_sel->Predicate(),
                                       BinaryOperation::kAnd,
                                       idx_only->ScanPredicate());
          }
          const bool is_const_true =
              pred && pred->Type() == TypeTag::kConstantValue &&
              pred->AsConstantValue().GetValue().Truthy();
          if (pred && !is_const_true) {
            rebuilt = std::make_shared<SelectionPlan>(std::move(rebuilt), pred,
                                                      full_stats);
          }
          if (outer_proj != nullptr) {
            rebuilt = std::make_shared<ProjectionPlan>(std::move(rebuilt),
                                                       outer_proj->Columns());
          }
          input = std::move(rebuilt);
          lstable_distinct_fold = is_distinct_fold;
        }
      }
    }
  }
  const auto* projection = dynamic_cast<const ProjectionPlan*>(input.get());
  if (projection != nullptr) {
    const auto* source =
        dynamic_cast<const FullScanPlan*>(projection->GetSource().get());
    if (source != nullptr && source->CanNarrow() &&
        source->GetStats().Columns() >= source->GetSchema().ColumnCount() &&
        std::ranges::all_of(
            projection->Columns(), [](const NamedExpression& item) {
              return item.expression->Type() == TypeTag::kColumnValue;
            })) {
      std::vector<slot_t> slots;
      slots.reserve(projection->Columns().size());
      for (const auto& item : projection->Columns()) {
        const int offset = source->GetSchema().Offset(
            item.expression->AsColumnValue().GetColumnName());
        if (offset < 0) {
          slots.clear();
          break;
        }
        slots.push_back(static_cast<slot_t>(offset));
      }
      std::ranges::sort(slots);
      slots.erase(std::unique(slots.begin(), slots.end()), slots.end());
      if (!slots.empty() && slots.size() < source->GetSchema().ColumnCount()) {
        input = std::make_shared<ProjectionPlan>(
            std::make_shared<FullScanPlan>(*source, std::move(slots)),
            projection->Columns());
      }
    }
  }
  const auto* scan = dynamic_cast<const FullScanPlan*>(input.get());
  const bool simple_columns =
      parallel_safe &&
      std::ranges::all_of(aggregates, [](const NamedExpression& named) {
        const auto& aggregate = named.expression->AsAggregateExpression();
        return !aggregate.HasWhereFilter() &&
               (IsCountStar(aggregate) ||
                (aggregate.Child() &&
                 aggregate.Child()->Type() == TypeTag::kColumnValue));
      });
  if (scan != nullptr && scan->CanNarrow() && simple_columns &&
      scan->GetStats().Columns() >= scan->GetSchema().ColumnCount()) {
    std::vector<slot_t> slots;
    slots.reserve(aggregates.size());
    bool resolved = true;
    for (const auto& named : aggregates) {
      const auto& aggregate = named.expression->AsAggregateExpression();
      if (!IsCountStar(aggregate)) {
        const int offset = input->GetSchema().Offset(
            aggregate.Child()->AsColumnValue().GetColumnName());
        if (offset < 0) {
          resolved = false;
          break;
        }
        slots.push_back(static_cast<slot_t>(offset));
      }
    }
    std::ranges::sort(slots);
    slots.erase(std::unique(slots.begin(), slots.end()), slots.end());
    // COUNT(*) still scans MVCC-visible rows. One cheap column supplies the
    // batch cardinality without decoding every unused payload column.
    if (slots.empty() && input->GetSchema().ColumnCount() != 0) {
      slot_t cheapest = 0;
      for (size_t i = 0; i < input->GetSchema().ColumnCount(); ++i) {
        if (input->GetSchema().GetColumn(i).Type() == ValueType::kInt64) {
          cheapest = static_cast<slot_t>(i);
          break;
        }
      }
      slots.push_back(cheapest);
    }
    if (resolved && !slots.empty() &&
        slots.size() < input->GetSchema().ColumnCount()) {
      input = std::make_shared<FullScanPlan>(*scan, std::move(slots));
    }
  }
  const bool counts_only =
      parallel_safe &&
      std::ranges::all_of(aggregates, [](const NamedExpression& named) {
        const auto& aggregate = named.expression->AsAggregateExpression();
        return IsCountStar(aggregate) && !aggregate.Distinct() &&
               !aggregate.HasWhereFilter() && !aggregate.NeedsGroupContext();
      });
  if (counts_only) {
    const auto* projected = dynamic_cast<const ProjectionPlan*>(input.get());
    const auto* base =
        projected == nullptr
            ? nullptr
            : dynamic_cast<const FullScanPlan*>(projected->GetSource().get());
    if (base != nullptr && base->CanNarrow() &&
        input->EmitRowCount() >= kParallelScanMinRows &&
        base->GetSchema().ColumnCount() != 0 &&
        std::ranges::all_of(projected->Columns(), [&](const auto& column) {
          return column.expression &&
                 column.expression->Type() == TypeTag::kColumnValue &&
                 base->GetSchema().Offset(
                     column.expression->AsColumnValue().GetColumnName()) >= 0;
        })) {
      // COUNT(*) needs visibility and multiplicity, not a zero-width Row
      // projection. Retain the scan's limits/locking and read one cheap cell.
      slot_t cheapest = 0;
      for (size_t i = 0; i < base->GetSchema().ColumnCount(); ++i) {
        if (base->GetSchema().GetColumn(i).Type() == ValueType::kInt64) {
          cheapest = static_cast<slot_t>(i);
          break;
        }
      }
      input =
          std::make_shared<FullScanPlan>(*base, std::vector<slot_t>{cheapest});
    }
  }
  // Integer column folds are cheaper than handing every batch around a
  // round-robin condition variable. The scan itself still decodes in parallel;
  // the serial typed accumulator consumes its batches without 16-way wakeups.
  const auto* input_projection =
      dynamic_cast<const ProjectionPlan*>(input.get());
  const Plan& unprojected_input =
      input_projection != nullptr ? input_projection->GetSource() : input;
  const auto* input_selection =
      dynamic_cast<const SelectionPlan*>(unprojected_input.get());
  const Plan& leaf_input =
      input_selection != nullptr ? input_selection->Src() : unprojected_input;
  const bool scan_input =
      dynamic_cast<const FullScanPlan*>(leaf_input.get()) != nullptr ||
      dynamic_cast<const IndexOnlyScanPlan*>(leaf_input.get()) != nullptr;
  const bool integer_columns =
      lstable_distinct_fold ||
      (scan_input && simple_columns &&
       std::ranges::all_of(aggregates, [&](const NamedExpression& named) {
         const auto& aggregate = named.expression->AsAggregateExpression();
         if (aggregate.Distinct()) {
           return false;
         }
         if (IsCountStar(aggregate)) {
           return true;
         }
         const int offset = input->GetSchema().Offset(
             aggregate.Child()->AsColumnValue().GetColumnName());
         return offset >= 0 &&
                input->GetSchema()
                        .GetColumn(static_cast<size_t>(offset))
                        .Type() == ValueType::kInt64 &&
                !input->GetSchema()
                     .GetColumn(static_cast<size_t>(offset))
                     .IsUnsigned() &&
                (aggregate.GetType() == AggregationType::kCount ||
                 aggregate.GetType() == AggregationType::kSum ||
                 aggregate.GetType() == AggregationType::kMin ||
                 aggregate.GetType() == AggregationType::kMax);
       }));
  Executor source;
  const auto* projected = dynamic_cast<const ProjectionPlan*>(input.get());
  bool positional_identity =
      projected != nullptr &&
      projected->Columns().size() ==
          projected->GetSource()->GetSchema().ColumnCount();
  if (positional_identity) {
    for (size_t i = 0; i < projected->Columns().size(); ++i) {
      const Expression& expression = projected->Columns()[i].expression;
      if (expression->Type() != TypeTag::kColumnValue ||
          projected->GetSource()->GetSchema().Offset(
              expression->AsColumnValue().GetColumnName()) !=
              static_cast<int>(i)) {
        positional_identity = false;
        break;
      }
    }
  }
  bool pure_column_subset =
      !positional_identity && projected != nullptr &&
      !projected->Columns().empty() &&
      std::ranges::all_of(
          projected->Columns(), [&](const NamedExpression& col) {
            if (!col.expression ||
                col.expression->Type() != TypeTag::kColumnValue) {
              return false;
            }
            const ColumnName& cn =
                col.expression->AsColumnValue().GetColumnName();
            const ColumnName unqualified("", cn.name);
            const int resolved_offset =
                projected->GetSource()->GetSchema().Offset(cn);
            return (col.name.empty() || col.name == cn.name) &&
                   resolved_offset >= 0 &&
                   projected->GetSource()->GetSchema().Offset(unqualified) ==
                       resolved_offset;
          });
  // Keep the logical input schema (including aliases) below for positional
  // identity, or use the source schema when eliding a pure column-subset
  // projection above the scan/filter.
  source = (positional_identity || pure_column_subset)
               ? projected->GetSource()->EmitExecutor(ctx)
               : input->EmitExecutor(ctx);
  const Schema& source_schema = pure_column_subset
                                    ? projected->GetSource()->GetSchema()
                                    : input->GetSchema();
  // The covering index owns the duplicate positions under each encoded key.
  // A sole COUNT(DISTINCT key) only needs one snapshot-visible representative,
  // so do not expand the list into rows and then hash every duplicate. The
  // ordinary accumulator still handles NULL, equality and collation. A stale
  // snapshot's EmitExecutor fallback is not an IndexOnlyScan and stays intact.
  bool deduplicated_covering_keys = false;
  if (simple_columns && aggregates.size() == 1 &&
      source_schema.ColumnCount() == 1) {
    const auto& aggregate = aggregates[0].expression->AsAggregateExpression();
    if (aggregate.GetType() == AggregationType::kCount &&
        aggregate.Distinct() && aggregate.Child() &&
        aggregate.Child()->Type() == TypeTag::kColumnValue &&
        source_schema.Offset(
            aggregate.Child()->AsColumnValue().GetColumnName()) == 0) {
      auto covering = std::dynamic_pointer_cast<IndexOnlyScan>(source);
      if (covering) {
        deduplicated_covering_keys = covering->TryEnableKeyDeduplication();
      }
    }
  }
  const auto* parallel_scan = dynamic_cast<const ParallelScan*>(source.get());
  const size_t effective_rows =
      parallel_scan != nullptr
          ? std::max(input->EmitRowCount(),
                     parallel_scan->MorselCount() * kParallelAggregationMinRows)
          : input->EmitRowCount();
  const bool block_columns =
      parallel_scan != nullptr && simple_columns &&
      std::ranges::all_of(aggregates, [&](const NamedExpression& named) {
        const auto& aggregate = named.expression->AsAggregateExpression();
        if (!aggregate.Child() || aggregate.HasWhereFilter() ||
            aggregate.NeedsGroupContext()) {
          return false;
        }
        const int offset = source_schema.Offset(
            aggregate.Child()->AsColumnValue().GetColumnName());
        if (offset < 0) {
          return false;
        }
        const auto type =
            source_schema.GetColumn(static_cast<size_t>(offset)).Type();
        return (aggregates.size() == 1 && aggregate.Distinct() &&
                aggregate.GetType() == AggregationType::kCount &&
                (type == ValueType::kInt64 || type == ValueType::kDate ||
                 type == ValueType::kVarChar)) ||
               (type == ValueType::kDate && !aggregate.Distinct() &&
                (aggregate.GetType() == AggregationType::kMin ||
                 aggregate.GetType() == AggregationType::kMax));
      });
  const bool affine_sums =
      AggregationExecutor::CanFoldAffineSums(source_schema, aggregates);
  if (parallel_safe && !counts_only && !integer_columns && !affine_sums &&
      !block_columns && !deduplicated_covering_keys &&
      effective_rows >= kParallelAggregationMinRows) {
    // Cap workers like the parallel table scan path; unbounded
    // hardware_concurrency() oversubscribes under nested or concurrent
    // aggregations.
    constexpr size_t kMaxParallelAggregationWorkers = 16;
    const size_t workers = std::max<size_t>(
        1, std::min({kMaxParallelAggregationWorkers,
                     QueryParallelWorkerLimit(static_cast<size_t>(
                         std::thread::hardware_concurrency())),
                     effective_rows / kParallelAggregationMinRows}));
    return std::make_shared<ParallelAggregationExecutor>(
        std::move(source), source_schema, aggregates, workers);
  }
  return std::make_shared<AggregationExecutor>(std::move(source), source_schema,
                                               aggregates);
}
}  // namespace

Executor SortPlan::EmitExecutor(TransactionContext& ctx) const {
  // The base node predates the shape split, so it keeps the historical wiring
  // byte for byte: no shape bound, the operator's own spill selection only.
  return std::make_shared<SortExecutor>(
      Child()->EmitExecutor(ctx), Child()->GetSchema(),
      ExecutorSortKeys(Keys()), 1, SortExecutor::Options{});
}

Executor BufferedSortPlan::EmitExecutor(TransactionContext& ctx) const {
  // In-memory sort bounded by the shape's memory budget. It never plans a
  // spill, but it keeps the operator's budget-driven fallback so a wrong row
  // estimate cannot change the answer.
  SortExecutor::Options options = SortExecutorOptions(*this);
  options.spill_mode = SortExecutor::SpillMode::kBuffered;
  return std::make_shared<SortExecutor>(Child()->EmitExecutor(ctx),
                                        Child()->GetSchema(),
                                        ExecutorSortKeys(Keys()), 1, options);
}

Executor ExternalMergeSortPlan::EmitExecutor(TransactionContext& ctx) const {
  // Sorted runs are written once the shape's row threshold is reached, and the
  // tail run is always written, so the working set stays bounded by the memory
  // budget however large the input is.
  SortExecutor::Options options = SortExecutorOptions(*this);
  options.spill_mode = SortExecutor::SpillMode::kExternalMerge;
  options.spill_threshold_rows = SpillThresholdRows();
  return std::make_shared<SortExecutor>(Child()->EmitExecutor(ctx),
                                        Child()->GetSchema(),
                                        ExecutorSortKeys(Keys()), 1, options);
}

Executor TopNPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<TopNExecutor::Key> keys;
  keys.reserve(Keys().size());
  for (const TopNKey& key : Keys()) {
    keys.push_back(TopNExecutor::Key{.expression = key.expression,
                                     .ascending = key.ascending,
                                     .nulls_first = key.nulls_first,
                                     .collation = key.collation});
  }
  // Moving a pure column projection above TopN preserves multiplicity and
  // key values, and lets the scan keep row identifiers until a row wins.
  if (const auto* projection =
          dynamic_cast<const ProjectionPlan*>(Child().get())) {
    const bool columns_only = std::ranges::all_of(
        projection->Columns(), [&](const NamedExpression& column) {
          return column.expression &&
                 column.expression->Type() == TypeTag::kColumnValue &&
                 projection->GetSource()->GetSchema().Offset(
                     column.expression->AsColumnValue().GetColumnName()) >= 0;
        });
    bool direct_keys = columns_only;
    auto source_keys = keys;
    for (auto& key : source_keys) {
      if (key.expression->Type() != TypeTag::kColumnValue) {
        direct_keys = false;
        break;
      }
      const int slot = Child()->GetSchema().Offset(
          key.expression->AsColumnValue().GetColumnName());
      if (slot < 0 ||
          static_cast<size_t>(slot) >= projection->Columns().size()) {
        direct_keys = false;
        break;
      }
      key.expression =
          projection->Columns()[static_cast<size_t>(slot)].expression;
    }
    if (direct_keys) {
      const auto& source = projection->GetSource();
      Executor top = std::make_shared<TopNExecutor>(
          source->EmitExecutor(ctx), source->GetSchema(),
          std::move(source_keys), Limit(), Offset(), WithTies());
      return std::make_shared<Projection>(projection->Columns(),
                                          source->GetSchema(), std::move(top));
    }
  }
  return std::make_shared<TopNExecutor>(Child()->EmitExecutor(ctx),
                                        Child()->GetSchema(), std::move(keys),
                                        Limit(), Offset(), WithTies());
}

Executor DistinctPlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<DistinctExecutor>(child_->EmitExecutor(ctx),
                                            child_->GetSchema(), distinct_on_);
}

Executor ValuesPlan::EmitExecutor(TransactionContext& /*ctx*/) const {
  return std::make_shared<ValuesExecutor>(Rows());
}

Executor DummyScanPlan::EmitExecutor(TransactionContext& /*ctx*/) const {
  return std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
}

Executor IndexSkipScanPlan::EmitExecutor(TransactionContext& txn) const {
  return std::make_shared<IndexSkipScanExecutor>(inner_->EmitExecutor(txn));
}

Executor SkipScanDistinctPlan::EmitExecutor(TransactionContext& txn) const {
  auto stale_fallback = [&]() -> Executor {
    Executor scan =
        SortedByIndexKey(std::make_shared<FullScan>(txn.txn_, table_),
                         table_.GetSchema(), table_, index_, ascending_);
    Executor projected = std::make_shared<Projection>(
        select_items_, table_.GetSchema(), std::move(scan));
    return std::make_shared<DistinctExecutor>(std::move(projected));
  };
  if (txn.txn_.IndexKeysMayBeStale(index_.Root())) {
    return stale_fallback();
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(index_.Root());
  if (txn.txn_.IndexKeysMayBeStale(index_.Root())) {
    return stale_fallback();
  }
  Executor scan = std::make_shared<SkipScanDistinct>(
      txn.txn_, table_, index_, std::vector<Value>{}, std::vector<Value>{},
      ascending_, ConstantValueExp(Value(true)), table_.GetSchema(), 0,
      std::move(index_read_guard));
  return std::make_shared<Projection>(select_items_, table_.GetSchema(),
                                      std::move(scan));
}

Executor SortDistinctPlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<SortDistinctExecutor>(Child()->EmitExecutor(ctx));
}

Executor MinMaxIndexPlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<MinMaxIndexExecutor>(child_->EmitExecutor(ctx),
                                               ValueSlot(), Reverse());
}

Executor IncrementalSortPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<SortExecutor::Key> prefix;
  std::vector<SortExecutor::Key> suffix;
  prefix.reserve(prefix_keys_.size());
  suffix.reserve(suffix_keys_.size());
  for (const SortKey& key : prefix_keys_) {
    prefix.push_back(SortExecutor::Key{.expression = key.expression,
                                       .ascending = key.ascending,
                                       .nulls_first = key.nulls_first,
                                       .collation = key.collation});
  }
  for (const SortKey& key : suffix_keys_) {
    suffix.push_back(SortExecutor::Key{.expression = key.expression,
                                       .ascending = key.ascending,
                                       .nulls_first = key.nulls_first,
                                       .collation = key.collation});
  }
  return std::make_shared<IncrementalSortExecutor>(
      child_->EmitExecutor(ctx), child_->GetSchema(), std::move(prefix),
      std::move(suffix));
}

Executor SetOperationPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<Executor> children;
  children.reserve(Children().size());
  for (const Plan& child : Children()) {
    children.push_back(child->EmitExecutor(ctx));
  }
  if (Operation() == SetOperationKind::kUnionAll && !OrderKeys().empty()) {
    std::vector<Schema> schemas;
    schemas.reserve(Children().size());
    for (const Plan& child : Children()) {
      schemas.push_back(child->GetSchema());
    }
    std::vector<SortExecutor::Key> keys;
    keys.reserve(OrderKeys().size());
    for (const SortKey& key : OrderKeys()) {
      keys.push_back(SortExecutor::Key{.expression = key.expression,
                                       .ascending = key.ascending,
                                       .nulls_first = key.nulls_first,
                                       .collation = key.collation});
    }
    return std::make_shared<MergeAppendExecutor>(
        std::move(children), std::move(schemas), GetSchema(), std::move(keys));
  }
  return std::make_shared<SetOperationExecutor>(std::move(children),
                                                Operation());
}

Executor AggregationPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitScalarAggregation(*this, ctx);
}

Executor HashAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  // Hash table over the group keys. Workers are only asked for above the
  // parallel-aggregation threshold, and the operator itself refuses them when
  // the payload is not positionally foldable.
  GroupedAggregateOptions options = GroupedAggregateOptionsFor(*this);
  options.worker_count = GroupedAggregateWorkers(Child()->EmitRowCount());
  return std::make_shared<HashAggregateExecutor>(
      Child()->EmitExecutor(ctx), Child()->GetSchema(), GroupKeys(),
      Aggregates(), Having(), options);
}

Executor SortAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  // Sorted runs over the group keys, then one pass over the equal runs. The
  // run threshold is the shape's memory contract, so the sort plans its own
  // spill instead of discovering one.
  GroupedAggregateOptions options = GroupedAggregateOptionsFor(*this);
  options.spill_threshold_rows = SpillThresholdRows();
  return std::make_shared<SortAggregateExecutor>(
      Child()->EmitExecutor(ctx), Child()->GetSchema(), GroupKeys(),
      Aggregates(), Having(), options);
}

Executor StreamAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  // One group resident, no hash table and no sort — valid only over an input
  // that already arrives in group-key order, which the shape verifies itself.
  GroupedAggregateOptions options = GroupedAggregateOptionsFor(*this);
  options.require_ordered_input = true;
  return std::make_shared<StreamAggregateExecutor>(
      Child()->EmitExecutor(ctx), Child()->GetSchema(), GroupKeys(),
      Aggregates(), Having(), options);
}

Executor IndexScanPlan::EmitExecutor(TransactionContext& txn) const {
  std::vector<Value> begin_key = begin_key_;
  std::vector<Value> end_key = end_key_;
  auto point_ranges = point_ranges_;
  if (ContainsParameterSlot(where_)) {
    // Seek keys were sniffed at fill time. Rebuild them from the predicate
    // after Bind() so a different literal still lands on the right rows.
    // An empty rebuild scans without a seek; the residual predicate remains
    // authoritative.
    const ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
        where_, table_.GetSchema(), index_, !point_ranges_.empty());
    if (!point_ranges_.empty()) {
      point_ranges = rebound.point_ranges;
      if (point_ranges.empty()) {
        begin_key.clear();
        end_key.clear();
      }
    } else {
      begin_key = rebound.begin_key;
      end_key = rebound.end_key;
      point_ranges.clear();
    }
  }
  auto stale_fallback = [&]() -> Executor {
    // Fallback route scans the table directly; Selection requires a real
    // predicate, so pass the plain scan through when there is none.  The
    // lock flags survive the fallback: a DML source scan still needs its
    // head-version resolution when the index cannot serve it.
    Executor scan = std::make_shared<FullScan>(
        txn.txn_, table_, std::numeric_limits<size_t>::max(), lock_rows_,
        wait_for_write_intent_);
    if (where_) {
      scan = std::make_shared<Selection>(where_, table_.GetSchema(),
                                         std::move(scan));
    }
    // DML source scans (lock_rows_) need row positions, which a sort does
    // not carry, and never depend on the key order.
    if (lock_rows_) {
      return scan;
    }
    return SortedByIndexKey(std::move(scan), table_.GetSchema(), table_, index_,
                            ascending_);
  };
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(index_.Root());
  bool stale = txn.txn_.IndexKeysMayBeStale(index_.Root());
  if (stale && !lock_rows_) {
    const auto changes =
        txn.txn_.IndexKeyChangesSinceSnapshot(index_.Root(), index_read_guard);
    if (changes) {
      stale = std::ranges::any_of(*changes, [&](const std::string& key) {
        if (point_ranges.empty()) {
          return IndexScanIterator::EncodedKeyMayOverlap(index_, key, begin_key,
                                                         end_key);
        }
        return std::ranges::any_of(point_ranges, [&](const auto& range) {
          return IndexScanIterator::EncodedKeyMayOverlap(
              index_, key, range.first, range.second);
        });
      });
    }
  }
  if (stale) {
    bool owned_point = false;
    if (lock_rows_ && point_ranges.empty() && index_.StoresSingleValue() &&
        begin_key.size() == index_.sc_.key_.size() && begin_key == end_key &&
        std::ranges::none_of(begin_key, &Value::IsNull)) {
      // An exact unique key still present under the read gate, whose row
      // intent we already own, cannot have been removed by a foreign writer.
      // In particular INSERT+DELETE of our own row must not scan and lock
      // other sessions' rows just because one of them deleted another key.
      IndexScanIterator probe(table_, index_, txn.txn_, begin_key, end_key,
                              ascending_, true, &index_read_guard);
      owned_point = probe.IsValid() && txn.txn_.HasWriteSet(probe.Position());
    }
    if (!owned_point) {
      index_read_guard = TransactionManager::IndexReadGuard();
      return stale_fallback();
    }
  }
  if (!point_ranges.empty()) {
    // Each short IN range used to build and seek a second look-ahead cursor
    // even for one key. Apply the same per-range amortization as serial scans.
    const bool prefetch =
        LimitHint() == std::numeric_limits<size_t>::max() &&
        EmitRowCount() / point_ranges.size() > kDefaultVectorSize;
    return std::make_shared<IndexScan>(txn.txn_, table_, index_, point_ranges,
                                       ascending_, where_, GetSchema(),
                                       lock_rows_, wait_for_write_intent_,
                                       std::move(index_read_guard), prefetch);
  }
  // ParallelIndexScan: a large ascending single-range
  // scan partitions at LSM key-range partition boundaries and scans the
  // partitions in parallel.  The morsel-ordered handoff keeps the key order, so
  // the plan's ordering claims stay valid; the residual predicate rides a
  // Selection above the scan because AST evaluation is single-threaded.  DML
  // source scans (lock_rows_) stay serial.
  // Read per call like TINYLAMB_DISABLE_PARALLEL_SCAN so interactive A/B and
  // regression tests can toggle the hatch after warm-up.
  const bool parallel_index_scan_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PARALLEL_INDEX_SCAN") !=
      nullptr;
  if (!parallel_index_scan_disabled && ascending_ && !lock_rows_ &&
      LimitHint() == std::numeric_limits<size_t>::max() &&
      EmitRowCount() >= kParallelIndexScanMinRows) {
    constexpr size_t kMaxParallelIndexScanWorkers = 16;
    constexpr size_t kLeavesPerIndexMorsel = 8;
    const size_t workers = std::max<size_t>(
        1, std::min({kMaxParallelIndexScanWorkers,
                     QueryParallelWorkerLimit(static_cast<size_t>(
                         std::thread::hardware_concurrency())),
                     EmitRowCount() / kParallelIndexScanMinRows}));
    Executor scan = std::make_shared<ParallelIndexScan>(
        txn.txn_, table_, index_, begin_key, end_key, ascending_, workers,
        kLeavesPerIndexMorsel, std::move(index_read_guard));
    if (where_) {
      scan = std::make_shared<Selection>(where_, table_.GetSchema(),
                                         std::move(scan));
    }
    return scan;
  }
  return std::make_shared<IndexScan>(
      txn.txn_, table_, index_, begin_key, end_key, ascending_, where_,
      GetSchema(), lock_rows_, wait_for_write_intent_,
      std::move(index_read_guard),
      // A look-ahead cursor opens a second index scan (kIndexOnly mode). A
      // short range fits in one execution vector; constructing and walking a
      // second cursor costs more than the warming can save on that path.
      LimitHint() == std::numeric_limits<size_t>::max() &&
          EmitRowCount() > kDefaultVectorSize);
}

Executor BitmapScanPlan::EmitExecutor(TransactionContext& context) const {
  if (ContainsParameterSlot(where_)) {
    // Bitmap ranges are sniffed constants. A full scan plus the residual
    // predicate stays correct for every later binding.
    Executor scan = std::make_shared<FullScan>(context.txn_, table_);
    return where_ ? std::make_shared<Selection>(where_, table_.GetSchema(),
                                                std::move(scan))
                  : scan;
  }
  auto stale_fallback = [&]() -> Executor {
    Executor scan = std::make_shared<FullScan>(context.txn_, table_);
    return where_ ? std::make_shared<Selection>(where_, table_.GetSchema(),
                                                std::move(scan))
                  : scan;
  };
  // Acquire guards in global shard order before reading any index.
  std::vector<page_id_t> roots;
  roots.reserve(ranges_.size());
  for (const BitmapIndexRange& range : ranges_) {
    roots.push_back(range.index->Root());
  }
  std::ranges::sort(roots, [](page_id_t a, page_id_t b) {
    const size_t sa = TransactionManager::IndexMutationShardIndex(a);
    const size_t sb = TransactionManager::IndexMutationShardIndex(b);
    return sa != sb ? sa < sb : a < b;
  });
  roots.erase(std::unique(roots.begin(), roots.end()), roots.end());
  std::vector<std::pair<page_id_t, TransactionManager::IndexReadGuard>> held;
  held.reserve(roots.size());
  for (const page_id_t root : roots) {
    if (context.txn_.IndexKeysMayBeStale(root)) {
      held.clear();
      return stale_fallback();
    }
    auto guard = context.txn_.AcquireIndexReadGuard(root);
    if (!guard.HoldsLock() || context.txn_.IndexKeysMayBeStale(root)) {
      guard = TransactionManager::IndexReadGuard{};
      held.clear();
      return stale_fallback();
    }
    held.emplace_back(root, std::move(guard));
  }
  for (const BitmapIndexRange& range : ranges_) {
    const page_id_t root = range.index->Root();
    if (context.txn_.IndexKeysMayBeStale(root) ||
        std::ranges::none_of(
            held, [root](const auto& entry) { return entry.first == root; })) {
      held.clear();
      return stale_fallback();
    }
  }
  std::vector<RowPosition> positions;
  bool first = true;
  for (const BitmapIndexRange& range : ranges_) {
    const page_id_t root = range.index->Root();
    const auto found = std::ranges::find_if(
        held, [root](const auto& entry) { return entry.first == root; });
    StatusOr<std::vector<RowPosition>> next_or =
        BitmapIndexScan(context.txn_, table_, *range.index, range.begin_key,
                        range.end_key, &found->second)
            .ScanPositions();
    if (!next_or.HasValue()) {
      return std::make_shared<FailedScanExecutor>(next_or.GetStatus());
    }
    std::vector<RowPosition> next = std::move(next_or.Value());
    if (first) {
      positions = std::move(next);
      first = false;
    } else if (combine_ == BitmapCombine::kAnd) {
      positions = BitmapAnd(positions, next);
    } else {
      positions = BitmapOr(positions, next);
    }
  }
  return std::make_shared<BitmapHeapScan>(
      context.txn_, table_, std::move(positions), where_, table_.GetSchema(),
      combine_ == BitmapCombine::kAnd ? "BitmapAnd" : "BitmapOr");
}

Executor IndexOnlyScanPlan::EmitExecutor(TransactionContext& txn) const {
  std::vector<Value> begin_key = begin_key_;
  std::vector<Value> end_key = end_key_;
  if (ContainsParameterSlot(where_)) {
    const ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
        where_, table_.GetSchema(), index_, /*want_points=*/false);
    begin_key = rebound.begin_key;
    end_key = rebound.end_key;
  }
  auto stale_fallback = [&] {
    Executor executor = std::make_shared<FullScan>(txn.txn_, table_);
    if (where_) {
      executor = std::make_shared<Selection>(where_, table_.GetSchema(),
                                             std::move(executor));
    }
    std::vector<NamedExpression> columns;
    columns.reserve(index_.sc_.key_.size() + index_.sc_.include_.size());
    std::vector<Column> projected_columns;
    projected_columns.reserve(index_.sc_.key_.size() +
                              index_.sc_.include_.size());
    std::vector<bool> seen(table_.GetSchema().ColumnCount(), false);
    const auto add_slot = [&](slot_t offset) {
      if (offset < seen.size() && seen[offset]) {
        return;
      }
      if (offset < seen.size()) {
        seen[offset] = true;
      }
      const Column& col = table_.GetSchema().GetColumn(offset);
      columns.emplace_back(col.Name());
      projected_columns.push_back(col);
    };
    for (slot_t offset : index_.sc_.key_) {
      add_slot(offset);
    }
    for (slot_t offset : index_.sc_.include_) {
      add_slot(offset);
    }
    Executor projected = std::make_shared<Projection>(
        std::move(columns), table_.GetSchema(), std::move(executor));
    return SortedByIndexKey(
        std::move(projected),
        Schema(table_.GetSchema().Name(), std::move(projected_columns)), table_,
        index_, ascending_);
  };
  if (txn.txn_.IndexKeysMayBeStale(index_.Root())) {
    return stale_fallback();
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(index_.Root());
  if (!index_read_guard.HoldsLock() ||
      txn.txn_.IndexKeysMayBeStale(index_.Root())) {
    return stale_fallback();
  }
  return std::make_shared<IndexOnlyScan>(
      txn.txn_, table_, index_, begin_key, end_key, ascending_, where_,
      table_.GetSchema(), std::move(index_read_guard));
}

Executor MultiIndexCoveringScanPlan::EmitExecutor(
    TransactionContext& ctx) const {
  // Full scan + residual predicate + projection to the covered layout: what
  // every bail-out below returns.  It answers exactly the same rows (the
  // predicate decides) and only gives up the heap-fetch avoidance.
  auto full_scan_fallback = [&]() -> Executor {
    Executor scan = std::make_shared<FullScan>(ctx.txn_, table_);
    if (where_) {
      scan = std::make_shared<Selection>(where_, table_.GetSchema(),
                                         std::move(scan));
    }
    std::vector<NamedExpression> columns;
    columns.reserve(output_schema_.ColumnCount());
    for (size_t i = 0; i < output_schema_.ColumnCount(); ++i) {
      columns.emplace_back(output_schema_.GetColumn(i).Name());
    }
    bool same_layout = columns.size() == table_.GetSchema().ColumnCount();
    for (size_t i = 0; same_layout && i < columns.size(); ++i) {
      same_layout = columns[i].expression->Type() == TypeTag::kColumnValue &&
                    columns[i].expression->AsColumnValue().GetColumnName() ==
                        table_.GetSchema().GetColumn(i).Name();
    }
    if (same_layout) {
      return scan;
    }
    return std::make_shared<Projection>(std::move(columns), table_.GetSchema(),
                                        std::move(scan));
  };
  // The compiled-plan cache rewrites literals into ParameterSlots, so at
  // emit time the sniffed participant ranges are stale by construction.
  // Rebuild each participant's seek keys from the BOUND predicate -- the same
  // rebind IndexOnlyScanPlan::EmitExecutor does -- instead of falling back:
  // without this the node is dead code for every SQL statement.  A
  // participant whose leading key lost its bound (a NULL constant, a
  // cross-typed literal, or no range at all) has no narrower walk to promise,
  // so the whole node falls back rather than scan an unbounded index.
  std::vector<BitmapIndexRange> participants = ranges_;
  if (ContainsParameterSlot(where_)) {
    participants.clear();
    for (const BitmapIndexRange& range : ranges_) {
      ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
          where_, table_.GetSchema(), *range.index, /*want_points=*/false);
      if (rebound.begin_key.empty() && rebound.end_key.empty()) {
        return full_scan_fallback();
      }
      BitmapIndexRange participant;
      participant.index = range.index;
      participant.begin_key = std::move(rebound.begin_key);
      participant.end_key = std::move(rebound.end_key);
      participants.push_back(std::move(participant));
    }
  }
  // Acquire every participant's read guard in one global order (sorted by
  // mutation shard index, deduplicated) so two concurrent multi-index scans
  // cannot interleave their acquisitions into a deadlock.
  std::vector<page_id_t> roots;
  roots.reserve(participants.size());
  for (const BitmapIndexRange& range : participants) {
    roots.push_back(range.index->Root());
  }
  std::ranges::sort(roots, [](page_id_t a, page_id_t b) {
    const size_t sa = TransactionManager::IndexMutationShardIndex(a);
    const size_t sb = TransactionManager::IndexMutationShardIndex(b);
    return sa != sb ? sa < sb : a < b;
  });
  roots.erase(std::unique(roots.begin(), roots.end()), roots.end());
  std::vector<std::pair<page_id_t, TransactionManager::IndexReadGuard>> held;
  held.reserve(roots.size());
  for (const page_id_t root : roots) {
    if (ctx.txn_.IndexKeysMayBeStale(root)) {
      held.clear();
      return full_scan_fallback();
    }
    auto guard = ctx.txn_.AcquireIndexReadGuard(root);
    if (!guard.HoldsLock() || ctx.txn_.IndexKeysMayBeStale(root)) {
      guard = TransactionManager::IndexReadGuard{};
      held.clear();
      return full_scan_fallback();
    }
    held.emplace_back(root, std::move(guard));
  }
  for (const page_id_t root : roots) {
    if (ctx.txn_.IndexKeysMayBeStale(root)) {
      held.clear();
      return full_scan_fallback();
    }
  }
  // Hand each participant the guard for its own index root; the scan keeps
  // them alive for its lifetime, which is what makes the index-only reads
  // sound.
  std::vector<TransactionManager::IndexReadGuard> guards;
  guards.reserve(participants.size());
  std::vector<bool> guard_moved(held.size(), false);
  for (const BitmapIndexRange& range : participants) {
    const page_id_t root = range.index->Root();
    const auto found = std::ranges::find_if(
        held, [root](const auto& entry) { return entry.first == root; });
    if (found == held.end()) {
      // The participant root changed while its ordered guards were being
      // acquired. The covered scan cannot prove its gates match the indexes;
      // release the held guards with this scope and use the safe heap path.
      return full_scan_fallback();
    }
    const size_t held_index = static_cast<size_t>(found - held.begin());
    if (guard_moved[held_index]) {
      // Several participants can name the same index root (several ranges on
      // one index). The single real guard stays alive in `held`/`guards` for
      // the whole scan; a second move would leave this participant with an
      // empty guard and make IndexScanIterator believe no gate is held.
      // Borrowed() is the established way to point at an already-held gate.
      guards.push_back(TransactionManager::IndexReadGuard::Borrowed());
    } else {
      guards.push_back(std::move(found->second));
      guard_moved[held_index] = true;
    }
  }
  return std::make_shared<MultiIndexCoveringScan>(
      ctx.txn_, table_, std::move(participants), std::move(guards), where_,
      covered_slots_, output_schema_);
}

Executor RelationRenamePlan::EmitExecutor(TransactionContext& ctx) const {
  // Rows are positional: streaming the child through unchanged is exactly a
  // rename, and row positions survive for UPDATE/DELETE consumers. The
  // wrapper exists so EXPLAIN surfaces the rename boundary.
  return std::make_shared<RelationRenameExecutor>(src_->EmitExecutor(ctx),
                                                  relation_, physical_);
}

Executor EmptyPlan::EmitExecutor(TransactionContext& /*ctx*/) const {
  return std::make_shared<EmptyResultExecutor>();
}

namespace {

// Resolves join key column names into child schema offsets. The optimizer
// resolves keys against these schemas, so a missing column is an invariant
// violation: silently shrinking the offset vectors would mis-align HashJoin
// keys and return wrong join results.
void BuildKeyOffsets(const Schema& schema,
                     const std::vector<ColumnName>& columns,
                     std::vector<slot_t>* offsets) {
  offsets->reserve(columns.size());
  for (const auto& col : columns) {
    bool found = false;
    // Exactly one offset per key: a child projection may carry the same
    // column twice (`[x.k, x.b, x.b]` when two correlation equalities both
    // bind x.b), and emitting every match made the key vectors of the two
    // sides differ in length, so the hash join compared misaligned keys.
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (schema.GetColumn(i).Name() == col) {
        offsets->push_back(static_cast<slot_t>(i));
        found = true;
        break;
      }
    }
    if (!found) {
      CHECK_MSG(false, "join key column not found: " + col.ToString());
    }
  }
}

const Index* ZigZagIndex(const Plan& plan) {
  if (const auto* scan = dynamic_cast<const IndexScanPlan*>(plan.get())) {
    return &scan->GetIndex();
  }
  if (const auto* scan = dynamic_cast<const IndexOnlyScanPlan*>(plan.get())) {
    return &scan->GetIndex();
  }
  if (const auto* scan = dynamic_cast<const IndexSkipScanPlan*>(plan.get())) {
    return ZigZagIndex(scan->GetSource());
  }
  return nullptr;
}

}  // namespace

Executor MergeJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(Left()->GetSchema(), LeftKeys(), &left);
  BuildKeyOffsets(Right()->GetSchema(), RightKeys(), &right);
  // The residual is evaluated on concatenated rows, so it always sees the
  // combined schema even when the join output keeps only the probe side
  // (semi/anti).
  Schema residual_schema =
      Residual() ? Left()->GetSchema() + Right()->GetSchema() : Schema();
  // Inner equi merge joins without residuals go parallel past
  // kParallelMergeJoinMinRows: the steering partitioner needs enough rows
  // to amortize thread startup. Outer/semi/anti and residual shapes keep
  // the proven sequential executor.
  if (Kind() == JoinKind::kInner && !Residual() &&
      Left()->EmitRowCount() + Right()->EmitRowCount() >=
          kParallelMergeJoinMinRows) {
    const size_t workers = std::max<size_t>(
        1, std::min<size_t>(16, QueryParallelWorkerLimit(static_cast<size_t>(
                                    std::thread::hardware_concurrency()))));
    return std::make_shared<ParallelMergeJoin>(
        Left()->EmitExecutor(ctx), std::move(left), Right()->EmitExecutor(ctx),
        std::move(right), workers, Kind(), Residual(), residual_schema,
        Right()->GetSchema().ColumnCount(), Left()->GetSchema().ColumnCount());
  }
  return std::make_shared<MergeJoin>(
      Left()->EmitExecutor(ctx), std::move(left), Right()->EmitExecutor(ctx),
      std::move(right), Kind(), Left()->GetSchema().ColumnCount(),
      Right()->GetSchema().ColumnCount(), Residual(),
      std::move(residual_schema));
}

Executor BandJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(Left()->GetSchema(), LeftKeys(), &left);
  BuildKeyOffsets(Right()->GetSchema(), RightKeys(), &right);
  const Schema combined = Left()->GetSchema() + Right()->GetSchema();
  const Schema output_schema = IsSemiJoinKind(Kind()) ||
                                       IsAntiJoinKind(Kind()) ||
                                       IsNullAwareAntiJoinKind(Kind())
                                   ? Left()->GetSchema()
                                   : combined;
  return std::make_shared<BandJoin>(
      Left()->EmitExecutor(ctx), std::move(left), Right()->EmitExecutor(ctx),
      std::move(right), Comparison(), Predicate(), combined, Kind(),
      Left()->GetSchema().ColumnCount(), Right()->GetSchema().ColumnCount(),
      output_schema);
}

Executor LateMaterializationJoinPlan::EmitExecutor(
    TransactionContext& ctx) const {
  CHECK_MSG(RightTable() != nullptr,
            "LateMaterializationJoinPlan requires a right table");
  const Schema& right_physical = RightTable()->GetSchema();
  CHECK_MSG(GetSchema().ColumnCount() > Left()->GetSchema().ColumnCount(),
            "LateMaterializationJoinPlan requires a right payload schema");
  std::vector<Column> right_columns;
  right_columns.reserve(GetSchema().ColumnCount() -
                        Left()->GetSchema().ColumnCount());
  for (size_t i = Left()->GetSchema().ColumnCount();
       i < GetSchema().ColumnCount(); ++i) {
    right_columns.push_back(GetSchema().GetColumn(i));
  }
  const Schema right_output("", std::move(right_columns));
  CHECK_MSG(RightProjection().size() == right_output.ColumnCount(),
            "LateMaterializationJoinPlan payload width mismatch");
  const auto fallback = [&] {
    Executor right = std::make_shared<FullScan>(ctx.txn_, *RightTable());
    bool identity_projection =
        RightProjection().size() == right_physical.ColumnCount();
    for (size_t i = 0; identity_projection && i < RightProjection().size();
         ++i) {
      identity_projection = RightProjection()[i] == static_cast<slot_t>(i);
    }
    if (!identity_projection) {
      std::vector<NamedExpression> items;
      items.reserve(right_output.ColumnCount());
      for (size_t i = 0; i < right_output.ColumnCount(); ++i) {
        const slot_t source = RightProjection()[i];
        items.emplace_back(
            right_output.GetColumn(i).Name().ToString(),
            ColumnValueExp(right_physical.GetColumn(source).Name()));
      }
      right = std::make_shared<Projection>(std::move(items), right_physical,
                                           std::move(right));
    }
    return std::make_shared<BatchNestedLoopJoin>(
        Left()->EmitExecutor(ctx), Left()->GetSchema(), std::move(right),
        right_output, Predicate());
  };
  if (Identity() == LateMaterializationIdentity::kRowId) {
    return std::make_shared<LateMaterializationJoin>(
        ctx.txn_, Left()->EmitExecutor(ctx), *RightTable(), GetSchema(),
        RowId(), RightProjection(), Predicate());
  }
  if (RightIndex() == nullptr) {
    return fallback();
  }
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(Left()->GetSchema(), LeftKeys(), &left);
  BuildKeyOffsets(right_physical, RightKeys(), &right);
  if (ctx.txn_.IndexKeysMayBeStale(RightIndex()->Root())) {
    return fallback();
  }
  auto guard = ctx.txn_.AcquireIndexReadGuard(RightIndex()->Root());
  if (!guard.HoldsLock() ||
      ctx.txn_.IndexKeysMayBeStale(RightIndex()->Root())) {
    guard = TransactionManager::IndexReadGuard{};
    return fallback();
  }
  return std::make_shared<LateMaterializationJoin>(
      ctx.txn_, Left()->EmitExecutor(ctx), std::move(left), *RightTable(),
      *RightIndex(), std::move(right), GetSchema(), Predicate(), UniqueWinner(),
      RightProjection(), std::move(guard));
}

Executor ZigZagJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(Left()->GetSchema(), {LeftKey()}, &left);
  BuildKeyOffsets(Right()->GetSchema(), {RightKey()}, &right);

  const Index* left_index = ZigZagIndex(Left());
  const Index* right_index = ZigZagIndex(Right());
  if ((left_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(left_index->Root())) ||
      (right_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(right_index->Root()))) {
    return std::make_shared<BatchNestedLoopJoin>(
        Left()->EmitExecutor(ctx), Left()->GetSchema(),
        Right()->EmitExecutor(ctx), Right()->GetSchema(), Predicate());
  }

  Executor left_executor = Left()->EmitExecutor(ctx);
  Executor right_executor = Right()->EmitExecutor(ctx);
  if ((left_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(left_index->Root())) ||
      (right_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(right_index->Root()))) {
    return std::make_shared<BatchNestedLoopJoin>(
        std::move(left_executor), Left()->GetSchema(),
        std::move(right_executor), Right()->GetSchema(), Predicate());
  }
  const Schema residual = Left()->GetSchema() + Right()->GetSchema();
  return std::make_shared<ZigZagJoin>(
      std::move(left_executor), left.front(), std::move(right_executor),
      right.front(), Operation(), Predicate(), residual, GetSchema());
}

Executor ProductPlan::EmitExecutor(TransactionContext& ctx) const {
  if (left_cols_.empty() && right_cols_.empty()) {
    // A cross product filtered by the full join predicate is a nested-loop
    // join; lower it to the blocked BatchNestedLoopJoin executor.
    // LeftOuter carries the kind through so unmatched outer rows are
    // null-padded by the executor; RIGHT is normalized to LEFT by the
    // optimizer and FULL has hash/merge implementations.
    if (residual_note_ && !IsSemiJoinKind(kind_) && !IsAntiJoinKind(kind_)) {
      if (kind_ != JoinKind::kInner && !IsLeftOuterJoinKind(kind_)) {
        if (IsFullOuterJoinKind(kind_) || IsRightOuterJoinKind(kind_)) {
          return std::make_shared<BatchNestedLoopJoin>(
              left_src_->EmitExecutor(ctx), left_src_->GetSchema(),
              right_src_->EmitExecutor(ctx), right_src_->GetSchema(),
              residual_note_, kind_);
        }
        // Falling through to CrossJoin would silently DROP the residual and
        // emit an unfiltered product; no current rule constructs this shape,
        // so a residual with an unsupported kind is a planner bug. Fail
        // loudly (programmer-error category) instead of returning wrong rows.
        CHECK_MSG(false,
                  "ProductPlan: residual predicate on unsupported "
                  "join kind (expected INNER/LEFT OUTER)");
      }
      return std::make_shared<BatchNestedLoopJoin>(
          left_src_->EmitExecutor(ctx), left_src_->GetSchema(),
          right_src_->EmitExecutor(ctx), right_src_->GetSchema(),
          residual_note_, kind_);
    }
    // Semi/anti residuals have no tuple nested-loop implementation either:
    // falling through to CrossJoin would drop the predicate and emit an
    // unfiltered product. The blocked executor evaluates the predicate per
    // pair with match tracking. Null-aware anti carries three-valued
    // short-circuit semantics the blocked executor does not implement; no
    // rule constructs that shape (the batch rule only fires without an
    // equi pair, and null-aware arises from single-key equi NOT IN).
    if (residual_note_ && (IsSemiJoinKind(kind_) || IsAntiJoinKind(kind_))) {
      CHECK_MSG(!IsNullAwareAntiJoinKind(kind_),
                "ProductPlan: residual predicate on null-aware anti join");
      return std::make_shared<BatchNestedLoopJoin>(
          left_src_->EmitExecutor(ctx), left_src_->GetSchema(),
          right_src_->EmitExecutor(ctx), right_src_->GetSchema(),
          residual_note_, kind_);
    }
    // Cross Join
    return std::make_shared<CrossJoin>(left_src_->EmitExecutor(ctx),
                                       right_src_->EmitExecutor(ctx));
  }
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(left_src_->GetSchema(), left_cols_, &left);
  const Schema& right_schema =
      right_tbl_ != nullptr ? right_tbl_->GetSchema() : right_src_->GetSchema();
  BuildKeyOffsets(right_schema, right_cols_, &right);
  // 1824: MaterializeHybrid must spill with the same partition count the
  // planner's HybridHashJoin cost model evaluated from the build estimate.
  // An index-side build (right_tbl_ without a right plan) has no estimate,
  // and HybridPartitionCount(0) keeps the historical 32.
  const size_t hybrid_partitions = HybridPartitionCount(
      (right_src_ != nullptr ? right_src_->EmitRowCount() : 0) *
      kHashJoinRowBytesEstimate);
  if (right_tbl_ != nullptr) {
    Executor left_executor = left_src_->EmitExecutor(ctx);
    auto index_read_guard = ctx.txn_.AcquireIndexReadGuard(right_idx_->Root());
    const bool any_null_safe =
        std::ranges::any_of(key_null_safe_, [](bool safe) { return safe; });
    // Index nested loop: the probe columns are resolved in the index's key
    // order, so the seek key is a real prefix of the stored key image even when
    // only some of a composite index's key columns are join keys.
    //
    // Four shapes have no index probe and lower to the hash join over a full
    // scan of the right table instead: a missing/failed index read guard, a
    // stale index read set, NULL-safe equi keys (the index seek has no
    // NULL-key path), and an absent derived probe (no leading index key column
    // is a join key, so there is no point lookup to perform in the first
    // place).
    const auto hash_over_full_scan = [&] {
      auto join = std::make_shared<HashJoin>(
          std::move(left_executor), left,
          std::make_shared<FullScan>(ctx.txn_, *right_tbl_), right, hash_mode_,
          kind_,
          std::min<size_t>(
              16, std::max<size_t>(1, std::thread::hardware_concurrency())),
          right_schema.ColumnCount(), left_src_->GetSchema().ColumnCount(),
          hybrid_partitions);
      join->SetJoinAnnotations(key_null_safe_, residual_note_);
      if (residual_note_ &&
          (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kRightOuter ||
           kind_ == JoinKind::kFullOuter)) {
        join->SetJoinResidual(residual_note_,
                              left_src_->GetSchema() + right_schema);
      }
      return join;
    };
    if (!index_read_guard.HoldsLock() ||
        ctx.txn_.IndexKeysMayBeStale(right_idx_->Root()) || any_null_safe ||
        !Lookup()) {
      return hash_over_full_scan();
    }
    const LookupSeek& seek = *Lookup();
    std::vector<slot_t> probe_left;
    std::vector<slot_t> probe_right;
    probe_left.reserve(seek.left_columns.size());
    probe_right.reserve(seek.right_columns.size());
    for (const ColumnName& column : seek.left_columns) {
      std::vector<slot_t> offset;
      BuildKeyOffsets(left_src_->GetSchema(), {column}, &offset);
      probe_left.push_back(offset.front());
    }
    for (const ColumnName& column : seek.right_columns) {
      std::vector<slot_t> offset;
      BuildKeyOffsets(right_schema, {column}, &offset);
      probe_right.push_back(offset.front());
    }
    // Interval probe: the second bound's value comes from a left column that
    // is not part of the seek key vectors, so it is resolved separately.
    std::optional<slot_t> second_range_column;
    if (seek.second_range_left_column) {
      std::vector<slot_t> offset;
      BuildKeyOffsets(left_src_->GetSchema(), {*seek.second_range_left_column},
                      &offset);
      second_range_column = offset.front();
    }
    return std::make_shared<LookupJoin>(
        ctx.txn_, std::move(left_executor), std::move(probe_left), *right_tbl_,
        *right_idx_, std::move(probe_right), seek.range_position,
        seek.range_operation, second_range_column, seek.second_range_operation,
        std::move(index_read_guard));
  }
  if (kind_ != JoinKind::kInner) {
    // Semi/anti and outer hash joins retain the logical join kind.  Widths
    // are explicit because one side may be empty, in which case the executor
    // cannot infer the number of NULL padding columns from a row.
    auto join = std::make_shared<HashJoin>(
        left_src_->EmitExecutor(ctx), left, right_src_->EmitExecutor(ctx),
        right, hash_mode_, kind_,
        std::min<size_t>(
            16, std::max<size_t>(1, std::thread::hardware_concurrency())),
        right_schema.ColumnCount(), left_src_->GetSchema().ColumnCount(),
        hybrid_partitions);
    join->SetJoinAnnotations(key_null_safe_, residual_note_);
    if (semi_reduction_) {
      // Phase 2 "Hash Semi Reduction": a semi/anti join emits only the probe
      // side, so its hash build is a pure membership test and the executor may
      // shrink it. Every other kind ignores the marker.
      join->EnableSemiReduction();
    }
    if (residual_note_ &&
        (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kRightOuter ||
         kind_ == JoinKind::kFullOuter)) {
      join->SetJoinResidual(residual_note_,
                            left_src_->GetSchema() + right_schema);
    }
    return join;
  }
  // Dynamic filter pushdown (Phase 2 "Dynamic Filter Join / SIP / Bloom"):
  // the sequential executor below can order its intake build-side-first and
  // publish a sound filter over the build keys to the probe scan, which then
  // rejects non-members before row decode. It needs the sequential executor
  // (the shared-build parallel join has no filter contract), so the dynamic
  // filter shape and the parallel shape are mutually exclusive.
  const bool dynamic_filter = PrefersDynamicFilter();
  // Inner equi hash joins go parallel past the threshold: workers share one
  // concurrent build table, then probe concurrently.
  // The threshold mirrors the scan/aggregation ones (thread startup only
  // pays past ~8k rows). Semi/anti/outer shapes return above and keep their
  // sequential executors. Null-safe keys (IS NOT DISTINCT FROM) stay
  // sequential too: the parallel executor has no null-safe key encoding.
  const bool any_null_safe =
      std::ranges::any_of(key_null_safe_, [](bool safe) { return safe; });
  // The shared-build parallel join keeps both inputs, the shared table and
  // the output resident and has no spill path; the sequential HashJoin
  // reacts to the query memory budget by partitioning to disk. Under a
  // bounded budget that the inputs are estimated to exceed, prefer the
  // spilling executor over an unbounded RSS climb / allocation failure.
  const auto estimated_input_bytes = [&]() -> size_t {
    constexpr size_t kBytesPerCell = 24;
    const auto side = [&](const Plan& src) {
      const size_t rows = src->EmitRowCount();
      const size_t width = std::max<size_t>(1, src->GetSchema().ColumnCount());
      return rows > SIZE_MAX / (width * kBytesPerCell)
                 ? SIZE_MAX
                 : rows * width * kBytesPerCell;
    };
    const size_t l = side(left_src_);
    const size_t r = side(right_src_);
    return l > SIZE_MAX - r ? SIZE_MAX : l + r;
  };
  const QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  const bool fits_budget =
      budget.Unlimited() || estimated_input_bytes() <= budget.Remaining();
  if (!dynamic_filter && !any_null_safe && fits_budget &&
      left_src_->EmitRowCount() + right_src_->EmitRowCount() >=
          kParallelHashJoinMinRows) {
    const size_t workers = std::max<size_t>(
        1, std::min<size_t>(16, QueryParallelWorkerLimit(static_cast<size_t>(
                                    std::thread::hardware_concurrency()))));
    auto join = std::make_shared<SharedBuildParallelHashJoin>(
        left_src_->EmitExecutor(ctx), left, right_src_->EmitExecutor(ctx),
        right, workers, JoinKind::kInner,
        right_src_->GetSchema().ColumnCount());
    if (residual_note_) {
      join->SetJoinResidual(residual_note_,
                            left_src_->GetSchema() + right_schema);
    }
    return join;
  }
  auto join = std::make_shared<HashJoin>(
      left_src_->EmitExecutor(ctx), left, right_src_->EmitExecutor(ctx), right,
      hash_mode_, std::thread::hardware_concurrency(), hybrid_partitions);
  join->SetJoinAnnotations(key_null_safe_, residual_note_);
  if (residual_note_) {
    join->SetJoinResidual(residual_note_,
                          left_src_->GetSchema() + right_schema);
  }
  if (dynamic_filter) {
    join->EnableDynamicFilter(DynamicFilterBuildsLeft());
  }
  return join;
}

namespace relational_detail {

StatusOr<Relation> ApplyTableSample(TransactionContext& context,
                                    const SelectSource& source,
                                    Relation input) {
  if (!source.sample) {
    return input;
  }
  RETURN_IF_FAIL(input.FinishSpill());
  RETURN_IF_FAIL(input.GetStatus());
  std::vector<Row> rows;
  RETURN_IF_FAIL(
      input.ForEachRow([&](const Row& row) { rows.push_back(row); }));
  auto executor = std::make_shared<TableSampleExecutor>(
      context, std::make_shared<ConstantExecutor>(std::move(rows)),
      input.schema, *source.sample);
  Relation output(context.execution_runtime());
  output.schema = executor->OutputSchema();
  DataChunk batch;
  while (executor->NextBatch(&batch) != 0) {
    for (size_t i = 0; i < batch.Size(); ++i) {
      output.AddRow(batch.RowAt(i));
    }
  }
  if (executor->GetStatus() != Status::kSuccess) {
    return executor->GetStatus();
  }
  CopyExecutionStats(&output, input);
  RETURN_IF_FAIL(output.FinishSpill());
  RETURN_IF_FAIL(output.GetStatus());
  output.peak_intermediate_rows =
      std::max(output.peak_intermediate_rows, output.TotalRows());
  return output;
}

}  // namespace relational_detail

}  // namespace tinylamb
