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
#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/set_operation.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/bitmap_scan.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/distinct.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/limit.hpp"
#include "executor/lookup_join.hpp"
#include "executor/multi_index_covering_scan.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/set_operation.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/sort.hpp"
#include "executor/table_sample.hpp"
#include "executor/topn.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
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
#include "transaction/transaction.hpp"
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

// Routes retired physical Plan nodes through the unified P3b pipeline engine.
// Uses a non-owning aliasing `Plan` handle because `PipelineLowering::Lower`
// never stores root `plan` beyond returning `PipelineGraph`.
Executor EmitViaPipeline(const PlanBase& node, TransactionContext& ctx) {
  const Plan non_owning(std::shared_ptr<PlanBase>{},
                        const_cast<PlanBase*>(&node));
  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  StatusOr<Executor> res =
      PipelineLowering::LowerToExecutor(non_owning, ctx, opts);
  if (!res.HasValue()) {
    return std::make_shared<FailedScanExecutor>(res.GetStatus());
  }
  return res.MoveValue();
}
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
  return EmitViaPipeline(*this, ctx);
}

Executor RecursiveCtePlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}

Executor WindowPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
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
  if (!lock_rows_ &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN") &&
      MaxRows() == std::numeric_limits<size_t>::max() &&
      stats_.Rows() >= kParallelScanMinRows) {
    const size_t workers = ParallelWorkerCount(
        std::max<size_t>(1, (stats_.Rows() + 16383) / 16384));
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
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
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
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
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
  return std::make_shared<LimitExecutor>(src_->EmitExecutor(ctx), limit_count_,
                                         limit_offset_);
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

// The no-GROUP-BY-KEYS scalar path, shared by all aggregation shapes.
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
          const Expression outer_pred =
              outer_sel != nullptr ? outer_sel->Predicate() : nullptr;
          const Expression scan_pred = idx_only->ScanPredicate();
          Expression pred = outer_pred ? outer_pred : scan_pred;
          if (outer_pred && scan_pred) {
            pred = BinaryExpressionExp(outer_pred, BinaryOperation::kAnd,
                                       scan_pred);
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
          (void)is_distinct_fold;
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
        (void)covering->TryEnableKeyDeduplication();
      }
    }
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
  return EmitViaPipeline(*this, ctx);
}

Executor IncrementalSortPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}

Executor SetOperationPlan::EmitExecutor(TransactionContext& ctx) const {
  if (!OrderKeys().empty() && Operation() == SetOperationKind::kUnionAll) {
    return EmitViaPipeline(*this, ctx);
  }
  std::vector<Executor> children;
  children.reserve(Children().size());
  for (const Plan& child : Children()) {
    children.push_back(child->EmitExecutor(ctx));
  }
  auto set_op =
      std::make_shared<SetOperationExecutor>(std::move(children), Operation());
  if (!OrderKeys().empty()) {
    std::vector<SortExecutor::Key> keys;
    keys.reserve(OrderKeys().size());
    for (const SortKey& key : OrderKeys()) {
      keys.push_back(SortExecutor::Key{.expression = key.expression,
                                       .ascending = key.ascending,
                                       .nulls_first = key.nulls_first,
                                       .collation = key.collation});
    }
    return std::make_shared<SortExecutor>(std::move(set_op), GetSchema(),
                                          std::move(keys));
  }
  return set_op;
}

Executor AggregationPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitScalarAggregation(*this, ctx);
}

Executor HashAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  return EmitViaPipeline(*this, ctx);
}

Executor SortAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  return EmitViaPipeline(*this, ctx);
}

Executor StreamAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  if (GroupKeys().empty()) {
    return EmitScalarAggregation(*this, ctx);
  }
  return EmitViaPipeline(*this, ctx);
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
  return EmitViaPipeline(*this, ctx);
}

Executor BandJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}

Executor LateMaterializationJoinPlan::EmitExecutor(
    TransactionContext& ctx) const {
  CHECK_MSG(RightTable() != nullptr,
            "LateMaterializationJoinPlan requires a right table");
  const Schema& right_physical = RightTable()->GetSchema();
  CHECK_MSG(GetSchema().ColumnCount() > Left()->GetSchema().ColumnCount(),
            "LateMaterializationJoinPlan requires a right payload schema");
  CHECK_MSG(RightProjection().size() ==
                GetSchema().ColumnCount() - Left()->GetSchema().ColumnCount(),
            "LateMaterializationJoinPlan payload width mismatch");
  if (Identity() == LateMaterializationIdentity::kRowId) {
    return std::make_shared<LateMaterializationJoin>(
        ctx.txn_, Left()->EmitExecutor(ctx), *RightTable(), GetSchema(),
        RowId(), RightProjection(), Predicate());
  }
  if (RightIndex() == nullptr ||
      ctx.txn_.IndexKeysMayBeStale(RightIndex()->Root())) {
    return EmitViaPipeline(*this, ctx);
  }
  std::vector<slot_t> left;
  std::vector<slot_t> right;
  BuildKeyOffsets(Left()->GetSchema(), LeftKeys(), &left);
  BuildKeyOffsets(right_physical, RightKeys(), &right);
  auto guard = ctx.txn_.AcquireIndexReadGuard(RightIndex()->Root());
  if (!guard.HoldsLock() ||
      ctx.txn_.IndexKeysMayBeStale(RightIndex()->Root())) {
    guard = TransactionManager::IndexReadGuard{};
    return EmitViaPipeline(*this, ctx);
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
    return EmitViaPipeline(*this, ctx);
  }

  Executor left_executor = Left()->EmitExecutor(ctx);
  Executor right_executor = Right()->EmitExecutor(ctx);
  if ((left_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(left_index->Root())) ||
      (right_index != nullptr &&
       ctx.txn_.IndexKeysMayBeStale(right_index->Root()))) {
    left_executor.reset();
    right_executor.reset();
    return EmitViaPipeline(*this, ctx);
  }
  const Schema residual = Left()->GetSchema() + Right()->GetSchema();
  return std::make_shared<ZigZagJoin>(
      std::move(left_executor), left.front(), std::move(right_executor),
      right.front(), Operation(), Predicate(), residual, GetSchema());
}

Executor ProductPlan::EmitExecutor(TransactionContext& ctx) const {
  const std::optional<LookupSeek>& lookup_opt = Lookup();
  if (right_tbl_ != nullptr && right_idx_ != nullptr &&
      lookup_opt.has_value()) {
    const LookupSeek& seek = *lookup_opt;
    const Schema& right_schema = right_tbl_->GetSchema();
    const bool any_null_safe =
        std::ranges::any_of(key_null_safe_, [](bool safe) { return safe; });
    auto index_read_guard = ctx.txn_.AcquireIndexReadGuard(right_idx_->Root());
    if (index_read_guard.HoldsLock() &&
        !ctx.txn_.IndexKeysMayBeStale(right_idx_->Root()) && !any_null_safe) {
      Executor left_executor = left_src_->EmitExecutor(ctx);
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
      std::optional<slot_t> second_range_column;
      if (seek.second_range_left_column) {
        std::vector<slot_t> offset;
        BuildKeyOffsets(left_src_->GetSchema(),
                        {*seek.second_range_left_column}, &offset);
        second_range_column = offset.front();
      }
      Executor lookup = std::make_shared<LookupJoin>(
          ctx.txn_, std::move(left_executor), std::move(probe_left),
          *right_tbl_, *right_idx_, std::move(probe_right), seek.range_position,
          seek.range_operation, second_range_column,
          seek.second_range_operation, std::move(index_read_guard));
      if (residual_note_) {
        return std::make_shared<Selection>(
            residual_note_, left_src_->GetSchema() + right_schema,
            std::move(lookup));
      }
      return lookup;
    }
  }
  return EmitViaPipeline(*this, ctx);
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
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    for (size_t i = 0; i < batch.Size(); ++i) {
      output.AddRow(batch.RowAt(i));
    }
  }
  RETURN_IF_FAIL(executor->GetStatus());
  CopyExecutionStats(&output, input);
  RETURN_IF_FAIL(output.FinishSpill());
  RETURN_IF_FAIL(output.GetStatus());
  output.peak_intermediate_rows =
      std::max(output.peak_intermediate_rows, output.TotalRows());
  return output;
}

}  // namespace relational_detail

}  // namespace tinylamb
