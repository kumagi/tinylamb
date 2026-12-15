/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Concrete PlanBase::EmitExecutor implementations (plan layer stays logical).

#include <algorithm>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/relation.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/limit.hpp"
#include "executor/lookup_join.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/table_sample.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
#include "executor/zigzag_join.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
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
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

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

// Streaming pass-through that surfaces a relation rename in EXPLAIN/Dump.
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
  void Dump(std::ostream& o, int indent) const override {
    o << "Rename: " << physical_ << " AS " << relation_ << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
    src_->Dump(o, indent + 2);
  }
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

// Routes retired physical Plan nodes through the unified pipeline engine.
// Non-owning aliasing Plan is safe: Lower never stores root `plan` past return.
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

std::shared_ptr<FullScan> MakeFullScan(
    Transaction& txn, const Table& table, size_t max_rows, bool lock_rows,
    bool wait_for_write_intent, slot_t clustered,
    const std::optional<std::vector<slot_t>>& projection) {
  std::optional<ColumnName> clustered_order;
  if (clustered != kNoClusteredColumn) {
    clustered_order = table.GetSchema().GetColumn(clustered).Name();
  }
  return std::make_shared<FullScan>(txn, table, max_rows, lock_rows,
                                    wait_for_write_intent,
                                    std::move(clustered_order), projection);
}

Executor ScanAndFilter(Transaction& txn, const Table& table,
                       const Expression& where, bool lock_rows = false,
                       bool wait_for_write_intent = true) {
  Executor scan =
      std::make_shared<FullScan>(txn, table, std::numeric_limits<size_t>::max(),
                                 lock_rows, wait_for_write_intent);
  if (where) {
    scan =
        std::make_shared<Selection>(where, table.GetSchema(), std::move(scan));
  }
  return scan;
}

Executor WrapWithSink(TransactionContext& ctx, Executor scan,
                      std::shared_ptr<PipelineSink> sink,
                      const std::string& stage_name, const Schema& schema) {
  PipelineGraph graph;
  graph.capture_explain = true;
  LoweredStream stream;
  stream.source =
      std::make_shared<StreamingExecutorSource>(std::move(scan), stage_name);
  stream.schema = schema;
  if (const Status st = PipelineLowering::BreakWithSink(
          &graph, &stream, std::move(sink), stage_name, schema);
      st != Status::kSuccess) {
    return std::make_shared<FailedScanExecutor>(st);
  }
  graph.stages.push_back(PipelineStage{
      .id = graph.stages.size(),
      .name = "Output",
      .source = std::move(stream.source),
      .operators = std::move(stream.operators),
      .sink = nullptr,
      .output_binding = nullptr,
  });
  graph.output_schema = schema;
  PipelineLowering::FinalizeGraphPasses(nullptr, &graph, size_t{64} << 20,
                                        size_t{64} << 10,
                                        /*force_blocking_grant=*/true);
  return std::make_shared<PipelineExecutor>(&ctx, std::move(graph));
}

// Restores index-key ordering when a stale-index fallback replaces an ordered
// index walk with a heap scan.
Executor SortedByIndexKey(TransactionContext& ctx, Executor scan,
                          const Schema& output_schema, const Table& table,
                          const Index& index, bool ascending) {
  std::vector<OocSortSink::KeySpec> keys;
  keys.reserve(index.sc_.key_.size());
  for (size_t i = 0; i < index.sc_.key_.size(); ++i) {
    keys.push_back(OocSortSink::KeySpec{
        .expression = ColumnValueExp(
            table.GetSchema().GetColumn(index.sc_.key_[i]).Name()),
        .ascending = ascending,
        .collation = index.sc_.KeyCollation(i),
    });
  }
  if (keys.empty()) {
    return scan;
  }
  auto sink = std::make_shared<OocSortSink>(std::move(keys), output_schema,
                                            std::nullopt, 0, "Sort");
  return WrapWithSink(ctx, std::move(scan), std::move(sink), "Sort",
                      output_schema);
}

// Resolves join key column names into child schema offsets (one offset per
// key, matching the first occurrence so duplicate projected columns align).
void BuildKeyOffsets(const Schema& schema,
                     const std::vector<ColumnName>& columns,
                     std::vector<slot_t>* offsets) {
  offsets->reserve(columns.size());
  for (const auto& col : columns) {
    bool found = false;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (schema.GetColumn(i).Name() == col) {
        offsets->push_back(static_cast<slot_t>(i));
        found = true;
        break;
      }
    }
    CHECK_MSG(found, "join key column not found: " + col.ToString());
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
Executor SortPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor BufferedSortPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor ExternalMergeSortPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor TopNPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor DistinctPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor SortDistinctPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor MinMaxIndexPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor IncrementalSortPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor SetOperationPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor AggregationPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor HashAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor SortAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor StreamAggregatePlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor BitmapScanPlan::EmitExecutor(TransactionContext& context) const {
  return EmitViaPipeline(*this, context);
}
Executor MultiIndexCoveringScanPlan::EmitExecutor(
    TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor MergeJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}
Executor BandJoinPlan::EmitExecutor(TransactionContext& ctx) const {
  return EmitViaPipeline(*this, ctx);
}

Executor FullScanPlan::EmitExecutor(TransactionContext& txn) const {
  // Predicate matches pipeline_lowering.cpp's ParallelTableScanSource branch so
  // EmitViaPipeline never recurses back here. Locking and clustered-order scans
  // stay on serial FullScan.
  if (ScanSource() != nullptr && !lock_rows_ && !ReportsClusteredOrder() &&
      MaxRows() == std::numeric_limits<size_t>::max() &&
      stats_.Rows() >= kParallelScanMinRows &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
    return EmitViaPipeline(*this, txn);
  }
  return MakeFullScan(txn.txn_, table_, MaxRows(), lock_rows_,
                      wait_for_write_intent_, ClusteredColumn(), projection_);
}

Executor SelectionPlan::EmitExecutor(TransactionContext& ctx) const {
  if (!ChildAppliesPredicate() &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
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
        if (const auto& proj = fsp->Projection(); proj.has_value()) {
          if (vrf.schema_col < proj->size()) {
            table_col = (*proj)[vrf.schema_col];
          } else {
            col_valid = false;
          }
        }
        if (col_valid) {
          auto full_scan = MakeFullScan(
              ctx.txn_, *fsp->ScanSource(), fsp->MaxRows(), /*lock_rows=*/false,
              /*wait_for_write_intent=*/true, fsp->ClusteredColumn(),
              fsp->Projection());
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
      index_scan != nullptr && index_scan->EnforcesIntegerPredicate(exp_)) {
    return src;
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
        SortedByIndexKey(txn, std::make_shared<FullScan>(txn.txn_, table_),
                         table_.GetSchema(), table_, index_, ascending_);
    Executor projected = std::make_shared<Projection>(
        select_items_, table_.GetSchema(), std::move(scan));
    auto distinct = std::make_shared<OocDistinctSink>(
        GetSchema(), std::vector<slot_t>{}, "Distinct",
        std::vector<Expression>{}, /*preserve_input_order=*/true);
    return WrapWithSink(txn, std::move(projected), std::move(distinct),
                        "Distinct", GetSchema());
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

Executor IndexScanPlan::EmitExecutor(TransactionContext& txn) const {
  std::vector<Value> begin_key = begin_key_;
  std::vector<Value> end_key = end_key_;
  auto point_ranges = point_ranges_;
  if (ContainsParameterSlot(where_)) {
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
    Executor scan = ScanAndFilter(txn.txn_, table_, where_, lock_rows_,
                                  wait_for_write_intent_);
    // DML scans need row positions (dropped by sort) and ignore key order.
    if (lock_rows_) {
      return scan;
    }
    return SortedByIndexKey(txn, std::move(scan), table_.GetSchema(), table_,
                            index_, ascending_);
  };
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(index_.Root());
  bool stale = txn.txn_.IndexKeysMayBeStale(index_.Root());
  if (stale && !lock_rows_) {
    if (const auto changes = txn.txn_.IndexKeyChangesSinceSnapshot(
            index_.Root(), index_read_guard)) {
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
      IndexScanIterator probe(table_, index_, txn.txn_, begin_key, end_key,
                              ascending_, true, &index_read_guard);
      owned_point = probe.IsValid() && txn.txn_.HasWriteSet(probe.Position());
    }
    if (!owned_point) {
      index_read_guard = TransactionManager::IndexReadGuard();
      return stale_fallback();
    }
  }
  const bool unbounded = LimitHint() == std::numeric_limits<size_t>::max();
  if (!point_ranges.empty()) {
    const bool prefetch =
        unbounded && EmitRowCount() / point_ranges.size() > kDefaultVectorSize;
    return std::make_shared<IndexScan>(txn.txn_, table_, index_, point_ranges,
                                       ascending_, where_, GetSchema(),
                                       lock_rows_, wait_for_write_intent_,
                                       std::move(index_read_guard), prefetch);
  }
  return std::make_shared<IndexScan>(
      txn.txn_, table_, index_, begin_key, end_key, ascending_, where_,
      GetSchema(), lock_rows_, wait_for_write_intent_,
      std::move(index_read_guard),
      unbounded && EmitRowCount() > kDefaultVectorSize);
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
    Executor executor = ScanAndFilter(txn.txn_, table_, where_);
    const size_t cap = index_.sc_.key_.size() + index_.sc_.include_.size();
    std::vector<NamedExpression> columns;
    std::vector<Column> projected_columns;
    columns.reserve(cap);
    projected_columns.reserve(cap);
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
        txn, std::move(projected),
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

Executor RelationRenamePlan::EmitExecutor(TransactionContext& ctx) const {
  return std::make_shared<RelationRenameExecutor>(src_->EmitExecutor(ctx),
                                                  relation_, physical_);
}

Executor EmptyPlan::EmitExecutor(TransactionContext& /*ctx*/) const {
  return std::make_shared<EmptyResultExecutor>();
}

Executor LateMaterializationJoinPlan::EmitExecutor(
    TransactionContext& ctx) const {
  CHECK_MSG(RightTable() != nullptr,
            "LateMaterializationJoinPlan requires a right table");
  const Schema& right_physical = RightTable()->GetSchema();
  CHECK_MSG(GetSchema().ColumnCount() > Left()->GetSchema().ColumnCount(),
            "LateMaterializationJoinPlan requires a right payload schema");
  CHECK_MSG(static_cast<int>(RightProjection().size()) ==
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
  auto any_stale = [&]() {
    return (left_index != nullptr &&
            ctx.txn_.IndexKeysMayBeStale(left_index->Root())) ||
           (right_index != nullptr &&
            ctx.txn_.IndexKeysMayBeStale(right_index->Root()));
  };
  if (any_stale()) {
    return EmitViaPipeline(*this, ctx);
  }
  Executor left_executor = Left()->EmitExecutor(ctx);
  Executor right_executor = Right()->EmitExecutor(ctx);
  if (any_stale()) {
    left_executor.reset();
    right_executor.reset();
    return EmitViaPipeline(*this, ctx);
  }
  return std::make_shared<ZigZagJoin>(
      std::move(left_executor), left.front(), std::move(right_executor),
      right.front(), Operation(), Predicate(),
      Left()->GetSchema() + Right()->GetSchema(), GetSchema());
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
      BuildKeyOffsets(left_src_->GetSchema(), seek.left_columns, &probe_left);
      BuildKeyOffsets(right_schema, seek.right_columns, &probe_right);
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
