/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/high_access.hpp"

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
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/high_lowering.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/scan_access.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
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

std::shared_ptr<FullScan> MakeFullScan(
    Transaction& txn, const Table& table, size_t max_rows, bool lock_rows,
    bool wait_for_write_intent, slot_t clustered,
    const std::optional<std::vector<slot_t>>& projection) {
  std::optional<ColumnName> clustered_order;
  if (clustered != std::numeric_limits<slot_t>::max()) {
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
  if (const Status st = HighLowering::BreakWithSink(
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
  HighLowering::FinalizeGraphPasses(
      {.extra = size_t{64} << 20, .force_blocking = true}, &graph);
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

}  // namespace
Executor HighLowering::Failed(Status status) {
  return std::make_shared<FailedScanExecutor>(std::move(status));
}
Executor HighScan::Open(HighOp op, TransactionContext& txn) const {
  switch (op) {
    case HighOp::kScan:
      return MakeFullScan(txn.txn_, *table, max_rows, lock_rows, wait,
                          clustered, projection);
    case HighOp::kIndexScan:
      return OpenIndex(txn);
    case HighOp::kIndexOnlyScan:
      return OpenCovering(txn);
    case HighOp::kSkipScanDistinct:
      return OpenDistinct(txn);
    default:
      return std::make_shared<FailedScanExecutor>(Status::kInvalidArgument);
  }
}

Executor HighScan::OpenDistinct(TransactionContext& txn) const {
  const auto& relation = *table;
  const auto& access = *index;
  auto stale_fallback = [&]() -> Executor {
    Executor scan =
        SortedByIndexKey(txn, std::make_shared<FullScan>(txn.txn_, relation),
                         relation.GetSchema(), relation, access, ascending);
    Executor projected = std::make_shared<Projection>(
        select, relation.GetSchema(), std::move(scan));
    auto distinct = std::make_shared<OocDistinctSink>(
        schema, std::vector<slot_t>{}, "Distinct", std::vector<Expression>{},
        /*preserve_input_order=*/true);
    return WrapWithSink(txn, std::move(projected), std::move(distinct),
                        "Distinct", schema);
  };
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return stale_fallback();
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return stale_fallback();
  }
  Executor scan = std::make_shared<SkipScanDistinct>(
      txn.txn_, relation, access, std::vector<Value>{}, std::vector<Value>{},
      ascending, ConstantValueExp(Value(true)), relation.GetSchema(), 0,
      std::move(index_read_guard));
  return std::make_shared<Projection>(select, relation.GetSchema(),
                                      std::move(scan));
}

Executor HighScan::OpenIndex(TransactionContext& txn) const {
  const auto& relation = *table;
  const auto& access = *index;
  std::vector<Value> begin_key = begin;
  std::vector<Value> end_key = end;
  auto point_ranges = points;
  if (ContainsParameterSlot(where)) {
    const ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
        where, relation.GetSchema(), access, !points.empty());
    if (!points.empty()) {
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
    Executor scan = ScanAndFilter(txn.txn_, relation, where, lock_rows, wait);
    // DML scans need row positions (dropped by sort) and ignore key order.
    if (lock_rows) {
      return scan;
    }
    return SortedByIndexKey(txn, std::move(scan), relation.GetSchema(),
                            relation, access, ascending);
  };
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  bool stale = txn.txn_.IndexKeysMayBeStale(access.Root());
  if (stale && !lock_rows) {
    if (const auto changes = txn.txn_.IndexKeyChangesSinceSnapshot(
            access.Root(), index_read_guard)) {
      stale = std::ranges::any_of(*changes, [&](const std::string& key) {
        if (point_ranges.empty()) {
          return IndexScanIterator::EncodedKeyMayOverlap(access, key, begin_key,
                                                         end_key);
        }
        return std::ranges::any_of(point_ranges, [&](const auto& range) {
          return IndexScanIterator::EncodedKeyMayOverlap(
              access, key, range.first, range.second);
        });
      });
    }
  }
  if (stale) {
    bool owned_point = false;
    if (lock_rows && point_ranges.empty() && access.StoresSingleValue() &&
        begin_key.size() == access.sc_.key_.size() && begin_key == end_key &&
        std::ranges::none_of(begin_key, &Value::IsNull)) {
      IndexScanIterator probe(relation, access, txn.txn_, begin_key, end_key,
                              ascending, true, &index_read_guard);
      owned_point = probe.IsValid() && txn.txn_.HasWriteSet(probe.Position());
    }
    if (!owned_point) {
      index_read_guard = TransactionManager::IndexReadGuard();
      return stale_fallback();
    }
  }
  const bool unbounded = max_rows == std::numeric_limits<size_t>::max();
  if (!point_ranges.empty()) {
    const bool prefetch =
        unbounded && estimated_rows / point_ranges.size() > kDefaultVectorSize;
    return std::make_shared<IndexScan>(
        txn.txn_, relation, access, point_ranges, ascending, where, schema,
        lock_rows, wait, std::move(index_read_guard), prefetch);
  }
  return std::make_shared<IndexScan>(
      txn.txn_, relation, access, begin_key, end_key, ascending, where, schema,
      lock_rows, wait, std::move(index_read_guard),
      unbounded && estimated_rows > kDefaultVectorSize);
}

Executor HighScan::OpenCovering(TransactionContext& txn) const {
  const auto& relation = *table;
  const auto& access = *index;
  std::vector<Value> begin_key = begin;
  std::vector<Value> end_key = end;
  if (ContainsParameterSlot(where)) {
    const ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
        where, relation.GetSchema(), access, /*want_points=*/false);
    begin_key = rebound.begin_key;
    end_key = rebound.end_key;
  }
  auto stale_fallback = [&] {
    Executor executor = ScanAndFilter(txn.txn_, relation, where);
    const size_t cap = access.sc_.key_.size() + access.sc_.include_.size();
    std::vector<NamedExpression> columns;
    std::vector<Column> projected_columns;
    columns.reserve(cap);
    projected_columns.reserve(cap);
    std::vector<bool> seen(relation.GetSchema().ColumnCount(), false);
    const auto add_slot = [&](slot_t offset) {
      if (offset < seen.size() && seen[offset]) {
        return;
      }
      if (offset < seen.size()) {
        seen[offset] = true;
      }
      const Column& col = relation.GetSchema().GetColumn(offset);
      columns.emplace_back(col.Name());
      projected_columns.push_back(col);
    };
    for (slot_t offset : access.sc_.key_) {
      add_slot(offset);
    }
    for (slot_t offset : access.sc_.include_) {
      add_slot(offset);
    }
    Executor projected = std::make_shared<Projection>(
        std::move(columns), relation.GetSchema(), std::move(executor));
    return SortedByIndexKey(
        txn, std::move(projected),
        Schema(relation.GetSchema().Name(), std::move(projected_columns)),
        relation, access, ascending);
  };
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return stale_fallback();
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  if (!index_read_guard.HoldsLock() ||
      txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return stale_fallback();
  }
  return std::make_shared<IndexOnlyScan>(
      txn.txn_, relation, access, begin_key, end_key, ascending, where,
      relation.GetSchema(), std::move(index_read_guard));
}

}  // namespace tinylamb
