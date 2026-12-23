/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/high_access.hpp"

#include <algorithm>
#include <bit>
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
#include "executor/detail/scan_filter.hpp"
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

class AppendRowPositionExecutor final : public ExecutorBase {
 public:
  explicit AppendRowPositionExecutor(Executor inner)
      : inner_(std::move(inner)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    if (inner_ == nullptr) {
      destination->Reset();
      return 0;
    }
    DataChunk src;
    const size_t n = inner_->NextBatch(&src, max_rows);
    if (n == 0) {
      destination->Reset();
      return 0;
    }
    if (src.HasSelection()) {
      src.MaterializeSelection();
    }
    std::vector<ColumnVector> cols;
    cols.reserve(src.ColumnCount() + 2);
    for (size_t c = 0; c < src.ColumnCount(); ++c) {
      cols.push_back(std::move(src.ColumnAt(c)));
    }
    ColumnVector pid_col;
    ColumnVector slot_col;
    auto pid_dw = pid_col.BeginDirectWrite(ValueType::kInt64, n);
    auto slot_dw = slot_col.BeginDirectWrite(ValueType::kInt64, n);
    auto* pids = static_cast<int64_t*>(pid_dw.data);
    auto* slots = static_cast<int64_t*>(slot_dw.data);
    for (size_t i = 0; i < n; ++i) {
      const RowPosition& pos = src.PositionAt(i);
      pids[i] = std::bit_cast<int64_t>(pos.page_id);
      slots[i] = static_cast<int64_t>(pos.slot);
    }
    pid_col.CommitDirectWrite(n, false);
    slot_col.CommitDirectWrite(n, false);
    cols.push_back(std::move(pid_col));
    cols.push_back(std::move(slot_col));
    destination->AdoptColumns(std::move(cols), n, &src, false);
    return n;
  }

  void Dump(std::ostream& o, int indent) const override {
    if (inner_ != nullptr) {
      inner_->Dump(o, indent);
      o << " [emit_row_position]";
    }
  }

  Status GetStatus() const override {
    return inner_ != nullptr ? inner_->GetStatus() : Status::kSuccess;
  }

 private:
  Executor inner_;
};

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

}  // namespace
Executor HighLowering::Failed(Status status) {
  return std::make_shared<FailedScanExecutor>(std::move(status));
}
Executor HighScan::Open(HighOp op, TransactionContext& txn,
                        const Fallback& fallback,
                        const CosineRangeFilter* range) const {
  switch (op) {
    case HighOp::kScan: {
      auto scan = MakeFullScan(txn.txn_, *table, max_rows, lock_rows, wait,
                               clustered, projection);
      if (range) {
        const auto col =
            projection ? projection->at(range->schema_col) : range->schema_col;
        scan->SetVectorRangeFilter(col, range->query, range->threshold,
                                   range->strict_less);
      }
      if (emit_row_position) {
        return std::make_shared<AppendRowPositionExecutor>(std::move(scan));
      }
      return scan;
    }
    case HighOp::kIndexScan:
      return OpenIndex(txn, fallback);
    case HighOp::kIndexOnlyScan:
      return OpenCovering(txn, fallback);
    case HighOp::kSkipScanDistinct:
      return OpenDistinct(txn, fallback);
    default:
      return std::make_shared<FailedScanExecutor>(Status::kInvalidArgument);
  }
}

Executor HighScan::OpenDistinct(TransactionContext& txn,
                                const Fallback& fallback) const {
  const auto& relation = *table;
  const auto& access = *index;
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return fallback(txn);
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return fallback(txn);
  }
  Executor scan = std::make_shared<SkipScanDistinct>(
      txn.txn_, relation, access, std::vector<Value>{}, std::vector<Value>{},
      ascending, ConstantValueExp(Value(true)), relation.GetSchema(), 0,
      std::move(index_read_guard));
  return std::make_shared<Projection>(select, relation.GetSchema(),
                                      std::move(scan));
}

Executor HighScan::OpenIndex(TransactionContext& txn,
                             const Fallback& fallback) const {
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
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  bool stale = txn.txn_.IndexKeysMayBeStale(access.Root());
  if (stale && !lock_rows && skip_prefix_cols == 0) {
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
      // DML needs row positions and ignores index-key order.
      if (lock_rows)
        return ScanAndFilter(txn.txn_, relation, where, true, wait);
      return fallback(txn);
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
      skip_prefix_cols == 0 && unbounded && estimated_rows > kDefaultVectorSize,
      skip_prefix_cols);
}

Executor HighScan::OpenCovering(TransactionContext& txn,
                                const Fallback& fallback) const {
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
  if (txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return fallback(txn);
  }
  auto index_read_guard = txn.txn_.AcquireIndexReadGuard(access.Root());
  if (!index_read_guard.HoldsLock() ||
      txn.txn_.IndexKeysMayBeStale(access.Root())) {
    return fallback(txn);
  }
  if (!point_ranges.empty()) {
    return std::make_shared<IndexOnlyScan>(
        txn.txn_, relation, access, point_ranges, ascending, where,
        relation.GetSchema(), std::move(index_read_guard));
  }
  return std::make_shared<IndexOnlyScan>(
      txn.txn_, relation, access, begin_key, end_key, ascending, where,
      relation.GetSchema(), std::move(index_read_guard));
}

}  // namespace tinylamb
