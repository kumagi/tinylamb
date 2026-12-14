/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/bitmap_scan.hpp"

#include <algorithm>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "index/index_scan_iterator.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

BitmapIndexScan::BitmapIndexScan(
    Transaction& txn, const Table& table, const Index& index,
    const Value& begin, const Value& end,
    TransactionManager::IndexReadGuard* index_read_guard)
    : txn_(&txn),
      table_(&table),
      index_(&index),
      begin_key_({begin}),
      end_key_({end}),
      index_read_guard_(index_read_guard) {}

BitmapIndexScan::BitmapIndexScan(
    Transaction& txn, const Table& table, const Index& index,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
    TransactionManager::IndexReadGuard* index_read_guard)
    : txn_(&txn),
      table_(&table),
      index_(&index),
      begin_key_(begin_key),
      end_key_(end_key),
      index_read_guard_(index_read_guard) {}

StatusOr<std::vector<RowPosition>> BitmapIndexScan::ScanPositions() const {
  RETURN_IF_FAIL(txn_->CheckStatementTimeout());
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  std::vector<RowPosition> positions;
  IndexScanIterator it(*table_, *index_, *txn_, begin_key_, end_key_, true,
                       false, index_read_guard_);
  size_t steps = 0;
  for (; it.IsValid(); ++it) {
    if ((steps++ & 255U) == 0) {
      RETURN_IF_FAIL(txn_->CheckStatementTimeout());
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    positions.push_back(it.Position());
  }
  // A sticky page/IO error makes IsValid() false just like a clean exhaustion.
  // This route materializes the whole position set before the heap is read,
  // so a truncated set would silently return fewer rows. Fail closed.
  RETURN_IF_FAIL(it.GetStatus());
  std::sort(positions.begin(), positions.end(), RowPositionComparator{});
  positions.erase(std::unique(positions.begin(), positions.end()),
                  positions.end());
  return positions;
}

BitmapHeapScan::BitmapHeapScan(Transaction& txn, const Table& table,
                               std::vector<RowPosition> positions,
                               Expression where, Schema schema,
                               std::string bitmap_operation)
    : txn_(&txn),
      table_(&table),
      positions_(std::move(positions)),
      where_(std::move(where)),
      where_conjuncts_(SplitConjuncts(where_)),
      schema_(std::move(schema)),
      bitmap_operation_(std::move(bitmap_operation)) {
  // T3765: no sort/unique here.  Every producer hands this constructor a
  // sorted, duplicate-free vector -- BitmapIndexScan::ScanPositions() sorts
  // and dedups before returning, and BitmapAnd/BitmapOr are
  // set_intersection/set_union over such vectors (closed under sorted+
  // unique).  The old second std::sort doubled the O(N log N) comparator
  // traffic on multi-million-position bitmap scans for zero effect.
}

size_t BitmapHeapScan::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset(schema_, max_rows);
  if (!ok() || max_rows == 0) {
    return 0;
  }
  const auto check_timeout = [&]() -> bool {
    if (const Status ts = txn_->CheckStatementTimeout();
        ts != Status::kSuccess) {
      FailWith(ts);
      destination->Reset();
      return false;
    }
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      FailWith(ts);
      destination->Reset();
      return false;
    }
    return true;
  };
  if (!check_timeout()) {
    return 0;
  }
  size_t steps = 0;
  while (destination->Size() < max_rows && offset_ < positions_.size()) {
    if ((steps++ & 255U) == 0 && !check_timeout()) {
      return 0;
    }
    const RowPosition pos = positions_[offset_++];
    StatusOr<Row> row_or = table_->Read(*txn_, pos);
    if (row_or.GetStatus() == Status::kNotExists) {
      // The row is invisible to this snapshot (e.g. a newer committed
      // insert whose key reached this bitmap); drop it silently, matching
      // IndexScanIterator::ResolveRow and the OocBitmapScanSource path.
      continue;
    }
    if (row_or.GetStatus() != Status::kSuccess) {
      FailWith(row_or.GetStatus());
      return destination->Size();
    }
    if (where_) {
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          where_conjuncts_, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(row_or.Value(), schema_);
          });
      if (!pass.HasValue()) {
        FailWith(pass.GetStatus());
        return destination->Size();
      }
      if (!pass.Value()) {
        continue;
      }
    }
    destination->Append(std::move(row_or.Value()), pos);
  }
  return destination->Size();
}

void BitmapHeapScan::Dump(std::ostream& o, int /*indent*/) const {
  o << bitmap_operation_ << "\n  BitmapHeapScan: (" << positions_.size()
    << " positions)";
  if (where_) {
    o << "\n  Recheck: " << *where_;
  }
}

}  // namespace tinylamb
