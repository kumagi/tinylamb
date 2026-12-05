/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//
// Created by kumagi on 22/06/19.
//

#ifndef TINYLAMB_INDEX_SCAN_HPP
#define TINYLAMB_INDEX_SCAN_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "executor/executor_base.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "index/index_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Index;
class Table;
class Transaction;

class IndexScan : public ExecutorBase {
 public:
  IndexScan(Transaction& txn, const Table& table, const Index& index,
            const Value& begin, const Value& end, bool ascending,
            Expression where, const Schema& sc, bool lock_rows = false,
            bool wait_for_write_intent = true,
            TransactionManager::IndexReadGuard index_read_guard = {},
            bool prefetch = true);
  IndexScan(Transaction& txn, const Table& table, const Index& index,
            const std::vector<Value>& begin_key,
            const std::vector<Value>& end_key, bool ascending, Expression where,
            Schema sc, bool lock_rows = false,
            bool wait_for_write_intent = true,
            TransactionManager::IndexReadGuard index_read_guard = {},
            bool prefetch = true);
  // Point-union access (IN lists): scans each [begin,end] key range
  // in sequence. Ranges must be sorted and disjoint for ordered output.
  IndexScan(
      Transaction& txn, const Table& table, const Index& index,
      std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
      bool ascending, Expression where, Schema sc, bool lock_rows = false,
      bool wait_for_write_intent = true,
      TransactionManager::IndexReadGuard index_read_guard = {},
      bool prefetch = true);
  IndexScan(const IndexScan&) = delete;
  IndexScan(IndexScan&&) = delete;
  IndexScan& operator=(const IndexScan&) = delete;
  IndexScan& operator=(IndexScan&&) = delete;
  ~IndexScan() override = default;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;
  bool EnforcesIntegerPredicate(const Expression& predicate) const;
  bool TrySetProjection(const std::vector<NamedExpression>& columns,
                        const Schema& output_schema);
  bool TrySetSparseProjection(const std::vector<NamedExpression>& columns,
                              const Expression& extra_predicate = nullptr);
  void Dump(std::ostream& o, int indent) const override;

 private:
  void CompileIntegerPeeks();
  void OpenRange(const std::vector<Value>& begin_key,
                 const std::vector<Value>& end_key);
  // IndexScan prefetch: (re)builds the look-ahead cursor for a range and
  // primes it |kIndexScanPrefetchDistance| entries ahead of the main
  // iterator.  A no-op when the A/B hatch disables prefetching.
  void OpenPrefetch(const std::vector<Value>& begin_key,
                    const std::vector<Value>& end_key);
  // Advances the look-ahead cursor one entry and warms the heap page at its
  // new position (best effort).  O(1) amortized: it is called once per main
  // iterator step, keeping the lead constant.
  void AdvancePrefetch();
  // The single place the main iterator advances: keeps the look-ahead cursor
  // in lockstep so the lead never drifts.
  void StepIterators();
  void ReleaseIndexReadGuard();

  Transaction& txn_;
  const Table& table_;
  const Index& index_;
  bool ascending_;
  bool lock_rows_;
  bool wait_for_write_intent_;
  size_t range_count_{1};
  // Ranges not opened yet (multi-range access only).
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> pending_;
  size_t pending_offset_{0};
  TransactionManager::IndexReadGuard index_read_guard_;
  std::unique_ptr<IndexScanIterator> iter_;
  // IndexScan prefetch: look-ahead cursor running
  // |kIndexScanPrefetchDistance| entries ahead of |iter_|; null when
  // prefetching is off (A/B hatch).
  std::unique_ptr<IndexScanIterator> prefetch_iter_;
  Expression cond_;
  // Top-level conjuncts of `cond_`; the filter follows commutative WHERE
  // semantics (executor/detail/scan_filter.hpp) so conjunct order is not
  // observable.
  std::vector<Expression> cond_conjuncts_;
  std::vector<IntegerPeekCompare> compiled_integer_peeks_;
  // Held by value (not reference): callers often pass a temporary Schema.
  Schema schema_;
  std::optional<std::vector<slot_t>> projection_;
  std::optional<std::vector<slot_t>> sparse_projection_;
  std::optional<Schema> projected_schema_;
  bool prefetch_enabled_{true};
  bool started_{false};
  struct IntRuntimeFilterEntry {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t output_col{0};
    ValueType type{ValueType::kInt64};
  };
  struct VarcharRuntimeFilterEntry {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t output_col{0};
  };
  struct CompositeRuntimeFilterEntry {
    std::shared_ptr<const RuntimeFilterGroup> group;
    std::vector<slot_t> output_cols;
    std::vector<ValueType> types;
    std::vector<bool> case_insensitive;
  };
  std::vector<IntRuntimeFilterEntry> runtime_filters_;
  std::vector<VarcharRuntimeFilterEntry> varchar_runtime_filters_;
  std::vector<CompositeRuntimeFilterEntry> composite_runtime_filters_;
  bool runtime_filter_rejects_all_{false};
  std::string multi_range_bounds_;
  uint64_t rows_visited_{0};
  uint64_t rows_skipped_invalid_{0};
  uint64_t rows_filtered_residual_{0};
  uint64_t rows_emitted_{0};
};

// EXPLAIN-facing wrapper over an index scan executor: marks the access path
// as the skip-scan family (seek-driven index navigation) while delegating
// every operation to the wrapped scan.
class IndexSkipScanExecutor final : public ExecutorBase {
 public:
  explicit IndexSkipScanExecutor(Executor inner) : inner_(std::move(inner)) {}
  IndexSkipScanExecutor(const IndexSkipScanExecutor&) = delete;
  IndexSkipScanExecutor& operator=(const IndexSkipScanExecutor&) = delete;
  IndexSkipScanExecutor(IndexSkipScanExecutor&&) = delete;
  IndexSkipScanExecutor& operator=(IndexSkipScanExecutor&&) = delete;
  ~IndexSkipScanExecutor() override = default;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override {
    return inner_->NextBatch(destination, max_rows);
  }
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override {
    return inner_->AttachRuntimeFilter(group, column, type);
  }
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override {
    return inner_->AttachCompositeRuntimeFilter(group, columns, types,
                                                case_insensitive);
  }
  void Dump(std::ostream& o, int indent) const override;
  void Explain(std::ostream& o, int indent) const override { Dump(o, indent); }
  [[nodiscard]] Status GetStatus() const override {
    return inner_->GetStatus();
  }

 private:
  Executor inner_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_HPP
