/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_SCAN_HPP
#define TINYLAMB_INDEX_SCAN_HPP

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "common/runtime_filter.hpp"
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
            bool prefetch = true, size_t skip_prefix_cols = 0);
  // Point-union access (IN lists / disjunctive prefixes): `ranges` must be
  // sorted in ascending key order and disjoint. When `!ascending`, this
  // constructor reverses `ranges` once so both literal and rebound
  // parameterized scans emit ranges in descending order.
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
  [[nodiscard]] uint64_t RowsVisited() const noexcept { return rows_visited_; }

 private:
  [[nodiscard]] std::optional<slot_t> ResolveFilterTableCol(
      slot_t out_col) const;
  void CompileIntegerPeeks();
  void OpenRange(const std::vector<Value>& begin_key,
                 const std::vector<Value>& end_key);
  void OpenEncodedRange(const std::string& raw_begin,
                        const std::string& raw_end);
  // Look-ahead cursor `kIndexScanPrefetchDistance` entries ahead of `iter_`.
  void OpenPrefetch(const std::vector<Value>& begin_key,
                    const std::vector<Value>& end_key);
  void OpenEncodedPrefetch(const std::string& raw_begin,
                           const std::string& raw_end);
  void PrimePrefetch();
  void AdvancePrefetch();
  void WarmPrefetchPages(std::span<const page_id_t> page_ids);
  void StepIterators();
  bool AdvanceSkipScanPrefix();
  [[nodiscard]] bool MissingIndexReadGuard() const;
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
  size_t skip_prefix_cols_{0};
  std::vector<Value> skip_suffix_begin_;
  std::vector<Value> skip_suffix_end_;
  std::optional<std::string> skip_next_prefix_begin_;
  std::optional<std::string> skip_last_prefix_key_;
  bool was_stale_{false};
  uint64_t initial_mutation_epoch_{0};
  TransactionManager::IndexReadGuard index_read_guard_;
  std::unique_ptr<IndexScanIterator> iter_;
  // IndexScan prefetch: look-ahead cursor running
  // |kIndexScanPrefetchDistance| entries ahead of |iter_|; null when
  // prefetching is off (A/B hatch).
  std::unique_ptr<IndexScanIterator> prefetch_iter_;
  std::optional<page_id_t> last_prefetched_page_id_;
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

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_HPP
