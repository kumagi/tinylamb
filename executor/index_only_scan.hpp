/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_ONLY_SCAN_HPP
#define TINYLAMB_INDEX_ONLY_SCAN_HPP

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/runtime_filter.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor_base.hpp"
#include "expression/expression.hpp"
#include "index/index_scan_iterator.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Index;
class Table;
class Schema;
class Transaction;
class Value;

class IndexOnlyScan : public ExecutorBase {
 public:
  IndexOnlyScan(Transaction& txn, const Table& table, const Index& index,
                const Value& begin, const Value& end, bool ascending,
                Expression where, const Schema& sc,
                TransactionManager::IndexReadGuard index_read_guard = {});
  IndexOnlyScan(Transaction& txn, const Table& table, const Index& index,
                const std::vector<Value>& begin_key,
                const std::vector<Value>& end_key, bool ascending,
                Expression where, const Schema& sc,
                TransactionManager::IndexReadGuard index_read_guard = {});
  IndexOnlyScan(
      Transaction& txn, const Table& table, const Index& index,
      std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
      bool ascending, Expression where, const Schema& sc,
      TransactionManager::IndexReadGuard index_read_guard = {});
  IndexOnlyScan(const IndexOnlyScan&) = delete;
  IndexOnlyScan(IndexOnlyScan&&) = delete;
  IndexOnlyScan& operator=(const IndexOnlyScan&) = delete;
  IndexOnlyScan& operator=(IndexOnlyScan&&) = delete;
  ~IndexOnlyScan() override = default;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  void Dump(std::ostream& o, int indent) const override;
  // Called before iteration by a scalar COUNT(DISTINCT key) consumer. Other
  // aggregates still need the multiplicity of every visible index entry.
  bool TryEnableKeyDeduplication();

 private:
  static Schema KeySchema(const Index& idx, const Schema& input_schema);
  static Schema ValueSchema(const Index& idx, const Schema& input_schema);
  static Schema OutputSchema(const Index& idx, const Schema& input_schema);
  static std::vector<slot_t> OutputTableColumns(const Index& idx);

  struct IntRuntimeFilterEntry {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t output_col{0};
    ValueType type{ValueType::kInt64};
  };

  void OpenRange(const std::vector<Value>& begin_key,
                 const std::vector<Value>& end_key);
  [[nodiscard]] bool MissingIndexReadGuard() const;
  const Table& table_;
  const Index& index_;
  Transaction& txn_;
  size_t range_count_{1};
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> pending_;
  size_t pending_offset_{0};
  std::string multi_range_bounds_;
  bool was_stale_{false};
  uint64_t initial_mutation_epoch_{0};
  TransactionManager::IndexReadGuard index_read_guard_;
  std::unique_ptr<IndexScanIterator> iter_;
  Expression cond_;
  bool constant_true_{false};
  // Top-level conjuncts of `cond_`; the filter follows commutative WHERE
  // semantics (executor/detail/scan_filter.hpp) so conjunct order is not
  // observable.
  std::vector<Expression> cond_conjuncts_;
  std::vector<BatchExpression> cond_programs_;
  std::vector<BatchExpression::RowEvaluator> evaluators_;
  bool key_only_condition_{false};
  std::optional<size_t> condition_key_generation_;
  bool condition_key_passed_{false};
  Schema key_schema_;
  Schema value_schema_;
  Schema output_schema_;
  std::vector<slot_t> include_offsets_;
  std::vector<slot_t> output_table_cols_;
  std::string table_name_;
  std::vector<IntRuntimeFilterEntry> runtime_filters_;
  std::vector<VarcharRuntimeFilterEntry> varchar_runtime_filters_;
  bool runtime_filter_rejects_all_{false};
  bool started_{false};
  bool ascending_{true};
  bool nonunique_keys_{false};
  bool distinct_keys_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_ONLY_SCAN_HPP
