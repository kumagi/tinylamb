/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_LOOKUP_JOIN_HPP
#define TINYLAMB_LOOKUP_JOIN_HPP

#include <optional>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/status_or.hpp"
#include "executor/executor_base.hpp"
#include "expression/expression.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"

namespace tinylamb {
class Table;
class Transaction;

// Index nested-loop join (lookup join). Probes `right_idx` per left row using
// equality prefix [0, range_position) plus optional single/interval range bound
// on `range_position`. The seek is only an enclosure; Matches re-checks all
// join keys and range bounds per candidate, falling back to a prefix scan on
// NULL, NaN, cross-typed, or unsigned bounds. An und:ci probe value has no
// single position in a byte-ordered index, so the seek stops at the key column
// before it (down to the whole index) and Matches decides.
class LookupJoin : public ExecutorBase {
 public:
  LookupJoin(
      Transaction& txn, Executor left, std::vector<slot_t> left_cols,
      const Table& tbl, const Index& idx, std::vector<slot_t> right_cols,
      std::optional<size_t> range_position = std::nullopt,
      BinaryOperation range_operation = BinaryOperation::kLessThan,
      std::optional<slot_t> second_range_column = std::nullopt,
      std::optional<BinaryOperation> second_range_operation = std::nullopt,
      TransactionManager::IndexReadGuard index_read_guard = {},
      JoinKind kind = JoinKind::kInner, Expression residual = Expression(),
      Schema residual_schema = Schema());
  LookupJoin(const LookupJoin&) = delete;
  LookupJoin(LookupJoin&&) = delete;
  LookupJoin& operator=(const LookupJoin&) = delete;
  LookupJoin& operator=(LookupJoin&&) = delete;
  ~LookupJoin() override = default;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;

  // True only for complete single-value unique-key point probes.
  [[nodiscard]] bool AtMostOneProbe() const { return at_most_one_; }

 private:
  bool NextRow(Row* dst);
  bool EmitUnmatchedLeft(Row* dst);
  bool Load();
  void BuildSeekRange(const Row& left_key);
  [[nodiscard]] StatusOr<bool> Matches(const Row& left_key,
                                       const Row& right_row) const;
  [[nodiscard]] std::optional<Value> SecondRangeBound() const;

  Transaction& txn_;
  Executor left_;
  std::vector<slot_t> left_cols_;
  const Table& right_;
  const Index& right_idx_;
  Row hold_left_;
  Row hold_left_key_;
  DataChunk left_batch_;
  size_t left_batch_pos_{0};
  uint64_t initial_mutation_epoch_{0};
  TransactionManager::IndexReadGuard index_read_guard_;
  std::unique_ptr<IndexScanIterator> right_it_;
  std::vector<slot_t> right_cols_;
  std::optional<size_t> range_position_;
  BinaryOperation range_operation_{BinaryOperation::kLessThan};
  std::optional<slot_t> second_range_column_;
  std::optional<BinaryOperation> second_range_operation_;
  ValueType range_key_type_{ValueType::kNull};
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  bool at_most_one_{false};
  // The current probe scans more than its equality prefix, so several keys of a
  // unique index can match it.
  bool widened_probe_{false};
  JoinKind kind_{JoinKind::kInner};
  Expression residual_;
  std::vector<Expression> residual_conjuncts_;
  Schema residual_schema_;
  bool left_matched_{false};
  bool pending_unmatched_{false};
};
}  // namespace tinylamb

#endif  // TINYLAMB_LOOKUP_JOIN_HPP
