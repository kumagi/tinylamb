/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <algorithm>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/bytecode.hpp"
#include "type/collation.hpp"

namespace tinylamb {
class SelectStatement;
class TransactionContext;
}  // namespace tinylamb

namespace tinylamb::relational_detail {

struct TopNOutputSlot {
  size_t col{0};
  bool is_coalesce{false};
  size_t fallback_col{0};
  const BytecodeProgram* program{nullptr};
};

struct ColumnarTopNKey {
  slot_t col{0};
  bool is_coalesce{false};
  slot_t fallback_col{0};
  std::optional<BytecodeProgram> program;
  ValueType result_type{ValueType::kNull};
  bool result_unsigned{false};
  bool result_interval{false};

  static ColumnarTopNKey Direct(slot_t c) {
    ColumnarTopNKey k;
    k.col = c;
    return k;
  }
  static ColumnarTopNKey Coalesce(slot_t c, slot_t fb) {
    ColumnarTopNKey k;
    k.col = c;
    k.is_coalesce = true;
    k.fallback_col = fb;
    return k;
  }
  static ColumnarTopNKey Computed(BytecodeProgram p, const Column& res_col) {
    ColumnarTopNKey k;
    k.program = std::move(p);
    k.result_type = res_col.Type();
    k.result_unsigned = res_col.IsUnsigned();
    k.result_interval = res_col.IsInterval();
    return k;
  }
};

using ColumnarTopNResult = std::optional<
    std::pair<std::shared_ptr<relational_detail::ColumnarTable>, bool>>;

StatusOr<ColumnarTopNResult> TryColumnarBoundedTopN(
    const relational_detail::ColumnarTable& src_table, const Schema& src_schema,
    const Schema& out_schema, std::span<const TopNOutputSlot> output_slots,
    std::span<const ColumnarTopNKey> keys,
    std::span<const SortKeyOrder> order_specs, size_t topn_capacity);

struct KeyedRow {
  std::vector<Value> keys;
  Row row;
  size_t sequence{0};
};

size_t EstimateKeyedRowBytes(const KeyedRow& keyed);
bool KeyedRowPrecedes(const std::vector<SortKeyOrder>& order_specs,
                      const KeyedRow& left, const KeyedRow& right);
inline bool KeyedRowKeysEqual(const std::vector<SortKeyOrder>& order_specs,
                              const std::vector<Value>& left,
                              const std::vector<Value>& right) {
  if (left.size() != order_specs.size() || right.size() != order_specs.size()) {
    return false;
  }
  for (size_t i = 0; i < order_specs.size(); ++i) {
    if (order_specs[i].Compare(left[i], right[i]) != 0) {
      return false;
    }
  }
  return true;
}
Row EncodeKeyedRunRow(KeyedRow&& keyed);
StatusOr<KeyedRow> DecodeKeyedRunRow(Row&& encoded, size_t key_count);

Status MergeKeyedSpillRunsImpl(
    const std::vector<SortKeyOrder>& order_specs, std::vector<SpillFile>* runs,
    std::optional<size_t> max_emit,
    const std::function<StatusOr<bool>(KeyedRow&&)>& emit_entry);

template <typename EmitEntryFn>
Status MergeKeyedSpillRunsWithEntries(
    const std::vector<SortKeyOrder>& order_specs, std::vector<SpillFile>* runs,
    std::optional<size_t> max_emit, EmitEntryFn&& emit_entry) {
  return MergeKeyedSpillRunsImpl(order_specs, runs, max_emit,
                                 [&](KeyedRow&& entry) -> StatusOr<bool> {
                                   return emit_entry(std::move(entry));
                                 });
}

template <typename EmitFn>
Status MergeKeyedSpillRuns(const std::vector<SortKeyOrder>& order_specs,
                           std::vector<SpillFile>* runs,
                           std::optional<size_t> max_emit, EmitFn&& emit_row) {
  return MergeKeyedSpillRunsImpl(
      order_specs, runs, max_emit, [&](KeyedRow&& entry) -> StatusOr<bool> {
        RETURN_IF_FAIL(emit_row(std::move(entry.row)));
        return true;
      });
}

class ExternalKeyedSorter {
 public:
  ExternalKeyedSorter(std::vector<SortKeyOrder> order_specs,
                      bool bounded_requested, size_t topn_capacity,
                      bool top1_with_ties = false);

  Status Add(KeyedRow keyed);

  [[nodiscard]] bool Empty() const {
    return sortable_.empty() && sorted_runs_.empty();
  }
  [[nodiscard]] bool UsedBoundedHeap() const { return use_bounded_heap_; }
  [[nodiscard]] size_t TotalInputRows() const { return next_sequence_; }
  [[nodiscard]] size_t TopnCapacity() const { return topn_capacity_; }
  [[nodiscard]] const std::vector<SortKeyOrder>& OrderSpecs() const {
    return order_specs_;
  }

  template <typename EmitFn>
  Status EmitSorted(EmitFn&& emit_row) {
    if (sorted_runs_.empty()) {
      SortInMemory();
      const size_t count = bounded_requested_
                               ? std::min(sortable_.size(), topn_capacity_)
                               : sortable_.size();
      for (size_t i = 0; i < count; ++i) {
        std::vector<Value>().swap(sortable_[i].keys);
        RETURN_IF_FAIL(emit_row(std::move(sortable_[i].row)));
      }
      ClearInMemory();
      return Status::kSuccess;
    }
    if (!sortable_.empty()) {
      RETURN_IF_FAIL(FlushRun());
    }
    return MergeKeyedSpillRuns(order_specs_, &sorted_runs_,
                               bounded_requested_
                                   ? std::optional<size_t>(topn_capacity_)
                                   : std::nullopt,
                               std::forward<EmitFn>(emit_row));
  }

  template <typename EmitFn>
  Status EmitSortedWithTies(size_t offset, size_t limit, bool has_limit,
                            EmitFn&& emit_row) {
    if (has_limit && limit == 0) {
      ClearInMemory();
      sorted_runs_.clear();
      return Status::kSuccess;
    }
    return EmitSortedWithTiesImpl(
        offset, limit, has_limit,
        [&](Row&& r) -> Status { return emit_row(std::move(r)); });
  }

 private:
  void SortInMemory();
  void ClearInMemory();
  Status FlushRun();
  Status EmitSortedWithTiesImpl(size_t offset, size_t limit, bool has_limit,
                                const std::function<Status(Row&&)>& emit_row);

  std::vector<SortKeyOrder> order_specs_;
  bool bounded_requested_{false};
  bool use_bounded_heap_{false};
  bool top1_with_ties_{false};
  size_t topn_capacity_{0};
  size_t next_sequence_{0};
  std::vector<KeyedRow> sortable_;
  size_t buffered_bytes_{0};
  QueryMemoryCharge charge_;
  std::vector<SpillFile> sorted_runs_;
};

Column ProjectionDomainColumn(std::string_view name, const Column& source);
Column ProjectionExpressionColumn(std::string_view name,
                                  const Expression& expression,
                                  const Schema& schema);
bool IsScalarBytecodeCompilable(const Expression& node);

StatusOr<Relation> DistinctOf(Relation input,
                              const std::vector<Expression>& distinct_on = {},
                              TransactionContext* ctx = nullptr,
                              const Scope* outer = nullptr,
                              const CteMap* ctes = nullptr);

StatusOr<bool> TryDistinctOnOrderedWinners(TransactionContext& context,
                                           const SelectStatement& statement,
                                           Relation* output, const Scope* outer,
                                           const CteMap& ctes);

Status ApplyOrderBy(TransactionContext& context,
                    const SelectStatement& statement, Relation* output,
                    const Scope* outer, const CteMap& ctes,
                    bool allow_bounded = true);

StatusOr<Relation> LimitedRows(const SelectStatement& statement,
                               Relation&& input,
                               TransactionContext* context = nullptr,
                               const Scope* outer = nullptr,
                               const CteMap* ctes = nullptr);

}  // namespace tinylamb::relational_detail
