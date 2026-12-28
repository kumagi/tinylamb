/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HIGH_ACCESS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HIGH_ACCESS_HPP
#include <functional>
#include <limits>

#include "common/join_kind.hpp"
#include "common/late_materialization.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/high_program.hpp"
#include "expression/lookup_seek.hpp"
#include "expression/statement.hpp"
#include "expression/table_sample_spec.hpp"
#include "table/full_scan_iterator.hpp"
namespace tinylamb {
class Index;
class Table;
class ExecutorBase;
class TransactionContext;

// Table and index addresses are catalog bindings scoped to the transaction.
// Reset binds a new cursor to the same access description and snapshot.
struct HighScan {
  struct Range {
    const Index* index;
    std::vector<Value> begin_key, end_key;
  };
  struct VectorSearch {
    std::string index_name;
    Value query;
    size_t top_k{}, ef_search{};
  };
  struct SearchIndex {
    size_t index_pos{};
    std::string index_name;
    std::string query;
    bool exact{};
  };
  std::optional<VectorSearch> vector_search;
  std::optional<SearchIndex> search_index;
  const Table* table{};
  const Index* index{};
  size_t max_rows{SIZE_MAX}, estimated_rows{}, stats_rows{}, generation{},
      skip_prefix_cols{};
  slot_t clustered{std::numeric_limits<slot_t>::max()};
  bool parallel_size{}, lock_rows{}, wait{true}, ascending{true},
      reports_order{}, intersect{}, stats_measured{}, search_index_decided{},
      emit_row_position{};
  // Per-output-slot distinct-value estimate (0 = unknown/unmeasured).
  std::vector<size_t> column_ndv;
  std::optional<std::vector<slot_t>> projection;
  std::vector<IntegerPeekCompare> peek;
  std::vector<Value> begin, end;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> points;
  std::vector<Range> ranges;
  std::vector<slot_t> covered;
  Expression where;
  std::vector<NamedExpression> select;
  Schema schema;
  using Fallback =
      std::function<std::shared_ptr<ExecutorBase>(TransactionContext&)>;
  std::shared_ptr<ExecutorBase> Open(HighOp op, TransactionContext& txn,
                                     const Fallback& fallback,
                                     const CosineRangeFilter* range) const;
  std::shared_ptr<ExecutorBase> OpenIndex(TransactionContext& txn,
                                          const Fallback& fallback) const;
  std::shared_ptr<ExecutorBase> OpenCovering(TransactionContext& txn,
                                             const Fallback& fallback) const;
  std::shared_ptr<ExecutorBase> OpenDistinct(TransactionContext& txn,
                                             const Fallback& fallback) const;
};
struct HighJoin {
  [[nodiscard]] bool OutputsLeftOnly() const {
    return kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
           kind == JoinKind::kNullAwareAnti;
  }

  std::vector<ColumnName> left_keys, right_keys;
  const Table* table{};
  const Index* index{};
  std::optional<LookupSeek> lookup;
  std::vector<bool> null_safe;
  std::vector<bool> ascending;
  bool build_left{}, dynamic_filter{}, semi_reduction{}, nested_loop{},
      unique{}, allow_build_side_flip{};
  size_t left_rows{}, right_rows{};
  JoinKind kind{JoinKind::kInner};
  BinaryOperation comparison{};
  BinaryOperation comparison2{};
  Expression ie_left_expr2;
  Expression ie_right_expr2;
  LateMaterializationIdentity identity{};
  LateMaterializationRowIdBinding row_id{};
  std::vector<slot_t> projection;
  std::vector<JoinSafeKeyGuard> safe_key_guards;
};
struct HighFreeJoin {
  struct Atom {
    std::vector<size_t> key_vars;
    std::vector<ColumnName> key_cols;
  };
  struct Level {
    std::vector<size_t> vars;
    size_t cover_atom{0};
    std::vector<size_t> probe_atoms;
  };
  struct OutputRef {
    size_t atom{0};
    size_t col{0};
  };
  std::vector<Atom> atoms;
  std::vector<Level> levels;
  std::vector<OutputRef> output_map;
  size_t num_vars{0};
};
struct LambLoop {
  std::string name;
  std::shared_ptr<const SelectStatement> query;
  std::optional<RecursiveDepthSpec> depth;
  std::shared_ptr<const RecursiveTerms> terms;
  Schema work;
};
struct LambApply {
  std::string alias;
  std::shared_ptr<const SelectStatement> query;
  JoinKind kind{JoinKind::kInner};
  bool has_outer{}, has_inner{};
};
struct HighSource {
  std::string name, alias;
  std::optional<TableSampleSpec> sample;
  Schema section;
  bool left_outer{};
};
}  // namespace tinylamb
#endif
