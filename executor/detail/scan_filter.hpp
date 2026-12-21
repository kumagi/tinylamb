/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SCAN_FILTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SCAN_FILTER_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/runtime_filter.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/expression.hpp"
#include "table/full_scan_iterator.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Transaction;
class TransactionContext;
class Table;
struct SelectSource;
}  // namespace tinylamb

namespace tinylamb::relational_detail {

struct ColumnarSnapshotGuard {
  uint64_t generation;
  page_id_t first_pid;
  [[nodiscard]] static bool Clean(const Transaction& txn) noexcept;
  [[nodiscard]] bool MatchesLayout(const Table& table) const noexcept;
  [[nodiscard]] bool AllVisible(const Table& table,
                                const Transaction& txn) const noexcept;
  bool operator==(const ColumnarSnapshotGuard&) const = default;
};

// Execution-local proof for a complete, unchanged columnar snapshot.
// A missing proof never means that the relation is empty.
[[nodiscard]] std::optional<uint64_t> SnapshotRowCount(const Table& table,
                                                       const Transaction& txn);

struct SimpleComparePredicate {
  slot_t column{0};
  BinaryOperation op{BinaryOperation::kEquals};
  Value constant;
  bool int_payload{false};
  int64_t int_constant{0};
  bool double_payload{false};
  double double_constant{0.0};
  // Set at compile time for plain strings to compare bytes directly.
  bool plain_string_payload{false};
  bool date_string_payload{false};
  bool timestamp_payload{false};
  bool column_payload{false};
  slot_t right_column{0};
};

struct MembershipStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view value) const noexcept {
    return std::hash<std::string_view>{}(value);
  }
};
using MembershipStringSet =
    std::unordered_set<std::string, MembershipStringHash, std::equal_to<>>;

struct PrebuiltMembershipPredicate {
  slot_t column{0};
  bool negated{false};
  ValueType domain_type{ValueType::kNull};
  std::shared_ptr<const FlatIntSet> values;
  std::shared_ptr<const RuntimeFilterGroup> runtime_filter;
  bool contains_null{false};
  bool existence{false};
  std::shared_ptr<const MembershipStringSet> string_values;
  std::shared_ptr<const FlatIntKeyMap<std::pair<int64_t, int64_t>>>
      distinct_witness_minmax;
  slot_t witness_column{0};
  ValueType witness_type{ValueType::kNull};
  std::optional<slot_t> packed_pair_col2;
  ValueType packed_pair_type2{ValueType::kNull};
  std::optional<int64_t> min_int;
  std::optional<int64_t> max_int;
};

struct FilterCompileEnv {
  TransactionContext* context{nullptr};
  const Scope* outer{nullptr};
  const CteMap* ctes{nullptr};
  size_t input_rows{0};
  bool prebuild_only_exists{false};
  const Relation* input_relation{nullptr};
};

struct CompiledScanFilter {
  std::vector<SimpleComparePredicate> simple;
  std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
  std::vector<slot_t> not_null_columns;
  std::vector<Expression> residual;
  bool compile_decided_reject{false};
  struct DisjunctiveBranch {
    std::vector<SimpleComparePredicate> simple;
    std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
    std::vector<slot_t> not_null_columns;
    std::vector<Expression> residual;
  };
  std::vector<DisjunctiveBranch> disjunctive_branches;
  bool needs_unsigned_tagging{false};
  std::vector<slot_t> unsigned_columns;
  std::shared_ptr<const BatchExpression> residual_program;
};

bool FastLikeMatch(std::string_view value, std::string_view pattern);

// Returns true/false for clean match/reject; on runtime raise sets `error`.
bool MatchSimpleCompare(const Row& row, const SimpleComparePredicate& pred,
                        Status* error = nullptr);

std::optional<Value> TryDecideConstantConjunct(const Expression& predicate);

// Exact SQL 3VL membership verdict for a prebuilt IN / NOT IN set.
bool MatchPrebuiltMembership(const Row& row,
                             const PrebuiltMembershipPredicate& pred);

bool IsNonThrowingScanComparison(const Expression& predicate,
                                 const Schema& schema);

bool IsNonThrowingScanFilter(const Expression& predicate, const Schema& schema);

std::optional<SimpleComparePredicate> TryCompileSimpleCompare(
    const Expression& predicate, const Schema& schema);

// A bound scalar stage evaluates the whole predicate. In that case keep
// residual expressions for row replay without compiling a second evaluator.
CompiledScanFilter CompileScanFilter(const std::vector<Expression>& predicates,
                                     const Schema& schema,
                                     const FilterCompileEnv* env = nullptr,
                                     bool compile_residual = true);

bool MatchScanFilter(const Row& row, const Schema& schema,
                     const CompiledScanFilter& filter, const Scope* outer,
                     TransactionContext& context, const CteMap& ctes,
                     Status* error = nullptr,
                     ColumnLookupCache* lookup_cache = nullptr);

// Evaluates conjunctive filter predicates under commutative WHERE semantics
// (FALSE/NULL rejects and suppresses sibling errors; first error surfaces if
// no conjunct rejects). INNER joins only.
StatusOr<bool> EvaluateConjunctsTolerant(
    const std::vector<Expression>& conjuncts,
    const std::function<StatusOr<Value>(const Expression&)>& eval);

std::vector<IntegerPeekCompare> BuildIntegerPeeks(
    const CompiledScanFilter& filter, const std::vector<slot_t>* projection,
    const Schema& full_schema);

std::vector<VarcharPeekCompare> BuildVarcharPeeks(
    const CompiledScanFilter& filter, const std::vector<slot_t>* projection,
    const Schema& full_schema);

struct WorkerScanFilterPrograms {
  bool complete{false};
  std::shared_ptr<const BatchExpression> residual;
  std::vector<std::shared_ptr<const BatchExpression>> branch_residuals;

  // Only bindings are shared. A cursor borrows them for a worker's lifetime.
  struct Cursor {
    explicit Cursor(const WorkerScanFilterPrograms& programs);
    Cursor(WorkerScanFilterPrograms&&) = delete;
    BatchExpression::RowEvaluator residual;
    std::vector<BatchExpression::RowEvaluator> branch_residuals;
    Status error{Status::kSuccess};
  };
};

WorkerScanFilterPrograms CompileWorkerFilter(const CompiledScanFilter& filter,
                                             const Schema& schema);

// 0 = reject, 1 = accept, 2 = defer to contextual MatchScanFilter.
int MatchScanFilterWorker(const Row& row, const Schema& schema,
                          const CompiledScanFilter& filter,
                          WorkerScanFilterPrograms::Cursor& cursor);

StatusOr<Relation> LoadSource(
    TransactionContext& context, const SelectSource& source, const Scope* outer,
    const CteMap& ctes, const std::vector<slot_t>* projection = nullptr,
    const std::vector<Expression>* scan_predicates = nullptr,
    const ScanRuntimeFilter* runtime_filter = nullptr);

Relation UnnestValueToRelation(const SelectSource& source,
                               const Value& array_val);

bool ContainsQuery(const Expression& expression);

std::vector<Expression> FoldRowIndependentSubqueries(
    TransactionContext& context, const std::vector<Expression>& predicates,
    const Scope* outer, const CteMap& ctes);

Status FilterRelation(TransactionContext& context, Relation* relation,
                      const std::vector<Expression>& predicates,
                      const Scope* outer, const CteMap& ctes);

std::vector<Expression> SplitDisjuncts(const Expression& expression);

Expression CombineDisjuncts(const std::vector<Expression>& expressions);

// Raw comparison dispatch; callers verify type pairs before invoking.
template <typename Left, typename Right>
bool ComparePositional(BinaryOperation op, const Left& left,
                       const Right& right) {
  switch (op) {
    case BinaryOperation::kEquals:
      return left == right;
    case BinaryOperation::kNotEquals:
      return left != right;
    case BinaryOperation::kLessThan:
      return left < right;
    case BinaryOperation::kLessThanEquals:
      return left <= right;
    case BinaryOperation::kGreaterThan:
      return left > right;
    case BinaryOperation::kGreaterThanEquals:
      return left >= right;
    default:
      return false;
  }
}

}  // namespace tinylamb::relational_detail

namespace tinylamb {

struct CosineRangeFilter {
  slot_t schema_col{0};
  std::vector<float> query;
  double threshold{0.0};
  bool strict_less{false};
};

// Inspects top-level AND conjuncts of `expr` for
// `COSINE_DISTANCE(col, const_vec) <= r` / `< r` (and flipped forms).
[[nodiscard]] bool TryExtractCosineRangeFilter(const Expression& expr,
                                               const Schema& schema,
                                               CosineRangeFilter* out);

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_SCAN_FILTER_HPP
