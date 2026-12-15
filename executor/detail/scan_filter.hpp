/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SCAN_FILTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SCAN_FILTER_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/runtime_filter.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "table/full_scan_iterator.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class TransactionContext;
class Table;
struct SelectSource;
}  // namespace tinylamb

namespace tinylamb::relational_detail {

struct PushedScanProjection;
struct ScanTupleFilter;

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
  bool column_payload{false};
  slot_t right_column{0};
};

// `substr(col, 1, k) IN (c1..cn)` compiled to an ASCII byte-prefix test.
struct MembershipStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view value) const noexcept {
    return std::hash<std::string_view>{}(value);
  }
};
using MembershipStringSet =
    std::unordered_set<std::string, MembershipStringHash, std::equal_to<>>;

struct PrefixInPredicate {
  slot_t column{0};
  size_t prefix_len{0};
  std::vector<std::string> prefixes;
  std::vector<uint64_t> packed_table;
  size_t packed_mask{0};
  MembershipStringSet prefix_set;

  static constexpr uint64_t kEmptySlot = ~uint64_t{0};

  static uint64_t PackPrefix(std::string_view prefix) noexcept {
    uint64_t v = 0;
    std::memcpy(&v, prefix.data(), prefix.size());
    return v;
  }

  void Finalize();
  [[nodiscard]] bool Matches(std::string_view text) const noexcept;
};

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
};

struct PrebuiltScalarComparePredicate {
  slot_t column{0};
  slot_t key_column{0};
  BinaryOperation op{BinaryOperation::kEquals};
  ValueType key_type{ValueType::kNull};
  std::shared_ptr<const std::unordered_map<int64_t, Value>> values;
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
  std::vector<PrefixInPredicate> prefix_in;
  std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
  std::vector<PrebuiltScalarComparePredicate> prebuilt_scalar_compare;
  std::vector<Expression> residual;
  bool compile_decided_reject{false};
  struct DisjunctiveBranch {
    std::vector<SimpleComparePredicate> simple;
    std::vector<PrefixInPredicate> prefix_in;
    std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
    std::vector<Expression> residual;
  };
  std::vector<DisjunctiveBranch> disjunctive_branches;
  bool needs_unsigned_tagging{false};
  std::vector<slot_t> unsigned_columns;
  std::optional<BytecodeProgram> residual_bytecode;
};

bool FastLikeMatch(std::string_view value, std::string_view pattern);

// Returns true/false for clean match/reject; on runtime raise sets `error`.
bool MatchSimpleCompare(const Row& row, const SimpleComparePredicate& pred,
                        Status* error = nullptr);

bool MatchPrefixIn(const Row& row, const PrefixInPredicate& pred);

std::optional<PrefixInPredicate> TryCompilePrefixIn(const Expression& predicate,
                                                    const Schema& schema);

std::optional<Value> TryDecideConstantConjunct(const Expression& predicate);

// Exact SQL 3VL membership verdict for a prebuilt IN / NOT IN set.
bool MatchPrebuiltMembership(const Row& row,
                             const PrebuiltMembershipPredicate& pred);

bool MatchPrebuiltScalarCompare(const Row& row,
                                const PrebuiltScalarComparePredicate& pred,
                                Status* error = nullptr);

bool IsNonThrowingScanComparison(const Expression& predicate,
                                 const Schema& schema);

bool IsNonThrowingScanFilter(const Expression& predicate, const Schema& schema);

std::optional<SimpleComparePredicate> TryCompileSimpleCompare(
    const Expression& predicate, const Schema& schema);

CompiledScanFilter CompileScanFilter(const std::vector<Expression>& predicates,
                                     const Schema& schema,
                                     const FilterCompileEnv* env = nullptr);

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

struct NullPeekCompare {
  slot_t column;
  bool expect_null;
};

std::vector<NullPeekCompare> BuildNullPeeks(
    const CompiledScanFilter& filter, const Schema& projected_schema,
    const std::vector<slot_t>* projection, const Schema& full_schema);

std::vector<IntegerPeekCompare> BuildIntegerPeeks(
    const CompiledScanFilter& filter, const std::vector<slot_t>* projection,
    const Schema& full_schema);

struct WorkerScanFilterPrograms {
  bool complete{false};
  std::optional<BytecodeProgram> residual;
  std::vector<std::optional<BytecodeProgram>> branch_residuals;
};

WorkerScanFilterPrograms CompileWorkerFilter(const CompiledScanFilter& filter,
                                             const Schema& schema);

// 0 = reject, 1 = accept, 2 = defer to contextual MatchScanFilter.
int MatchScanFilterWorker(const Row& row, const Schema& schema,
                          const CompiledScanFilter& filter,
                          const WorkerScanFilterPrograms& programs);

bool TryFilterArenaCache(
    TransactionContext& context, const BaseRelationArena& arena,
    const Schema& cached_schema, const CompiledScanFilter* filter,
    const Schema* filter_view, const Scope* outer, const CteMap& ctes,
    const ScanRuntimeFilter* runtime_filter, Relation* result, Status* error);

StatusOr<Relation> ApplyTableSample(TransactionContext& context,
                                    const SelectSource& source, Relation input);

StatusOr<Relation> LoadSource(
    TransactionContext& context, const SelectSource& source, const Scope* outer,
    const CteMap& ctes, const std::vector<slot_t>* projection = nullptr,
    const std::vector<Expression>* scan_predicates = nullptr,
    const ScanRuntimeFilter* runtime_filter = nullptr,
    const ScanTupleFilter* tuple_filter = nullptr, bool columnar_output = false,
    const PushedScanProjection* pushed_projection = nullptr,
    bool* pushed_projection_applied = nullptr);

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
