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
  // Set at compile time when the constant is a plain (non-interval,
  // non-JSON, non-collated) string, letting MatchSimpleCompare compare
  // bytes directly instead of routing through TryEvaluateBinary per row.
  bool plain_string_payload{false};
  // A successfully parsed DATE string, held in int_constant while retaining
  // the original Value for mixed-domain rows and exact fallback evaluation.
  bool date_string_payload{false};
  // Column-vs-column compare (`l_receiptdate > l_commitdate`): when set,
  // MatchSimpleCompare reads both sides from the row positionally and
  // `constant` is unused.  Compile time only accepts like-kind numeric or
  // plain string pairs, so the positional compare cannot raise.
  bool column_payload{false};
  slot_t right_column{0};
};

// `substr(col, 1, k) IN (c1..cn)` compiled to a byte-prefix membership test.
// Every prefix must be plain ASCII: a leading multi-byte UTF-8 code point can
// then never match, and for an ASCII first byte one code point is one byte,
// so the byte-prefix verdict equals the AST's code-point substr verdict.
struct MembershipStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view value) const noexcept {
    return std::hash<std::string_view>{}(value);
  }
};
using MembershipStringSet =
    std::unordered_set<std::string, MembershipStringHash, std::equal_to<>>;

// Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
//   (packed_ascii_prefix_set_matches_iff)
struct PrefixInPredicate {
  slot_t column{0};
  size_t prefix_len{0};
  std::vector<std::string> prefixes;
  // Flat open-addressed table for ASCII prefixes with 1 <= prefix_len <= 8
  // (kEmptySlot = ~0ULL cannot occur because all ASCII bytes have bit 7 == 0).
  std::vector<uint64_t> packed_table;
  size_t packed_mask{0};
  MembershipStringSet prefix_set;

  static constexpr uint64_t kEmptySlot = ~uint64_t{0};

  static uint64_t PackPrefix(std::string_view prefix) noexcept {
    uint64_t v = 0;
    std::memcpy(&v, prefix.data(), prefix.size());
    return v;
  }

  void Finalize() {
    if (prefixes.empty()) {
      return;
    }
    prefix_len = prefixes[0].size();
    if (prefixes.size() <= 8 || prefix_len == 0) {
      return;
    }
    if (prefix_len <= 8) {
      size_t cap = 16;
      while (cap < prefixes.size() * 2) {
        cap <<= 1U;
      }
      packed_table.assign(cap, kEmptySlot);
      packed_mask = cap - 1;
      for (const std::string& p : prefixes) {
        const uint64_t key = PackPrefix(p);
        size_t pos = static_cast<size_t>((key * 0x9e3779b97f4a7c15ULL) >> 32U) &
                     packed_mask;
        while (packed_table[pos] != kEmptySlot && packed_table[pos] != key) {
          pos = (pos + 1) & packed_mask;
        }
        packed_table[pos] = key;
      }
    } else {
      prefix_set.reserve(prefixes.size());
      for (const std::string& p : prefixes) {
        prefix_set.insert(p);
      }
    }
  }

  [[nodiscard]] bool Matches(std::string_view text) const noexcept {
    if (text.size() < prefix_len) {
      return false;
    }
    if (!packed_table.empty()) {
      const uint64_t key = PackPrefix(text.substr(0, prefix_len));
      if (key == kEmptySlot) {
        return false;
      }
      size_t pos = static_cast<size_t>((key * 0x9e3779b97f4a7c15ULL) >> 32U) &
                   packed_mask;
      while (true) {
        const uint64_t slot = packed_table[pos];
        if (slot == key) {
          return true;
        }
        if (slot == kEmptySlot) {
          return false;
        }
        pos = (pos + 1) & packed_mask;
      }
    }
    if (!prefix_set.empty()) {
      return prefix_set.contains(text.substr(0, prefix_len));
    }
    return std::ranges::any_of(
        prefixes, [text](const std::string& p) { return text.starts_with(p); });
  }
};

struct PrebuiltMembershipPredicate {
  slot_t column{0};
  bool negated{false};
  ValueType domain_type{ValueType::kNull};
  // Distinct-member set over the build domain's int payloads (INT64 values /
  // DATE day counts).  The peel-time domain pin (type tag plus unsigned tag)
  // makes the int-set verdict the SQL equality here, and the flat table
  // keeps multi-hundred-thousand-member builds allocation-free.
  // NULL members are recorded in contains_null and never stored.
  std::shared_ptr<const FlatIntSet> values;
  // Optional dynamic runtime filter group (used for secondary join-key filters
  // pushed into the scan alongside the primary ScanRuntimeFilter).
  std::shared_ptr<const RuntimeFilterGroup> runtime_filter;
  bool contains_null{false};
  // An equality-correlated EXISTS is two-valued: NULL probes do not match
  // (NOT EXISTS keeps them), and NULL build keys do not poison misses.
  bool existence{false};
  // Plain string members use byte equality; unusual probe collations fall
  // back to the canonical comparison against these owned member values.
  std::shared_ptr<const MembershipStringSet> string_values;
  // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
  // (distinct_witness_exists_to_minmax_sound)
  // Optional (min_w, max_w) map for `EXISTS (... WHERE inner.k = outer.k AND
  // inner.w <> outer.w [AND local_preds])`: a non-null witness differing from
  // non-null `outer.w` exists iff `min_w != outer.w || max_w != outer.w`.
  std::shared_ptr<const FlatIntKeyMap<std::pair<int64_t, int64_t>>>
      distinct_witness_minmax;
  slot_t witness_column{0};
  ValueType witness_type{ValueType::kNull};
  // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
  //   (packed_int32_pair_bijection_sound)
  // Optional second correlation column for 2-key CTE EXISTS membership
  // (`(uint64_t(uint32_t(int32_t(k0))) << 32) | uint32_t(int32_t(k1))`).
  std::optional<slot_t> packed_pair_col2;
  ValueType packed_pair_type2{ValueType::kNull};
};

// `col op (correlated scalar aggregate subquery)` with exactly one
// INT64/DATE correlation equality, compiled to one key->value map built at
// filter-compile time by executing the subquery rewritten as GROUP BY
// correlation column.  min/max/count/sum/avg over the same per-key rows
// produce the value the per-row correlated apply computes one probe at a
// time; a missing key or a NULL group value reproduces the empty-group
// scalar NULL (comparison UNKNOWN, row rejected).
struct PrebuiltScalarComparePredicate {
  // The comparison column (`ps_supplycost` above) and the correlation key
  // column (the outer side, `p_partkey`), both positional in the filter
  // schema.
  slot_t column{0};
  slot_t key_column{0};
  BinaryOperation op{BinaryOperation::kEquals};
  ValueType key_type{ValueType::kNull};
  std::shared_ptr<const std::unordered_map<int64_t, Value>> values;
};

// Compile-time execution environment enabling query-bearing predicate
// prebuilds (PrebuiltMembershipPredicate, PrebuiltScalarComparePredicate).
// Null for callers without a TransactionContext: those keep every query on
// the residual path.
struct FilterCompileEnv {
  TransactionContext* context{nullptr};
  const Scope* outer{nullptr};
  const CteMap* ctes{nullptr};
  size_t input_rows{0};
  // FinishQuery historically compiled without a context. Enable only the
  // selective EXISTS peel there, preserving its other execution strategies.
  bool prebuild_only_exists{false};
  // Optional in-memory outer relation being filtered (enables Lean-proven
  // outer-domain semi-restriction in TryCompilePrebuiltExists).
  const Relation* input_relation{nullptr};
};

struct CompiledScanFilter {
  std::vector<SimpleComparePredicate> simple;
  std::vector<PrefixInPredicate> prefix_in;
  std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
  std::vector<PrebuiltScalarComparePredicate> prebuilt_scalar_compare;
  std::vector<Expression> residual;
  // Constant-residual boundary: CompileScanFilter resolves conjuncts that are
  // already fixed at compile time (no column lookup is even possible against
  // an empty schema, no volatile call, no parameter slot, no subquery).
  // TRUE discharges such a conjunct; FALSE / NULL discharges the whole
  // conjunction (WHERE tolerates sibling errors for conjuncts that actually
  // evaluate, so the compile-time decision just takes their place).  When
  // this flag is set, no other component of the filter is meaningful and
  // every row rejects.
  bool compile_decided_reject{false};
  // Disjunctive branches: OR(AND(pred1, pred2, ...), AND(pred3, pred4, ...),
  // ...) Each inner vector is one AND branch.  MatchScanFilter returns true if
  // ALL predicates in ANY branch pass.  Falls back to residual evaluation
  // only when the branch contains non-simple (residual) predicates.
  struct DisjunctiveBranch {
    std::vector<SimpleComparePredicate> simple;
    std::vector<PrefixInPredicate> prefix_in;
    std::vector<PrebuiltMembershipPredicate> prebuilt_membership;
    std::vector<Expression> residual;
  };
  std::vector<DisjunctiveBranch> disjunctive_branches;
  // Pre-computed unsigned column info to avoid per-row schema iteration.
  bool needs_unsigned_tagging{false};
  std::vector<slot_t> unsigned_columns;
  // Bytecode-compiled residual expression for fast row-by-row evaluation.
  // When non-null, MatchScanFilter uses this instead of recursive Evaluate().
  std::optional<BytecodeProgram> residual_bytecode;
  // Optional pruning hint for this columnar input only. Ignoring it is safe.
  std::optional<slot_t> witnessed_null_prefix;
};

bool FastLikeMatch(std::string_view value, std::string_view pattern);

// Returns true/false for a clean match/reject. When the exact evaluator
// raises (an off-schema runtime value surprises a compile-time-predicated
// comparison), the verdict is false and `error` — when supplied — receives
// the failure so MatchScanFilter can apply the tolerant-WHERE rule: a sibling
// conjunct that cleanly rejects still suppresses the error, otherwise the
// query fails instead of silently returning an empty result.
bool MatchSimpleCompare(const Row& row, const SimpleComparePredicate& pred,
                        Status* error = nullptr);

bool MatchPrefixIn(const Row& row, const PrefixInPredicate& pred);

std::optional<PrefixInPredicate> TryCompilePrefixIn(const Expression& predicate,
                                                    const Schema& schema);

std::optional<Value> TryDecideConstantConjunct(const Expression& predicate);

// Exact SQL three-valued membership verdict for a prebuilt IN/NOT IN set.
// Empty member set is decisive (`x IN ()` is FALSE, `x NOT IN ()` is TRUE,
// even for a NULL x); a NULL probe or a NULL-containing set makes a miss
// UNKNOWN (row rejected); a clean miss answers FALSE for IN, TRUE for
// NOT IN.
bool MatchPrebuiltMembership(const Row& row,
                             const PrebuiltMembershipPredicate& pred);

// Exact comparison verdict against the prebuilt scalar map.  A NULL probe,
// a missing key, or a NULL group value means the original comparison is
// UNKNOWN and the row is rejected.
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

// Evaluates a conjunctive filter predicate under the engine's commutative
// WHERE semantics: each conjunct is evaluated independently and a conjunct
// that cleanly rejects the row (FALSE or NULL) suppresses errors raised by
// sibling conjuncts; the first error surfaces only when no conjunct rejects
// the row. This is the same combination rule MatchScanFilter applies to its
// residual predicates. The optimizer canonicalizes conjunct order
// (plan/cascades.cpp CanonicalizeConjuncts) and pushes conjuncts to
// different evaluation sites, so every executor that applies a
// WHERE-derived conjunctive predicate must use this -- strict
// left-to-right evaluation of a reordered conjunction would let the plan
// shape decide whether an error surfaces.
//
// `eval` evaluates one conjunct against a row; callers without a
// TransactionContext pass `[&](const Expression& e) { return
// e->TryEvaluate(row, schema); }`. Join executors must only use this for
// INNER joins: outer/semi/anti predicates decide match-ness and keep
// strict error propagation (PredicateErrorPropagatesForAntiJoin).
StatusOr<bool> EvaluateConjunctsTolerant(
    const std::vector<Expression>& conjuncts,
    const std::function<StatusOr<Value>(const Expression&)>& eval);

struct NullPeekCompare {
  slot_t column;
  bool expect_null;
};

// Returns the residual NULL tests decidable from the full-table bitmap.
// Callers may skip residual evaluation only when every residual is covered.
std::vector<NullPeekCompare> BuildNullPeeks(
    const CompiledScanFilter& filter, const Schema& projected_schema,
    const std::vector<slot_t>* projection, const Schema& full_schema);

std::vector<IntegerPeekCompare> BuildIntegerPeeks(
    const CompiledScanFilter& filter, const std::vector<slot_t>* projection,
    const Schema& full_schema);

// `runtime_filter` is the dynamic join filter (common/runtime_filter.hpp) the
// build side published for `key_column`; the scan rejects non-members before
// row decode, both in the serial iterator and inside parallel workers (the
// group is immutable once built, so sharing it across workers is safe).
bool TryParallelTableScan(
    TransactionContext& context, Table& table,
    const std::vector<slot_t>* projection,
    const RuntimeFilterGroup* runtime_filter, ValueType runtime_filter_type,
    std::optional<slot_t> full_key_column, bool filter_during_scan,
    const CompiledScanFilter* scan_filter, const Schema& result_schema,
    const Scope* outer, const CteMap& ctes, Relation* result,
    Status* error = nullptr, const ScanTupleFilter* tuple_filter = nullptr,
    bool columnar_output = false,
    const PushedScanProjection* pushed_projection = nullptr,
    bool* pushed_projection_applied = nullptr);

// Bytecode programs covering every non-simple component of a
// CompiledScanFilter, so a scan worker can decide a row without touching the
// TransactionContext.  `complete` is false when any needed program failed to
// compile (or bytecode is disabled); callers then fall back to the
// main-thread MatchScanFilter pass.
struct WorkerScanFilterPrograms {
  bool complete{false};
  std::optional<BytecodeProgram> residual;
  std::vector<std::optional<BytecodeProgram>> branch_residuals;
};

WorkerScanFilterPrograms CompileWorkerFilter(const CompiledScanFilter& filter,
                                             const Schema& schema);

// Worker-safe row decision: 0 = reject, 1 = accept, 2 = defer (a program
// raised, so the row needs the contextual MatchScanFilter re-check).
// Semantically mirrors MatchScanFilter for every decided row.
int MatchScanFilterWorker(const Row& row, const Schema& schema,
                          const CompiledScanFilter& filter,
                          const WorkerScanFilterPrograms& programs);

// Filters `source` into `result` with worker threads applying the full
// filter (simple compares plus the compiled worker programs; rows whose
// programs raise are re-checked on the main thread).  Rows are partitioned
// into contiguous index ranges and emitted in source order, with deferred
// rows reinserted at their original position among accepted rows. If
// movable_source is supplied, it must be &source and grants exclusive ownership
// of its row buffers: accepted/deferred rows are moved, while cached/shared
// relations use the default copying path. Returns false (touching nothing) when
// the source is small, spilled, or the filter has no worker programs.
bool TryParallelFilterRows(TransactionContext& context, const Relation& source,
                           const CompiledScanFilter& filter,
                           const Schema& match_schema, const Scope* outer,
                           const CteMap& ctes,
                           const ScanRuntimeFilter* runtime_filter,
                           Relation* result, Status* error,
                           Relation* movable_source = nullptr);

// Arena-cache variant of TryParallelFilterRows: filters the typed
// BaseRelationArena mirror of a cached base relation.  Same ordering
// contract -- contiguous per-worker ranges merged in source order, with
// deferred rows reinserted at their original position.  Returns true when
// handled directly (including decided-reject filters and small arenas that
// scan single-threaded), or false (touching nothing) when unsupported
// (e.g. unsigned cached columns).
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

// Materializes one UNNEST'd array value into a single-column relation named
// after the source alias (struct elements expand into per-field columns,
// WITH OFFSET appends the offset column).  Pure: no context, no scope.
Relation UnnestValueToRelation(const SelectSource& source,
                               const Value& array_val);

bool ContainsQuery(const Expression& expression);

// Returns `predicates` with every row-independent subquery replaced by the
// constant value one probe returns (uncorrelated, volatile-free scalar and
// EXISTS queries; see FoldRowIndependentSubqueriesIn).  Nodes that raise keep
// their original form, so per-row error behavior is unchanged.  Callers pass
// the result to CompileScanFilter: folded compares become typed SimpleCompare
// predicates, and query-free predicates no longer force the contextual serial
// filter or a cached-relation snapshot.
std::vector<Expression> FoldRowIndependentSubqueries(
    TransactionContext& context, const std::vector<Expression>& predicates,
    const Scope* outer, const CteMap& ctes);

Status FilterRelation(TransactionContext& context, Relation* relation,
                      const std::vector<Expression>& predicates,
                      const Scope* outer, const CteMap& ctes);

std::vector<Expression> SplitDisjuncts(const Expression& expression);

Expression CombineDisjuncts(const std::vector<Expression>& expressions);

// Raw comparison dispatch used by the column-vs-column fast path, constant
// comparisons and columnar VARCHAR/DOUBLE checks. Higher-level matchers verify
// the type pair before reaching this function; do not call it with arbitrary
// mixed types assuming it is total.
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
