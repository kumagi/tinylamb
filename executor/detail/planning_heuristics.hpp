/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PLANNING_HEURISTICS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PLANNING_HEURISTICS_HPP

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/hash.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/expression.hpp"
#include "query/statement.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class TransactionContext;
}

namespace tinylamb::relational_detail {

struct PredicateInfo {
  Expression expression;
  std::unordered_set<size_t> sources;
  bool resolved{true};
  bool contains_query{false};
};

struct EqualityKey {
  size_t left{};
  size_t right{};
  bool null_safe{false};
  // Bias for `left.col = right.col +/- constant` join keys (week-over-week
  // and year-over-year self joins): the LEFT value enters the key as
  // (value + left_offset) and the RIGHT value as (value + right_offset), so
  // both sides hash equal exactly when the SQL equality holds.  Zero for
  // plain column=column keys.  Offset keys stay in the residual list too, so
  // matched pairs are re-verified with the original predicate -- the bias
  // only ever narrows the probe, never widens the result.
  int64_t left_offset{0};
  int64_t right_offset{0};
};

std::vector<PredicateInfo> AnalyzePredicates(
    const Expression& where, const std::vector<Relation>& relations);

// True when a NULL in any touched column forces the predicate away from TRUE
// (strict comparisons, IS NOT NULL, AND of strict terms, IN over constants).
// Used to license outer-join-to-inner reduction and pre-join filter pushdown.
bool IsNullRejectingPredicate(const Expression& expression);

std::string EqualityPairKey(const ColumnName& lhs, const ColumnName& rhs);

// Strict column equalities implied by every deterministic OR branch.
// Callers must keep the original expression as a residual predicate.
std::vector<std::pair<ColumnName, ColumnName>> NecessaryDisjunctEqualities(
    const Expression& predicate);

std::vector<PredicateInfo> SynthesizeDisjunctEqualityPredicates(
    const std::vector<PredicateInfo>& analyzed,
    const std::vector<Relation>& relations);

bool SameSingleIntegerJoinKey(const Schema& left_schema,
                              const std::vector<slot_t>& left_columns,
                              const Schema& right_schema,
                              const std::vector<slot_t>& right_columns);

// Refills `out` with left+right, reusing its capacity.  Nested-loop joins
// evaluate residuals on every candidate pair; only matching pairs need an
// owned Row, so the scratch avoids one heap allocation per rejected pair.
inline void ConcatRowsInto(Row* out, const Row& left, const Row& right) {
  auto& values = out->values_;
  values.clear();
  values.reserve(left.values_.size() + right.values_.size());
  values.insert(values.end(), left.values_.begin(), left.values_.end());
  values.insert(values.end(), right.values_.begin(), right.values_.end());
}

inline Row ConcatRows(const Row& left, const Row& right) {
  std::vector<Value> values;
  values.reserve(left.values_.size() + right.values_.size());
  values.insert(values.end(), left.values_.begin(), left.values_.end());
  values.insert(values.end(), right.values_.begin(), right.values_.end());
  return Row(std::move(values));
}

// Downgrades outer joins proven redundant by a null-rejecting WHERE conjunct
// to inner joins. `reduced_all` reports whether every outer join collapsed.
std::vector<SelectSource> ReduceOuterJoinsToInner(
    const SelectStatement& statement, const std::vector<Relation>& schemas,
    bool* reduced_all);

Expression NecessaryLocalDisjunction(const Expression& expression,
                                     size_t source,
                                     const std::vector<Relation>& relations);

bool IsColumnEqualityPredicate(const Expression& predicate);

bool MapsToEqualityKey(const Schema& left, const Schema& right,
                       const Expression& predicate);

// Lean proof:
// lean/TinylambOpt/ResearchProofs/BinaryCollationStringEquiJoinElision.lean
// (sound) `allow_binary_varchar` may be true only after runtime validation
// proved no key carries a non-binary collation or mixed signedness/type.
std::vector<Expression> ResidualJoinPredicates(
    const Schema& left, const Schema& right,
    const std::vector<Expression>& predicates,
    bool allow_binary_varchar = false);

std::vector<EqualityKey> EqualityKeys(
    const Schema& left, const Schema& right,
    const std::vector<Expression>& predicates);

Status DisableRawCollatedKeys(const Relation& left, const Relation& right,
                              std::vector<EqualityKey>* keys);

bool HasNullKey(const Row& row, const std::vector<slot_t>& columns);

bool SingleIntegerJoinKey(const Schema& schema,
                          const std::vector<slot_t>& columns);

int64_t IntegerJoinKey(const Row& row, slot_t column);

inline int64_t AddJoinKeyBias(int64_t key, int64_t bias) {
  return static_cast<int64_t>(static_cast<uint64_t>(key) +
                              static_cast<uint64_t>(bias));
}

struct CompositeIntKey {
  static constexpr size_t kMaxParts = 4;
  std::array<int64_t, kMaxParts> parts{};
  uint8_t count{0};
  bool operator==(const CompositeIntKey& rhs) const = default;
};

struct CompositeIntKeyHash {
  size_t operator()(const CompositeIntKey& key) const {
    size_t hash = key.count;
    for (uint8_t i = 0; i < key.count; ++i) {
      hash = static_cast<size_t>(HashCombine64(
          static_cast<uint64_t>(hash), std::hash<int64_t>{}(key.parts[i])));
    }
    return hash;
  }
};

bool CompositeIntJoinKey(const Schema& left_schema,
                         const std::vector<slot_t>& left_columns,
                         const Schema& right_schema,
                         const std::vector<slot_t>& right_columns);

CompositeIntKey EncodeCompositeIntKey(
    const Row& row, const std::vector<slot_t>& columns,
    const std::vector<int64_t>* offsets = nullptr);

bool HasMixedKeySignednessOrType(const Relation& left, const Relation& right,
                                 const std::vector<EqualityKey>& keys);

std::string EncodeJoinKey(const Row& row, const std::vector<slot_t>& columns,
                          const std::vector<int64_t>* offsets = nullptr);

bool ColumnWithConstantBias(const Expression& expression, ColumnName* column,
                            int64_t* bias);

struct PackedJoinRanges {
  std::array<int64_t, CompositeIntKey::kMaxParts> minima{};
  std::array<uint64_t, CompositeIntKey::kMaxParts> spans{};
  std::array<unsigned, CompositeIntKey::kMaxParts> shifts{};

  [[nodiscard]] int64_t Encode(const Row& row,
                               const std::vector<slot_t>& columns,
                               const std::vector<int64_t>& offsets) const;
};

std::optional<PackedJoinRanges> BuildPackedJoinRanges(
    const Relation& build, const std::vector<slot_t>& columns,
    const std::vector<int64_t>& offsets);

void AppendBigEndian(std::string* output, uint64_t value, size_t width);

void AppendMemcomparableInteger(int64_t input, uint8_t prefix, bool flip_sign,
                                std::string* output);

struct BorrowedJoinKey {
  const Row* row{nullptr};
  const std::vector<slot_t>* columns{nullptr};
  const std::vector<int64_t>* biases{nullptr};

  bool operator==(const BorrowedJoinKey& other) const;
};

inline uint64_t MixEstimateHash64(uint64_t x) noexcept { return SplitMix64(x); }

struct BorrowedJoinKeyHash {
  size_t operator()(const BorrowedJoinKey& key) const;
};

bool CanBorrowJoinKeys(const Relation& a, const Relation& b,
                       const std::vector<slot_t>& a_columns,
                       const std::vector<slot_t>& b_columns,
                       const std::vector<int64_t>& a_biases,
                       const std::vector<int64_t>& b_biases);

void AppendMemcomparableVarChar(std::string_view input, std::string* output);
void AppendMemcomparableDouble(double d, std::string* output);
void AppendMemcomparableValue(const Value& value, std::string* output);

std::string EncodeJoinKeyInternal(const Row& row,
                                  const std::vector<slot_t>& columns,
                                  bool null_safe, bool fold_zero,
                                  const std::vector<int64_t>* offsets);

std::string EncodeNullSafeJoinKey(const Row& row,
                                  const std::vector<slot_t>& columns);

void EncodeNullSafeJoinKeyInto(const Row& row,
                               const std::vector<slot_t>& columns,
                               std::string* out);

bool EligibleHashedEstimateSchema(const Schema& left_schema,
                                  const std::vector<slot_t>& left_columns,
                                  const Schema& right_schema,
                                  const std::vector<slot_t>& right_columns);

std::optional<int64_t> HashEstimateKeyTuple(
    const Row& row, const std::vector<slot_t>& columns) noexcept;

size_t EstimateJoinRows(const Relation& left, const Relation& right,
                        const std::vector<Expression>& predicates);

inline size_t SaturatingAdd(size_t a, size_t b) noexcept {
  const size_t max_v = std::numeric_limits<size_t>::max();
  return a > max_v - b ? max_v : a + b;
}

inline size_t SaturatingMul(size_t a, size_t b) noexcept {
  if (a == 0 || b == 0) {
    return 0;
  }
  const size_t max_v = std::numeric_limits<size_t>::max();
  return a > max_v / b ? max_v : a * b;
}

struct JoinKeyFrequencyMaps {
  bool single_int{false};
  bool composite_int{false};
  bool hashed_key{false};
  bool hashed_fallback{false};
  bool sampling_failed{false};
  bool correlated_hash{false};
  std::vector<slot_t> right_columns;
  size_t build_stride{1};
  uint64_t hash_threshold{std::numeric_limits<uint64_t>::max()};
  double hash_sample_rate{1.0};
  size_t total_rows{0};
  size_t sampled_rows{0};
  size_t sampled_non_null_rows{0};
  size_t distinct_keys_est{0};
  FlatIntKeyMap<size_t> single_int_frequencies;
  std::unordered_map<std::string, size_t> frequencies;
  std::unordered_map<CompositeIntKey, size_t, CompositeIntKeyHash>
      int_frequencies;
};

// The cache is keyed by candidate *address* and holds frequency maps derived
// from that relation's rows. INVARIANT: a cached candidate Relation must not be
// mutated or move-assigned new contents while its cache survives. The greedy
// join planner invalidates entries whenever it reuses a Relation slot for a
// newly built join result (see build_input.cpp); any new caller that reassigns
// a cached Relation must do the same.
size_t EstimateJoinRowsCached(
    const Relation& left, const Relation& candidate,
    const std::vector<Expression>& predicates,
    std::unordered_map<const Relation*, std::vector<JoinKeyFrequencyMaps>>*
        cache);

// D8 (docs/design.md): the hybrid operator supports null-safe equality
// (NULL matches NULL), LEFT/RIGHT/FULL outer, and reprocesses every spilled
// partition, so spilled rows are never dropped against the resident portion.
StatusOr<Relation> HybridHashJoin(
    Relation left, Relation right, const std::vector<slot_t>& left_columns,
    const std::vector<slot_t>& right_columns,
    const std::function<bool(const Row&)>& matches, bool left_join,
    size_t* join_comparisons, bool null_safe = false, bool right_join = false);

inline constexpr size_t kFlipMinBuildRows = 8192;
inline constexpr size_t kFlipRatio = 1;

bool ShouldHybridJoin(const Relation& left, const Relation& right);

StatusOr<Relation> Join(TransactionContext& context, Relation left,
                        Relation right, const SelectSource& source,
                        const Scope* outer, const CteMap& ctes);

StatusOr<Relation> InnerJoin(TransactionContext& context, Relation left,
                             Relation right,
                             const std::vector<Expression>& predicates,
                             const Scope* outer, const CteMap& ctes);

bool IsSubset(const std::unordered_set<size_t>& values,
              const std::unordered_set<size_t>& superset);

struct PushedScanProjection;

StatusOr<Relation> BuildInput(
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, const CteMap& ctes, bool* where_fully_applied,
    bool ignore_projection_star = false, bool columnar_output = false,
    const PushedScanProjection* pushed_projection = nullptr,
    bool* pushed_projection_applied = nullptr);

size_t SpillPartitionOf(const std::string& key, size_t partitions);

size_t SpillPartitionOf(int64_t key, size_t partitions);

size_t SpillPartitionOfSalted(const std::string& key, size_t partitions,
                              uint64_t salt);

size_t SpillPartitionOfSalted(int64_t key, size_t partitions, uint64_t salt);

StatusOr<bool> RequiresCollatedJoinComparison(const Relation& left,
                                              const Relation& right,
                                              const EqualityKey& key);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_PLANNING_HEURISTICS_HPP
