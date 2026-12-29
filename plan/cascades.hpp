/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_CASCADES_HPP
#define TINYLAMB_PLAN_CASCADES_HPP

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/exc_shim.hpp"
#include "common/flat_hash_map.hpp"
#include "common/memory_budget.hpp"
#include "common/string_util.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/detail/cost_model.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "plan/distribution.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/ir/cte_registry.hpp"
#include "plan/join_order/cdc.hpp"
#include "plan/join_order/dphyp.hpp"
#include "plan/plan.hpp"
#include "plan/search/order_fsm.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class TransactionContext;
class Table;
class TableStatistics;
struct QueryData;
namespace cascades {
struct RuleContext;
}  // namespace cascades
}  // namespace tinylamb

namespace tinylamb {
struct JoinCeCache;
struct StatsFilterCache;
namespace cascades {

using GroupId = size_t;
constexpr GroupId kInvalidGroup = static_cast<GroupId>(-1);

enum class LogicalOperator : uint8_t {
  kScan,
  kJoin,
  kOuterJoin,
  kCrossJoin,
  kSemiJoin,
  kAntiJoin,
  kSelection,
  kProjection,
  kAggregation,
  kSort,
  kTopN,
  kDistinct,
  kUnion,
  kUnionAll,
  kIntersect,
  kIntersectAll,
  kExcept,
  kExceptAll,
  kLimit,
  kEmpty,
  kValues,
  kDummyScan,
  kWindow,
  kUnnest,
  kRecursiveCte,
  kApply,
  kSample,
  kDerivedPlan,
  kCteAnchor,
  kCteProducer,
  kCteConsumer,
  kVectorSearch,
};

inline constexpr size_t kLogicalOperatorCount =
    static_cast<size_t>(LogicalOperator::kVectorSearch) + 1U;

struct VectorSearchLogicalSpec {
  std::string table{};
  std::string index_name{};
  std::string vector_column{};
  size_t vector_col_idx{0};
  Value query_vector{};
  size_t top_k{0};
  size_t ef_search{0};
  Expression pushed_where{};
};

struct LogicalExpression {
  LogicalOperator operation{LogicalOperator::kScan};
  std::vector<GroupId> children{};
  std::string table{};
  std::optional<Expression> predicate{std::nullopt};
  std::vector<NamedExpression> target_list{};
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::vector<Row> values{};
  std::shared_ptr<const std::vector<Row>> shared_values{};
  std::optional<size_t> limit_count{std::nullopt};
  size_t limit_offset{0};
  size_t prior_limit_offset{0};
  bool with_ties{false};
  // kOuterJoin: 0 = LEFT, 1 = RIGHT, 2 = FULL. kApply: JoinKind.
  uint8_t join_type{0};
  std::shared_ptr<const SelectStatement> relational_statement{};
  Plan derived_plan{};
  std::shared_ptr<const VectorSearchLogicalSpec> vector_search{};
  Schema output_schema{};
  std::vector<Expression> partition_by{};
  std::vector<Expression> grouping_sets{};
  std::optional<size_t> ranking_limit{std::nullopt};
  std::optional<size_t> ranking_limit_slot{std::nullopt};
  std::string unnest_alias{};
  std::string offset_alias{};
  std::string cte_name{};
  plan_ir::CteId cte_id{plan_ir::kInvalidCteId};
  TableSampleMethod sample_method{TableSampleMethod::kBernoulli};
  TableSampleUnit sample_unit{TableSampleUnit::kPercent};
  Expression sample_size{};
  std::optional<Expression> sample_seed{};
  bool sample_with_weight{false};
  std::string sample_weight_alias{};
  size_t depth_limit{0};
  std::optional<RecursiveDepthSpec> depth_spec{};
  std::vector<ColumnName> correlated_columns{};
  // Optional demand guard on kApply (e.g. `p` in `CASE WHEN p THEN (SELECT
  // ...)` or `p IS NOT TRUE` in `p OR (SELECT ...)`) so unnesting filters D
  // before evaluating the inner subtree.
  std::optional<Expression> demand_guard{std::nullopt};
  // Explicit output column name and 3VL null-awareness for kMark applies/joins.
  ColumnName mark_column{};
  bool mark_null_aware{false};
  // Pellenkoft RS-B2 applied-rule bitmask (128 bits, excluded from
  // Fingerprint() because it tracks exploration state only).
  std::array<uint64_t, 2> applied_rules_mask{};

  [[nodiscard]] const std::vector<Row>& ValuesRows() const {
    return shared_values ? *shared_values : values;
  }

  [[nodiscard]] std::string Fingerprint() const;
  [[nodiscard]] uint64_t StructuralHash() const;
  [[nodiscard]] bool StructurallyEquals(const LogicalExpression& other) const;
};

class LogicalExpressionList {
 public:
  using const_iterator = std::vector<LogicalExpression>::const_iterator;

  [[nodiscard]] const_iterator begin() const { return expressions_.begin(); }
  [[nodiscard]] const_iterator end() const { return expressions_.end(); }
  [[nodiscard]] size_t size() const { return expressions_.size(); }
  [[nodiscard]] bool empty() const { return expressions_.empty(); }
  [[nodiscard]] const LogicalExpression& operator[](size_t index) const {
    return expressions_[index];
  }
  [[nodiscard]] const LogicalExpression& at(size_t index) const {
    return expressions_.at(index);
  }
  [[nodiscard]] const LogicalExpression& front() const {
    return expressions_.front();
  }
  [[nodiscard]] const LogicalExpression& back() const {
    return expressions_.back();
  }
  operator const std::vector<LogicalExpression>&() const {
    return expressions_;
  }

 private:
  friend class Memo;

  void PushBack(LogicalExpression&& expression) {
    expressions_.push_back(std::move(expression));
  }

  std::vector<LogicalExpression> expressions_{};
};

struct TypedEquivalenceClass {
  std::vector<plan_ir::ColumnId> column_ids{};
  std::vector<std::string> columns{};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  uint8_t collation{0};
  uint8_t numeric_scale{Column::kUnspecifiedNumericScale};

  bool operator==(const TypedEquivalenceClass&) const = default;
};

struct FunctionalDependency {
  std::unordered_set<std::string> determinant{};
  std::unordered_set<std::string> dependent{};
  std::vector<plan_ir::ColumnId> determinant_ids{};
  std::vector<plan_ir::ColumnId> dependent_ids{};

  bool operator==(const FunctionalDependency&) const = default;
};

struct LogicalProperties {
  std::vector<std::unordered_set<std::string>> candidate_keys{};
  // UNIQUE keys that may contain multiple SQL NULLs: not valid for DISTINCT
  // elision, but guarantee <= 1 match per outer row under null-rejecting
  // equality joins (e.g. a.k = b.k, NOT IS NOT DISTINCT FROM).
  std::vector<std::unordered_set<std::string>> nullable_candidate_keys{};
  std::unordered_set<std::string> not_null_columns{};
  plan_ir::IdBitSet not_null_column_ids{};
  std::vector<std::unordered_set<std::string>> equivalence_classes{};
  std::vector<TypedEquivalenceClass> typed_equivalence_classes{};
  std::vector<FunctionalDependency> functional_dependencies{};
  std::unordered_set<std::string> constant_columns{};
  plan_ir::IdBitSet constant_column_ids{};
  // Canonical typed/collated/bit-exact constant key per constant column
  // (avoids NaN != NaN / -0.0 == +0.0 instability in operator==).
  std::unordered_map<std::string, std::string> constant_value_keys{};
  plan_ir::IdBitSet free_variables{};
  bool max_1_row{false};
  bool min_1_row{false};
  bool is_empty{false};
  bool single_relation{false};  // Bare names match only when single_relation.

  [[nodiscard]] bool IsUniqueOn(
      const std::unordered_set<std::string>& columns) const;
  [[nodiscard]] bool IsUniqueOn(const std::unordered_set<std::string>& columns,
                                bool null_rejecting) const;
  [[nodiscard]] bool IsNotNull(const std::string& column) const;
  [[nodiscard]] bool IsConstant(const std::string& column) const;
  [[nodiscard]] bool AreEqual(const std::string& col_a,
                              const std::string& col_b) const;
  [[nodiscard]] bool Determines(
      const std::unordered_set<std::string>& determinant,
      const std::unordered_set<std::string>& dependent) const;
  bool operator==(const LogicalProperties& o) const {
    return candidate_keys == o.candidate_keys &&
           nullable_candidate_keys == o.nullable_candidate_keys &&
           not_null_columns == o.not_null_columns &&
           not_null_column_ids == o.not_null_column_ids &&
           equivalence_classes == o.equivalence_classes &&
           typed_equivalence_classes == o.typed_equivalence_classes &&
           functional_dependencies == o.functional_dependencies &&
           constant_columns == o.constant_columns &&
           constant_column_ids == o.constant_column_ids &&
           constant_value_keys == o.constant_value_keys &&
           free_variables == o.free_variables && max_1_row == o.max_1_row &&
           min_1_row == o.min_1_row && is_empty == o.is_empty &&
           single_relation == o.single_relation;
  }
};

struct Group {
  GroupId id{kInvalidGroup};
  std::vector<std::string> relations{};
  LogicalExpressionList expressions{};
  Expression filter{};
  uint64_t filter_version{0};
  uint64_t merge_epoch{0};
  // Full arbitrary-width relation bitset (canonical, supports N > 63).
  plan_ir::RelBitSet rel_bits{};
  std::string tag{};
  bool sample_barrier{false};
  bool branch_local{false};
  // True on a tagged derived group (e.g. join-project-join:) whose cardinality
  // equals the untagged base group for `relations`.
  bool preserves_base_cardinality{false};
  LogicalProperties logical_properties{};
  std::optional<size_t> logical_properties_expression_count{};
  bool logical_properties_stale{true};
  std::vector<GroupId> logical_property_dependents{};

  [[nodiscard]] bool HasBaseCardinality() const noexcept {
    return !sample_barrier && !branch_local &&
           (tag.empty() || preserves_base_cardinality);
  }
};

struct ConjunctInfo {
  Expression conjunct;
  std::vector<std::string> relations;
};

class Memo {
 public:
  static constexpr size_t kDefaultExpressionCap = 4096;

  explicit Memo(size_t expression_cap = kDefaultExpressionCap)
      : expression_cap_(expression_cap) {}

  [[nodiscard]] StatusOr<GroupId> TryBuild(
      const std::vector<std::string>& relations);
  [[nodiscard]] StatusOr<GroupId> TryBuild(
      const std::vector<std::string>& relations,
      const std::vector<ConjunctInfo>& conjuncts);
  [[nodiscard]] GroupId Build(const std::vector<std::string>& relations) {
    return ExcShimUnwrap(TryBuild(relations), "Memo::Build");
  }
  [[nodiscard]] GroupId Build(const std::vector<std::string>& relations,
                              const std::vector<ConjunctInfo>& conjuncts) {
    return ExcShimUnwrap(TryBuild(relations, conjuncts), "Memo::Build");
  }
  [[nodiscard]] StatusOr<GroupId> TryEnsureGroup(
      std::vector<std::string> relations);
  GroupId EnsureGroup(std::vector<std::string> relations);
  // Returns the untagged base group for `relations`, or kInvalidGroup if
  // absent.
  [[nodiscard]] GroupId FindGroup(
      const std::vector<std::string>& relations) const;
  // Union-Find representative lookup (follows MergeGroups redirects).
  [[nodiscard]] GroupId FindGroup(GroupId group) const noexcept;
  // Merges `drop` into `keep` using Union-Find with path compression, removing
  // self-loops, running cascading congruence closure over parent use-lists,
  // meeting LogicalProperties, and marking affected groups invalidated for
  // SearchEngine::best_ / group_card_ cleanup. Returns the surviving root.
  GroupId MergeGroups(GroupId keep, GroupId drop);
  [[nodiscard]] bool IsMergedAway(GroupId group) const noexcept;
  bool RegisterBaseRelation(const std::string& name);
  bool RegisterAuxRelation(const std::string& name);
  // Registers an auxiliary relation alias (e.g. a D-Join cloned scan
  // `$djoin_*`) backed by `source_rel`, cloning schema/unique-key/row metadata
  // so `TryAddExpression`, LogicalProperties, and ScanAlternatives recognize
  // it.
  bool RegisterAuxTableAlias(const std::string& alias,
                             const std::string& source_rel);
  // Registers an auxiliary relation backed by an explicit schema (e.g. a
  // `$mv$<name>` materialized view scan), populating `table_schemas_`,
  // `ColumnRegistry`, and optional `table_unique_keys_` without rebuilding
  // unrelated groups' logical properties.
  bool RegisterAuxTableSchema(
      const std::string& alias, const Schema& schema,
      const std::vector<std::vector<std::string>>& unique_keys = {});
  // Ensures the untagged base join group for `left U right` directly from two
  // already-existing disjoint base groups without recursively invoking
  // `ChooseSplit` (keeps emitting large DPhyp/LinDP trees O(N) in group count).
  GroupId EnsureJoinGroup(GroupId left, GroupId right);
  GroupId EnsureDerivedGroup(const std::vector<std::string>& relations,
                             std::string_view tag);
  [[nodiscard]] StatusOr<bool> TryAddExpression(GroupId group,
                                                LogicalExpression expression);
  bool AddExpression(GroupId group, LogicalExpression expression);

  [[nodiscard]] const Group& Get(GroupId group) const;
  [[nodiscard]] Group& Get(GroupId group);
  [[nodiscard]] size_t GroupCount() const { return groups_.size(); }
  [[nodiscard]] const std::vector<GroupId>& ParentUsers(
      GroupId group) const noexcept {
    static const std::vector<GroupId> kEmpty;
    group = FindGroup(group);
    return group < use_list_.size() ? use_list_[group] : kEmpty;
  }
  [[nodiscard]] size_t RelationCount() const { return relation_index_.size(); }
  [[nodiscard]] size_t ExpressionCount(GroupId group) const;

  [[nodiscard]] LogicalExpression NewJoin(
      GroupId left, GroupId right,
      const Expression& inherited_condition = {}) const;
  [[nodiscard]] static LogicalExpression NewOuterJoin(GroupId left,
                                                      GroupId right,
                                                      Expression on_condition,
                                                      uint8_t join_type);
  bool MergeScanFilter(GroupId group, const Expression& predicate);

  [[nodiscard]] const plan_ir::ColumnRegistry& Columns() const noexcept {
    return column_registry_;
  }
  [[nodiscard]] plan_ir::ColumnRegistry& MutableColumns() noexcept {
    return column_registry_;
  }
  [[nodiscard]] std::optional<plan_ir::TableOccId> TableOccFor(
      std::string_view rel) const;
  [[nodiscard]] std::optional<plan_ir::ColumnId> ResolveColumnId(
      const ColumnName& col,
      const std::vector<std::string>* scope_rels = nullptr) const;

  [[nodiscard]] bool CutConnected(const plan_ir::RelBitSet& left_bits,
                                  const plan_ir::RelBitSet& within_bits) const;
  [[nodiscard]] bool InducedSubgraphConnected(
      const plan_ir::RelBitSet& within_bits) const;
  [[nodiscard]] plan_ir::RelBitSet NeighborBits(
      const plan_ir::RelBitSet& subset, const plan_ir::RelBitSet& within) const;
  bool ClaimJoinEnumeration(GroupId group);
  [[nodiscard]] bool JoinEnumerationClaimed(GroupId group) const {
    group = FindGroup(group);
    return group < join_enumerated_.size() && join_enumerated_[group] != 0;
  }
  [[nodiscard]] bool HasBinarySpanningGraph() const;
  [[nodiscard]] bool HasColumnEqualityConjunct() const;

  void MarkProvenOneToOne(const std::string& outer, const std::string& inner,
                          bool from_snapshot = false) {
    proven_one_to_one_.insert(outer + '\0' + inner);
    if (from_snapshot) {
      has_snapshot_proof_ = true;
    }
  }
  [[nodiscard]] bool IsProvenOneToOne(const std::string& outer,
                                      const std::string& inner) const {
    return proven_one_to_one_.contains(outer + '\0' + inner);
  }
  [[nodiscard]] bool HasSnapshotProof() const { return has_snapshot_proof_; }

  [[nodiscard]] StatusOr<plan_ir::RelBitSet> TryRelBits(
      const std::vector<std::string>& relations) const;
  [[nodiscard]] plan_ir::RelBitSet RelBits(
      const std::vector<std::string>& relations) const;
  [[nodiscard]] bool ContainsRelation(
      const std::vector<std::string>& relations) const;

  std::vector<GroupId> DrainTouchedGroups();
  std::vector<GroupId> DrainInvalidatedGroups();
  void SetGroupCap(size_t cap) noexcept { max_memo_groups_ = cap; }
  void SetTotalExpressionCap(size_t cap) noexcept { max_memo_exprs_ = cap; }
  void MarkPatternMatchTruncated() noexcept { ++pattern_match_truncations_; }
  [[nodiscard]] size_t PatternMatchTruncations() const noexcept {
    return pattern_match_truncations_;
  }
  static constexpr size_t kMaxTrackedRules = 128;

  void MarkRuleApplied(GroupId group, size_t expr_index,
                       size_t rule_index) noexcept {
    static_assert(
        std::tuple_size_v<decltype(LogicalExpression::applied_rules_mask)> *
            64 ==
        kMaxTrackedRules);
    assert(rule_index < kMaxTrackedRules &&
           "applied_rules_mask supports at most 128 rules");
    if (rule_index >= kMaxTrackedRules || group >= groups_.size()) {
      return;
    }
    group = FindGroup(group);
    if (group >= groups_.size() ||
        expr_index >= groups_[group].expressions.size()) {
      return;
    }
    groups_[group]
        .expressions.expressions_[expr_index]
        .applied_rules_mask[rule_index >> 6] |=
        (uint64_t{1} << (rule_index & 63U));
  }
  [[nodiscard]] bool IsRuleApplied(GroupId group, size_t expr_index,
                                   size_t rule_index) const noexcept {
    assert(rule_index < kMaxTrackedRules &&
           "applied_rules_mask supports at most 128 rules");
    if (rule_index >= kMaxTrackedRules || group >= groups_.size()) {
      return false;
    }
    group = FindGroup(group);
    if (group >= groups_.size() ||
        expr_index >= groups_[group].expressions.size()) {
      return false;
    }
    return (groups_[group]
                .expressions[expr_index]
                .applied_rules_mask[rule_index >> 6] &
            (uint64_t{1} << (rule_index & 63U))) != 0;
  }
  [[nodiscard]] bool LimitReached() const noexcept { return limit_reached_; }
  [[nodiscard]] bool SearchIncomplete() const noexcept {
    return degraded_ || join_enumeration_degraded_ || limit_reached_ ||
           pattern_match_truncations_ > 0;
  }
  [[nodiscard]] bool Degraded() const { return degraded_; }
  void MarkJoinEnumerationDegraded() { join_enumeration_degraded_ = true; }
  [[nodiscard]] bool JoinEnumerationDegraded() const {
    return join_enumeration_degraded_;
  }
  [[nodiscard]] size_t Revision() const { return revision_; }

  void SetTableSchemas(std::unordered_map<std::string, Schema> schemas) {
    table_schemas_ = std::move(schemas);
    RegisterKnownSchemaColumns();
    RefreshLogicalProperties();
  }
  void SetTableUniqueKeys(
      std::unordered_map<std::string, std::vector<std::vector<std::string>>>
          unique_keys) {
    table_unique_keys_ = std::move(unique_keys);
    RefreshLogicalProperties();
  }
  void SetTableForeignKeys(
      std::unordered_map<std::string, std::vector<TableForeignKey>>
          foreign_keys) {
    table_foreign_keys_ = std::move(foreign_keys);
  }
  [[nodiscard]] const std::unordered_map<std::string, Schema>& GetTableSchemas()
      const {
    return table_schemas_;
  }
  [[nodiscard]] const std::unordered_map<std::string,
                                         std::vector<std::vector<std::string>>>&
  GetTableUniqueKeys() const {
    return table_unique_keys_;
  }
  [[nodiscard]] const std::unordered_map<std::string,
                                         std::vector<TableForeignKey>>&
  GetTableForeignKeys() const {
    return table_foreign_keys_;
  }
  void SetRelationRows(std::unordered_map<std::string, double> rows) {
    relation_rows_ = std::move(rows);
  }
  [[nodiscard]] double RelationRows(const std::string& relation) const {
    const auto found = relation_rows_.find(relation);
    return found == relation_rows_.end() ? 1.0 : found->second;
  }
  [[nodiscard]] std::optional<double> TryRelationRows(
      const std::string& relation) const {
    const auto found = relation_rows_.find(relation);
    return found == relation_rows_.end() ? std::nullopt
                                         : std::optional<double>(found->second);
  }
  void SetUnfilteredRelationRows(std::unordered_map<std::string, double> rows) {
    unfiltered_relation_rows_ = std::move(rows);
  }
  [[nodiscard]] double UnfilteredRelationRows(
      const std::string& relation) const {
    const auto found = unfiltered_relation_rows_.find(relation);
    return found == unfiltered_relation_rows_.end() ? RelationRows(relation)
                                                    : found->second;
  }
  void SetColumnNdvs(std::unordered_map<std::string, double> ndvs) {
    column_ndvs_ = std::move(ndvs);
  }
  [[nodiscard]] std::optional<double> TryColumnNdv(
      const std::string& relation, const std::string& column) const {
    std::string key = AsciiToLower(relation);
    key.push_back('.');
    key += AsciiToLower(column);
    const auto found = column_ndvs_.find(key);
    return found == column_ndvs_.end() ? std::nullopt
                                       : std::optional<double>(found->second);
  }
  void SetJoinCardinalityCallback(join_order::JoinCardinalityFn fn) {
    join_cardinality_fn_ = std::move(fn);
  }
  [[nodiscard]] const join_order::JoinCardinalityFn& JoinCardinalityCallback()
      const noexcept {
    return join_cardinality_fn_;
  }
  void SetJoinCostBudget(size_t op_memory_budget_bytes,
                         size_t effective_dop) noexcept {
    join_cost_mem_bytes_ = op_memory_budget_bytes;
    join_cost_dop_ = effective_dop;
  }
  [[nodiscard]] const plan_ir::CteRegistry& Ctes() const noexcept {
    return ctes_;
  }
  [[nodiscard]] plan_ir::CteRegistry& MutableCtes() noexcept { return ctes_; }
  using CteInlineFn =
      std::function<void(Memo&, GroupId, const LogicalExpression&)>;
  void SetCteInlineCallback(CteInlineFn fn) { cte_inline_fn_ = std::move(fn); }
  [[nodiscard]] const CteInlineFn& CteInlineCallback() const noexcept {
    return cte_inline_fn_;
  }
  void SetActiveRuleContext(RuleContext* ctx) noexcept {
    active_rule_ctx_ = ctx;
  }
  [[nodiscard]] RuleContext* ActiveRuleContext() const noexcept {
    return active_rule_ctx_;
  }
  // Registers a fresh base relation alias `dst` cloning schema, keys, FKs,
  // row estimates, and ColumnRegistry entries from `src`.
  [[nodiscard]] bool CloneBaseRelationMeta(const std::string& src,
                                           const std::string& dst);
  // Builds an initial binary CdcNode tree from `root` and runs bottom-up CD-C
  // (SES/TES + edge-local RelConflictRules). Uses
  // ExpressionRejectsNullsOnRelations when `rejects_null` is empty.
  [[nodiscard]] std::optional<std::vector<join_order::CdcEdge>>
  GenerateCdcForRoot(GroupId root,
                     const std::vector<std::string>& scope_rels = {},
                     const join_order::NullRejectPredicate& rejects_null = {},
                     std::vector<Expression>* out_preds = nullptr) const;
  // Builds a RelHyperGraph from real Memo::RelationRows, multi-relation
  // conjuncts, PK/UNIQUE edge selectivity estimates, EC deduplication, and
  // optional edge-local CD-C conflict rules.
  [[nodiscard]] join_order::RelHyperGraph BuildRelHyperGraph(
      const std::vector<std::string>& rels,
      const std::vector<join_order::CdcEdge>* cdc_edges = nullptr) const;
  // Solves join order via the single adaptive RelDpHypSolver (exact uint64
  // DPhyp -> IKKBZ+LinDP or CD-C GOO for N > 64 / truncation / non-inner /
  // hyperedges) with real base_rows, cardinality callback, and deadline check.
  [[nodiscard]] join_order::RelDpHypResult SolveJoinOrder(
      const std::vector<std::string>& rels,
      size_t max_pairs = join_order::DpHypOptions::kDefaultMaxPairs,
      const std::vector<join_order::CdcEdge>* cdc_edges = nullptr,
      const join_order::RelHyperGraph* prebuilt_graph = nullptr,
      join_order::EmitPairFn emit_pair_fn = {},
      const std::vector<double>* leaf_payload_bytes = nullptr,
      const std::vector<std::vector<std::string>>* leaf_rels = nullptr,
      const std::vector<Expression>* cdc_preds = nullptr) const;

  [[nodiscard]] std::vector<Expression> ConjunctsWithin(
      const plan_ir::RelBitSet& rel_bits) const {
    std::vector<Expression> out;
    for (size_t i = 0; i < conjuncts_.size() && i < conjunct_bits_.size();
         ++i) {
      if (i < conjunct_root_only_.size() && conjunct_root_only_[i] != 0U) {
        continue;
      }
      const plan_ir::RelBitSet& m = conjunct_bits_[i];
      if (!m.Empty() && m.IsSubsetOf(rel_bits) && conjuncts_[i]) {
        out.push_back(conjuncts_[i]);
      }
    }
    return out;
  }
  void Dump(std::ostream& out) const;
  [[nodiscard]] Expression ScanFilterFor(const Group& group) const;
  [[nodiscard]] Expression JoinConditionFor(const Group& left,
                                            const Group& right) const;
  void DeriveLogicalProperties(GroupId group);
  void EnsureLogicalProperties(GroupId group);
  // Canonical group defining the bare output alias `name`, `kInvalidGroup` when
  // distinct groups define it, or nullopt when no group does.
  [[nodiscard]] std::optional<GroupId> SyntheticAliasOwner(
      std::string_view name) const;

 private:
  struct ExprLoc {
    GroupId group{kInvalidGroup};
    size_t index{0};
    bool operator==(const ExprLoc&) const noexcept = default;
  };
  // Hash-indexed ExprLoc table with exact-collision overflow so 64-bit hash
  // collisions never cause false deduplication or false congruence merges.
  struct ExprLocBucket {
    FlatHashMap<uint64_t, ExprLoc> primary{};
    std::vector<std::pair<uint64_t, ExprLoc>> overflow{};

    void Insert(uint64_t key, ExprLoc loc);
    void Erase(uint64_t key, ExprLoc loc);
    template <typename Pred>
    [[nodiscard]] std::optional<ExprLoc> FindIf(uint64_t key,
                                                Pred&& pred) const {
      const auto it = primary.find(key);
      if (it == primary.end()) {
        return std::nullopt;
      }
      if (pred(it->second)) {
        return it->second;
      }
      for (const auto& [ok, oloc] : overflow) {
        if (ok == key && pred(oloc)) {
          return oloc;
        }
      }
      return std::nullopt;
    }
  };

  void RefreshLogicalProperties();
  void InvalidateLogicalPropertyDependents(GroupId group);
  void DeriveGroupProperties(GroupId group);
  void ClaimSyntheticAliases(GroupId group, size_t first_expr);
  void InvalidateSyntheticAliasOwner(GroupId owner);
  GroupId FindGroupCompress(GroupId group) noexcept;
  void EnsureGroupSlot(GroupId id);
  [[nodiscard]] bool CheckMemoLimits(bool adding_group, size_t est_bytes = 0);
  [[nodiscard]] static uint64_t GroupExprHash(GroupId group,
                                              uint64_t expr_hash) noexcept;
  [[nodiscard]] bool HasGroupExpr(GroupId group, uint64_t expr_hash,
                                  const LogicalExpression& expr) const;
  void InsertGroupExpr(GroupId group, size_t index, uint64_t expr_hash);
  void EraseGroupExpr(GroupId group, size_t index, uint64_t expr_hash);
  [[nodiscard]] static bool IsCongruenceEligible(const Group& group,
                                                 const LogicalExpression& expr);
  [[nodiscard]] static uint64_t CongruenceHash(const Group& group,
                                               uint64_t expr_hash);
  [[nodiscard]] GroupId FindCongruentGroup(const Group& group,
                                           uint64_t expr_hash,
                                           const LogicalExpression& expr,
                                           uint64_t ck) const;
  void EraseGroupCongruence(GroupId group);
  void InsertGroupCongruence(GroupId group);
  [[nodiscard]] std::pair<GroupId, GroupId> OrderMergePair(
      GroupId a, GroupId b) const noexcept;
  void RecordUse(GroupId parent, const std::vector<GroupId>& children);
  void RewriteGroupExpressionsForMerge(
      GroupId raw_parent,
      std::vector<std::pair<GroupId, GroupId>>* pending_merges);
  plan_ir::TableOccId EnsureTableOccurrence(const std::string& rel);
  void RegisterKnownSchemaColumns();
  [[nodiscard]] bool ValidateSubsetSchemaCompatible(
      const Group& tgt, const LogicalExpression& expr) const;
  [[nodiscard]] static std::string GroupKey(
      const std::vector<std::string>& relations);

  std::unordered_set<GroupId> logical_prop_in_progress_;
  std::deque<Group> groups_;
  std::vector<GroupId> group_parent_;
  std::vector<std::vector<GroupId>> use_list_;
  std::vector<std::vector<uint64_t>> expr_hashes_;
  ExprLocBucket expr_table_;
  ExprLocBucket congruence_table_;
  std::unordered_map<std::string, GroupId> groups_by_key_;
  std::unordered_map<std::string, size_t> relation_index_;
  plan_ir::ColumnRegistry column_registry_;
  // Owning group per case-folded bare output alias an operator defines itself
  // (projected / aggregated / window targets, unnest, mark, and sample-weight
  // columns, and unqualified VALUES / derived / set-operation columns); set to
  // `kInvalidGroup` once two distinct groups claim the same alias so its
  // `column_registry_` lookup stays ambiguous.
  std::unordered_map<std::string, GroupId> synthetic_alias_owner_;
  // Groups whose properties an alias collision made stale, re-derived when the
  // outermost DeriveLogicalProperties() finishes.
  std::vector<GroupId> alias_rederive_queue_;
  bool draining_alias_rederive_{false};
  FlatHashMap<std::string, plan_ir::TableOccId> table_occ_by_rel_;
  plan_ir::RelBitSet aux_relation_bits_;
  std::vector<Expression> conjuncts_;
  std::vector<plan_ir::RelBitSet> conjunct_bits_;
  std::vector<uint8_t> conjunct_root_only_;
  std::vector<GroupId> touched_groups_;
  std::vector<GroupId> invalidated_groups_;
  std::unordered_map<std::string, Schema> table_schemas_;
  std::unordered_map<std::string, std::string> aux_table_aliases_;
  std::unordered_map<std::string, std::vector<std::vector<std::string>>>
      table_unique_keys_;
  std::unordered_map<std::string, std::vector<TableForeignKey>>
      table_foreign_keys_;
  std::unordered_set<std::string> proven_one_to_one_;
  bool has_snapshot_proof_{false};
  std::unordered_map<std::string, double> relation_rows_;
  std::unordered_map<std::string, double> unfiltered_relation_rows_;
  std::unordered_map<std::string, double> column_ndvs_;
  join_order::JoinCardinalityFn join_cardinality_fn_{};
  plan_ir::CteRegistry ctes_{};
  CteInlineFn cte_inline_fn_{};
  RuleContext* active_rule_ctx_{nullptr};
  size_t join_cost_mem_bytes_{0};
  size_t join_cost_dop_{0};
  mutable size_t dphyp_pairs_evaluated_{0};
  mutable size_t dphyp_visits_{0};
  std::vector<uint8_t> join_enumerated_;
  const size_t expression_cap_;
  size_t max_memo_groups_{0};
  size_t max_memo_exprs_{0};
  size_t total_expressions_{0};
  size_t memo_ops_{0};
  size_t revision_{0};
  bool degraded_{false};
  bool limit_reached_{false};
  bool join_enumeration_degraded_{false};
  // Batched (64 KiB quantum) ProcessMemoryBudget charge so Memo growth stays
  // accounted under kQuery without per-expression shared atomics. Copyable by
  // recharging so Memo remains copy-constructible (e.g. SearchEngine(memo)).
  struct MemoMemoryCharge {
    static constexpr size_t kQuantumBytes = size_t{64} << 10;
    ProcessMemoryCharge charge{MemoryPoolKind::kQuery};
    size_t pending_bytes{0};

    MemoMemoryCharge() = default;
    MemoMemoryCharge(const MemoMemoryCharge& other) noexcept
        : charge(MemoryPoolKind::kQuery), pending_bytes(other.pending_bytes) {
      const size_t prev = other.charge.Bytes();
      if (prev > 0 && !charge.TryAdd(prev, /*respect_soft_limit=*/false)) {
        constexpr size_t kMax = std::numeric_limits<size_t>::max();
        pending_bytes =
            prev > kMax - pending_bytes ? kMax : pending_bytes + prev;
      }
    }
    MemoMemoryCharge(MemoMemoryCharge&& other) noexcept
        : charge(std::move(other.charge)), pending_bytes(other.pending_bytes) {
      other.pending_bytes = 0;
    }
    MemoMemoryCharge& operator=(const MemoMemoryCharge&) = delete;
    MemoMemoryCharge& operator=(MemoMemoryCharge&&) = delete;
    ~MemoMemoryCharge() = default;

    [[nodiscard]] bool TryAccount(size_t bytes) noexcept {
      if (bytes > std::numeric_limits<size_t>::max() - pending_bytes) {
        return false;
      }
      pending_bytes += bytes;
      if (pending_bytes < kQuantumBytes) {
        return true;
      }
      const size_t flush = (pending_bytes / kQuantumBytes) * kQuantumBytes;
      if (!charge.TryAdd(flush, /*respect_soft_limit=*/false)) {
        pending_bytes -= bytes;
        return false;
      }
      pending_bytes -= flush;
      return true;
    }
  };

  MemoMemoryCharge mem_charge_{};
  size_t pattern_match_truncations_{0};
};

using Bindings = std::unordered_map<std::string, GroupId>;

struct PayloadConstraint {
  bool requires_predicate{false};
  std::optional<size_t> predicate_within_child;
  std::optional<uint8_t> outer_join_type;
};

class Pattern {
 public:
  static Pattern Any(std::string capture = {});
  static Pattern Op(LogicalOperator operation, std::vector<Pattern> children,
                    std::string capture = {});
  static Pattern Op(LogicalOperator operation, std::vector<Pattern> children,
                    std::string capture, PayloadConstraint payload);

  [[nodiscard]] bool Match(const Memo& memo, GroupId group,
                           const LogicalExpression& expression,
                           Bindings* bindings) const;
  [[nodiscard]] std::vector<Bindings> MatchAll(
      const Memo& memo, GroupId group, const LogicalExpression& expression,
      size_t max_bindings = 64, bool* truncated = nullptr) const;
  [[nodiscard]] bool HasNestedOp() const;
  [[nodiscard]] std::optional<LogicalOperator> RootOperation() const {
    return operation_;
  }

 private:
  using CaptureLog = std::vector<const std::string*>;
  bool MatchExpression(const Memo& memo, GroupId group,
                       const LogicalExpression& expression, Bindings* bindings,
                       CaptureLog* inserted) const;
  bool Capture(GroupId group, Bindings* bindings, CaptureLog* inserted) const;
  bool MatchGroup(const Memo& memo, GroupId group, Bindings* bindings,
                  CaptureLog* inserted) const;
  [[nodiscard]] bool MatchPayload(const Memo& memo,
                                  const LogicalExpression& expression,
                                  const Bindings& bindings) const;
  std::optional<LogicalOperator> operation_;
  std::vector<Pattern> children_;
  std::string capture_;
  PayloadConstraint payload_;
};

namespace dsl {
namespace detail {
using LO = LogicalOperator;
inline Pattern Op0(LO op, std::string c) {
  return Pattern::Op(op, {}, std::move(c));
}
inline Pattern Op1(LO op, Pattern a, std::string c) {
  return Pattern::Op(op, {std::move(a)}, std::move(c));
}
inline Pattern Op2(LO op, Pattern a, Pattern b, std::string c) {
  return Pattern::Op(op, {std::move(a), std::move(b)}, std::move(c));
}
inline Pattern Outer(uint8_t jt, Pattern a, Pattern b, std::string c) {
  PayloadConstraint p;
  p.outer_join_type = jt;
  return Pattern::Op(LO::kOuterJoin, {std::move(a), std::move(b)}, std::move(c),
                     p);
}
}  // namespace detail

inline Pattern Any(std::string c = {}) { return Pattern::Any(std::move(c)); }
inline Pattern Scan(std::string c = {}) {
  return detail::Op0(detail::LO::kScan, std::move(c));
}
inline Pattern Values(std::string c = {}) {
  return detail::Op0(detail::LO::kValues, std::move(c));
}
inline Pattern DummyScan(std::string c = {}) {
  return detail::Op0(detail::LO::kDummyScan, std::move(c));
}
inline Pattern VectorSearch(std::string c = {}) {
  return detail::Op0(detail::LO::kVectorSearch, std::move(c));
}
inline Pattern Union(std::string c = {}) {
  return detail::Op0(detail::LO::kUnion, std::move(c));
}
inline Pattern UnionAll(std::string c = {}) {
  return detail::Op0(detail::LO::kUnionAll, std::move(c));
}
inline Pattern Intersect(std::string c = {}) {
  return detail::Op0(detail::LO::kIntersect, std::move(c));
}
inline Pattern IntersectAll(std::string c = {}) {
  return detail::Op0(detail::LO::kIntersectAll, std::move(c));
}
inline Pattern Except(std::string c = {}) {
  return detail::Op0(detail::LO::kExcept, std::move(c));
}
inline Pattern ExceptAll(std::string c = {}) {
  return detail::Op0(detail::LO::kExceptAll, std::move(c));
}
inline Pattern Selection(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kSelection, std::move(ch), std::move(c));
}
inline Pattern SelectionWithin(size_t child_idx, Pattern ch = Any(),
                               std::string c = {}) {
  PayloadConstraint p;
  p.requires_predicate = true;
  p.predicate_within_child = child_idx;
  return Pattern::Op(detail::LO::kSelection, {std::move(ch)}, std::move(c), p);
}
inline Pattern Projection(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kProjection, std::move(ch), std::move(c));
}
inline Pattern Aggregation(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kAggregation, std::move(ch), std::move(c));
}
inline Pattern Sort(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kSort, std::move(ch), std::move(c));
}
inline Pattern TopN(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kTopN, std::move(ch), std::move(c));
}
inline Pattern Distinct(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kDistinct, std::move(ch), std::move(c));
}
inline Pattern Empty(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kEmpty, std::move(ch), std::move(c));
}
inline Pattern Limit(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kLimit, std::move(ch), std::move(c));
}
inline Pattern Window(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kWindow, std::move(ch), std::move(c));
}
inline Pattern Unnest(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kUnnest, std::move(ch), std::move(c));
}
inline Pattern Sample(Pattern ch = Any(), std::string c = {}) {
  return detail::Op1(detail::LO::kSample, std::move(ch), std::move(c));
}
inline Pattern Join(Pattern l = Any(), Pattern r = Any(), std::string c = {}) {
  return detail::Op2(detail::LO::kJoin, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern OuterJoin(Pattern l = Any(), Pattern r = Any(),
                         std::string c = {}) {
  return detail::Op2(detail::LO::kOuterJoin, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern LeftOuterJoin(Pattern l = Any(), Pattern r = Any(),
                             std::string c = {}) {
  return detail::Outer(0, std::move(l), std::move(r), std::move(c));
}
inline Pattern CrossJoin(Pattern l = Any(), Pattern r = Any(),
                         std::string c = {}) {
  return detail::Op2(detail::LO::kCrossJoin, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern SemiJoin(Pattern l = Any(), Pattern r = Any(),
                        std::string c = {}) {
  return detail::Op2(detail::LO::kSemiJoin, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern AntiJoin(Pattern l = Any(), Pattern r = Any(),
                        std::string c = {}) {
  return detail::Op2(detail::LO::kAntiJoin, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern RecursiveCte(Pattern a = Any(), Pattern r = Any(),
                            std::string c = {}) {
  return detail::Op2(detail::LO::kRecursiveCte, std::move(a), std::move(r),
                     std::move(c));
}
inline Pattern Apply(Pattern l = Any(), Pattern r = Any(), std::string c = {}) {
  return detail::Op2(detail::LO::kApply, std::move(l), std::move(r),
                     std::move(c));
}
inline Pattern CteConsumer(std::string c = {}) {
  return detail::Op0(detail::LO::kCteConsumer, std::move(c));
}
}  // namespace dsl

class Rule {
 public:
  using Transform = std::function<void(const Bindings&, Memo&, GroupId,
                                       const LogicalExpression&)>;

  Rule(std::string name, Pattern pattern, Transform transform,
       std::optional<LogicalOperator> target = std::nullopt)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        transform_(std::move(transform)) {
    if (target) {
      targets_.push_back(*target);
    } else if (auto root = pattern_.RootOperation()) {
      targets_.push_back(*root);
    }
  }

  Rule(std::string name, Pattern pattern, Transform transform,
       std::initializer_list<LogicalOperator> targets)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        transform_(std::move(transform)),
        targets_(targets) {}

  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] bool MayApply(LogicalOperator operation) const {
    return targets_.empty() ||
           std::ranges::find(targets_, operation) != targets_.end();
  }
  [[nodiscard]] bool Apply(Memo& memo, GroupId group,
                           const LogicalExpression& expression) const;

 private:
  std::string name_;
  Pattern pattern_;
  Transform transform_;
  std::vector<LogicalOperator> targets_;
};

class RuleSet {
 public:
  RuleSet& Add(Rule rule);
  bool Remove(std::string_view name);
  [[nodiscard]] bool Contains(std::string_view name) const;
  [[nodiscard]] const std::vector<Rule>& Rules() const { return rules_; }
  [[nodiscard]] const std::vector<size_t>& IndicesFor(
      LogicalOperator operation) const {
    const auto idx = static_cast<size_t>(operation);
    return idx < kLogicalOperatorCount ? by_op_[idx] : all_indices_;
  }
  [[nodiscard]] std::vector<std::string> Names() const;

  static const RuleSet& Default();

 private:
  void RebuildIndex();

  std::vector<Rule> rules_;
  std::array<std::vector<size_t>, kLogicalOperatorCount> by_op_{};
  std::vector<size_t> all_indices_{};
};

class ImplementationRuleSet;

// Canonical logical output cardinality cached once per (GroupId,
// filter_version) inside SearchEngine so every physical alternative, sort
// enforcer, and parent group sees one consistent row count.
struct GroupCardinality {
  double rows{0.0};
  uint64_t filter_version{0};
  bool overridden{false};  // From cardinality_oracle or exact ce_feedback.
  std::optional<double> raw_rows{};  // Pre-feedback raw estimate.
};

struct ActiveCteState {
  Plan producer_plan{};
  double producer_cost{0.0};
  double spool_write_cost{0.0};
  double spool_read_cost{0.0};
  double producer_rows{0.0};
  cost_model::PlanCost producer_bd{};
  cost_model::PlanCost spool_write_bd{};
};

struct RuleContext {
  TransactionContext* transaction{nullptr};
  const QueryData* query{nullptr};
  std::unordered_map<std::string, std::shared_ptr<Table>> tables;
  std::unordered_map<std::string, std::shared_ptr<TableStatistics>> statistics;
  std::unordered_map<std::string, std::vector<NamedExpression>>
      scan_projections;
  const ImplementationRuleSet* implementation_rules{nullptr};
  size_t operator_memory_budget_bytes{0};
  size_t concurrent_blocking_ops{1};
  size_t effective_dop{0};  // 0 = auto via ParallelWorkerCount
  const DistributedStage* distribution{nullptr};
  std::function<std::optional<double>(const std::vector<std::string>&)>
      cardinality_oracle;
  const feedback::CeFeedbackCache* ce_feedback{nullptr};
  // Per-query shared cache for LpBoundSnapshot and CS2/IBJS/FactorJoin subset
  // cardinality estimates (shared by DPhyp and Cascades search).
  std::shared_ptr<::tinylamb::JoinCeCache> ce_cache;
  // Per-query cache for TableStatistics::Filter / EstimateSelectivity over
  // row samples (avoids repeating AST sample scans across Memo revisions).
  std::shared_ptr<::tinylamb::StatsFilterCache> stats_filter_cache;
  // Per-group/expression output cardinality override resolved from
  // cardinality_oracle or ce_feedback BEFORE invoking implementation rules so
  // local_cost reflects the overridden cardinality.
  std::optional<double> cardinality_override{};
  // Canonical logical output cardinality of the current Memo Group (resolved
  // once per (GroupId, filter_version) before costing alternatives). Distinct
  // from cardinality_override so it never distorts scan access-row costing or
  // non-inner join match_rows.
  std::optional<double> group_rows{};
  // Active materialized CTE producers bound by enclosing kCteAnchor nodes
  // during Cascades SearchEngine::Optimize (non-owning; managed by SearchEngine
  // per anchor frame).
  const std::unordered_map<plan_ir::CteId, ActiveCteState>* active_ctes{
      nullptr};

  static const RuleContext& Empty();
};

enum class AccessMethod : uint8_t { kAny, kPreferIndex };

struct PhysicalProperties {
  bool require_row_position{false};
  bool wait_for_write_intent{true};
  std::vector<ColumnName> ordering;
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::vector<std::string> sort_collations{};
  std::string collation{};
  bool ordering_required{false};
  size_t limit_hint{std::numeric_limits<size_t>::max()};
  AccessMethod access_method{AccessMethod::kAny};
  Distribution distribution{Distribution::kAny};
  size_t distribution_key{};
  TransferMode transfer{TransferMode::kOff};
  BagForm bag{BagForm::kRows};
  // Sorted, deduplicated CTE IDs whose materialized SharedCteScan alternative
  // is disallowed in the current subtree (Orca all-inline candidate).
  std::vector<plan_ir::CteId> forced_inline_ctes{};

  [[nodiscard]] std::string Key() const;
  bool operator==(const PhysicalProperties&) const = default;
};

[[nodiscard]] std::vector<std::vector<PhysicalProperties>>
DistributedJoinRequirements(const Memo&, const LogicalExpression&,
                            const PhysicalProperties&, const DistributedStage&);

[[nodiscard]] bool SatisfiesOrderingCollation(
    const Plan& plan, const PhysicalProperties& required);

enum class OperatorCostKind : uint8_t { kHashJoin, kSort };

[[nodiscard]] double EstimateEquijoinSelectivity(
    const std::vector<double>& key_selectivities);

struct MemoryBudget {
  double max_memory_bytes{64.0 * 1024.0 * 1024.0};
  double row_size_bytes{64.0};
  double io_spill_cost_multiplier{3.5};
};

[[nodiscard]] double EstimateMemorySpillCost(OperatorCostKind kind,
                                             double input_rows,
                                             const MemoryBudget& budget = {});
[[nodiscard]] size_t EstimateSchemaRowBytes(const Schema& schema,
                                            size_t floor_bytes = 64);

[[nodiscard]] inline size_t EffectiveOperatorMemoryBudgetBytes(
    const RuleContext& context, size_t default_bytes) noexcept {
  return context.operator_memory_budget_bytes > 0
             ? context.operator_memory_budget_bytes
             : default_bytes;
}

[[nodiscard]] size_t EffectiveEstimatedRowBytes(const RuleContext& context,
                                                const Schema& schema,
                                                size_t default_row_bytes = 64);

[[nodiscard]] inline MemoryBudget EffectiveMemoryBudget(
    const RuleContext& context, const Schema& schema, size_t default_bytes,
    size_t floor_row_bytes = 64) {
  MemoryBudget budget;
  budget.max_memory_bytes = static_cast<double>(
      EffectiveOperatorMemoryBudgetBytes(context, default_bytes));
  budget.row_size_bytes = static_cast<double>(
      EffectiveEstimatedRowBytes(context, schema, floor_row_bytes));
  return budget;
}

[[nodiscard]] size_t DefaultPlannerOperatorMemoryBudgetBytes(
    size_t concurrent_blocking_ops = 1) noexcept;

[[nodiscard]] size_t EffectivePlannerDop(const RuleContext& context,
                                         double rows, bool allow_parallel);

// Canonical full-sort cost shared by ImplementSort, EnsureOrderedInput,
// ImplSetOp (MergeAppend), ImplSortDistinct, MakeTopNAlt (WITH TIES), and
// SearchEngine sort enforcers. Scales CPU and memory-bandwidth work by DOP,
// leaving spill_io unscaled by DOP.
[[nodiscard]] cost_model::PlanCost EstimateSortPlanCost(
    double rows, const Schema& schema, const RuleContext& context,
    const MemoryBudget& budget);

struct PlanAlternative {
  Plan plan;
  double local_cost{0};
  double estimated_rows{0};
  std::optional<double> child_cost_override{};
  std::string rule_name{};
  PhysicalProperties required_properties{};
  PhysicalProperties provided_properties{};
  double startup_cost{0.0};
  bool has_startup_cost{false};
  cost_model::PlanCost cost_breakdown{};
};

void AttachPlanExplainInfo(PlanAlternative& alternative,
                           const PhysicalProperties& required,
                           const RuleContext& context);

class ImplementationRule {
 public:
  static_assert(kLogicalOperatorCount <= 64U,
                "ImplementationRule target_mask_ supports up to 64 operators");
  using Implement = std::function<std::vector<PlanAlternative>(
      GroupId, const Memo&, const Bindings&, const LogicalExpression&,
      const std::vector<struct BestPlan>&, const PhysicalProperties&,
      const RuleContext&)>;

  ImplementationRule(std::string name, Pattern pattern, Implement implement,
                     std::optional<LogicalOperator> target = std::nullopt)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        implement_(std::move(implement)),
        target_mask_(target ? OpBit(*target) : 0U) {}

  ImplementationRule(std::string name, Pattern pattern, Implement implement,
                     std::initializer_list<LogicalOperator> targets)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        implement_(std::move(implement)) {
    for (const LogicalOperator op : targets) {
      target_mask_ |= OpBit(op);
    }
  }

  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] bool MayApply(LogicalOperator operation) const {
    return target_mask_ == 0U || (target_mask_ & OpBit(operation)) != 0U;
  }
  [[nodiscard]] std::vector<PlanAlternative> Apply(
      const Memo& memo, GroupId group, const LogicalExpression& expression,
      const std::vector<struct BestPlan>& children,
      const PhysicalProperties& properties, const RuleContext& context) const;

 private:
  static constexpr uint64_t OpBit(LogicalOperator operation) noexcept {
    const auto idx = static_cast<size_t>(operation);
    return idx < kLogicalOperatorCount ? (uint64_t{1} << idx) : 0U;
  }

  std::string name_;
  Pattern pattern_;
  Implement implement_;
  // 0 matches every LogicalOperator; otherwise bit (1 << op) must be set.
  uint64_t target_mask_{0U};
};

class ImplementationRuleSet {
 public:
  ImplementationRuleSet& Add(ImplementationRule rule);
  bool Remove(std::string_view name);
  [[nodiscard]] bool Contains(std::string_view name) const;
  [[nodiscard]] const std::vector<ImplementationRule>& Rules() const {
    return rules_;
  }
  [[nodiscard]] const std::vector<size_t>& IndicesFor(
      LogicalOperator operation) const {
    const auto idx = static_cast<size_t>(operation);
    return idx < kLogicalOperatorCount ? by_op_[idx] : all_indices_;
  }

 private:
  void RebuildIndex();

  std::vector<ImplementationRule> rules_;
  std::array<std::vector<size_t>, kLogicalOperatorCount> by_op_{};
  std::vector<size_t> all_indices_{};
};

struct BestPlan {
  Plan plan;
  double cost{0};
  double estimated_rows{0};
  double children_cost{0};
  GroupId group{kInvalidGroup};
  size_t expression_index{0};
  double startup_cost{0.0};
  cost_model::PlanCost cost_breakdown{};
};

class SearchEngine {
 public:
  using Implement = std::function<std::vector<PlanAlternative>(
      GroupId, const Memo&, const LogicalExpression&,
      const std::vector<BestPlan>&, const PhysicalProperties&,
      const RuleContext&)>;

  SearchEngine(Memo memo, const RuleSet& rules)
      : memo_(std::move(memo)), rules_(&rules) {}
  SearchEngine(Memo memo, const RuleSet&&) = delete;

  void ExploreForTest(GroupId root);
  void SetStepBudget(size_t budget) { step_budget_ = budget; }
  [[nodiscard]] size_t EffectiveStepBudget() const {
    return effective_step_budget_ != 0 ? effective_step_budget_ : step_budget_;
  }
  [[nodiscard]] size_t QueryComplexityScoreForTest() const {
    return query_complexity_score_;
  }
  [[nodiscard]] std::string TruncationReason() const;
  [[nodiscard]] bool BudgetExhausted() const { return budget_exhausted_; }
  [[nodiscard]] bool ExploreLimitReached() const {
    return explore_limit_reached_;
  }
  void SetOptimizeStepLimitForTest(size_t limit) {
    optimize_step_limit_ = limit;
    explicit_optimize_limit_ = (limit != 0);
  }
  [[nodiscard]] bool OptimizeLimitReached() const {
    return optimize_limit_reached_;
  }
  void SetBranchAndBoundForTest(bool enabled) {
    branch_and_bound_override_ = enabled;
  }
  [[nodiscard]] size_t PrunedBranchesForTest() const {
    return pruned_branches_;
  }
  [[nodiscard]] size_t OptimizeStepsForTest() const { return optimize_steps_; }
  [[nodiscard]] size_t RuleFailureCount() const { return rule_failure_count_; }
  [[nodiscard]] std::optional<GroupCardinality> CachedGroupCardinalityForTest(
      GroupId group) const {
    return LookupCachedGroupCardinality(group);
  }
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const Implement& implement, const RuleContext& context);
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const ImplementationRuleSet& implementation_rules,
      const RuleContext& context);
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const ImplementationRuleSet& implementation_rules);

  [[nodiscard]] const Memo& GetMemo() const { return memo_; }
  [[nodiscard]] Memo& GetMemo() { return memo_; }
  [[nodiscard]] const std::unordered_set<std::string>& AppliedRuleNames()
      const {
    return applied_rules_;
  }

  [[nodiscard]] static std::vector<PhysicalProperties> RequiredChildProperties(
      const LogicalExpression& expression, const PhysicalProperties& required);
  // Returns true iff `plan` preserves `col_name` as an unambiguous pass-through
  // of the exact `req_cid` (never overwritten or shadowed by a projection
  // alias, computed output, or duplicate output name).
  [[nodiscard]] static bool PlanPreservesColumnIdentity(
      const Memo& memo, const Group& grp, const PlanBase& plan,
      const ColumnName& col_name, plan_ir::ColumnId req_cid,
      std::optional<std::string_view> rel_hint = std::nullopt);

 private:
  struct GroupPropKey {
    GroupId group{kInvalidGroup};
    uint32_t order_state{OrderDfsa::kAnyOrder};
    uint32_t extra_key_id{0};
    uint32_t flags{0};
    uint32_t cte_key_id{0};
    size_t limit_hint{std::numeric_limits<size_t>::max()};
    size_t distribution_key{0};

    constexpr bool operator==(const GroupPropKey&) const noexcept = default;
  };

  struct GroupPropKeyHash {
    size_t operator()(const GroupPropKey& k) const noexcept {
      uint64_t h = SplitMix64((static_cast<uint64_t>(k.group) << 32U) |
                              static_cast<uint64_t>(k.order_state));
      h = HashCombine64(
          h, SplitMix64((static_cast<uint64_t>(k.extra_key_id) << 32U) |
                        static_cast<uint64_t>(k.flags)));
      h = HashCombine64(h, SplitMix64(static_cast<uint64_t>(k.cte_key_id)));
      h = HashCombine64(h, SplitMix64(static_cast<uint64_t>(k.limit_hint)));
      h = HashCombine64(h,
                        SplitMix64(static_cast<uint64_t>(k.distribution_key)));
      return static_cast<size_t>(h);
    }
  };

  struct CachedGroupOrderCtx {
    uint64_t filter_version{0};
    size_t revision{0};
    bool populated{false};
    OrderDfsa::GroupContext ctx{};
  };

  struct MemoizedBest {
    bool exact{false};
    double failed_lower_bound{0.0};
    std::optional<BestPlan> best;
  };

  void ResetSearchState();
  [[nodiscard]] std::optional<BestPlan> RunColumbiaEngine(
      GroupId root, const PhysicalProperties* root_props, const Implement* impl,
      const RuleContext* context);
  [[nodiscard]] std::optional<GroupCardinality> LookupCachedGroupCardinality(
      GroupId group) const;
  void StoreGroupCardinality(GroupId group, GroupCardinality card);
  OrderDfsa::GroupContext& EnsureGroupOrderContext(GroupId group);
  [[nodiscard]] uint32_t InternExtraPropKey(
      const PhysicalProperties& properties);
  [[nodiscard]] uint32_t InternCtePropKey(
      const std::vector<plan_ir::CteId>& forced_inline_ctes);
  [[nodiscard]] GroupPropKey MakeGroupPropKey(
      GroupId group, const PhysicalProperties& properties,
      uint32_t* raw_order_state = nullptr,
      uint32_t* reduced_order_state = nullptr);
  [[nodiscard]] bool OrderSatisfiedByPlanCached(
      GroupId group, const Plan& plan, const PhysicalProperties& props,
      const std::vector<Expression>& req_ord, const std::vector<bool>& req_asc,
      uint32_t req_state);
  [[nodiscard]] size_t LongestSatisfiedPrefixCached(
      GroupId group, const Plan& plan, const PhysicalProperties& props,
      const std::vector<Expression>& req_ord, const std::vector<bool>& req_asc,
      uint32_t req_state);
  bool EraseGroupBestEntries(GroupId group);
  void PutBest(const GroupPropKey& key, MemoizedBest value);
  void InvalidateGroupCaches(GroupId group);

  Memo memo_;
  const RuleSet* rules_;
  std::unordered_map<GroupId, size_t> next_expression_;
  std::unordered_map<GroupId, std::unordered_set<GroupId>> dirty_children_;
  FlatHashMap<GroupPropKey, MemoizedBest, GroupPropKeyHash> best_;
  FlatHashMap<GroupId, std::vector<GroupPropKey>> group_best_keys_;
  std::vector<double> group_min_lb_;
  std::vector<double> group_min_startup_lb_;
  std::vector<uint8_t> group_explored_;
  std::vector<std::optional<GroupCardinality>> group_card_;
  size_t group_card_revision_{0};
  OrderDfsa order_dfsa_;
  std::vector<CachedGroupOrderCtx> group_order_ctx_;
  FlatHashMap<std::string, uint32_t> extra_prop_keys_;
  FlatHashMap<std::string, uint32_t> cte_prop_keys_;
  std::unordered_set<std::string> applied_rules_;
  FlatHashMap<GroupPropKey, uint8_t, GroupPropKeyHash> optimizing_;
  std::unordered_map<std::string, size_t> rule_attempt_counts_;
  std::unordered_map<std::string, uint64_t> rule_attempt_nanos_;
  bool rule_stats_{false};
  size_t step_budget_{0};
  size_t effective_step_budget_{0};
  size_t query_complexity_score_{0};
  size_t steps_{0};
  bool budget_exhausted_{false};
  bool explore_limit_reached_{false};
  size_t optimize_step_limit_{0};
  bool explicit_optimize_limit_{false};
  size_t optimize_steps_{0};
  bool optimize_limit_reached_{false};
  std::optional<bool> branch_and_bound_override_{};
  bool branch_and_bound_active_{false};
  size_t pruned_branches_{0};
  size_t rule_failure_count_{0};
  TransactionContext* active_txn_{nullptr};
};

void EmitJoinTreeForTest(
    Memo& memo, GroupId root_group, const std::vector<std::string>& rels,
    const std::shared_ptr<join_order::RelDpJoinNode>& root_node,
    const std::vector<join_order::CdcEdge>* cdc_edges = nullptr,
    const std::vector<Expression>* cdc_preds = nullptr);

struct LogicalChildView {
  const LogicalProperties* props{nullptr};
  const std::vector<std::string>* relations{nullptr};
};

// Derives LogicalProperties for a single logical expression (plus optional
// group/scan-level `filter`) from already-derived child views using
// `ctx_memo`'s schemas, unique keys, and ColumnRegistry without allocating a
// scratch Memo.
[[nodiscard]] LogicalProperties DeriveNodeLogicalProperties(
    const Memo& ctx_memo, const std::vector<std::string>& relations,
    const Expression& filter, const LogicalExpression& expr,
    const std::vector<LogicalChildView>& children);

bool IsStrictOnRelations(const Expression& expr,
                         const std::vector<std::string>& relations);

bool ExpressionRejectsNullsOnRelations(
    const Expression& expr, const std::vector<std::string>& relations);

bool ExpressionRejectsNullsOnColumn(const Expression& expr,
                                    const std::string& column_name);

// Full structural equality helpers (fail closed on unknown node tags; check
// Value tags/collations/JSON/vector/Numeric128 raw bits and QueryExpression
// fingerprints).
[[nodiscard]] bool ColumnStructEquals(const Column& a, const Column& b);
[[nodiscard]] bool ExprStructEquals(const Expression& a, const Expression& b);

}  // namespace cascades
}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_CASCADES_HPP
