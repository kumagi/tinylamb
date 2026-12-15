/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_CASCADES_HPP
#define TINYLAMB_PLAN_CASCADES_HPP

#include <array>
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
#include <vector>

#include "common/exc_shim.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "plan/plan.hpp"
#include "query/statement.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class TransactionContext;
class Table;
class TableStatistics;
struct QueryData;
}  // namespace tinylamb

namespace tinylamb::cascades {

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
  // Opaque relational IR (outer/semi/anti joins, subqueries and CTEs). The
  // memo can cost/select it while its internal lowering remains specialized.
  kRelational,
  // Pre-optimized derived subquery Plan leaf (e.g. grouped/windowed derived
  // FROM source wrapped in RelationRenamePlan).
  kDerivedPlan,
};

inline constexpr size_t kLogicalOperatorCount =
    static_cast<size_t>(LogicalOperator::kDerivedPlan) + 1U;

// One logical expression inside a memo group. `predicate` carries the
// Selection predicate or the Join condition; `target_list` carries the
// Projection / Aggregation outputs; the limit fields configure kLimit.
// Scans keep their filter on the owning Group (see Group::filter) so every
// alternative of the group stays semantically consistent.
struct LogicalExpression {
  LogicalOperator operation{LogicalOperator::kScan};
  std::vector<GroupId> children{};
  std::string table{};
  std::optional<Expression> predicate{std::nullopt};
  std::vector<NamedExpression> target_list{};
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::vector<Row> values{};
  // Shared immutable row backing for lifted/materialized CTE kValues nodes
  // (avoids per-reference-site deep copies across Memo and ValuesPlan).
  std::shared_ptr<const std::vector<Row>> shared_values{};
  size_t limit_count{0};
  size_t limit_offset{0};
  // Prefix rows already skipped by a lower operator (e.g. window_halo_topn's
  // inner TopN offset), so LimitPlan/TopNPlan skips limit_offset locally
  // while reporting EnforcesLimit(limit_count, limit_offset +
  // prior_limit_offset).
  size_t prior_limit_offset{0};
  // FETCH FIRST ... WITH TIES: the TopN boundary keeps peers of the last
  // row. Carried through costing (TopNPlan::EnforcesLimit is false for ties,
  // so the engine remains the safety net) and ready for the Cascades
  // migration of WITH TIES queries, which still route to the relational
  // engine via SelectStatement::complex_.
  bool with_ties{false};
  // Local outer-join type code for kOuterJoin (0 = LEFT, 1 = RIGHT, 2 = FULL;
  // not a JoinKind enum value).
  uint8_t join_type{0};
  std::shared_ptr<const SelectStatement> relational_statement{};
  Plan derived_plan{};
  Schema output_schema{};

  // Extended payload fields for Window / Grouping / Marker / Assertion:
  std::vector<Expression> partition_by{};
  std::vector<Expression> grouping_sets{};
  std::string unnest_alias{};
  std::string offset_alias{};
  std::string cte_name{};
  TableSampleMethod sample_method{TableSampleMethod::kBernoulli};
  TableSampleUnit sample_unit{TableSampleUnit::kPercent};
  Expression sample_size{};
  std::optional<Expression> sample_seed{};
  bool sample_with_weight{false};
  std::string sample_weight_alias{};
  size_t depth_limit{0};
  std::optional<RecursiveDepthSpec> depth_spec{};

  [[nodiscard]] const std::vector<Row>& ValuesRows() const {
    return shared_values ? *shared_values : values;
  }

  [[nodiscard]] std::string Fingerprint() const;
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

struct LogicalProperties {
  std::vector<std::unordered_set<std::string>> candidate_keys{};
  std::unordered_set<std::string> not_null_columns{};
  std::vector<std::unordered_set<std::string>> equivalence_classes{};
  bool max_1_row{false};
  // Bare-vs-qualified name matching is only sound when a single relation is in
  // scope; multi-relation groups require exact names so t.x and u.x are never
  // conflated through a bare x.
  bool single_relation{false};

  [[nodiscard]] bool IsUniqueOn(
      const std::unordered_set<std::string>& columns) const;
  [[nodiscard]] bool HasKey(const std::string& column) const;
  [[nodiscard]] bool IsNotNull(const std::string& column) const;
  [[nodiscard]] bool AreEqual(const std::string& col_a,
                              const std::string& col_b) const;
};

struct Group {
  GroupId id{kInvalidGroup};
  std::vector<std::string> relations{};
  LogicalExpressionList expressions{};
  // Single-relation conjuncts of the query predicate, applied by every scan
  // implementation of this group (D1: the group, not the expression, owns the
  // scan filter so all alternatives filter identically).
  Expression filter{};
  // Bitset over the memo-wide relation index (join-graph metadata; not
  // design.md D5).
  uint64_t relation_mask{0};
  // Non-empty for derived root-layer groups (Selection/Projection/
  // Aggregation/Limit chains); distinguishes groups that share a relation set.
  std::string tag{};
  // Probe-side join keys a dynamic ("shared information passing") filter can be
  // built over, recorded by the `dynamic_filter_pushdown_join` rule. Purely
  // logical: it says WHICH columns carry the join key, never which filter
  // shape the executor should build. The derived group's tag fingerprints the
  // key set, so this vector is always consistent with the group identity.
  std::vector<ColumnName> dynamic_filter_keys{};
  // Probe-side join keys whose distinct values bound the build side of a
  // semi/anti join, recorded by the `semi_reduction_pushdown_semi_join` /
  // `semi_reduction_pushdown_anti_join` rules. Like `dynamic_filter_keys` this
  // is purely logical: it names WHICH columns carry the join key, never how
  // the executor should shrink the hash build.
  std::vector<ColumnName> semi_reduction_probe_keys{};
  bool sample_barrier{false};
  // True when the Selections in this group carry a predicate that holds for
  // only ONE branch of a set operation (an or_to_union partition, a filter
  // pushed past a set operation) or was derived from such a predicate.  Such
  // a predicate must never be merged into the shared single-relation scan
  // groups: other branches read the same scans and need their rows.
  bool branch_local{false};
  LogicalProperties logical_properties{};
  std::optional<size_t> logical_properties_expression_count{};
  bool logical_properties_stale{true};
  std::vector<GroupId> logical_property_dependents{};
  // Intrusive prefix-hash index over `expressions` (hash of operation + table
  // + children) so Memo::AddExpression deduplicates in O(1) expected time.
  std::unordered_map<uint64_t, size_t> expr_bucket_head{};
  std::vector<size_t> expr_bucket_next{};
};

// A WHERE conjunct together with the relations it touches (D5).
struct ConjunctInfo {
  Expression conjunct;
  std::vector<std::string> relations;
};

class Memo {
 public:
  // Default per-group expression bound; overriding it is meant for
  // tests that need to hit the cap quickly.
  static constexpr size_t kDefaultExpressionCap = 4096;

  explicit Memo(size_t expression_cap = kDefaultExpressionCap)
      : expression_cap_(expression_cap) {}

  [[nodiscard]] StatusOr<GroupId> TryBuild(
      const std::vector<std::string>& relations);
  [[nodiscard]] StatusOr<GroupId> TryBuild(
      const std::vector<std::string>& relations,
      const std::vector<ConjunctInfo>& conjuncts);
  // Throwing wrapper retained for callers using the throwing API.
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
  // Root-layer groups for Selection/Projection/Aggregation/Limit chains. They
  // share the relation set with their child group but carry a distinct tag so
  // group keys stay unique (D1).
  GroupId EnsureDerivedGroup(const std::vector<std::string>& relations,
                             std::string_view tag);
  [[nodiscard]] StatusOr<bool> TryAddExpression(GroupId group,
                                                LogicalExpression expression);
  bool AddExpression(GroupId group, LogicalExpression expression);

  [[nodiscard]] StatusOr<const Group*> TryGet(GroupId group) const;
  [[nodiscard]] StatusOr<Group*> TryGet(GroupId group);
  [[nodiscard]] const Group& Get(GroupId group) const;
  [[nodiscard]] Group& Get(GroupId group);
  [[nodiscard]] size_t GroupCount() const { return groups_.size(); }
  [[nodiscard]] size_t RelationCount() const { return relation_index_.size(); }
  [[nodiscard]] size_t ExpressionCount(GroupId group) const;

  // Constructs a Join expression whose condition payload is the canonical set
  // of stored conjuncts for this (left, right) split: every conjunct covered
  // by the union but by neither side. All default join rules must create
  // joins through this helper; it guarantees each conjunct is applied exactly
  // once on every root-to-leaf path.
  [[nodiscard]] LogicalExpression NewJoin(
      GroupId left, GroupId right,
      const Expression& inherited_condition = {}) const;
  // Constructs an outer-join expression with an explicit ON predicate and
  // join-type payload (0 = LEFT, 1 = RIGHT, 2 = FULL). Unlike NewJoin the ON
  // condition is supplied by the caller: WHERE conjuncts must never be folded
  // into it (for a LEFT join they filter after NULL padding, while ON filters
  // before it). All outer-join lowering must go through this helper so the
  // preserved/null-supplying orientation stays explicit at every call site.
  [[nodiscard]] static LogicalExpression NewOuterJoin(GroupId left,
                                                      GroupId right,
                                                      Expression on_condition,
                                                      uint8_t join_type);
  // Merges `predicate` into a single-relation group's scan filter (used by
  // pushdown rules); idempotent through conjunct canonicalization.
  bool MergeScanFilter(GroupId group, const Expression& predicate);

  // D5 connectivity: true when some stored conjunct crosses the cut between
  // `left_mask` and its complement within `within_mask`.
  [[nodiscard]] bool CutConnected(uint64_t left_mask,
                                  uint64_t within_mask) const;
  // Nodes in `within` that share a conjunct with `subset` (hyperedges count
  // as cliques). Used by join enumeration to test induced connectivity.
  [[nodiscard]] uint64_t NeighborBits(uint64_t subset, uint64_t within) const;
  // True when the conjuncts induced by `within` connect every relation in it.
  [[nodiscard]] bool InducedSubgraphConnected(uint64_t within) const;
  // Join enumeration partitions a group once. The first call wins.
  bool ClaimJoinEnumeration(GroupId group);
  [[nodiscard]] bool JoinEnumerationClaimed(GroupId group) const {
    return group < join_enumerated_.size() && join_enumerated_[group] != 0;
  }
  [[nodiscard]] bool HasConjuncts() const { return !conjuncts_.empty(); }
  [[nodiscard]] bool JoinGraphDisconnected() const;
  [[nodiscard]] bool JoinGraphConnected() const;
  [[nodiscard]] bool HasColumnEqualityConjunct() const;

  // Snapshot-proven 1:1 joins. The optimizer records a
  // directed pair (outer, inner) when every non-NULL outer join key is
  // observed, in the planning snapshot, to be present in the inner UNIQUE
  // key: each outer row then matches exactly one inner row. Logical rules
  // may only *read* this set (the snapshot I/O lives in optimizer.cpp);
  // a declared FOREIGN KEY is the scan-free equivalent checked by the rule
  // itself. Keys are relation identities (alias when given).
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

  // Bitset of `relations` over the memo-wide relation index.
  [[nodiscard]] StatusOr<uint64_t> TryRelationMask(
      const std::vector<std::string>& relations) const;
  [[nodiscard]] uint64_t RelationMask(
      const std::vector<std::string>& relations) const;

  // True when every named relation is registered in the memo's join graph.
  [[nodiscard]] bool ContainsRelation(
      const std::vector<std::string>& relations) const;

  // Groups that received new expressions since the last drain; the search
  // engine re-enqueues them.
  std::vector<GroupId> DrainTouchedGroups();
  // Expression cap exceeded: exploration degrades gracefully by keeping the
  // expressions discovered so far (documented degradation path).
  [[nodiscard]] bool Degraded() const { return degraded_; }
  [[nodiscard]] size_t Revision() const { return revision_; }

  // Provide table schemas so Scan expressions carry output_schema for
  // constraint-based optimization rules.
  void SetTableSchemas(std::unordered_map<std::string, Schema> schemas) {
    table_schemas_ = std::move(schemas);
    RefreshLogicalProperties();
  }
  [[nodiscard]] const std::unordered_map<std::string, Schema>& GetTableSchemas()
      const {
    return table_schemas_;
  }

  // Filtered base cardinalities, populated before Build. They guide only
  // the bounded large-join seed; they are never correctness proofs.
  void SetRelationRows(std::unordered_map<std::string, double> rows) {
    relation_rows_ = std::move(rows);
  }
  [[nodiscard]] double RelationRows(const std::string& relation) const {
    const auto found = relation_rows_.find(relation);
    return found == relation_rows_.end() ? 1.0 : found->second;
  }

  void Dump(std::ostream& out) const;

  // Conjuncts whose touched relations are exactly this group's relation.
  [[nodiscard]] Expression ScanFilterFor(const Group& group) const;
  [[nodiscard]] Expression JoinConditionFor(const Group& left,
                                            const Group& right) const;

  void DeriveLogicalProperties(GroupId group);

 private:
  void RefreshLogicalProperties();
  void InvalidateLogicalPropertyDependents(GroupId group);

  [[nodiscard]] static std::string GroupKey(
      const std::vector<std::string>& relations);

  std::deque<Group> groups_;
  std::unordered_map<std::string, GroupId> groups_by_key_;
  std::unordered_map<std::string, size_t> relation_index_;
  std::vector<Expression> conjuncts_;
  // In-graph relation endpoints only. Connectivity queries use this mask so
  // a conjunct with an outside (root-only) reference cannot fake edges
  // between every pair of relations.
  std::vector<uint64_t> conjunct_masks_;
  // Parallel flag: the conjunct references something outside the join graph
  // and must stay at the root selection. It is never pushed into a scan or
  // join condition and never contributes to join-graph connectivity.
  std::vector<uint8_t> conjunct_root_only_;
  std::vector<GroupId> touched_groups_;
  std::unordered_map<std::string, Schema> table_schemas_;
  std::unordered_set<std::string> proven_one_to_one_;
  bool has_snapshot_proof_{false};
  std::unordered_map<std::string, double> relation_rows_;
  // Parallel to groups_: 1 after join_enumeration has partitioned that group.
  std::vector<uint8_t> join_enumerated_;
  const size_t expression_cap_;
  size_t revision_{0};
  bool degraded_{false};
};

using Bindings = std::unordered_map<std::string, GroupId>;

// Relational rule patterns intentionally refer only to logical operators and
// child groups. They do not include Plan, Executor, catalog, or cost classes.
struct PayloadConstraint {
  // The matched expression must carry a predicate (Selection / Join with a
  // condition).
  bool requires_predicate{false};
  // The predicate's touched relations must be a subset of the relations of
  // this child group. Qualified column names are resolved against the child's
  // relation set; unqualified names cannot be proven to belong to the child
  // and therefore fail the constraint (strict interpretation).
  std::optional<size_t> predicate_within_child;
  // The matched OuterJoin must carry this join type (0 = LEFT, 1 = RIGHT,
  // 2 = FULL). Unset matches any type. Lets pushdown rules constrain the
  // null-supplying side in the pattern instead of re-checking join_type in
  // every transform lambda.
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
  // Root operator this pattern can match; empty for Pattern::Any(), which is
  // deliberately open to every operator. Rules use it to prefill their target
  // set when no explicit target was declared.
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
inline Pattern Any(std::string capture = {}) {
  return Pattern::Any(std::move(capture));
}
inline Pattern Scan(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kScan, {}, std::move(capture));
}
inline Pattern Join(Pattern left = Any(), Pattern right = Any(),
                    std::string capture = {}) {
  std::vector<Pattern> children;
  children.push_back(std::move(left));
  children.push_back(std::move(right));
  return Pattern::Op(LogicalOperator::kJoin, std::move(children),
                     std::move(capture));
}
inline Pattern OuterJoin(Pattern left = Any(), Pattern right = Any(),
                         std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kOuterJoin,
                     {std::move(left), std::move(right)}, std::move(capture));
}
// Outer joins constrained by null-supplying side (P0): the type gate lives in
// the pattern so rules over non-null-preserving (LEFT) vs null-preserving
// sides cannot silently mix them up. join_type encoding: 0 = LEFT,
// 1 = RIGHT, 2 = FULL.
inline Pattern LeftOuterJoin(Pattern left = Any(), Pattern right = Any(),
                             std::string capture = {}) {
  PayloadConstraint payload;
  payload.outer_join_type = 0;
  return Pattern::Op(LogicalOperator::kOuterJoin,
                     {std::move(left), std::move(right)}, std::move(capture),
                     payload);
}
inline Pattern RightOuterJoin(Pattern left = Any(), Pattern right = Any(),
                              std::string capture = {}) {
  PayloadConstraint payload;
  payload.outer_join_type = 1;
  return Pattern::Op(LogicalOperator::kOuterJoin,
                     {std::move(left), std::move(right)}, std::move(capture),
                     payload);
}
inline Pattern FullOuterJoin(Pattern left = Any(), Pattern right = Any(),
                             std::string capture = {}) {
  PayloadConstraint payload;
  payload.outer_join_type = 2;
  return Pattern::Op(LogicalOperator::kOuterJoin,
                     {std::move(left), std::move(right)}, std::move(capture),
                     payload);
}
inline Pattern CrossJoin(Pattern left = Any(), Pattern right = Any(),
                         std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kCrossJoin,
                     {std::move(left), std::move(right)}, std::move(capture));
}
inline Pattern SemiJoin(Pattern left = Any(), Pattern right = Any(),
                        std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kSemiJoin,
                     {std::move(left), std::move(right)}, std::move(capture));
}
inline Pattern AntiJoin(Pattern left = Any(), Pattern right = Any(),
                        std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kAntiJoin,
                     {std::move(left), std::move(right)}, std::move(capture));
}
// Matches any Selection regardless of predicate content.
inline Pattern Selection(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kSelection, {std::move(child)},
                     std::move(capture));
}
// Matches a Selection whose predicate only touches the relations of child
// group `predicate_within_child`.
inline Pattern SelectionWithin(size_t predicate_within_child,
                               Pattern child = Any(),
                               std::string capture = {}) {
  PayloadConstraint payload;
  payload.requires_predicate = true;
  payload.predicate_within_child = predicate_within_child;
  return Pattern::Op(LogicalOperator::kSelection, {std::move(child)},
                     std::move(capture), payload);
}
inline Pattern Projection(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kProjection, {std::move(child)},
                     std::move(capture));
}
inline Pattern Aggregation(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kAggregation, {std::move(child)},
                     std::move(capture));
}
inline Pattern Sort(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kSort, {std::move(child)},
                     std::move(capture));
}
inline Pattern TopN(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kTopN, {std::move(child)},
                     std::move(capture));
}
inline Pattern Values(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kValues, {}, std::move(capture));
}
inline Pattern DummyScan(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kDummyScan, {}, std::move(capture));
}
inline Pattern Distinct(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kDistinct, {std::move(child)},
                     std::move(capture));
}

// Set operations intentionally accept any arity; the SQL surface commonly
// represents a chain as a single n-ary logical expression.
inline Pattern Union(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kUnion, {}, std::move(capture));
}
inline Pattern UnionAll(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kUnionAll, {}, std::move(capture));
}
inline Pattern Intersect(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kIntersect, {}, std::move(capture));
}
inline Pattern IntersectAll(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kIntersectAll, {}, std::move(capture));
}
inline Pattern Except(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kExcept, {}, std::move(capture));
}
inline Pattern ExceptAll(std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kExceptAll, {}, std::move(capture));
}
inline Pattern Empty(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kEmpty, {std::move(child)},
                     std::move(capture));
}
inline Pattern Limit(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kLimit, {std::move(child)},
                     std::move(capture));
}

inline Pattern Window(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kWindow, {std::move(child)},
                     std::move(capture));
}
inline Pattern Unnest(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kUnnest, {std::move(child)},
                     std::move(capture));
}

inline Pattern RecursiveCte(Pattern anchor = Any(), Pattern recursive = Any(),
                            std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kRecursiveCte,
                     {std::move(anchor), std::move(recursive)},
                     std::move(capture));
}

inline Pattern UnaryApply(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kApply, {std::move(child)},
                     std::move(capture));
}
inline Pattern Apply(Pattern left = Any(), Pattern right = Any(),
                     std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kApply,
                     {std::move(left), std::move(right)}, std::move(capture));
}

inline Pattern Sample(Pattern child = Any(), std::string capture = {}) {
  return Pattern::Op(LogicalOperator::kSample, {std::move(child)},
                     std::move(capture));
}

}  // namespace dsl

class Rule {
 public:
  using Transform = std::function<void(const Bindings&, Memo&, GroupId,
                                       const LogicalExpression&)>;

  // `target` is an applicability hint: the rule never matches
  // expressions of other operator kinds, so join rules skip Scan/Selection
  // nodes without running their patterns.
  Rule(std::string name, Pattern pattern, Transform transform,
       std::optional<LogicalOperator> target = std::nullopt)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        transform_(std::move(transform)) {
    if (target) {
      targets_.push_back(*target);
    } else if (auto root = pattern_.RootOperation()) {
      // A concrete root pattern can only ever match this operator, so let the
      // worklist prefilter on it instead of trying the rule on every node.
      // Pattern::Any() has no root and keeps the historical "all operators"
      // behavior; rules acting on several roots declare the full set.
      targets_.push_back(*root);
    }
  }

  // Rules whose body acts on several root operator kinds (e.g. one
  // INTERSECT/EXCEPT shape each) declare the full set so the worklist can
  // prefilter every other expression without invoking the pattern.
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

// Explicit, immutable-per-search context handed to implementation rules
// (D4). Replaces the former thread-local closure: no mutable shared state,
// reentrant on one thread, safe under concurrent queries.
struct RuleContext {
  TransactionContext* transaction{nullptr};
  const QueryData* query{nullptr};
  std::unordered_map<std::string, std::shared_ptr<Table>> tables;
  std::unordered_map<std::string, std::shared_ptr<TableStatistics>> statistics;
  // Required columns per relation, flowing into scan implementation rules.
  // The optimizer computes them once from the whole query.
  std::unordered_map<std::string, std::vector<NamedExpression>>
      scan_projections;
  const ImplementationRuleSet* implementation_rules{nullptr};
  // Deterministic per-operator memory budget (B_op, ADR-0004 D2) derived at
  // query planning start from ProcessMemoryBudget / QueryMemoryCoordinator.
  // Zero means "unspecified" (direct unit tests keep the 64 MiB default).
  size_t operator_memory_budget_bytes{0};

  static const RuleContext& Empty();
};

enum class AccessMethod : uint8_t { kAny, kPreferIndex };

struct PhysicalProperties {
  bool require_row_position{false};
  bool wait_for_write_intent{true};
  std::vector<ColumnName> ordering;
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::string collation{};
  // Upper bound on interesting output rows (OFFSET + LIMIT) when the required
  // ordering is delivered; enables Top-K costing on ordered scans.
  size_t limit_hint{std::numeric_limits<size_t>::max()};
  AccessMethod access_method{AccessMethod::kAny};
  bool distinct{false};

  [[nodiscard]] std::string Key() const;
  bool operator==(const PhysicalProperties&) const = default;
};

// Whether `plan`'s delivered ordering may stand in for the ordering
// `required` asks for. The required property states the collation its
// consumer compares under (PhysicalProperties::collation; "" is the engine
// default, binary byte order), and a plan only satisfies a requirement stated
// under the collation it was actually produced under: under 'und:ci' 'a'
// sorts before 'B' while under binary 'B' sorts before 'a', so the two orders
// are not interchangeable even though they agree on every ASCII pair that
// differs only in case. Scan and index orders carry the engine default, so a
// collated ORDER BY never folds into a stored order.
[[nodiscard]] bool SatisfiesOrderingCollation(
    const Plan& plan, const PhysicalProperties& required);

enum class OperatorCostKind : uint8_t { kHashJoin, kSort };

// Per-equality-key selectivities (each 1/max(NDV)) combined when the catalog
// has no cross-column NDV. A single key returns that selectivity. Further
// keys use exponential backoff (most selective in full, then square root,
// fourth root, ...), between the max-NDV model and full independence.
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

// Estimates per-row memory footprint in bytes from the schema's column types
// (handling VARCHAR/BYTES/ARRAY/STRUCT/VECTOR widths) with a lower floor.
[[nodiscard]] size_t EstimateSchemaRowBytes(const Schema& schema,
                                            size_t floor_bytes = 64);

// Resolves the effective per-operator memory budget from RuleContext (or
// falls back to `default_bytes` when RuleContext leaves it unset).
[[nodiscard]] inline size_t EffectiveOperatorMemoryBudgetBytes(
    const RuleContext& context, size_t default_bytes) noexcept {
  return context.operator_memory_budget_bytes > 0
             ? context.operator_memory_budget_bytes
             : default_bytes;
}

// Resolves the effective per-row byte width for memory capacity planning:
// uses schema-derived column widths whenever B_op is wired from the optimizer,
// and keeps `default_row_bytes` for direct RuleContext::Empty() shape tests.
[[nodiscard]] inline size_t EffectiveEstimatedRowBytes(
    const RuleContext& context, const Schema& schema,
    size_t default_row_bytes = 64) {
  return context.operator_memory_budget_bytes > 0
             ? EstimateSchemaRowBytes(schema, default_row_bytes)
             : default_row_bytes;
}

// Builds a cascades::MemoryBudget pairing the effective B_op from `context`
// with the schema-derived row width.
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

// Deterministic per-operator planner budget B_op derived from
// ProcessMemoryBudget / QueryMemoryCoordinator without reading transient
// Used().
[[nodiscard]] size_t DefaultPlannerOperatorMemoryBudgetBytes() noexcept;

struct PlanAlternative {
  Plan plan;
  double local_cost{0};
  // Estimated output rows of this alternative; parents combine it
  // into join cardinalities and sort penalties.
  double estimated_rows{0};
  // When set, overrides the default sum of child group costs (e.g., IndexJoin
  // and LateMaterializationJoin bypass child[1], and Limit(Sort->TopN)
  // replaces Sort's child cost).
  std::optional<double> child_cost_override{};
  std::string rule_name{};
  PhysicalProperties required_properties{};
  PhysicalProperties provided_properties{};
};

void AttachPlanExplainInfo(PlanAlternative& alternative,
                           const PhysicalProperties& required,
                           const RuleContext& context);

class ImplementationRule {
 public:
  using Implement = std::function<std::vector<PlanAlternative>(
      GroupId, const Memo&, const Bindings&, const LogicalExpression&,
      const std::vector<struct BestPlan>&, const PhysicalProperties&,
      const RuleContext&)>;

  ImplementationRule(std::string name, Pattern pattern, Implement implement,
                     std::optional<LogicalOperator> target = std::nullopt)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        implement_(std::move(implement)),
        target_(target) {}

  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] bool MayApply(LogicalOperator operation) const {
    return !target_ || *target_ == operation;
  }
  [[nodiscard]] std::vector<PlanAlternative> Apply(
      const Memo& memo, GroupId group, const LogicalExpression& expression,
      const std::vector<struct BestPlan>& children,
      const PhysicalProperties& properties, const RuleContext& context) const;

 private:
  std::string name_;
  Pattern pattern_;
  Implement implement_;
  std::optional<LogicalOperator> target_;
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

  void Explore(GroupId root);
  // Caps logical rule applications during Explore (0 = unlimited). See
  // OptimizerOptions::search_step_budget.
  void SetStepBudget(size_t budget) { step_budget_ = budget; }
  [[nodiscard]] bool BudgetExhausted() const { return budget_exhausted_; }
  [[nodiscard]] bool ExploreLimitReached() const {
    return explore_limit_reached_;
  }
  // Caps recursive OptimizeGroupImpl evaluations (0 = use default cap).
  void SetOptimizeStepLimit(size_t limit) { optimize_step_limit_ = limit; }
  [[nodiscard]] bool OptimizeLimitReached() const {
    return optimize_limit_reached_;
  }
  // Controls exact upper-bound branch-and-bound pruning during OptimizeGroup
  // (enabled by default for ImplementationRuleSet; toggleable for parity
  // tests).
  void SetBranchAndBoundForTest(bool enabled) {
    branch_and_bound_override_ = enabled;
  }
  [[nodiscard]] size_t PrunedBranches() const { return pruned_branches_; }
  [[nodiscard]] size_t OptimizeSteps() const { return optimize_steps_; }
  // Number of transformation rules that threw and were contained during the
  // last Explore(); a non-zero value means some alternatives were skipped.
  [[nodiscard]] size_t RuleFailureCount() const { return rule_failure_count_; }
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const Implement& implement, const RuleContext& context);
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const ImplementationRuleSet& implementation_rules,
      const RuleContext& context);
  // Legacy overload without a context (empty RuleContext).
  [[nodiscard]] std::optional<BestPlan> Optimize(
      GroupId root, const PhysicalProperties& properties,
      const ImplementationRuleSet& implementation_rules);

  [[nodiscard]] const Memo& GetMemo() const { return memo_; }
  [[nodiscard]] Memo& GetMemo() { return memo_; }
  // Names of logical rules that added at least one memo alternative during
  // exploration (EXPLAIN / dump_memo diagnostics).
  [[nodiscard]] const std::unordered_set<std::string>& AppliedRuleNames()
      const {
    return applied_rules_;
  }

  // D2: per-operator derivation of child requirements. Only operators that
  // preserve row position or ordering forward those requirements; joins and
  // aggregations drop them.
  [[nodiscard]] static std::vector<PhysicalProperties> RequiredChildProperties(
      const LogicalExpression& expression, const PhysicalProperties& required);

 private:
  struct MemoizedBest {
    bool exact{false};
    double failed_lower_bound{0.0};
    std::optional<BestPlan> best;
  };

  void ExploreGroup(GroupId group, const std::function<void(GroupId)>& enqueue,
                    const std::unordered_set<GroupId>* dirty_children);
  [[nodiscard]] std::optional<BestPlan> OptimizeGroup(
      GroupId group, const PhysicalProperties& properties,
      const Implement& implement, const RuleContext& context);
  [[nodiscard]] std::optional<BestPlan> OptimizeGroupImpl(
      GroupId group, const PhysicalProperties& properties,
      const Implement& implement, const RuleContext& context,
      double upper_bound, bool is_root, bool* hit_cycle, bool* pruned);

  Memo memo_;
  const RuleSet* rules_;
  std::unordered_map<GroupId, size_t> next_expression_;
  std::unordered_map<GroupId, std::unordered_set<GroupId>> dirty_children_;
  std::unordered_map<std::string, MemoizedBest> best_;
  std::unordered_set<std::string> applied_rules_;
  std::unordered_set<std::string> optimizing_;
  // Diagnostics: per-rule application counts, dumped from Explore() when
  // TINYLAMB_RULE_STATS is set (planning-cost attribution only).
  std::unordered_map<std::string, size_t> rule_attempt_counts_;
  // Temporary profiling (TINYLAMB_RULE_STATS=1): nanoseconds per rule name.
  std::unordered_map<std::string, uint64_t> rule_attempt_nanos_;
  bool rule_stats_{false};
  size_t step_budget_{0};
  size_t steps_{0};
  bool budget_exhausted_{false};
  bool explore_limit_reached_{false};
  size_t optimize_step_limit_{0};
  size_t optimize_steps_{0};
  bool optimize_limit_reached_{false};
  std::optional<bool> branch_and_bound_override_{};
  bool branch_and_bound_active_{false};
  size_t pruned_branches_{0};
  size_t rule_failure_count_{0};
};

bool IsStrictOnRelations(const Expression& expr,
                         const std::vector<std::string>& relations);

bool ExpressionRejectsNullsOnRelations(
    const Expression& expr, const std::vector<std::string>& relations);

bool IsStrictOnColumn(const Expression& expr, const std::string& column_name);

bool ExpressionRejectsNullsOnColumn(const Expression& expr,
                                    const std::string& column_name);

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_CASCADES_HPP
