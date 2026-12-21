/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JOIN_REDUCTION_HPP
#define TINYLAMB_JOIN_REDUCTION_HPP

namespace tinylamb {

class SelectStatement;
class TransactionContext;

// Null-rejecting WHERE conjuncts (or null-rejecting HAVING conjuncts when
// every aggregate is a non-COUNT(*) strict fold over the padded side) make the
// NULL-padded rows of an outer join unreachable, so the outer join can be
// planned as a narrower join (§7.5, Lean Theorem 4-3). kLeft becomes kInner
// when the right side is null-rejected and kRight when the left/prefix side
// is. kFull drops only the rejected side's unmatched rows: rejecting the
// prefix yields kLeft, rejecting the right side yields kRight, and both yield
// kInner. Parenthesized join groups cascade: an inner group sees the enclosing
// filters and its ON, a null-supplying LEFT group only its ON, a preserved
// RIGHT group only the enclosing filters, and a FULL group neither. Returns
// true when any join kind changed.
bool ReduceOuterJoins(SelectStatement* statement,
                      TransactionContext* ctx = nullptr);

// Drops unused LEFT JOIN sources without requiring UNIQUE/PK when the query's
// output is multiplicity-insensitive (SELECT DISTINCT without aggregates, or
// solely multiplicity-insensitive aggregates; Lean Theorem 3-4).
bool EliminateUnusedOuterJoinsForIdempotentResult(SelectStatement* select,
                                                  TransactionContext& ctx);

// Pulls INNER/CROSS joins ahead of preceding LEFT JOINs when the inner join's
// ON predicate does not reference the LEFT JOIN's null-supplying relation
// (Lean: UnionAndJoinRewrites.lean
// outer_join_intervening_inner_to_antijoin_sound).
bool PullInnerJoinsBeforeLeftJoins(SelectStatement* select,
                                   TransactionContext& ctx);

// Factors common conjuncts across OR branches, pushes per-table disjunctive
// envelopes into preserved prefix sources, and synthesizes INT64 / DOUBLE /
// DATE bounding-hull predicates across disjunctive branches (Lean:
// JoinAndAggregatePushdown.lean kleene_common_conjunct_factor_or_sound,
// disjunctive_join_envelope_pushdown_sound,
// interval_hull_of_disjuncts_sound,
// envelope_missing_branch_pred_drops_rows_bug).
bool FactorAndEnvelopeDisjunctiveWhere(SelectStatement* select,
                                       TransactionContext& ctx);

// Synthesizes missing pairwise equijoins across 3+-relation equality classes
// so dimensions can join before large fact tables (Lean:
// JoinAndAggregatePushdown.lean equijoin_transitive_closure_sound).
bool SynthesizeTransitiveEquijoins(SelectStatement* select,
                                   TransactionContext& ctx);

// Decorrelates strict comparisons against correlated `SUM`/`AVG`/`MIN`/`MAX`
// scalar subqueries into INNER JOINs over grouped derived tables, strictly
// rejecting `COUNT` and `COALESCE` (Lean: JoinAndAggregatePushdown.lean
// correlated_gt_sum_decorrelate_to_inner_join_sound,
// correlated_gt_count_demotes_to_inner_join_bug).
// ARRAY expressions use a left join to preserve missing and NULL keys.
bool DecorrelateGroupedSubqueries(SelectStatement* select,
                                  TransactionContext& ctx);

// Factors common conjuncts inside correlated scalar `COUNT(*)` subqueries and
// rewrites top-level WHERE `(SELECT COUNT(*) FROM S WHERE inner_k = outer_k
// AND P) > 0` (and `>= 1`) into `outer_k IN (SELECT inner_k FROM S WHERE P AND
// inner_k IS NOT NULL)` (Lean: PredicateAndRelationalLowering.lean
// kleene_and_or_distrib_left_sound,
// correlated_count_gt_zero_to_in_subquery_sound,
// trap_correlated_count_eq_zero_not_in_null_outer_unsound).
bool RewriteCorrelatedPositiveCountToInSubquery(SelectStatement* select,
                                                TransactionContext& ctx);

// Rewrites top-level WHERE disjunctions of correlated positive `EXISTS`
// subqueries sharing the same outer equijoin key into an INNER JOIN against
// a deduplicated UNION derived table.
bool DecorrelateDisjunctiveExistsToDerivedJoin(SelectStatement* select,
                                               TransactionContext& ctx);

// Distributes selective dimension joins over UNION ALL derived tables so each
// branch can join and filter before union concatenation.
bool RewriteDistributeJoinOverUnionAll(SelectStatement* stmt,
                                       TransactionContext& ctx);

// Distributes GROUP BY (and Top-N) directly into UNION ALL branches without
// outer re-aggregation when a grouping column projects pairwise-distinct
// non-NULL constants across branches (Lean: UnionAndJoinRewrites.lean
// disjoint_union_group_by_bypass_sound, agg_union_null_tag_collision_bug).
// Literal-specialized: caller must disarm compiled-plan caching when true.
bool BypassDisjointUnionGroupBy(SelectStatement* select);

}  // namespace tinylamb

#endif  // TINYLAMB_JOIN_REDUCTION_HPP
