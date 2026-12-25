/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_JOIN_REDUCTION_HPP
#define TINYLAMB_JOIN_REDUCTION_HPP

namespace tinylamb {

class SelectStatement;
class TransactionContext;

// Factors common conjuncts across OR branches, pushes per-table disjunctive
// envelopes into preserved prefix sources, and synthesizes INT64 / DOUBLE /
// DATE bounding-hull predicates across disjunctive branches (Lean:
// JoinAndAggregatePushdown.lean kleene_common_conjunct_factor_or_sound,
// disjunctive_join_envelope_pushdown_sound,
// interval_hull_of_disjuncts_sound,
// envelope_missing_branch_pred_drops_rows_bug).
bool FactorAndEnvelopeDisjunctiveWhere(SelectStatement* select,
                                       TransactionContext& ctx);

// Lifts correlated ARRAY(SELECT ...) subqueries into a LEFT JOIN over
// ARRAY_AGG to preserve missing and NULL keys
// (docs/ir/73-execution-contract.md).
bool LiftArraySubqueries(SelectStatement* select, TransactionContext& ctx);

// Distributes selective dimension joins over UNION ALL derived tables so each
// branch can join and filter before union concatenation.
bool RewriteDistributeJoinOverUnionAll(SelectStatement* stmt,
                                       TransactionContext& ctx);

}  // namespace tinylamb

#endif  // TINYLAMB_JOIN_REDUCTION_HPP
