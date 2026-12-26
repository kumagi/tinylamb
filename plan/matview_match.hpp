/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PLAN_MATVIEW_MATCH_HPP
#define TINYLAMB_PLAN_MATVIEW_MATCH_HPP

#include <cstddef>
#include <vector>

#include "plan/cascades.hpp"
#include "plan/ir/matview_candidate.hpp"

namespace tinylamb {

// Goldstein & Larson (2001) SPJG materialized-view matching over a Cascades
// Memo. Injects costed logical `kScan` (+ compensating filter / unique-key
// back-join / rollup aggregation / projection) alternatives into matching
// `kAggregation`, `kProjection`, `kJoin`, and `kScan` groups so `SearchEngine`
// can consider PK/secondary indexes on the MV and compare MV plans against base
// plans regardless of initial FROM clause order.
// Returns the number of injected alternatives.
size_t InjectMatViewAlternatives(
    cascades::Memo& memo, cascades::GroupId root,
    const std::vector<plan_ir::MatViewCandidate>& candidates,
    cascades::RuleContext& rctx);

// Matches and injects MV alternatives for a single Memo expression (invoked as
// a Cascades transformation rule during `SearchEngine::Optimize` so newly
// enumerated join groups from `join_enumeration` are also matched).
size_t InjectMatViewAlternativesForExpr(
    cascades::Memo& memo, cascades::GroupId gid,
    const cascades::LogicalExpression& le,
    const std::vector<plan_ir::MatViewCandidate>& candidates,
    cascades::RuleContext& rctx);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_MATVIEW_MATCH_HPP
