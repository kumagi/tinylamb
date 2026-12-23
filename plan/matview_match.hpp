/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PLAN_MATVIEW_MATCH_HPP
#define TINYLAMB_PLAN_MATVIEW_MATCH_HPP

#include <cstddef>
#include <vector>

#include "plan/cascades.hpp"
#include "plan/ir/matview_candidate.hpp"

namespace tinylamb {

// Goldstein & Larson (2001) SPJG materialized-view matching over an imported
// Cascades Memo. Injects costed `kDerivedPlan` alternatives into matching
// `kAggregation` groups so `SearchEngine` compares MV scan (+ compensating
// filter / rollup aggregation) directly against the base join/agg plan.
// Returns the number of injected alternatives.
size_t InjectMatViewAlternatives(
    cascades::Memo& memo, cascades::GroupId root,
    const std::vector<plan_ir::MatViewCandidate>& candidates,
    cascades::RuleContext& rctx);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_MATVIEW_MATCH_HPP
