/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP
#define TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP

#include <cstddef>
#include <memory>

#include "expression/expression.hpp"
#include "plan/normalize/logical_tree.hpp"

namespace tinylamb::normalize {

struct DecorrelateOptions {
  // Optional predicate guarding which outer rows demand evaluation of the
  // correlated subquery (e.g. `p` in `CASE WHEN p THEN (SELECT ...)`, or
  // `p IS NOT TRUE` in `p OR (SELECT ...)`). When set, the Magic Set domain D
  // is filtered by `demand_guard` before feeding the inner subtree so
  // non-selected arms never raise kSingle >1-row or 1/0 errors.
  Expression demand_guard{};
  // When true on a kMark apply (`IN` / `= ANY`), wrap pulled correlation
  // conjuncts in `IS TRUE` so residual UNKNOWN can only originate from the IN
  // comparison itself.
  bool mark_null_aware{false};
  // When true, allow cost-based Magic Set semi-join domain injection for
  // simple correlated equi-aggregations when |D| << |inner|.
  bool enable_cost_based_magic_sets{true};
  // Estimated outer domain cardinality / inner cardinality / inner compute cost
  // hints (optional; 0 disables cost-based injection unless demand_guard or
  // HAVING-empty-group requires D).
  double domain_rows_hint{0.0};
  double inner_rows_hint{0.0};
  double inner_cost_hint{0.0};
  bool inner_volatile{false};
};

// Cost-based check deciding whether inserting a Magic Set semi-join domain
// `D -> inner` beats evaluating the inner aggregation/scan directly.
[[nodiscard]] bool ShouldUseMagicSetDomain(double domain_rows,
                                           double inner_rows, double inner_cost,
                                           bool inner_volatile = false);

// Decorrelates a single `kApply` node using Neumann-Kemper pushdown rules
// (uncorrelated apply, Selection, Projection, global/grouped Aggregation with
// COUNT-bug COALESCE(cnt, 0), HAVING empty-group Magic Set D, correlated
// Limit/TopN via ROW_NUMBER + ranking_limit, and demand-guarded D for
// CASE/OR error suppression). Returns true if `node` was rewritten.
[[nodiscard]] bool DecorrelateApplyNode(
    std::unique_ptr<LogicalNode>& node,
    const cascades::Memo* context_memo = nullptr,
    const DecorrelateOptions& options = {});

// Recursively decorrelates all `kApply` nodes inside `root`.
// Returns the number of rewrites applied.
[[nodiscard]] size_t DecorrelateTree(
    std::unique_ptr<LogicalNode>& root,
    const cascades::Memo* context_memo = nullptr,
    const DecorrelateOptions& options = {});

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP
