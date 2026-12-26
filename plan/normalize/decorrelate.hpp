/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP
#define TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP

#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>

#include "expression/expression.hpp"
#include "plan/normalize/logical_tree.hpp"

namespace tinylamb::plan_ir {
class CteRegistry;
}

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
  // Estimated outer domain cardinality / inner cardinality / inner
  // aggregation cost hints (optional; 0 auto-estimates from Memo when
  // available, or disables cost-based injection unless demand_guard or
  // HAVING-empty-group requires D).
  double domain_rows_hint{0.0};
  double inner_rows_hint{0.0};
  double inner_cost_hint{0.0};
  double inner_ndv_hint{0.0};
  bool inner_volatile{false};
  // Optional mutable CTE registry so D-join unnesting can share D across
  // multiple instantiation sites via kCteAnchor/kCteProducer/kCteConsumer.
  plan_ir::CteRegistry* cte_registry{nullptr};
};

// Cost-based check deciding whether inserting a Magic Set semi-join domain
// `D -> inner` beats aggregating the inner input directly. `inner_cost` is the
// aggregation work over `inner_rows` (what the semi-join shrinks to the
// matching share); the magic plan is charged the outer re-scan into
// DISTINCT(D), the D build and one probe per inner row with the physical hash
// weights of cost_model::kDefaultWeights. There is no fixed selectivity cutoff.
[[nodiscard]] bool ShouldUseMagicSetDomain(double domain_rows,
                                           double inner_rows, double inner_cost,
                                           bool inner_volatile = false,
                                           double inner_ndv = 0.0,
                                           double outer_scan_rows = 0.0);

// Decorrelates a single `kApply` node using Neumann (2015/2024/2025)
// D-Join unnesting (uncorrelated apply, D-free fast paths for Selection /
// Projection / Aggregation with full empty-group wrapping / Limit+TopN with
// WITH TIES and LIMIT 0, plus general recursive PushDependentJoin across
// Join, OuterJoin, Semi/Anti, Aggregation, Distinct, Window, Sort, Limit/TopN,
// SetOp, Unnest, and nested kApply with demand_guard and 3VL mark_null_aware).
// Returns true if `node` was rewritten.
[[nodiscard]] bool DecorrelateApplyNode(
    std::unique_ptr<LogicalNode>& node,
    const cascades::Memo* context_memo = nullptr,
    const DecorrelateOptions& options = {});

// Top-down 1-pass decorrelation of all `kApply` nodes inside `root`.
// Returns the number of rewrites applied.
[[nodiscard]] size_t DecorrelateTree(
    std::unique_ptr<LogicalNode>& root,
    const cascades::Memo* context_memo = nullptr,
    const DecorrelateOptions& options = {});

// Rewrites column schema qualifiers matching `rel_map` inside `expr`.
[[nodiscard]] Expression RewriteExprRelsInTree(
    const Expression& expr,
    const std::unordered_map<std::string, std::string>& rel_map);

// Deep-clones `src` while renaming relation aliases per `rel_map` and keeping
// `expr.table` pointing at the original physical/context table key.
[[nodiscard]] std::unique_ptr<LogicalNode> CloneRenamedLogicalNode(
    const LogicalNode& src,
    const std::unordered_map<std::string, std::string>& rel_map);

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_DECORRELATE_HPP
