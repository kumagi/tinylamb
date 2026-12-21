/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP
#define TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP

#include <optional>
#include <vector>

#include "common/status_or.hpp"
#include "expression/named_expression.hpp"
#include "expression/scan_access.hpp"
#include "plan/cascades.hpp"

namespace tinylamb {
struct QueryData;

// Default physical implementation rules: scans, joins and the
// root-layer operators read their filter / condition payloads from the memo
// and their catalog data from the explicit RuleContext (D4) instead of a
// thread-local closure.
const cascades::ImplementationRuleSet& DefaultImplementationRules();

// Canonical logical cardinality for a leaf expression (kScan, kValues,
// kDummyScan, kDerivedPlan) resolved before physical alternatives are costed.
[[nodiscard]] std::optional<cascades::GroupCardinality>
EstimateLogicalLeafCardinality(const cascades::Memo& memo,
                               cascades::GroupId group,
                               const cascades::LogicalExpression& expr,
                               const cascades::RuleContext& context);

// Canonical logical cardinality for a join / cross-join expression from its
// children's unified BestPlan cardinalities, resolved before physical
// alternatives are costed so Hash/Merge/Band/NL/BNL share one estimate.
[[nodiscard]] std::optional<cascades::GroupCardinality>
EstimateLogicalJoinCardinality(const cascades::Memo& memo,
                               cascades::GroupId group,
                               const cascades::LogicalExpression& expr,
                               const std::vector<cascades::BestPlan>& children,
                               const cascades::RuleContext& context);

// Exact one-entry MIN/MAX optimization. All other single-table statements
// participate in the same logical and physical rule search as joins.
StatusOr<Plan> OptimizeMinMaxIndex(
    const QueryData& query, const Expression& predicate,
    const std::vector<NamedExpression>& projection_items,
    const cascades::RuleContext& context);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP
