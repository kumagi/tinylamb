/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP
#define TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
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

// Canonical logical cardinality for any LogicalOperator (exhaustive switch,
// delegating leaves to EstimateLogicalLeafCardinality and joins/unary/set-ops
// to the shared Plan::EstimateOutputRows helpers) from its children's unified
// BestPlan cardinalities, resolved before physical alternatives are costed.
[[nodiscard]] std::optional<cascades::GroupCardinality>
EstimateLogicalOperatorCardinality(
    const cascades::Memo& memo, cascades::GroupId group,
    const cascades::LogicalExpression& expr,
    const std::vector<cascades::BestPlan>& children,
    const cascades::RuleContext& context);

// Pre-extracted per-relation sound L_p metadata for subset LpBound queries
// (used by both Cascades GroupCardinality and DPhyp's cardinality callback).
struct LpBoundRelSnap {
  size_t rel_bit{0};
  double base_rows{0.0};
  bool valid{false};
  // Single-column sound norms (keyed by physical column slot).
  struct ColNorm {
    uint16_t slot{0};
    double l1{0.0};
    double l2{0.0};
    double l4{0.0};
    double linf{0.0};
    bool exact_upper{false};
    bool linf_exact_upper{false};
  };
  // Composite-key sound norms (strictly sorted physical column slots).
  struct CompNorm {
    std::vector<uint16_t> slots;
    double l1{0.0};
    double l2{0.0};
    double l4{0.0};
    double linf{0.0};
    bool exact_upper{false};
    bool linf_exact_upper{false};
  };
  std::vector<ColNorm> cols;
  std::vector<CompNorm> comps;
};

struct LpBoundEqSnap {
  uint8_t r1{0};
  uint16_t c1{0};
  uint8_t r2{0};
  uint16_t c2{0};
};

struct LpBoundSnapshot {
  std::vector<LpBoundRelSnap> rels;
  std::vector<LpBoundEqSnap> eqs;
};

[[nodiscard]] std::optional<LpBoundSnapshot> BuildLpBoundSnapshot(
    const cascades::Memo& memo, const std::vector<std::string>& rels,
    const std::vector<Expression>& conj_exprs,
    const cascades::RuleContext& context);

[[nodiscard]] std::optional<double> EvalLpBoundSnapshotSubset(
    const LpBoundSnapshot& snap, const plan_ir::RelBitSet& subset_bits);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_IMPLEMENTATION_RULES_HPP
