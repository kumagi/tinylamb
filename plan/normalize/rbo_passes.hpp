/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP
#define TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP

#include <cstddef>
#include <functional>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/status_or.hpp"
#include "expression/expression.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/pass_manager.hpp"

namespace tinylamb::plan_ir {
class CteRegistry;
}

namespace tinylamb::normalize {

struct RboOptions {
  // When true (TABLESAMPLE queries), disables passes that bypass
  // sample_barrier, fold empty joins/set-ops, or assume unsampled 1:1
  // containment.
  bool sample_safe{false};
  // Optional pass names to skip (e.g. for differential testing / fuzzing).
  std::unordered_set<std::string> disabled_passes{};
  size_t max_rounds{8};
  // Optional mutable CTE registry so decorrelation can share D across multiple
  // instantiation sites via kCteAnchor/kCteProducer/kCteConsumer.
  plan_ir::CteRegistry* cte_registry{nullptr};
  // Optional callback proving single-column inclusion `child.col ⊆ parent.col`
  // (with non-null child values and unique parent key) from the active
  // transaction snapshot when no enforced catalog FK is declared.
  std::function<bool(const std::string& child_rel, const std::string& child_col,
                     const std::string& parent_rel,
                     const std::string& parent_col)>
      snapshot_fk_proof{};
};

// Canonical ordered list of Stage 1b LogicalTree RBO pass names.
[[nodiscard]] const std::vector<std::string>& DefaultLogicalRboPassNames();

// Builds the deterministic Stage 1b PassManager<LogicalTree> with
// VerifyLogicalTree installed as the post-mutation verifier.
[[nodiscard]] PassManager<LogicalTree> BuildLogicalTreePassManager(
    const RboOptions& options = {});

// Runs Stage 1b RBO passes to a fixed point (bounded by options.max_rounds).
[[nodiscard]] StatusOr<std::vector<PassStats>> NormalizeLogicalTree(
    LogicalTree& tree, const RboOptions& options = {});

struct NormalizedMemoRoot {
  cascades::GroupId root{cascades::kInvalidGroup};
  std::vector<PassStats> stats{};
  size_t total_rewrites{0};
};

// Convenience bridge for callers that already assembled an unexplored Memo
// (e.g. the SQL UNNEST path): exports `root`, runs NormalizeLogicalTree, and
// imports the normalized tree back into `memo` only if at least one rewrite
// fired (returning `root` unchanged otherwise).
[[nodiscard]] StatusOr<NormalizedMemoRoot> NormalizeMemoRoot(
    cascades::Memo& memo, cascades::GroupId root,
    const RboOptions& options = {}, bool allow_strengthen_base_scans = false);

// Translates column references written against a kCteConsumer `cons_alias`
// (or unambiguous unqualified names) to column references in `prod_body`'s
// output schema. Returns nullptr if any reference cannot be resolved uniquely
// or if `expr` contains a subquery or `*`.
[[nodiscard]] Expression TranslateCteConsumerExprToProducer(
    const cascades::Memo& memo, const Expression& expr,
    const std::string& cons_alias, const LogicalNode& prod_body);

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP
