/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP
#define TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP

#include <cstddef>
#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/status_or.hpp"
#include "expression/expression.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/pass_manager.hpp"
#include "plan/normalize/snapshot_bounds.hpp"
#include "type/schema.hpp"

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
  // instantiation sites and multi-ref UNION ALL CTE specialization can share
  // expensive multi-consumer branches via kCteAnchor/kCteProducer/kCteConsumer.
  plan_ir::CteRegistry* cte_registry{nullptr};
  // Optional callback proving single-column inclusion `child.col ⊆ parent.col`
  // (with non-null child values and unique parent key) from the active
  // transaction snapshot when no enforced catalog FK is declared.
  std::function<bool(const std::string& child_rel, const std::string& child_col,
                     const std::string& parent_rel,
                     const std::string& parent_col)>
      snapshot_fk_proof{};
  // Optional snapshot-exact base-table column bounds (snapshot_bounds.hpp).
  // When the strict CTE hard-throw gate (Step 2.5 / Step 4) rejects only
  // because INT64/DOUBLE `+ - * /c`, unary `-` or SUM could overflow, interval
  // arithmetic over these bounds may prove they cannot on this snapshot; every
  // rewrite that relied on such a proof calls `note_snapshot_proof` so the
  // caller marks the plan DependsOnSnapshotProof (never cached past DML).
  SnapshotBoundsFn snapshot_column_bounds{};
  std::function<void()> note_snapshot_proof{};
};

// Canonical ordered list of Stage 1b LogicalTree RBO pass names.
[[nodiscard]] const std::vector<std::string>& DefaultLogicalRboPassNames();

// Builds the deterministic Stage 1b PassManager<LogicalTree> with
// VerifyLogicalTree installed as the post-mutation verifier.
[[nodiscard]] PassManager<LogicalTree> BuildLogicalTreePassManager(
    const RboOptions& options = {});

// Returns the pairwise column equalities implied by transitivity over the
// qualified cross-relation `l = r` conjuncts in `conjuncts` but missing from
// it: for every equivalence class of 3..8 columns sharing one exact type,
// signedness, collation and vector-ness (resolved through `rel_schemas`,
// keyed by relation alias like Memo::GetTableSchemas()). This is the same
// closure `tree_equivalence_propagate` adds to a pure inner-join block, so a
// caller describing that block from its written WHERE (e.g. CE feedback keys)
// sees the conjunct set the Memo carries. Sound only for inner-join
// conjuncts (an outer join's ON is not a filter on the padded side).
[[nodiscard]] std::vector<Expression> TransitiveEquiJoinClosure(
    const std::vector<Expression>& conjuncts,
    const std::unordered_map<std::string, Schema>& rel_schemas);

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

// Returns true when `node` and its entire subtree contain only pure,
// deterministic, non-throwing operators/expressions (no sample barriers,
// opaque derived/CTE/window/apply/unnest/kSingle nodes, or throwing
// expressions), so replacing it with an empty node cannot suppress an error.
[[nodiscard]] bool LogicalSubtreeSafeToDrop(const cascades::Memo& memo,
                                            const LogicalNode& node);

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_RBO_PASSES_HPP
