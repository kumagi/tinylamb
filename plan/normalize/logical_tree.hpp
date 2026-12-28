/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_LOGICAL_TREE_HPP
#define TINYLAMB_PLAN_NORMALIZE_LOGICAL_TREE_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/status_or.hpp"
#include "plan/cascades.hpp"

namespace tinylamb::normalize {

// Idempotence flags for Stage 1b RBO passes that retain an outer wrapper node
// (e.g. pushing a Limit/TopN copy below UnionAll/LeftJoin/1:1 Join/Window).
enum RboFlag : uint32_t {
  kRboNone = 0U,
  kRboUnionLimitPushed = 1U << 0,
  kRboUnionTopNPushed = 1U << 1,
  kRboLeftJoinLimitPushed = 1U << 2,
  kRboLeftJoinTopNPushed = 1U << 3,
  kRboOneToOneLimitPushed = 1U << 4,
  kRboOneToOneTopNPushed = 1U << 5,
  kRboWindowPrefixPushed = 1U << 6,
  kRboWindowHaloPushed = 1U << 7,
  kRboHavingExtremumPushed = 1U << 8,
  kRboProjBelowAggPushed = 1U << 9,
  kRboCteDisjPushed = 1U << 10,
  kRboCteColPruned = 1U << 11,
};

// Lightweight owning tree over cascades::LogicalExpression (no separate IR).
// Children live exclusively in `kids`; `expr.children` stays empty until
// ImportLogicalTreeIntoMemo materializes Memo GroupIds.
struct LogicalNode {
  cascades::LogicalExpression expr{};
  std::vector<std::unique_ptr<LogicalNode>> kids{};
  // Sorted, deduplicated relation names covered by this node.
  std::vector<std::string> relations{};
  // Scan-level filter (mirrors Memo Group::filter on kScan / shared-CTE
  // leaves).
  Expression scan_filter{};
  bool sample_barrier{false};
  bool branch_local{false};
  // True when this node came directly from an untagged base Memo group and has
  // not been structurally altered, allowing ImportLogicalTreeIntoMemo to reuse
  // that base group (preserving join_enumeration and CeFeedbackCache keys).
  bool is_base_group{false};
  // Optional prefix for the derived-group tag created on import.
  std::string tag_hint{};
  uint32_t rbo_flags{kRboNone};
  // Non-zero fingerprint (for kRboCteDisjPushed / kRboHavingExtremumPushed) or
  // previously pushed cap (for monotonic Limit/TopN/Window prefix pushdown
  // flags) allowing Stage 1b to safely re-arm a flag when its input changes or
  // strictly tightens without oscillating across rounds. Zero means unset.
  uint64_t rbo_input_fingerprint{0};
};

struct LogicalTree {
  std::unique_ptr<LogicalNode> root{};
  // Read-only schema, unique-key, and proven-1:1 context (usually the target
  // Memo). Must outlive normalization when non-null.
  const cascades::Memo* context_memo{nullptr};
  // When true, ImportLogicalTreeIntoMemo may merge newly-pushed scan_filter
  // conjuncts into an untagged base scan group whose relation occurs exactly
  // once in the tree and is neither branch_local nor sample_barrier.
  bool allow_strengthen_base_scans{false};
};

[[nodiscard]] std::unique_ptr<LogicalNode> MakeLogicalNode(
    cascades::LogicalExpression expr,
    std::vector<std::unique_ptr<LogicalNode>> kids,
    std::vector<std::string> relations, std::string tag_hint = {});

[[nodiscard]] std::unique_ptr<LogicalNode> MakeUnaryLogicalNode(
    cascades::LogicalExpression expr, std::unique_ptr<LogicalNode> child,
    std::string tag_hint = {});

// Verifies structural and Memo-compatibility invariants (depth, arity, empty
// expr.children, sorted unique relations, single-child relation preservation,
// non-empty selection predicates / projection targets / sort directions).
[[nodiscard]] Status VerifyLogicalTree(const LogicalTree& tree);

// Extracts a single canonical LogicalTree rooted at `root` from an (typically
// unexplored) Memo. Prefers lifted non-scan leaves (kValues/kRecursiveCte/
// kDerivedPlan) and schema-bearing kScan entries when a leaf group holds both.
[[nodiscard]] StatusOr<LogicalTree> ExportLogicalTreeFromMemo(
    const cascades::Memo& memo, cascades::GroupId root);

// Imports the single normalized shape of `tree` into `memo`, reusing unmutated
// untagged base groups where safe and assigning fresh derived groups otherwise.
[[nodiscard]] StatusOr<cascades::GroupId> ImportLogicalTreeIntoMemo(
    const LogicalTree& tree, cascades::Memo& memo);

// Computes LogicalProperties for every node in `root` via iterative post-order
// DFS calling the shared cascades::DeriveNodeLogicalProperties against
// `ctx_memo`'s table schemas, unique keys, and ColumnRegistry (no scratch
// Memo). Returns an empty map (fail-closed) if any child pointer is null.
[[nodiscard]] std::unordered_map<const LogicalNode*,
                                 cascades::LogicalProperties>
ComputeLogicalTreeProperties(const LogicalNode& root,
                             const cascades::Memo& ctx_memo);

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_LOGICAL_TREE_HPP
