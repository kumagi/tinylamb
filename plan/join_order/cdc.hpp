/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_JOIN_ORDER_CDC_HPP
#define TINYLAMB_PLAN_JOIN_ORDER_CDC_HPP

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"

namespace tinylamb::join_order {

// Moerkotte-Fender-Eich (2013) CD-C conflict rule over arbitrary relation
// sets: whenever an intermediate join subset `S1 U S2` intersects `trigger`,
// it must contain every relation in `required`.
struct RelConflictRule {
  plan_ir::RelBitSet trigger;
  plan_ir::RelBitSet required;

  [[nodiscard]] bool operator==(const RelConflictRule&) const noexcept =
      default;
};

// Returns true iff setting all attributes of every relation in `nulled_rels`
// to NULL prevents predicate `pred_id` from evaluating to TRUE (i.e. it
// evaluates to FALSE or UNKNOWN).
using NullRejectPredicate =
    std::function<bool(size_t pred_id, const plan_ir::RelBitSet& nulled_rels)>;

// Node in an initial binary join tree passed to `GenerateCdc`.
// Leaves have `rel_idx >= 0`; internal join nodes have `rel_idx < 0` with
// non-null `left` and `right`.
struct CdcNode {
  int rel_idx{-1};
  JoinKind kind{JoinKind::kInner};
  size_t pred_id{0};
  plan_ir::RelBitSet ses;  // syntactic eligibility set (referenced relations)
  // True when the predicate is impure/volatile or may throw at runtime; blocks
  // reordering this join across any ancestor/descendant join so errors or
  // volatile evaluations are never introduced or suppressed.
  bool unsafe_pred{false};
  // Pure-inner node whose unsafe conjuncts are all deterministic and isolated
  // in a residual edge whose TES is this node's whole subtree (see
  // `CdcEdge::residual`). Such a residual is only ever evaluated on a subset
  // of the tuples the written order evaluated it on, so `unsafe_pred` does not
  // need to pin inner-inner reassociation/commutation around this node.
  bool unsafe_isolated_in_residual{false};
  // Descendant join `pred_id`s whose synthetic output (e.g. a `kMark` boolean
  // column) is referenced by this node's predicate; each producer's `TES` is
  // absorbed into this node's `TES` (fails closed if not in this subtree).
  std::vector<size_t> required_pred_ids{};
  double selectivity{0.1};
  std::shared_ptr<CdcNode> left;
  std::shared_ptr<CdcNode> right;
};

// Edge-local hyperedge emitted by `GenerateCdc`.
// `kRightOuter` nodes are canonicalized to `kLeftOuter` with swapped sides so
// `left` is always the preserved side and `right` is the nullable side.
struct CdcEdge {
  size_t pred_id{0};
  JoinKind kind{JoinKind::kInner};
  plan_ir::RelBitSet ses;    // syntactic eligibility set
  plan_ir::RelBitSet tes;    // total eligibility set (left U right)
  plan_ir::RelBitSet left;   // TES endpoint on the canonical left side
  plan_ir::RelBitSet right;  // TES endpoint on the canonical right side
  std::vector<RelConflictRule> rules;
  double selectivity{0.1};
  // Inner-only: the conjuncts of a split pure-inner node that could not become
  // binary edges. `tes` is that node's whole subtree; the predicate belongs to
  // whichever cut first covers `tes` (not to cuts matching `left`/`right`).
  bool residual{false};
};

// Returns true iff `(e1 oa_{p12} e2) ob_{p23} e3 == e1 oa_{p12} (e2 ob_{p23}
// e3)` holds for normalized (non-`kRightOuter`) join operators.
// `kRightOuter` returns false conservatively; `GenerateCdc` canonicalizes it
// to `kLeftOuter` before checking identities.
[[nodiscard]] bool CanAssociate(JoinKind oa, JoinKind ob, bool rejects_pa_on_e2,
                                bool rejects_pb_on_e2) noexcept;

// Returns true iff `(e1 oa_{p12} e2) ob_{p13} e3 == (e1 ob_{p13} e3) oa_{p12}
// e2` holds for normalized (non-`kRightOuter`) join operators.
[[nodiscard]] bool CanLeftAsscom(JoinKind oa, JoinKind ob,
                                 bool rejects_pa_on_e1,
                                 bool rejects_pb_on_e1) noexcept;

// Returns true iff `e1 oa_{p13} (e2 ob_{p23} e3) == e2 ob_{p23} (e1 oa_{p13}
// e3)` holds for normalized (non-`kRightOuter`) join operators.
[[nodiscard]] bool CanRightAsscom(JoinKind oa, JoinKind ob,
                                  bool rejects_pa_on_e3,
                                  bool rejects_pb_on_e3) noexcept;

// Returns true iff `combined` (`S1 U S2`) satisfies every rule in `rules`.
[[nodiscard]] bool ConflictRulesSatisfied(
    const plan_ir::RelBitSet& combined,
    const std::vector<RelConflictRule>& rules) noexcept;

// Bottom-up CD-C conflict-rule and TES generator over an initial join tree.
// Returns `std::nullopt` (fail-closed) on malformed trees (null children,
// duplicate leaf relation indices, or `ses` referencing relations outside the
// node's subtree). A null `rejects_null` callback is treated conservatively as
// returning false.
[[nodiscard]] std::optional<std::vector<CdcEdge>> GenerateCdc(
    const CdcNode& root, const NullRejectPredicate& rejects_null = {});

}  // namespace tinylamb::join_order

#endif  // TINYLAMB_PLAN_JOIN_ORDER_CDC_HPP
