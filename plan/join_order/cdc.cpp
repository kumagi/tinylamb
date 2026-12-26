/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_order/cdc.hpp"

#include <utility>

namespace tinylamb::join_order {
namespace {

using plan_ir::RelBitSet;

struct OperatorInfo {
  JoinKind kind{JoinKind::kInner};
  size_t pred_id{0};
  bool unsafe_pred{false};
  bool unsafe_isolated_in_residual{false};
  RelBitSet ses;
  RelBitSet tes;
  RelBitSet left_rels;
  RelBitSet right_rels;
};

struct SubtreeInfo {
  RelBitSet rels;
  std::vector<OperatorInfo> ops;
};

bool RejectsNullOn(const NullRejectPredicate& rejects_null, size_t pred_id,
                   const RelBitSet& ses, const RelBitSet& nulled_rels) {
  return rejects_null && !nulled_rels.Empty() && ses.Intersects(nulled_rels) &&
         rejects_null(pred_id, nulled_rels);
}

void AppendUniqueRule(std::vector<RelConflictRule>* rules, RelBitSet trigger,
                      RelBitSet required) {
  if (trigger.Empty() || required.Empty()) {
    return;
  }
  if (trigger.PopCount() == 1 && required.IsSubsetOf(trigger)) {
    return;
  }
  RelConflictRule candidate{.trigger = std::move(trigger),
                            .required = std::move(required)};
  for (const RelConflictRule& existing : *rules) {
    if (existing == candidate) {
      return;
    }
  }
  rules->push_back(std::move(candidate));
}

bool AbsorbRulesIntoTes(RelBitSet* tes, const std::vector<RelConflictRule>& cr,
                        const RelBitSet& left_rels,
                        const RelBitSet& right_rels) {
  bool changed = false;
  bool progress = true;
  while (progress) {
    progress = false;
    for (const RelConflictRule& rule : cr) {
      if (tes->Intersects(rule.trigger) && !rule.required.IsSubsetOf(*tes)) {
        *tes = tes->Union(rule.required);
        progress = true;
        changed = true;
      }
    }
  }
  // Anchor degenerate predicates that miss either subtree side so every
  // hyperedge keeps non-empty endpoints.
  if (tes->Disjoint(left_rels)) {
    *tes = tes->Union(left_rels);
    changed = true;
  }
  if (tes->Disjoint(right_rels)) {
    *tes = tes->Union(right_rels);
    changed = true;
  }
  return changed;
}

bool IsExactLeftPreserving(JoinKind kind) noexcept {
  return kind == JoinKind::kLeftOuter || kind == JoinKind::kMark ||
         kind == JoinKind::kSingle;
}

bool IsPreservingOrFilteringLeft(JoinKind kind) noexcept {
  switch (kind) {
    case JoinKind::kInner:
    case JoinKind::kLeftOuter:
    case JoinKind::kSemi:
    case JoinKind::kAnti:
    case JoinKind::kNullAwareAnti:
    case JoinKind::kMark:
      return true;
    case JoinKind::kRightOuter:
    case JoinKind::kFullOuter:
    case JoinKind::kSingle:
      return false;
  }
  return false;
}

bool BuildSubtree(const CdcNode& node, const NullRejectPredicate& rejects_null,
                  RelBitSet* seen_leaves, std::vector<CdcEdge>* out_edges,
                  SubtreeInfo* out_info) {
  if (node.rel_idx >= 0) {
    if (node.left != nullptr || node.right != nullptr) {
      return false;
    }
    const auto idx = static_cast<size_t>(node.rel_idx);
    if (seen_leaves->Test(idx)) {
      return false;
    }
    seen_leaves->Set(idx);
    out_info->rels = RelBitSet::Single(idx);
    out_info->ops.clear();
    return true;
  }
  if (node.left == nullptr || node.right == nullptr) {
    return false;
  }

  SubtreeInfo left_info;
  SubtreeInfo right_info;
  if (!BuildSubtree(*node.left, rejects_null, seen_leaves, out_edges,
                    &left_info) ||
      !BuildSubtree(*node.right, rejects_null, seen_leaves, out_edges,
                    &right_info)) {
    return false;
  }

  // Canonicalize A RIGHT OUTER JOIN B into B LEFT OUTER JOIN A.
  JoinKind kind = node.kind;
  if (kind == JoinKind::kRightOuter) {
    kind = JoinKind::kLeftOuter;
    std::swap(left_info, right_info);
  }

  const RelBitSet all_rels = left_info.rels.Union(right_info.rels);
  if (!node.ses.IsSubsetOf(all_rels)) {
    return false;
  }

  // MFE 2013 CD-C: restrict the required side of a conflict rule to
  // `side ∩ TES(oa)` (falling back to `side` if empty) so unrelated relations
  // inside `oa`'s subtree remain free to reorder. When either predicate is
  // impure or may throw, keep the full `side` as a strict reordering barrier.
  const auto required_anchor = [](const RelBitSet& side,
                                  const RelBitSet& oa_tes,
                                  bool strict_barrier) -> RelBitSet {
    if (strict_barrier) {
      return side;
    }
    RelBitSet inter = side.Intersect(oa_tes);
    return inter.Empty() ? side : inter;
  };

  // An unsafe predicate isolated in a residual edge (TES = its whole written
  // subtree) is evaluated after every join of that subtree in any order, so
  // reordering two inner joins around it only shrinks its evaluation set.
  const auto is_unsafe_pair = [&](const OperatorInfo& oa) {
    const bool inner_pair =
        kind == JoinKind::kInner && oa.kind == JoinKind::kInner;
    const bool oa_unsafe =
        oa.unsafe_pred && !(inner_pair && oa.unsafe_isolated_in_residual);
    const bool node_unsafe =
        node.unsafe_pred && !(inner_pair && node.unsafe_isolated_in_residual);
    return oa_unsafe || node_unsafe;
  };
  std::vector<RelConflictRule> raw_rules;
  // Left subtree descendants: (e1 oa e2) ob e3.
  for (const OperatorInfo& oa : left_info.ops) {
    const bool unsafe_pair = is_unsafe_pair(oa);
    const bool rej_a_e2 =
        RejectsNullOn(rejects_null, oa.pred_id, oa.ses, oa.right_rels);
    const bool rej_b_e2 =
        RejectsNullOn(rejects_null, node.pred_id, node.ses, oa.right_rels);
    if (unsafe_pair || !CanAssociate(oa.kind, kind, rej_a_e2, rej_b_e2)) {
      AppendUniqueRule(&raw_rules, oa.right_rels,
                       required_anchor(oa.left_rels, oa.tes, unsafe_pair));
    }

    const bool rej_a_e1 =
        RejectsNullOn(rejects_null, oa.pred_id, oa.ses, oa.left_rels);
    const bool rej_b_e1 =
        RejectsNullOn(rejects_null, node.pred_id, node.ses, oa.left_rels);
    if (unsafe_pair || !CanLeftAsscom(oa.kind, kind, rej_a_e1, rej_b_e1)) {
      AppendUniqueRule(&raw_rules, oa.left_rels,
                       required_anchor(oa.right_rels, oa.tes, unsafe_pair));
    }
  }

  // Right subtree descendants: e1 ob (e2 oa e3).
  for (const OperatorInfo& oa : right_info.ops) {
    const bool unsafe_pair = is_unsafe_pair(oa);
    const bool rej_b_e2 =
        RejectsNullOn(rejects_null, node.pred_id, node.ses, oa.left_rels);
    const bool rej_a_e2 =
        RejectsNullOn(rejects_null, oa.pred_id, oa.ses, oa.left_rels);
    if (unsafe_pair || !CanAssociate(kind, oa.kind, rej_b_e2, rej_a_e2)) {
      AppendUniqueRule(&raw_rules, oa.left_rels,
                       required_anchor(oa.right_rels, oa.tes, unsafe_pair));
    }

    const bool rej_b_e3 =
        RejectsNullOn(rejects_null, node.pred_id, node.ses, oa.right_rels);
    const bool rej_a_e3 =
        RejectsNullOn(rejects_null, oa.pred_id, oa.ses, oa.right_rels);
    if (unsafe_pair || !CanRightAsscom(kind, oa.kind, rej_b_e3, rej_a_e3)) {
      AppendUniqueRule(&raw_rules, oa.right_rels,
                       required_anchor(oa.left_rels, oa.tes, unsafe_pair));
    }
  }

  RelBitSet tes = node.ses;
  for (size_t req_pid : node.required_pred_ids) {
    const OperatorInfo* producer = nullptr;
    for (const OperatorInfo& oa : left_info.ops) {
      if (oa.pred_id == req_pid) {
        producer = &oa;
        break;
      }
    }
    if (producer == nullptr) {
      for (const OperatorInfo& oa : right_info.ops) {
        if (oa.pred_id == req_pid) {
          producer = &oa;
          break;
        }
      }
    }
    if (producer == nullptr) {
      return false;
    }
    tes.OrWith(producer->tes);
  }
  while (AbsorbRulesIntoTes(&tes, raw_rules, left_info.rels, right_info.rels)) {
  }

  std::vector<RelConflictRule> pruned_rules;
  for (RelConflictRule& rule : raw_rules) {
    rule.required.AndNot(tes);
    AppendUniqueRule(&pruned_rules, std::move(rule.trigger),
                     std::move(rule.required));
  }

  RelBitSet left_end = tes.Intersect(left_info.rels);
  RelBitSet right_end = tes.Intersect(right_info.rels);
  RelBitSet op_tes = tes;
  out_edges->push_back(CdcEdge{
      .pred_id = node.pred_id,
      .kind = kind,
      .ses = node.ses,
      .tes = std::move(tes),
      .left = std::move(left_end),
      .right = std::move(right_end),
      .rules = std::move(pruned_rules),
      .selectivity = node.selectivity,
  });

  out_info->rels = all_rels;
  std::vector<OperatorInfo> combined_ops;
  combined_ops.reserve(left_info.ops.size() + right_info.ops.size() + 1);
  for (OperatorInfo& op : left_info.ops) {
    combined_ops.push_back(std::move(op));
  }
  for (OperatorInfo& op : right_info.ops) {
    combined_ops.push_back(std::move(op));
  }
  combined_ops.push_back(OperatorInfo{
      .kind = kind,
      .pred_id = node.pred_id,
      .unsafe_pred = node.unsafe_pred,
      .unsafe_isolated_in_residual = node.unsafe_isolated_in_residual,
      .ses = node.ses,
      .tes = std::move(op_tes),
      .left_rels = std::move(left_info.rels),
      .right_rels = std::move(right_info.rels),
  });
  out_info->ops = std::move(combined_ops);
  return true;
}

}  // namespace

bool CanAssociate(JoinKind oa, JoinKind ob, bool rejects_pa_on_e2,
                  bool rejects_pb_on_e2) noexcept {
  // kSingle can raise a runtime cardinality error when > 1 RHS row matches, so
  // reordering it across another join could introduce or suppress an error.
  if (oa == JoinKind::kSingle || ob == JoinKind::kSingle ||
      oa == JoinKind::kRightOuter || ob == JoinKind::kRightOuter) {
    return false;
  }
  switch (oa) {
    case JoinKind::kInner:
      return IsPreservingOrFilteringLeft(ob);
    case JoinKind::kLeftOuter:
      return ob == JoinKind::kLeftOuter && rejects_pb_on_e2;
    case JoinKind::kFullOuter:
      if (ob == JoinKind::kLeftOuter) {
        return rejects_pb_on_e2;
      }
      if (ob == JoinKind::kFullOuter) {
        return rejects_pa_on_e2 && rejects_pb_on_e2;
      }
      return false;
    case JoinKind::kSemi:
    case JoinKind::kAnti:
    case JoinKind::kNullAwareAnti:
    case JoinKind::kMark:
    case JoinKind::kRightOuter:
    case JoinKind::kSingle:
      return false;
  }
  return false;
}

bool CanLeftAsscom(JoinKind oa, JoinKind ob, bool rejects_pa_on_e1,
                   bool rejects_pb_on_e1) noexcept {
  if (oa == JoinKind::kRightOuter || ob == JoinKind::kRightOuter) {
    return false;
  }
  // `kSingle` raises a runtime cardinality error iff some preserved `e1` row
  // matches > 1 RHS row, so it may only left-asscom across joins that never
  // drop `e1` rows and never introduce unmatched NULL-padded `e1` rows that
  // can match `kSingle`'s predicate.
  if (oa == JoinKind::kSingle || ob == JoinKind::kSingle) {
    const JoinKind other = oa == JoinKind::kSingle ? ob : oa;
    if (IsExactLeftPreserving(other)) {
      return true;
    }
    if (oa == JoinKind::kFullOuter) {
      return rejects_pb_on_e1;
    }
    if (ob == JoinKind::kFullOuter) {
      return rejects_pa_on_e1;
    }
    return false;
  }
  if (oa == JoinKind::kFullOuter && ob == JoinKind::kFullOuter) {
    return rejects_pa_on_e1 && rejects_pb_on_e1;
  }
  if (oa == JoinKind::kFullOuter) {
    return ob == JoinKind::kLeftOuter && rejects_pb_on_e1;
  }
  if (ob == JoinKind::kFullOuter) {
    return oa == JoinKind::kLeftOuter && rejects_pa_on_e1;
  }
  return IsPreservingOrFilteringLeft(oa) && IsPreservingOrFilteringLeft(ob);
}

bool CanRightAsscom(JoinKind oa, JoinKind ob, bool rejects_pa_on_e3,
                    bool rejects_pb_on_e3) noexcept {
  if (oa == JoinKind::kInner && ob == JoinKind::kInner) {
    return true;
  }
  if (oa == JoinKind::kFullOuter && ob == JoinKind::kFullOuter) {
    return rejects_pa_on_e3 && rejects_pb_on_e3;
  }
  return false;
}

bool ConflictRulesSatisfied(
    const RelBitSet& combined,
    const std::vector<RelConflictRule>& rules) noexcept {
  for (const RelConflictRule& rule : rules) {
    if (combined.Intersects(rule.trigger) &&
        !rule.required.IsSubsetOf(combined)) {
      return false;
    }
  }
  return true;
}

std::optional<std::vector<CdcEdge>> GenerateCdc(
    const CdcNode& root, const NullRejectPredicate& rejects_null) {
  RelBitSet seen_leaves;
  std::vector<CdcEdge> edges;
  SubtreeInfo info;
  if (!BuildSubtree(root, rejects_null, &seen_leaves, &edges, &info)) {
    return std::nullopt;
  }
  return edges;
}

}  // namespace tinylamb::join_order
