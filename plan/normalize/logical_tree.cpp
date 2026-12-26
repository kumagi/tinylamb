/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/logical_tree.hpp"

#include <algorithm>
#include <cstddef>
#include <utility>

#include "plan/cascades_rules_internal.hpp"
#include "plan/relation_rename_plan.hpp"

namespace tinylamb::normalize {
namespace {

namespace rg = std::ranges;
namespace rd = cascades::rule_detail;
using LO = cascades::LogicalOperator;
using LE = cascades::LogicalExpression;
using GId = cascades::GroupId;

constexpr size_t kMaxLogicalTreeDepth = 512;

bool IsJoinOp(LO op) {
  return rd::OneOf(op, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin, LO::kSemiJoin,
                   LO::kAntiJoin);
}

bool IsLeafOp(LO op) {
  return rd::OneOf(op, LO::kScan, LO::kValues, LO::kDummyScan,
                   LO::kRecursiveCte, LO::kDerivedPlan, LO::kVectorSearch);
}

bool IsSharedCteDerivedPlan(const LE& e) {
  return e.operation == LO::kDerivedPlan && e.derived_plan &&
         e.derived_plan->NodeKind() == PlanKind::kRelationRename &&
         static_cast<const RelationRenamePlan*>(e.derived_plan.get())
             ->IsSharedCte();
}

bool IsUnaryOp(LO op) {
  return rd::OneOf(op, LO::kSelection, LO::kProjection, LO::kAggregation,
                   LO::kSort, LO::kTopN, LO::kDistinct, LO::kLimit, LO::kEmpty,
                   LO::kWindow, LO::kUnnest, LO::kSample);
}

bool IsSortedUnique(const std::vector<std::string>& rels) {
  for (size_t i = 1; i < rels.size(); ++i) {
    if (!(rels[i - 1] < rels[i])) {
      return false;
    }
  }
  return true;
}

bool SameFilter(const Expression& a, const Expression& b) {
  if (!a && !b) {
    return true;
  }
  if (!a || !b) {
    return false;
  }
  if (rd::ExpressionIdentity(a) == rd::ExpressionIdentity(b)) {
    return true;
  }
  return rd::ExpressionIdentity(rd::CanonicalizeConjuncts(a)) ==
         rd::ExpressionIdentity(rd::CanonicalizeConjuncts(b));
}

Status VerifyNode(const LogicalNode& node, size_t depth) {
  const auto bad = [](const char* msg) {
    return StatusError(StatusCode::kInvalidArgument, msg);
  };
  if (depth > kMaxLogicalTreeDepth) {
    return bad("LogicalTree exceeds maximum depth");
  }
  if (!node.expr.children.empty()) {
    return bad("LogicalNode::expr.children must be empty");
  }
  if (!IsSortedUnique(node.relations)) {
    return bad("LogicalNode::relations must be sorted and unique");
  }
  for (const auto& kid : node.kids) {
    if (kid == nullptr) {
      return bad("LogicalNode contains null child");
    }
    RETURN_IF_FAIL(VerifyNode(*kid, depth + 1));
  }
  const LO op = node.expr.operation;
  if (IsLeafOp(op)) {
    if (!node.kids.empty()) {
      return bad("leaf LogicalNode must have no children");
    }
    return Status::kSuccess;
  }
  if (IsUnaryOp(op)) {
    if (node.kids.size() != 1) {
      return bad("unary LogicalNode must have one child");
    }
    if (node.kids[0]->relations != node.relations) {
      return bad("unary LogicalNode must preserve child relation set");
    }
    if (op == LO::kSelection && !rd::HasPred(node.expr)) {
      return bad("kSelection LogicalNode must carry a predicate");
    }
    if (rd::OneOf(op, LO::kProjection, LO::kAggregation) &&
        node.expr.target_list.empty()) {
      return bad("kProjection/kAggregation LogicalNode needs a target list");
    }
    if (rd::OneOf(op, LO::kSort, LO::kTopN) &&
        (node.expr.target_list.empty() ||
         node.expr.target_list.size() != node.expr.sort_ascending.size())) {
      return bad("kSort/kTopN LogicalNode needs one direction per key");
    }
    if (op == LO::kTopN &&
        (!node.expr.limit_count.has_value() || *node.expr.limit_count == 0)) {
      return bad("kTopN LogicalNode needs a finite limit");
    }
    return Status::kSuccess;
  }
  if (IsJoinOp(op)) {
    if (node.kids.size() != 2) {
      return bad("join LogicalNode must have two children");
    }
    if (!rd::RelsDisjoint(node.kids[0]->relations, node.kids[1]->relations) ||
        rd::UnionRels(node.kids[0]->relations, node.kids[1]->relations) !=
            node.relations) {
      return bad("join LogicalNode children do not partition relation set");
    }
    return Status::kSuccess;
  }
  if (rd::IsSetOp(op)) {
    if (node.kids.size() < 2) {
      return bad("set-op LogicalNode needs at least two children");
    }
    std::vector<std::string> u;
    for (const auto& kid : node.kids) {
      u = rd::UnionRels(u, kid->relations);
    }
    if (u != node.relations) {
      return bad("set-op LogicalNode children do not match relation set");
    }
    return Status::kSuccess;
  }
  if (op == LO::kCteAnchor) {
    if (node.kids.size() != 2 || node.expr.cte_id == plan_ir::kInvalidCteId) {
      return bad("kCteAnchor LogicalNode needs producer, body, and cte_id");
    }
    if (node.kids[0]->expr.operation != LO::kCteProducer ||
        node.kids[0]->expr.cte_id != node.expr.cte_id) {
      return bad("kCteAnchor child 0 must be matching kCteProducer");
    }
    if (node.kids[1]->relations != node.relations) {
      return bad("kCteAnchor must inherit consumer scope relations");
    }
    return Status::kSuccess;
  }
  if (op == LO::kCteProducer) {
    if (node.kids.size() != 1 || node.expr.cte_id == plan_ir::kInvalidCteId) {
      return bad("kCteProducer LogicalNode needs one child and valid cte_id");
    }
    if (node.kids[0]->relations != node.relations) {
      return bad("kCteProducer must preserve body relation set");
    }
    return Status::kSuccess;
  }
  if (op == LO::kCteConsumer) {
    if (node.expr.cte_id == plan_ir::kInvalidCteId || node.kids.size() > 1) {
      return bad("kCteConsumer LogicalNode needs cte_id and 0 or 1 child");
    }
    if (node.kids.empty() && node.relations.size() != 1) {
      return bad("kCteConsumer leaf needs exactly one consumer alias");
    }
    return Status::kSuccess;
  }
  if (op == LO::kApply) {
    if (node.kids.size() != 1 && node.kids.size() != 2) {
      return bad("kApply LogicalNode must have one or two children");
    }
    return Status::kSuccess;
  }
  return bad("unknown LogicalOperator in LogicalTree");
}

const LE* PickCanonicalExpr(const cascades::Group& grp) {
  if (grp.expressions.empty()) {
    return nullptr;
  }
  const LE* lifted = nullptr;
  const LE* schema_scan = nullptr;
  for (const LE& e : grp.expressions) {
    if (rd::OneOf(e.operation, LO::kValues, LO::kRecursiveCte, LO::kDerivedPlan,
                  LO::kVectorSearch)) {
      lifted = &e;
      break;
    }
    if (e.operation == LO::kScan && e.output_schema.ColumnCount() > 0 &&
        schema_scan == nullptr) {
      schema_scan = &e;
    }
  }
  if (lifted != nullptr) {
    return lifted;
  }
  if (schema_scan != nullptr &&
      grp.expressions.front().operation == LO::kScan) {
    return schema_scan;
  }
  return &grp.expressions.front();
}

StatusOr<std::unique_ptr<LogicalNode>> ExportNode(
    const cascades::Memo& memo, GId gid, std::vector<uint8_t>* on_stack,
    size_t depth) {
  if (gid >= memo.GroupCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ExportLogicalTreeFromMemo: group out of range");
  }
  if (depth > kMaxLogicalTreeDepth || (*on_stack)[gid] != 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ExportLogicalTreeFromMemo: cycle or excessive depth");
  }
  const cascades::Group& grp = memo.Get(gid);
  const LE* chosen = PickCanonicalExpr(grp);
  if (chosen == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ExportLogicalTreeFromMemo: empty group");
  }
  (*on_stack)[gid] = 1;
  std::vector<std::unique_ptr<LogicalNode>> kids;
  kids.reserve(chosen->children.size());
  for (GId cid : chosen->children) {
    auto ck = ExportNode(memo, cid, on_stack, depth + 1);
    if (!ck.HasValue()) {
      (*on_stack)[gid] = 0;
      return ck.GetStatus();
    }
    kids.push_back(ck.MoveValue());
  }
  (*on_stack)[gid] = 0;
  auto node = std::make_unique<LogicalNode>();
  node->expr = *chosen;
  node->expr.children.clear();
  node->kids = std::move(kids);
  node->relations = rd::NormalizeRels(grp.relations);
  node->scan_filter = grp.filter;
  node->sample_barrier = grp.sample_barrier;
  node->branch_local = grp.branch_local;
  node->is_base_group = grp.tag.empty();
  node->tag_hint = grp.tag;
  return node;
}

void CountLeafRelations(const LogicalNode& node,
                        std::unordered_map<std::string, size_t>* counts) {
  const LO op = node.expr.operation;
  if ((IsLeafOp(op) || (op == LO::kCteConsumer && node.kids.empty())) &&
      node.relations.size() == 1) {
    ++(*counts)[node.relations[0]];
  }
  for (const auto& kid : node.kids) {
    if (kid != nullptr) {
      CountLeafRelations(*kid, counts);
    }
  }
}

GId AllocFreshDerivedGroup(cascades::Memo& memo,
                           const std::vector<std::string>& rels,
                           const std::string& hint,
                           const std::vector<GId>& forbid, size_t* seq) {
  const std::string prefix = hint.empty() ? "rbo" : hint;
  while (true) {
    const std::string tag = prefix + "#rbo:" + std::to_string((*seq)++);
    const GId dg = memo.EnsureDerivedGroup(rels, tag);
    if (dg == cascades::kInvalidGroup) {
      return cascades::kInvalidGroup;
    }
    if (!rd::Has(forbid, dg) && memo.Get(dg).expressions.empty() &&
        !memo.Get(dg).filter) {
      return dg;
    }
  }
}

StatusOr<GId> ImportNode(
    const LogicalNode& node, cascades::Memo& memo,
    const std::unordered_map<std::string, size_t>& scan_counts,
    bool allow_strengthen_base_scans, bool reuse_base_groups, size_t* seq,
    bool* is_base_out,
    std::unordered_map<const LogicalNode*, GId>* node_to_gid) {
  *is_base_out = false;
  std::vector<GId> kid_ids;
  kid_ids.reserve(node.kids.size());
  bool all_kids_base = true;
  for (const auto& kid : node.kids) {
    bool kb = false;
    ASSIGN_OR_RETURN(
        GId, kg,
        ImportNode(*kid, memo, scan_counts, allow_strengthen_base_scans,
                   reuse_base_groups, seq, &kb, node_to_gid));
    kid_ids.push_back(kg);
    all_kids_base = all_kids_base && kb;
  }
  if (node.expr.operation == LO::kScan && node.relations.size() == 1 &&
      !node.expr.table.empty() && node.relations[0] != node.expr.table) {
    if (!memo.RegisterAuxTableAlias(node.relations[0], node.expr.table)) {
      return StatusError(StatusCode::kNotImplemented,
                         "ImportLogicalTreeIntoMemo: relation cap exceeded");
    }
  }
  for (const std::string& r : node.relations) {
    if (!memo.ContainsRelation({r}) && !memo.RegisterAuxRelation(r)) {
      return StatusError(StatusCode::kNotImplemented,
                         "ImportLogicalTreeIntoMemo: relation cap exceeded");
    }
  }
  for (GId& k : kid_ids) {
    k = memo.FindGroup(k);
  }
  LE le = node.expr;
  le.children = kid_ids;
  const LO op = le.operation;

  const auto finish = [&](GId gid, bool is_base) -> GId {
    const GId cgid = memo.FindGroup(gid);
    *is_base_out = is_base || memo.Get(cgid).tag.empty();
    if (node_to_gid != nullptr) {
      node_to_gid->emplace(&node, cgid);
    }
    return cgid;
  };

  if (reuse_base_groups && node.is_base_group && !node.branch_local &&
      !node.relations.empty() && memo.ContainsRelation(node.relations)) {
    const GId bg = memo.FindGroup(node.relations);
    if (bg != cascades::kInvalidGroup) {
      const cascades::Group& bgrp = memo.Get(bg);
      if ((op == LO::kScan || IsSharedCteDerivedPlan(le)) &&
          node.relations.size() == 1) {
        const bool is_scan = op == LO::kScan;
        const bool expr_present =
            is_scan || rg::any_of(bgrp.expressions, [&](const LE& ex) {
              return ex.operation == LO::kDerivedPlan &&
                     ex.StructurallyEquals(le);
            });
        const auto add_missing_scan = [&]() -> Status {
          if (is_scan && !rd::HasScanOf(memo, bg, le.table)) {
            ASSIGN_OR_RETURN(bool, added,
                             memo.TryAddExpression(bg, std::move(le)));
            (void)added;
          }
          return Status::kSuccess;
        };
        if (SameFilter(node.scan_filter, bgrp.filter) && expr_present) {
          RETURN_IF_FAIL(add_missing_scan());
          return finish(bg, true);
        }
        const auto cit = scan_counts.find(node.relations[0]);
        const bool single_use = cit != scan_counts.end() && cit->second == 1;
        if (allow_strengthen_base_scans && single_use && expr_present &&
            !node.sample_barrier && !bgrp.sample_barrier && node.scan_filter &&
            memo.MergeScanFilter(bg, node.scan_filter)) {
          RETURN_IF_FAIL(add_missing_scan());
          return finish(bg, true);
        }
      } else if (rd::OneOf(op, LO::kValues, LO::kRecursiveCte, LO::kDerivedPlan,
                           LO::kVectorSearch)) {
        if (SameFilter(node.scan_filter, bgrp.filter)) {
          if (rg::any_of(bgrp.expressions, [&](const LE& ex) {
                return ex.operation == op && ex.StructurallyEquals(le);
              })) {
            return finish(bg, true);
          }
        }
      } else if (rd::OneOf(op, LO::kJoin, LO::kCrossJoin) && all_kids_base &&
                 !node.sample_barrier && !bgrp.sample_barrier) {
        if (rg::any_of(bgrp.expressions, [&](const LE& ex) {
              return ex.operation == op && ex.children == le.children &&
                     ex.join_type == le.join_type && ex.StructurallyEquals(le);
            })) {
          return finish(bg, true);
        }
      }
    }
  }

  const bool is_pure_inner_join =
      (op == LO::kJoin && le.join_type == 0) || op == LO::kCrossJoin;
  if (reuse_base_groups && is_pure_inner_join && all_kids_base &&
      kid_ids.size() == 2 && !node.branch_local && !node.sample_barrier &&
      !node.scan_filter && le.target_list.empty() &&
      le.output_schema.ColumnCount() == 0 && !node.relations.empty() &&
      memo.ContainsRelation(node.relations)) {
    const bool all_single_use =
        rg::all_of(node.relations, [&](const std::string& r) {
          const auto cit = scan_counts.find(r);
          return cit != scan_counts.end() && cit->second == 1;
        });
    if (all_single_use && memo.Get(kid_ids[0]).tag.empty() &&
        memo.Get(kid_ids[1]).tag.empty() &&
        rd::RelsDisjoint(memo.Get(kid_ids[0]).relations,
                         memo.Get(kid_ids[1]).relations)) {
      const Expression stored =
          memo.JoinConditionFor(memo.Get(kid_ids[0]), memo.Get(kid_ids[1]));
      const Expression node_pred =
          (op == LO::kJoin && le.predicate && *le.predicate)
              ? rd::CanonicalizeConjuncts(*le.predicate)
              : Expression{};
      const bool pred_matches =
          !node_pred ? !stored : (stored && SameFilter(node_pred, stored));
      if (pred_matches) {
        const GId bg = memo.FindGroup(node.relations);
        if (bg == cascades::kInvalidGroup) {
          const GId jg = memo.EnsureJoinGroup(kid_ids[0], kid_ids[1]);
          if (jg != cascades::kInvalidGroup) {
            return finish(jg, true);
          }
        } else if (memo.Get(bg).tag.empty() && !memo.Get(bg).sample_barrier &&
                   !memo.Get(bg).branch_local && !memo.Get(bg).filter) {
          ASSIGN_OR_RETURN(
              bool, added,
              memo.TryAddExpression(bg, memo.NewJoin(kid_ids[0], kid_ids[1])));
          (void)added;
          return finish(bg, true);
        }
      }
    }
  }

  const GId dg =
      AllocFreshDerivedGroup(memo, node.relations, node.tag_hint, kid_ids, seq);
  if (dg == cascades::kInvalidGroup) {
    return StatusError(StatusCode::kRuntimeError,
                       "ImportLogicalTreeIntoMemo: failed to allocate group");
  }
  memo.Get(dg).branch_local = node.branch_local;
  memo.Get(dg).sample_barrier = node.sample_barrier;
  bool filter_needs_wrapper = false;
  if (node.scan_filter && (op == LO::kScan || IsSharedCteDerivedPlan(le) ||
                           (op == LO::kCteConsumer && le.children.empty()))) {
    if (!memo.MergeScanFilter(dg, node.scan_filter)) {
      filter_needs_wrapper = true;
    }
  } else if (node.scan_filter) {
    filter_needs_wrapper = true;
  }
  ASSIGN_OR_RETURN(bool, added, memo.TryAddExpression(dg, std::move(le)));
  (void)added;
  const GId cdg = memo.FindGroup(dg);
  if (filter_needs_wrapper) {
    const GId sg = AllocFreshDerivedGroup(memo, node.relations, "rbo_scan_sel",
                                          {cdg}, seq);
    if (sg == cascades::kInvalidGroup) {
      return StatusError(StatusCode::kRuntimeError,
                         "ImportLogicalTreeIntoMemo: failed to wrap filter");
    }
    memo.Get(sg).branch_local = node.branch_local;
    memo.Get(sg).sample_barrier = node.sample_barrier;
    ASSIGN_OR_RETURN(bool, sadded,
                     memo.TryAddExpression(sg, rd::MakeLE(LO::kSelection, {cdg},
                                                          node.scan_filter)));
    (void)sadded;
    return finish(sg, false);
  }
  return finish(cdg, false);
}

}  // namespace

std::unique_ptr<LogicalNode> MakeLogicalNode(
    cascades::LogicalExpression expr,
    std::vector<std::unique_ptr<LogicalNode>> kids,
    std::vector<std::string> relations, std::string tag_hint) {
  auto node = std::make_unique<LogicalNode>();
  expr.children.clear();
  node->expr = std::move(expr);
  node->kids = std::move(kids);
  node->relations = rd::NormalizeRels(std::move(relations));
  node->tag_hint = std::move(tag_hint);
  return node;
}

std::unique_ptr<LogicalNode> MakeUnaryLogicalNode(
    cascades::LogicalExpression expr, std::unique_ptr<LogicalNode> child,
    std::string tag_hint) {
  std::vector<std::string> rels =
      child != nullptr ? child->relations : std::vector<std::string>{};
  const bool bl = child != nullptr && child->branch_local;
  std::vector<std::unique_ptr<LogicalNode>> kids;
  kids.reserve(1);
  kids.push_back(std::move(child));
  auto node = MakeLogicalNode(std::move(expr), std::move(kids), std::move(rels),
                              std::move(tag_hint));
  node->branch_local = bl;
  return node;
}

Status VerifyLogicalTree(const LogicalTree& tree) {
  if (tree.root == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "LogicalTree root is null");
  }
  return VerifyNode(*tree.root, 0);
}

StatusOr<LogicalTree> ExportLogicalTreeFromMemo(const cascades::Memo& memo,
                                                cascades::GroupId root) {
  std::vector<uint8_t> on_stack(memo.GroupCount(), 0);
  ASSIGN_OR_RETURN(std::unique_ptr<LogicalNode>, rn,
                   ExportNode(memo, root, &on_stack, 0));
  LogicalTree tree;
  tree.root = std::move(rn);
  tree.context_memo = &memo;
  return tree;
}

StatusOr<cascades::GroupId> ImportLogicalTreeIntoMemo(const LogicalTree& tree,
                                                      cascades::Memo& memo) {
  RETURN_IF_FAIL(VerifyLogicalTree(tree));
  std::unordered_map<std::string, size_t> scan_counts;
  CountLeafRelations(*tree.root, &scan_counts);
  size_t seq = 0;
  bool is_base = false;
  return ImportNode(*tree.root, memo, scan_counts,
                    tree.allow_strengthen_base_scans,
                    /*reuse_base_groups=*/true, &seq, &is_base, nullptr);
}

std::unordered_map<const LogicalNode*, cascades::LogicalProperties>
ComputeLogicalTreeProperties(const LogicalNode& root,
                             const cascades::Memo& ctx_memo) {
  std::unordered_map<const LogicalNode*, cascades::LogicalProperties> out;
  std::vector<std::pair<const LogicalNode*, bool>> stack{{&root, false}};
  std::vector<cascades::LogicalChildView> child_views;
  while (!stack.empty()) {
    const auto [node, expanded] = stack.back();
    if (!expanded) {
      stack.back().second = true;
      for (size_t i = node->kids.size(); i > 0; --i) {
        const LogicalNode* kid = node->kids[i - 1].get();
        if (kid == nullptr) {
          return {};
        }
        stack.emplace_back(kid, false);
      }
      continue;
    }
    stack.pop_back();
    child_views.clear();
    child_views.reserve(node->kids.size());
    for (const auto& kid : node->kids) {
      const auto it = out.find(kid.get());
      if (it == out.end()) {
        return {};
      }
      child_views.push_back(cascades::LogicalChildView{
          .props = &it->second, .relations = &kid->relations});
    }
    cascades::LogicalProperties props = cascades::DeriveNodeLogicalProperties(
        ctx_memo, node->relations, node->scan_filter, node->expr, child_views);
    out.emplace(node, std::move(props));
  }
  return out;
}

}  // namespace tinylamb::normalize
