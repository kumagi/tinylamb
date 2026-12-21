/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/decorrelate.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/value_type.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/search/cte_dag.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::normalize {
namespace {

namespace rg = std::ranges;
namespace rd = cascades::rule_detail;
using LO = cascades::LogicalOperator;
using LE = cascades::LogicalExpression;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using AT = AggregationType;
using Expr = Expression;
using Exprs = std::vector<Expr>;
using Col = ColumnName;
using Str = std::string;
using StrSet = std::unordered_set<Str>;
using StrVec = std::vector<Str>;
using NodePtr = std::unique_ptr<LogicalNode>;

constexpr size_t kMaxMemoRelationsForMagicDomain = 62;

bool ExprTouchesRels(const Expr& e, const StrSet& rels) {
  if (!e || rels.empty()) {
    return false;
  }
  return rg::any_of(e->TouchedColumns(), [&](const Col& c) {
    return !c.schema.empty() && rels.contains(c.schema);
  });
}

bool TargetsTouchRels(const std::vector<NamedExpression>& targets,
                      const StrSet& rels) {
  return rg::any_of(targets, [&](const NamedExpression& t) {
    return ExprTouchesRels(t.expression, rels);
  });
}

bool NodeRefsRels(const LogicalNode& node,  // NOLINT(misc-no-recursion)
                  const StrSet& rels) {
  if (node.scan_filter && ExprTouchesRels(node.scan_filter, rels)) {
    return true;
  }
  const LE& e = node.expr;
  if (e.predicate && ExprTouchesRels(*e.predicate, rels)) {
    return true;
  }
  if (TargetsTouchRels(e.target_list, rels)) {
    return true;
  }
  for (const Expr& k : e.grouping_sets) {
    if (ExprTouchesRels(k, rels)) {
      return true;
    }
  }
  for (const Expr& k : e.partition_by) {
    if (ExprTouchesRels(k, rels)) {
      return true;
    }
  }
  for (const Col& cc : e.correlated_columns) {
    if (!cc.schema.empty() && rels.contains(cc.schema)) {
      return true;
    }
  }
  return rg::any_of(
      node.kids, [&](const NodePtr& k) { return k && NodeRefsRels(*k, rels); });
}

std::optional<JoinKind> DecodeApplyKind(uint8_t jt) {
  switch (jt) {
    case 0:
      return JoinKind::kInner;
    case 1:
      return JoinKind::kLeftOuter;
    case static_cast<uint8_t>(JoinKind::kNullAwareAnti):
      return JoinKind::kNullAwareAnti;
    case 4:
      return JoinKind::kSemi;
    case 5:
      return JoinKind::kAnti;
    case static_cast<uint8_t>(JoinKind::kMark):
      return JoinKind::kMark;
    case static_cast<uint8_t>(JoinKind::kSingle):
      return JoinKind::kSingle;
    default:
      return std::nullopt;
  }
}

std::pair<LO, uint8_t> EncodeJoinOp(JoinKind kind, bool has_pred) {
  switch (kind) {
    case JoinKind::kInner:
      return {has_pred ? LO::kJoin : LO::kCrossJoin, 0};
    case JoinKind::kLeftOuter:
      return {LO::kOuterJoin, 0};
    case JoinKind::kSemi:
      return {LO::kSemiJoin, 0};
    case JoinKind::kAnti:
      return {LO::kAntiJoin, 0};
    case JoinKind::kNullAwareAnti:
      return {LO::kAntiJoin, static_cast<uint8_t>(JoinKind::kNullAwareAnti)};
    case JoinKind::kMark:
      return {LO::kJoin, static_cast<uint8_t>(JoinKind::kMark)};
    case JoinKind::kSingle:
      return {LO::kJoin, static_cast<uint8_t>(JoinKind::kSingle)};
    default:
      return {LO::kJoin, 0};
  }
}

bool IsTwoValuedPred(const Expr& e) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kUnaryExp) {
    const UO op = e->AsUnaryExpression().Op();
    return op == UO::kIsTrue || op == UO::kIsNotTrue || op == UO::kIsFalse ||
           op == UO::kIsNotFalse || op == UO::kIsNull || op == UO::kIsNotNull;
  }
  if (e->Type() == TT::kBinaryExp) {
    const BO op = e->AsBinaryExpression().Op();
    return op == BO::kIsNotDistinctFrom || op == BO::kIsDistinctFrom;
  }
  return false;
}

// Per #367 merge gate 1: wrap correlation conjuncts in IS TRUE when feeding
// 3VL kMark or kNullAwareAnti so residual UNKNOWN originates solely from the
// IN / NOT IN comparison itself.
Expr WrapIsTrue(const Expr& e) {
  if (!e || IsTwoValuedPred(e)) {
    return e;
  }
  return UnaryExpressionExp(e, UO::kIsTrue);
}

Expr WrapCorrList(const Exprs& corr_conjs, bool wrap_is_true) {
  if (corr_conjs.empty()) {
    return nullptr;
  }
  Exprs out;
  out.reserve(corr_conjs.size());
  for (const Expr& c : corr_conjs) {
    out.push_back(wrap_is_true ? WrapIsTrue(c) : c);
  }
  return CombineConjuncts(out);
}

Expr CombinePreds(const Expr& a, const Expr& b) {
  if (!a) {
    return b;
  }
  if (!b) {
    return a;
  }
  return BinaryExpressionExp(a, BO::kAnd, b);
}

bool IsCountAgg(const NamedExpression& item) {
  if (!item.expression || item.expression->Type() != TT::kAggregateExp) {
    return false;
  }
  const AT t = item.expression->AsAggregateExpression().GetType();
  return t == AT::kCount || t == AT::kCountIf;
}

bool AllSafeForPushdown(const cascades::Memo* ctx_memo, const Exprs& exprs) {
  for (const Expr& e : exprs) {
    if (!e || ContainsParameterSlot(e)) {
      return false;
    }
    if (ctx_memo != nullptr) {
      if (!rd::SafePlannerExpression(*ctx_memo, e)) {
        return false;
      }
    } else if (!ExpressionCannotThrowForPlanner(e) || ContainsVolatileCall(e)) {
      return false;
    }
  }
  return true;
}

struct CorrEq {
  Expr outer_expr;
  Expr inner_expr;
  Col inner_col;
  Col outer_col;
  bool both_cols{false};
};

// Extracts a simple equality `outer_expr = inner_col` (or reversed).
std::optional<CorrEq> ExtractCorrEq(const Expr& conj, const StrSet& outer_set,
                                    const StrSet& inner_set) {
  if (!conj || conj->Type() != TT::kBinaryExp ||
      conj->AsBinaryExpression().Op() != BO::kEquals) {
    return std::nullopt;
  }
  const auto& b = conj->AsBinaryExpression();
  const auto try_pair = [&](const Expr& o,
                            const Expr& i) -> std::optional<CorrEq> {
    if (!o || !i || i->Type() != TT::kColumnValue) {
      return std::nullopt;
    }
    const Col icol = i->AsColumnValue().GetColumnName();
    if (icol.schema.empty() || !inner_set.contains(icol.schema)) {
      return std::nullopt;
    }
    const auto ocols = o->TouchedColumns();
    if (ocols.empty() || !rg::all_of(ocols, [&](const Col& c) {
          return !c.schema.empty() && outer_set.contains(c.schema);
        })) {
      return std::nullopt;
    }
    CorrEq eq;
    eq.outer_expr = o;
    eq.inner_expr = i;
    eq.inner_col = icol;
    if (o->Type() == TT::kColumnValue) {
      eq.outer_col = o->AsColumnValue().GetColumnName();
      eq.both_cols = true;
    }
    return eq;
  };
  if (auto r = try_pair(b.Left(), b.Right())) {
    return r;
  }
  return try_pair(b.Right(), b.Left());
}

bool SplitCorrelationConjuncts(const Expr& pred, const StrSet& outer_set,
                               const StrSet& inner_set, Exprs* corr_out,
                               Exprs* local_out) {
  if (!pred) {
    return true;
  }
  for (const Expr& c : SplitConjuncts(pred)) {
    if (!c) {
      continue;
    }
    const bool touches_outer = ExprTouchesRels(c, outer_set);
    const bool touches_inner = ExprTouchesRels(c, inner_set);
    if (touches_outer && touches_inner) {
      corr_out->push_back(c);
    } else if (!touches_outer) {
      local_out->push_back(c);
    } else {
      // Purely outer-referencing conjunct inside inner selection is kept in
      // corr_out so it filters/guards on the outer join boundary.
      corr_out->push_back(c);
    }
  }
  return true;
}

Expr RewriteExprRels(const Expr& e,  // NOLINT(misc-no-recursion)
                     const std::unordered_map<Str, Str>& rel_map,
                     size_t depth = 0) {
  if (!e || depth > 64) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    Col c = e->AsColumnValue().GetColumnName();
    if (const auto it = rel_map.find(c.schema); it != rel_map.end()) {
      c.schema = it->second;
      return ColumnValueExp(std::move(c));
    }
    return e;
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  bool changed = false;
  for (Expr& ch : kids) {
    Expr rw = RewriteExprRels(ch, rel_map, depth + 1);
    if (rw.get() != ch.get()) {
      changed = true;
    }
    ch = std::move(rw);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

NodePtr CloneRenamedNode(const LogicalNode& src,  // NOLINT(misc-no-recursion)
                         const std::unordered_map<Str, Str>& rel_map) {
  auto out = std::make_unique<LogicalNode>();
  out->expr = src.expr;
  out->expr.children.clear();
  if (out->expr.predicate) {
    out->expr.predicate = RewriteExprRels(*out->expr.predicate, rel_map);
  }
  for (NamedExpression& ne : out->expr.target_list) {
    ne.expression = RewriteExprRels(ne.expression, rel_map);
  }
  for (Expr& g : out->expr.grouping_sets) {
    g = RewriteExprRels(g, rel_map);
  }
  for (Expr& p : out->expr.partition_by) {
    p = RewriteExprRels(p, rel_map);
  }
  if (out->expr.operation == LO::kScan) {
    if (const auto it = rel_map.find(out->expr.table); it != rel_map.end()) {
      out->expr.table = it->second;
    }
    if (out->expr.output_schema.ColumnCount() > 0) {
      std::vector<Column> cols;
      cols.reserve(out->expr.output_schema.ColumnCount());
      for (size_t i = 0; i < out->expr.output_schema.ColumnCount(); ++i) {
        Column c = out->expr.output_schema.GetColumn(i);
        if (const auto it = rel_map.find(c.Name().schema);
            it != rel_map.end()) {
          c.Name().schema = it->second;
        }
        cols.push_back(std::move(c));
      }
      Str sname(out->expr.output_schema.Name());
      if (const auto it = rel_map.find(sname); it != rel_map.end()) {
        sname = it->second;
      }
      out->expr.output_schema = Schema(std::move(sname), std::move(cols));
    }
  }
  if (src.scan_filter) {
    out->scan_filter = RewriteExprRels(src.scan_filter, rel_map);
  }
  out->relations.reserve(src.relations.size());
  for (const Str& r : src.relations) {
    const auto it = rel_map.find(r);
    out->relations.push_back(it != rel_map.end() ? it->second : r);
  }
  rg::sort(out->relations);
  out->relations.erase(
      std::unique(out->relations.begin(), out->relations.end()),
      out->relations.end());
  out->sample_barrier = src.sample_barrier;
  out->branch_local = src.branch_local;
  out->is_base_group = false;
  out->tag_hint = src.tag_hint;
  out->rbo_flags = src.rbo_flags;
  out->kids.reserve(src.kids.size());
  for (const NodePtr& k : src.kids) {
    out->kids.push_back(CloneRenamedNode(*k, rel_map));
  }
  return out;
}

std::string NextMagicTag(const Str& base_prefix) {
  static std::atomic<uint64_t> seq{0};
  return base_prefix +
         std::to_string(seq.fetch_add(1, std::memory_order_relaxed));
}

struct MagicDomain {
  NodePtr node;
  std::vector<Col> domain_cols;
  std::unordered_map<Str, Str> rel_map;
};

// Builds D = Distinct(Projection(corr_outer_exprs, [Selection(guard, )]
// CloneRenamed(outer))) with fresh disjoint relation aliases so
// VerifyLogicalTree succeeds without opaque kDerivedPlan fences.
bool ExprHasVolatile(const Expr& e) { return e && ContainsVolatileCall(e); }

bool CanCloneForMagicDomain(
    const LogicalNode& node) {  // NOLINT(misc-no-recursion)
  const LE& e = node.expr;
  if (node.sample_barrier || e.derived_plan != nullptr ||
      e.operation == LO::kDerivedPlan || e.operation == LO::kSample ||
      e.operation == LO::kApply || !e.correlated_columns.empty()) {
    return false;
  }
  if (ExprHasVolatile(node.scan_filter) ||
      (e.predicate && ExprHasVolatile(*e.predicate))) {
    return false;
  }
  if (rg::any_of(e.target_list, [](const NamedExpression& ne) {
        return ExprHasVolatile(ne.expression);
      })) {
    return false;
  }
  if (rg::any_of(e.grouping_sets, ExprHasVolatile) ||
      rg::any_of(e.partition_by, ExprHasVolatile)) {
    return false;
  }
  return rg::all_of(node.kids, [](const NodePtr& k) {
    return k && CanCloneForMagicDomain(*k);
  });
}

bool DemandGuardSafeToDuplicate(const Expr& guard) {
  return !guard ||
         (!ContainsVolatileCall(guard) && !ContainsParameterSlot(guard));
}

bool IsDirectAggExpr(const NamedExpression& ne) {
  return ne.expression && ne.expression->Type() == TT::kAggregateExp;
}

MagicDomain BuildMagicDomain(const LogicalNode& outer,
                             const std::vector<CorrEq>& eqs,
                             const Expr& demand_guard) {
  const Str prefix = NextMagicTag("$magic_d_");
  MagicDomain dom;
  for (const Str& r : outer.relations) {
    dom.rel_map.emplace(r, prefix + "_" + r);
  }
  NodePtr cur = CloneRenamedNode(outer, dom.rel_map);
  if (demand_guard) {
    Expr guard_d = RewriteExprRels(demand_guard, dom.rel_map);
    cur = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(guard_d)},
        std::move(cur), "magic_guard");
  }
  std::vector<NamedExpression> proj_targets;
  StrSet seen_names;
  proj_targets.reserve(eqs.size());
  dom.domain_cols.reserve(eqs.size());
  for (size_t i = 0; i < eqs.size(); ++i) {
    Expr oe_d = RewriteExprRels(eqs[i].outer_expr, dom.rel_map);
    Str name = "__d_" + std::to_string(i);
    if (!seen_names.insert(name).second) {
      name += "_" + std::to_string(i);
    }
    proj_targets.emplace_back(name, std::move(oe_d));
    dom.domain_cols.emplace_back("", std::move(name));
  }
  cur = MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection, .target_list = std::move(proj_targets)},
      std::move(cur), "magic_proj");
  std::vector<NamedExpression> dist_targets;
  dist_targets.reserve(dom.domain_cols.size());
  for (const Col& dc : dom.domain_cols) {
    dist_targets.emplace_back(dc.name, ColumnValueExp(dc));
  }
  dom.node = MakeUnaryLogicalNode(
      LE{.operation = LO::kDistinct, .target_list = std::move(dist_targets)},
      std::move(cur), "magic_distinct");
  return dom;
}

std::vector<Col> CollectNodeOutputCols(
    const LogicalNode& node,  // NOLINT(misc-no-recursion)
    const cascades::Memo* ctx_memo) {
  std::vector<Col> out;
  if (!node.expr.target_list.empty()) {
    out.reserve(node.expr.target_list.size());
    for (const NamedExpression& ne : node.expr.target_list) {
      out.emplace_back("", ne.name);
    }
    return out;
  }
  if (node.expr.output_schema.ColumnCount() > 0) {
    out.reserve(node.expr.output_schema.ColumnCount());
    for (size_t i = 0; i < node.expr.output_schema.ColumnCount(); ++i) {
      out.push_back(node.expr.output_schema.GetColumn(i).Name());
    }
    return out;
  }
  if (node.expr.operation == LO::kScan && ctx_memo != nullptr) {
    const auto& schemas = ctx_memo->GetTableSchemas();
    if (const auto it = schemas.find(node.expr.table); it != schemas.end()) {
      out.reserve(it->second.ColumnCount());
      for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
        out.push_back(it->second.GetColumn(i).Name());
      }
    }
    return out;
  }
  for (const NodePtr& k : node.kids) {
    if (k) {
      auto kc = CollectNodeOutputCols(*k, ctx_memo);
      out.insert(out.end(), std::make_move_iterator(kc.begin()),
                 std::make_move_iterator(kc.end()));
    }
  }
  return out;
}

std::vector<NamedExpression> BuildCoalescedOutputs(
    const std::vector<Col>& pass_cols,
    const std::vector<NamedExpression>& agg_targets,
    const std::vector<Col>& group_cols) {
  std::vector<NamedExpression> out;
  out.reserve(pass_cols.size() + group_cols.size() + agg_targets.size());
  for (const Col& pc : pass_cols) {
    out.emplace_back(pc.name, ColumnValueExp(pc));
  }
  for (const Col& gc : group_cols) {
    out.emplace_back(gc.name, ColumnValueExp(gc));
  }
  for (const NamedExpression& a : agg_targets) {
    Expr ref = ColumnValueExp(Col("", a.name));
    if (IsCountAgg(a)) {
      out.emplace_back(
          a.name,
          FunctionCallExp("COALESCE", {std::move(ref),
                                       ConstantValueExp(Value(int64_t{0}))}));
    } else {
      out.emplace_back(a.name, std::move(ref));
    }
  }
  return out;
}

bool TryDecorrelateSelection(NodePtr& node, JoinKind kind,
                             const cascades::Memo* ctx_memo,
                             const DecorrelateOptions& options) {
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  if (inner->expr.operation != LO::kSelection || inner->kids.size() != 1 ||
      !rd::HasPred(inner->expr) || inner->sample_barrier) {
    return false;
  }
  if (NodeRefsRels(*inner->kids[0], outer_set)) {
    return false;
  }
  const StrSet inner_set(inner->kids[0]->relations.begin(),
                         inner->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*inner->expr.predicate, outer_set, inner_set,
                            &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs)) {
    return false;
  }
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  if (options.demand_guard) {
    if (kind == JoinKind::kInner || !CanCloneForMagicDomain(*node->kids[0]) ||
        !DemandGuardSafeToDuplicate(options.demand_guard)) {
      return false;
    }
    std::vector<CorrEq> eqs;
    for (const Expr& cc : corr_conjs) {
      if (auto eq = ExtractCorrEq(cc, outer_set, inner_set)) {
        eqs.push_back(std::move(*eq));
      } else {
        return false;
      }
    }
    if (node->kids[0]->relations.size() * 2 + inner_set.size() >
        kMaxMemoRelationsForMagicDomain) {
      return false;
    }
    NodePtr e_local = std::move(inner->kids[0]);
    if (!local_conjs.empty()) {
      e_local =
          MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                  .predicate = CombineConjuncts(local_conjs)},
                               std::move(e_local), "decorr_local");
    }
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard);
    Exprs dom_preds;
    for (size_t i = 0; i < eqs.size(); ++i) {
      dom_preds.push_back(BinaryExpressionExp(
          eqs[i].inner_expr, BO::kEquals, ColumnValueExp(dom.domain_cols[i])));
    }
    StrVec semi_rels = rd::UnionRels(e_local->relations, dom.node->relations);
    std::vector<NodePtr> semi_kids;
    semi_kids.push_back(std::move(e_local));
    semi_kids.push_back(std::move(dom.node));
    NodePtr guarded_inner = MakeLogicalNode(
        LE{.operation = LO::kSemiJoin,
           .predicate = CombineConjuncts(dom_preds)},
        std::move(semi_kids), std::move(semi_rels), "magic_semi");
    Expr combined = CombinePreds(
        CombinePreds(wrap_is_true ? WrapIsTrue(options.demand_guard)
                                  : options.demand_guard,
                     WrapCorrList(corr_conjs, wrap_is_true)),
        node->expr.predicate.value_or(nullptr));
    auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
    StrVec join_rels =
        rd::UnionRels(node->kids[0]->relations, guarded_inner->relations);
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(node->kids[0]));
    jkids.push_back(std::move(guarded_inner));
    node = MakeLogicalNode(
        LE{.operation = op, .predicate = combined, .join_type = jt},
        std::move(jkids), std::move(join_rels), "decorr_guarded_sel");
    return true;
  }
  NodePtr new_inner = std::move(inner->kids[0]);
  if (!local_conjs.empty()) {
    new_inner =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = CombineConjuncts(local_conjs)},
                             std::move(new_inner), "decorr_local");
  }
  const Expr combined = CombinePreds(WrapCorrList(corr_conjs, wrap_is_true),
                                     node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = combined;
  node->expr.correlated_columns.clear();
  node->kids[1] = std::move(new_inner);
  node->is_base_group = false;
  return true;
}

bool TryDecorrelateProjectionOverSelection(NodePtr& node, JoinKind kind,
                                           const cascades::Memo* ctx_memo,
                                           const DecorrelateOptions& options) {
  // Fail closed when a demand_guard requires Magic Set D filtering.
  if (options.demand_guard) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  if (inner->expr.operation != LO::kProjection || inner->kids.size() != 1 ||
      TargetsTouchRels(inner->expr.target_list, outer_set)) {
    return false;
  }
  NodePtr& sel = inner->kids[0];
  if (!sel || sel->expr.operation != LO::kSelection || sel->kids.size() != 1 ||
      !rd::HasPred(sel->expr) || sel->sample_barrier ||
      NodeRefsRels(*sel->kids[0], outer_set)) {
    return false;
  }
  const StrSet inner_set(sel->kids[0]->relations.begin(),
                         sel->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*sel->expr.predicate, outer_set, inner_set,
                            &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs)) {
    return false;
  }
  // Ensure every inner column referenced by corr_conjs survives the Projection
  // (for kSemi/kAnti/kMark we can append missing pass-through columns).
  StrSet projected_cols;
  for (const NamedExpression& ne : inner->expr.target_list) {
    if (ne.expression && ne.expression->Type() == TT::kColumnValue) {
      const Col c = ne.expression->AsColumnValue().GetColumnName();
      projected_cols.insert(c.ToString());
    }
  }
  for (const Expr& cc : corr_conjs) {
    for (const Col& c : cc->TouchedColumns()) {
      if (inner_set.contains(c.schema) &&
          !projected_cols.contains(c.ToString())) {
        if (kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
            kind == JoinKind::kNullAwareAnti || kind == JoinKind::kMark) {
          inner->expr.target_list.emplace_back(c.name, ColumnValueExp(c));
          projected_cols.insert(c.ToString());
        } else {
          return false;
        }
      }
    }
  }
  NodePtr base = std::move(sel->kids[0]);
  if (!local_conjs.empty()) {
    base = MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                   .predicate = CombineConjuncts(local_conjs)},
                                std::move(base), "decorr_local");
  }
  inner->kids[0] = std::move(base);
  inner->is_base_group = false;
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  const Expr combined = CombinePreds(WrapCorrList(corr_conjs, wrap_is_true),
                                     node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, combined != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = combined;
  node->expr.correlated_columns.clear();
  node->is_base_group = false;
  return true;
}

bool TryDecorrelateAggregation(NodePtr& node, JoinKind kind,
                               const cascades::Memo* ctx_memo,
                               const DecorrelateOptions& options) {
  if (kind != JoinKind::kInner && kind != JoinKind::kLeftOuter &&
      kind != JoinKind::kSingle && kind != JoinKind::kSemi &&
      kind != JoinKind::kAnti) {
    return false;
  }
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  Expr having_pred;
  LogicalNode* agg = inner.get();
  if (inner->expr.operation == LO::kSelection && inner->kids.size() == 1 &&
      rd::HasPred(inner->expr) && !inner->sample_barrier) {
    having_pred = *inner->expr.predicate;
    if (ExprTouchesRels(having_pred, outer_set)) {
      return false;
    }
    agg = inner->kids[0].get();
  }
  if (!agg || agg->expr.operation != LO::kAggregation ||
      agg->kids.size() != 1 || agg->sample_barrier ||
      TargetsTouchRels(agg->expr.target_list, outer_set) ||
      rg::any_of(agg->expr.grouping_sets, [&](const Expr& g) {
        return ExprTouchesRels(g, outer_set);
      })) {
    return false;
  }
  NodePtr& sel_or_base = agg->kids[0];
  if (!sel_or_base || sel_or_base->expr.operation != LO::kSelection ||
      sel_or_base->kids.size() != 1 || !rd::HasPred(sel_or_base->expr) ||
      sel_or_base->sample_barrier ||
      NodeRefsRels(*sel_or_base->kids[0], outer_set)) {
    return false;
  }
  const StrSet inner_set(sel_or_base->kids[0]->relations.begin(),
                         sel_or_base->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*sel_or_base->expr.predicate, outer_set, inner_set,
                            &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs)) {
    return false;
  }
  std::vector<CorrEq> eqs;
  eqs.reserve(corr_conjs.size());
  for (const Expr& cc : corr_conjs) {
    auto eq = ExtractCorrEq(cc, outer_set, inner_set);
    if (!eq.has_value()) {
      return false;
    }
    eqs.push_back(std::move(*eq));
  }
  const bool is_global = agg->expr.grouping_sets.empty();
  if (is_global) {
    if (kind != JoinKind::kLeftOuter && kind != JoinKind::kSingle) {
      return false;
    }
    // Fail closed on wrapped expressions like COUNT(*)+1 or COALESCE(SUM,0)
    // whose empty-group value is not NULL or COUNT/COUNTIF -> 0.
    if (!rg::all_of(agg->expr.target_list, IsDirectAggExpr)) {
      return false;
    }
  }
  if (options.demand_guard && kind == JoinKind::kInner) {
    return false;
  }
  const bool has_count =
      rg::any_of(agg->expr.target_list,
                 [](const NamedExpression& ne) { return IsCountAgg(ne); });
  const bool need_magic_for_having = is_global && having_pred != nullptr;
  const bool need_magic_for_guard = options.demand_guard != nullptr;
  const bool use_magic_cost =
      options.enable_cost_based_magic_sets &&
      ShouldUseMagicSetDomain(options.domain_rows_hint, options.inner_rows_hint,
                              options.inner_cost_hint, options.inner_volatile);
  const bool can_magic =
      node->kids[0]->relations.size() * 2 + inner_set.size() <=
          kMaxMemoRelationsForMagicDomain &&
      CanCloneForMagicDomain(*node->kids[0]) &&
      DemandGuardSafeToDuplicate(options.demand_guard);
  const bool use_magic =
      (need_magic_for_having || need_magic_for_guard || use_magic_cost) &&
      can_magic;
  if ((need_magic_for_having || need_magic_for_guard) && !use_magic) {
    return false;
  }

  NodePtr e_local = std::move(sel_or_base->kids[0]);
  if (!local_conjs.empty()) {
    e_local =
        MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                .predicate = CombineConjuncts(local_conjs)},
                             std::move(e_local), "decorr_local");
  }

  std::vector<Expr> new_groups = agg->expr.grouping_sets;
  std::vector<Col> added_group_cols;
  for (const CorrEq& eq : eqs) {
    const Str id = rd::ExpressionIdentity(eq.inner_expr);
    const bool already = rg::any_of(new_groups, [&](const Expr& g) {
      return rd::ExpressionIdentity(g) == id;
    });
    if (!already) {
      new_groups.push_back(eq.inner_expr);
      added_group_cols.push_back(eq.inner_col);
    }
  }
  const std::vector<NamedExpression> orig_aggs = agg->expr.target_list;

  // Subcase D1: Global aggregation with HAVING — preserve empty correlation
  // groups via Magic Set domain D:
  //   D = Distinct(Project(corr_outer_exprs, [Selection(guard,)] outer))
  //   agg = Aggregation(C_inner, A)(e_local)
  //   lj = D LEFT JOIN agg ON d_i IS NOT DISTINCT FROM inner_i
  //   proj = Projection(d_i, COALESCE(cnt, 0), other_aggs)(lj)
  //   filtered = Selection(having)(proj)
  //   Join(outer, filtered, outer_i IS NOT DISTINCT FROM d_i [AND pred])
  if (need_magic_for_having) {
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard);
    NodePtr agg_node =
        MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                                .target_list = orig_aggs,
                                .grouping_sets = std::move(new_groups)},
                             std::move(e_local), "decorr_agg_having");
    Exprs d_to_agg_preds;
    Exprs outer_to_d_preds;
    d_to_agg_preds.reserve(eqs.size());
    outer_to_d_preds.reserve(eqs.size());
    for (size_t i = 0; i < eqs.size(); ++i) {
      const Expr dref = ColumnValueExp(dom.domain_cols[i]);
      // Use SQL '=' between D and agg so NULL correlation keys do not match
      // NULL rows in r (preserving empty-group COUNT(*)=0 for outer NULLs).
      d_to_agg_preds.push_back(
          BinaryExpressionExp(dref, BO::kEquals, eqs[i].inner_expr));
      // Use IS NOT DISTINCT FROM when rejoining outer to D so outer NULL/NaN
      // rows still attach to their empty-group row in D.
      outer_to_d_preds.push_back(
          BinaryExpressionExp(eqs[i].outer_expr, BO::kIsNotDistinctFrom, dref));
    }
    StrVec lj_rels = rd::UnionRels(dom.node->relations, agg_node->relations);
    std::vector<NodePtr> lj_kids;
    lj_kids.push_back(std::move(dom.node));
    lj_kids.push_back(std::move(agg_node));
    NodePtr lj = MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = CombineConjuncts(d_to_agg_preds),
           .join_type = 0},
        std::move(lj_kids), std::move(lj_rels), "decorr_empty_grp_lj");
    NodePtr proj = MakeUnaryLogicalNode(LE{.operation = LO::kProjection,
                                           .target_list = BuildCoalescedOutputs(
                                               {}, orig_aggs, dom.domain_cols)},
                                        std::move(lj), "decorr_coalesce_cnt");
    NodePtr filtered = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = having_pred},
        std::move(proj), "decorr_having");
    const Expr final_pred = CombinePreds(
        CombinePreds(options.demand_guard, CombineConjuncts(outer_to_d_preds)),
        node->expr.predicate.value_or(nullptr));
    auto [op, jt] = EncodeJoinOp(
        kind == JoinKind::kSingle ? JoinKind::kLeftOuter : kind, true);
    StrVec root_rels =
        rd::UnionRels(node->kids[0]->relations, filtered->relations);
    std::vector<NodePtr> rkids;
    rkids.push_back(std::move(node->kids[0]));
    rkids.push_back(std::move(filtered));
    node = MakeLogicalNode(
        LE{.operation = op, .predicate = final_pred, .join_type = jt},
        std::move(rkids), std::move(root_rels), "decorr_having_magic");
    return true;
  }

  // Optional Magic Set semi-join domain injection before Aggregation (D2/D3).
  if (use_magic) {
    MagicDomain dom =
        BuildMagicDomain(*node->kids[0], eqs, options.demand_guard);
    Exprs dom_preds;
    dom_preds.reserve(eqs.size());
    for (size_t i = 0; i < eqs.size(); ++i) {
      dom_preds.push_back(BinaryExpressionExp(
          eqs[i].inner_expr, BO::kEquals, ColumnValueExp(dom.domain_cols[i])));
    }
    StrVec semi_rels = rd::UnionRels(e_local->relations, dom.node->relations);
    std::vector<NodePtr> skids;
    skids.push_back(std::move(e_local));
    skids.push_back(std::move(dom.node));
    e_local =
        MakeLogicalNode(LE{.operation = LO::kSemiJoin,
                           .predicate = CombineConjuncts(dom_preds)},
                        std::move(skids), std::move(semi_rels), "magic_semi");
  }

  NodePtr agg_node =
      MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                              .target_list = orig_aggs,
                              .grouping_sets = std::move(new_groups)},
                           std::move(e_local), "decorr_agg");
  if (having_pred != nullptr) {
    agg_node = MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = having_pred},
        std::move(agg_node), "decorr_having");
  }

  // Subcase D2: Global agg without HAVING (COUNT-bug safe via LeftOuter +
  // COALESCE(cnt, 0); non-COUNT aggs remain NULL on empty groups).
  if (is_global) {
    const std::vector<Col> outer_cols =
        has_count ? CollectNodeOutputCols(*node->kids[0], ctx_memo)
                  : std::vector<Col>{};
    if (has_count) {
      if (outer_cols.empty()) {
        return false;
      }
      StrSet agg_names;
      for (const NamedExpression& a : orig_aggs) {
        agg_names.insert(a.name);
      }
      if (rg::any_of(outer_cols, [&](const Col& c) {
            return agg_names.contains(c.name);
          })) {
        return false;
      }
    }
    const Expr jpred = CombinePreds(
        CombinePreds(options.demand_guard, CombineConjuncts(corr_conjs)),
        node->expr.predicate.value_or(nullptr));
    StrVec root_rels =
        rd::UnionRels(node->kids[0]->relations, agg_node->relations);
    std::vector<NodePtr> rkids;
    rkids.push_back(std::move(node->kids[0]));
    rkids.push_back(std::move(agg_node));
    NodePtr joined = MakeLogicalNode(
        LE{.operation = LO::kOuterJoin, .predicate = jpred, .join_type = 0},
        std::move(rkids), std::move(root_rels), "decorr_global_agg_lj");
    if (has_count) {
      joined = MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = BuildCoalescedOutputs(outer_cols, orig_aggs, {})},
          std::move(joined), "decorr_coalesce_cnt");
    }
    node = std::move(joined);
    return true;
  }

  // Subcase D3: Grouped agg (no empty-group issue).
  const Expr jpred = CombinePreds(
      CombinePreds(options.demand_guard, CombineConjuncts(corr_conjs)),
      node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
  StrVec root_rels =
      rd::UnionRels(node->kids[0]->relations, agg_node->relations);
  std::vector<NodePtr> rkids;
  rkids.push_back(std::move(node->kids[0]));
  rkids.push_back(std::move(agg_node));
  node = MakeLogicalNode(
      LE{.operation = op, .predicate = jpred, .join_type = jt},
      std::move(rkids), std::move(root_rels), "decorr_grouped_agg");
  return true;
}

bool TryDecorrelateLimitOrTopN(NodePtr& node, JoinKind kind,
                               const cascades::Memo* ctx_memo,
                               const DecorrelateOptions& options) {
  const StrSet outer_set(node->kids[0]->relations.begin(),
                         node->kids[0]->relations.end());
  NodePtr& inner = node->kids[1];
  const LO lop = inner->expr.operation;
  if ((lop != LO::kLimit && lop != LO::kTopN) || inner->kids.size() != 1 ||
      inner->sample_barrier) {
    return false;
  }
  const std::optional<size_t> limit_count = inner->expr.limit_count;
  const size_t limit_offset = inner->expr.limit_offset;
  if (inner->expr.with_ties || options.demand_guard != nullptr) {
    return false;
  }
  std::vector<WindowOrderTerm> order_terms;
  NodePtr* below = &inner->kids[0];
  if (lop == LO::kTopN) {
    for (size_t i = 0; i < inner->expr.target_list.size(); ++i) {
      if (ExprTouchesRels(inner->expr.target_list[i].expression, outer_set)) {
        return false;
      }
      order_terms.push_back(
          WindowOrderTerm{.expression = inner->expr.target_list[i].expression,
                          .ascending = i < inner->expr.sort_ascending.size()
                                           ? inner->expr.sort_ascending[i]
                                           : true,
                          .nulls_first = i < inner->expr.sort_nulls_first.size()
                                             ? inner->expr.sort_nulls_first[i]
                                             : std::nullopt});
    }
  } else if (*below && (*below)->expr.operation == LO::kSort &&
             (*below)->kids.size() == 1) {
    for (size_t i = 0; i < (*below)->expr.target_list.size(); ++i) {
      if (ExprTouchesRels((*below)->expr.target_list[i].expression,
                          outer_set)) {
        return false;
      }
      order_terms.push_back(WindowOrderTerm{
          .expression = (*below)->expr.target_list[i].expression,
          .ascending = i < (*below)->expr.sort_ascending.size()
                           ? (*below)->expr.sort_ascending[i]
                           : true,
          .nulls_first = i < (*below)->expr.sort_nulls_first.size()
                             ? (*below)->expr.sort_nulls_first[i]
                             : std::nullopt});
    }
    below = &(*below)->kids[0];
  }
  if (!*below || (*below)->expr.operation != LO::kSelection ||
      (*below)->kids.size() != 1 || !rd::HasPred((*below)->expr) ||
      (*below)->sample_barrier || NodeRefsRels(*(*below)->kids[0], outer_set)) {
    return false;
  }
  const StrSet inner_set((*below)->kids[0]->relations.begin(),
                         (*below)->kids[0]->relations.end());
  Exprs corr_conjs;
  Exprs local_conjs;
  SplitCorrelationConjuncts(*(*below)->expr.predicate, outer_set, inner_set,
                            &corr_conjs, &local_conjs);
  if (corr_conjs.empty() || !AllSafeForPushdown(ctx_memo, corr_conjs)) {
    return false;
  }

  // EXISTS / NOT EXISTS with OFFSET 0 and LIMIT >= 1 (or unbounded) drops
  // LIMIT when order expressions cannot throw or have volatile side effects.
  Exprs order_exprs;
  order_exprs.reserve(order_terms.size());
  for (const WindowOrderTerm& wt : order_terms) {
    order_exprs.push_back(wt.expression);
  }
  if ((kind == JoinKind::kSemi || kind == JoinKind::kAnti) &&
      limit_offset == 0 &&
      (lop == LO::kLimit ? (!limit_count.has_value() || *limit_count >= 1)
                         : (limit_count.has_value() && *limit_count >= 1)) &&
      AllSafeForPushdown(ctx_memo, order_exprs)) {
    NodePtr base = std::move((*below)->kids[0]);
    if (!local_conjs.empty()) {
      base =
          MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                  .predicate = CombineConjuncts(local_conjs)},
                               std::move(base), "decorr_local");
    }
    const Expr jpred = CombinePreds(CombineConjuncts(corr_conjs),
                                    node->expr.predicate.value_or(nullptr));
    auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
    node->expr.operation = op;
    node->expr.join_type = jt;
    node->expr.predicate = jpred;
    node->expr.correlated_columns.clear();
    node->kids[1] = std::move(base);
    node->is_base_group = false;
    return true;
  }

  // Finite LIMIT/OFFSET -> per-correlation-group ROW_NUMBER() + ranking_limit.
  constexpr size_t kMaxInt64 =
      static_cast<size_t>(std::numeric_limits<int64_t>::max());
  if (!limit_count.has_value() || *limit_count == 0 ||
      limit_offset > kMaxInt64 || *limit_count > kMaxInt64 - limit_offset) {
    return false;
  }
  std::vector<CorrEq> eqs;
  Exprs part_exprs;
  eqs.reserve(corr_conjs.size());
  part_exprs.reserve(corr_conjs.size());
  for (const Expr& cc : corr_conjs) {
    auto eq = ExtractCorrEq(cc, outer_set, inner_set);
    if (!eq.has_value()) {
      return false;
    }
    part_exprs.push_back(eq->inner_expr);
    eqs.push_back(std::move(*eq));
  }
  const size_t keep = limit_offset + *limit_count;
  NodePtr base = std::move((*below)->kids[0]);
  if (!local_conjs.empty()) {
    base = MakeUnaryLogicalNode(LE{.operation = LO::kSelection,
                                   .predicate = CombineConjuncts(local_conjs)},
                                std::move(base), "decorr_local");
  }
  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = std::move(part_exprs);
  win_fn->order_by = std::move(order_terms);
  const Str rn_name = "__corr_rn";
  NodePtr win_node =
      MakeUnaryLogicalNode(LE{.operation = LO::kWindow,
                              .target_list = {NamedExpression(rn_name, win_fn)},
                              .ranking_limit = keep},
                           std::move(base), "decorr_limit_win");
  Expr rn_pred =
      BinaryExpressionExp(ColumnValueExp(Col("", rn_name)), BO::kLessThanEquals,
                          ConstantValueExp(Value(static_cast<int64_t>(keep))));
  if (limit_offset > 0) {
    rn_pred = BinaryExpressionExp(
        rn_pred, BO::kAnd,
        BinaryExpressionExp(
            ColumnValueExp(Col("", rn_name)), BO::kGreaterThan,
            ConstantValueExp(Value(static_cast<int64_t>(limit_offset)))));
  }
  NodePtr filtered = MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = std::move(rn_pred)},
      std::move(win_node), "decorr_limit_filter");
  const bool wrap_is_true =
      (options.mark_null_aware && kind == JoinKind::kMark) ||
      kind == JoinKind::kNullAwareAnti;
  const Expr jpred =
      CombinePreds(CombinePreds(options.demand_guard,
                                WrapCorrList(corr_conjs, wrap_is_true)),
                   node->expr.predicate.value_or(nullptr));
  auto [op, jt] = EncodeJoinOp(kind, jpred != nullptr);
  node->expr.operation = op;
  node->expr.join_type = jt;
  node->expr.predicate = jpred;
  node->expr.correlated_columns.clear();
  node->kids[1] = std::move(filtered);
  node->is_base_group = false;
  return true;
}

}  // namespace

bool ShouldUseMagicSetDomain(double domain_rows, double inner_rows,
                             double inner_cost, bool inner_volatile) {
  if (inner_volatile || domain_rows <= 0.0 || inner_rows <= 0.0 ||
      inner_cost <= 0.0) {
    return false;
  }
  const double sel = std::clamp(domain_rows / inner_rows, 0.01, 1.0);
  // Reuse cascades::DecideCteMaterialization to compare a shared Magic Set
  // semi-join domain against scanning the inner input unfiltered.
  const cascades::CteCostProfile prof{
      .name = "magic_domain",
      .ref_count = 2,
      .is_recursive = false,
      .is_volatile = false,
      .base_compute_cost = inner_cost,
      .output_rows = domain_rows,
      .avg_row_bytes = 64.0,
      .per_ref_pushdown_sel = {sel, sel},
  };
  const cascades::CteDecision d = cascades::DecideCteMaterialization(prof);
  return sel < 0.25 && d.inline_cost < d.materialize_cost;
}

bool DecorrelateApplyNode(NodePtr& node, const cascades::Memo* context_memo,
                          const DecorrelateOptions& options) {
  if (!node || node->expr.operation != LO::kApply || node->kids.size() != 2 ||
      node->expr.derived_plan != nullptr) {
    return false;
  }
  const auto& outer = *node->kids[0];
  const auto& inner = *node->kids[1];
  if (!rd::RelsDisjoint(outer.relations, inner.relations) ||
      rd::UnionRels(outer.relations, inner.relations) != node->relations) {
    return false;
  }
  const auto kind_opt = DecodeApplyKind(node->expr.join_type);
  if (!kind_opt.has_value()) {
    return false;
  }
  const JoinKind kind = *kind_opt;
  const StrSet outer_set(outer.relations.begin(), outer.relations.end());

  // Case A: Uncorrelated inner (when no demand_guard forces domain filtering).
  if (!NodeRefsRels(inner, outer_set)) {
    if (options.demand_guard) {
      return false;
    }
    const bool has_pred = rd::HasPred(node->expr);
    auto [op, jt] = EncodeJoinOp(kind, has_pred);
    node->expr.operation = op;
    node->expr.join_type = jt;
    node->expr.correlated_columns.clear();
    node->is_base_group = false;
    return true;
  }

  // Case D: Correlated Aggregation (COUNT bug + HAVING empty group + Magic
  // Set).
  if (TryDecorrelateAggregation(node, kind, context_memo, options)) {
    return true;
  }
  // Case E: Correlated Limit / TopN (per-group ROW_NUMBER + ranking_limit).
  if (TryDecorrelateLimitOrTopN(node, kind, context_memo, options)) {
    return true;
  }
  // Case B: Correlated Selection directly under Apply (with IS TRUE / guard D).
  if (TryDecorrelateSelection(node, kind, context_memo, options)) {
    return true;
  }
  // Case C: Correlated Selection beneath uncorrelated Projection.
  if (TryDecorrelateProjectionOverSelection(node, kind, context_memo,
                                            options)) {
    return true;
  }
  return false;
}

size_t DecorrelateTree(NodePtr& root,  // NOLINT(misc-no-recursion)
                       const cascades::Memo* context_memo,
                       const DecorrelateOptions& options) {
  if (!root || root->expr.operation == LO::kEmpty) {
    return 0;
  }
  size_t rw = 0;
  // Do not forward root-specific demand_guard/mark_null_aware into nested
  // kApply subtrees whose outer scope may differ.
  for (NodePtr& kid : root->kids) {
    rw += DecorrelateTree(kid, context_memo, DecorrelateOptions{});
  }
  if (DecorrelateApplyNode(root, context_memo, options)) {
    ++rw;
  }
  return rw;
}

}  // namespace tinylamb::normalize
