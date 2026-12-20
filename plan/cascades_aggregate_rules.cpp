/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <cstddef>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades::rule_detail {
namespace {

namespace rg = std::ranges;
using Op = LogicalOperator;
using Tag = TypeTag;
using BO = BinaryOperation;
using AT = AggregationType;
using VT = ValueType;
using GId = GroupId;
using GIds = std::initializer_list<GId>;
using LE = LogicalExpression;
using Expr = Expression;
using OptExpr = std::optional<Expr>;
using Col = ColumnName;
using NE = NamedExpression;
using Str = std::string;
using SV = std::string_view;
using StrVec = std::vector<Str>;
using StrSet = std::unordered_set<Str>;
using TVec = std::vector<NE>;
using AggVec = std::vector<const AggregateExpression*>;
using Bld = RuleBuilder;

bool ScalarDom(VT t) { return OneOf(t, VT::kInt64, VT::kDate, VT::kVarChar); }
bool SafeScalar(const Expr& e) {
  return e && !ContainsAggregate(e) && !TreeContainsWindowCall(e) &&
         SafeToReduceEvaluationCount(e);
}
bool PlainSingle(const Memo& m, GId gid) {
  const auto& grp = m.Get(gid);
  return grp.relations.size() == 1 && !grp.filter && !grp.sample_barrier;
}
GId DeriveSideJoin(const Bld& b, const StrVec& rels, SV pfx, int s, GId a,
                   GId c, const OptExpr& p, GIds forbid) {
  return b.DeriveBin(rels, pfx, Op::kJoin, s == 0 ? a : c, s == 0 ? c : a, p,
                     forbid);
}
SV BasicAggName(AT t) {
  return t == AT::kSum     ? "SUM"
         : t == AT::kAvg   ? "AVG"
         : t == AT::kMin   ? "MIN"
         : t == AT::kMax   ? "MAX"
         : t == AT::kCount ? "COUNT"
                           : "";
}
bool CollectSchemas(const Expr& e, StrSet* out, bool allow_star = false) {
  return !e || rg::all_of(e->TouchedColumns(), [&](const Col& c) {
    if (c.name == "*" || c.schema.empty()) {
      return allow_star && c.name == "*";
    }
    out->insert(c.schema);
    return true;
  });
}
std::vector<Col> ColKeys(const std::vector<Expr>& exprs) {
  std::vector<Col> out;
  for (const Expr& e : exprs) {
    if (IsCol(e)) {
      out.push_back(ColOf(e));
    }
  }
  return out;
}
OptExpr TransformExpr(const Expr& e, const auto& map_col,
                      bool no_cplx = false) {
  if (!e || e->Type() == Tag::kColumnValue) {
    return e ? map_col(e, ColOf(e)) : OptExpr(e);
  }
  const Tag t = e->Type();
  if (no_cplx && (t == Tag::kQueryExp || t == Tag::kAggregateExp ||
                  t == Tag::kWindowFunctionExp)) {
    return std::nullopt;
  }
  std::vector<Expr> kids = ExpressionChildren(e);
  bool changed = false;
  for (Expr& k : kids) {
    auto rk = TransformExpr(k, map_col, no_cplx);
    if (!rk) {
      return std::nullopt;
    }
    changed = changed || rk->get() != k.get();
    k = std::move(*rk);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

void ForEachHavingAgg(const Bindings& bd, Memo& m, GId g, const LE& expr,
                      SV agg_tag, SV child_tag, bool with_keys, auto&& fn) {
  const GId agg_id = bd.at("agg");
  if (!expr.predicate.has_value() || !*expr.predicate || agg_id == g ||
      Tagged(m, agg_id, agg_tag)) {
    return;
  }
  const Bld b{m, g};
  const Expr h_pred = *expr.predicate;
  const TVec s_tgt = expr.target_list;
  const Schema s_sch = expr.output_schema;
  ForEachOp(m, agg_id, Op::kAggregation, 1, [&](const LE& agg) {
    const GId cid = agg.children[0];
    const auto res =
        (HasPred(agg) || cid == g || cid == agg_id || Tagged(m, cid, child_tag))
            ? OptExpr{}
            : ResolveHavingThroughOutputs(h_pred, agg.target_list);
    if (!res || !*res) {
      return;
    }
    bool ok = true;
    AggVec aggs;
    std::vector<Col> bare;
    auto visit = [&](const Expr& e) {
      CollectAggregatesAndValidate(e, &aggs, &ok);
      CollectNonAggregateColumns(e, &bare, &ok);
    };
    rg::for_each(agg.target_list, visit, &NE::expression);
    visit(*res);
    const auto keys = ColKeys(agg.grouping_sets);
    const bool in_keys =
        ok && rg::all_of(bare, [&](const Col& uc) {
          return rg::any_of(keys, [&](const Col& gk) {
            return uc == gk || ((uc.schema.empty() || gk.schema.empty()) &&
                                IdentifierEquals(uc.name, gk.name));
          });
        });
    if (in_keys && with_keys) {
      rg::for_each(agg.grouping_sets, visit);
      rg::for_each(agg.partition_by, visit);
    }
    if (!in_keys || !ok || aggs.empty()) {
      return;
    }
    std::optional<Str> fp;
    auto emit = [&](GId nc) {
      if (nc != kInvalidGroup) {
        const Str& f =
            fp ? *fp : fp.emplace(TargetListFingerprint(agg.target_list));
        const GId na =
            b.Derive(m.Get(g).relations, Str(agg_tag) + GroupIdsTag({nc}) + f,
                     WithChild(agg, nc), {nc}, true);
        b.Emit(MakeLE(Op::kSelection, {na}, h_pred, s_tgt, s_sch));
      }
    };
    fn(b, agg_id, cid, *res, aggs, bare, emit);
  });
}

void DistinctIdemAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  if (expr.target_list.empty() || bd.at("input") == g) {
    return;
  }
  bool changed = false;
  LE out = expr;
  rg::for_each(out.target_list, [&](NE& t) {
    t.expression = StripRedundantDistinctInExpr(t.expression, &changed);
  });
  if (out.predicate.has_value() && *out.predicate) {
    out.predicate = StripRedundantDistinctInExpr(*out.predicate, &changed);
  }
  if (changed) {
    m.AddExpression(g, std::move(out));
  }
}

void JoinToSemiIdemAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (expr.target_list.empty() || in_id == g ||
      Tagged(m, in_id, "idempotent_agg_semi:") ||
      rg::any_of(m.Get(in_id).expressions,
                 [](const LE& c) { return c.operation == Op::kSemiJoin; }) ||
      rg::any_of(expr.target_list, [](const NE& t) { return !t.expression; })) {
    return;
  }
  bool ok = true;
  AggVec aggs;
  StrSet schemas;
  auto visit = [&](const Expr& e) {
    CollectAggregatesAndValidate(e, &aggs, &ok);
    ok = ok && CollectSchemas(e, &schemas);
  };
  rg::for_each(expr.grouping_sets, visit);
  rg::for_each(expr.partition_by, visit);
  rg::for_each(expr.target_list, visit, &NE::expression);
  if (expr.predicate.has_value() && *expr.predicate) {
    visit(*expr.predicate);
  }
  if (!ok || aggs.empty() || schemas.empty() ||
      !rg::all_of(aggs, [](const auto* a) {
        return IsMultiplicityInsensitiveAggregate(*a);
      })) {
    return;
  }
  const Bld b{m, g};
  const StrVec in_rels = m.Get(in_id).relations;
  ForEachOp<true>(m, in_id, Op::kJoin, 2, [&](const LE& j) {
    if (SafePlannerExpression(m, *j.predicate)) {
      const GId l = j.children[0], r = j.children[1];
      const bool on_l = AllIn(schemas, RelSet(m.Get(l).relations));
      if (on_l != AllIn(schemas, RelSet(m.Get(r).relations))) {
        b.Emit(WithChild(
            expr,
            b.DeriveBin(in_rels, "idempotent_agg_semi:", Op::kSemiJoin,
                        on_l ? l : r, on_l ? r : l, j.predicate, {in_id})));
      }
    }
  });
}

void HavingExtremumPush(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  ForEachHavingAgg(
      bd, m, g, expr,
      "agg-having-extremum-pushed:", "sel-having-extremum:", false,
      [&](const Bld& b, GId agg_id, GId in_id, const Expr& res,
          const AggVec& aggs, const std::vector<Col>&, const auto& emit) {
        const AT ext = aggs[0]->GetType();
        if ((ext != AT::kMax && ext != AT::kMin) || !IsCol(aggs[0]->Child())) {
          return;
        }
        const Col col = ColOf(aggs[0]->Child());
        const auto dom = ResolveMemoColumnType(m, col);
        if (!dom || !ScalarDom(*dom) || !rg::all_of(aggs, [&](const auto* a) {
              return a->GetType() == ext && SimpleAgg(*a) &&
                     IsCol(a->Child()) && ColOf(a->Child()) == col;
            })) {
          return;
        }
        std::vector<Expr> bounds;
        for (const Expr& conj : SplitConjuncts(res)) {
          if (!conj || conj->Type() != Tag::kBinaryExp) {
            continue;
          }
          const auto& bin = conj->AsBinaryExpression();
          const bool sw = IsConst(bin.Left());
          const Expr& lhs = sw ? bin.Right() : bin.Left();
          const Expr& rhs = sw ? bin.Left() : bin.Right();
          const BO op = sw ? MirrorCmp(bin.Op()) : bin.Op();
          const bool ok_b =
              (ext == AT::kMax &&
               (op == BO::kGreaterThan || op == BO::kGreaterThanEquals)) ||
              (ext == AT::kMin &&
               (op == BO::kLessThan || op == BO::kLessThanEquals));
          if (ok_b && lhs && lhs->Type() == Tag::kAggregateExp &&
              IsConst(rhs) && !ContainsParameterSlot(rhs)) {
            const Value& cv = rhs->AsConstantValue().GetValue();
            if (!cv.IsNull() && cv.type == *dom && cv.Collation() == 0 &&
                CollationOfExpression(lhs) == Collation::kNone &&
                CollationOfExpression(rhs) == Collation::kNone) {
              bounds.push_back(
                  BinaryExpressionExp(ColumnValueExp(col), op, rhs));
            }
          }
        }
        if (!bounds.empty()) {
          emit(b.DeriveSel(m.Get(in_id).relations, "sel-having-extremum:",
                           in_id, Canon(bounds), {agg_id, in_id}, true));
        }
      });
}

void OuterToInnerHaving(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  ForEachHavingAgg(
      bd, m, g, expr, "agg-over-demoted-outer:", "demoted_outer_having:", true,
      [&](const Bld& b, GId agg_id, GId j_gid, const Expr& res,
          const AggVec& aggs, const std::vector<Col>& bare, const auto& emit) {
        if (!rg::any_of(SplitConjuncts(res),
                        HavingConjunctRejectsUnmatchedGroup)) {
          return;
        }
        ForEachOp(m, j_gid, Op::kOuterJoin, 2, [&](const LE& j) {
          const GId l = j.children[0], r = j.children[1];
          const StrVec& rv = m.Get(r).relations;
          auto bad = [&](const Col& c) {
            return c.schema.empty() || c.name == "*" || Has(rv, c.schema);
          };
          if (j.join_type == 0 && !rv.empty() && !rg::any_of(bare, bad) &&
              rg::all_of(aggs, [&](const auto* a) {
                return SimpleAgg(*a) && a->Child() &&
                       !BasicAggName(a->GetType()).empty() &&
                       SafePlannerExpression(m, a->Child()) &&
                       IsStrictOnRelations(a->Child(), rv);
              })) {
            const bool hp = HasPred(j);
            emit(b.DeriveBin(m.Get(j_gid).relations, "demoted_outer_having:",
                             hp ? Op::kJoin : Op::kCrossJoin, l, r,
                             hp ? j.predicate : std::nullopt, {agg_id, j_gid}));
          }
        });
      });
}

void EagerAggOverJoin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  const auto& oexprs =
      expr.grouping_sets.empty() ? expr.partition_by : expr.grouping_sets;
  if (expr.target_list.empty() || HasPred(expr) || oexprs.empty() ||
      in_id == g || Tagged(m, g, "eager_pre_agg:") ||
      Tagged(m, in_id, "eager_agg_join:")) {
    return;
  }
  std::vector<Col> okeys;
  StrSet req;
  for (const Expr& k : oexprs) {
    if (!IsCol(k) || ColOf(k).schema.empty() || ColOf(k).name.empty() ||
        ColOf(k).name == "*") {
      return;
    }
    okeys.push_back(ColOf(k));
    req.insert(ColOf(k).schema);
  }
  TVec pre_tgts, fin_tgts;
  size_t pidx = 0;
  bool has_sum = false;
  for (const NE& t : expr.target_list) {
    if (IsCol(t.expression) && Has(okeys, ColOf(t.expression))) {
      fin_tgts.push_back(t);
      continue;
    }
    if (!t.expression || t.expression->Type() != Tag::kAggregateExp) {
      return;
    }
    const auto& a = t.expression->AsAggregateExpression();
    if (a.Distinct() || !SimpleAgg(a) ||
        (a.GetType() != AT::kCount && a.GetType() != AT::kMin &&
         a.GetType() != AT::kMax && a.GetType() != AT::kSum) ||
        (a.Child() && !IsCol(a.Child()) &&
         !SafePlannerExpression(m, a.Child())) ||
        !CollectSchemas(t.expression, &req, /*allow_star=*/true)) {
      return;
    }
    if (a.GetType() == AT::kSum) {
      has_sum = true;
    }
    Str synth = "$pre_agg_" + IntegerToString(pidx++);
    pre_tgts.emplace_back(synth, CloneAggregate(a, false));
    auto fa = std::make_shared<AggregateExpression>(
        a.GetType() == AT::kCount ? AT::kSum : a.GetType(),
        ColumnValueExp(Col("", synth)), false);
    fa->SetArrayElementSqlType(a.ArrayElementSqlType());
    fin_tgts.emplace_back(t.name, std::move(fa));
  }
  if (pidx == 0) {
    return;
  }
  const Bld b{m, g};
  const Str pre_fp = TargetListFingerprint(pre_tgts);
  auto try_side = [&](const LE& j, int side, const StrVec& sv, const StrSet& sr,
                      const std::vector<std::pair<Col, Col>>& eqs) {
    const GId sid = j.children[side], oid = j.children[1 - side];
    if (Tagged(m, sid, "eager_pre_agg:") || !AllIn(req, sr)) {
      return;
    }
    const bool is_left_outer =
        (j.operation == Op::kOuterJoin && j.join_type == 0);
    if (is_left_outer) {
      // Only push onto the preserved left side (side == 0) when the right side
      // is unique on the join keys (so every left row survives with exact
      // multiplicity 1, making COUNT/MIN/MAX/SUM including INT64 100% exact).
      if (side != 0) {
        return;
      }
      StrSet right_keys;
      for (const auto& p : eqs) {
        right_keys.insert(p.second.ToString());
      }
      if (!m.Get(oid).logical_properties.IsUniqueOn(right_keys)) {
        return;
      }
    } else if (has_sum) {
      // Partial SUM on an inner join could overflow on unmatched keys.
      return;
    }
    StrSet seen, kstrs;
    std::vector<Col> pkeys;
    std::vector<Expr> pgrp, nn;
    Str ktag;
    auto add_key = [&](const Col& c) {
      if (const bool dup = Has(pkeys, c); dup || !seen.insert(c.name).second) {
        return dup;
      }
      pkeys.push_back(c);
      const Str cs = c.ToString();
      kstrs.insert(cs);
      pgrp.push_back(ColumnValueExp(c));
      ktag += cs + ",";
      return true;
    };
    const auto& lp = m.Get(sid).logical_properties;
    auto add_eq = [&](const auto& p) {
      const Col& col = side == 0 ? p.first : p.second;
      if (!is_left_outer && !lp.IsNotNull(col.ToString())) {
        nn.push_back(UnaryExpressionExp(ColumnValueExp(col),
                                        UnaryOperation::kIsNotNull));
      }
      return add_key(col);
    };
    if (!rg::all_of(okeys, add_key) || !rg::all_of(eqs, add_eq) ||
        rg::any_of(lp.candidate_keys, [&](const auto& ck) {
          return !ck.empty() && AllIn(ck, kstrs);
        })) {
      return;
    }
    const GId nng = nn.empty() ? kInvalidGroup
                               : b.DeriveSel(sv, "eager_nn_filter:", sid,
                                             Canon(nn), {sid}, true);
    const GId pre_in = nng != kInvalidGroup ? nng : sid;
    const GId pre_agg =
        b.Derive(sv, "eager_pre_agg:" + GroupIdsTag({pre_in}) + ktag + pre_fp,
                 {.operation = Op::kAggregation,
                  .children = {pre_in},
                  .target_list = pre_tgts,
                  .grouping_sets = std::move(pgrp)},
                 {in_id, sid}, true);
    if (is_left_outer) {
      const GId outer_j =
          b.Derive(m.Get(in_id).relations,
                   "eager_agg_join:" + GroupIdsTag({pre_agg, oid}) +
                       (*j.predicate)->ToString(),
                   {.operation = Op::kOuterJoin,
                    .children = {pre_agg, oid},
                    .predicate = j.predicate,
                    .join_type = 0},
                   {in_id}, false);
      b.Emit(WithChild(expr, outer_j, fin_tgts));
    } else {
      b.Emit(WithChild(
          expr,
          DeriveSideJoin(b, m.Get(in_id).relations, "eager_agg_join:", side,
                         pre_agg, oid, j.predicate, {in_id}),
          fin_tgts));
    }
  };
  auto visit_join = [&](const LE& j) {
    if (!SafePlannerExpression(m, *j.predicate)) {
      return;
    }
    const StrVec& lv = m.Get(j.children[0]).relations;
    const StrVec& rv = m.Get(j.children[1]).relations;
    const StrSet lr = RelSet(lv), rr = RelSet(rv);
    std::vector<std::pair<Col, Col>> eqs;
    for (const Expr& conj : SplitConjuncts(*j.predicate)) {
      const auto eq = MatchColEq(conj);
      if (!eq || eq->first.schema.empty() || eq->second.schema.empty()) {
        return;
      }
      const auto& [lc, rc] = *eq;
      const bool l2r = lr.contains(lc.schema) && rr.contains(rc.schema);
      if (!l2r && !(rr.contains(lc.schema) && lr.contains(rc.schema))) {
        return;
      }
      eqs.emplace_back(l2r ? lc : rc, l2r ? rc : lc);
    }
    if (!eqs.empty()) {
      try_side(j, 0, lv, lr, eqs);
      try_side(j, 1, rv, rr, eqs);
    }
  };
  ForEachOp<true>(m, in_id, Op::kJoin, 2, visit_join);
  ForEachOp<true>(m, in_id, Op::kOuterJoin, 2, visit_join);
}

// GroupJoin: Aggregation(Join(L, R, L.k = R.k)) where L.k is unique on L,
// grouping keys are {L.k}, and all aggregates depend only on R (or COUNT(*)),
// transforms directly into Projection(Join(L, Aggregation(R, group_by={R.k})))
// eliminating the outer Aggregation completely.
void GroupJoinOverUniqueKey(const Bindings& bd, Memo& m, GId g,
                            const LE& expr) {
  const GId in_id = bd.at("input");
  if (expr.target_list.empty() || HasPred(expr) ||
      expr.grouping_sets.size() != 1 || in_id == g ||
      Tagged(m, g, "group_join_pre_agg:") || Tagged(m, in_id, "group_join:")) {
    return;
  }
  const Expr& gk_expr = expr.grouping_sets.front();
  if (!IsCol(gk_expr)) {
    return;
  }
  const Col gk = ColOf(gk_expr);
  if (gk.schema.empty()) {
    return;
  }

  RuleBuilder b(m, g);
  ForEachOp<true>(m, in_id, Op::kJoin, 2, [&](const LE& j) {
    if (!j.predicate || !*j.predicate ||
        !SafePlannerExpression(m, *j.predicate)) {
      return;
    }
    const auto conjs = SplitConjuncts(*j.predicate);
    if (conjs.size() != 1) {
      return;
    }
    const auto eq = MatchColEq(conjs.front());
    if (!eq || eq->first.schema.empty() || eq->second.schema.empty()) {
      return;
    }
    const GId l_id = j.children[0], r_id = j.children[1];
    const StrVec& lv = m.Get(l_id).relations;
    const StrVec& rv = m.Get(r_id).relations;
    const StrSet lr = RelSet(lv), rr = RelSet(rv);
    const auto& [c1, c2] = *eq;
    const bool c1_in_l = lr.contains(c1.schema) && rr.contains(c2.schema);
    const bool c2_in_l = lr.contains(c2.schema) && rr.contains(c1.schema);
    if (!c1_in_l && !c2_in_l) {
      return;
    }
    const Col l_key = c1_in_l ? c1 : c2;
    const Col r_key = c1_in_l ? c2 : c1;
    int dim_side = -1;
    if (gk == l_key &&
        m.Get(l_id).logical_properties.IsUniqueOn({l_key.ToString()})) {
      dim_side = 0;
    } else if (gk == r_key &&
               m.Get(r_id).logical_properties.IsUniqueOn({r_key.ToString()})) {
      dim_side = 1;
    }
    if (dim_side < 0) {
      return;
    }
    const GId dim_id = dim_side == 0 ? l_id : r_id;
    const GId agg_id = dim_side == 0 ? r_id : l_id;
    const Col& dim_key = dim_side == 0 ? l_key : r_key;
    const Col& agg_key = dim_side == 0 ? r_key : l_key;
    const StrVec& agg_rels = m.Get(agg_id).relations;
    const StrSet agg_rel_set = RelSet(agg_rels);

    TVec pre_tgts;
    pre_tgts.emplace_back(agg_key.name, ColumnValueExp(agg_key));
    TVec proj_tgts;
    proj_tgts.reserve(expr.target_list.size());
    size_t agg_idx = 0;
    for (const NE& tgt : expr.target_list) {
      if (!tgt.expression) {
        return;
      }
      if (IsCol(tgt.expression) && ColOf(tgt.expression) == dim_key) {
        proj_tgts.emplace_back(tgt.name.empty() ? dim_key.name : tgt.name,
                               tgt.expression);
        continue;
      }
      if (tgt.expression->Type() != Tag::kAggregateExp) {
        return;
      }
      const auto& ae = tgt.expression->AsAggregateExpression();
      if (ae.Distinct() || !SimpleAgg(ae)) {
        return;
      }
      const auto at = ae.GetType();
      if (at != AT::kCount && at != AT::kSum && at != AT::kMin &&
          at != AT::kMax) {
        return;
      }
      if (ae.Child() != nullptr) {
        for (const Col& tc : ae.Child()->TouchedColumns()) {
          if (tc.schema.empty() || !agg_rel_set.contains(tc.schema)) {
            return;
          }
        }
      }
      const std::string alias =
          tgt.name.empty() ? "$gj_" + std::to_string(agg_idx++) : tgt.name;
      pre_tgts.emplace_back(alias, tgt.expression);
      proj_tgts.emplace_back(alias, ColumnValueExp(Col("", alias)));
    }

    const GId pre_agg =
        b.Derive(agg_rels,
                 "group_join_pre_agg:" + std::to_string(agg_id) + ":" +
                     agg_key.ToString(),
                 {.operation = Op::kAggregation,
                  .children = {agg_id},
                  .target_list = std::move(pre_tgts),
                  .grouping_sets = {ColumnValueExp(agg_key)}},
                 {in_id, agg_id}, true);
    const GId gj = DeriveSideJoin(b, m.Get(in_id).relations,
                                  "group_join:", dim_side == 0 ? 1 : 0, pre_agg,
                                  dim_id, j.predicate, {in_id});
    b.Emit(LE{.operation = Op::kProjection,
              .children = {gj},
              .target_list = std::move(proj_tgts),
              .output_schema = expr.output_schema});
  });
}

bool HasDisjointUnionTag(const std::vector<Col>& gkeys, const StrVec& ucols,
                         const std::vector<TVec>& btgts) {
  return rg::any_of(gkeys, [&](const Col& key) {
    auto eq = [&](const Str& s) { return IdentifierEquals(s, key.name); };
    const auto it = rg::find_if(ucols, eq);
    if (it == ucols.end() ||
        rg::find_if(it + 1, ucols.end(), eq) != ucols.end()) {
      return false;
    }
    const auto pos = static_cast<size_t>(it - ucols.begin());
    std::vector<Value> tags;
    return rg::all_of(btgts, [&](const TVec& bt) {
      const Expr& item = bt[pos].expression;
      const Value* v = IsConst(item) && !ContainsParameterSlot(item)
                           ? &item->AsConstantValue().GetValue()
                           : nullptr;
      if (v == nullptr || v->IsNull() || v->Collation() != 0 ||
          !ScalarDom(v->type) ||
          (!tags.empty() && v->type != tags.front().type) || Has(tags, *v)) {
        return false;
      }
      tags.push_back(*v);
      return true;
    });
  });
}

void DisjointUnionAggBypass(const Bindings& bd, Memo& m, GId g,
                            const LE& expr) {
  const GId in_id = bd.at("input");
  const auto gkeys = ColKeys(expr.grouping_sets);
  if (gkeys.empty() || expr.target_list.empty() || in_id == g ||
      Tagged(m, in_id, "union_all_pushed_aggs:") ||
      Tagged(m, in_id, "disjoint_union_agg_branch_")) {
    return;
  }
  const Bld b{m, g};
  ForEachOp(m, in_id, Op::kUnionAll, 0, [&](const LE& u) {
    const auto ucols =
        u.children.size() >= 2 ? UnionOutputColumnNames(m, u) : std::nullopt;
    if (!ucols) {
      return;
    }
    std::vector<TVec> btgts;
    for (GId cid : u.children) {
      const auto& ex = m.Get(cid).expressions;
      const auto it = rg::find_if(ex, [&](const LE& x) {
        return x.operation == Op::kProjection &&
               x.target_list.size() == ucols->size();
      });
      if (it == ex.end()) {
        return;
      }
      btgts.push_back(it->target_list);
    }
    if (!HasDisjointUnionTag(gkeys, *ucols, btgts)) {
      return;
    }
    std::vector<GId> pushed;
    const Str fp = expr.Fingerprint();
    for (size_t i = 0; i < u.children.size(); ++i) {
      const GId bid = u.children[i];
      auto remap = [&](Expr& slot) {
        auto r = RemapUnionExprToBranch(slot, *ucols, btgts[i], true,
                                        &expr.target_list);
        if (!r) {
          return false;
        }
        slot = std::move(*r);
        return true;
      };
      LE be = WithChild(expr, bid);
      if (!rg::all_of(be.grouping_sets, remap) ||
          !rg::all_of(be.target_list, remap, &NE::expression) ||
          (HasPred(be) && !remap(*be.predicate))) {
        return;
      }
      const GId bagg =
          b.Derive(m.Get(bid).relations,
                   "disjoint_union_agg_branch_" + std::to_string(i) + ":" +
                       std::to_string(bid) + ":" + fp,
                   std::move(be), {bid}, true);
      if (bagg == kInvalidGroup) {
        return;
      }
      pushed.push_back(bagg);
    }
    b.Emit(MakeLE(Op::kUnionAll, std::move(pushed), {}, expr.target_list,
                  expr.output_schema));
  });
}

void OuterToAntiThru(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (!expr.predicate.has_value() || !*expr.predicate ||
      (expr.output_schema.ColumnCount() > 0 && expr.target_list.empty()) ||
      in_id == g || Tagged(m, in_id, "outer_to_anti_base:") ||
      Tagged(m, in_id, "outer_to_anti_base_thru:")) {
    return;
  }
  const Bld b{m, g};
  const Expr s_pred = *expr.predicate;
  const TVec s_tgt = expr.target_list;
  const Schema s_sch = expr.output_schema;
  auto try_oj = [&](const LE& jc, GId c_id, const LE& oj) {
    const GId a_id = oj.children[0], b_id = oj.children[1];
    StrVec ac_vec = m.Get(a_id).relations;
    const StrSet br = RelSet(m.Get(b_id).relations);
    StrSet acr = RelSet(ac_vec);
    for (const Str& r : m.Get(c_id).relations) {
      if (acr.insert(r).second) {
        ac_vec.push_back(r);
      }
    }
    auto in_ac = [&](const Col& c) {
      return !c.schema.empty() && acr.contains(c.schema) &&
             !br.contains(c.schema);
    };
    std::vector<Expr> res;
    if ((HasPred(jc) &&
         (!SafeScalar(*jc.predicate) ||
          !rg::all_of((*jc.predicate)->TouchedColumns(), in_ac))) ||
        !ClassifyOuterToAntiConjuncts(m, s_pred, oj, b_id, acr, br, &br,
                                      &res)) {
      return;
    }
    const GId ac = b.DeriveBin(ac_vec, "anti_thru_inner_ac:", Op::kJoin, a_id,
                               c_id, jc.predicate, {in_id});
    b.Emit(res.empty()
               ? MakeLE(Op::kAntiJoin, {ac, b_id}, oj.predicate, s_tgt, s_sch)
               : MakeLE(Op::kSelection,
                        {b.DeriveBin(m.Get(in_id).relations,
                                     "outer_to_anti_base_thru:", Op::kAntiJoin,
                                     ac, b_id, oj.predicate, {in_id})},
                        Canon(res), s_tgt, s_sch));
  };
  ForEachOp(m, in_id, Op::kJoin, 2, [&](const LE& jc) {
    for (int side : {0, 1}) {
      ForEachOp(m, jc.children[side], Op::kOuterJoin, 2, [&](const LE& oj) {
        if (oj.join_type == 0) {
          try_oj(jc, jc.children[1 - side], oj);
        }
      });
    }
  });
}

void SelfJoinAggToWin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId sel_id = bd.at("input");
  if (expr.target_list.empty() || sel_id == g ||
      Tagged(m, sel_id, "self_join_win_sel:")) {
    return;
  }
  const Bld b{m, g};
  const auto& schemas = m.GetTableSchemas();
  auto scans_shared = [&](GId gid, const Str& sh) {
    return rg::any_of(m.Get(gid).expressions, [&](const LE& e) {
      const auto o =
          e.operation == Op::kScan ? schemas.find(e.table) : schemas.end();
      return e.operation == Op::kScan && !e.table.empty() &&
             (e.table == sh || (o != schemas.end() && o->second.Name() == sh));
    });
  };
  auto try_agg = [&](const LE& sel, const LE& join, GId sid, GId aid,
                     const Str& sr, const Str& br, const Str& sh,
                     const LE& agg) {
    if (HasPred(agg) || agg.grouping_sets.size() != 1 ||
        !IsCol(agg.grouping_sets[0])) {
      return;
    }
    const Expr& gk = agg.grouping_sets[0];
    const Col& gkc = ColOf(gk);
    const Col sk(sr, gkc.name);
    const GId b_scan = agg.children[0];
    const auto gkt = ResolveMemoColumnType(m, sk);
    if ((!agg.partition_by.empty() &&
         (agg.partition_by.size() != 1 || !agg.partition_by[0] ||
          ExpressionIdentity(agg.partition_by[0]) != ExpressionIdentity(gk))) ||
        gkc.schema != br || gkc.name.empty() || !PlainSingle(m, b_scan) ||
        !scans_shared(b_scan, sh) || (gkt && *gkt == VT::kDouble)) {
      return;
    }
    Str out_name;
    const AggregateExpression* single = nullptr;
    SV fn_name;
    for (const NE& t : agg.target_list) {
      if (IsCol(t.expression) && ColOf(t.expression) == gkc) {
        continue;
      }
      if (!t.expression || t.expression->Type() != Tag::kAggregateExp ||
          single != nullptr || t.name.empty()) {
        return;
      }
      const auto& a = t.expression->AsAggregateExpression();
      fn_name = BasicAggName(a.GetType());
      if (a.Distinct() || !SimpleAgg(a) || fn_name.empty() || !a.Child() ||
          !SafeToReduceEvaluationCount(a.Child()) ||
          !rg::all_of(a.Child()->TouchedColumns(), [&](const Col& c) {
            return c.name == "*" || c.schema == br;
          })) {
        return;
      }
      single = &a;
      out_name = t.name;
    }
    if (single == nullptr) {
      return;
    }
    const Str wcol = "$self_win_" + out_name;
    const Expr sk_exp = ColumnValueExp(sk);
    auto map_refs = [&](const Expr& e) {
      return TransformExpr(
          e,
          [&](const Expr& o, const Col& c) -> OptExpr {
            return c.schema == sr ? OptExpr(o)
                   : (c.schema.empty() || c.schema == br) && c.name == out_name
                       ? OptExpr(ColumnValueExp(Col("", wcol)))
                   : c == gkc ? OptExpr(sk_exp)
                              : std::nullopt;
          },
          true);
    };
    bool found_eq = false;
    std::vector<Expr> mconjs{
        UnaryExpressionExp(sk_exp, UnaryOperation::kIsNotNull)};
    auto is_kp = [&](const Col& s, const Col& bb) {
      return s == sk && (bb.schema == br || bb.schema.empty()) &&
             bb.name == gkc.name;
    };
    auto add_pred = [&](const Expr& p) {
      return rg::all_of(SplitConjuncts(p), [&](const Expr& c) {
        if (!c || !SafeToReduceEvaluationCount(c)) {
          return false;
        }
        if (const auto eq = MatchColEq(c);
            eq &&
            (is_kp(eq->first, eq->second) || is_kp(eq->second, eq->first))) {
          found_eq = true;
          return true;
        }
        auto mc = map_refs(c);
        if (!mc) {
          return false;
        }
        mconjs.push_back(std::move(*mc));
        return true;
      });
    };
    TVec mproj;
    if ((HasPred(join) && !add_pred(*join.predicate)) ||
        !add_pred(*sel.predicate) || !found_eq ||
        !rg::all_of(expr.target_list, [&](const NE& pt) {
          auto mp = map_refs(pt.expression);
          if (!mp) {
            return false;
          }
          mproj.emplace_back(pt.name, std::move(*mp));
          return true;
        })) {
      return;
    }
    Expr rebound = *TransformExpr(
        single->Child(), [&](const Expr& o, const Col& c) -> OptExpr {
          return c.schema == br ? ColumnValueExp(Col(sr, c.name)) : o;
        });
    Expr wcall =
        WindowFunctionCallExp(Str(fn_name), {std::move(rebound)}, {sk_exp}, {});
    const StrVec out_rels = m.Get(g).relations;
    const GId wbase =
        b.Derive(out_rels,
                 "self_join_win_base:" + std::to_string(sr.size()) + ":" + sr +
                     ":" + GroupIdsTag({sid, aid}) + sh,
                 {.operation = Op::kScan, .table = sh}, {sid, aid}, true);
    const Str wtag = "self_join_win:" + GroupIdsTag({wbase}) + wcol + "=" +
                     wcall->ToString();
    const GId wg = b.Derive(out_rels, wtag,
                            {.operation = Op::kWindow,
                             .children = {wbase},
                             .target_list = {NE(wcol, std::move(wcall))},
                             .partition_by = {sk_exp}},
                            {wbase}, true);
    const GId nsel = b.DeriveSel(out_rels, "self_join_win_sel:", wg,
                                 Canon(mconjs), {wg, wbase}, true);
    b.Emit(WithChild(expr, nsel, std::move(mproj)));
  };
  ForEachOp<true>(m, sel_id, Op::kSelection, 1, [&](const LE& sel) {
    ForEachOp(m, sel.children[0], Op::kJoin, 2, [&](const LE& join) {
      for (int side : {0, 1}) {
        const GId sid = join.children[side], aid = join.children[1 - side];
        if (!PlainSingle(m, sid) || m.Get(aid).relations.size() != 1) {
          continue;
        }
        const Str sr = m.Get(sid).relations[0], br = m.Get(aid).relations[0];
        const auto si = schemas.find(sr), bi = schemas.find(br);
        if (sr != br && si != schemas.end() && bi != schemas.end() &&
            !si->second.Name().empty() &&
            si->second.Name() == bi->second.Name() &&
            scans_shared(sid, Str(si->second.Name()))) {
          const Str sh(si->second.Name());
          ForEachOp(m, aid, Op::kAggregation, 1, [&](const LE& agg) {
            try_agg(sel, join, sid, aid, sr, br, sh, agg);
          });
        }
      }
    });
  });
}

void EagerDistFactKeys(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId proj_id = bd.at("input");
  if (proj_id == g) {
    return;
  }
  const Bld b{m, g};
  auto try_fact = [&](const LE& proj, const StrSet& prels, GId j2_id,
                      const LE& j2, int j2s, const LE& j1, int j1s) {
    const GId j1_id = j2.children[j2s], d2_id = j2.children[1 - j2s];
    const GId fid = j1.children[j1s], d1_id = j1.children[1 - j1s];
    if (m.Get(fid).relations.size() != 1 ||
        Tagged(m, fid, "eager_distinct_fact:")) {
      return;
    }
    const Str frel = m.Get(fid).relations[0];
    if (prels.contains(frel) || Has(m.Get(d2_id).relations, frel) ||
        Has(m.Get(d1_id).relations, frel)) {
      return;
    }
    std::vector<Col> fkeys;
    for (const Expr* p : {&(*j1.predicate), &(*j2.predicate)}) {
      for (const Col& c : (*p)->TouchedColumns()) {
        if (c.schema.empty() || c.name == "*") {
          return;
        }
        if (c.schema == frel && !Has(fkeys, c)) {
          fkeys.push_back(c);
        }
      }
    }
    if (fkeys.empty() || fkeys.size() > 4 ||
        rg::any_of(fkeys, [&](const Col& fk) {
          return ColumnHasNonBinaryCollation(m, fk);
        })) {
      return;
    }
    rg::sort(fkeys, {}, &Col::name);
    TVec ftgts;
    Str ftag;
    for (const Col& fk : fkeys) {
      ftgts.emplace_back(fk);
      ftag += fk.name + ",";
    }
    const GId fp = b.Derive(
        {frel}, "eager_distinct_fact_proj:" + GroupIdsTag({fid}) + ftag,
        MakeLE(Op::kProjection, {fid}, {}, std::move(ftgts)), {fid}, true);
    const GId fd =
        b.Derive({frel}, "eager_distinct_fact:" + GroupIdsTag({fp}) + ftag,
                 MakeLE(Op::kDistinct, {fp}), {fp}, true);
    const GId nj1 = DeriveSideJoin(b, m.Get(j1_id).relations,
                                   "eager_distinct_post_j1:", j1s, fd, d1_id,
                                   j1.predicate, {j1_id});
    const GId nj2 = DeriveSideJoin(b, m.Get(j2_id).relations,
                                   "eager_distinct_post_j2:", j2s, nj1, d2_id,
                                   j2.predicate, {j2_id});
    b.Emit(WithChild(expr,
                     b.Derive(m.Get(proj_id).relations,
                              "eager_distinct_post_proj:" + GroupIdsTag({nj2}) +
                                  TargetListFingerprint(proj.target_list),
                              WithChild(proj, nj2), {proj_id}, true)));
  };
  ForEachOp(m, proj_id, Op::kProjection, 1, [&](const LE& proj) {
    const GId j2_id = proj.children[0];
    StrSet prels;
    auto ok_t = [&](const Expr& e) {
      return SafeScalar(e) && CollectSchemas(e, &prels);
    };
    if (proj.target_list.empty() ||
        Tagged(m, j2_id, "eager_distinct_post_j2:") ||
        !rg::all_of(proj.target_list, ok_t, &NE::expression) || prels.empty()) {
      return;
    }
    ForEachOp<true>(m, j2_id, Op::kJoin, 2, [&](const LE& j2) {
      if (SafeScalar(*j2.predicate)) {
        for (int j2s : {0, 1}) {
          ForEachOp<true>(m, j2.children[j2s], Op::kJoin, 2, [&](const LE& j1) {
            if (SafeScalar(*j1.predicate)) {
              try_fact(proj, prels, j2_id, j2, j2s, j1, 0);
              try_fact(proj, prels, j2_id, j2, j2s, j1, 1);
            }
          });
        }
      }
    });
  });
}

// Phase 10.2: decorrelate a dependent join (kApply) into a regular join when
// the inner group does not reference any outer relation.
void ApplyDecorrelateToJoin(const Bindings& bd, Memo& m, GId g,
                            const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  StrSet outer_set(outer_rels.begin(), outer_rels.end());
  auto refs_outer = [&](const Expr& e) -> bool {
    if (!e) {
      return false;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (!c.schema.empty() && outer_set.contains(c.schema)) {
        return true;
      }
    }
    return false;
  };
  const auto& inner_grp = m.Get(inner);
  if (inner_grp.filter && refs_outer(inner_grp.filter)) {
    return;
  }
  for (const LE& ie : inner_grp.expressions) {
    if (ie.predicate && refs_outer(*ie.predicate)) {
      return;
    }
    for (const NE& t : ie.target_list) {
      if (refs_outer(t.expression)) {
        return;
      }
    }
  }
  Op target_op = expr.predicate && *expr.predicate ? Op::kJoin : Op::kCrossJoin;
  uint8_t target_join_type = 0;
  if (expr.join_type == 1) {
    target_op = Op::kOuterJoin;
    target_join_type = 0;  // LEFT OUTER
  } else if (expr.join_type == 4) {
    target_op = Op::kSemiJoin;
  } else if (expr.join_type == 5) {
    target_op = Op::kAntiJoin;
  } else if (expr.join_type == static_cast<uint8_t>(JoinKind::kNullAwareAnti)) {
    target_op = Op::kAntiJoin;
    target_join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
  } else if (expr.join_type == static_cast<uint8_t>(JoinKind::kMark) ||
             expr.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
    target_op = Op::kJoin;
    target_join_type = expr.join_type;
  }
  LE out = expr;
  out.operation = target_op;
  out.join_type = target_join_type;
  out.children = {outer, inner};
  out.correlated_columns.clear();
  m.AddExpression(g, std::move(out));
}

// Helper: test whether an expression or any expression in a Memo group
// references any relation in `outer_set`.
bool ExprRefsOuter(const Expr& e, const StrSet& outer_set) {
  if (!e) {
    return false;
  }
  for (const Col& c : e->TouchedColumns()) {
    if (!c.schema.empty() && outer_set.contains(c.schema)) {
      return true;
    }
  }
  return false;
}

bool GroupRefsOuter(const Memo& m, GId gid, const StrSet& outer_set,
                    std::unordered_set<GId>& visited) {
  if (!visited.insert(gid).second) {
    return false;
  }
  const auto& grp = m.Get(gid);
  if (grp.filter && ExprRefsOuter(grp.filter, outer_set)) {
    return true;
  }
  for (const LE& e : grp.expressions) {
    if (e.predicate && ExprRefsOuter(*e.predicate, outer_set)) {
      return true;
    }
    for (const NE& t : e.target_list) {
      if (ExprRefsOuter(t.expression, outer_set)) {
        return true;
      }
    }
    for (const Expr& k : e.grouping_sets) {
      if (ExprRefsOuter(k, outer_set)) {
        return true;
      }
    }
    for (GId ch : e.children) {
      if (GroupRefsOuter(m, ch, outer_set, visited)) {
        return true;
      }
    }
  }
  return false;
}

// Phase 10.2: pull correlated conjuncts out of an inner Selection beneath
// kApply into the Apply join predicate, shrinking correlated_columns so
// ApplyDecorrelateToJoin can turn it into a regular
// Join/Outer/Semi/Anti/Mark/Single.
void ApplyPushdownSelection(const Bindings& bd, Memo& m, GId g,
                            const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr) {
    return;
  }
  // Safe for Inner (0), LeftOuter (1), Semi (4), Anti (5), Mark (7), Single
  // (8).
  if (expr.join_type != 0 && expr.join_type != 1 && expr.join_type != 4 &&
      expr.join_type != 5 &&
      expr.join_type != static_cast<uint8_t>(JoinKind::kMark) &&
      expr.join_type != static_cast<uint8_t>(JoinKind::kSingle)) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  StrSet outer_set(outer_rels.begin(), outer_rels.end());
  for (const LE& ie : m.Get(inner).expressions) {
    if (ie.operation != Op::kSelection || ie.children.size() != 1 ||
        !ie.predicate || !*ie.predicate) {
      continue;
    }
    std::vector<Expr> corr, local;
    for (const Expr& cj : SplitConjuncts(*ie.predicate)) {
      (ExprRefsOuter(cj, outer_set) ? corr : local).push_back(cj);
    }
    if (corr.empty()) {
      continue;
    }
    GId new_inner = ie.children[0];
    if (!local.empty()) {
      const Expr local_pred = CombineConjuncts(local);
      new_inner = m.EnsureDerivedGroup(
          m.Get(ie.children[0]).relations,
          "apply_local_sel:" + std::to_string(ie.children[0]) + ":" +
              local_pred->ToString());
      m.AddExpression(new_inner, LE{.operation = Op::kSelection,
                                    .children = {ie.children[0]},
                                    .predicate = local_pred});
    }
    std::vector<Expr> combined;
    if (expr.predicate && *expr.predicate) {
      combined.push_back(*expr.predicate);
    }
    combined.insert(combined.end(), corr.begin(), corr.end());
    LE out = expr;
    out.children = {outer, new_inner};
    out.predicate = CombineConjuncts(combined);
    out.correlated_columns.clear();
    m.AddExpression(g, std::move(out));
  }
}

// Phase 10.2: push Apply past an inner Projection when the projection does not
// reference outer relations (for Semi/Anti/Mark, drop the unused projection).
void ApplyPushdownProjection(const Bindings& bd, Memo& m, GId g,
                             const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr) {
    return;
  }
  // Safe for Semi (4), Anti (5), Mark (7) when predicate does not depend on
  // projected outputs.
  if (expr.join_type != 4 && expr.join_type != 5 &&
      expr.join_type != static_cast<uint8_t>(JoinKind::kMark)) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  StrSet outer_set(outer_rels.begin(), outer_rels.end());
  for (const LE& ie : m.Get(inner).expressions) {
    if (ie.operation != Op::kProjection || ie.children.size() != 1) {
      continue;
    }
    if (expr.predicate && *expr.predicate) {
      continue;
    }
    bool proj_refs_outer = false;
    for (const NE& t : ie.target_list) {
      if (ExprRefsOuter(t.expression, outer_set)) {
        proj_refs_outer = true;
        break;
      }
    }
    if (proj_refs_outer) {
      continue;
    }
    LE out = expr;
    out.children = {outer, ie.children[0]};
    m.AddExpression(g, std::move(out));
  }
}

// Phase 10.2: Neumann & Kemper Join pushdown:
// Apply(L, Join(R1, R2, p)) -> Join(Apply(L, R1), R2, p) when R2 is
// uncorrelated (and symmetric when R1 is uncorrelated).
void ApplyPushdownJoin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr ||
      expr.join_type != 0 || (expr.predicate && *expr.predicate)) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  StrSet outer_set(outer_rels.begin(), outer_rels.end());
  for (const LE& ie : m.Get(inner).expressions) {
    if (ie.operation != Op::kJoin || ie.children.size() != 2) {
      continue;
    }
    if (ie.predicate && ExprRefsOuter(*ie.predicate, outer_set)) {
      continue;
    }
    std::unordered_set<GId> v0, v1;
    const bool r0_corr = GroupRefsOuter(m, ie.children[0], outer_set, v0);
    const bool r1_corr = GroupRefsOuter(m, ie.children[1], outer_set, v1);
    if (r0_corr == r1_corr) {
      continue;
    }
    const GId corr_ch = r0_corr ? ie.children[0] : ie.children[1];
    const GId free_ch = r0_corr ? ie.children[1] : ie.children[0];
    std::vector<Str> merged_rels = outer_rels;
    const auto& corr_rels = m.Get(corr_ch).relations;
    merged_rels.insert(merged_rels.end(), corr_rels.begin(), corr_rels.end());
    const GId pushed = m.EnsureDerivedGroup(
        merged_rels, "apply_push_join:" + std::to_string(outer) + ":" +
                         std::to_string(corr_ch));
    LE pushed_apply = expr;
    pushed_apply.children = {outer, corr_ch};
    m.AddExpression(pushed, std::move(pushed_apply));
    LE top_join = ie;
    top_join.children = r0_corr ? std::vector<GId>{pushed, free_ch}
                                : std::vector<GId>{free_ch, pushed};
    m.AddExpression(g, std::move(top_join));
  }
}

// Phase 10.2: Neumann & Kemper Aggregation pushdown:
// Apply(L, Agg(G, aggs, Selection(corr_eq AND local, R)))
//   -> Join/OuterJoin(L, Agg(G U {R.k}, aggs, local(R)), L.k = R.k)
// Preserves empty-input COUNT vs SUM semantics: keyless LEFT/SINGLE Apply with
// COUNT is refused so empty groups never lose COUNT=0.
void ApplyPushdownAggregation(const Bindings& bd, Memo& m, GId g,
                              const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr) {
    return;
  }
  const bool is_inner = expr.join_type == 0;
  const bool is_left = expr.join_type == 1;
  const bool is_single =
      expr.join_type == static_cast<uint8_t>(JoinKind::kSingle);
  if (!is_inner && !is_left && !is_single) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  StrSet outer_set(outer_rels.begin(), outer_rels.end());
  for (const LE& agg : m.Get(inner).expressions) {
    if (agg.operation != Op::kAggregation || agg.children.size() != 1) {
      continue;
    }
    if (agg.predicate && ExprRefsOuter(*agg.predicate, outer_set)) {
      continue;
    }
    bool agg_refs_outer = false;
    bool has_count_agg = false;
    for (const Expr& gk : agg.grouping_sets) {
      if (ExprRefsOuter(gk, outer_set)) {
        agg_refs_outer = true;
        break;
      }
    }
    for (const NE& t : agg.target_list) {
      if (ExprRefsOuter(t.expression, outer_set)) {
        agg_refs_outer = true;
        break;
      }
      if (t.expression && t.expression->Type() == Tag::kAggregateExp &&
          t.expression->AsAggregateExpression().GetType() == AT::kCount) {
        has_count_agg = true;
      }
    }
    if (agg_refs_outer) {
      continue;
    }
    // Empty-input COUNT(*) returns 0 (not NULL), so keyless LEFT/SINGLE Apply
    // cannot be directly replaced by a plain LeftOuterJoin without COALESCE.
    if (agg.grouping_sets.empty() && (is_left || is_single) && has_count_agg) {
      continue;
    }
    const GId agg_in = agg.children[0];
    for (const LE& sel : m.Get(agg_in).expressions) {
      if (sel.operation != Op::kSelection || sel.children.size() != 1 ||
          !sel.predicate || !*sel.predicate) {
        continue;
      }
      std::vector<Expr> corr_eqs, local_preds, inner_keys;
      bool all_corr_are_simple_eq = true;
      for (const Expr& cj : SplitConjuncts(*sel.predicate)) {
        if (!ExprRefsOuter(cj, outer_set)) {
          local_preds.push_back(cj);
          continue;
        }
        if (cj->Type() != Tag::kBinaryExp ||
            cj->AsBinaryExpression().Op() != BO::kEquals) {
          all_corr_are_simple_eq = false;
          break;
        }
        const auto& be = cj->AsBinaryExpression();
        const bool l_out = ExprRefsOuter(be.Left(), outer_set);
        const bool r_out = ExprRefsOuter(be.Right(), outer_set);
        if (l_out == r_out) {
          all_corr_are_simple_eq = false;
          break;
        }
        const Expr& inner_side = l_out ? be.Right() : be.Left();
        if (!IsCol(inner_side)) {
          all_corr_are_simple_eq = false;
          break;
        }
        corr_eqs.push_back(cj);
        inner_keys.push_back(inner_side);
      }
      if (!all_corr_are_simple_eq || corr_eqs.empty()) {
        continue;
      }
      GId new_agg_in = sel.children[0];
      if (!local_preds.empty()) {
        const Expr local_p = CombineConjuncts(local_preds);
        new_agg_in = m.EnsureDerivedGroup(
            m.Get(sel.children[0]).relations,
            "apply_agg_local:" + std::to_string(sel.children[0]) + ":" +
                local_p->ToString());
        m.AddExpression(new_agg_in, LE{.operation = Op::kSelection,
                                       .children = {sel.children[0]},
                                       .predicate = local_p});
      }
      LE new_agg = agg;
      new_agg.children = {new_agg_in};
      for (const Expr& ik : inner_keys) {
        const Str ik_str = ik->ToString();
        bool exists = false;
        for (const Expr& gke : new_agg.grouping_sets) {
          if (gke && gke->ToString() == ik_str) {
            exists = true;
            break;
          }
        }
        if (!exists) {
          new_agg.grouping_sets.push_back(ik);
        }
      }
      const GId new_agg_g = m.EnsureDerivedGroup(
          m.Get(inner).relations,
          "apply_decorr_agg:" + std::to_string(new_agg_in) + ":" +
              CombineConjuncts(corr_eqs)->ToString());
      m.AddExpression(new_agg_g, std::move(new_agg));

      std::vector<Expr> join_preds = std::move(corr_eqs);
      if (expr.predicate && *expr.predicate) {
        join_preds.push_back(*expr.predicate);
      }
      LE out;
      out.operation = is_inner ? Op::kJoin : Op::kOuterJoin;
      out.join_type = 0;  // INNER or LEFT OUTER
      out.children = {outer, new_agg_g};
      out.predicate = CombineConjuncts(join_preds);
      m.AddExpression(g, std::move(out));
    }
  }
}

// Phase 10.2: push Inner Apply through UnionAll:
// Apply(L, UnionAll(R1, R2)) -> UnionAll(Apply(L, R1), Apply(L, R2)).
void ApplyPushdownUnion(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr ||
      expr.join_type != 0) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  for (const LE& ie : m.Get(inner).expressions) {
    if (ie.operation != Op::kUnionAll || ie.children.size() < 2) {
      continue;
    }
    std::vector<GId> branch_applies;
    branch_applies.reserve(ie.children.size());
    for (GId br : ie.children) {
      std::vector<Str> rels = outer_rels;
      const auto& br_rels = m.Get(br).relations;
      rels.insert(rels.end(), br_rels.begin(), br_rels.end());
      const GId bg = m.EnsureDerivedGroup(
          rels, "apply_push_union:" + std::to_string(outer) + ":" +
                    std::to_string(br));
      LE ba = expr;
      ba.children = {outer, br};
      m.AddExpression(bg, std::move(ba));
      branch_applies.push_back(bg);
    }
    m.AddExpression(g, LE{.operation = Op::kUnionAll,
                          .children = std::move(branch_applies)});
  }
}

// Phase 10.2: cost-based Magic Sets candidate for kApply with explicit
// correlated_columns: deduplicate the outer correlation keys into a domain D =
// Distinct(Projection(corr_cols, outer)), run Apply(D, inner), and rejoin with
// outer on IS NOT DISTINCT FROM. Cascades compares its cost against direct
// decorrelation / nested-loop Apply.
void ApplyMagicSets(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId outer = bd.at("outer");
  const GId inner = bd.at("inner");
  if (outer == g || inner == g || expr.derived_plan != nullptr ||
      expr.join_type != 0 || expr.correlated_columns.empty() ||
      (expr.predicate && *expr.predicate)) {
    return;
  }
  if (m.Get(outer).tag.starts_with("magic_dom:")) {
    return;
  }
  const auto& outer_rels = m.Get(outer).relations;
  std::vector<NE> proj_cols;
  std::vector<Expr> rejoin_eqs;
  Str sig;
  for (const Col& c : expr.correlated_columns) {
    if (!c.schema.empty() &&
        std::ranges::find(outer_rels, c.schema) == outer_rels.end()) {
      return;
    }
    proj_cols.emplace_back(c.name, ColumnValueExp(c));
    rejoin_eqs.push_back(BinaryExpressionExp(
        ColumnValueExp(c), BO::kIsNotDistinctFrom, ColumnValueExp(c)));
    sig += c.schema + "." + c.name + ",";
  }
  const GId proj_g = m.EnsureDerivedGroup(
      outer_rels, "magic_proj:" + std::to_string(outer) + ":" + sig);
  m.AddExpression(proj_g, LE{.operation = Op::kProjection,
                             .children = {outer},
                             .target_list = std::move(proj_cols)});
  const GId dom_g = m.EnsureDerivedGroup(
      outer_rels, "magic_dom:" + std::to_string(outer) + ":" + sig);
  m.AddExpression(dom_g, LE{.operation = Op::kDistinct, .children = {proj_g}});

  const GId magic_apply_g = m.EnsureDerivedGroup(
      m.Get(inner).relations,
      "magic_apply:" + std::to_string(dom_g) + ":" + std::to_string(inner));
  m.AddExpression(magic_apply_g, LE{.operation = Op::kSemiJoin,
                                    .children = {inner, dom_g},
                                    .predicate = expr.predicate});

  m.AddExpression(g, LE{.operation = Op::kJoin,
                        .children = {outer, magic_apply_g},
                        .predicate = CombineConjuncts(rejoin_eqs)});
}

}  // namespace

void RegisterAggregateAndDistinctRules(RuleSet& built) {
  using namespace dsl;
  const Pattern in = Any("input"), ai = Aggregation(in);
  const Pattern sa = Selection(Aggregation(Any(), "agg"));
  auto add = [&](const char* n, Pattern p, Rule::Transform f) {
    built.Add(Rule(n, std::move(p), std::move(f)));
  };
  add("distinct_idempotent_aggregate_elimination", ai, &DistinctIdemAgg);
  add("inner_join_to_semijoin_idempotent_aggs", ai, &JoinToSemiIdemAgg);
  add("having_extremum_bound_pushdown", sa, &HavingExtremumPush);
  add("outer_to_inner_join_on_null_rejecting_having", sa, &OuterToInnerHaving);
  add("eager_aggregation_over_join", ai, &EagerAggOverJoin);
  add("group_join_over_unique_key", ai, &GroupJoinOverUniqueKey);
  add("disjoint_union_group_by_bypass", ai, &DisjointUnionAggBypass);
  add("outer_to_anti_join_through_inner_join", Selection(in), &OuterToAntiThru);
  add("self_join_agg_to_window", Projection(in), &SelfJoinAggToWin);
  add("eager_distinct_fact_keys_before_join", Distinct(in), &EagerDistFactKeys);
  add("apply_pushdown_selection",
      Apply(Any("outer"), Selection(Any(), "inner")), &ApplyPushdownSelection);
  add("apply_pushdown_projection",
      Apply(Any("outer"), Projection(Any(), "inner")),
      &ApplyPushdownProjection);
  add("apply_pushdown_join", Apply(Any("outer"), Join(Any(), Any(), "inner")),
      &ApplyPushdownJoin);
  add("apply_pushdown_aggregation",
      Apply(Any("outer"), Aggregation(Any(), "inner")),
      &ApplyPushdownAggregation);
  add("apply_pushdown_union", Apply(Any("outer"), UnionAll("inner")),
      &ApplyPushdownUnion);
  add("apply_magic_sets", Apply(Any("outer"), Any("inner")), &ApplyMagicSets);
  add("apply_decorrelate_to_join", Apply(Any("outer"), Any("inner")),
      &ApplyDecorrelateToJoin);
}

}  // namespace tinylamb::cascades::rule_detail
