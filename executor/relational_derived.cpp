/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"

namespace tinylamb::relational_detail {
namespace {
namespace R = std::ranges;
using std::nullopt, std::optional, std::string, std::string_view, std::vector;
using Stmt = SelectStatement;
using StmtPtr = std::shared_ptr<Stmt>;
using Expr = Expression;
using Exprs = vector<Expr>;
using NE = NamedExpression;
using Src = SelectSource;
using CN = ColumnName;
using VT = ValueType;
using TT = TypeTag;
using BO = BinaryOperation;
using AT = AggregationType;
using SOK = SetOperationKind;
bool EqId(string_view a, string_view b) { return IdentifierEquals(a, b); }
const CN* AsCol(const Expr& e) {
  return (e && e->Type() == TT::kColumnValue)
             ? &e->AsColumnValue().GetColumnName()
             : nullptr;
}
bool IsStar(const Expr& e) {
  return AsCol(e) != nullptr && AsCol(e)->name == "*";
}
bool IsCountStar(const AggregateExpression& a) {
  return a.GetType() == AT::kCount && (!a.Child() || IsStar(a.Child()));
}
bool HasAgg(const vector<NE>& xs) {
  return R::any_of(xs,
                   [](const NE& i) { return ContainsAggregate(i.expression); });
}
bool BadItem(const NE& it) { return !it.expression || IsStar(it.expression); }
bool AnyNode(const Expr& n, const auto& p) {  // NOLINT(misc-no-recursion)
  return n && (p(n) || R::any_of(ExpressionChildren(n),
                                 [&](const Expr& c) { return AnyNode(c, p); }));
}
string ColLabel(const NE& it) {
  const CN* c = AsCol(it.expression);
  return !it.name.empty() ? it.name : (c != nullptr ? c->name : string{});
}
bool NoSetOps(const Stmt& s) {
  return s.UnionAll().empty() && !s.UnionDistinct() && !s.GetSetOperationTree();
}
bool NoClauses(const Stmt& s, bool win = false, bool lim = false) {
  return !s.Having() && !s.Qualify() && s.GroupBy().empty() &&
         !s.IsGroupAll() && !s.HasDistinctOn() && (lim || !s.HasLimit()) &&
         s.Offset() == 0 && !s.Distinct() && (win || !HasWindowFunctions(s));
}
bool IsPlainSingle(const Stmt& s) {
  return s.Sources().size() == 1 && !s.Sources()[0].unnest &&
         !s.WhereClause() && NoClauses(s) && s.OrderBy().empty() &&
         NoSetOps(s) && s.WithQueries().empty();
}
bool AllScalarDet(const Stmt& s) {
  auto vol = [](const Expr& e) {
    return e->Type() == TT::kFunctionCallExp &&
           GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
               Volatility::kImmutable;
  };
  return !s.SelectList().empty() &&
         R::all_of(s.SelectList(), [&](const NE& it) {
           return !BadItem(it) && !ContainsQuery(it.expression) &&
                  !ContainsAggregate(it.expression) &&
                  !AnyNode(it.expression, vol);
         });
}
bool MergeOuterSource(Src& m, const Src& o, bool keep_alias) {
  if (o.sample && m.sample) {
    return false;
  }
  m.sample = o.sample ? o.sample : m.sample;
  m.alias = (keep_alias && !o.alias.empty()) ? o.alias : m.alias;
  m.join_type = o.join_type;
  m.join_condition = o.join_condition;
  return true;
}
bool IsIdentityDerived(const Stmt& s) {
  return IsPlainSingle(s) && !s.Sources()[0].query &&
         !s.Sources()[0].table.empty() && !s.SelectList().empty() &&
         R::all_of(s.SelectList(), [](const NE& it) {
           const CN* c = AsCol(it.expression);
           return c && c->name != "*" &&
                  (it.name.empty() || it.name == c->name);
         });
}
bool IsFlattenableProj(const Stmt& s) {
  return IsPlainSingle(s) &&
         (s.Sources()[0].query || !s.Sources()[0].table.empty()) &&
         AllScalarDet(s);
}
bool ParentOnlyRefsDerived(const Stmt& stmt, const Src& src,
                           const Stmt& derived) {
  std::unordered_set<string> outs, als;
  for (const NE& it : derived.SelectList()) {
    if (AsCol(it.expression) == nullptr) {
      return false;
    }
    outs.insert(AsciiToLower(ColLabel(it)));
  }
  for (const NE& it : stmt.SelectList()) {
    if (!it.name.empty()) {
      als.insert(AsciiToLower(it.name));
    }
  }
  auto chk = [&](auto& self, const Expr& n, bool al) -> bool {
    auto ok = [&](const Expr& e) { return self(self, e, al); };
    if (const CN* c = AsCol(n)) {
      const auto b =
          AsciiToLower(string_view(c->name).substr(0, c->name.find('.')));
      return c->name != "*" &&
             (c->schema.empty()
                  ? (outs.contains(b) || (al && als.contains(b)))
                  : (!src.alias.empty() && EqId(c->schema, src.alias) &&
                     outs.contains(b)));
    }
    if (n && n->Type() == TT::kAggregateExp) {
      const auto& a = n->AsAggregateExpression();
      return (IsCountStar(a) || ok(a.Child())) &&
             (a.Having() == AggregateHavingModifier::kNone ||
              ok(a.HavingCondition())) &&
             (!a.HasWhereFilter() || ok(a.WhereFilter())) &&
             ok(a.SecondaryArg()) && R::all_of(a.TrailingArgs(), ok) &&
             R::all_of(a.InnerOrderBy(),
                       [&](const auto& t) { return ok(t.expression); }) &&
             (!a.HasInnerGroupBy() || R::all_of(a.InnerGroupBy(), ok));
    }
    return !n ||
           (n->Type() != TT::kQueryExp && n->Type() != TT::kWindowFunctionExp &&
            R::all_of(ExpressionChildren(n), ok));
  };
  auto ex = [](const auto& t) -> const Expr& { return t.expression; };
  auto ok_v = [&](const auto& xs, bool al, auto proj) {
    return R::all_of(xs, [&](const auto& x) { return chk(chk, proj(x), al); });
  };
  // HAVING resolves input columns before select aliases (InlineHavingAliases).
  return ok_v(stmt.SelectList(), false, ex) &&
         chk(chk, stmt.WhereClause(), false) &&
         chk(chk, stmt.Having(), false) && chk(chk, stmt.Qualify(), true) &&
         ok_v(stmt.DistinctOn(), true, std::identity{}) &&
         ok_v(stmt.GroupBy(), true, std::identity{}) &&
         ok_v(stmt.OrderBy(), true, ex);
}
Expr RewriteTree(const Expr& node,  // NOLINT(misc-no-recursion)
                 const auto& fn, bool agg = false) {
  bool h = false;
  if (Expr m = node ? fn(node, &h) : Expr{}; !node || h) {
    return m;
  }
  bool ok = true;
  if (agg && node->Type() == TT::kAggregateExp) {
    bool skip = IsCountStar(node->AsAggregateExpression());
    Expr r = RebuildAggregateAttributes(
        node,
        [&](const Expr& in) {
          Expr o = (std::exchange(skip, false) || !in)
                       ? in
                       : RewriteTree(in, fn, true);
          ok = ok && (!in || o);
          return o;
        },
        &ok);
    return ok ? r : Expr{};
  }
  const Exprs kids = ExpressionChildren(node);
  Exprs out;
  for (const Expr& ch : kids) {
    ok = ok && out.emplace_back(RewriteTree(ch, fn, agg));
  }
  return kids.empty()
             ? node
             : (ok ? WithExpressionChildren(node, std::move(out)) : Expr{});
}
Expr SubstProjCols(const Expr& expr, const Stmt& proj, string_view alias) {
  return RewriteTree(
      expr,
      [&](const Expr& n, bool* h) -> Expr {
        *h = (n->Type() == TT::kColumnValue || n->Type() == TT::kQueryExp);
        const CN* c = AsCol(n);
        if (c && (c->schema.empty() || EqId(c->schema, alias))) {
          for (const NE& i : proj.SelectList()) {
            if (i.expression && EqId(ColLabel(i), c->name)) {
              return i.expression;
            }
          }
        }
        return nullptr;
      },
      true);
}
optional<size_t> FindUnique(size_t n, const auto& pred) {
  optional<size_t> idx;
  for (size_t i = 0; i < n; ++i) {
    if (pred(i)) {
      if (idx) {
        return nullopt;
      }
      idx = i;
    }
  }
  return idx;
}
optional<size_t> FindProjIdx(const Stmt& s, string_view name, bool ci = false,
                             bool unnamed = true) {
  return FindUnique(s.SelectList().size(), [&](size_t i) {
    const string pn = unnamed ? ProjectionName(s.SelectList()[i], i)
                              : ColLabel(s.SelectList()[i]);
    return !pn.empty() && (ci ? EqId(pn, name) : pn == name);
  });
}
bool IsSimplePred(const Expr& p) {
  return p && !ContainsQuery(p) && SafeToReduceEvaluationCount(p) &&
         !p->TouchedColumns().empty();
}
bool IsSimpleUnagg(const Stmt& s) {
  return !s.Sources().empty() && NoClauses(s) && s.OrderBy().empty() &&
         !s.SelectList().empty() && !StatementContainsVolatileFunction(s) &&
         R::none_of(s.Sources(),
                    [](const Src& src) {
                      return src.query || src.unnest || src.table.empty() ||
                             src.is_lateral || !src.using_columns.empty();
                    }) &&
         !HasAgg(s.SelectList());
}
Expr RebindBranchPred(const Expr& expr, const Stmt& head, const Stmt& branch,
                      string_view alias) {
  return RewriteTree(expr, [&](const Expr& n, bool* h) -> Expr {
    if (const CN* c = AsCol(n)) {
      *h = true;
      if (!c->schema.empty() && c->schema != alias) {
        return n;
      }
      const auto idx = FindProjIdx(head, c->name);
      const Expr& be = idx ? branch.SelectList()[*idx].expression : Expr{};
      return (AsCol(be) && !IsStar(be) &&
              (&head != &branch ||
               ColLabel(branch.SelectList()[*idx]) == c->name))
                 ? be
                 : Expr{};
    }
    *h = (n->Type() != TT::kBinaryExp && n->Type() != TT::kUnaryExp);
    return (*h && n->TouchedColumns().empty()) ? n : Expr{};
  });
}
bool PredCanEnter(const Expr& pred, const Stmt& derived, string_view alias) {
  return IsSimplePred(pred) && IsSimpleUnagg(derived) &&
         R::none_of(derived.SelectList(), BadItem) &&
         R::all_of(pred->TouchedColumns(),
                   [&](const CN& c) {
                     return c.schema.empty() || c.schema == alias;
                   }) &&
         RebindBranchPred(pred, derived, derived, alias) != nullptr;
}
struct SType {
  VT t{VT::kNull};
  bool u{false}, iv{false};
  Collation col{Collation::kNone};
  bool operator==(const SType&) const = default;
};
using OptT = optional<SType>;
bool IsSNum(const SType& s) {
  return !s.u && !s.iv && (s.t == VT::kInt64 || s.t == VT::kDouble);
}
OptT InferType(const Expr& n, const Schema& sc) {  // NOLINT(misc-no-recursion)
  const TT tag = n ? n->Type() : TT::kInvalid;
  if (tag == TT::kConstantValue) {
    const Value& v = n->AsConstantValue().GetValue();
    return v.type == VT::kNull ? nullopt
                               : OptT{{.t = v.type,
                                       .u = v.IsUnsigned(),
                                       .iv = v.IsInterval(),
                                       .col = v.IsCaseInsensitive()
                                                  ? Collation::kCaseInsensitive
                                                  : Collation::kNone}};
  }
  if (tag == TT::kColumnValue) {
    const CN& nm = n->AsColumnValue().GetColumnName();
    const auto idx = FindUnique(sc.ColumnCount(), [&](size_t i) {
      const Column& c = sc.GetColumn(i);
      return EqId(c.Name().name, nm.name) &&
             (nm.schema.empty() || EqId(c.Name().schema, nm.schema));
    });
    const Column* f = idx ? &sc.GetColumn(*idx) : nullptr;
    return (f != nullptr && f->Type() != VT::kNull)
               ? OptT{{.t = f->Type(),
                       .u = f->IsUnsigned(),
                       .iv = f->IsInterval(),
                       .col = CollationOf(f->GetCollation())}}
               : nullopt;
  }
  if (tag == TT::kCastExp) {
    const auto& c = n->AsCastExpression();
    auto tn = c.TargetTypeName();
    auto pfx = [&](string_view p) {
      return tn.size() >= p.size() && EqId(tn.substr(0, p.size()), p);
    };
    const VT vt = c.TargetValueType();
    return (vt == VT::kNull || vt == VT::kArray)
               ? nullopt
               : OptT{{.t = vt, .u = pfx("UINT"), .iv = pfx("INTERVAL")}};
  }
  if (tag == TT::kUnaryExp) {
    const auto& u = n->AsUnaryExpression();
    const OptT ch = InferType(u.Child(), sc);
    return (!ch || u.Op() == UnaryOperation::kBitwiseNot)
               ? nullopt
               : (u.Op() == UnaryOperation::kMinus
                      ? (IsSNum(*ch) ? ch : nullopt)
                      : OptT{{.t = VT::kInt64}});
  }
  if (tag == TT::kBinaryExp) {
    const auto& b = n->AsBinaryExpression();
    const OptT l = InferType(b.Left(), sc), r = InferType(b.Right(), sc);
    const BO op = b.Op();
    if (!l || !r) {
      return nullopt;
    }
    if (IsComparison(op) || op == BO::kAnd || op == BO::kOr || op == BO::kXor ||
        op == BO::kLike || op == BO::kNotLike || op == BO::kIsDistinctFrom ||
        op == BO::kIsNotDistinctFrom) {
      return SType{.t = VT::kInt64};
    }
    if ((op == BO::kAdd || op == BO::kSubtract) && !l->iv && !r->iv && !l->u &&
        !r->u && (l->t == VT::kDate || r->t == VT::kDate)) {
      const VT o = l->t == VT::kDate ? r->t : l->t;
      return o == VT::kDate
                 ? (op == BO::kSubtract ? OptT{{.t = VT::kInt64}} : nullopt)
                 : (o == VT::kInt64 ? OptT{{.t = VT::kDate}} : nullopt);
    }
    const bool ar =
        IsSNum(*l) && IsSNum(*r) &&
        (op == BO::kDivide || op == BO::kAdd || op == BO::kSubtract ||
         op == BO::kMultiply || op == BO::kModulo);
    const VT rt =
        (op == BO::kDivide || l->t == VT::kDouble || r->t == VT::kDouble)
            ? VT::kDouble
            : VT::kInt64;
    return ar ? OptT{{.t = rt}} : nullopt;
  }
  return nullopt;
}
optional<Schema> ResolveBranchSchema(  // NOLINT(misc-no-recursion)
    const Stmt& br, const CteMap& ctes, TransactionContext* ctx, int d = 0) {
  if (d > 8 || !br.WithQueries().empty() || !NoSetOps(br)) {
    return nullopt;
  }
  vector<Column> cols;
  for (const Src& src : br.Sources()) {
    if (src.unnest || src.sample || src.is_lateral || src.from_nested_join ||
        !src.using_columns.empty()) {
      return nullopt;
    }
    const string q = src.alias.empty() ? src.table : src.alias;
    bool ok = false;
    if (src.query) {
      auto sub = ResolveBranchSchema(*src.query, ctes, ctx, d + 1);
      ok = sub.has_value();
      for (size_t i = 0; ok && i < src.query->SelectList().size(); ++i) {
        const NE& it = src.query->SelectList()[i];
        const OptT t = InferType(it.expression, *sub);
        ok = t.has_value();
        if (ok) {
          Column& col = cols.emplace_back(CN{q, ProjectionName(it, i)}, t->t);
          col.SetUnsigned(t->u);
          col.SetInterval(t->iv);
          col.SetCollation(static_cast<uint8_t>(t->col));
        }
      }
    } else {
      std::shared_ptr<Table> held;
      const auto it = ctes.find(src.table);
      const Schema* base =
          (it != ctes.end() && it->second) ? &it->second->schema : nullptr;
      if (it == ctes.end() && !src.table.empty() && ctx != nullptr) {
        if (auto tbl = ctx->GetTable(src.table); tbl.HasValue()) {
          held = tbl.Value();
          base = &held->GetSchema();
        }
      }
      ok = (base != nullptr);
      for (size_t i = 0; ok && i < base->ColumnCount(); ++i) {
        cols.emplace_back(base->GetColumn(i)).Name().schema = q;
      }
    }
    if (!ok) {
      return nullopt;
    }
  }
  return Schema("", std::move(cols));
}
bool BranchesAgree(const vector<const Stmt*>& brs, const vector<bool>& refs,
                   const CteMap& ctes, TransactionContext* ctx) {
  vector<Schema> scs;
  for (const Stmt* b : brs) {
    auto s = (b != nullptr && b->SelectList().size() == refs.size())
                 ? ResolveBranchSchema(*b, ctes, ctx)
                 : nullopt;
    if (!s) {
      return false;
    }
    scs.push_back(std::move(*s));
  }
  auto num = [](VT t) { return t == VT::kInt64 || t == VT::kDouble; };
  auto compat = [&](const SType& a, const SType& b) {
    return a.iv == b.iv &&
           ((a.t == b.t && a.u == b.u) || (num(a.t) && num(b.t)) ||
            (a.t == VT::kVarChar && (num(b.t) || b.t == VT::kDate)) ||
            (b.t == VT::kVarChar && (num(a.t) || a.t == VT::kDate)));
  };
  bool ok = !brs.empty();
  for (size_t c = 0; ok && c < refs.size(); ++c) {
    const OptT h = InferType(brs[0]->SelectList()[c].expression, scs[0]);
    ok = h || !refs[c];
    for (size_t bi = 1; ok && h && bi < brs.size(); ++bi) {
      const OptT bt = InferType(brs[bi]->SelectList()[c].expression, scs[bi]);
      ok = refs[c] ? (bt && *bt == *h) : (!bt || compat(*h, *bt));
    }
  }
  return ok;
}
struct BoundaryCtx {
  const Stmt& stmt;
  const Src& src;
  const Stmt& derived;
  const CteMap& ctes;
  TransactionContext* ctx;
  [[nodiscard]] StmtPtr WithDerived(Stmt upd, optional<Exprs> where = nullopt,
                                    optional<vector<NE>> sel = nullopt) const {
    auto out = std::make_shared<Stmt>(stmt);
    Src s = src;
    s.query = std::make_shared<Stmt>(std::move(upd));
    out->SetSources({std::move(s)});
    out->SetWhereClause(
        where ? (where->empty() ? Expr{} : CombineConjuncts(*where))
              : stmt.WhereClause());
    out->SetSelectList(sel ? *sel : stmt.SelectList());
    return out;
  }
  [[nodiscard]] StmtPtr PushWhere(bool to_qual, const auto& rebind) const {
    if (src.sample || !stmt.WhereClause()) {
      return nullptr;
    }
    Exprs in =
        SplitConjuncts(to_qual ? derived.Qualify() : derived.WhereClause());
    Exprs up;
    bool moved = false;
    for (const Expr& p : SplitConjuncts(stmt.WhereClause())) {
      if (Expr rb = rebind(p)) {
        in.push_back(std::move(rb));
        moved = true;
      } else {
        up.push_back(p);
      }
    }
    Stmt upd(derived);
    to_qual ? upd.SetQualify(CombineConjuncts(in))
            : upd.SetWhereClause(CombineConjuncts(in));
    return moved ? WithDerived(std::move(upd), std::move(up)) : nullptr;
  }
};
StmtPtr TryFlatten(const BoundaryCtx& c, bool single) {
  auto fj = [](JoinType j) {
    return j == JoinType::kInner || j == JoinType::kCross;
  };
  const bool mode_ok =
      single ? (c.stmt.GroupBy().empty() && !c.stmt.Distinct() &&
                IsFlattenableProj(c.derived))
             : (fj(c.src.join_type) && !c.src.sample &&
                !ContainsQuery(c.derived.WhereClause()) &&
                R::all_of(c.derived.Sources(), [&](const Src& s) {
                  return !s.unnest && (!s.query || !s.table.empty()) &&
                         fj(s.join_type) && !s.sample;
                }));
  if (!mode_ok || c.stmt.Sources().size() != 1 || c.stmt.WithTies() ||
      c.stmt.Having() || c.stmt.Qualify() || c.stmt.IsGroupAll() ||
      c.stmt.HasDistinctOn() || HasWindowFunctions(c.stmt) ||
      !NoSetOps(c.stmt) || StatementContainsVolatileFunction(c.stmt) ||
      c.derived.Sources().empty() || !NoClauses(c.derived) ||
      !NoSetOps(c.derived) || !c.derived.WithQueries().empty() ||
      !AllScalarDet(c.derived)) {
    return nullptr;
  }
  std::unordered_set<string> seen;
  for (const NE& it : single ? vector<NE>{} : c.derived.SelectList()) {
    const string n = ColLabel(it);
    if (!n.empty() && !seen.insert(AsciiToLower(n)).second) {
      return nullptr;
    }
  }
  const string da = c.src.alias.empty() ? "d" : c.src.alias;
  bool ok = true;
  auto sub = [&](const Expr& e) {
    Expr r = SubstProjCols(e, c.derived, da);
    ok = ok && r;
    return r;
  };
  vector<NE> sel;
  for (const NE& it : c.stmt.SelectList()) {
    sel.emplace_back(it.name, sub(it.expression));
  }
  auto is_al = [&](const string& n) {
    return R::any_of(c.stmt.SelectList(), [&](const NE& it) {
      return !it.name.empty() && EqId(it.name, n);
    });
  };
  vector<Stmt::OrderByTerm> ord;
  for (const auto& t : c.stmt.OrderBy()) {
    const CN* col = AsCol(t.expression);
    const bool bare = (!single || !t.ordinal_resolved) && col != nullptr &&
                      col->schema.empty() && is_al(col->name);
    if (single && !bare && !t.ordinal_resolved && t.expression &&
        R::any_of(t.expression->TouchedColumns(), [&](const CN& tc) {
          return tc.schema.empty() && is_al(tc.name);
        })) {
      return nullptr;
    }
    ord.push_back({bare ? t.expression : sub(t.expression), t.ascending,
                   t.nulls_first, t.ordinal_resolved});
  }
  Exprs where = single ? Exprs{} : SplitConjuncts(c.derived.WhereClause());
  if (c.stmt.WhereClause()) {
    Expr rb = sub(c.stmt.WhereClause());
    for (Expr& cj : single ? Exprs{std::move(rb)} : SplitConjuncts(rb)) {
      where.push_back(std::move(cj));
    }
  }
  Exprs gb;
  for (const Expr& k : single ? Exprs{} : c.stmt.GroupBy()) {
    gb.push_back(sub(k));
  }
  Src merged = c.derived.Sources()[0];
  if (!ok || (single && !MergeOuterSource(merged, c.src, false))) {
    return nullptr;
  }
  auto out = std::make_shared<Stmt>(c.stmt);
  out->SetSelectList(std::move(sel));
  out->SetWhereClause(where.empty() ? Expr{} : CombineConjuncts(where));
  out->SetOrderBy(std::move(ord));
  out->SetSources(single ? vector<Src>{std::move(merged)}
                         : c.derived.Sources());
  if (!single) {
    out->SetGroupBy(std::move(gb));
  }
  return out;
}
bool HasDot(const CN& c) {
  return c.name.find('.') != string::npos || c.schema.find('.') != string::npos;
}
StmtPtr TryFlattenWindowQualify(const BoundaryCtx& c) {
  if (c.src.is_lateral || c.src.from_nested_join || c.stmt.ForUpdate() ||
      c.derived.ForUpdate() || !NoClauses(c.derived, true) ||
      !c.derived.OrderBy().empty() || !NoSetOps(c.derived) ||
      !HasWindowFunctions(c.derived) ||
      StatementContainsVolatileFunction(c.derived)) {
    return nullptr;
  }
  std::unordered_set<string> names;
  for (const NE& it : c.derived.SelectList()) {
    const TT tag = it.expression ? it.expression->Type() : TT::kInvalid;
    const string n = ProjectionName(it, names.size());
    if ((tag != TT::kColumnValue && tag != TT::kConstantValue &&
         tag != TT::kWindowFunctionExp) ||
        (AsCol(it.expression) != nullptr && HasDot(*AsCol(it.expression))) ||
        n == "*" || !names.insert(AsciiToLower(n)).second) {
      return nullptr;
    }
  }
  return c.PushWhere(true, [&](const Expr& p) {
    return (IsSimplePred(p) && R::none_of(p->TouchedColumns(), HasDot))
               ? SubstProjCols(p, c.derived, c.src.alias)
               : Expr{};
  });
}
StmtPtr TryPushGroupKeyWhere(const BoundaryCtx& c) {
  const Stmt& d = c.derived;
  if (d.GroupBy().empty() || d.IsGroupAll() || d.HasLimit() ||
      d.Offset() != 0 || d.Qualify() || !NoSetOps(d) ||
      !d.WithQueries().empty() || HasWindowFunctions(d) ||
      StatementContainsVolatileFunction(d)) {
    return nullptr;
  }
  return c.PushWhere(false, [&](const Expr& p) {
    auto is_k = [&](const CN& col) {
      const auto i = FindProjIdx(d, col.name, true);
      const CN* ic = i ? AsCol(d.SelectList()[*i].expression) : nullptr;
      return ic && R::any_of(d.GroupBy(), [&](const Expr& k) {
               return AsCol(k) && *AsCol(k) == *ic;
             });
    };
    return (IsSimplePred(p) && R::all_of(p->TouchedColumns(), is_k))
               ? SubstProjCols(p, d, c.src.alias)
               : Expr{};
  });
}
bool IsAllUnionAll(const Stmt& s) {
  return !s.UnionDistinct() && R::all_of(s.SetOperationKinds(), [](SOK k) {
    return k == SOK::kUnionAll;
  });
}
bool NoCustomMatch(const Stmt& s, size_t i) {
  auto m = s.MatchFor(i);
  return !m.by_name && !m.corresponding && m.columns.empty();
}
StmtPtr RebuildUnion(const BoundaryCtx& c, const auto& build, bool keep_kind,
                     bool skip_null = false, optional<Exprs> where = nullopt,
                     optional<vector<NE>> sel = nullopt) {
  StmtPtr head = build(c.derived, false, 0);
  if (!head) {
    return nullptr;
  }
  const auto& kinds = c.derived.SetOperationKinds();
  const auto& matches = c.derived.Matches();
  head->ClearUnionAll();
  head->SetSetOperationTree(nullptr);
  for (size_t i = 0; i < c.derived.UnionAll().size(); ++i) {
    const StmtPtr& raw = c.derived.UnionAll()[i];
    if (StmtPtr b = raw ? build(*raw, true, i) : nullptr) {
      head->AddSetOperation(
          keep_kind && i < kinds.size() ? kinds[i] : SOK::kUnionAll,
          std::move(b), i < matches.size() ? matches[i] : SetOperationMatch{});
    } else if (raw || !skip_null) {
      return nullptr;
    }
  }
  return c.WithDerived(std::move(*head), std::move(where), std::move(sel));
}
StmtPtr TryPushUnionPreds(const BoundaryCtx& c, const string& alias,
                          const Exprs& push, const Exprs& rem) {
  vector<const Stmt*> brs{&c.derived};
  for (const auto& b : c.derived.UnionAll()) {
    brs.push_back(b.get());
  }
  vector<bool> refs(c.derived.SelectList().size(), false);
  for (const Expr& p : push) {
    for (const CN& col : p->TouchedColumns()) {
      if (const auto i = FindProjIdx(c.derived, col.name)) {
        refs[*i] = true;
      }
    }
  }
  return BranchesAgree(brs, refs, c.ctes, c.ctx)
             ? RebuildUnion(
                   c,
                   [&](const Stmt& br, bool tail, size_t bi) -> StmtPtr {
                     if (tail && (!NoSetOps(br) || !br.WithQueries().empty() ||
                                  br.SelectList().size() !=
                                      c.derived.SelectList().size() ||
                                  !IsSimpleUnagg(br) ||
                                  !NoCustomMatch(c.derived, bi))) {
                       return nullptr;
                     }
                     auto cp = std::make_shared<Stmt>(br);
                     Exprs bw = SplitConjuncts(cp->WhereClause());
                     bool ok = true;
                     for (const Expr& p : push) {
                       ok = ok && bw.emplace_back(RebindBranchPred(p, c.derived,
                                                                   br, alias));
                     }
                     cp->SetWhereClause(CombineConjuncts(bw));
                     return ok ? cp : nullptr;
                   },
                   true, false, rem)
             : nullptr;
}
StmtPtr TryPushUnionAllLimit(const BoundaryCtx& c) {
  if (c.src.sample || c.stmt.WhereClause() || !NoClauses(c.stmt, false, true) ||
      !c.stmt.OrderBy().empty() || c.stmt.WithTies() ||
      !c.derived.OrderBy().empty() || c.derived.WithTies() ||
      !c.stmt.HasLimit() || c.stmt.Limit() == 0 || !IsAllUnionAll(c.derived) ||
      HasAgg(c.stmt.SelectList())) {
    return nullptr;
  }
  const size_t cap = c.stmt.Limit();
  bool changed = false;
  auto r = RebuildUnion(
      c,
      [cap, &changed](const Stmt& br, bool, size_t) {
        auto cp = std::make_shared<Stmt>(br);
        if (!cp->HasLimit() && cp->Offset() == 0) {
          cp->SetLimit(cap);
          changed = true;
        }
        return cp;
      },
      false, true);
  return changed ? r : nullptr;
}
bool IsFlatBranch(const Stmt& s, bool allow_set = false) {
  return s.WithQueries().empty() && (allow_set || NoSetOps(s)) &&
         NoClauses(s) && !s.WithTies() && s.OrderBy().empty() && !s.AsStruct();
}
StmtPtr TryPushUnionAllScalarAgg(const BoundaryCtx& c) {
  if (!IsFlatBranch(c.stmt) || c.stmt.WhereClause() ||
      c.stmt.SelectList().empty() || c.src.is_lateral ||
      c.src.from_nested_join || !c.src.using_columns.empty() ||
      c.src.join_condition || !IsFlatBranch(c.derived, true) ||
      !IsAllUnionAll(c.derived) ||
      c.derived.SetOperationKinds().size() > c.derived.UnionAll().size()) {
    return nullptr;
  }
  Stmt head(c.derived);
  head.ClearUnionAll();
  head.SetSetOperationTree(nullptr);
  vector<const Stmt*> brs{&head};
  for (size_t i = 0; i < c.derived.UnionAll().size(); ++i) {
    brs.push_back(NoCustomMatch(c.derived, i) ? c.derived.UnionAll()[i].get()
                                              : nullptr);
  }
  const size_t w = head.SelectList().size();
  if (w == 0 || R::any_of(brs, [w](const Stmt* b) {
        return !b || !IsFlatBranch(*b) || b->SelectList().size() != w ||
               R::any_of(b->SelectList(), [](const NE& it) {
                 return BadItem(it) || ContainsAggregate(it.expression) ||
                        ContainsQuery(it.expression);
               });
      })) {
    return nullptr;
  }
  auto res = [&](const CN& col) -> optional<size_t> {
    return (col.schema.empty() ||
            (!c.src.alias.empty() && EqId(col.schema, c.src.alias)))
               ? FindProjIdx(head, col.name, true, false)
               : nullopt;
  };
  vector<const AggregateExpression*> pushed;
  std::unordered_map<const AggregateExpression*, size_t> a2i;
  vector<bool> refs(w, false);
  auto ucol = [](size_t i) { return "__tinylamb_uagg_a_" + std::to_string(i); };
  // Do not push AVG: branch reconstruction alters ULP/overflow semantics.
  auto collect = [&](auto& self, const Expr& n, bool in_agg) -> bool {
    if (const CN* col = AsCol(n)) {
      const auto i = in_agg ? res(*col) : nullopt;
      if (i) {
        refs[*i] = true;
      }
      return i.has_value();
    }
    if (n && n->Type() == TT::kAggregateExp && !ContainsParameterSlot(n)) {
      const auto& a = n->AsAggregateExpression();
      const AT op = a.GetType();
      const bool st = IsCountStar(a);
      if (in_agg || a.Distinct() || a.IgnoreNulls() ||
          a.Having() != AggregateHavingModifier::kNone || a.HavingCondition() ||
          !a.InnerOrderBy().empty() || a.InnerLimit() || a.SecondaryArg() ||
          !a.TrailingArgs().empty() || a.WhereFilter() ||
          a.NeedsGroupContext() || a.HasInnerGroupBy() ||
          (op != AT::kCount && op != AT::kSum && op != AT::kMin &&
           op != AT::kMax) ||
          (!st && (!a.Child() || !self(self, a.Child(), true)))) {
        return false;
      }
      if (a2i.emplace(&a, pushed.size()).second) {
        pushed.push_back(&a);
      }
      return true;
    }
    return n && n->Type() != TT::kQueryExp &&
           n->Type() != TT::kWindowFunctionExp &&
           n->Type() != TT::kAggregateExp && !ContainsParameterSlot(n) &&
           R::all_of(ExpressionChildren(n),
                     [&](const Expr& ch) { return self(self, ch, in_agg); });
  };
  if (R::any_of(c.stmt.SelectList(),
                [&](const NE& i) {
                  return !collect(collect, i.expression, false);
                }) ||
      pushed.empty() || !BranchesAgree(brs, refs, c.ctes, c.ctx)) {
    return nullptr;
  }
  vector<NE> outer;
  for (size_t i = 0; i < c.stmt.SelectList().size(); ++i) {
    const NE& it = c.stmt.SelectList()[i];
    outer.emplace_back(
        it.name.empty() ? ProjectionName(it, i) : it.name,
        RewriteTree(it.expression, [&](const Expr& n, bool* h) -> Expr {
          const auto* a = (*h = (n->Type() == TT::kAggregateExp))
                              ? &n->AsAggregateExpression()
                              : nullptr;
          return a ? AggregateExpressionExp(
                         a->GetType() == AT::kCount ? AT::kSum : a->GetType(),
                         ColumnValueExp(ucol(a2i.at(a))))
                   : Expr{};
        }));
  }
  return RebuildUnion(
      c,
      [&](const Stmt& br, bool, size_t) -> StmtPtr {
        auto out = std::make_shared<Stmt>(br);
        vector<NE> bs;
        bool ok = true;
        for (size_t i = 0; i < pushed.size(); ++i) {
          const bool st = IsCountStar(*pushed[i]);
          Expr ch =
              st ? pushed[i]->Child()
                 : RewriteTree(pushed[i]->Child(), [&](const Expr& n, bool* h) {
                     const CN* col = AsCol(n);
                     *h = (col != nullptr);
                     const auto ci = col ? res(*col) : nullopt;
                     return ci ? br.SelectList()[*ci].expression : Expr{};
                   });
          ok = ok && (st || ch);
          bs.emplace_back(ucol(i), AggregateExpressionExp(pushed[i]->GetType(),
                                                          std::move(ch)));
        }
        out->SetSelectList(std::move(bs));
        return ok ? out : nullptr;
      },
      false, false, nullopt, std::move(outer));
}
}  // namespace
size_t FlattenableProjectionDepth(const SelectStatement& statement) {
  return (statement.Sources().size() == 1 && statement.Sources()[0].query &&
          IsFlattenableProj(*statement.Sources()[0].query))
             ? 1 + FlattenableProjectionDepth(*statement.Sources()[0].query)
             : 0;
}
StmtPtr OptimizeDerivedBoundaries(const SelectStatement& statement,
                                  const CteMap& inherited_ctes,
                                  TransactionContext* context) {
  if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess ||
      statement.Sources().size() != 1 || !statement.Sources()[0].query) {
    return nullptr;
  }
  const Src& src = statement.Sources()[0];
  const Stmt& derived = *src.query;
  if (derived.Sources().empty() ||
      (!derived.Sources()[0].table.empty() &&
       (derived.WithQueries().contains(derived.Sources()[0].table) ||
        inherited_ctes.contains(derived.Sources()[0].table)))) {
    return nullptr;
  }
  const BoundaryCtx c{.stmt = statement,
                      .src = src,
                      .derived = derived,
                      .ctes = inherited_ctes,
                      .ctx = context};
  if (R::none_of(statement.SelectList(),
                 [](const NE& i) { return AnyNode(i.expression, IsStar); }) &&
      IsIdentityDerived(derived) &&
      ParentOnlyRefsDerived(statement, src, derived)) {
    Src merged = derived.Sources()[0];
    if (!MergeOuterSource(merged, src, true)) {
      return nullptr;
    }
    auto out = std::make_shared<Stmt>(statement);
    out->SetSources({std::move(merged)});
    return out;
  }
  for (auto fn : {+[](const BoundaryCtx& x) { return TryFlatten(x, true); },
                  +[](const BoundaryCtx& x) { return TryFlatten(x, false); },
                  +TryFlattenWindowQualify, +TryPushGroupKeyWhere}) {
    if (auto r = fn(c)) {
      return r;
    }
  }
  const string u_alias = src.alias.empty() ? "u" : src.alias;
  if (!derived.UnionAll().empty() &&
      (!derived.GetSetOperationTree() ||
       !derived.GetSetOperationTree()->grouped) &&
      R::all_of(derived.SetOperationKinds(), [](SOK k) {
        return k == SOK::kUnionAll || k == SOK::kUnion;
      })) {
    if (!src.sample && statement.WhereClause()) {
      Exprs push, rem;
      for (const Expr& cj : SplitConjuncts(statement.WhereClause())) {
        (PredCanEnter(cj, derived, u_alias) ? push : rem).push_back(cj);
      }
      return push.empty() ? nullptr : TryPushUnionPreds(c, u_alias, push, rem);
    }
    auto r = TryPushUnionAllLimit(c);
    return r ? r : TryPushUnionAllScalarAgg(c);
  }
  if (!derived.UnionAll().empty() || derived.GetSetOperationTree()) {
    return nullptr;
  }
  const string d_alias = src.alias.empty() ? "d" : src.alias;
  return c.PushWhere(false, [&](const Expr& p) {
    return PredCanEnter(p, derived, u_alias)
               ? RebindBranchPred(p, derived, derived, d_alias)
               : Expr{};
  });
}
}  // namespace tinylamb::relational_detail
