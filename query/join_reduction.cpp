/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/join_reduction.hpp"

#include <cmath>
#include <memory>
#include <ranges>
#include <span>

#include "common/log_message.hpp"
#include "common/set_operation.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/unary_expression.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {
using namespace select_rewrite_detail;
namespace rd = relational_detail;
namespace rg = std::ranges;
using std::nullopt, std::optional, std::to_string, std::vector;
using AT = AggregationType;
using BO = BinaryOperation;
using UO = UnaryOperation;
using TT = TypeTag;
using VT = ValueType;
using JT = JoinType;
using CN = ColumnName;
using NE = NamedExpression;
using Expr = Expression;
using Stmt = SelectStatement;
using Src = SelectSource;
using Txn = TransactionContext;
using Str = std::string;
using SV = std::string_view;
using StrSet = std::unordered_set<Str>;
using StrIdx = std::unordered_map<Str, size_t>;
using ExprMap = std::unordered_map<Str, Expr>;
using ExprVec = vector<Expr>;
using StmtPtr = std::shared_ptr<Stmt>;
using CteMap = std::unordered_map<Str, StmtPtr>;
using CteDefMap = std::unordered_map<Str, const Stmt*>;

constexpr auto& IdEq = IdentifierEquals;
constexpr auto& OutName = ExplicitOrColumnOutputName;
constexpr auto& HasStar = SelectListHasStarOrModifiers;
constexpr auto& BinExp = BinaryExpressionExp;
Str Low(SV s) { return AsciiToLower(s); }
bool In(auto v, auto... xs) { return ((v == xs) || ...); }
bool Always(const Expr& /*unused*/) { return true; }
bool Is(const Expr& e, TT t) { return e && e->Type() == t; }
bool IsCol(const Expr& e) { return Is(e, TT::kColumnValue); }
bool IsConst(const Expr& e) { return Is(e, TT::kConstantValue); }
bool IsBin(const Expr& e) { return Is(e, TT::kBinaryExp); }
const auto& Bin(const Expr& e) { return e->AsBinaryExpression(); }
const auto& Un(const Expr& e) { return e->AsUnaryExpression(); }
const auto& Agg(const Expr& e) { return e->AsAggregateExpression(); }
const auto& Col(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
const auto& Val(const Expr& e) { return e->AsConstantValue().GetValue(); }
Expr ColExp(SV s, SV n) { return ColumnValueExp({s, n}); }
bool BadName(SV n) { return n.empty() || n == "*"; }
bool IsInner(JT j) { return j == JT::kCross || j == JT::kInner; }
bool IsRF(JT j) { return j == JT::kRight || j == JT::kFull; }
bool IsSetOp(const Stmt& s) {
  return !s.UnionAll().empty() || s.GetSetOperationTree() != nullptr;
}
bool IsPlainSlot(const Src& s) {
  return !s.unnest && !s.is_lateral && !s.sample && !s.vector_search &&
         s.using_columns.empty() && !s.from_nested_join;
}
bool NoGroupOrLimit(const Stmt& s) {
  return s.GroupBy().empty() && !s.Having() && !s.Qualify() && !s.HasLimit() &&
         s.Offset() == 0;
}
bool SimpleSingleSrc(const Stmt& s) {
  return s.Sources().size() == 1 && !s.IsGroupAll() && !s.Qualify() &&
         !s.Distinct() && !s.HasDistinctOn() && !s.ForUpdate() &&
         !s.AsStruct() && !s.WithTies() && s.WithQueries().empty() &&
         !IsSetOp(s) && !HasStar(s);
}
bool QualOk(SV s, SV a, SV b = {}) {
  return s.empty() || (!a.empty() && IdEq(s, a)) || (!b.empty() && IdEq(s, b));
}
bool WinOrQ(const Expr& e) {
  return In(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp);
}
bool Cplx(const Expr& e) { return e->Type() == TT::kAggregateExp || WinOrQ(e); }
bool HasCplx(const Expr& e) { return AnyExpressionNode(e, Cplx); }
bool IsImpureOrAgg(const Expr& e) {
  return !DerivedExpressionIsImmutable(e) || rd::ContainsAggregate(e) ||
         AnyExpressionNode(e, [](const Expr& n) {
           return dynamic_cast<const ParameterSlot*>(n.get()) != nullptr;
         });
}
bool IsArith(BO op) {
  return In(op, BO::kAdd, BO::kSubtract, BO::kMultiply, BO::kDivide,
            BO::kModulo, BO::kShiftLeft, BO::kShiftRight, BO::kXor);
}
bool IsPlainAggSub(const Stmt& s, bool allow_multi = false,
                   bool allow_limit = false) {
  const bool group_lim_ok =
      allow_limit ? (s.GroupBy().empty() && !s.Having() && !s.Qualify() &&
                     s.Offset() == 0 && !s.WithTies() &&
                     (!s.HasLimit() || s.Limit() > 0))
                  : NoGroupOrLimit(s);
  return (allow_multi ? !s.Sources().empty() : s.Sources().size() == 1) &&
         s.WithQueries().empty() && !IsSetOp(s) && !s.Distinct() &&
         !s.HasDistinctOn() && group_lim_ok && s.SelectList().size() == 1 &&
         s.WhereClause();
}
const BinaryExpression* MatchColEq(const Expr& e) {
  if (!IsBin(e)) {
    return nullptr;
  }
  const auto& b = Bin(e);
  if (b.Op() == BO::kEquals && IsCol(b.Left()) && IsCol(b.Right())) {
    return &b;
  }
  return nullptr;
}
bool HasExpr(const ExprVec& v, const Expr& e) {
  return rg::any_of(v, [&](const Expr& x) { return ExprAstEquals(x, e); });
}
bool PushUnique(ExprVec* v, Expr e) {
  if (HasExpr(*v, e)) {
    return false;
  }
  v->push_back(std::move(e));
  return true;
}
vector<ExprVec> SplitAll(const ExprVec& v) {
  vector<ExprVec> out(v.size());
  for (size_t i = 0; i < v.size(); ++i) {
    out[i] = SplitConjuncts(v[i]);
  }
  return out;
}
void AddColsLower(const Schema& s, StrSet* out) {
  for (size_t i = 0; i < s.ColumnCount(); ++i) {
    out->insert(Low(s.GetColumn(i).Name().name));
  }
}
void AddSrcNames(const Src& s, StrSet* out) {
  if (!s.alias.empty()) {
    out->insert(Low(s.alias));
  }
  if (!s.table.empty()) {
    out->insert(Low(s.table));
  }
}
bool BuildOutIdx(const Stmt& s, bool no_star, StrIdx* idx,
                 vector<Str>* names = nullptr) {
  const auto& sl = s.SelectList();
  if (sl.empty()) {
    return false;
  }
  for (size_t i = 0; i < sl.size(); ++i) {
    Str nm = OutName(sl[i]);
    if ((no_star ? BadName(nm) : nm.empty()) ||
        !idx->emplace(Low(nm), i).second) {
      return false;
    }
    if (names != nullptr) {
      names->push_back(std::move(nm));
    }
  }
  return true;
}
bool WalkPlain(const Expr& e, auto&& on_agg, auto&& on_col) {
  if (!e) {
    return true;
  }
  if (WinOrQ(e)) {
    return false;
  }
  if (e->Type() == TT::kAggregateExp) {
    return on_agg(Agg(e));
  }
  if (e->Type() == TT::kColumnValue) {
    return on_col(Col(e));
  }
  return rg::all_of(ExpressionChildren(e),
                    [&](auto& c) { return WalkPlain(c, on_agg, on_col); });
}
bool CheckClauses(const Stmt& s, auto&& fn) {
  return rg::all_of(s.SelectList(),
                    [&](const auto& it) { return fn(it.expression, false); }) &&
         (s.IsGroupAll() ||
          rg::all_of(s.GroupBy(),
                     [&](const auto& gk) { return fn(gk, true); })) &&
         rg::all_of(s.OrderBy(),
                    [&](const auto& t) { return fn(t.expression, true); });
}
bool RewriteWhere(Stmt* s, auto&& emit) {
  ExprVec out;
  bool ch = false;
  for (const Expr& c : SplitConjuncts(s->WhereClause())) {
    bool r = emit(c, &out);
    ch |= r;
    if (!r) {
      out.push_back(c);
    }
  }
  if (ch) {
    s->SetWhereClause(CombineConjuncts(out));
  }
  return ch;
}

struct Rel {
  size_t idx{0};
  Str name;
  std::shared_ptr<Table> table;
  Schema owned;
  [[nodiscard]] const Schema& schema() const {
    return table ? table->GetSchema() : owned;
  }
  [[nodiscard]] const Column& GetCol(slot_t s) const {
    return schema().GetColumn(s);
  }
  [[nodiscard]] CN ColName(slot_t s) const {
    return {name, GetCol(s).Name().name};
  }
  [[nodiscard]] Expr ColExpr(slot_t s) const {
    return ColumnValueExp(ColName(s));
  }
};
using RelSpan = std::span<const Rel>;
struct ColRef {
  size_t rel{0};
  slot_t slot{0};
  bool operator==(const ColRef&) const noexcept = default;
};
struct ResolveOpts {
  bool derived{false}, join_cond{true}, no_rf{false};
  const CteDefMap* cte_defs{nullptr};
};

optional<ColRef> ResolveCol(const CN& cn, RelSpan rels, bool unique = true) {
  if (BadName(cn.name)) {
    return nullopt;
  }
  optional<ColRef> match;
  for (const Rel& r : rels) {
    if (!cn.schema.empty() && !IdEq(r.name, cn.schema)) {
      continue;
    }
    const Schema& sc = r.schema();
    int off = sc.Offset({"", cn.name});
    if (off >= 0 && unique) {
      for (auto c = static_cast<slot_t>(off + 1); c < sc.ColumnCount(); ++c) {
        if (IdEq(sc.GetColumn(c).Name().name, cn.name)) {
          return nullopt;
        }
      }
    }
    if (off < 0) {
      if (!cn.schema.empty()) {
        return nullopt;
      }
      continue;
    }
    if (match) {
      return nullopt;
    }
    match = ColRef{.rel = r.idx, .slot = static_cast<slot_t>(off)};
  }
  return match;
}
bool ResolveSources(const Stmt& stmt, const StrSet* ctes, Txn& ctx,
                    vector<Rel>* out, ResolveOpts opts = {}) {
  out->clear();
  const auto& srcs = stmt.Sources();
  if (srcs.empty()) {
    return false;
  }
  StrSet seen;
  for (size_t i = 0; i < srcs.size(); ++i) {
    const Src& src = srcs[i];
    if (!IsPlainSlot(src) || (!opts.join_cond && src.join_condition) ||
        (opts.no_rf && i > 0 && IsRF(src.join_type))) {
      return false;
    }
    const Stmt* cte_body = nullptr;
    if (!src.query && !src.table.empty() && opts.cte_defs != nullptr) {
      if (auto it = opts.cte_defs->find(Low(src.table));
          it != opts.cte_defs->end() && it->second != nullptr) {
        cte_body = it->second;
      }
    }
    if (src.query || cte_body != nullptr) {
      const Stmt& body = src.query ? *src.query : *cte_body;
      Str qual = src.query ? src.alias : SourceEffectiveName(src);
      StrIdx di;
      vector<Str> dn;
      if ((src.query && !opts.derived) || qual.empty() || HasStar(body) ||
          IsSetOp(body) || !seen.insert(Low(qual)).second ||
          !BuildOutIdx(body, false, &di, &dn)) {
        return false;
      }
      ResolveOpts child_opts = opts;
      child_opts.join_cond = true;
      CteDefMap child_ctes;
      if (opts.cte_defs != nullptr) {
        child_ctes = *opts.cte_defs;
        if (cte_body != nullptr) {
          child_ctes.erase(Low(src.table));
        }
        for (const auto& [wn, wb] : body.WithQueries()) {
          if (wb && !body.IsRecursiveWith(wn)) {
            child_ctes[Low(wn)] = wb.get();
          } else {
            child_ctes.erase(Low(wn));
          }
        }
        child_opts.cte_defs = &child_ctes;
      }
      vector<Rel> srels;
      bool sok = ResolveSources(body, ctes, ctx, &srels, child_opts);
      vector<Column> dcols;
      for (size_t si = 0; si < dn.size(); ++si) {
        Column dc(dn[si], VT::kNull);
        const Expr& se = body.SelectList()[si].expression;
        if (auto sr = sok && IsCol(se) ? ResolveCol(Col(se), srels) : nullopt) {
          const Column& bc = srels[sr->rel].GetCol(sr->slot);
          dc = bc.Projected(dc.Name());
        }
        dcols.push_back(std::move(dc));
      }
      Str schema_name = qual;
      out->push_back({i,
                      std::move(qual),
                      nullptr,
                      {std::move(schema_name), std::move(dcols)}});
      continue;
    }
    if (src.table.empty() ||
        ((ctes != nullptr) && (ctes->contains(Low(src.table)) ||
                               stmt.WithQueries().contains(src.table)))) {
      return false;
    }
    auto tbl = ctx.GetTable(src.table);
    Str qual = SourceEffectiveName(src);
    if (!tbl.HasValue() || !tbl.Value() || !seen.insert(Low(qual)).second) {
      return false;
    }
    out->push_back({i, std::move(qual), tbl.MoveValue(), {}});
  }
  return true;
}
bool CollectExprRels(const Expr& e, RelSpan rels,
                     std::unordered_set<size_t>* touched, bool unique = true) {
  if (!e) {
    return true;
  }
  for (const CN& cn : e->TouchedColumns()) {
    auto r = ResolveCol(cn, rels, unique);
    if (!r) {
      return false;
    }
    if (touched != nullptr) {
      touched->insert(r->rel);
    }
  }
  return true;
}
bool ComparableEq(const Column& a, const Column& b) noexcept {
  return a.Type() == b.Type() && a.IsUnsigned() == b.IsUnsigned() &&
         a.GetCollation() == b.GetCollation() &&
         In(a.Type(), VT::kInt64, VT::kDate, VT::kTimestamp, VT::kDatetime,
            VT::kTime, VT::kDouble, VT::kVarChar);
}
optional<std::pair<bool, ColRef>> ResolveScoped(const CN& cn, RelSpan in,
                                                RelSpan out) {
  if (auto r = ResolveCol(cn, in)) {
    return std::pair{true, *r};
  }
  if (auto r = ResolveCol(cn, out)) {
    return std::pair{false, *r};
  }
  return nullopt;
}
optional<Expr> RewriteInner(const Expr& e, RelSpan in, RelSpan out, bool qual) {
  return TryMapExpression(e, Always, [&](auto& n, bool*) -> optional<Expr> {
    if (!IsCol(n)) {
      return n;
    }
    auto res = ResolveScoped(Col(n), in, out);
    if (!res || !res->first) {
      return nullopt;
    }
    const Rel& rel = in[res->second.rel];
    const Str& nm = rel.GetCol(res->second.slot).Name().name;
    return qual ? ColExp(rel.name, nm) : ColumnValueExp(CN(nm));
  });
}

// Lean: NullRejectionAndGroupRewrites.lean (repairedIsStrict_sound,
// cpp_empty_in_isFalse_bug, repairedRejectsAndNeverFalse_sound,
// cpp_neverFalse_sub_and_bitNot_bug) & BagRel.lean (outer_to_inner_join_sound).
bool QualBy(const Expr& e, const StrSet& q) {
  return !Col(e).schema.empty() && q.contains(Col(e).schema);
}
bool IsStrictOnQualifiers(const Expr& e, const StrSet& q) {
  if (!e) {
    return false;
  }
  auto st = [&](const Expr& x) { return IsStrictOnQualifiers(x, q); };
  const TT t = e->Type();
  if (t == TT::kColumnValue) {
    return QualBy(e, q);
  }
  if (t == TT::kCastExp) {
    return st(e->AsCastExpression().Child());
  }
  if (t == TT::kBinaryExp) {
    return IsArith(Bin(e).Op()) && (st(Bin(e).Left()) || st(Bin(e).Right()));
  }
  if (t == TT::kUnaryExp) {
    return In(Un(e).Op(), UO::kNot, UO::kMinus, UO::kBitwiseNot) &&
           st(Un(e).Child());
  }
  if (t == TT::kInExp) {  // `NULL IN ()` is FALSE, not NULL.
    const auto& in = e->AsInExpression();
    return !in.list_.empty() && (st(in.child_) || rg::all_of(in.list_, st));
  }
  if (t != TT::kFunctionCallExp) {
    return false;
  }
  const auto& fn = e->AsFunctionCallExpression();
  return In(SV(fn.FuncName()), "abs", "lower", "upper", "length", "trim") &&
         rg::any_of(fn.Args(), st);
}
bool PlainUnionHdr(const Stmt& s) {
  return !s.UnionDistinct() && !s.UnionByName() && !s.HasLimit() &&
         s.Offset() == 0 && s.OrderBy().empty() && s.WithQueries().empty();
}
bool CollectUnionAllPtrs(const Stmt& s, size_t max_extra, bool short_kinds,
                         vector<const Stmt*>* out) {
  out->clear();
  if (!PlainUnionHdr(s)) {
    return false;
  }
  for (const auto& m : s.Matches()) {
    if (m.by_name || m.corresponding || !m.columns.empty()) {
      return false;
    }
  }
  const auto& tree = s.GetSetOperationTree();
  const Stmt* first = tree ? tree->first.get() : &s;
  const auto& rest = tree ? tree->branches : s.UnionAll();
  const auto& kinds = tree ? tree->kinds : s.SetOperationKinds();
  if ((first == nullptr) || rest.empty() || rest.size() > max_extra ||
      ((tree || !short_kinds) && kinds.size() != rest.size())) {
    return false;
  }
  out->push_back(first);
  for (size_t k = 0; k < rest.size(); ++k) {
    if (!rest[k] ||
        (k < kinds.size() && kinds[k] != SetOperationKind::kUnionAll)) {
      return false;
    }
    out->push_back(rest[k].get());
  }
  return out->size() >= 2;
}
bool WalkCte(Stmt* st, StrSet ctes, bool setops, bool hide_self, Txn& ctx,
             auto&& fn) {
  if (!st) {
    return false;
  }
  const StrSet outer = ctes;
  for (const auto& [nm, _] : st->WithQueries()) {
    ctes.insert(Low(nm));
  }
  bool ch = false;
  auto rec = [&](Stmt* s, StrSet sc) {
    if (s) {
      ch |= WalkCte(s, std::move(sc), setops, hide_self, ctx, fn);
    }
  };
  for (const auto& [nm, body] : st->WithQueries()) {
    if (!body || st->IsRecursiveWith(nm)) {
      continue;
    }
    StrSet bc = ctes;
    if (Str l = Low(nm); hide_self && !outer.contains(l)) {
      bc.erase(l);
    }
    rec(body.get(), std::move(bc));
  }
  for (const Src& s : st->Sources()) {
    if (!s.is_lateral) {
      rec(s.query.get(), ctes);
    }
  }
  if (setops) {
    for (const auto& br : st->UnionAll()) {
      rec(br.get(), ctes);
    }
    if (const auto& t = st->GetSetOperationTree()) {
      rec(t->first.get(), ctes);
      for (const auto& br : t->branches) {
        rec(br.get(), ctes);
      }
    }
  }
  ch |= fn(st, ctes, ctx);
  return ch;
}

struct Scaled {
  Expr core, scale;
  BO op{BO::kMultiply};
  bool left{true};
  [[nodiscard]] Expr Apply(Expr b) const {
    return !scale ? b
           : left ? BinExp(scale, op, std::move(b))
                  : BinExp(std::move(b), op, scale);
  }
};
optional<Scaled> MatchScaled(const Expr& e, auto&& is_core, auto&& is_const) {
  if (!e) {
    return nullopt;
  }
  if (is_core(e)) {
    return Scaled{
        .core = e, .scale = nullptr, .op = BO::kMultiply, .left = true};
  }
  if (!IsBin(e)) {
    return nullopt;
  }
  const BO op = Bin(e).Op();
  if (!In(op, BO::kMultiply, BO::kAdd, BO::kSubtract, BO::kDivide)) {
    return nullopt;
  }
  const Expr &l = Bin(e).Left(), &r = Bin(e).Right();
  if (op != BO::kDivide && is_const(l) && is_core(r)) {
    return Scaled{.core = r, .scale = l, .op = op, .left = true};
  }
  if (is_core(l) && is_const(r)) {
    if (op == BO::kDivide) {
      if (!IsConst(r)) {
        return nullopt;
      }
      const Value& v = Val(r);
      const bool nonzero =
          (v.type == VT::kInt64 && v.value.int_value != 0) ||
          (v.type == VT::kDouble && std::isfinite(v.value.double_value) &&
           v.value.double_value != 0.0);
      if (!nonzero) {
        return nullopt;
      }
    }
    return Scaled{.core = l, .scale = r, .op = op, .left = false};
  }
  return nullopt;
}
void CollectAliasesInUse(const Stmt& st, StrSet* used) {
  for (const Src& s : st.Sources()) {
    AddSrcNames(s, used);
    if (s.query) {
      CollectAliasesInUse(*s.query, used);
    }
  }
  for (const auto& [nm, body] : st.WithQueries()) {
    used->insert(Low(nm));
    if (body) {
      CollectAliasesInUse(*body, used);
    }
  }
  for (const auto& it : st.SelectList()) {
    if (!it.name.empty()) {
      used->insert(Low(it.name));
    }
  }
}
struct CorrPair {
  size_t in_rel{0};
  slot_t in_slot{0};
  ColRef out_ref;
  bool operator==(const CorrPair&) const noexcept = default;
};
bool ClassifyCorrWhere(const Expr& w, RelSpan in, RelSpan out, bool req_safe,
                       bool dedup, vector<CorrPair>* pairs, ExprVec* locals) {
  for (const Expr& sc : SplitConjuncts(w)) {
    if (!sc || IsImpureOrAgg(sc)) {
      return false;
    }
    bool tin = false, tout = false;
    for (const CN& cn : sc->TouchedColumns()) {
      auto res = ResolveScoped(cn, in, out);
      if (!res) {
        return false;
      }
      (res->first ? tin : tout) = true;
    }
    if (!tout && (tin || req_safe)) {
      if (req_safe) {
        auto u = RewriteInner(sc, in, out, false);
        if (!u || !SafeToReduceEvaluationCountWithSchema(*u, in[0].schema())) {
          return false;
        }
      }
      auto q = RewriteInner(sc, in, out, true);
      if (!q) {
        return false;
      }
      locals->push_back(std::move(*q));
      continue;
    }
    const auto* eq = (tin && tout) ? MatchColEq(sc) : nullptr;
    if (eq == nullptr) {
      return false;
    }
    auto l = ResolveScoped(Col(eq->Left()), in, out);
    auto r = ResolveScoped(Col(eq->Right()), in, out);
    if (!l || !r || l->first == r->first) {
      return false;
    }
    ColRef ir = l->first ? l->second : r->second;
    ColRef orf = l->first ? r->second : l->second;
    if (!ComparableEq(in[ir.rel].GetCol(ir.slot),
                      out[orf.rel].GetCol(orf.slot))) {
      return false;
    }
    CorrPair cp{.in_rel = ir.rel, .in_slot = ir.slot, .out_ref = orf};
    if (!dedup || rg::find(*pairs, cp) == pairs->end()) {
      pairs->push_back(cp);
    }
  }
  return true;
}

// A collection projection is a grouped relation over the correlation keys.
// Retain outer duplicates and empty groups independently of input ordering.
bool LiftCollections(Stmt* st, const StrSet& ctes, Txn& ctx, size_t* seq,
                     StrSet* used) {
  if (!st || st->ForUpdate() || HasStar(*st) || st->Sources().empty() ||
      st->IsGroupAll() || !st->GroupBy().empty() || st->Having())
    return false;
  auto has_collection = [](const Expr& e) {
    return AnyExpressionNode(
        e,
        [](const Expr& n) {
          return Is(n, TT::kQueryExp) && n->AsQueryExpression().ArrayResult();
        },
        false);
  };
  if (!has_collection(st->WhereClause()) &&
      !rg::any_of(st->SelectList(),
                  [&](const NE& n) { return has_collection(n.expression); }))
    return false;
  vector<Rel> outer;
  if (!ResolveSources(*st, &ctes, ctx, &outer)) return false;
  auto items = st->SelectList();
  auto sources = st->Sources();
  auto lift = [&](const Expr& expr, bool* stop) -> optional<Expr> {
    if (!Is(expr, TT::kQueryExp)) return expr;
    *stop = true;
    const auto& q = expr->AsQueryExpression();
    if (!q.ArrayResult() || !q.Query()) return expr;
    const auto& sub = *q.Query();
    vector<Rel> inner;
    if (!IsPlainAggSub(sub, /*allow_multi=*/false, /*allow_limit=*/true) ||
        !SimpleSingleSrc(sub) || !ResolveSources(sub, &ctes, ctx, &inner) ||
        sub.Sources()[0].query)
      return expr;
    // Computing a group no outer row needs must not introduce errors or
    // volatile evaluation. Only lift total, locally resolved arguments.
    const auto& arg = sub.SelectList()[0].expression;
    if (!IsCol(arg)) return expr;
    auto elem = ResolveScoped(Col(arg), inner, outer);
    if (!elem || !elem->first) return expr;
    const auto& col = inner[0].GetCol(elem->second.slot);
    if (col.Type() == VT::kArray || col.Type() == VT::kNull ||
        (col.Type() == VT::kStruct && !col.HasNestedType()))
      return expr;
    // Empty groups have no value from which to recover fields or BOOL.
    // Bind the same declared element type for the aggregate and its default.
    const auto element_type = col.RuntimeSqlTypeName();
    vector<CorrPair> pairs;
    ExprVec local, keys, on;
    if (!ClassifyCorrWhere(sub.WhereClause(), inner, outer, true, true, &pairs,
                           &local) ||
        pairs.empty())
      return expr;
    vector<WindowOrderTerm> order;
    for (const auto& term : sub.OrderBy()) {
      const auto& key = term.ordinal_resolved ? arg : term.expression;
      if (!IsCol(key)) break;
      auto bound = RewriteInner(key, inner, outer, true);
      if (!bound) break;
      order.push_back({*bound, term.ascending, term.nulls_first});
    }
    if (order.size() != sub.OrderBy().size()) return expr;
    Src src;
    do {
      src.alias = "__collection_" + to_string((*seq)++);
    } while (!used->insert(Low(src.alias)).second);
    vector<NE> projected;
    for (const auto& pair : pairs) {
      auto key = inner[pair.in_rel].ColExpr(pair.in_slot);
      const auto name = src.alias + "_key_" + to_string(keys.size());
      keys.push_back(key);
      projected.emplace_back(name, key);
      local.push_back(UnaryExpressionExp(key, UO::kIsNotNull));
      on.push_back(BinExp(outer[pair.out_ref.rel].ColExpr(pair.out_ref.slot),
                          BO::kEquals, ColExp(src.alias, name)));
    }
    auto agg = std::make_shared<AggregateExpression>(
        AT::kArrayAgg, inner[0].ColExpr(elem->second.slot), false);
    agg->SetInnerOrderBy(std::move(order));
    if (sub.HasLimit()) {
      agg->SetInnerLimit(sub.Limit());
    }
    agg->SetArrayElementSqlType(element_type);
    const auto payload = src.alias + "_elements";
    projected.emplace_back(payload, agg);
    src.query = std::make_shared<Stmt>();
    src.query->SetSources(sub.Sources());
    src.query->SetSelectList(std::move(projected));
    src.query->SetGroupBy(std::move(keys));
    src.query->SetWhereClause(CombineConjuncts(local));
    src.join_type = JT::kLeft;
    src.join_condition = CombineConjuncts(on);
    auto replacement = FunctionCallExp(
        "coalesce", {ColExp(src.alias, payload),
                     ConstantValueExp(Value::Array({}, element_type))});
    sources.push_back(std::move(src));
    return replacement;
  };
  // Do not move references across the lexical scope of another subquery.
  auto rewrite = [&](const Expr& e) {
    return TryMapExpression(e, Always, lift).value_or(e);
  };
  for (auto& item : items) item.expression = rewrite(item.expression);
  auto predicate = rewrite(st->WhereClause());
  if (sources.size() == st->Sources().size()) return false;
  st->SetSources(std::move(sources));
  st->SetWhereClause(std::move(predicate));
  st->SetSelectList(std::move(items));
  return true;
}

ExprVec CommonConjuncts(const vector<ExprVec>& bcs) {
  ExprVec out;
  for (const Expr& c : bcs[0]) {
    if (rg::all_of(bcs | std::views::drop(1),
                   [&](auto& b) { return HasExpr(b, c); })) {
      PushUnique(&out, c);
    }
  }
  return out;
}
bool StripHoisted(const ExprVec& h, vector<ExprVec>* bcs, ExprVec* rebuilt) {
  bool any_empty = false;
  for (ExprVec& bc : *bcs) {
    std::erase_if(bc, [&](const Expr& x) { return HasExpr(h, x); });
    any_empty |= bc.empty();
    if (!bc.empty()) {
      PushUnique(rebuilt, CombineConjuncts(bc));
    }
  }
  return any_empty;
}

struct Bound {
  Value v;
  bool inc{true};
};
struct ColCmp {
  ColRef ref;
  BO op;
  Expr rhs;
};
int CmpVal(const Value& a, const Value& b) {
  return a < b ? -1 : (b < a ? 1 : 0);
}
optional<Value> EvalBound(const Expr& e, VT ct) {
  if (!e || IsImpureOrAgg(e) || !e->TouchedColumns().empty()) {
    return nullopt;
  }
  auto vr = e->TryEvaluate(Row(), Schema());
  if (!vr.HasValue()) {
    return nullopt;
  }
  const Value& v = vr.Value();
  if (v.IsNull() || v.IsUnsigned()) {
    return nullopt;
  }
  if (ct == VT::kDate && v.type == VT::kDate) {
    return Value::DateFromDays(v.DateDays());
  }
  if (In(ct, VT::kTimestamp, VT::kDatetime, VT::kTime) && v.type == ct) {
    return v;
  }
  if (ct == VT::kInt64 && v.type == VT::kInt64) {
    return Value(v.value.int_value);
  }
  if (ct == VT::kDouble && In(v.type, VT::kDouble, VT::kInt64)) {
    double d = v.type == VT::kDouble ? v.value.double_value
                                     : static_cast<double>(v.value.int_value);
    if (!std::isnan(d)) {
      return Value(d);
    }
  }
  return nullopt;
}
optional<ColCmp> ExtractColCmp(const Expr& e, RelSpan rels) {
  if (!IsBin(e)) {
    return nullopt;
  }
  const auto& b = Bin(e);
  bool lc = IsCol(b.Left());
  if (!lc && !IsCol(b.Right())) {
    return nullopt;
  }
  auto r = ResolveCol(Col(lc ? b.Left() : b.Right()), rels);
  auto op = lc ? optional(b.Op()) : FlipComparisonOp(b.Op(), false);
  if (!r || !op) {
    return nullopt;
  }
  return ColCmp{.ref = *r, .op = *op, .rhs = lc ? b.Right() : b.Left()};
}
struct HullAcc {
  bool all{true}, diff{false};
  optional<Bound> val;
  void Merge(const optional<Bound>& b, int s) {
    all &= b.has_value();
    if (!b) {
      return;
    }
    int c = val ? CmpVal(b->v, val->v) : -s;
    if (val) {
      diff |= c != 0;
    }
    if (c * s < 0) {
      val = *b;
    }
    if (val && c == 0) {
      val->inc |= b->inc;
    }
  }
};
// Lean: JoinAndAggregatePushdown.lean (interval_hull_of_disjuncts_sound).
void AppendHulls(const vector<ExprVec>& all, RelSpan rels, auto&& push) {
  if (all.size() < 2 || rels.empty()) {
    return;
  }
  vector<ColRef> cands;
  for (const Expr& c : all[0]) {
    auto m = ExtractColCmp(c, rels);
    if (!m) {
      continue;
    }
    const Column& col = rels[m->ref.rel].GetCol(m->ref.slot);
    if (!col.IsUnsigned() &&
        In(col.Type(), VT::kInt64, VT::kDouble, VT::kDate, VT::kTimestamp,
           VT::kDatetime, VT::kTime) &&
        rg::find(cands, m->ref) == cands.end()) {
      cands.push_back(m->ref);
    }
  }
  auto tighten = [](optional<Bound>& best, Bound b, int s) {
    int c = best ? CmpVal(b.v, best->v) * s : 1;
    if (c > 0 || (c == 0 && !b.inc)) {
      best = std::move(b);
    }
  };
  for (const ColRef& cand : cands) {
    VT ct = rels[cand.rel].GetCol(cand.slot).Type();
    HullAcc lo_a, hi_a;
    for (const ExprVec& bcs : all) {
      optional<Bound> lo, hi;
      for (const Expr& c : bcs) {
        auto m = ExtractColCmp(c, rels);
        auto v = (m && m->ref == cand) ? EvalBound(m->rhs, ct) : nullopt;
        if (!v) {
          continue;
        }
        if (In(m->op, BO::kEquals, BO::kGreaterThanEquals, BO::kGreaterThan)) {
          tighten(lo, {*v, m->op != BO::kGreaterThan}, 1);
        }
        if (In(m->op, BO::kEquals, BO::kLessThanEquals, BO::kLessThan)) {
          tighten(hi, {*v, m->op != BO::kLessThan}, -1);
        }
      }
      lo_a.Merge(lo, 1);
      hi_a.Merge(hi, -1);
    }
    auto emit = [&](const HullAcc& a, const HullAcc& o, BO inc, BO exc) {
      if (a.all && a.val.has_value() && (a.diff || o.all)) {
        push(BinExp(rels[cand.rel].ColExpr(cand.slot), a.val->inc ? inc : exc,
                    ConstantValueExp(a.val->v)));
      }
    };
    emit(lo_a, hi_a, BO::kGreaterThanEquals, BO::kGreaterThan);
    emit(hi_a, lo_a, BO::kLessThanEquals, BO::kLessThan);
  }
}

bool FactorAndEnvelopeOne(Stmt* st, const StrSet& ctes, Txn& ctx) {
  if ((st == nullptr) || !st->WhereClause() ||
      rg::any_of(st->Sources(), [](auto& s) { return IsRF(s.join_type); })) {
    return false;
  }
  vector<Rel> rels;
  const bool all_base = ResolveSources(*st, &ctes, ctx, &rels);
  size_t preserved = 0;
  Schema combined;
  if (all_base) {
    while (preserved < st->Sources().size() &&
           (preserved == 0 || IsInner(st->Sources()[preserved].join_type))) {
      ++preserved;
    }
    vector<Column> cols;
    for (const Rel& r : rels) {
      for (slot_t ci = 0; ci < r.schema().ColumnCount(); ++ci) {
        Column col = r.GetCol(ci);
        col.Name() = r.ColName(ci);
        cols.push_back(std::move(col));
      }
    }
    combined = Schema("", std::move(cols));
  }
  const ExprVec orig = SplitConjuncts(st->WhereClause());
  ExprVec seen, out;
  for (const Expr& c : orig) {
    if (c) {
      seen.push_back(c);
    }
  }
  bool ch = false;
  auto push_u = [&](Expr e) {
    if (e && PushUnique(&seen, e)) {
      out.push_back(std::move(e));
      ch = true;
    }
  };
  for (const Expr& conj : orig) {
    ExprVec brs = rd::SplitDisjuncts(conj);
    if (brs.size() < 2 || IsImpureOrAgg(conj) ||
        !(all_base ? AuditIsErrorFreePredicateForOrdering(conj, combined)
                   : ExpressionCannotThrowForPlanner(conj))) {
      out.push_back(conj);
      continue;
    }
    auto bcs = SplitAll(brs);
    ExprVec hoisted = CommonConjuncts(bcs), rebuilt;
    if (!hoisted.empty()) {
      ch = true;
      seen.insert(seen.end(), hoisted.begin(), hoisted.end());
      out.insert(out.end(), hoisted.begin(), hoisted.end());
      if (StripHoisted(hoisted, &bcs, &rebuilt)) {
        continue;
      }
    } else {
      for (const ExprVec& bc : bcs) {
        PushUnique(&rebuilt, CombineConjuncts(bc));
      }
    }
    Expr res_or = rd::CombineDisjuncts(rebuilt);
    out.push_back(res_or);
    if (res_or) {
      seen.push_back(std::move(res_or));
    }
    if (!all_base || rebuilt.size() < 2) {
      continue;
    }
    std::unordered_set<size_t> or_rels;
    if (!rg::all_of(rebuilt, [&](auto& rb) {
          return CollectExprRels(rb, rels, &or_rels);
        })) {
      continue;
    }
    auto res_bcs = SplitAll(rebuilt);
    for (size_t r = 0; or_rels.size() >= 2 && r < preserved; ++r) {
      if (!or_rels.contains(r)) {
        continue;
      }
      ExprVec env;
      bool ok = rg::all_of(res_bcs, [&](const ExprVec& bc) {
        ExprVec ro;
        for (const Expr& x : bc) {
          if (std::unordered_set<size_t> xr; CollectExprRels(x, rels, &xr) &&
                                             xr.size() == 1 && xr.contains(r)) {
            ro.push_back(x);
          }
        }
        if (!ro.empty()) {
          PushUnique(&env, CombineConjuncts(ro));
        }
        return !ro.empty();
      });
      if (ok && !env.empty()) {
        push_u(rd::CombineDisjuncts(env));
      }
    }
    AppendHulls(res_bcs, rels, push_u);
  }
  if (ch) {
    st->SetWhereClause(out.empty() ? Expr{} : CombineConjuncts(out));
  }
  return ch;
}

// Outer join kind after null-rejection above the join. `rej_left` /
// `rej_right` report that every row whose preserved-left / right relations
// are all NULL is discarded. FULL drops only the unmatched rows of the side
// whose padding is rejected: rej(L) removes R-only rows (-> LEFT), rej(R)
// removes L-only rows (-> RIGHT).
template <typename RejL, typename RejR>
JT ReducedOuterJoinType(JT jt, RejL&& rej_left, RejR&& rej_right) {
  switch (jt) {
    case JT::kLeft:
      return rej_right() ? JT::kInner : jt;
    case JT::kRight:
      return rej_left() ? JT::kInner : jt;
    case JT::kFull: {
      const bool l = rej_left(), r = rej_right();
      return l && r ? JT::kInner : l ? JT::kLeft : r ? JT::kRight : jt;
    }
    default:
      return jt;
  }
}

}  // namespace

bool FactorAndEnvelopeDisjunctiveWhere(Stmt* select, Txn& ctx) {
  return WalkCte(select, {}, true, true, ctx, FactorAndEnvelopeOne);
}
bool LiftArraySubqueries(Stmt* select, Txn& ctx) {
  size_t seq = 0;
  StrSet used;
  if (select != nullptr) {
    CollectAliasesInUse(*select, &used);
  }
  auto walk = [&](auto&& self, Stmt* st, StrSet ctes) -> bool {
    if (st == nullptr) {
      return false;
    }
    for (const auto& [nm, body] : st->WithQueries()) {
      (void)body;
      ctes.insert(Low(nm));
    }
    bool ch = false;
    for (const auto& [nm, body] : st->WithQueries()) {
      if (!body || st->IsRecursiveWith(nm)) {
        continue;
      }
      ch |= self(self, body.get(), ctes);
    }
    for (const Src& s : st->Sources()) {
      if (!s.is_lateral && s.query) {
        ch |= self(self, s.query.get(), ctes);
      }
    }
    ch |= LiftCollections(st, ctes, ctx, &seq, &used);
    return ch;
  };
  return walk(walk, select, {});
}
bool IsSafeConstBranchExpr(const Expr& e) {
  if (!e || HasCplx(e) || !e->TouchedColumns().empty()) {
    return false;
  }
  const EffectSummary eff = SummarizeEffects(e);
  return eff.SafeToDuplicateOrDrop() && !eff.has_param_slot && !eff.has_query &&
         !eff.has_aggregate && !eff.has_window && !eff.has_lambda;
}

bool RewriteDistributeJoinOverUnionAllImpl(Stmt* st, const StrSet& active_ctes,
                                           Txn& ctx) {
  if (st == nullptr) {
    return false;
  }
  bool ch = false;
  StrSet body_ctes = active_ctes;
  for (const Str& wn : st->WithQueryOrder()) {
    if (st->IsRecursiveWith(wn)) {
      body_ctes.insert(Low(wn));
    }
    if (auto it = st->WithQueries().find(wn); it != st->WithQueries().end()) {
      ch |= RewriteDistributeJoinOverUnionAllImpl(it->second.get(), body_ctes,
                                                  ctx);
    }
    body_ctes.insert(Low(wn));
  }
  for (const auto& br : st->UnionAll()) {
    ch |= RewriteDistributeJoinOverUnionAllImpl(br.get(), body_ctes, ctx);
  }
  for (const auto& s : st->Sources()) {
    ch |= RewriteDistributeJoinOverUnionAllImpl(s.query.get(), body_ctes, ctx);
  }
  const auto& srcs = st->Sources();
  const auto& sl = st->SelectList();
  const auto& gb = st->GroupBy();
  const auto has_bad_op = [](const Expr& e) {
    return AnyExpressionNode(e, [](const Expr& n) {
      return WinOrQ(n) || n->Type() == TT::kLambdaExp;
    });
  };
  const auto has_cplx_or_lambda = [](const Expr& e) {
    return AnyExpressionNode(e, [](const Expr& n) {
      return Cplx(n) || n->Type() == TT::kLambdaExp;
    });
  };
  if (srcs.size() < 2 || st->Having() || st->Qualify() || st->HasLimit() ||
      st->Offset() != 0 || st->WithTies() || !st->OrderBy().empty() ||
      IsSetOp(*st) || st->AsStruct() || st->ForUpdate() || st->IsGroupAll() ||
      st->IsGroupByAll() || st->HasDistinctOn() || sl.empty() ||
      has_cplx_or_lambda(st->WhereClause()) ||
      rg::any_of(st->GroupByOrdinals(), [](size_t o) { return o != 0; }) ||
      rg::any_of(gb,
                 [&](const Expr& g) { return !g || has_cplx_or_lambda(g); })) {
    return ch;
  }
  bool has_agg = false;
  for (const auto& it : sl) {
    if (!it.expression || it.star_modifiers != nullptr ||
        IsStarColumn(it.expression) || has_bad_op(it.expression)) {
      return ch;
    }
    has_agg |= rd::ContainsAggregate(it.expression);
  }
  bool has_join_or_where = st->WhereClause() != nullptr;
  for (const Src& s : srcs) {
    if (!IsInner(s.join_type) || !IsPlainSlot(s) || !s.nested_sources.empty() ||
        has_cplx_or_lambda(s.join_condition)) {
      return ch;
    }
    has_join_or_where |= s.join_condition != nullptr;
  }
  if ((!gb.empty() || has_agg) && !has_join_or_where) {
    return ch;
  }
  vector<const Stmt*> branches;
  size_t ui = 0;
  while (ui < srcs.size() &&
         !(srcs[ui].query &&
           CollectUnionAllPtrs(*srcs[ui].query, 3, true, &branches))) {
    ++ui;
  }
  StrIdx umap;
  if (ui >= srcs.size() || srcs[ui].alias.empty() ||
      !BuildOutIdx(*branches[0], true, &umap)) {
    return ch;
  }
  struct TypeSig {
    VT type{VT::kNull};
    bool is_unsigned{false};
    bool is_vector{false};
    uint8_t collation{0};
    bool operator==(const TypeSig&) const noexcept = default;
  };
  struct BranchSrc {
    Src orig;
    Str eff;
    Str fresh_alias;
    std::shared_ptr<Table> tbl;
  };
  struct BranchCol {
    bool is_col{false};
    size_t src_idx{0};
    Str col_name;
    Expr const_expr;
    bool is_null_const{false};
    optional<TypeSig> sig;
  };
  struct BInfo {
    vector<BranchSrc> bsrcs;
    vector<BranchCol> cols;
    Expr where;
  };
  const size_t ncols = umap.size();
  vector<bool> has_const_col(ncols, false);
  vector<BInfo> binfos;
  binfos.reserve(branches.size());
  for (size_t bi = 0; bi < branches.size(); ++bi) {
    const Stmt* br = branches[bi];
    if (br->Sources().empty() || br->Sources().size() > 4 ||
        !NoGroupOrLimit(*br) || !br->WithQueries().empty() || br->Distinct() ||
        br->HasDistinctOn() || br->IsGroupAll() || br->IsGroupByAll() ||
        br->WithTies() || br->AsStruct() || br->ForUpdate() ||
        !br->OrderBy().empty() || HasCplx(br->WhereClause()) ||
        br->SelectList().size() != ncols) {
      return ch;
    }
    BInfo inf;
    inf.bsrcs.reserve(br->Sources().size());
    StrSet br_effs;
    for (size_t si = 0; si < br->Sources().size(); ++si) {
      const Src& bs = br->Sources()[si];
      if (bs.query || !IsPlainSlot(bs) || !bs.nested_sources.empty() ||
          bs.table.empty() || body_ctes.contains(Low(bs.table)) ||
          (si == 0 && bs.join_condition) || HasCplx(bs.join_condition)) {
        return ch;
      }
      auto tbl = ctx.GetTable(bs.table);
      if (!tbl.HasValue()) {
        return ch;
      }
      Str eff = SourceEffectiveName(bs);
      if (eff.empty() || !br_effs.insert(Low(eff)).second) {
        return ch;
      }
      inf.bsrcs.push_back(BranchSrc{
          .orig = bs,
          .eff = std::move(eff),
          .fresh_alias = "__du_b" + to_string(bi) + "_" + to_string(si),
          .tbl = tbl.MoveValue()});
    }
    const auto resolve_br_col =
        [&](const CN& cn) -> optional<std::pair<size_t, const Column*>> {
      if (BadName(cn.name)) {
        return nullopt;
      }
      if (!cn.schema.empty()) {
        for (size_t si = 0; si < inf.bsrcs.size(); ++si) {
          if (IdEq(cn.schema, inf.bsrcs[si].eff)) {
            const Schema& sc = inf.bsrcs[si].tbl->GetSchema();
            const int off = sc.Offset({"", cn.name});
            return off >= 0 ? optional(std::pair{
                                  si, &sc.GetColumn(static_cast<size_t>(off))})
                            : nullopt;
          }
        }
        return nullopt;
      }
      optional<std::pair<size_t, const Column*>> hit;
      for (size_t si = 0; si < inf.bsrcs.size(); ++si) {
        const Schema& sc = inf.bsrcs[si].tbl->GetSchema();
        const int off = sc.Offset({"", cn.name});
        if (off >= 0) {
          if (hit.has_value()) {
            return nullopt;
          }
          hit = {si, &sc.GetColumn(static_cast<size_t>(off))};
        }
      }
      return hit;
    };
    bool br_ok = true;
    auto rw_br = [&](const Expr& e) {
      return MapExpression(e, Always, [&](const Expr& n) {
        if (!IsCol(n) || Col(n).name == "*") {
          return n;
        }
        auto hit = resolve_br_col(Col(n));
        if (!hit) {
          br_ok = false;
          return n;
        }
        return ColExp(inf.bsrcs[hit->first].fresh_alias,
                      hit->second->Name().name);
      });
    };
    for (BranchSrc& bsrc : inf.bsrcs) {
      if (bsrc.orig.join_condition) {
        bsrc.orig.join_condition = rw_br(bsrc.orig.join_condition);
      }
    }
    if (br->WhereClause()) {
      inf.where = rw_br(br->WhereClause());
    }
    if (!br_ok) {
      return ch;
    }
    inf.cols.reserve(ncols);
    for (size_t ci = 0; ci < ncols; ++ci) {
      const Expr& e = br->SelectList()[ci].expression;
      if (IsCol(e)) {
        auto hit = resolve_br_col(Col(e));
        if (!hit) {
          return ch;
        }
        const Column& col = *hit->second;
        optional<TypeSig> sig;
        if (!col.IsBool() &&
            !In(col.Type(), VT::kNull, VT::kArray, VT::kStruct)) {
          sig = TypeSig{.type = col.Type(),
                        .is_unsigned = col.IsUnsigned(),
                        .is_vector = col.IsVector(),
                        .collation = col.Type() == VT::kVarChar
                                         ? col.GetCollation()
                                         : uint8_t{0}};
        }
        BranchCol bc;
        bc.is_col = true;
        bc.src_idx = hit->first;
        bc.col_name = col.Name().name;
        bc.sig = sig;
        inf.cols.push_back(std::move(bc));
      } else if (IsSafeConstBranchExpr(e)) {
        BranchCol bc;
        bc.const_expr = e;
        if (IsNonParamConstant(e)) {
          const Value& v = Val(e);
          if (v.IsNull()) {
            bc.is_null_const = true;
          } else if (!v.IsJson() &&
                     !In(v.type, VT::kNull, VT::kArray, VT::kStruct)) {
            bc.sig = TypeSig{.type = v.type,
                             .is_unsigned = v.IsUnsigned(),
                             .is_vector = v.IsVector(),
                             .collation = v.type == VT::kVarChar ? v.Collation()
                                                                 : uint8_t{0}};
          }
        }
        has_const_col[ci] = true;
        inf.cols.push_back(std::move(bc));
      } else {
        return ch;
      }
    }
    binfos.push_back(std::move(inf));
  }
  // A constant-bearing UNION ALL column may only be substituted into WHERE/ON
  // when every non-NULL branch has an identical exact scalar type/collation so
  // skipping the UNION ALL widening boundary cannot alter predicate semantics.
  vector<bool> const_col_pred_ok(ncols, true);
  for (size_t ci = 0; ci < ncols; ++ci) {
    if (!has_const_col[ci]) {
      continue;
    }
    optional<TypeSig> common;
    bool match = true;
    for (const BInfo& inf : binfos) {
      const BranchCol& bc = inf.cols[ci];
      if (!bc.is_col && bc.is_null_const) {
        continue;
      }
      if (!bc.sig.has_value()) {
        match = false;
        break;
      }
      if (!common.has_value()) {
        common = bc.sig;
      } else if (*common != *bc.sig) {
        match = false;
        break;
      }
    }
    const_col_pred_ok[ci] = match;
  }
  struct OuterSrc {
    Str eff;
    bool schema_known{false};
    std::unordered_map<Str, Str> cols;  // lower -> canonical
  };
  const Str& u_alias = srcs[ui].alias;
  StrSet used{Low(u_alias)};
  vector<OuterSrc> outer_srcs(srcs.size());
  bool all_outer_known = true;
  for (size_t i = 0; i < srcs.size(); ++i) {
    AddSrcNames(srcs[i], &used);
    if (i == ui) {
      continue;
    }
    Str eff = SourceEffectiveName(srcs[i]);
    if (eff.empty() || IdEq(eff, u_alias)) {
      return ch;
    }
    for (size_t prev = 0; prev < i; ++prev) {
      if (prev != ui && IdEq(eff, outer_srcs[prev].eff)) {
        return ch;
      }
    }
    OuterSrc os;
    os.eff = std::move(eff);
    if (!srcs[i].query && !srcs[i].table.empty() &&
        !body_ctes.contains(Low(srcs[i].table))) {
      if (auto ot = ctx.GetTable(srcs[i].table); ot.HasValue()) {
        os.schema_known = true;
        const Schema& sc = ot.Value()->GetSchema();
        for (size_t c = 0; c < sc.ColumnCount(); ++c) {
          const Str& nm = sc.GetColumn(c).Name().name;
          os.cols.emplace(Low(nm), nm);
        }
      }
    } else if (srcs[i].query) {
      os.schema_known = true;
      for (const auto& it : srcs[i].query->SelectList()) {
        if (Str nm = OutName(it); !BadName(nm)) {
          os.cols.emplace(Low(nm), nm);
        } else {
          os.schema_known = false;
          break;
        }
      }
    }
    all_outer_known &= os.schema_known;
    outer_srcs[i] = std::move(os);
  }
  if (used.contains("__du_union")) {
    return ch;
  }
  for (const BInfo& inf : binfos) {
    for (const BranchSrc& bsrc : inf.bsrcs) {
      if (used.contains(Low(bsrc.fresh_alias))) {
        return ch;
      }
    }
  }
  struct ResolvedOuter {
    bool is_union{false};
    size_t idx{0};
    Str src_eff;
    Str col_name;
  };
  const auto resolve_outer = [&](const CN& cn) -> optional<ResolvedOuter> {
    if (BadName(cn.name)) {
      return nullopt;
    }
    const Str nl = Low(cn.name);
    if (!cn.schema.empty()) {
      if (IdEq(cn.schema, u_alias)) {
        auto it = umap.find(nl);
        return it != umap.end() ? optional(ResolvedOuter{.is_union = true,
                                                         .idx = it->second})
                                : nullopt;
      }
      for (size_t i = 0; i < srcs.size(); ++i) {
        if (i == ui || !IdEq(cn.schema, outer_srcs[i].eff)) {
          continue;
        }
        if (!outer_srcs[i].schema_known) {
          return ResolvedOuter{.is_union = false,
                               .src_eff = outer_srcs[i].eff,
                               .col_name = cn.name};
        }
        auto it = outer_srcs[i].cols.find(nl);
        return it != outer_srcs[i].cols.end()
                   ? optional(ResolvedOuter{.is_union = false,
                                            .src_eff = outer_srcs[i].eff,
                                            .col_name = it->second})
                   : nullopt;
      }
      return nullopt;
    }
    if (!all_outer_known) {
      return nullopt;
    }
    optional<ResolvedOuter> hit;
    if (auto it = umap.find(nl); it != umap.end()) {
      hit = ResolvedOuter{.is_union = true, .idx = it->second};
    }
    for (size_t i = 0; i < srcs.size(); ++i) {
      if (i == ui) {
        continue;
      }
      if (auto it = outer_srcs[i].cols.find(nl);
          it != outer_srcs[i].cols.end()) {
        if (hit.has_value()) {
          return nullopt;
        }
        hit = ResolvedOuter{.is_union = false,
                            .src_eff = outer_srcs[i].eff,
                            .col_name = it->second};
      }
    }
    return hit;
  };
  StrSet shadow_aliases;
  for (const auto& it : sl) {
    if (!it.name.empty() &&
        !(IsCol(it.expression) && IdEq(Col(it.expression).name, it.name))) {
      shadow_aliases.insert(Low(it.name));
    }
  }
  struct ProjItem {
    bool is_union{false};
    size_t idx{0};
    Str src_eff;
    Str col_name;
    Str alias;
  };
  vector<ProjItem> proj_items;
  StrIdx proj_idx;
  const auto intern_proj = [&](const ResolvedOuter& ro) -> const Str& {
    Str key = ro.is_union ? ("u:" + to_string(ro.idx))
                          : ("s:" + Low(ro.src_eff) + "." + Low(ro.col_name));
    auto [it, inserted] = proj_idx.emplace(std::move(key), proj_items.size());
    if (inserted) {
      proj_items.push_back(ProjItem{.is_union = ro.is_union,
                                    .idx = ro.idx,
                                    .src_eff = ro.src_eff,
                                    .col_name = ro.col_name,
                                    .alias = "__du_c" + to_string(it->second)});
    }
    return proj_items[it->second].alias;
  };
  bool ok = true;
  const auto rw_outer = [&](const Expr& expr, bool check_shadow) {
    return MapExpression(expr, Always, [&](const Expr& n) {
      if (!IsCol(n) || Col(n).name == "*") {
        return n;
      }
      if (check_shadow && Col(n).schema.empty() &&
          shadow_aliases.contains(Low(Col(n).name))) {
        ok = false;
        return n;
      }
      auto hit = resolve_outer(Col(n));
      if (!hit) {
        ok = false;
        return n;
      }
      return ColExp("__du_union", intern_proj(*hit));
    });
  };
  vector<NE> osel;
  osel.reserve(sl.size());
  for (const auto& it : sl) {
    Str out_nm = !it.name.empty() ? it.name : OutName(it);
    osel.emplace_back(std::move(out_nm), rw_outer(it.expression, false));
  }
  ExprVec ogb;
  ogb.reserve(gb.size());
  for (const Expr& g : gb) {
    ogb.push_back(rw_outer(g, true));
  }
  if (!ok) {
    return ch;
  }
  const auto branch_expr_for = [](const BInfo& inf, size_t ci) -> Expr {
    const BranchCol& bc = inf.cols[ci];
    return bc.is_col ? ColExp(inf.bsrcs[bc.src_idx].fresh_alias, bc.col_name)
                     : bc.const_expr;
  };
  vector<StmtPtr> built;
  built.reserve(binfos.size());
  for (size_t bi = 0; bi < binfos.size(); ++bi) {
    const BInfo& inf = binfos[bi];
    auto rw_pred = [&](const Expr& expr) {
      return MapExpression(expr, Always, [&](const Expr& n) {
        if (!IsCol(n) || Col(n).name == "*") {
          return n;
        }
        auto hit = resolve_outer(Col(n));
        if (!hit) {
          ok = false;
          return n;
        }
        if (hit->is_union) {
          if (has_const_col[hit->idx] && !const_col_pred_ok[hit->idx]) {
            ok = false;
            return n;
          }
          return branch_expr_for(inf, hit->idx);
        }
        return ColExp(hit->src_eff, hit->col_name);
      });
    };
    vector<NE> bsel;
    if (proj_items.empty()) {
      bsel.emplace_back("__du_c0", ConstantValueExp(Value(int64_t{1})));
    } else {
      bsel.reserve(proj_items.size());
      for (const ProjItem& pi : proj_items) {
        bsel.emplace_back(pi.alias, pi.is_union
                                        ? branch_expr_for(inf, pi.idx)
                                        : ColExp(pi.src_eff, pi.col_name));
      }
    }
    ExprVec wp;
    if (st->WhereClause()) {
      wp.push_back(rw_pred(st->WhereClause()));
    }
    if (srcs[ui].join_condition) {
      wp.push_back(rw_pred(srcs[ui].join_condition));
    }
    if (inf.where) {
      wp.push_back(inf.where);
    }
    vector<Src> bsrcs;
    bsrcs.reserve(inf.bsrcs.size() + srcs.size() - 1);
    for (const BranchSrc& bsrc : inf.bsrcs) {
      Src s = bsrc.orig;
      s.alias = bsrc.fresh_alias;
      bsrcs.push_back(std::move(s));
    }
    for (size_t i = 0; i < srcs.size(); ++i) {
      if (i == ui) {
        continue;
      }
      Src s = srcs[i];
      if (s.join_condition) {
        s.join_condition = rw_pred(s.join_condition);
        if (i == 0) {
          s.join_type = JT::kInner;
        }
      } else if (i == 0) {
        s.join_type = JT::kCross;
      }
      bsrcs.push_back(std::move(s));
    }
    if (!ok) {
      return ch;
    }
    auto bs = std::make_shared<Stmt>();
    bs->SetSelectList(std::move(bsel));
    bs->SetSources(std::move(bsrcs));
    if (!wp.empty()) {
      bs->SetWhereClause(CombineConjuncts(wp));
    }
    built.push_back(std::move(bs));
  }
  StmtPtr usub = built[0];
  for (size_t bi = 1; bi < built.size(); ++bi) {
    usub->AddUnionAll(built[bi]);
  }
  st->SetSelectList(std::move(osel));
  if (!gb.empty()) {
    st->SetGroupBy(std::move(ogb));
  }
  st->SetSources({Src("", "__du_union", std::move(usub))});
  st->SetWhereClause(nullptr);
  return true;
}

bool RewriteDistributeJoinOverUnionAll(Stmt* st, Txn& ctx) {
  return RewriteDistributeJoinOverUnionAllImpl(st, {}, ctx);
}

}  // namespace tinylamb
